"""Memoization: each step's memo key, and rendering a run that reuses kept and published outputs instead of
running their steps (hydrowf-core design user-data.md 8)."""
import copy
import json

import pytest
from test_argo import ENTRYPOINTS, INPUTS, ENTRY_LIST, PIPELINES, template
from test_argo_runtime import SUCCEEDED, runtime

from hydrowf_core.adapters.argo import BadInputs, memo_input, render, step_keys
from hydrowf_core.adapters.argo_runtime import cached_of, cached_outputs_of, step_keys_of
from hydrowf_core.models import ENTRIES, Pipeline
from hydrowf_core.models.entries import DataSource, DataInput, EntryRef, Link, PipelineInput, Parameter, Tool, Value

PIPELINE = PIPELINES["hydrowf/ngiab-simulation"]            # preprocess -> run -> to-cng
OWNER, JOB = "0b9c6f7e-1d2a-4c3b-9e8f-7a6b5c4d3e2f", "job-2"
HYDROFABRIC = ("a" * 64, "region", "")        # what wrote the hydrofabric input: a step's key, output, path


def memo_entries(*steps_tools):
    """The fixture entries with the tools of `steps_tools` (ids) memoizable."""
    return [entry.model_copy(update={"memoizable": True}) if isinstance(entry, Tool) and entry.id in steps_tools
            else entry for entry in ENTRY_LIST]


ALL = memo_entries("hydrowf/ngiab-preprocess", "hydrowf/ngiab-run", "hydrowf/ngiab-to-cng")


def keyed(entries=ALL, inputs=INPUTS, input_key=lambda url: HYDROFABRIC):
    return step_keys(PIPELINE, entries, inputs, input_key)


# ---- the keys


def test_every_memoizable_step_has_a_stable_key():
    keys = keyed()
    assert set(keys) == {"preprocess", "run", "to-cng"} and len(set(keys.values())) == 3
    assert all(len(key) == 64 for key in keys.values()) and keyed() == keys


@pytest.mark.parametrize("changed, moved", [
    ({"start_date": "2018-10-01"}, {"preprocess", "run", "to-cng"}),         # upstream: every key moves
    ({"configuration_name": "other"}, {"to-cng"}),                            # only the step that reads it
], ids=["upstream", "last-step"])
def test_a_changed_input_changes_its_step_and_everything_after(changed, moved):
    before, after = keyed(), keyed(inputs={**INPUTS, **changed})
    assert {step for step in before if before[step] != after[step]} == moved


@pytest.mark.parametrize("producer", [
    ("b" * 64, "region", ""),                     # another step
    ("a" * 64, "other", ""),                      # another output of the same step (one key per step)
    ("a" * 64, "region", "part/x.gpkg"),          # a file inside the same output
], ids=["step", "output", "path"])
def test_another_hydrofabric_changes_every_key(producer):
    before, after = keyed(), keyed(input_key=lambda url: producer)
    assert all(before[step] != after[step] for step in before)


def test_an_s3_input_naming_a_whole_output_counts_as_a_link_to_it():
    param = Parameter(name="hydrofabric", type="file", data="hydrowf/hydrofabric-gpkg")
    as_input = memo_input(param, PipelineInput(input="h"), {"h": "s3://b/k"}, {}, lambda url: ("c" * 64, "out", ""))
    as_link = memo_input(param, Link(step="s", output="out"), {}, {"s": "c" * 64}, None)
    assert as_input == as_link == {"link": "c" * 64, "output": "out"}


@pytest.mark.parametrize("param, src, entry", [
    (Parameter(name="x", type="float"), Value(value=1), {"value": 1.0}),            # the tool hears 1 either way
    (Parameter(name="x", type="float"), Value(value=1.0), {"value": 1.0}),
    (Parameter(name="x", type="int"), Value(value=1), {"value": 1}),
    (Parameter(name="x", type="boolean"), Value(value=True), {"value": True}),       # true, not 1
    (Parameter(name="x", type="float", default=2), None, {"value": 2.0}),           # unconnected: its default
    (Parameter(name="x", type="file", data="hydrowf/ngen-run"),
     DataInput(data={"id": "hydrowf/a", "version": "1.0.0"}), {"data": "hydrowf/a@1.0.0"}),
], ids=["int-on-float", "float", "int", "bool", "default", "data-source"])
def test_each_input_counts_as_the_tool_hears_it(param, src, entry):
    assert memo_input(param, src, {}, {}, None) == entry


def test_a_newer_datatype_version_changes_the_key_of_the_steps_that_write_it():
    cng = next(x for x in ALL if x.id == "hydrowf/ngen-cng" and x.version == "1.0.0")
    newer = ALL + [cng.model_copy(update={"version": "1.1.0"})]
    before, after = keyed(), keyed(entries=newer)
    assert {step for step in before if before[step] != after[step]} == {"to-cng"}


def test_an_s3_input_without_a_key_leaves_its_step_and_everything_after_keyless():
    assert keyed(input_key=lambda url: None) == {}
    assert step_keys(PIPELINE, ALL, INPUTS) == {}                            # no input_key at all


def test_a_step_that_isnt_memoizable_has_no_key_nor_do_the_steps_after_it():
    entries = memo_entries("hydrowf/ngiab-preprocess", "hydrowf/ngiab-to-cng")   # run isn't
    assert set(keyed(entries)) == {"preprocess"}


def test_a_tool_is_not_memoizable_unless_its_author_says_so():
    assert keyed(ENTRY_LIST) == {}


@pytest.mark.parametrize("where", [{"args": ["--id", "{run}"]}, {"env": {"RUN": "{run}"}}], ids=["args", "env"])
def test_a_memoizable_tool_doesnt_take_the_run_name(where):
    tool = {"kind": "tool", "id": "hydrowf/t", "version": "1.0.0", "title": "t", "image": "t:1", "memoizable": True,
            **where}
    with pytest.raises(ValueError, match="doesn't take {run}"):
        Tool.model_validate(tool)
    Tool.model_validate({**tool, "memoizable": False})


# ---- rendering with hits


def hit_entry(step, output, type_id, id="alice/reused", key=None, pipeline=PIPELINE):
    """A kept output published earlier by a step of the same memo key, where render stored it (ngen-run keeps
    one .tgz per copy), its produced_by as hydrowf-ogc sets it."""
    folder = f"users/{OWNER}/runs/old-job/{step}/{output.replace('_', '-')}"
    location = f"{folder}/ngen-run.tgz" if type_id == "hydrowf/ngen-run" else f"{folder}/"
    produced = {"job": "old-job", "pipeline": {"id": pipeline.id, "version": pipeline.version}, "step": step,
                "output": output, "key": key or KEYS[step]}
    return DataSource(kind="data", id=id, version="1.0.0", title="reused", owner=OWNER, produced_by=produced,
                      type={"id": type_id, "version": "1.0.0"}, location=location)


KEYS = keyed()


PREP = hit_entry("preprocess", "ngen_run", "hydrowf/ngen-run", "alice/prep")
RUN = hit_entry("run", "ngen_run", "hydrowf/ngen-run", "alice/run")
CNG = hit_entry("to-cng", "cng", "hydrowf/ngen-cng", "alice/cng")


def ref(entry):
    return EntryRef(id=entry.id, version=entry.version)


def rendered(hits, keep=(), extra=(PREP, RUN, CNG)):
    return render(PIPELINE, ALL + list(extra), INPUTS, ENTRYPOINTS.get, name=JOB, owner=OWNER, keep=keep,
                  memo_keys=keyed(), hits=hits)


def tasks(workflow):
    main = template(workflow, "main")
    return {task["name"]: task for task in main.get("dag", {}).get("tasks", [])}


def test_a_reused_step_isnt_run_and_its_readers_read_the_entry():
    workflow = rendered({"preprocess": {"ngen_run": ref(PREP)}})
    found = tasks(workflow)
    assert set(found) == {"run", "to-cng"} and "dependencies" not in found["run"]
    [artifact] = found["run"]["arguments"]["artifacts"]
    assert artifact["s3"] == {"key": PREP.location}                          # staged like an s3:// input
    names = {t["name"] for t in workflow["spec"]["templates"]}
    assert "step-preprocess" not in names
    annotations = workflow["metadata"]["annotations"]
    assert json.loads(annotations["hydrowf/cached"]) == {"preprocess/ngen_run": "alice/prep@1.0.0"}
    assert json.loads(annotations["hydrowf/step-keys"]) == keyed()


def test_a_reused_pipeline_output_is_recorded_as_its_entry():
    workflow = rendered({"preprocess": {"ngen_run": ref(PREP)}, "run": {"ngen_run": ref(RUN)}})
    annotations = workflow["metadata"]["annotations"]
    assert json.loads(annotations["hydrowf/outputs"]) == {"cng": "to-cng/cng"}
    assert json.loads(annotations["hydrowf/cached-outputs"]) == {"run": "alice/run@1.0.0"}
    assert set(tasks(workflow)) == {"to-cng"}


def test_a_run_with_every_step_reused_runs_no_pod():
    workflow = rendered({"preprocess": {"ngen_run": ref(PREP)}, "run": {"ngen_run": ref(RUN)},
                         "to-cng": {"cng": ref(CNG)}})
    assert workflow["spec"]["templates"] == [{"name": "main", "suspend": {"duration": "0"}}]
    assert json.loads(workflow["metadata"]["annotations"]["hydrowf/cached-outputs"]) == {
        "run": "alice/run@1.0.0", "cng": "alice/cng@1.0.0"}


def test_keeping_a_reused_output_is_dropped_it_is_kept_already():
    workflow = rendered({"preprocess": {"ngen_run": ref(PREP)}}, keep=["preprocess/ngen_run", "run/ngen_run"])
    assert json.loads(workflow["metadata"]["annotations"]["hydrowf/keep"]) == ["run/ngen_run"]


OTHER_KEY = hit_entry("preprocess", "ngen_run", "hydrowf/ngen-run", "alice/elsewhere", key="d" * 64)
WRONG_TYPE = hit_entry("preprocess", "ngen_run", "hydrowf/ngen-cng", "alice/wrong-type")


@pytest.mark.parametrize("hits, message", [
    ({"nope": {"x": ref(PREP)}}, "reused steps the pipeline doesn't have: nope"),
    ({"run": {}}, "output run comes from run.ngen_run, reused without it"),
    ({"preprocess": {}}, "step run reads preprocess.ngen_run, which was reused without it"),
    ({"preprocess": {"nope": ref(PREP)}}, "preprocess.nope isn't a file or directory output"),
    ({"preprocess": {"ngen_run": EntryRef(id="alice/absent", version="1.0.0")}}, "isn't a data source given"),
    ({"preprocess": {"ngen_run": ref(OTHER_KEY)}}, "wasn't written by a step of this memo key"),
    ({"preprocess": {"ngen_run": ref(WRONG_TYPE)}}, "is hydrowf/ngen-cng, not what the step writes"),
    ({"preprocess": {"ngen_run": ref(RUN)}}, "wasn't written by a step of this memo key"),   # run's, not prep's
], ids=["unknown-step", "pipeline-output-missing", "link-missing", "unknown-output", "not-given",
        "other-key", "other-type", "other-step"])
def test_a_reused_output_must_be_one_this_step_wrote(hits, message):
    with pytest.raises(ValueError, match=message):
        rendered(hits, extra=(PREP, RUN, CNG, OTHER_KEY, WRONG_TYPE))


def test_memo_keys_are_checked():
    with pytest.raises(ValueError, match="memo keys for steps"):
        render(PIPELINE, ALL, INPUTS, ENTRYPOINTS.get, name=JOB, owner=OWNER, memo_keys={"run": "x"})


def test_steps_only_reused_steps_read_from_dont_run_either():
    workflow = rendered({"run": {"ngen_run": ref(RUN)}})                 # preprocess fed only run
    assert set(tasks(workflow)) == {"to-cng"}
    assert "step-preprocess" not in {t["name"] for t in workflow["spec"]["templates"]}
    assert json.loads(workflow["metadata"]["annotations"]["hydrowf/skipped"]) == ["preprocess"]
    workflow["status"] = {"phase": "Running", "nodes": {}}
    assert runtime(workflow).status(JOB).skipped == ["preprocess"]


def test_a_kept_output_keeps_its_step_running():
    workflow = rendered({"run": {"ngen_run": ref(RUN)}}, keep=["preprocess/ngen_run"])
    assert set(tasks(workflow)) == {"preprocess", "to-cng"}


@pytest.mark.parametrize("keep, error", [
    (["preprocess/bogus"], BadInputs),                   # not an output at all: BadInputs either way
    (["to-cng/bogus"], BadInputs),
], ids=["reused-step", "running-step"])
def test_a_keep_that_cant_be_honoured_is_refused(keep, error):
    with pytest.raises(error):
        rendered({"preprocess": {"ngen_run": ref(PREP)}}, keep=keep)


def writer_run():
    """test_linked_reads' writer (outputs out, single, log) -> evaluator (reads out in place), the writer
    memoizable, and its out and log published earlier by a step of the same key."""
    from test_linked_reads import raw
    found = raw()
    for entry in found:
        if entry.get("id") == "hydrowf/writer":
            entry["memoizable"] = True
    found = ENTRIES.validate_python(found)
    pipeline = next(x for x in found if isinstance(x, Pipeline))
    keys = step_keys(pipeline, found, {})
    out = hit_entry("make", "out", "hydrowf/series", "alice/out", key=keys["make"], pipeline=pipeline)
    log = hit_entry("make", "log", "hydrowf/other", "alice/log", key=keys["make"], pipeline=pipeline)
    return pipeline, found + [out, log], keys, {"make": {"out": ref(out), "log": ref(log)}}, out


def test_a_dataset_param_reads_a_reused_output_in_place():
    from test_linked_reads import READER
    pipeline, entries, keys, hits, out = writer_run()
    workflow = render(pipeline, entries, {}, name=JOB, owner=OWNER, reader=READER, memo_keys=keys, hits=hits)
    assert set(tasks(workflow)) == {"eval"}
    assert json.loads(workflow["metadata"]["annotations"]["hydrowf/reads"]) == {"eval": [out.location]}


def test_keeping_an_output_its_reused_step_didnt_reuse_is_refused():
    from test_linked_reads import READER
    pipeline, entries, keys, hits, _ = writer_run()
    with pytest.raises(ValueError, match="keep make/single: its step is reused, and this output with it isn't"):
        render(pipeline, entries, {}, name=JOB, owner=OWNER, reader=READER, memo_keys=keys, hits=hits,
               keep=["make/single"])


def test_without_hits_nothing_changes_but_the_recorded_keys():
    plain = render(PIPELINE, ALL, INPUTS, ENTRYPOINTS.get, name=JOB, owner=OWNER)
    with_keys = render(PIPELINE, ALL, INPUTS, ENTRYPOINTS.get, name=JOB, owner=OWNER, memo_keys=keyed())
    annotations = with_keys["metadata"].pop("annotations")
    assert json.loads(annotations.pop("hydrowf/step-keys")) == keyed()
    assert "hydrowf/cached" not in annotations
    plain["metadata"].pop("annotations")
    assert plain == with_keys


# ---- what a run says of it


def with_annotations(**annotations):
    wf = copy.deepcopy(SUCCEEDED)
    wf["metadata"].setdefault("annotations", {}).update(annotations)
    return wf


def test_a_run_reports_its_keys_and_what_it_reused():
    wf = with_annotations(**{"hydrowf/step-keys": json.dumps({"run": "c" * 64}),
                             "hydrowf/cached": json.dumps({"preprocess/ngen_run": "alice/prep@1.0.0"}),
                             "hydrowf/cached-outputs": json.dumps({"run": "alice/run@1.0.0"})})
    status = runtime(wf).status("x")
    assert status.step_keys == {"run": "c" * 64}
    assert status.cached == {"preprocess/ngen_run": "alice/prep@1.0.0"}
    assert status.cached_outputs == {"run": "alice/run@1.0.0"}


@pytest.mark.parametrize("parse, name, value", [
    (step_keys_of, "hydrowf/step-keys", {"run": "not-a-key"}),
    (step_keys_of, "hydrowf/step-keys", ["x"]),
    (cached_of, "hydrowf/cached", {"run": "alice/x@1.0.0"}),                 # not <step>/<output>
    (cached_outputs_of, "hydrowf/cached-outputs", {"run": "alice/x"}),       # not id@version
], ids=["bad-key", "not-a-map", "bad-ref", "bad-entry"])
def test_an_annotation_of_another_shape_reads_as_nothing(parse, name, value):
    assert parse({name: json.dumps(value)}) == {} and parse({name: "{not json"}) == {}


def test_an_all_reused_run_reads_as_done_with_no_steps():
    workflow = rendered({"preprocess": {"ngen_run": ref(PREP)}, "run": {"ngen_run": ref(RUN)},
                         "to-cng": {"cng": ref(CNG)}})
    workflow["status"] = {"phase": "Succeeded", "nodes": {"n": {"id": "n", "name": JOB, "displayName": JOB,
                                                                "type": "Suspend", "phase": "Succeeded"}}}
    status = runtime(workflow).status(JOB)
    assert (status.phase, status.steps, status.cached_outputs["cng"]) == ("Succeeded", {}, "alice/cng@1.0.0")


def test_a_reused_steps_configs_are_recorded_too():
    """Its configs made the output the run reuses: the run's hydrowf/configs names them though no pod runs it."""
    from test_configs import CONFIG, CONFIG_PARAM, CONFIG_REF, SCHEMA

    def with_settings(tool):
        spec = tool.model_dump()
        return Tool.model_validate({**spec, "inputs": [*spec["inputs"], {**CONFIG_PARAM, "optional": True}]})
    tools = [with_settings(t) if isinstance(t, Tool) and t.id == "hydrowf/ngiab-preprocess" else t for t in ALL]
    spec = PIPELINE.model_dump()
    [step] = [s for s in spec["steps"] if s["name"] == "preprocess"]
    step["inputs"]["settings"] = {"config": CONFIG_REF}
    pipeline = Pipeline.model_validate(spec)
    entries = [*tools, *ENTRIES.validate_python([SCHEMA, CONFIG])]
    keys = step_keys(pipeline, entries, INPUTS, lambda url: HYDROFABRIC)
    hit = hit_entry("preprocess", "ngen_run", "hydrowf/ngen-run", "alice/prep", key=keys["preprocess"],
                    pipeline=pipeline)
    workflow = render(pipeline, [*entries, hit], INPUTS, ENTRYPOINTS.get, name=JOB, owner=OWNER, memo_keys=keys,
                      hits={"preprocess": {"ngen_run": ref(hit)}})
    assert "preprocess" not in tasks(workflow)
    assert json.loads(workflow["metadata"]["annotations"]["hydrowf/configs"]) == {
        "preprocess/settings": "alice/quick@0.1.0"}

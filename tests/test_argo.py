import json
from pathlib import Path
from types import SimpleNamespace

import pytest
import yaml

from hydrowf_core.adapters import argo
from hydrowf_core.adapters.argo import BadInputs, UnsupportedForArgo, output_archives, render, resources, step_keys
from hydrowf_core.models import ENTRIES, DataType, Parameter, Pipeline, Tool, run_hash

FIXTURES = Path(__file__).parent / "fixtures"
ENTRY_LIST = ENTRIES.validate_python(yaml.safe_load((FIXTURES / "entries.yaml").read_text()))
PIPELINES = {x.id: x for x in ENTRY_LIST if isinstance(x, Pipeline)}
NGEN = "awiciroh/ciroh-ngen-image@sha256:d5ee1a6c15c025f9be2f9ce140dd9cdc2e933bc30f531a41f180d45b15c8ab17"
ENTRYPOINTS = {NGEN: ["/ngen/HelloNGEN.sh"]}

INPUTS = {"feature": "gage-01031510", "start_date": "2017-10-01", "end_date": "2019-09-30",
          "hydrofabric": "s3://hydrowf/inputs/hydrofabric/v2.2/conus_nextgen.gpkg"}


def simulation(inputs=INPUTS, entrypoint=ENTRYPOINTS.get):
    return render(PIPELINES["hydrowf/ngiab-simulation"], ENTRY_LIST, inputs, entrypoint)


def template(workflow, name):
    return next(t for t in workflow["spec"]["templates"] if t["name"] == name)


def test_a_run_records_its_input_values_unless_too_long_to(monkeypatch):
    recorded = json.loads(simulation()["metadata"]["annotations"]["hydrowf/inputs"])
    assert recorded == {**INPUTS, "hydrofabric_graph": None, "configuration_name": "ngiab_cfe_default"}   # defaults too
    monkeypatch.setattr(argo, "MAX_INPUTS_RECORD", 10)
    assert "hydrowf/inputs" not in simulation()["metadata"]["annotations"]


@pytest.mark.parametrize("given", [{"ratio": float("nan")}, {"ratio": float("inf")}, {"ratios": [1.0, float("nan")]}],
                         ids=["nan", "infinity", "in-a-list"])
def test_a_number_json_cant_hold_is_refused(given):
    floats = SimpleNamespace(id="a/b", inputs=[Parameter(name="ratio", type="float", optional=True),
                                               Parameter(name="ratios", type="float", many=True, optional=True)])
    with pytest.raises(BadInputs, match="not a finite number"):
        argo.pipeline_values(floats, given)


def test_simulation_renders_the_expected_workflow():
    assert simulation() == yaml.safe_load((FIXTURES / "argo" / "ngiab-simulation.yaml").read_text())


def test_keep_days_has_argo_delete_the_finished_run_and_so_its_outputs():
    spec = render(PIPELINES["hydrowf/ngiab-simulation"], ENTRY_LIST, INPUTS, ENTRYPOINTS.get, keep_days=30)["spec"]
    assert spec["ttlStrategy"] == {"secondsAfterCompletion": 30 * 86400}
    assert spec["artifactGC"] == {"strategy": "OnWorkflowDeletion"}


def test_without_keep_days_a_run_stays_until_deleted():
    assert "ttlStrategy" not in simulation()["spec"]


@pytest.mark.parametrize("keep_days", [0, -1, 1.5, True, "30", 3651])
def test_keep_days_is_a_whole_number_of_days(keep_days):
    with pytest.raises(ValueError, match="keep_days"):
        render(PIPELINES["hydrowf/ngiab-simulation"], ENTRY_LIST, INPUTS, ENTRYPOINTS.get, keep_days=keep_days)


@pytest.mark.parametrize("cpu, ram_mb, cores", [(4, 16384, "4"), (0.5, 512, "0.5"), (1, 1024, "1")])
def test_memory_is_capped_at_the_request_and_cpu_is_not(cpu, ram_mb, cores):
    tool = Tool(kind="tool", id="hydrowf/t", version="0.1.0", title="t", image="busybox:1.36", cpu=cpu,
                ram_mb=ram_mb)
    assert resources(tool) == {"requests": {"cpu": cores, "memory": f"{ram_mb}Mi"},
                               "limits": {"memory": f"{ram_mb}Mi"}}


def test_inputs_reach_the_command_line_and_artifacts():
    wf = simulation({**INPUTS, "feature": "cat-5173"})
    args = template(wf, "step-preprocess")["container"]["args"]
    assert args[args.index("-i") + 1] == "cat-5173"
    task = wf["spec"]["templates"][0]["dag"]["tasks"][0]
    assert task["arguments"]["artifacts"] == [{"name": "hydrofabric",
                                               "s3": {"key": "inputs/hydrofabric/v2.2/conus_nextgen.gpkg"}}]


def test_run_becomes_the_workflow_name():
    args = template(simulation(), "step-to-cng")["container"]["args"]
    assert args[args.index("--run-id") + 1] == "{{workflow.name}}"


def test_a_given_name_replaces_the_generated_one():
    job = "1097b650-e1f9-11f1-8c4c-0c54150d835b"          # a pygeoapi job id (uuid1)
    wf = render(PIPELINES["hydrowf/ngiab-simulation"], ENTRY_LIST, INPUTS, ENTRYPOINTS.get, name=job)
    assert wf["metadata"]["name"] == job and "generateName" not in wf["metadata"]
    assert simulation()["metadata"]["generateName"] == "hydrowf-ngiab-simulation-"


def test_without_an_entrypoint_argo_looks_it_up():
    run = template(simulation(entrypoint=None), "step-run")["container"]
    assert "command" not in run and run["args"][1:] == ["auto", "4", "local"]


def test_iceberg_data_has_no_argo_driver():
    with pytest.raises(UnsupportedForArgo, match="hydrowf/hydrofabric-v2.2 is iceberg data: Argo has no driver for it"):
        render(PIPELINES["hydrowf/ngiab-prepare"], ENTRY_LIST, {"outlet": "gage-1", "start": "a", "end": "b"})


@pytest.mark.parametrize("inputs, message", [
    ({**INPUTS, "nope": 1}, r"has no inputs \['nope'\]"),
    ({k: v for k, v in INPUTS.items() if k != "start_date"}, "input start_date is required"),
    ({**INPUTS, "feature": 5}, "input feature: 5 is not a string"),
    ({**INPUTS, "hydrofabric": "/data/conus_nextgen.gpkg"}, "is an s3://<bucket>/<key> URL"),
])
def test_bad_inputs_are_rejected_before_anything_is_rendered(inputs, message):
    with pytest.raises(BadInputs, match=message):
        simulation(inputs)


@pytest.mark.parametrize("name, value", [
    ("feature", "gage-{{=sprig.repeat(2, '.')}}"),     # an Argo expression: evaluated in the controller
    ("feature", "gage-{{workflow.name}}"),             # an Argo variable
    ("feature", "gage-{"),                             # half of one: it could join registry text after it
    ("configuration_name", "x}"),
    ("configuration_name", "$(HOME)"),                 # Kubernetes expands $(VAR) in args and env
    ("configuration_name", "cfe$"),                    # half of one: "(HOME)" after it would complete it
    ("configuration_name", "cfe\nx"),                  # a control character
    ("hydrofabric", "s3://my-bucket/{{workflow.name}}/x.gpkg"),   # artifact keys are expanded too
])
def test_caller_text_with_template_syntax_is_rejected(name, value):
    with pytest.raises(BadInputs, match=rf"input {name}: \{{, \}}, \$ and control characters are not allowed"):
        simulation({**INPUTS, name: value})


def test_caller_text_has_a_length_limit():
    with pytest.raises(BadInputs, match="input configuration_name: longer than 1024 characters"):
        simulation({**INPUTS, "configuration_name": "x" * 1025})


def test_defaults_are_the_registrys_text_not_the_callers():
    pipeline = PIPELINES["hydrowf/ngiab-simulation"]
    inputs = [p.model_copy(update={"default": "{{workflow.name}}"}) if p.name == "configuration_name" else p
              for p in pipeline.inputs]
    workflow = render(pipeline.model_copy(update={"inputs": inputs}), ENTRY_LIST, INPUTS, ENTRYPOINTS.get)
    assert "{{workflow.name}}" in template(workflow, "step-to-cng")["container"]["args"]


def with_pattern(name, pattern):
    """ngiab-simulation with a pattern on one of its inputs."""
    pipeline = PIPELINES["hydrowf/ngiab-simulation"]
    inputs = [p.model_copy(update={"pattern": pattern}) if p.name == name else p for p in pipeline.inputs]
    return pipeline.model_copy(update={"inputs": inputs})


def test_a_tool_params_pattern_holds_for_values_from_the_pipeline():
    entries = [x.model_copy(update={"inputs": [p.model_copy(update={"pattern": "gage-[0-9]+"})
                                               if p.name == "feature" else p for p in x.inputs]})
               if x.id == "hydrowf/ngiab-preprocess" else x for x in ENTRY_LIST]
    render(PIPELINES["hydrowf/ngiab-simulation"], entries, INPUTS, ENTRYPOINTS.get)   # gage-01031510
    with pytest.raises(BadInputs, match=r"input feature: 'cat-5173' does not match"):
        render(PIPELINES["hydrowf/ngiab-simulation"], entries, {**INPUTS, "feature": "cat-5173"}, ENTRYPOINTS.get)


def tiny():
    """A tool whose output path is an input, and a pipeline that hands that input to the caller."""
    return ENTRIES.validate_python([
        {"kind": "tool", "id": "hydrowf/t", "version": "0.1.0", "title": "t", "image": "busybox:1.36",
         "args": ["{name}"], "inputs": [{"name": "name", "type": "string"}],
         "outputs": [{"name": "out", "type": "directory", "data": "hydrowf/d", "path": "{name}"}]},
        {"kind": "pipeline", "id": "hydrowf/p", "version": "0.1.0", "title": "p",
         "inputs": [{"name": "name", "type": "string"}],
         "steps": [{"name": "s", "tool": {"id": "hydrowf/t", "version": "0.1.0"},
                    "inputs": {"name": {"input": "name"}}}],
         "outputs": {"out": {"step": "s", "output": "out"}}},
    ])


@pytest.mark.parametrize("value", ["../../var/run/secrets/kubernetes.io/serviceaccount", "a/../../x", "/etc",
                                   "a//b", "", "."])
def test_a_path_an_input_fills_stays_under_the_workdir(value):
    entries = tiny()
    with pytest.raises(BadInputs, match="outside /work"):
        render(entries[-1], entries, {"name": value})


def test_a_path_an_input_fills_may_have_folders():
    entries = tiny()
    workflow = render(entries[-1], entries, {"name": "runs/ngen-run"})
    assert template(workflow, "step-s")["outputs"]["artifacts"][0]["path"] == "/work/runs/ngen-run"


def test_a_file_input_inside_a_directory_inputs_path_is_its_own_artifact():
    """A run step takes a folder and a file mounted over one of its files (hydrowf-tools' ngiab-run 3.0.0
    gets the prepared realization this way): both are staged, the file at its path inside the folder's."""
    entries = ENTRIES.validate_python([
        {"kind": "tool", "id": "hydrowf/make", "version": "0.1.0", "title": "make", "image": "busybox:1.36",
         "outputs": [{"name": "folder", "type": "directory", "data": "hydrowf/d", "path": "ngen-run"},
                     {"name": "file", "type": "file", "data": "hydrowf/f", "path": "realization.json"}]},
        {"kind": "tool", "id": "hydrowf/run", "version": "0.1.0", "title": "run", "image": "busybox:1.36",
         "inputs": [{"name": "folder", "type": "directory", "data": "hydrowf/d", "path": "ngen-run"},
                    {"name": "file", "type": "file", "data": "hydrowf/f",
                     "path": "ngen-run/config/realization.json"}]},
        {"kind": "pipeline", "id": "hydrowf/p", "version": "0.1.0", "title": "p",
         "steps": [{"name": "a", "tool": {"id": "hydrowf/make", "version": "0.1.0"}},
                   {"name": "b", "tool": {"id": "hydrowf/run", "version": "0.1.0"},
                    "inputs": {"folder": {"step": "a", "output": "folder"},
                               "file": {"step": "a", "output": "file"}}}]},
    ])
    artifacts = template(render(entries[-1], entries, {}), "step-b")["inputs"]["artifacts"]
    assert sorted(a["path"] for a in artifacts) == ["/work/ngen-run", "/work/ngen-run/config/realization.json"]


def test_an_input_must_match_its_params_pattern():
    pipeline = with_pattern("start_date", r"\d{4}-\d{2}-\d{2}( \d{2}:\d{2})?")
    render(pipeline, ENTRY_LIST, INPUTS, ENTRYPOINTS.get)                     # 2017-10-01 matches
    render(pipeline, ENTRY_LIST, {**INPUTS, "start_date": "2017-10-01 06:00"}, ENTRYPOINTS.get)
    for bad in ("2017/10/01", "2017-10-01T06:00", "2017-10-01 06:00 junk",   # the whole value must match
                "\u0662\u0660\u0661\u0667-\u0661\u0660-\u0660\u0661"):     # Arabic-Indic digits: \d is ASCII
        with pytest.raises(BadInputs, match="input start_date: .* does not match"):
            render(pipeline, ENTRY_LIST, {**INPUTS, "start_date": bad}, ENTRYPOINTS.get)


GRAPH = "s3://hydrowf/inputs/hydrofabric/v2.2/conus_igraph_network.gpickle"


def with_datatype_pattern(datatype_id, pattern, version="1.1.0", entries=ENTRY_LIST):
    """The entries plus a newer version of a datatype that carries `pattern`."""
    old = next(x for x in entries if isinstance(x, DataType) and x.id == datatype_id)
    return [*entries, old.model_copy(update={"version": version, "pattern": pattern})]


def test_a_file_input_must_match_its_datatypes_pattern():
    entries = with_datatype_pattern("hydrowf/hydrofabric-gpkg", r".+\.gpkg")
    pipeline = PIPELINES["hydrowf/ngiab-simulation"]
    render(pipeline, entries, INPUTS, ENTRYPOINTS.get)                        # conus_nextgen.gpkg
    with pytest.raises(BadInputs, match=r"input hydrofabric: '.*conus_igraph_network.gpickle' does not match"):
        render(pipeline, entries, {**INPUTS, "hydrofabric": GRAPH}, ENTRYPOINTS.get)
    with pytest.raises(BadInputs, match="input hydrofabric: "):               # memo keys refuse what render does
        step_keys(pipeline, entries, {**INPUTS, "hydrofabric": GRAPH})


def test_the_latest_datatype_versions_pattern_is_the_one_checked():
    entries = with_datatype_pattern("hydrowf/hydrofabric-gpkg", r".+\.gpkg", version="1.1.0")
    entries = with_datatype_pattern("hydrowf/hydrofabric-gpkg", r".+\.sqlite", version="1.2.0", entries=entries)
    render(PIPELINES["hydrowf/ngiab-simulation"], entries,                     # 1.2.0's, not 1.1.0's
           {**INPUTS, "hydrofabric": "s3://hydrowf/inputs/conus.sqlite"}, ENTRYPOINTS.get)


def test_a_file_input_must_match_the_pattern_of_the_tool_param_it_feeds():
    entries = [x.model_copy(update={"inputs": [p.model_copy(update={"pattern": r".+/v2\.2/.+"})
                                               if p.name == "hydrofabric" else p for p in x.inputs]})
               if x.id == "hydrowf/ngiab-preprocess" else x for x in ENTRY_LIST]
    render(PIPELINES["hydrowf/ngiab-simulation"], entries, INPUTS, ENTRYPOINTS.get)
    with pytest.raises(BadInputs, match="input hydrofabric: .* does not match .+/v2"):
        render(PIPELINES["hydrowf/ngiab-simulation"], entries,
               {**INPUTS, "hydrofabric": "s3://hydrowf/inputs/v2.1/conus_nextgen.gpkg"}, ENTRYPOINTS.get)


def test_a_file_input_must_match_its_own_pattern_and_may_be_left_out():
    pipeline = with_pattern("hydrofabric_graph", r".+\.gpickle")
    render(pipeline, ENTRY_LIST, INPUTS, ENTRYPOINTS.get)                     # optional, unset: nothing to check
    render(pipeline, ENTRY_LIST, {**INPUTS, "hydrofabric_graph": GRAPH}, ENTRYPOINTS.get)
    with pytest.raises(BadInputs, match="input hydrofabric_graph: .* does not match"):
        render(pipeline, ENTRY_LIST, {**INPUTS, "hydrofabric_graph": INPUTS["hydrofabric"]}, ENTRYPOINTS.get)


def test_a_string_input_breaking_a_fed_params_pattern_has_no_memo_keys_either():
    entries = [x.model_copy(update={"inputs": [p.model_copy(update={"pattern": "gage-[0-9]+"})
                                               if p.name == "feature" else p for p in x.inputs]})
               if x.id == "hydrowf/ngiab-preprocess" else x for x in ENTRY_LIST]
    with pytest.raises(BadInputs, match="input feature: 'cat-5173' does not match"):
        step_keys(PIPELINES["hydrowf/ngiab-simulation"], entries, {**INPUTS, "feature": "cat-5173"})


def test_caller_labels_join_renders_own():
    workflow = render(PIPELINES["hydrowf/ngiab-simulation"], ENTRY_LIST, INPUTS, ENTRYPOINTS.get,
                      labels={"hydrowf/owner": "user-1"})
    assert workflow["metadata"]["labels"] == {"hydrowf/owner": "user-1", "hydrowf/namespace": "hydrowf",
                                              "hydrowf/pipeline": "ngiab-simulation", "hydrowf/version": "0.1.0"}


@pytest.mark.parametrize("labels, message", [
    ({"hydrowf/pipeline": "other"}, "render\\(\\) sets these labels itself"),
    ({"hydrowf/namespace": "other"}, "render\\(\\) sets these labels itself"),
    ({"hydrowf/version": "9.9.9"}, "render\\(\\) sets these labels itself"),
    ({"hydrowf/draft": "abc"}, "render\\(\\) sets these labels itself"),
    ({"hydrowf/owner": "a,b"}, "not a valid Kubernetes label"),
    ({"hydrowf/owner": "x" * 64}, "not a valid Kubernetes label"),
    ({"bad key!": "x"}, "not a valid Kubernetes label"),
    ({"-./x": "x"}, "not a valid Kubernetes label"),             # the prefix is a DNS subdomain
    ({("a" * 64) + "/x": "x"}, "not a valid Kubernetes label"),
    ({1: "x"}, "not a valid Kubernetes label"),                   # a ValueError, never a TypeError
])
def test_caller_labels_are_checked(labels, message):
    with pytest.raises(ValueError, match=message):
        render(PIPELINES["hydrowf/ngiab-simulation"], ENTRY_LIST, INPUTS, ENTRYPOINTS.get, labels=labels)


# ---- a draft run: a pipeline that isn't published, its body the run's record

def test_a_draft_run_carries_its_body_and_hash_and_no_version():
    pipeline = PIPELINES["hydrowf/ngiab-simulation"]
    workflow = render(pipeline, ENTRY_LIST, INPUTS, ENTRYPOINTS.get, draft=True)
    meta = workflow["metadata"]
    assert meta["labels"] == {"hydrowf/namespace": "hydrowf", "hydrowf/pipeline": "ngiab-simulation",
                              "hydrowf/draft": run_hash(pipeline)[:12]}
    assert meta["annotations"]["hydrowf/draft"] == run_hash(pipeline)
    assert Pipeline.model_validate_json(meta["annotations"]["hydrowf/draft-body"]) == pipeline
    published = simulation()
    assert workflow["spec"] == published["spec"]                  # it runs the same as the published one
    assert "hydrowf/draft" not in published["metadata"]["annotations"]


def test_a_draft_body_over_the_cap_is_refused(monkeypatch):
    monkeypatch.setattr(argo, "MAX_DRAFT_BODY", 100)
    with pytest.raises(BadInputs, match="a draft runs at most 0 KiB; publish it to run it"):
        render(PIPELINES["hydrowf/ngiab-simulation"], ENTRY_LIST, INPUTS, ENTRYPOINTS.get, draft=True)
    simulation()                                                  # a published pipeline's run has no body


def test_a_record_over_what_argo_keeps_is_refused_before_submitting(monkeypatch):
    monkeypatch.setattr(argo, "MAX_ANNOTATIONS", 1024)
    with pytest.raises(UnsupportedForArgo, match="the run's record is [0-9]+ KiB: Argo keeps at most 1 KiB"):
        render(PIPELINES["hydrowf/ngiab-simulation"], ENTRY_LIST, INPUTS, ENTRYPOINTS.get, draft=True)


# ---- how outputs are stored: their data source's archive (none: files; tgz: one .tgz)


def outputs_of(workflow):
    """step template -> {output artifact name: its archive setting, or None for Argo's default (.tgz)}"""
    return {t["name"]: {a["name"]: a.get("archive") for a in t["outputs"]["artifacts"]}
            for t in workflow["spec"]["templates"] if "container" in t}


def output_keys(workflow):
    """step template -> {output artifact name: its explicit S3 key, or None for the repository default}"""
    return {t["name"]: {a["name"]: (a.get("s3") or {}).get("key") for a in t["outputs"]["artifacts"]}
            for t in workflow["spec"]["templates"] if "container" in t}


def with_archive(data_id, archive, version=None):
    """The fixture entries with `data_id`'s storage set to `archive` (as a new version when given)."""
    changed = []
    for entry in ENTRY_LIST:
        if isinstance(entry, DataType) and entry.id == data_id:
            storage = entry.storage.model_copy(update={"archive": archive})
            new = entry.model_copy(update={"storage": storage, **({"version": version} if version else {})})
            changed += [entry, new] if version else [new]
        else:
            changed.append(entry)
    return changed


def test_outputs_are_files_unless_their_data_says_tgz():
    outputs = outputs_of(simulation())
    assert outputs["step-run"] == {"ngen-run": None}                       # ngen-run: archive: tgz
    assert outputs["step-to-cng"] == {"cng": {"none": {}}}                 # ngen-cng: the default, files


def test_a_datatype_without_archive_means_files():
    entries = with_archive("hydrowf/ngen-run", "none")
    workflow = render(PIPELINES["hydrowf/ngiab-simulation"], entries, INPUTS, ENTRYPOINTS.get)
    assert outputs_of(workflow)["step-run"] == {"ngen-run": {"none": {}}}


def test_the_latest_version_of_a_datatype_decides():
    nine = with_archive("hydrowf/ngen-cng", "none", version="9.0.0")
    ten = with_archive("hydrowf/ngen-cng", "tgz", version="10.0.0")
    newer = [x for x in ten if x.id == "hydrowf/ngen-cng" and x.version == "10.0.0"]
    older = [x for x in nine if not (x.id == "hydrowf/ngen-cng" and x.version == "10.0.0")]
    entries = newer + older                                   # the newest first: order doesn't decide
    assert output_archives(entries)["hydrowf/ngen-cng"] == "tgz"      # 10.0.0 > 9.0.0 as numbers (not as text)
    workflow = render(PIPELINES["hydrowf/ngiab-simulation"], entries, INPUTS, ENTRYPOINTS.get)
    assert outputs_of(workflow)["step-to-cng"] == {"cng": None}


def test_archive_is_none_or_tgz():
    with pytest.raises(ValueError, match="none|tgz"):
        ENTRIES.validate_python([{"kind": "datatype", "id": "hydrowf/d", "version": "1.0.0", "title": "d",
                                "storage": {"driver": "stac", "format": "other", "archive": "zip"}}])


def test_a_directory_output_key_ends_in_a_slash_so_gc_deletes_its_files():
    keys = output_keys(simulation())
    assert keys["step-to-cng"] == {"cng": "{{workflow.name}}/{{pod.name}}/cng/"}
    assert keys["step-run"] == {"ngen-run": None}                          # tgz: the repository default


def test_a_file_output_keeps_its_name_in_its_own_folder():
    from hydrowf_core.adapters.argo import output_artifact
    from hydrowf_core.models import Parameter
    param = Parameter(name="region", type="file", data="hydrowf/hydrofabric-gpkg", path="out/region.gpkg")
    artifact = output_artifact(param, "/work/out/region.gpkg", {})
    assert artifact["s3"] == {"key": "{{workflow.name}}/{{pod.name}}/region/region.gpkg"}
    assert artifact["archive"] == {"none": {}}

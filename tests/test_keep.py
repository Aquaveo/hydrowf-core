"""An owner's run: every output under users/<owner>/runs/<run>/<step>/, the outputs kept past the run (keep),
per-artifact GC, and the annotations that record every step output (design user-data.md, 2.5 and 4.1)."""
import copy
import json

import pytest
from test_argo import ENTRYPOINTS, INPUTS, ENTRY_LIST, PIPELINES, template
from test_argo_runtime import SUCCEEDED, runtime
from test_linked_reads import entries as linked_entries
from test_linked_reads import rendered

from hydrowf_core.adapters.argo import BadInputs, render
from hydrowf_core.adapters.argo_runtime import keep_of, step_formats_of

OWNER = "0b9c6f7e-1d2a-4c3b-9e8f-7a6b5c4d3e2f"     # a Keycloak sub
JOB = "job-1"


def owned(keep=(), owner=OWNER, name=JOB):
    return render(PIPELINES["hydrowf/ngiab-simulation"], ENTRY_LIST, INPUTS, ENTRYPOINTS.get, name=name, owner=owner,
                  keep=keep)


def artifacts(workflow, step):
    return {a["name"]: a for a in template(workflow, f"step-{step}")["outputs"]["artifacts"]}


# ---- where an owner's outputs are stored


def test_every_output_of_an_owners_run_is_under_their_runs_by_step_name():
    workflow = owned()
    prefix = f"users/{OWNER}/runs/{JOB}"
    assert artifacts(workflow, "preprocess")["ngen-run"]["s3"] == {"key": f"{prefix}/preprocess/ngen-run/ngen-run.tgz"}
    assert artifacts(workflow, "run")["ngen-run"]["s3"] == {"key": f"{prefix}/run/ngen-run/ngen-run.tgz"}
    assert artifacts(workflow, "to-cng")["cng"]["s3"] == {"key": f"{prefix}/to-cng/cng/"}   # files: ends in "/"


def test_a_tgz_output_keeps_argos_archive_at_our_key():
    run = artifacts(owned(), "run")["ngen-run"]
    assert "archive" not in run                          # Argo's default: one .tgz
    assert run["s3"]["key"].endswith("/ngen-run/ngen-run.tgz")


def test_without_an_owner_outputs_keep_argos_keys():
    workflow = render(PIPELINES["hydrowf/ngiab-simulation"], ENTRY_LIST, INPUTS, ENTRYPOINTS.get, name=JOB)
    assert "s3" not in artifacts(workflow, "run")["ngen-run"]
    assert artifacts(workflow, "to-cng")["cng"]["s3"] == {"key": "{{workflow.name}}/{{pod.name}}/cng/"}


@pytest.mark.parametrize("owner", ["", "a/b", "..", "a b", "{{x}}", "u$1"])
def test_an_owner_is_one_plain_key_part(owner):
    with pytest.raises(ValueError, match="one plain key part"):
        owned(owner=owner)


def test_an_owners_run_needs_a_name():
    with pytest.raises(ValueError, match="needs a name"):
        owned(name=None)


@pytest.mark.parametrize("name", ["job.1", "Job-1", "job_1", "-job", "a" * 64])
def test_an_owners_run_name_is_a_dns_label(name):
    with pytest.raises(ValueError, match="a DNS label"):
        owned(name=name)


@pytest.mark.parametrize("name", ["platform", "users", "uploads"])
def test_an_owners_run_isnt_named_after_a_hosted_prefix_either(name):
    with pytest.raises(ValueError, match=f"can't be named '{name}'"):
        owned(name=name)


def test_a_run_named_platform_reads_no_keys_under_platform():
    wf = tampered("preprocess", "platform/pod/ngen-run.tgz")
    wf["metadata"]["name"] = "platform"
    assert runtime(wf).step_outputs("x") == {}


def test_an_owner_has_a_length_limit():
    with pytest.raises(ValueError, match="one plain key part"):
        owned(owner="u" * 129)


def test_keep_needs_an_owner():
    with pytest.raises(ValueError, match="keep needs an owner"):
        render(PIPELINES["hydrowf/ngiab-simulation"], ENTRY_LIST, INPUTS, ENTRYPOINTS.get, name=JOB,
               keep=["run/ngen_run"])


def test_keep_naming_a_step_whose_tool_is_missing_says_so():
    from hydrowf_core.adapters.argo import UnsupportedForArgo
    found = [x for x in ENTRY_LIST if x.id != "hydrowf/ngiab-run"]
    with pytest.raises(UnsupportedForArgo, match="ngiab-run@2.1.0 is not a registered tool"):
        render(PIPELINES["hydrowf/ngiab-simulation"], found, INPUTS, ENTRYPOINTS.get, name=JOB, owner=OWNER,
               keep=["run/ngen_run"])


def test_a_later_step_reads_an_owners_output_in_place_under_their_runs():
    workflow = rendered(linked_entries(), owner=OWNER)
    key = f"users/{OWNER}/runs/{JOB}/make/out/"
    assert json.loads(workflow["metadata"]["annotations"]["hydrowf/reads"]) == {"eval": [key]}
    assert template(workflow, "step-eval")["container"]["args"] == [f"s3://my-bucket/{key}", "/work/res"]


# ---- keep and per-artifact GC


def test_nothing_kept_intermediates_go_at_completion_pipeline_outputs_with_the_workflow():
    workflow = owned()
    assert artifacts(workflow, "preprocess")["ngen-run"]["artifactGC"] == {"strategy": "OnWorkflowCompletion"}
    assert "artifactGC" not in artifacts(workflow, "run")["ngen-run"]        # the workflow's OnWorkflowDeletion
    assert "artifactGC" not in artifacts(workflow, "to-cng")["cng"]
    assert workflow["spec"]["artifactGC"] == {"strategy": "OnWorkflowDeletion"}
    assert json.loads(workflow["metadata"]["annotations"]["hydrowf/keep"]) == []


def test_kept_outputs_are_never_collected_intermediate_or_not():
    workflow = owned(keep=["preprocess/ngen_run", "to-cng/cng"])
    assert artifacts(workflow, "preprocess")["ngen-run"]["artifactGC"] == {"strategy": "Never"}
    assert artifacts(workflow, "to-cng")["cng"]["artifactGC"] == {"strategy": "Never"}
    assert "artifactGC" not in artifacts(workflow, "run")["ngen-run"]
    assert json.loads(workflow["metadata"]["annotations"]["hydrowf/keep"]) == ["preprocess/ngen_run", "to-cng/cng"]


@pytest.mark.parametrize("name", ["run", "run/", "nope/ngen_run", "run/nope", "run/ngen_run/x", "", 7])
def test_keep_names_a_file_or_directory_output_of_a_step(name):
    with pytest.raises(BadInputs, match="keep: .* is not <step>/<output>"):
        owned(keep=[name])


def test_every_step_output_is_recorded_with_its_datatype():
    annotations = owned()["metadata"]["annotations"]
    assert json.loads(annotations["hydrowf/step-formats"]) == {
        "preprocess/ngen_run": "hydrowf/ngen-run@1.0.0", "run/ngen_run": "hydrowf/ngen-run@1.0.0",
        "to-cng/cng": "hydrowf/ngen-cng@1.0.0"}


# ---- reading them back (ArgoRuntime against the recorded run)


def recorded(annotations):
    wf = copy.deepcopy(SUCCEEDED)
    wf["metadata"]["annotations"] = {**wf["metadata"].get("annotations", {}), **annotations}
    return wf


STEP_FORMATS = {"hydrowf/step-formats": json.dumps({"preprocess/ngen_run": "ngen-run@1.0.0",
                                                    "run/ngen_run": "ngen-run@1.0.0", "to-cng/cng": "ngen-cng@1.0.0"}),
                "hydrowf/keep": json.dumps(["preprocess/ngen_run"])}


def test_step_outputs_lists_every_succeeded_steps_outputs_intermediate_ones_too():
    found = runtime(recorded(STEP_FORMATS)).step_outputs("x")
    assert set(found) == {"preprocess/ngen_run", "run/ngen_run"}     # the recorded run has no to-cng node
    assert all(url.startswith("s3://my-bucket/") for url in found.values())
    assert found["run/ngen_run"] == runtime(recorded(STEP_FORMATS)).outputs("x")["run"]


def test_a_run_rendered_before_step_formats_lists_no_step_outputs():
    assert runtime().step_outputs("x") == {}


def test_status_carries_step_formats_and_the_keep_list():
    status = runtime(recorded(STEP_FORMATS)).status("x")
    assert status.step_formats["to-cng/cng"] == "ngen-cng@1.0.0"
    assert status.keep == ["preprocess/ngen_run"]
    assert runtime().status("x").keep is None                 # rendered before keep


@pytest.mark.parametrize("annotation", ["not json", '{"a": 1}', '["no-slash"]', '["a/b/c"]', "[1]"])
def test_an_unreadable_keep_annotation_reads_as_none(annotation):
    assert keep_of({"hydrowf/keep": annotation}) is None


def test_an_empty_keep_list_is_not_a_missing_one():
    assert keep_of({"hydrowf/keep": "[]"}) == []


def tampered(step, key):
    wf = recorded(STEP_FORMATS)
    node = next(n for n in wf["status"]["nodes"].values() if n.get("displayName") == step)
    next(a for a in node["outputs"]["artifacts"] if a["name"] == "ngen-run")["s3"]["key"] = key
    return wf


@pytest.mark.parametrize("key", [
    "platform/hydrofabric/1.0.0/s1/x.gpkg",                       # someone's data, not this run's output
    f"users/other/runs/{SUCCEEDED['metadata']['name']}/preprocess/other/x",
    "users/u/runs/another-run/preprocess/ngen-run/x",
    f"{SUCCEEDED['metadata']['name']}/../users/u/data/x",
    f"users/u/runs/{SUCCEEDED['metadata']['name']}/preprocess/ngen-run",          # the folder without its "/"
    "another-run/pod/ngen-run.tgz",
    f"{SUCCEEDED['metadata']['name']}/pod/other.tgz",
    f"{SUCCEEDED['metadata']['name']}/pod/ngen-run.tgz/extra",
    "{{workflow.name}}/x/ngen-run.tgz",
])
def test_a_status_key_that_isnt_where_render_puts_the_output_is_left_out(key):
    found = runtime(tampered("preprocess", key))
    assert "preprocess/ngen_run" not in found.step_outputs("x")
    assert "run/ngen_run" in found.step_outputs("x")              # the untouched step is still there


@pytest.mark.parametrize("key", [
    f"users/u/runs/{SUCCEEDED['metadata']['name']}/preprocess/ngen-run/ngen-run.tgz",
    f"users/u/runs/{SUCCEEDED['metadata']['name']}/preprocess/ngen-run/",       # a directory output
    f"{SUCCEEDED['metadata']['name']}/preprocess/ngen-run/",
])
def test_render_s_own_layouts_are_read(key):
    assert runtime(tampered("preprocess", key)).step_outputs("x")["preprocess/ngen_run"] == f"s3://my-bucket/{key}"


@pytest.mark.parametrize("annotation", ["not json", '{"run": "ngen-run@1"}', '{"a/b/c": "x@1"}', '{"a/b": "no-at"}'])
def test_an_unreadable_step_formats_annotation_reads_as_empty(annotation):
    assert step_formats_of({"hydrowf/step-formats": annotation}) == {}

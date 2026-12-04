"""Namespaced entry ids: <namespace>/<name> (design namespaces.md)."""
import pytest
from pydantic import TypeAdapter, ValidationError
from test_argo import ENTRYPOINTS, INPUTS, ENTRY_LIST, PIPELINES

from hydrowf_core.adapters.argo import render
from hydrowf_core.adapters.argo_runtime import pipeline_of
from hydrowf_core.models import ENTRIES
from hydrowf_core.models.entries import EntryId, entry_id_of, name_of, namespace_of, ogc_id

IDS = TypeAdapter(EntryId)


@pytest.mark.parametrize("entry_id", [
    "hydrowf/ngen-run", "alice/my-basin-run", "usu-hydrology/fim.depth-grids", "a/b", "a1-b2/x.y-z",
    "a" * 39 + "/" + "b" * 63,
])
def test_an_id_is_a_namespace_and_a_name(entry_id):
    assert IDS.validate_python(entry_id) == entry_id


@pytest.mark.parametrize("entry_id", [
    "ngen-run",                          # no namespace
    "/ngen-run", "alice/", "alice//x",
    "alice/team/x",                      # one namespace only
    "Alice/x", "alice/X",                # lower case
    "al.ice/x",                          # no dots in a namespace
    "-alice/x", "alice-/x",              # a namespace starts and ends with a letter or digit
    "a" * 40 + "/x",                     # namespaces are at most 39 long
    "alice/" + "b" * 64,                 # names at most 63
    "alice/.x", "alice/-x",
    "alice/x-", "alice/x.",              # a name ends with a letter or digit (a Kubernetes label value)
    "alice/a..b", "alice/a.-b", "alice/a-.b",   # sequences a DNS name can't hold (generateName)
])
def test_anything_else_is_not_an_id(entry_id):
    with pytest.raises(ValidationError):
        IDS.validate_python(entry_id)


@pytest.mark.parametrize("namespace", ["users", "platform", "uploads", "admin", "api"])
def test_reserved_namespaces_are_refused(namespace):
    with pytest.raises(ValidationError, match="is reserved"):
        IDS.validate_python(f"{namespace}/x")


def test_the_platform_namespace_is_an_ordinary_one_here():
    """Who may publish under hydrowf/ is the registry's rule (tool-authors), not the model's."""
    assert IDS.validate_python("hydrowf/x") == "hydrowf/x"


def test_an_ids_halves_and_its_url_form():
    assert (namespace_of("alice/my.run"), name_of("alice/my.run")) == ("alice", "my.run")
    assert ogc_id("hydrowf/ngiab-simulation") == "hydrowf:ngiab-simulation"
    assert entry_id_of(ogc_id("usu-hydrology/fim.depth-grids")) == "usu-hydrology/fim.depth-grids"


@pytest.mark.parametrize("ogc", ["ngiab-simulation", "a:b:c", "hydrowf/x", ":x", "users:x", "a:x-"])
def test_an_ogc_id_that_isnt_one_entry_id_is_refused(ogc):
    with pytest.raises(ValueError):
        entry_id_of(ogc)


# ---- where ids meet names that can't hold a "/"


def test_a_run_carries_its_pipelines_id_as_two_labels():
    workflow = render(PIPELINES["hydrowf/ngiab-simulation"], ENTRY_LIST, INPUTS, ENTRYPOINTS.get)
    labels = workflow["metadata"]["labels"]
    assert (labels["hydrowf/namespace"], labels["hydrowf/pipeline"]) == ("hydrowf", "ngiab-simulation")
    assert workflow["metadata"]["generateName"] == "hydrowf-ngiab-simulation-"
    assert pipeline_of(labels) == "hydrowf/ngiab-simulation"


@pytest.mark.parametrize("labels, pipeline", [
    ({"hydrowf/namespace": "alice", "hydrowf/pipeline": "x"}, "alice/x"),
    ({"hydrowf/pipeline": "ngiab-simulation"}, "ngiab-simulation"),   # a run from before namespaces
    ({}, ""),
])
def test_a_runs_pipeline_comes_from_its_labels(labels, pipeline):
    assert pipeline_of(labels) == pipeline


# ---- hosted data lives under its id's namespace


def hosted(location, id="alice/region", version="1.0.0"):
    return {"kind": "data", "id": id, "version": version, "title": "r", "location": location,
            "type": {"id": "hydrowf/hydrofabric-gpkg", "version": "1.0.0"}}


@pytest.mark.parametrize("location", [
    "platform/alice/region/1.0.0/s1/region.gpkg",
    "users/0b9c6f7e/data/alice/region/1.0.0/s1/region.gpkg",
])
def test_a_location_names_the_ids_namespace_and_name(location):
    ENTRIES.validate_python([hosted(location)])


@pytest.mark.parametrize("location, message", [
    ("platform/region/1.0.0/s1/x", "under platform/"),                         # no namespace part: too short
    ("platform/bob/region/1.0.0/s1/x", "platform data lives under platform/alice/region/1.0.0/"),
    ("users/u1/data/region/1.0.0/s1/x", "uploaded data lives under users/<sub>/data/alice/region/1.0.0/"),
    ("users/u1/data/bob/region/1.0.0/s1/x", "uploaded data lives under users/<sub>/data/alice/region/1.0.0/"),
])
def test_a_location_under_another_namespace_is_refused(location, message):
    with pytest.raises(ValidationError, match=message):
        ENTRIES.validate_python([hosted(location)])


# ---- a tool is told a format's name, not its id


def test_formats_of_one_name_in_two_namespaces_are_refused():
    tool = {"kind": "tool", "id": "hydrowf/writer", "version": "0.1.0", "title": "w", "image": "busybox:1.36",
            "args": ["{out_format}"],
            "outputs": [{"name": "out", "type": "directory", "path": "out",
                         "formats": ["hydrowf/ngen-cng", "alice/ngen-cng"]}]}
    with pytest.raises(ValidationError, match="two datatypes of one name"):
        ENTRIES.validate_python([tool])


# ---- reading runs back


def test_listing_one_pipelines_runs_takes_its_id_not_a_bare_name():
    from test_argo_runtime import runtime
    with pytest.raises(ValueError):
        runtime().list("ngiab-simulation")          # would match nothing, silently


def test_a_namespaced_runs_status_carries_its_id():
    """The recorded run predates namespaces (its bare name is the legacy case); a run render() writes now
    carries both labels and namespaced formats."""
    import copy
    import json

    from test_argo_runtime import SUCCEEDED, runtime
    wf = copy.deepcopy(SUCCEEDED)
    wf["metadata"]["labels"] = {**wf["metadata"]["labels"], "hydrowf/namespace": "hydrowf"}
    wf["metadata"]["annotations"] = {**wf["metadata"].get("annotations", {}),
                                     "hydrowf/formats": json.dumps({"run": "hydrowf/ngen-run@1.0.0"})}
    status = runtime(wf).status("x")
    assert status.pipeline == "hydrowf/ngiab-simulation"
    assert status.formats == {"run": "hydrowf/ngen-run@1.0.0"}
    assert runtime().status("x").pipeline == "ngiab-simulation"      # the legacy run: its bare name

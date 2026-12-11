"""Registered data sources as step inputs: external URLs, hosted STAC data at its location, Iceberg (not yet).

A data source is one copy of a datatype (its `type`); tool parameters name datatypes."""
import copy
import re

import pytest
from pydantic import ValidationError

from hydrowf_core.adapters.argo import BadInputs, UnsupportedForArgo, render
from hydrowf_core.models import ENTRIES, EntryRef, Pipeline, Parameter
from hydrowf_core.registry import check

URL = "https://noaa-nwm-retrospective-3-0-pds.s3.amazonaws.com/CONUS/zarr/chrtout.zarr"
LOCATION = "platform/hydrowf/conus-gpkg/2.2.0/s1/conus_nextgen.gpkg"


def ns(name):
    """A test's short name as an entry id in the platform's namespace: hydrowf/gpkg -> hydrowf/gpkg."""
    return name if "/" in name else f"hydrowf/{name}"


def datatype(id, storage):
    return {"kind": "datatype", "id": ns(id), "version": "1.0.0", "title": id, "storage": storage}


def data(id, version, type_id, **place):
    return {"kind": "data", "id": ns(id), "version": version, "title": id,
            "type": {"id": ns(type_id), "version": "1.0.0"}, **place}


DATATYPES = {
    "nwm-zarr": datatype("nwm-zarr", {"driver": "external", "format": "zarr"}),
    "gpkg": datatype("gpkg", {"driver": "stac", "format": "other"}),
    "hf": datatype("hf", {"driver": "iceberg", "tables": {}}),
    "result": datatype("result", {"driver": "stac", "format": "other"}),
}
EXTERNAL = data("nwm-retro", "1.0.0", "nwm-zarr", url=URL)
HOSTED = data("conus-gpkg", "2.2.0", "gpkg", location=LOCATION)
ICEBERG = data("hf-tables", "1.0.0", "hf", tables={})
DATA = {"nwm-retro": EXTERNAL, "conus-gpkg": HOSTED, "hf-tables": ICEBERG}
TYPE_OF = {"nwm-retro": "nwm-zarr", "conus-gpkg": "gpkg", "hf-tables": "hf"}


def reader(param_type, datatype_id, network=False):
    """A tool with one input `src` of `param_type` carrying `datatype_id`, passed as its only argument."""
    param = {"name": "src", "type": param_type, "data": ns(datatype_id)}
    if param_type in ("file", "directory"):
        param["path"] = "in/src"
    return {"kind": "tool", "id": "hydrowf/reader", "version": "0.1.0", "title": "r", "image": "busybox:1.36",
            "command": ["read"], "args": ["{src}"], "network": network, "inputs": [param],
            "outputs": [{"name": "out", "type": "file", "data": "hydrowf/result", "path": "out.txt"}]}


def registry(param_type, source, param_data=None, network=False, location=None, version="1.0.0"):
    """Datatypes, data sources, the reader tool (its parameter carries `param_data`, default: `source`'s datatype),
    and a one-step pipeline feeding data source `source` (id@`version`, default its own) to it; `location`
    replaces the hosted data's."""
    found = copy.deepcopy(DATA)
    if location:
        found["conus-gpkg"]["location"] = location
    version = DATA[source]["version"] if source in DATA else version
    pipeline = {"kind": "pipeline", "id": "hydrowf/p", "version": "0.1.0", "title": "p",
                "steps": [{"name": "read", "tool": {"id": "hydrowf/reader", "version": "0.1.0"},
                           "inputs": {"src": {"data": {"id": ns(source), "version": version}}}}],
                "outputs": {"out": {"step": "read", "output": "out"}}}
    tool = reader(param_type, param_data or TYPE_OF.get(source, source), network)
    return ENTRIES.validate_python(list(DATATYPES.values()) + list(found.values()) + [tool, pipeline])


def pipeline_of(entries):
    return next(x for x in entries if isinstance(x, Pipeline))


def step_template(workflow):
    return next(t for t in workflow["spec"]["templates"] if t["name"] == "step-read")


def task(workflow):
    return workflow["spec"]["templates"][0]["dag"]["tasks"][0]


# ---- the models


@pytest.mark.parametrize("location", [
    "conus.gpkg", "managed/conus-gpkg/2.2.0/x", "platform", "platform/hydrowf/conus-gpkg/2.2.0/", "platform/../users/x",
    "platform//conus-gpkg/2.2.0/x", "platform/hydrowf/conus-gpkg/2.2.0/a b", "platform/{{x}}/2.2.0/x",
    "/platform/conus-gpkg/2.2.0/x", "platform/./conus-gpkg/2.2.0/x",
    "users/u1/uploads/up1/x/y", "uploads/u1/up1/x/y", "users/u1/other/a/b/c", "users/u1/data/hydrowf/conus-gpkg/2.2.0",
    "users/u1/runs/j/s/", "platform/hydrowf/conus-gpkg/2.2.0",
])
def test_a_location_is_a_plain_key_where_hosted_data_lives(location):
    bad = copy.deepcopy(HOSTED)
    bad["location"] = location
    with pytest.raises(ValidationError, match="location .*: (a plain key )?under platform/"):
        ENTRIES.validate_python([bad])


@pytest.mark.parametrize("location", [
    "platform/hydrowf/conus-gpkg/2.2.0/s1/", "platform/hydrowf/conus-gpkg/2.2.0/s1/conus.gpkg",
    "users/u1/data/hydrowf/conus-gpkg/2.2.0/s1/conus.gpkg", "users/u1/runs/job-1/subset/region/region.gpkg",
])
def test_a_location_may_be_platform_data_an_upload_or_a_jobs_output(location):
    ok = copy.deepcopy(HOSTED)
    ok["location"] = location
    ENTRIES.validate_python([ok])


@pytest.mark.parametrize("location, message", [
    ("platform/hydrowf/other/2.2.0/s1/x", "platform data lives under platform/hydrowf/conus-gpkg/2.2.0/"),
    ("platform/hydrowf/conus-gpkg/1.0.0/s1/x", "platform data lives under platform/hydrowf/conus-gpkg/2.2.0/"),
    ("users/u1/data/hydrowf/other/2.2.0/s1/x", "uploaded data lives under users/<sub>/data/hydrowf/conus-gpkg/2.2.0/"),
])
def test_a_location_names_its_own_data_source(location, message):
    bad = copy.deepcopy(HOSTED)
    bad["location"] = location
    with pytest.raises(ValidationError, match=re.escape(message)):
        ENTRIES.validate_python([bad])


@pytest.mark.parametrize("places", [{}, {"location": LOCATION, "url": URL}, {"url": URL, "tables": {}}])
def test_data_is_at_exactly_one_place(places):
    bad = {k: v for k, v in HOSTED.items() if k != "location"} | places
    with pytest.raises(ValidationError, match="exactly one of location, url or tables"):
        ENTRIES.validate_python([bad])


def test_data_needs_a_type_and_a_datatype_has_no_place():
    untyped = {k: v for k, v in HOSTED.items() if k != "type"}
    with pytest.raises(ValidationError, match="type\n  Field required"):
        ENTRIES.validate_python([untyped])
    placed = DATATYPES["gpkg"] | {"location": LOCATION}
    with pytest.raises(ValidationError, match="Extra inputs are not permitted"):
        ENTRIES.validate_python([placed])


RUN_KEY = "users/u1/runs/job-1/subset/region/region.gpkg"
PRODUCED = {"job": "job-1", "pipeline": {"id": "hydrowf/p", "version": "0.1.0"}, "step": "subset", "output": "region"}


LSTM = {"id": "hydrowf/lstm-realization", "version": "0.1.0"}


def test_produced_by_names_the_configs_the_job_used_and_without_them_is_stored_as_before():
    kept = copy.deepcopy(HOSTED) | {"location": RUN_KEY, "produced_by": PRODUCED | {"configs": [LSTM]}}
    assert ENTRIES.validate_python([kept])[0].produced_by.configs[0].key() == ("hydrowf/lstm-realization", "0.1.0")
    before = copy.deepcopy(HOSTED) | {"location": RUN_KEY, "produced_by": PRODUCED}
    assert "configs" not in ENTRIES.validate_python([before])[0].produced_by.model_dump(exclude_none=True)


@pytest.mark.parametrize("configs, problem", [([], "at least 1 item"), ([LSTM] * 65, "at most 64 items"),
                                              (["hydrowf/lstm-realization@0.1.0"], "valid dictionary")],
                         ids=["empty", "too many", "not a reference"])
def test_produced_by_configs_are_one_to_64_references(configs, problem):
    kept = copy.deepcopy(HOSTED) | {"location": RUN_KEY, "produced_by": PRODUCED | {"configs": configs}}
    with pytest.raises(ValidationError, match=problem):
        ENTRIES.validate_python([kept])


def test_produced_by_maps_an_underscore_output_to_its_dashed_folder():
    kept = copy.deepcopy(HOSTED) | {"location": "users/u1/runs/job-1/run/ngen-run/ngen-run.tgz",
                                    "produced_by": PRODUCED | {"step": "run", "output": "ngen_run"}}
    assert ENTRIES.validate_python([kept])[0].produced_by.output == "ngen_run"
    kept["location"] = "users/u1/runs/job-1/run/ngen_run/ngen-run.tgz"
    with pytest.raises(ValidationError, match="run/ngen-run/"):
        ENTRIES.validate_python([kept])


def test_a_copy_of_a_tgz_datatype_is_at_a_tgz_key():
    entries = registry("directory", "conus-gpkg", location="platform/hydrowf/conus-gpkg/2.2.0/s1/conus.gpkg")
    entries = [x.model_copy(update={"storage": x.storage.model_copy(update={"archive": "tgz"})})
               if x.id == "hydrowf/gpkg" else x for x in entries]
    assert ("data hydrowf/conus-gpkg@2.2.0: hydrowf/gpkg keeps each copy as one .tgz, so its location ends in .tgz, "
            "not 'platform/hydrowf/conus-gpkg/2.2.0/s1/conus.gpkg'") in check(entries)


def test_produced_by_names_the_job_step_its_location_is_under():
    kept = copy.deepcopy(HOSTED) | {"location": RUN_KEY, "produced_by": PRODUCED | {"key": "a" * 64}}
    assert ENTRIES.validate_python([kept])[0].produced_by.key == "a" * 64


@pytest.mark.parametrize("location, produced, message", [
    (RUN_KEY, PRODUCED | {"job": "job-2"}, "produced_by names job job-2"),
    (RUN_KEY, PRODUCED | {"step": "other"}, "step other"),
    (RUN_KEY, PRODUCED | {"output": "graph"}, "output graph"),
    (LOCATION, PRODUCED, "produced_by goes with a job's output location"),
    (None, PRODUCED, "produced_by goes with a job's output location"),
    (RUN_KEY, PRODUCED | {"key": "not-a-sha"}, "String should match pattern"),
], ids=["other-job", "other-step", "other-output", "platform-location", "a-url", "bad-key"])
def test_produced_by_must_agree_with_the_location(location, produced, message):
    bad = copy.deepcopy(HOSTED) | {"location": location, "produced_by": produced}
    if location is None:
        bad = {k: v for k, v in bad.items() if k != "location"}
        bad |= {"type": {"id": "hydrowf/nwm-zarr", "version": "1.0.0"}, "url": URL}
    with pytest.raises(ValidationError, match=re.escape(message)):
        ENTRIES.validate_python([bad])


def test_an_extent_is_a_wgs84_box_and_a_period():
    ok = copy.deepcopy(EXTERNAL) | {"extent": {"bbox": [-125, 24, -66, 50], "start_datetime": "1979-02-01T00:00:00Z",
                                               "end_datetime": "2023-01-31T23:00:00Z"}}
    assert ENTRIES.validate_python([ok])[0].extent.bbox == (-125, 24, -66, 50)


@pytest.mark.parametrize("extent, message", [
    ({"bbox": [10, 0, -10, 1]}, "west <= east"),
    ({"bbox": [0, 0, 200, 1]}, "west <= east"),
    ({"bbox": [0, 5, 1, 1]}, "south <= north"),
    ({"start_datetime": "2020-01-01T00:00:00Z"}, "go together"),
    ({"start_datetime": "2021-01-01T00:00:00Z", "end_datetime": "2020-01-01T00:00:00Z"}, "is after"),
    ({"start_datetime": "2020-01-01T00:00:00", "end_datetime": "2021-01-01T00:00:00"}, "timezone"),
])
def test_a_bad_extent_is_refused(extent, message):
    bad = copy.deepcopy(EXTERNAL) | {"extent": extent}
    with pytest.raises(ValidationError, match=message):
        ENTRIES.validate_python([bad])


@pytest.mark.parametrize("url", [
    "https://example.org/{{workflow.name}}.zarr", "https://example.org/$(HOME).zarr",
    "https://example.org/a b.zarr", "https://example.org/a\n.zarr",
])
def test_an_external_url_holds_nothing_a_command_line_would_expand(url):
    bad = copy.deepcopy(EXTERNAL) | {"url": url}
    with pytest.raises(ValidationError, match="may not hold"):
        ENTRIES.validate_python([bad])


# ---- the registry checks


@pytest.mark.parametrize("param_type, source, network", [
    ("dataset", "nwm-retro", True),
    ("file", "conus-gpkg", False),
    ("dataset", "hf-tables", False),                  # wired right; whether a runtime reads it is render's call
], ids=["external-dataset", "hosted-file", "iceberg-dataset"])
def test_a_data_source_feeds_the_params_its_driver_serves(param_type, source, network):
    assert check(registry(param_type, source, network=network)) == []


@pytest.mark.parametrize("param_type, source, param_data, network, message", [
    ("dataset", "nwm-retro", None, False, "external data hydrowf/nwm-retro is read from the internet: "
                                          "hydrowf/reader must declare network: true"),
    ("file", "nwm-retro", None, True, "external data hydrowf/nwm-retro is read in place: it feeds a dataset parameter, "
                                      "not a file parameter"),
    ("file", "result", None, False, "hydrowf/result@1.0.0 is not a registered data source"),
    ("file", "hf-tables", None, False, "iceberg data hydrowf/hf-tables is read in place: it feeds a dataset parameter, "
                                       "not a file parameter"),
    ("file", "nwm-retro", "gpkg", False,
     "data hydrowf/nwm-retro is hydrowf/nwm-zarr, the parameter wants hydrowf/gpkg"),
    ("directory", "conus-gpkg", None, False,
     f"data hydrowf/conus-gpkg is a file ({LOCATION}), the parameter wants a directory"),
], ids=["external-without-network", "external-to-file", "a-datatype-by-id", "iceberg-to-file", "other-datatype",
        "hosted-file-to-directory"])
def test_a_data_source_on_a_param_its_driver_cant_serve_is_a_problem(param_type, source, param_data, network, message):
    problems = check(registry(param_type, source, param_data, network))
    assert problems == [f"pipeline hydrowf/p@0.1.0: step read.src: {message}"]


@pytest.mark.parametrize("change, message", [
    ({"type": EntryRef(id="hydrowf/gpkg", version="9.9.9")}, "type hydrowf/gpkg@9.9.9 is not a registered datatype"),
    ({"type": EntryRef(id="hydrowf/nwm-retro", version="1.0.0")},
     "type hydrowf/nwm-retro@1.0.0 is not a registered datatype"),
    ({"type": EntryRef(id="hydrowf/nwm-zarr", version="1.0.0")},
     "hydrowf/nwm-zarr is external data, which is at a `url`, not a `location`"),
], ids=["missing-version", "data-as-type", "place-of-another-driver"])
def test_a_data_source_fits_its_datatype(change, message):
    entries = registry("file", "conus-gpkg")
    entries = [x.model_copy(update=change) if x.id == "hydrowf/conus-gpkg" else x for x in entries]
    assert f"data hydrowf/conus-gpkg@2.2.0: {message}" in check(entries)


def test_iceberg_data_has_its_datatypes_tables():
    entries = registry("dataset", "hf-tables")
    entries = [x.model_copy(update={"tables": {"network": "hf.network"}}) if x.id == "hydrowf/hf-tables" else x
               for x in entries]
    assert "data hydrowf/hf-tables@1.0.0: its tables ['network'] are not hydrowf/hf's []" in check(entries)


def test_a_param_names_a_datatype_not_data():
    entries = registry("file", "conus-gpkg", param_data="conus-gpkg")
    assert ("tool hydrowf/reader@0.1.0: parameter src: 'hydrowf/conus-gpkg' is not a registered datatype"
            in check(entries))


# ---- rendering


def test_external_data_gives_the_tool_its_url():
    entries = registry("dataset", "nwm-retro", network=True)
    workflow = render(pipeline_of(entries), entries, {})
    assert step_template(workflow)["container"]["args"] == [URL]
    assert "arguments" not in task(workflow)                 # nothing staged: read in place


@pytest.mark.parametrize("param_type, location", [
    ("file", LOCATION),
    ("directory", "platform/hydrowf/conus-gpkg/2.2.0/s1/"),
], ids=["file", "folder"])
def test_hosted_data_is_staged_from_its_location(param_type, location):
    entries = registry(param_type, "conus-gpkg", location=location)
    assert check(entries) == []
    workflow = render(pipeline_of(entries), entries, {})
    assert task(workflow)["arguments"]["artifacts"] == [{"name": "src", "s3": {"key": location}}]
    assert step_template(workflow)["container"]["args"] == ["/work/in/src"]


@pytest.mark.parametrize("param_type, source, param_data, network, message", [
    ("dataset", "nwm-retro", None, False, "reader must declare network: true"),
    ("file", "nwm-retro", None, True,
     "external data hydrowf/nwm-retro is read in place: it feeds a dataset parameter"),
    ("file", "nwm-retro", "gpkg", False,
     "data hydrowf/nwm-retro is hydrowf/nwm-zarr, the parameter wants hydrowf/gpkg"),
], ids=["external-without-network", "external-to-file", "other-datatype"])
def test_render_refuses_what_check_refuses(param_type, source, param_data, network, message):
    entries = registry(param_type, source, param_data, network)     # render doesn't rely on check having run
    with pytest.raises(UnsupportedForArgo, match=r"^step read\.src: .*" + re.escape(message)):
        render(pipeline_of(entries), entries, {})


@pytest.mark.parametrize("missing", ["nwm-retro", "nwm-zarr"])
def test_an_unregistered_data_source_or_datatype_is_never_rendered(missing):
    entries = [x for x in registry("dataset", "nwm-retro", network=True) if x.id != ns(missing)]
    message = ("hydrowf/nwm-retro@1.0.0 is not a registered data source" if missing == "nwm-retro"
               else "type hydrowf/nwm-zarr@1.0.0 is not a registered datatype")
    with pytest.raises(UnsupportedForArgo, match=re.escape(message)):
        render(pipeline_of(entries), entries, {})


def test_iceberg_data_has_no_argo_driver_yet():
    entries = registry("dataset", "hf-tables")
    with pytest.raises(UnsupportedForArgo, match="hydrowf/hf-tables is iceberg data: Argo has no driver for it"):
        render(pipeline_of(entries), entries, {})


def test_a_callers_dataset_input_is_an_s3_key_not_a_url_of_their_choosing():
    entries = registry("dataset", "nwm-retro", network=True)
    ds = Parameter(name="ds", type="dataset", data="hydrowf/nwm-zarr")
    pipeline = pipeline_of(entries).model_copy(update={"inputs": [ds]})
    with pytest.raises(BadInputs, match="is an s3://<bucket>/<key> URL"):
        render(pipeline, entries, {"ds": "https://my-lab.org/data.zarr"})


def test_check_reports_an_unregistered_data_source():
    entries = [x for x in registry("dataset", "nwm-retro", network=True)
               if x.id not in ("hydrowf/nwm-retro", "hydrowf/nwm-zarr")]
    assert check(entries) == ["tool hydrowf/reader@0.1.0: parameter src: 'hydrowf/nwm-zarr' is not a registered "
                              "datatype",
                              "pipeline hydrowf/p@0.1.0: step read.src: hydrowf/nwm-retro@1.0.0 is not a registered "
                              "data source"]


def test_a_scalar_param_cant_take_a_data_source():
    entries = registry("dataset", "nwm-retro", network=True)
    tool = next(x for x in entries if x.id == "hydrowf/reader")
    tool = tool.model_copy(update={"inputs": [Parameter(name="src", type="string")]})
    entries = [tool if x.id == "hydrowf/reader" else x for x in entries]
    assert check(entries) == ["pipeline hydrowf/p@0.1.0: step read.src: a string parameter can't take a data source"]


def test_an_external_url_reaches_env_as_is():
    entries = registry("dataset", "nwm-retro", network=True)
    tool = next(x for x in entries if x.id == "hydrowf/reader").model_copy(update={"args": [], "env": {"SRC": "{src}"}})
    entries = [tool if x.id == "hydrowf/reader" else x for x in entries]
    container = step_template(render(pipeline_of(entries), entries, {}))["container"]
    assert container["env"] == [{"name": "SRC", "value": URL}]


@pytest.mark.parametrize("url", [
    "https://minio:9000/bucket/x.zarr", "https://argo-server.argo.svc.cluster.local/x",
    "https://metadata.google.internal/x", "https://printer.local/x",
    "https://minio.minio.svc.cluster.local./x", "https://localhost./x", "https://10.0.0.1./x",   # absolute names
])
def test_an_external_https_url_names_a_public_host(url):
    bad = copy.deepcopy(EXTERNAL) | {"url": url}
    with pytest.raises(ValidationError, match="is not a public host|is a numeric host|is not a public address"):
        ENTRIES.validate_python([bad])


def test_an_s3_bucket_name_is_not_a_host_name():
    one_label = copy.deepcopy(EXTERNAL) | {"url": "s3://noaa-nwm-retrospective-3-0-pds/CONUS/zarr/chrtout.zarr"}
    ENTRIES.validate_python([one_label])


@pytest.mark.parametrize("url", ["https://example.org/a\x7f.zarr", "https://example.org/a\x85.zarr",
                                 "https://exa\tmple.org/x"])
def test_control_characters_are_refused_before_the_host_is_read(url):
    bad = copy.deepcopy(EXTERNAL) | {"url": url}
    with pytest.raises(ValidationError, match="may not hold"):
        ENTRIES.validate_python([bad])


@pytest.mark.parametrize("field, value", [
    ("url", "https://example.org/" + "a" * 2048),
    ("location", "platform/hydrowf/conus-gpkg/2.2.0/" + "a" * 1024),
])
def test_urls_and_locations_have_a_length_limit(field, value):
    bad = copy.deepcopy(EXTERNAL if field == "url" else HOSTED) | {field: value}
    with pytest.raises(ValidationError, match="at most"):
        ENTRIES.validate_python([bad])


@pytest.mark.parametrize("name", ["platform", "users", "uploads"])
def test_no_workflow_is_named_after_a_hosted_prefix(name):
    entries = registry("file", "conus-gpkg")
    with pytest.raises(ValueError, match=f"can't be named '{name}'"):
        render(pipeline_of(entries), entries, {}, name=name)


def with_type_pattern(entries, type_id, pattern):
    """`entries` with the pinned (1.0.0) version of datatype `type_id` carrying `pattern`."""
    return [x.model_copy(update={"pattern": pattern}) if x.id == ns(type_id) and x.version == "1.0.0" else x
            for x in entries]


def test_a_hosted_data_source_matches_its_datatypes_pattern_by_its_key():
    entries = with_type_pattern(registry("file", "conus-gpkg"), "gpkg", r".+\.gpkg")    # conus_nextgen.gpkg
    assert check(entries) == []
    render(pipeline_of(entries), entries, {})
    wrong = with_type_pattern(registry("file", "conus-gpkg"), "gpkg", r".+\.gpickle")
    [problem] = [p for p in check(wrong) if p.startswith("data hydrowf/conus-gpkg@2.2.0")]   # and its readers'
    assert f"its location '{LOCATION}' does not match .+\\.gpickle, hydrowf/gpkg@1.0.0's pattern" in problem
    with pytest.raises(UnsupportedForArgo, match="does not match"):            # a step can't read it either
        render(pipeline_of(wrong), wrong, {})


def test_an_external_data_source_matches_its_datatypes_pattern_by_its_url():
    external = registry("dataset", "nwm-retro", network=True)      # read from the internet: the tool says so
    assert check(with_type_pattern(external, "nwm-zarr", r"https://.+\.zarr")) == []
    [problem] = [p for p in check(with_type_pattern(external, "nwm-zarr", r".+\.nc")) if p.startswith("data ")]
    assert f"its url '{URL}' does not match" in problem


def test_iceberg_data_has_no_path_to_match():
    assert check(with_type_pattern(registry("dataset", "hf-tables"), "hf", "never-matches")) == []


def test_data_keeps_the_rules_of_the_datatype_version_it_names():
    """A newer datatype version's pattern doesn't reach data published against an older one (data never changes)."""
    entries = registry("file", "conus-gpkg")
    gpkg = next(x for x in entries if x.id == ns("gpkg"))
    newer = [*entries, gpkg.model_copy(update={"version": "1.1.0", "pattern": r".+\.gpickle"})]
    assert check(newer) == []

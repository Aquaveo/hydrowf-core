import json
import re
from pathlib import Path

import pytest
import yaml

from hydrowf_core.adapters.ogc import S3_URI, param_schema, process_description
from hydrowf_core.models import ENTRIES, Pipeline
from hydrowf_core.models.entries import CONFIG_REF, Parameter, anchored

FIXTURES = Path(__file__).parent / "fixtures"
ENTRY_LIST = ENTRIES.validate_python(yaml.safe_load((FIXTURES / "entries.yaml").read_text()))
PIPELINES = {x.id: x for x in ENTRY_LIST if isinstance(x, Pipeline)}
S3 = {"type": "string", "format": "uri", "pattern": S3_URI}


def test_simulation_has_the_expected_description():
    expected = json.loads((FIXTURES / "ogc" / "ngiab-simulation.json").read_text())
    assert process_description(PIPELINES["hydrowf/ngiab-simulation"], ENTRY_LIST) == expected


@pytest.mark.parametrize("param, schema", [
    ({"name": "x", "type": "string"}, {"type": "string"}),
    ({"name": "x", "type": "string", "default": "a"}, {"type": "string", "default": "a"}),
    ({"name": "x", "type": "string", "pattern": r"gage-\d+|cat-\d+"},
     {"type": "string", "pattern": r"^(?:gage-\d+|cat-\d+)$"}),          # anchored: JSON Schema's aren't
    ({"name": "x", "type": "int", "default": 6}, {"type": "integer", "default": 6}),
    ({"name": "x", "type": "float"}, {"type": "number"}),
    ({"name": "x", "type": "boolean", "default": False}, {"type": "boolean", "default": False}),
    ({"name": "x", "type": "enum", "symbols": ["nwm", "aorc"], "default": "nwm"},
     {"type": "string", "enum": ["nwm", "aorc"], "default": "nwm"}),
    ({"name": "x", "type": "file", "data": "hydrowf/d"}, S3),
    ({"name": "x", "type": "directory", "data": "hydrowf/d"}, S3),
])
def test_param_schema(param, schema):
    assert param_schema(Parameter.model_validate(param)) == schema


def test_s3_pattern_accepts_any_bucket_and_rejects_other_schemes():
    pattern = re.compile(S3_URI)
    assert pattern.match("s3://my-bucket/hydrofabric/v2.2/conus_nextgen.gpkg")
    assert pattern.match("s3://noaa-nwm-retrospective-3-0-pds/CONUS/zarr/forcing/")
    assert not pattern.match("https://example.org/conus_nextgen.gpkg")
    assert not pattern.match("s3://bucket-only")


def test_a_dataset_input_is_an_s3_key_like_a_file():
    pipeline = PIPELINES["hydrowf/ngiab-simulation"].model_copy(deep=True)
    pipeline.inputs[3] = Parameter(name="hydrofabric", type="dataset", data="hydrowf/hydrofabric")
    schema = process_description(pipeline, ENTRY_LIST)["inputs"]["hydrofabric"]["schema"]
    assert schema == {"type": "string", "format": "uri", "pattern": S3_URI}


def test_step_defaults_the_pipeline_does_not_expose_stay_hidden():
    inputs = process_description(PIPELINES["hydrowf/ngiab-simulation"], ENTRY_LIST)["inputs"]
    assert "source" not in inputs and "precip_max_gap" not in inputs    # ngiab-preprocess defaults


def with_tool_pattern(tool_id, param_name, pattern, entries=ENTRY_LIST):
    return [x.model_copy(update={"inputs": [p.model_copy(update={"pattern": pattern}) if p.name == param_name else p
                                            for p in x.inputs]}) if x.id == tool_id else x for x in entries]


def test_a_pipeline_input_publishes_the_pattern_of_the_tool_param_it_feeds():
    entries = with_tool_pattern("hydrowf/ngiab-preprocess", "feature", "gage-[0-9]+")
    schema = process_description(PIPELINES["hydrowf/ngiab-simulation"], entries)["inputs"]["feature"]["schema"]
    assert schema == {"type": "string", "pattern": "^(?:gage-[0-9]+)$"}


def test_a_file_input_publishes_its_datatypes_pattern_beside_the_s3_one():
    gpkg = next(x for x in ENTRY_LIST if x.id == "hydrowf/hydrofabric-gpkg")
    entries = [*ENTRY_LIST, gpkg.model_copy(update={"version": "1.1.0", "pattern": r".+\.gpkg"})]
    schema = process_description(PIPELINES["hydrowf/ngiab-simulation"], entries)["inputs"]["hydrofabric"]["schema"]
    assert schema == {**S3, "allOf": [{"pattern": r"^(?:.+\.gpkg)$"}]}


def test_a_pattern_on_both_a_file_param_and_its_datatype_is_published_once():
    gpkg = next(x for x in ENTRY_LIST if x.id == "hydrowf/hydrofabric-gpkg")
    entries = with_tool_pattern("hydrowf/ngiab-preprocess", "hydrofabric", r".+\.gpkg",
                                [*ENTRY_LIST, gpkg.model_copy(update={"version": "1.1.0", "pattern": r".+\.gpkg"})])
    schema = process_description(PIPELINES["hydrowf/ngiab-simulation"], entries)["inputs"]["hydrofabric"]["schema"]
    assert schema["allOf"] == [{"pattern": r"^(?:.+\.gpkg)$"}]


def test_a_value_bound_by_two_patterns_publishes_both():
    entries = with_tool_pattern("hydrowf/ngiab-preprocess", "feature", "gage-[0-9]+")
    pipeline = PIPELINES["hydrowf/ngiab-simulation"]
    own = [p.model_copy(update={"pattern": "[a-z0-9-]{1,20}"}) if p.name == "feature" else p for p in pipeline.inputs]
    schema = process_description(pipeline.model_copy(update={"inputs": own}), entries)["inputs"]["feature"]["schema"]
    assert schema == {"type": "string", "allOf": [{"pattern": "^(?:[a-z0-9-]{1,20})$"},
                                                  {"pattern": "^(?:gage-[0-9]+)$"}]}


# ---- config inputs (design configs.md 5)

EVAL = [{"id": "alice/eval", "version": "1.0.0"}, {"id": "alice/eval", "version": "2.0.0"}]
CONFIG_INPUT = {"name": "settings", "type": "config", "schemas": EVAL, "description": "Evaluation settings."}


@pytest.mark.parametrize("value, fits", [
    ("alice/quick@0.1.0", True), ("hydrowf/ngen.lstm@10.0.3", True),
    ("alice/quick", False), ("alice@0.1.0", False), ("Alice/quick@0.1.0", False), ("alice/quick@0.1", False),
    ("alice/quick@0.1.0 ", False), ("s3://b/k", False), ("alice/quick@\u0661.0.0", False),
])
def test_a_config_input_is_the_config_to_use(value, fits):
    schema = param_schema(Parameter.model_validate(CONFIG_INPUT))
    assert schema["type"] == "string"
    assert bool(re.search(schema["pattern"], value)) is fits


@pytest.mark.parametrize("optional", [False, True])
def test_a_config_input_names_the_schemas_it_accepts(optional):
    entries = ENTRIES.validate_python([
        *({"kind": "schema", "id": ref["id"], "version": ref["version"], "title": "eval",
           "json_schema": {"type": "object"}} for ref in EVAL),
        {"kind": "tool", "id": "alice/evaluate", "version": "0.1.0", "title": "evaluate", "image": "busybox:1.36",
         "args": ["{settings}"], "inputs": [{k: v for k, v in CONFIG_INPUT.items() if k != "description"}]},
        {"kind": "pipeline", "id": "alice/eval-run", "version": "0.1.0", "title": "run",
         "inputs": [{**CONFIG_INPUT, "optional": optional}],
         "steps": [{"name": "s", "tool": {"id": "alice/evaluate", "version": "0.1.0"},
                    "inputs": {"settings": {"input": "settings"}}}]}])
    described = process_description(entries[-1], entries)["inputs"]["settings"]
    assert described["x-hydrowf-schemas"] == ["alice/eval@1.0.0", "alice/eval@2.0.0"]
    assert described["description"] == ("Evaluation settings. (a config following alice/eval@1.0.0 or "
                                        "alice/eval@2.0.0)")
    assert described["minOccurs"] == (0 if optional else 1)
    assert described["schema"] == {"type": "string", "pattern": anchored(CONFIG_REF)}

import json
import re
from pathlib import Path

import pytest
import yaml

from hydrowf_core.adapters.ogc import S3_URI, param_schema, process_description
from hydrowf_core.models import ENTRIES, Pipeline
from hydrowf_core.models.entries import Parameter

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

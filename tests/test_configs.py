"""Schema and config entries, config parameters and ConfigInput (design configs.md)."""
import pytest
from jsonschema import Draft202012Validator
from pydantic import ValidationError

from hydrowf_core.adapters.argo import UnsupportedForArgo, render
from hydrowf_core.config_text import ConfigTextError, load_config_text
from hydrowf_core.models import ENTRIES, Config, ConfigSchema, Parameter, Tool
from hydrowf_core.models.entries import MAX_CONFIG_BYTES, MAX_JSON_DEPTH, MAX_STEPS, config_problems
from hydrowf_core.registry.validate import check

RULES = {"type": "object", "required": ["metrics"], "additionalProperties": False,
         "properties": {"metrics": {"type": "array", "items": {"enum": ["kge", "nse"]}, "minItems": 1},
                        "gage": {"type": "string", "pattern": "^[0-9]{8}$"}}}
SCHEMA = {"kind": "schema", "id": "hydrowf/eval", "version": "1.0.0", "title": "evaluation", "json_schema": RULES}
SCHEMA_2 = {**SCHEMA, "version": "2.0.0"}
EVAL_1 = {"id": "hydrowf/eval", "version": "1.0.0"}
EVAL_2 = {"id": "hydrowf/eval", "version": "2.0.0"}
CONFIG = {"kind": "config", "id": "alice/quick", "version": "0.1.0", "title": "quick", "type": EVAL_1,
          "value": {"metrics": ["kge"], "gage": "01073000"}}
CONFIG_REF = {"id": "alice/quick", "version": "0.1.0"}
CONFIG_PARAM = {"name": "settings", "type": "config", "schemas": [EVAL_1]}
TOOL = {"kind": "tool", "id": "hydrowf/t", "version": "0.1.0", "title": "t", "image": "busybox:1.36",
        "args": ["--settings", "{settings}"], "inputs": [CONFIG_PARAM]}


def schema(json_schema):
    return ConfigSchema.model_validate({**SCHEMA, "json_schema": json_schema})


def pipeline(source, inputs=()):
    return {"kind": "pipeline", "id": "hydrowf/p", "version": "0.1.0", "title": "p", "inputs": list(inputs),
            "steps": [{"name": "s", "tool": {"id": "hydrowf/t", "version": "0.1.0"}, "inputs": {"settings": source}}]}


def problems(*entries):
    return check(ENTRIES.validate_python(list(entries)))


# ------------------------------------------------------------------ schemas

def test_a_schema_of_an_object_is_accepted():
    assert schema(RULES).json_schema == RULES


@pytest.mark.parametrize("bad, message", [
    ({"type": "array"}, "type: object"),
    ({"type": "object", "$schema": "http://json-schema.org/draft-07/schema#"}, "draft 2020-12"),
    ({"type": "object", "$id": "https://example.org/s"}, "$id is not allowed"),
    ({"type": "object", "$defs": {"a": {"$anchor": "a"}}}, "$anchor is not allowed"),
    ({"type": "object", "patternProperties": {"^a": {}}}, "propertyNames"),
    ({"type": "object", "unevaluatedProperties": False}, "unevaluatedProperties is not allowed"),
    ({"type": "object", "properties": {"a": {"type": "array", "uniqueItems": True}}}, "uniqueItems is not allowed"),
    ({"type": "object", "properties": {"a": {"$ref": "https://example.org/s.json"}}}, "#/$defs/<name>"),
    ({"type": "object", "properties": {"a": {"$ref": "#/$defs/missing"}}}, "#/$defs/<name>"),
    ({"type": "object", "$ref": "#"}, "#/$defs/<name>"),
    ({"type": "object", "required": ["a"], "properties": {"a": {"$ref": "#/required"}}}, "#/$defs/<name>"),
    ({"type": "object", "$defs": {"a": {"$ref": "#/$defs/b"}, "b": {"items": {"$ref": "#/$defs/a"}}}}, "cycle"),
    ({"type": "object", "properties": {f"p{i}": {"type": "string", "pattern": f"^{i}$"} for i in range(65)}},
     "at most 64"),
    ({"type": "object", "properties": {"a": {"$schema": "https://json-schema.org/draft/2020-12/schema"}}},
     "$schema goes at the top level only"),
    ({"type": "object", "properties": {"a": {"pattern": "a{9999999999}"}}}, "pydantic's regex engine"),
    ({"type": "object", "properties": {"a": {"type": ["string", *range(10)]}}}, "at most 7 types"),
    ({"type": "object", "dependencies": {"a": ["b"]}}, "dependentRequired"),
    ({"type": "object", "definitions": {"a": {}}}, "use $defs"),
    ({"type": "object", "$defs": {**{f"d{i}": {"$ref": f"#/$defs/d{i + 1}"} for i in range(40)}, "d40": {}},
      "$ref": "#/$defs/d0"}, "more than 32 levels"),
    ({"type": "object", "properties": {"a": {"maximum": float("nan")}}}, "NaN or Infinity"),
    ({"type": "object", "properties": {"a": {"pattern": "(?:" * 500 + ")" * 500}}}, "pydantic's regex engine"),
    ({"type": "object", "properties": {"a": {"type": "string", "pattern": "(?=a)"}}}, "(?:...)"),
    ({"type": "object", "properties": {"a": {"type": "strange"}}}, "not a valid JSON Schema at properties/a/type"),
    ({"type": "object", "description": "x" * (64 * 1024)}, "at most 65536"),
])
def test_bad_schemas_are_refused(bad, message):
    with pytest.raises(ValidationError, match=message.replace("(", r"\(").replace(")", r"\)")
                       .replace("$", r"\$").replace("?", r"\?").replace(".", r"\.")):
        schema(bad)


def test_a_deep_schema_is_refused():
    deep: dict = {"type": "object"}
    for _ in range(MAX_JSON_DEPTH):
        deep = {"type": "object", "properties": {"a": deep}}
    with pytest.raises(ValidationError, match="levels deep"):
        schema(deep)


def test_local_refs_resolve():
    rules = {"type": "object", "$defs": {"m": {"enum": ["kge"]}}, "properties": {"a": {"$ref": "#/$defs/m"}}}
    assert config_problems({"a": "nse"}, schema(rules).json_schema) == ["a: 'nse' is not one of ['kge']"]


def test_patterns_run_in_linear_time():
    rules = {"type": "object", "properties": {"a": {"type": "string", "pattern": "^(a+)+$"}}}
    # Python's re backtracks for minutes on this value; Rust's engine answers at once
    assert config_problems({"a": "a" * 40 + "!"}, schema(rules).json_schema) != []


def test_data_inside_a_schema_is_not_read_as_keywords():
    rules = {"type": "object", "properties": {"$id": {"const": {"$ref": "https://example.org", "pattern": "(?=x)"}}},
             "examples": [{"patternProperties": 1}]}
    assert schema(rules).json_schema == rules


def test_work_inside_one_keyword_counts_against_the_budget():
    # one `required` call per item, each checking 2000 keys: few calls, much work
    rules = {"type": "object", "properties": {"a": {"type": "array", "items": {
        "required": [f"k{i}" for i in range(2000)]}}}}
    assert config_problems({"a": [{}] * 2000}, schema(rules).json_schema) == [
        f"checking it took more than {MAX_STEPS} steps: the schema is too costly for a value this size"]


def fan_out(leaf):
    """A schema whose $refs double 12 times before reaching `leaf`: 4096 checks of it per value."""
    defs = {f"d{i}": {"allOf": [{"$ref": f"#/$defs/d{i + 1}"}, {"$ref": f"#/$defs/d{i + 1}"}]} for i in range(12)}
    return schema({"type": "object", "$defs": {**defs, "d12": leaf}, "$ref": "#/$defs/d0"}).json_schema


TOO_COSTLY = [f"checking it took more than {MAX_STEPS} steps: the schema is too costly for a value this size"]


def test_a_deep_const_counts_its_whole_value():
    numbers = list(range(5000))
    assert config_problems({"x": numbers}, fan_out({"const": {"x": numbers}})) == TOO_COSTLY


def test_a_long_string_counts_its_length_against_a_pattern():
    leaf = {"properties": {"s": {"type": "string", "pattern": "a"}}}
    assert config_problems({"s": "a" * 200_000}, fan_out(leaf)) == TOO_COSTLY


def test_a_large_valid_config_fits_the_budget():
    # a per-catchment table near the size bound, with a strict schema for each entry
    entry = {"type": "object", "required": ["a", "b", "c"], "additionalProperties": False,
             "properties": {k: {"type": "number", "minimum": 0, "maximum": 1e6} for k in "abc"}}
    rules = {"type": "object", "properties": {"catchments": {
        "type": "object", "propertyNames": {"pattern": "^cat-[0-9]+$"}, "additionalProperties": entry}}}
    value = {"catchments": {f"cat-{i}": {"a": 1.0, "b": 2.0, "c": 3.0} for i in range(6500)}}
    assert config_problems(value, schema(rules).json_schema) == []


def test_jsonschema_applies_only_the_keywords_reviewed():
    # a new keyword in a jsonschema release could use Python's re or loop uncharged: review it, then add it here
    assert set(Draft202012Validator.VALIDATORS) == {
        "$dynamicRef", "$ref", "additionalProperties", "allOf", "anyOf", "const", "contains", "dependentRequired",
        "dependentSchemas", "enum", "exclusiveMaximum", "exclusiveMinimum", "format", "if", "items", "maxItems",
        "maxLength", "maxProperties", "maximum", "minItems", "minLength", "minProperties", "minimum", "multipleOf",
        "not", "oneOf", "pattern", "patternProperties", "prefixItems", "properties", "propertyNames", "required",
        "type", "unevaluatedItems", "unevaluatedProperties", "uniqueItems"}


def test_patterns_are_checked_on_rusts_engine_only():
    rules = {"type": "object", "properties": {"a": {"type": "string", "pattern": "^\\p{L}+$"}}}
    assert config_problems({"a": "été"}, schema(rules).json_schema) == []


def test_problems_are_short_and_in_item_order():
    rules = {"type": "object", "properties": {"a": {"type": "array", "items": {"type": "integer"}}}}
    found = config_problems({"a": ["x"] * 3 + [1] * 7 + ["y" * 1000]}, schema(rules).json_schema)
    assert [p.split(":")[0] for p in found] == ["a/0", "a/1", "a/2", "a/10"]
    assert all(len(p) <= 200 for p in found)


def test_property_names_take_a_pattern_in_place_of_pattern_properties():
    rules = {"type": "object", "propertyNames": {"pattern": "^cat-[0-9]+$"},
             "additionalProperties": {"type": "integer"}}
    assert config_problems({"cat-1": 1, "nexus": 2}, schema(rules).json_schema) == [
        "the top level: 'nexus' does not match '^cat-[0-9]+$'"]


# ------------------------------------------------------------------ configs

def test_a_config_that_fits_its_schema_has_no_problems():
    assert problems(SCHEMA, CONFIG) == []


def test_a_config_that_breaks_its_schema_says_where():
    bad = {**CONFIG, "value": {"metrics": ["rmse"], "gage": "123"}}
    assert problems(SCHEMA, bad) == [
        "config alice/quick@0.1.0: its value doesn't fit hydrowf/eval@1.0.0: gage: '123' does not match "
        "'^[0-9]{8}$'; metrics/0: 'rmse' is not one of ['kge', 'nse']"]


def test_a_config_needs_its_schema_version_registered():
    assert problems(CONFIG) == ["config alice/quick@0.1.0: type hydrowf/eval@1.0.0 is not a registered schema"]


def test_a_config_value_is_an_object_within_bounds():
    with pytest.raises(ValidationError):
        Config.model_validate({**CONFIG, "value": ["kge"]})
    with pytest.raises(ValidationError, match="bytes as JSON"):
        Config.model_validate({**CONFIG, "value": {"a": "x" * MAX_CONFIG_BYTES}})


# ------------------------------------------------------------------ config parameters

@pytest.mark.parametrize("bad, message", [
    ({"name": "s", "type": "config"}, "lists the schema versions"),
    ({"name": "s", "type": "config", "schemas": [EVAL_1, EVAL_1]}, "twice"),
    ({"name": "s", "type": "config", "schemas": [EVAL_1], "default": "x"}, "has no default"),
    ({"name": "s", "type": "config", "schemas": [EVAL_1], "data": "hydrowf/d"}, "carry `data`"),
    ({"name": "s", "type": "string", "schemas": [EVAL_1]}, "only config parameters"),
    ({"name": "s", "type": "string", "file_format": "yaml"}, "only config parameters"),
])
def test_bad_config_parameters_are_refused(bad, message):
    with pytest.raises(ValidationError, match=message):
        Parameter.model_validate(bad)


def test_a_config_parameter_may_have_a_path_and_yaml():
    param = Parameter.model_validate({**CONFIG_PARAM, "path": "conf/{settings}.yml", "file_format": "yaml"})
    assert (param.path, param.file_format) == ("conf/{settings}.yml", "yaml")


def test_a_config_is_never_an_output():
    with pytest.raises(ValidationError, match="only inputs are config parameters"):
        Tool.model_validate({**TOOL, "args": [], "inputs": [], "outputs": [{**CONFIG_PARAM, "path": "x"}]})


def test_a_tool_names_registered_schemas():
    assert problems(TOOL) == ["tool hydrowf/t@0.1.0: parameter settings: hydrowf/eval@1.0.0 is not a registered schema"]


# ------------------------------------------------------------------ what feeds a config parameter

def test_a_registered_config_of_an_accepted_schema_feeds_it():
    assert problems(SCHEMA, CONFIG, TOOL, pipeline({"config": CONFIG_REF})) == []


def test_a_config_of_another_schema_version_doesnt():
    newer = {**CONFIG, "type": EVAL_2}
    assert problems(SCHEMA, SCHEMA_2, newer, TOOL, pipeline({"config": CONFIG_REF})) == [
        "pipeline hydrowf/p@0.1.0: step s.settings: config alice/quick follows hydrowf/eval@2.0.0; the parameter "
        "accepts hydrowf/eval@1.0.0"]


def test_a_parameter_may_accept_several_schema_versions():
    tool = {**TOOL, "inputs": [{**CONFIG_PARAM, "schemas": [EVAL_1, EVAL_2]}]}
    newer = {**CONFIG, "type": EVAL_2}
    assert problems(SCHEMA, SCHEMA_2, newer, tool, pipeline({"config": CONFIG_REF})) == []


@pytest.mark.parametrize("source, problem", [
    ({"config": {"id": "alice/none", "version": "0.1.0"}}, "alice/none@0.1.0 is not a registered config"),
    ({"value": "kge"}, "a config parameter can't take a constant"),
    ({"data": {"id": "alice/d", "version": "0.1.0"}}, "a config parameter can't take a data source"),
])
def test_nothing_but_a_config_feeds_it(source, problem):
    assert problems(SCHEMA, CONFIG, TOOL, pipeline(source)) == [f"pipeline hydrowf/p@0.1.0: step s.settings: {problem}"]


def test_a_config_feeds_only_a_config_parameter():
    tool = {**TOOL, "inputs": [{"name": "settings", "type": "string"}]}
    assert problems(SCHEMA, CONFIG, tool, pipeline({"config": CONFIG_REF})) == [
        "pipeline hydrowf/p@0.1.0: step s.settings: a string parameter can't take a config"]


def test_a_pipeline_input_feeds_it_when_the_tool_takes_every_schema_it_allows():
    tool = {**TOOL, "inputs": [{**CONFIG_PARAM, "schemas": [EVAL_1, EVAL_2]}]}
    assert problems(SCHEMA, SCHEMA_2, tool, pipeline({"input": "settings"}, [CONFIG_PARAM])) == []


def test_a_pipeline_input_allowing_a_schema_the_tool_doesnt_take_is_refused():
    wide = {**CONFIG_PARAM, "schemas": [EVAL_1, EVAL_2]}
    found = problems(SCHEMA, SCHEMA_2, TOOL, pipeline({"input": "settings"}, [wide]))
    assert len(found) == 1 and "hydrowf/eval@2.0.0" in found[0], found


def test_a_pipeline_input_of_another_type_doesnt_feed_it():
    found = problems(SCHEMA, TOOL, pipeline({"input": "settings"}, [{"name": "settings", "type": "string"}]))
    assert found == ["pipeline hydrowf/p@0.1.0: step s.settings: pipeline input settings is string, the parameter "
                     "wants config"]


def test_argo_refuses_configs_until_the_runtime_writes_them():
    entries = ENTRIES.validate_python([SCHEMA, CONFIG, TOOL, pipeline({"config": CONFIG_REF})])
    with pytest.raises(UnsupportedForArgo, match=r"s\.settings"):
        render(entries[-1], entries, {})


# ------------------------------------------------------------------ JSON and YAML text

def test_yaml_is_read_as_plain_data():
    text = "start: 2018-01-01\nanswer: yes\nmode: 010\nat: 12:30\nok: true\nratio: 1.5e3\nnone: ~\n"
    assert load_config_text(text) == {"start": "2018-01-01", "answer": "yes", "mode": "010", "at": "12:30",
                                      "ok": True, "ratio": 1500.0, "none": None}


@pytest.mark.parametrize("text, message", [
    ("a: &x 1\nb: *x\n", "anchors and aliases"),
    ("- kge\n", "is an object"),
    ("1: a\n", "is not text"),
    ("0: a\n", "is not text"),
    ("null: a\n", "is not text"),
    ("a: !!bool yes\n", "tags"),
    ("a: " + "9" * 5000 + "\n", "can't be read"),
    ("a: \ud800\n", "valid Unicode"),
    ("[" * 100_000, "levels deep"),
    ("a: \x01\n", "special characters"),
    ("a: !!timestamp 2018-01-01\n", "tags"),
    ("a: 1\n---\nb: 2\n", "another document"),
    ("a: [1\n", "line 2"),
])
def test_bad_yaml_is_refused(text, message):
    with pytest.raises(ConfigTextError, match=message):
        load_config_text(text)


def test_json_is_read_too_without_nan():
    assert load_config_text('{"metrics": ["kge"]}', "json") == {"metrics": ["kge"]}
    with pytest.raises(ConfigTextError, match="not a JSON number"):
        load_config_text('{"a": NaN}', "json")


def test_text_over_the_bound_is_refused_before_parsing():
    with pytest.raises(ConfigTextError, match="over"):
        load_config_text("a: " + "x" * MAX_CONFIG_BYTES)


def test_entries_survive_a_dump_and_reload():
    entries = ENTRIES.validate_python([SCHEMA, CONFIG, TOOL, pipeline({"config": CONFIG_REF})])
    assert ENTRIES.validate_python([e.model_dump() for e in entries]) == entries

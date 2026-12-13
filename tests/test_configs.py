"""Schema and config entries, config parameters and ConfigInput (design configs.md)."""
import json
import re

import pytest
import yaml
from jsonschema import Draft202012Validator
from pydantic import ValidationError

from hydrowf_core.adapters.argo import BadInputs, UnsupportedForArgo, config_file, config_label, render, step_keys
from hydrowf_core.adapters.ogc import process_description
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


@pytest.mark.parametrize("rules, value, problem", [
    ({"maxProperties": 2}, {f"k{n}": "v" * 50 for n in range(3)}, "x: it has too many properties"),
    ({"type": "string"}, {"k": "v" * 300}, "x: it is not of type 'string'"),
    ({"maxItems": 1}, ["v" * 300, "w"], "x: it is too long"),
    ({"maxProperties": 1}, {"a": 1, "b": 2}, "x: {'a': 1, 'b': 2} has too many properties"),   # short: shown
])
def test_a_problem_with_a_long_value_keeps_its_reason(rules, value, problem):
    rules = {"type": "object", "properties": {"x": rules}}
    assert config_problems({"x": value}, schema(rules).json_schema) == [problem]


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


def test_a_config_saved_from_a_job_says_which_step_wrote_it():
    made = {"job": "job-1", "pipeline": {"id": "hydrowf/ngen-build-realization", "version": "0.1.0"},
            "step": "build-realization", "output": "realization"}
    config = Config.model_validate({**CONFIG, "produced_by": made})
    assert config.produced_by.step == "build-realization" and Config.model_validate(CONFIG).produced_by is None
    assert config.model_dump(mode="json", exclude_none=True)["produced_by"]["output"] == "realization"
    with pytest.raises(ValidationError, match="step"):
        Config.model_validate({**CONFIG, "produced_by": {**made, "step": "Not A Step"}})
    with pytest.raises(ValidationError, match="no memo key"):
        Config.model_validate({**CONFIG, "produced_by": {**made, "key": "a" * 64}})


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


def render_step(*entries, inputs=None):
    """The rendered workflow's one step template, and the workflow."""
    entries = ENTRIES.validate_python(list(entries))
    workflow = render(entries[-1], entries, inputs or {})
    return workflow["spec"]["templates"][1], workflow


def test_a_registered_config_is_written_as_a_file_the_tool_is_given():
    template, _ = render_step(SCHEMA, CONFIG, TOOL, pipeline({"config": CONFIG_REF}))
    (artifact,) = template["inputs"]["artifacts"]
    assert artifact["path"] == "/work/inputs/settings.json"
    assert json.loads(artifact["raw"]["data"]) == CONFIG["value"]
    assert template["container"]["args"] == ["--settings", "/work/inputs/settings.json"]


def test_a_run_using_more_configs_than_a_produced_by_names_is_refused(monkeypatch):
    from hydrowf_core.adapters import argo
    monkeypatch.setattr(argo, "MAX_CONFIGS_USED", 0)
    with pytest.raises(UnsupportedForArgo, match="the run uses 1 configs: at most 0"):
        render_step(SCHEMA, CONFIG, TOOL, pipeline({"config": CONFIG_REF}))


def test_a_run_records_the_configs_it_used():
    _, workflow = render_step(SCHEMA, CONFIG, TOOL, pipeline({"config": CONFIG_REF}))
    assert json.loads(workflow["metadata"]["annotations"]["hydrowf/configs"]) == {"s/settings": "alice/quick@0.1.0"}
    run = pipeline({"input": "settings"}, [{**CONFIG_PARAM, "optional": True}])
    _, workflow = render_step(SCHEMA, CONFIG, TOOL, run)                         # no config given: none recorded
    assert "hydrowf/configs" not in workflow["metadata"]["annotations"]


def test_a_yaml_parameter_gets_a_yaml_name_and_a_path_wins():
    yaml_tool = {**TOOL, "inputs": [{**CONFIG_PARAM, "file_format": "yaml"}]}
    template, _ = render_step(SCHEMA, CONFIG, yaml_tool, pipeline({"config": CONFIG_REF}))
    assert template["inputs"]["artifacts"][0]["path"] == "/work/inputs/settings.yaml"
    placed = {**TOOL, "inputs": [{**CONFIG_PARAM, "path": "config/realization.json"}]}
    template, _ = render_step(SCHEMA, CONFIG, placed, pipeline({"config": CONFIG_REF}))
    assert template["inputs"]["artifacts"][0]["path"] == "/work/config/realization.json"


def test_braces_in_a_config_never_reach_argo_as_templates():
    loose = {**SCHEMA, "json_schema": {"type": "object"}}
    value = {"init": "./config/{{id}}.ini", "expr": "{{=1+1}}", "name": "{{workflow.name}}", "{{key}}": [{}],
             "env": "$$ $(ARGO_POD_NAME) ${HOME}"}
    template, _ = render_step(loose, {**CONFIG, "value": value}, TOOL, pipeline({"config": CONFIG_REF}))
    data = template["inputs"]["artifacts"][0]["raw"]["data"]
    assert "{{" not in data and "$" not in data
    assert json.loads(data) == value


@pytest.mark.parametrize("value", [
    {"a": "{", "b": "}", "c": "\\{\\}", "d": "\"{{\"", "e": [{"f": {}}]},
    {"x": "\\", "y": "{\\\"}", "z": {"{": {"}": "{}"}}},
    {"tol": 1e-05, "big": 1e16, "neg": -2.5e-300, "int": 10, "flag": True, "none": None, "list": [1e5, 0.5]},
    {"del": "a\x7fb", "nel": "a\x85b", "c1": "\x84", "nonchar": "\ufffe\uffff", "lone": "\ud800",
     "ok": "\u2028\ufeff\xa0😀", "dollar": "$$",
     "ls": "a \u2028 b", "ps": "\u2029--- x"},
    {"a": [True, 1e-05], "b": False, "c": 1e+300},
])
def test_a_config_file_reads_back_as_its_value(value):
    text = config_file(value)
    assert "{{" not in text and json.loads(text) == value == yaml.safe_load(text)   # yaml parameters read it too


def test_a_config_pipeline_input_names_the_config_to_use():
    run = pipeline({"input": "settings"}, [CONFIG_PARAM])
    template, _ = render_step(SCHEMA, CONFIG, TOOL, run, inputs={"settings": "alice/quick@0.1.0"})
    assert json.loads(template["inputs"]["artifacts"][0]["raw"]["data"]) == CONFIG["value"]


@pytest.mark.parametrize("given, message", [
    ("alice/other@0.1.0", "not a config this run can use"),
    ("alice/quick", "<namespace>/<name>@<version>"),
    ("alice/quick@0.1.0", "follows hydrowf/eval@2.0.0"),
])
def test_a_config_pipeline_input_is_checked(given, message):
    other = {**CONFIG, "type": EVAL_2, "value": {"metrics": ["kge"]}}
    narrow = {**TOOL, "inputs": [{**CONFIG_PARAM, "schemas": [EVAL_1, EVAL_2]}]}
    run = pipeline({"input": "settings"}, [CONFIG_PARAM])
    entries = [SCHEMA, SCHEMA_2, other if "2.0.0" in message else CONFIG, narrow, run]
    with pytest.raises(BadInputs, match=re.escape(message)):
        render_step(*entries, inputs={"settings": given})


def test_a_step_s_config_files_are_bounded():
    loose = {**SCHEMA, "json_schema": {"type": "object"}}
    for text in ("x" * 130_000, "<" * 25_000):           # Argo's JSON writes each < as 6 bytes
        with pytest.raises(UnsupportedForArgo, match="as Argo hands it to the pod: at most 122880"):
            render_step(loose, {**CONFIG, "value": {"text": text}}, TOOL, pipeline({"config": CONFIG_REF}))
    render_step(loose, {**CONFIG, "value": {"text": "x" * 110_000}}, TOOL, pipeline({"config": CONFIG_REF}))


def test_a_run_s_config_files_are_bounded_together():
    loose = {**SCHEMA, "json_schema": {"type": "object"}}
    big = {**CONFIG, "value": {"text": "x" * 90_000}}
    steps = [{"name": f"s{i}", "tool": {"id": "hydrowf/t", "version": "0.1.0"},
              "inputs": {"settings": {"config": CONFIG_REF}}} for i in range(12)]
    with pytest.raises(UnsupportedForArgo, match="the run's config files come to"):
        render_step(loose, big, TOOL, {**pipeline({"config": CONFIG_REF}), "steps": steps})


def test_a_step_memo_key_follows_the_configs_value():
    memo_tool = {**TOOL, "memoizable": True}

    def key(value):
        entries = ENTRIES.validate_python([SCHEMA, {**CONFIG, "value": value}, memo_tool,
                                           pipeline({"config": CONFIG_REF})])
        return step_keys(entries[-1], entries, {})["s"]

    assert key({"metrics": ["kge"]}) == key({"metrics": ["kge"]})
    assert key({"metrics": ["kge"]}) != key({"metrics": ["nse"]})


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


# ------------------------------------------------------------------ default_from: an input named after the config

LABEL_PATTERN = "[A-Za-z0-9][A-Za-z0-9_-]*"            # as TEEHR's configuration_name in ngiab-to-cng
NAMED_TOOL = {**TOOL, "args": ["--settings", "{settings}", "--label", "{label}"],
              "inputs": [CONFIG_PARAM, {"name": "label", "type": "string", "pattern": LABEL_PATTERN}]}
LABEL = {"name": "label", "type": "string", "default_from": "settings"}


def named(label=LABEL, settings=CONFIG_PARAM):
    run = pipeline({"input": "settings"}, [settings, label])
    run["steps"][0]["inputs"]["label"] = {"input": "label"}
    return run


def label_of(inputs, label=LABEL, settings=CONFIG_PARAM):
    template, workflow = render_step(SCHEMA, CONFIG, NAMED_TOOL, named(label, settings), inputs=inputs)
    args = template["container"]["args"]
    return args[args.index("--label") + 1], json.loads(workflow["metadata"]["annotations"]["hydrowf/inputs"])["label"]


def test_an_unset_input_is_named_after_the_chosen_config_and_recorded_so():
    assert label_of({"settings": "alice/quick@0.1.0"}) == ("quick_0-1-0", "quick_0-1-0")


def test_a_given_value_wins_over_the_configs_name():
    assert label_of({"settings": "alice/quick@0.1.0", "label": "mine"}) == ("mine", "mine")


def test_without_a_config_the_default_is_used_else_the_input_is_required():
    optional = {**CONFIG_PARAM, "optional": True}
    assert label_of({}, {**LABEL, "default": "plain"}, optional) == ("plain", "plain")
    with pytest.raises(BadInputs, match="input label is required"):
        label_of({}, LABEL, optional)


@pytest.mark.parametrize("value, label", [("alice/quick@0.1.0", "quick_0-1-0"),
                                          ("hydrowf/teehr.metrics@12.0.3", "teehr-metrics_12-0-3"),
                                          ("alice/quick", None), (None, None)])
def test_a_config_label_fits_a_strict_name_pattern(value, label):
    assert config_label(value) == label
    assert label is None or re.fullmatch(LABEL_PATTERN, label)


@pytest.mark.parametrize("label, settings, message", [
    ({**LABEL, "default_from": "nothing"}, CONFIG_PARAM, "'nothing' isn't one"),
    ({**LABEL, "default_from": "label"}, CONFIG_PARAM, "'label' isn't one"),
    (LABEL, {"name": "settings", "type": "string"}, "'settings' isn't one"),
    ({**LABEL, "type": "int"}, CONFIG_PARAM, "only a single string parameter takes `default_from`"),
    ({**LABEL, "many": True}, CONFIG_PARAM, "only a single string parameter takes `default_from`"),
])
def test_default_from_names_another_config_input_of_the_pipeline(label, settings, message):
    with pytest.raises(ValidationError, match=re.escape(message)):
        ENTRIES.validate_python([named(label, settings)])


def test_a_tool_parameter_never_takes_default_from():
    with pytest.raises(ValidationError, match="only pipeline inputs take `default_from`"):
        Tool.model_validate({**NAMED_TOOL, "inputs": [CONFIG_PARAM, LABEL]})


def test_the_process_description_says_which_input_names_it():
    entries = ENTRIES.validate_python([SCHEMA, CONFIG, NAMED_TOOL, named()])
    label = process_description(entries[-1], entries)["inputs"]["label"]
    assert label["x-hydrowf-default-from"] == "settings" and label["minOccurs"] == 0


def test_a_label_the_tools_pattern_refuses_is_refused_like_a_given_value():
    upper = {**NAMED_TOOL, "inputs": [CONFIG_PARAM, {"name": "label", "type": "string", "pattern": "[A-Z]+"}]}
    with pytest.raises(BadInputs, match="input label"):
        render_step(SCHEMA, CONFIG, upper, named(), inputs={"settings": "alice/quick@0.1.0"})

"""`many` parameters: an input whose value is a list (a model chain: --models snow17 nom sac-sma)."""
import pytest
from pydantic import ValidationError

from hydrowf_core.adapters.argo import BadInputs, render
from hydrowf_core.adapters.ogc import param_schema, process_description
from hydrowf_core.models import ENTRIES, Tool
from hydrowf_core.models.entries import MAX_ITEMS, Parameter, param_value_problem
from hydrowf_core.registry.validate import check

MODELS = ["sloth", "nom", "cfe", "snow17", "sac-sma"]
TOOL = {"kind": "tool", "id": "hydrowf/t", "version": "0.1.0", "title": "t", "image": "busybox:1.36"}
MODELS_PARAM = {"name": "models", "type": "enum", "symbols": MODELS, "many": True}


def chain(tool_args=("--models", "{models}"), pipeline_input=MODELS_PARAM, link=None, tool_param=MODELS_PARAM):
    """A tool that takes a model list, and a pipeline that hands it the caller's."""
    return ENTRIES.validate_python([
        {**TOOL, "args": list(tool_args), "inputs": [tool_param]},
        {"kind": "pipeline", "id": "hydrowf/p", "version": "0.1.0", "title": "p",
         "inputs": [pipeline_input],
         "steps": [{"name": "s", "tool": {"id": "hydrowf/t", "version": "0.1.0"},
                    "inputs": {"models": link or {"input": pipeline_input["name"]}}}],
         "outputs": {}},
    ])


def step_args(entries, inputs):
    workflow = render(entries[-1], entries, inputs)
    return next(t for t in workflow["spec"]["templates"] if t["name"] == "step-s")["container"]["args"]


def test_a_list_placeholder_becomes_one_word_per_item():
    tool = Tool.model_validate({**TOOL, "args": ["-r", "--models", "{models}", "--end"], "inputs": [MODELS_PARAM]})
    assert tool.argv({"models": ["snow17", "nom", "sac-sma"]}) == ["-r", "--models", "snow17", "nom", "sac-sma",
                                                                   "--end"]


def test_a_list_placeholder_expands_inside_a_group_too():
    tool = Tool.model_validate({**TOOL, "args": [{"when": "models", "args": ["--models", "{models}"]}],
                                "inputs": [{**MODELS_PARAM, "optional": True}]})
    assert tool.argv({"models": ["cfe"]}) == ["--models", "cfe"]
    assert tool.argv({"models": None}) == []


def test_list_items_are_written_like_scalars():
    tool = Tool.model_validate({**TOOL, "args": ["{n}"], "inputs": [{"name": "n", "type": "float", "many": True}]})
    assert tool.argv({"n": [1.0, 2.5]}) == ["1", "2.5"]


@pytest.mark.parametrize("bad, message", [
    ({**TOOL, "args": ["--models={models}"], "inputs": [MODELS_PARAM]}, "goes in args as a whole word"),
    ({**TOOL, "env": {"M": "{models}"}, "inputs": [MODELS_PARAM]}, "goes in args as a whole word"),
    ({**TOOL, "inputs": [{"name": "b", "type": "boolean", "many": True}]}, "parameters take `many`"),
    ({**TOOL, "inputs": [{"name": "f", "type": "file", "data": "hydrowf/d", "many": True}]}, "parameters take `many`"),
    ({**TOOL, "inputs": [{**MODELS_PARAM, "default": ["lstm"]}]}, "item 'lstm' is not one of"),
    ({**TOOL, "inputs": [{**MODELS_PARAM, "default": "cfe"}]}, "'cfe' is not a list of enum"),
])
def test_bad_many_definitions_are_refused(bad, message):
    with pytest.raises(ValidationError, match=message):
        Tool.model_validate(bad)


@pytest.mark.parametrize("value, problem", [
    (["sloth", "cfe"], None),
    ([], f"a list of 0 items: it takes 1 to {MAX_ITEMS}"),
    (["cfe"] * (MAX_ITEMS + 1), f"a list of {MAX_ITEMS + 1} items: it takes 1 to {MAX_ITEMS}"),
    (["cfe", "lstm"], f"item 'lstm' is not one of {MODELS}"),
    ("cfe", "'cfe' is not a list of enum"),
])
def test_a_list_value_is_checked_item_by_item(value, problem):
    assert param_value_problem(Parameter.model_validate(MODELS_PARAM), value) == problem


def test_a_scalar_parameter_refuses_a_list():
    problem = param_value_problem(Parameter(name="s", type="string"), ["a"])
    assert problem == "['a'] is a list, the parameter takes one string"


def test_a_list_from_the_caller_reaches_the_command_line():
    assert step_args(chain(), {"models": ["snow17", "nom", "sac-sma"]}) == ["--models", "snow17", "nom", "sac-sma"]


@pytest.mark.parametrize("models, message", [
    (["cfe", "lstm"], "item 'lstm' is not one of"),
    ([], "a list of 0 items"),
    ("cfe", "is not a list of enum"),
])
def test_bad_lists_from_the_caller_are_refused(models, message):
    with pytest.raises(BadInputs, match=message):
        render(chain()[-1], chain(), {"models": models})


def test_template_syntax_is_refused_in_list_items():
    strings = {"name": "models", "type": "string", "many": True}
    entries = chain(pipeline_input=strings, tool_param=strings)
    with pytest.raises(BadInputs, match="not allowed"):
        render(entries[-1], entries, {"models": ["{{workflow.name}}"]})


def test_a_scalar_input_cant_feed_a_list_parameter():
    problems = check(chain(pipeline_input={"name": "models", "type": "enum", "symbols": MODELS}))
    assert any("is one enum, the parameter takes a list" in p for p in problems), problems


def test_a_list_constant_is_checked_like_a_caller_value():
    assert check(chain(link={"value": ["sloth", "nom", "cfe"]})) == []
    problems = check(chain(link={"value": ["lstm"]}))
    assert any("item 'lstm' is not one of" in p for p in problems), problems


def test_the_ogc_schema_is_an_array_of_the_item_schema():
    assert param_schema(Parameter.model_validate({**MODELS_PARAM, "default": ["sloth", "nom", "cfe"]})) == {
        "type": "array", "items": {"type": "string", "enum": MODELS}, "minItems": 1, "maxItems": MAX_ITEMS,
        "default": ["sloth", "nom", "cfe"]}


def test_a_string_lists_patterns_apply_to_each_item():
    item = {"name": "gages", "type": "string", "many": True, "pattern": "gage-[0-9]+"}
    entries = chain(tool_args=("{models}",), pipeline_input=item, tool_param={**item, "name": "models"})
    schema = process_description(entries[-1], entries)["inputs"]["gages"]["schema"]
    assert schema["type"] == "array" and schema["items"]["pattern"] == "^(?:gage-[0-9]+)$"


def test_list_items_have_the_callers_text_length_limit():
    strings = {"name": "models", "type": "string", "many": True}
    entries = chain(pipeline_input=strings, tool_param=strings)
    with pytest.raises(BadInputs, match="longer than"):
        render(entries[-1], entries, {"models": ["a", "x" * 2000]})


def test_a_list_for_a_scalar_input_is_refused_before_its_items_are_read():
    one = {"name": "models", "type": "string"}
    entries = chain(tool_args=("{models}",), pipeline_input=one, tool_param=one)
    with pytest.raises(BadInputs, match="is a list, the parameter takes one string"):
        render(entries[-1], entries, {"models": ["x" * 2000]})


def test_an_output_cant_be_many():
    with pytest.raises(ValidationError, match="only inputs take `many`"):
        Tool.model_validate({**TOOL, "outputs": [{"name": "o", "type": "string", "many": True}]})


def test_a_boolean_constant_stays_a_boolean_in_a_list():
    numbers = {"name": "models", "type": "int", "many": True}
    problems = check(chain(tool_args=("{models}",), pipeline_input=numbers, tool_param=numbers,
                           link={"value": [True]}))
    assert any("is a boolean" in p for p in problems), problems

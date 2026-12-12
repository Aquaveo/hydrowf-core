"""A datatype that holds a name (an NGIAB run folder, whose files are named after it): tools read it under that name
only, and an old tool's "{run_name}" path is pinned to it."""
import copy

import pytest
from pydantic import ValidationError

from hydrowf_core.adapters.argo import BadInputs, render
from hydrowf_core.adapters.ogc import process_description
from hydrowf_core.models import ENTRIES
from hydrowf_core.registry import check

RUN = {"kind": "datatype", "id": "hydrowf/ngen-run", "version": "1.1.0", "title": "run",
       "storage": {"driver": "stac", "format": "other", "archive": "tgz"},
       "holds": {"kind": "directory", "name": "ngen-run"}}
OLD_RUN = {**RUN, "version": "1.0.0", "holds": None}
RUN_NAME = {"name": "run_name", "type": "string", "default": "ngen-run"}


def port(**extra):
    return {"name": "ngen_run", "type": "directory", "data": "hydrowf/ngen-run", **extra}


def tool(id, inputs=(), outputs=()):
    return {"kind": "tool", "id": f"hydrowf/{id}", "version": "0.1.0", "title": id, "image": "busybox:1.36",
            "command": [id], "inputs": list(inputs), "outputs": list(outputs)}


# the old preprocess/models: the folder's name is a value, defaulting to the one the datatype holds
OLD_MAKE = tool("make", [RUN_NAME], [port(path="{run_name}")])
OLD_MODEL = tool("model", [RUN_NAME, port(path="{run_name}")], [port(path="{run_name}")])


def pipeline(model_inputs, inputs=()):
    return {"kind": "pipeline", "id": "hydrowf/chain", "version": "0.1.0", "title": "chain", "inputs": list(inputs),
            "steps": [{"name": "make", "tool": {"id": "hydrowf/make", "version": "0.1.0"}},
                      {"name": "model", "tool": {"id": "hydrowf/model", "version": "0.1.0"},
                       "inputs": {"ngen_run": {"step": "make", "output": "ngen_run"}, **model_inputs}}],
            "outputs": {"run": {"step": "model", "output": "ngen_run"}}}


def entries(*extra):
    return ENTRIES.validate_python([copy.deepcopy(OLD_RUN), copy.deepcopy(RUN), *copy.deepcopy(list(extra))])


def test_a_held_name_is_one_path_segment():
    with pytest.raises(ValidationError):
        entries({**RUN, "holds": {"kind": "directory", "name": "a/b"}})


def test_tools_that_read_it_at_its_name_and_write_a_copy_elsewhere_pass():
    calibrate = tool("calibrate", [port(path="ngen-run")], [port(path="ngen-run_calibrated")])
    assert check(entries(tool("make", outputs=[port(path="ngen-run")]), calibrate)) == []


@pytest.mark.parametrize("bad, message", [
    (port(path="run"), "read it at 'ngen-run', not 'run'"),
    (port(), "read it at 'ngen-run', not 'inputs/ngen_run'"),
    (port(type="file", path="ngen-run"), "not a file"),
    (port(path="x/{run_name}"), "its path 'x/{run_name}' can't take a value"),
])
def test_an_input_that_could_sit_elsewhere_is_refused(bad, message):
    problems = check(entries(tool("model", [RUN_NAME, bad])))
    assert [p for p in problems if message in p] == problems != []


def test_an_old_style_path_whose_default_is_not_the_name_is_refused():
    name = {"name": "run_name", "type": "string", "default": "test"}
    problems = check(entries(tool("make", [name], [port(path="{run_name}")])))
    assert len(problems) == 1 and "can't take a value" in problems[0]


def test_old_tools_keep_working_with_the_name():
    found = entries(OLD_MAKE, OLD_MODEL, pipeline({"run_name": {"value": "ngen-run"}}))
    assert check(found) == []
    render(found[-1], found, {})


def test_a_step_value_that_renames_the_folder_is_refused():
    problems = check(entries(OLD_MAKE, OLD_MODEL, pipeline({"run_name": {"value": "test"}})))
    assert problems == ["pipeline hydrowf/chain@0.1.0: step model.run_name: 'test': must be 'ngen-run': "
                        "the files in that folder name it"]


def test_a_run_input_that_renames_the_folder_is_refused():
    found = entries(OLD_MAKE, OLD_MODEL, pipeline({"run_name": {"input": "name"}},
                                                  [{"name": "name", "type": "string", "default": "ngen-run"}]))
    assert check(found) == []
    schema = process_description(found[-1], found)["inputs"]["name"]["schema"]
    assert schema["pattern"] == "^(?:ngen-run)$"        # no "\\-": JSON Schema's ECMA regex refuses it (u flag)
    render(found[-1], found, {"name": "ngen-run"})
    with pytest.raises(BadInputs, match="input name"):
        render(found[-1], found, {"name": "test"})


@pytest.mark.parametrize("name_input, message", [
    ({"name": "name", "type": "string", "default": "test"}, "pipeline input name's default 'test': must be 'ngen-run'"),
    ({"name": "name", "type": "string", "optional": True}, "pipeline input name is optional"),
    ({"name": "name", "type": "string", "optional": True, "default": "ngen-run"}, "pipeline input name is optional"),
])
def test_a_run_input_that_could_rename_the_folder_is_refused_at_load(name_input, message):
    problems = check(entries(OLD_MAKE, OLD_MODEL, pipeline({"run_name": {"input": "name"}}, [name_input])))
    assert len(problems) == 1 and message in problems[0]


def test_a_run_input_named_after_a_config_never_feeds_a_held_name():
    from hydrowf_core.models.entries import Parameter, PipelineInput
    from hydrowf_core.registry.validate import held_problem
    named = Parameter(name="name", type="string", default_from="realization")
    assert "named after a config" in held_problem(PipelineInput(input="name"), "ngen-run", {"name": named})

"""A config input that takes `many`: the steps from a `for_each` step on run once per config (argo.fan_out)."""
import copy
import json
import re

import pytest
from pydantic import ValidationError

from hydrowf_core.adapters.argo import BadInputs, render, step_keys
from hydrowf_core.adapters.ogc import process_description
from hydrowf_core.models import ENTRIES, Pipeline, Tool, run_hash
from hydrowf_core.registry.validate import check

EVAL = {"id": "hydrowf/eval", "version": "1.0.0"}
SCHEMA = {"kind": "schema", "id": "hydrowf/eval", "version": "1.0.0", "title": "evaluation",
          "json_schema": {"type": "object", "properties": {"metrics": {"type": "array"}}}}
QUICK = {"kind": "config", "id": "alice/quick", "version": "0.1.0", "title": "quick", "type": EVAL,
         "value": {"metrics": ["kge"]}}
SLOW = {**QUICK, "id": "alice/slow", "version": "0.2.0", "title": "slow", "value": {"metrics": ["nse"]}}
FOLDER = {"kind": "datatype", "id": "hydrowf/d", "version": "1.0.0", "title": "d",
          "storage": {"driver": "stac", "format": "other"}}


def tool(name, inputs=(), outputs=()):
    return {"kind": "tool", "id": f"hydrowf/{name}", "version": "0.1.0", "title": name, "image": "busybox:1.36",
            "args": [f"{{{p['name']}}}" for p in inputs], "inputs": list(inputs), "outputs": list(outputs)}


def folder(name, path=None):
    return {"name": name, "type": "directory", "data": "hydrowf/d", **({"path": path} if path else {})}


PREP = tool("prep", outputs=[folder("folder", "out")])
RUN = tool("run", [{"name": "settings", "type": "config", "schemas": [EVAL]},
                   {"name": "label", "type": "string", "pattern": "[A-Za-z0-9][A-Za-z0-9_-]*"}, folder("folder")],
           [folder("result", "res")])
SAVE = tool("save", [folder("result")], [folder("saved", "saved")])
SETTINGS = {"name": "settings", "type": "config", "schemas": [EVAL], "many": True}
LABEL = {"name": "label", "type": "string", "default_from": "settings"}
PIPELINE = {"kind": "pipeline", "id": "hydrowf/p", "version": "0.1.0", "title": "p", "inputs": [SETTINGS, LABEL],
            "outputs": {"saved": {"step": "save", "output": "saved"}},
            "steps": [{"name": "prep", "tool": {"id": "hydrowf/prep", "version": "0.1.0"}},
                      {"name": "run", "tool": {"id": "hydrowf/run", "version": "0.1.0"}, "for_each": "settings",
                       "inputs": {"settings": {"input": "settings"}, "label": {"input": "label"},
                                  "folder": {"step": "prep", "output": "folder"}}},
                      {"name": "save", "tool": {"id": "hydrowf/save", "version": "0.1.0"},
                       "inputs": {"result": {"step": "run", "output": "result"}}}]}
BOTH = ["alice/quick@0.1.0", "alice/slow@0.2.0"]


def entries(pipeline=PIPELINE, tools=(PREP, RUN, SAVE)):
    return ENTRIES.validate_python([SCHEMA, QUICK, SLOW, FOLDER, *tools, pipeline])


def rendered(inputs, **kwargs):
    found = entries()
    return render(found[-1], found, inputs, **kwargs)


def tasks(workflow):
    return {t["name"]: t for t in workflow["spec"]["templates"][0]["dag"]["tasks"]}


def label_args(workflow):
    return {t["name"]: t["container"]["args"][1] for t in workflow["spec"]["templates"][1:]
            if t["name"].startswith("step-run-")}


def annotation(workflow, name):
    return json.loads(workflow["metadata"]["annotations"][name])


def changed(path, value):
    """PIPELINE with the value at `path` (keys and list indexes) replaced."""
    pipeline = copy.deepcopy(PIPELINE)
    *parents, last = path
    where = pipeline
    for key in parents:
        where = where[key]
    where[last] = value
    return pipeline


# ---- a run

def test_each_config_runs_its_own_branch_after_the_shared_steps():
    workflow = rendered({"settings": BOTH})
    found = tasks(workflow)
    assert sorted(found) == ["prep", "run-1", "run-2", "save-1", "save-2"]
    assert found["run-2"]["dependencies"] == ["prep"] and found["save-2"]["dependencies"] == ["run-2"]
    assert label_args(workflow) == {"step-run-1": "quick_0-1-0", "step-run-2": "slow_0-2-0"}
    assert workflow["spec"]["templates"][0]["dag"]["failFast"] is False
    assert annotation(workflow, "hydrowf/branches") == {
        "run-1": {"step": "run", "config": BOTH[0]}, "save-1": {"step": "save", "config": BOTH[0]},
        "run-2": {"step": "run", "config": BOTH[1]}, "save-2": {"step": "save", "config": BOTH[1]}}
    assert annotation(workflow, "hydrowf/inputs") == {"settings": BOTH, "label": None}    # as given: Run again
    assert annotation(workflow, "hydrowf/configs") == {"run-1/settings": BOTH[0], "run-2/settings": BOTH[1]}
    assert sorted(annotation(workflow, "hydrowf/outputs")) == ["saved_1", "saved_2"]


def test_a_draft_runs_body_is_the_pipeline_as_given_not_its_branches():
    workflow = rendered({"settings": BOTH}, draft=True)
    body = Pipeline.model_validate_json(workflow["metadata"]["annotations"]["hydrowf/draft-body"])
    assert body == entries()[-1] and [s.name for s in body.steps] == ["prep", "run", "save"]
    assert workflow["metadata"]["annotations"]["hydrowf/draft"] == run_hash(entries()[-1])   # not a branch's


def test_one_config_runs_one_branch_and_a_given_name_wins():
    workflow = rendered({"settings": BOTH[:1], "label": "mine"})
    assert sorted(tasks(workflow)) == ["prep", "run-1", "save-1"]
    assert label_args(workflow) == {"step-run-1": "mine"}
    assert annotation(workflow, "hydrowf/inputs") == {"settings": BOTH[:1], "label": "mine"}


def test_a_given_name_for_several_configs_is_refused():
    with pytest.raises(BadInputs, match="2 configs are chosen for settings: leave it unset"):
        rendered({"settings": BOTH, "label": "mine"})


@pytest.mark.parametrize("value, message", [
    ([], "a list of 1 to 32 configs"),
    ("alice/quick@0.1.0", "a list of 1 to 32 configs"),
    (["alice/quick"], "not 'alice/quick'"),
    ([BOTH[0], BOTH[0]], "lists a config twice"),
    ([f"alice/c{i}@0.1.0" for i in range(33)], "it takes 1 to 32"),
    ([BOTH[0], "alice/other@0.1.0"], "input settings: alice/other@0.1.0 is not a config this run can use"),
])
def test_the_configs_are_checked_before_any_branch_is_made(value, message):
    with pytest.raises(BadInputs, match=re.escape(message)):
        rendered({"settings": value})


def test_keeping_a_branch_steps_output_keeps_each_copys():
    workflow = rendered({"settings": BOTH}, name="job-1", owner="alice", keep=["save/saved", "prep/folder"])
    assert annotation(workflow, "hydrowf/keep") == ["prep/folder", "save-1/saved", "save-2/saved"]
    workflow = rendered({"settings": BOTH}, name="job-1", owner="alice", keep=["save-2/saved"])     # one copy's
    assert annotation(workflow, "hydrowf/keep") == ["save-2/saved"]


def test_each_branch_has_its_own_memo_key():
    memoized = [{**t, "memoizable": True} for t in (PREP, RUN, SAVE)]
    found = entries(tools=memoized)
    keys = step_keys(found[-1], found, {"settings": BOTH})
    assert sorted(keys) == ["prep", "run-1", "run-2", "save-1", "save-2"]
    assert keys["run-1"] != keys["run-2"] and keys["save-1"] != keys["save-2"]
    assert step_keys(found[-1], found, {"settings": BOTH[1:]})["run-1"] == keys["run-2"]   # same config, same key


# ---- the definition

def test_the_registry_takes_a_branch_step_reading_one_config_of_the_many():
    assert check(entries()) == []


def test_the_process_description_offers_a_list_of_configs_and_an_optional_name():
    found = entries()
    described = process_description(found[-1], found)["inputs"]
    assert described["settings"]["schema"]["type"] == "array"
    assert described["settings"]["schema"]["maxItems"] == 32
    assert described["label"]["minOccurs"] == 0


@pytest.mark.parametrize("pipeline, message", [
    (changed(["inputs"], [SETTINGS, {**SETTINGS, "name": "other"}, LABEL]), "only one config input takes `many`"),
    (changed(["steps", 1, "for_each"], "label"), "'label' isn't one"),
    (changed(["steps", 1, "inputs", "settings"], {"config": {"id": "alice/quick", "version": "0.1.0"}}),
     "step run: it runs once per config of settings, so it reads that input"),
    (changed(["steps", 1, "for_each"], None), "a step runs once per config (`for_each: settings`)"),
    (changed(["inputs", 0], {**SETTINGS, "optional": True}), "it can't be optional"),
    (changed(["steps", 0, "inputs"], {"x": {"input": "label"}}), "step prep.x: label differs per config"),
    (changed(["steps", 2, "name"], "s" * 38), "at most 37 characters"),
    (changed(["inputs"], [SETTINGS, LABEL, {"name": "label_1", "type": "string"}]), "label_1: the run names"),
    (changed(["steps"], [*PIPELINE["steps"], {"name": "run-2", "tool": {"id": "hydrowf/prep", "version": "0.1.0"}}]),
     "steps run-2: the run names its per-config step copies"),
    (changed(["outputs", "saved_1"], {"step": "prep", "output": "folder"}), "saved_1: the run names"),
])
def test_bad_fan_outs_are_refused(pipeline, message):
    if pipeline["steps"][2]["name"] != "save":
        pipeline["outputs"] = {}
    with pytest.raises(ValidationError, match=re.escape(message)):
        ENTRIES.validate_python([pipeline])


def test_a_tool_takes_one_config():
    with pytest.raises(ValidationError, match="a tool takes one config"):
        Tool.model_validate(tool("t", [SETTINGS]))

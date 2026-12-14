"""A config fed to a file parameter whose datatype names its schema (DataType.config_schema): checked as a
config parameter's is, written into the step as that file, keyed by its value's hash and recorded as used. And an s3://
input inside a registered data source (HeldBy), keyed as a data block naming it."""
import json

import pytest

from test_argo import INPUTS
from test_configs import CONFIG, CONFIG_PARAM, CONFIG_REF, EVAL_1, EVAL_2, SCHEMA, SCHEMA_2, problems
from test_fan_out import BOTH, EVAL, FOLDER, PIPELINE as FANNED, PREP, QUICK, RUN, SAVE, SCHEMA as FAN_SCHEMA, SLOW
from test_memo import ALL, PIPELINE
from hydrowf_core.adapters.argo import HeldBy, render, step_keys
from hydrowf_core.models import ENTRIES
from hydrowf_core.models.entries import DataInput, EntryRef, PipelineInput
from hydrowf_core.registry.validate import check

FILE_TYPE = {"kind": "datatype", "id": "hydrowf/eval-file", "version": "1.0.0", "title": "an evaluation file",
             "storage": {"driver": "stac", "format": "other"}, "pattern": r".+\.json", "config_schema": EVAL_1}
FILE_PARAM = {"name": "settings", "type": "file", "data": "hydrowf/eval-file", "path": "inputs/settings.json"}
TOOL = {"kind": "tool", "id": "hydrowf/t", "version": "0.1.0", "title": "t", "image": "busybox:1.36",
        "args": ["--settings", "{settings}"], "inputs": [FILE_PARAM]}
WHERE = "pipeline hydrowf/p@0.1.0: step s.settings"


def pipeline(source, inputs=()):
    return {"kind": "pipeline", "id": "hydrowf/p", "version": "0.1.0", "title": "p", "inputs": list(inputs),
            "steps": [{"name": "s", "tool": {"id": "hydrowf/t", "version": "0.1.0"}, "inputs": {"settings": source}}]}


BY_REF = pipeline({"config": CONFIG_REF})
BY_INPUT = pipeline({"input": "settings"}, [CONFIG_PARAM])


def rendered(*entries, inputs=None):
    entries = ENTRIES.validate_python(list(entries))
    return render(entries[-1], entries, inputs or {})


# ---- check

@pytest.mark.parametrize("run", [BY_REF, BY_INPUT], ids=["registered", "pipeline-input"])
def test_a_config_feeds_a_file_parameter_whose_datatype_names_its_schema(run):
    assert problems(SCHEMA, FILE_TYPE, CONFIG, TOOL, run) == []


def test_a_file_parameter_whose_datatype_names_no_schema_takes_no_config():
    plain = {k: v for k, v in FILE_TYPE.items() if k != "config_schema"}
    assert problems(SCHEMA, plain, CONFIG, TOOL, BY_REF) == [
        f"{WHERE}: a file parameter takes a config only when its datatype names a schema (hydrowf/eval-file names "
        "none)"]
    assert problems(SCHEMA, plain, TOOL, BY_INPUT) == [
        f"{WHERE}: pipeline input settings is a config input: a file parameter takes a config only when its "
        "datatype names a schema (hydrowf/eval-file names none)"]


def test_a_config_of_another_schema_doesnt_feed_it():
    newer = {**CONFIG, "type": EVAL_2}
    assert problems(SCHEMA, SCHEMA_2, FILE_TYPE, newer, TOOL, BY_REF) == [
        f"{WHERE}: config alice/quick follows hydrowf/eval@2.0.0; the parameter accepts hydrowf/eval@1.0.0"]
    wide = pipeline({"input": "settings"}, [{**CONFIG_PARAM, "schemas": [EVAL_1, EVAL_2]}])
    assert problems(SCHEMA, SCHEMA_2, FILE_TYPE, TOOL, wide) == [
        f"{WHERE}: pipeline input settings: it allows hydrowf/eval@2.0.0, which the tool doesn't accept"]


def test_the_newest_datatype_versions_schema_is_the_one_used():
    first = {k: v for k, v in FILE_TYPE.items() if k != "config_schema"}
    assert problems(SCHEMA, first, {**FILE_TYPE, "version": "1.1.0"}, CONFIG, TOOL, BY_REF) == []


def test_a_datatypes_schema_is_a_registered_schema():
    assert problems(FILE_TYPE) == ["datatype hydrowf/eval-file@1.0.0: config_schema hydrowf/eval@1.0.0 is not a "
                                   "registered schema"]


# ---- render

@pytest.mark.parametrize("run, inputs", [(BY_REF, {}), (BY_INPUT, {"settings": "alice/quick@0.1.0"})],
                         ids=["registered", "pipeline-input"])
def test_the_config_is_written_as_the_file_and_recorded(run, inputs):
    workflow = rendered(SCHEMA, FILE_TYPE, CONFIG, TOOL, run, inputs=inputs)
    template = workflow["spec"]["templates"][1]
    (artifact,) = template["inputs"]["artifacts"]
    assert artifact["path"] == "/work/inputs/settings.json" and json.loads(artifact["raw"]["data"]) == CONFIG["value"]
    assert template["container"]["args"] == ["--settings", "/work/inputs/settings.json"]
    assert json.loads(workflow["metadata"]["annotations"]["hydrowf/configs"]) == {"s/settings": "alice/quick@0.1.0"}


def test_an_optional_file_left_without_a_config_is_not_staged():
    tool = {**TOOL, "args": [{"when": "settings", "args": ["--settings", "{settings}"]}],
            "inputs": [{**FILE_PARAM, "optional": True}]}
    run = pipeline({"input": "settings"}, [{**CONFIG_PARAM, "optional": True}])
    workflow = rendered(SCHEMA, FILE_TYPE, CONFIG, tool, run)
    template = workflow["spec"]["templates"][1]
    assert not template.get("inputs", {}).get("artifacts") and template["container"].get("args", []) == []
    assert "hydrowf/configs" not in workflow["metadata"]["annotations"]


# ---- memo keys

def file_keys(value):
    entries = ENTRIES.validate_python([SCHEMA, FILE_TYPE, {**CONFIG, "value": value}, {**TOOL, "memoizable": True},
                                       BY_INPUT])
    return step_keys(entries[-1], entries, {"settings": "alice/quick@0.1.0"})


def test_a_config_fed_to_a_file_is_keyed_by_its_value():
    assert file_keys(CONFIG["value"]) == file_keys(dict(CONFIG["value"])) != file_keys({"metrics": ["nse"]})
    assert set(file_keys(CONFIG["value"])) == {"s"}


DATA = "hydrowf/conus-nextgen-gpkg@1.0.0"


def with_block(data=DATA):
    """PIPELINE with its preprocess step's hydrofabric fed by a data block on `data`."""
    block = PIPELINE.model_copy(deep=True)
    step = next(s for s in block.steps if s.name == "preprocess")
    name = next(n for n, s in step.inputs.items() if isinstance(s, PipelineInput) and s.input == "hydrofabric")
    step.inputs[name] = DataInput(data=EntryRef(id=data.split("@")[0], version=data.split("@")[1]))
    return block


def test_an_input_inside_registered_data_is_keyed_as_a_data_block_on_it():
    by_url = step_keys(PIPELINE, ALL, INPUTS, lambda url: HeldBy(DATA))
    by_block = step_keys(with_block(), ALL, INPUTS, lambda url: None)
    assert by_url and by_url == by_block
    other = step_keys(PIPELINE, ALL, INPUTS, lambda url: HeldBy("hydrowf/other@1.0.0"))
    assert other["preprocess"] != by_url["preprocess"]


def test_a_path_inside_registered_data_is_part_of_its_key():
    whole = step_keys(PIPELINE, ALL, INPUTS, lambda url: HeldBy(DATA))
    inside = step_keys(PIPELINE, ALL, INPUTS, lambda url: HeldBy(DATA, "v2.2/conus_nextgen.gpkg"))
    assert whole["preprocess"] != inside["preprocess"]


def test_a_file_parameter_without_a_path_gets_the_config_at_inputs_name():
    tool = {**TOOL, "inputs": [{k: v for k, v in FILE_PARAM.items() if k != "path"}]}
    (artifact,) = rendered(SCHEMA, FILE_TYPE, CONFIG, tool, BY_REF)["spec"]["templates"][1]["inputs"]["artifacts"]
    assert artifact["path"] == "/work/inputs/settings"


def registered_keys(value):
    entries = ENTRIES.validate_python([SCHEMA, FILE_TYPE, {**CONFIG, "value": value}, {**TOOL, "memoizable": True},
                                       BY_REF])
    return step_keys(entries[-1], entries, {})


def test_a_registered_config_fed_to_a_file_is_keyed_by_its_value():
    assert set(registered_keys(CONFIG["value"])) == {"s"}
    assert registered_keys(CONFIG["value"]) != registered_keys({"metrics": ["nse"]})


def test_each_branch_of_a_fan_out_gets_its_own_config_as_the_file():
    file_type = {**FILE_TYPE, "config_schema": EVAL}
    run = {**RUN, "inputs": [{**FILE_PARAM, "path": "settings.json"}, *RUN["inputs"][1:]]}
    found = ENTRIES.validate_python([FAN_SCHEMA, QUICK, SLOW, FOLDER, file_type, PREP, run, SAVE, FANNED])
    assert check(found) == []
    workflow = render(found[-1], found, {"settings": BOTH})
    written = {t["name"]: json.loads(t["inputs"]["artifacts"][0]["raw"]["data"])
               for t in workflow["spec"]["templates"][1:] if t["name"].startswith("step-run-")}
    assert written == {"step-run-1": QUICK["value"], "step-run-2": SLOW["value"]}
    assert json.loads(workflow["metadata"]["annotations"]["hydrowf/configs"]) == {
        "run-1/settings": "alice/quick@0.1.0", "run-2/settings": "alice/slow@0.2.0"}

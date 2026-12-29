import copy
import hashlib
import json
from pathlib import Path

import pytest
import yaml
from pydantic import ValidationError

from hydrowf_core.models import ENTRIES, Parameter, Pipeline, run_hash
from hydrowf_core.models.entries import Value
from hydrowf_core.adapters.argo import draft_body, step_keys
from hydrowf_core.registry import check

RAW = yaml.safe_load((Path(__file__).parent / "fixtures" / "entries.yaml").read_text())


def registry():
    """A fresh copy of the fixture registry (as dicts) and its pipeline entry."""
    raw = copy.deepcopy(RAW)
    return raw, next(x for x in raw if x["kind"] == "pipeline")


def step(pipeline, name):
    return next(s for s in pipeline["steps"] if s["name"] == name)


def test_fixture_registry_has_no_problems():
    assert check(ENTRIES.validate_python(RAW)) == []


def test_order_puts_linked_steps_after_their_sources():
    raw, p = registry()
    p["steps"].reverse()                                  # preprocess listed before subset
    assert Pipeline.model_validate(p).order() == ["subset", "preprocess"]


# ---- wiring the Pipeline model sees on its own

@pytest.mark.parametrize("change, message", [
    (lambda p: p["steps"].append(copy.deepcopy(p["steps"][0])), "step names must be unique"),
    (lambda p: step(p, "subset")["inputs"].update(outlet={"input": "nope"}), "pipeline input 'nope' is not declared"),
    (lambda p: step(p, "preprocess")["inputs"].update(hydrofabric={"step": "nope", "output": "x"}),
     "links to unknown step 'nope'"),
    (lambda p: p["outputs"].update(x={"step": "nope", "output": "y"}), "output x: links to unknown step"),
])
def test_bad_wiring_is_rejected(change, message):
    raw, p = registry()
    change(p)
    with pytest.raises(ValidationError, match=message):
        Pipeline.model_validate(p)


# ---- labels: how the pipeline shows a data source or config it reads

HF = "hydrowf/hydrofabric-v2.2@1.0.0"                     # the fixture's subset step reads it as {data}


@pytest.mark.parametrize("label", ["CONUS hydrofabric · v2.2", "x", "Río Grande 🌊", "a  b"])
def test_a_label_names_a_source_a_step_reads_and_is_kept(label):
    raw, p = registry()
    p["labels"] = {HF: label}
    assert Pipeline.model_validate(p).model_dump()["labels"] == {HF: label}
    assert check(ENTRIES.validate_python(raw)) == []


def test_a_config_a_step_reads_can_be_labelled():
    raw, p = registry()
    step(p, "subset")["inputs"]["settings"] = {"config": {"id": "alice/lstm-realization", "version": "0.1.0"}}
    p["labels"] = {"alice/lstm-realization@0.1.0": "LSTM setup"}
    assert Pipeline.model_validate(p).labels == {"alice/lstm-realization@0.1.0": "LSTM setup"}


def test_labels_leave_memo_keys_unchanged():
    raw, p = registry()
    subset = step(p, "subset")["tool"]
    for entry in raw:                                     # the fixture's tools aren't memoizable: no keys to compare
        if entry["kind"] == "tool" and (entry["id"], entry["version"]) == (subset["id"], subset["version"]):
            entry["memoizable"] = True
    entries = ENTRIES.validate_python(raw)
    inputs = {"outlet": "wb-1", "start": "2020-01-01", "end": "2020-02-01"}
    plain = step_keys(Pipeline.model_validate(p), entries, inputs)
    labelled = step_keys(Pipeline.model_validate({**p, "labels": {HF: "CONUS"}}), entries, inputs)
    assert plain and "subset" in plain                     # the step reading the labelled source has a key
    assert plain == labelled


@pytest.mark.parametrize("labels, message", [
    ({"hydrowf/hydrofabric-v2.2@9.9.9": "x"}, "no step reads that data source or config"),   # another version
    ({"hydrowf/nwm-retrospective-3.0-forcing@1.0.0": "x"}, "no step reads"),               # registered, not read
    ({"subset": "x"}, "no step reads"),                                                   # a step, not a source
    ({HF: ""}, "at least 1 character"),
    ({HF: "x" * 65}, "at most 64 characters"),
    ({"x" * 137: "x"}, "at most 136 characters"),
    *[({HF: bad}, "should match pattern") for bad in [
        " padded", "padded ", "\tx", "\u00a0x", "x\u3000", "two\nlines", "a\x7fb", "a\x85b", "a\u2028b", "a\u202eb",
        "\ufeffx", "a\u2066b"]],
])
def test_bad_labels_are_rejected(labels, message):
    raw, p = registry()
    p["labels"] = labels
    with pytest.raises(ValidationError, match=message):
        Pipeline.model_validate(p)


@pytest.mark.parametrize("change", [
    lambda p: step(p, "subset")["inputs"].update(outlet={"step": "preprocess", "output": "ngen_run"}),   # a <-> b
    lambda p: step(p, "subset")["inputs"].update(feature={"step": "subset", "output": "region"}),    # self
])
def test_cycles_are_rejected(change):
    raw, p = registry()
    change(p)
    with pytest.raises(ValidationError, match="cycle"):
        Pipeline.model_validate(p)


# ---- run_hash: what a run does, whatever the pipeline is called (draft runs)

def hashed(change=lambda p: None):
    raw, p = registry()
    change(p)
    return run_hash(Pipeline.model_validate(p))


@pytest.mark.parametrize("change", [
    lambda p: p.update(id="alice/other", version="9.9.9", title="t", description="d", tags=["x"], owner="alice",
                       visibility="public"),
    lambda p: p.update(labels={HF: "CONUS hydrofabric"}),
], ids=["about-fields", "labels"])
def test_the_run_hash_ignores_what_no_run_reads(change):
    assert hashed(change) == hashed()


def test_the_run_hash_is_of_canonical_json_without_defaults():
    raw, p = registry()                                   # the fixture writes no default
    runs = json.dumps({"inputs": p["inputs"], "outputs": p["outputs"], "steps": p["steps"]},
                      sort_keys=True, separators=(",", ":"), ensure_ascii=False)
    assert run_hash(Pipeline.model_validate(p)) == hashlib.sha256(runs.encode()).hexdigest()


def test_a_draft_body_keeps_kind_and_leaves_defaults_out():
    raw, p = registry()
    written = json.loads(draft_body(Pipeline.model_validate(p)))
    assert "for_each" not in written["steps"][0] and "formats" not in written["steps"][0]
    assert "visibility" not in written and written["kind"] == "pipeline"      # kind kept: an Entry needs it


@pytest.mark.parametrize("value", [True, False, 0, 1, 1.0, 0.0, 2.5, "", "nwm", [1, 2], [True], ["a", "b"]])
def test_a_draft_body_reads_back_as_the_same_pipeline(value):
    raw, p = registry()
    step(p, "preprocess")["inputs"]["source"] = {"value": value}
    step(p, "subset")["formats"] = {"region": "hydrowf/hydrofabric-gpkg"}
    pipeline = Pipeline.model_validate(p)
    for read in (Pipeline.model_validate_json(draft_body(pipeline)),
                 ENTRIES.validate_json(f"[{draft_body(pipeline)}]")[0]):
        assert read.model_dump_json() == pipeline.model_dump_json()           # JSON: 1 and 1.0 differ, == doesn't


@pytest.mark.parametrize("change", [
    lambda p: step(p, "preprocess")["inputs"].update(source={"value": "aorc"}),
    lambda p: step(p, "preprocess")["tool"].update(version="4.9.6"),
    lambda p: p["inputs"].append({"name": "extra", "type": "string", "optional": True}),
    lambda p: p["outputs"].update(region={"step": "subset", "output": "region"}),
], ids=["a-step-source", "a-tool-version", "an-input", "an-output"])
def test_the_run_hash_changes_with_what_a_run_does(change):
    assert hashed(change) != hashed()


# ---- checks that need the other entries (hydrowf_core.registry.check)

@pytest.mark.parametrize("change, message", [
    (lambda p: step(p, "subset").update(tool={"id": "hydrowf/hydrofabric-subset", "version": "9.9.9"}),
     "hydrofabric-subset@9.9.9 is not a registered tool"),
    (lambda p: step(p, "preprocess")["inputs"].pop("start_date"), "required input 'start_date' is not connected"),
    (lambda p: step(p, "preprocess")["inputs"].update(extra={"value": 1}), "has no input 'extra'"),
    (lambda p: step(p, "preprocess")["inputs"].update(source={"value": "daymet"}), "not one of"),
    (lambda p: step(p, "preprocess")["inputs"].update(feature={"value": 5}), "5 is not a string"),
    (lambda p: step(p, "preprocess")["inputs"].update(hydrofabric={"step": "subset", "output": "nope"}),
     "has no output 'nope'"),
    (lambda p: step(p, "preprocess")["inputs"].update(feature={"step": "subset", "output": "region"}),
     "subset.region is file of hydrowf/hydrofabric-gpkg, the parameter wants string"),
    (lambda p: step(p, "preprocess")["inputs"].update(
        hydrofabric={"data": {"id": "hydrowf/hydrofabric-v2.2", "version": "1.0.0"}}),
     "data hydrowf/hydrofabric-v2.2 is hydrowf/hydrofabric, the parameter wants hydrowf/hydrofabric-gpkg"),
    (lambda p: p["outputs"].update(run={"step": "preprocess", "output": "nope"}), "has no output 'nope'"),
])
def test_registry_check_reports_mismatches(change, message):
    raw, p = registry()
    change(p)
    problems = check(ENTRIES.validate_python(raw))
    assert len(problems) == 1 and message in problems[0], problems


def test_unknown_datatype_on_a_tool_param_is_reported():
    raw, _ = registry()
    raw = [x for x in raw if x.get("id") != "hydrowf/hydrofabric-graph"]
    assert check(ENTRIES.validate_python(raw)) == [
        "tool hydrowf/ngiab-preprocess@4.9.5: parameter hydrofabric_graph: 'hydrowf/hydrofabric-graph' "
        "is not a registered datatype"]


def test_a_pipeline_default_must_fit_the_pattern_of_the_tool_param_it_feeds():
    raw = copy.deepcopy(RAW)
    to_cng = next(x for x in raw if x.get("id") == "hydrowf/ngiab-to-cng")
    next(p for p in to_cng["inputs"] if p["name"] == "configuration_name")["pattern"] = "[a-z]+"   # "ngiab" fits
    assert check(ENTRIES.validate_python(raw)) == [
        "pipeline hydrowf/ngiab-simulation@0.1.0: step to-cng.configuration_name: pipeline input "
        "configuration_name's default 'ngiab_cfe_default' does not match [a-z]+"]


# ---- values published in an entry reach a step's args as written, and a run's JSON record

UNPUBLISHABLE = [("{{workflow.name}}", "string"), ("{{=sprig.env('HOME')}}", "string"), ("a $b", "string"),
                 ("two\nlines", "string"), (float("nan"), "float"), (float("inf"), "float"),
                 (["ok", "{{x}}"], "string"), ([1.0, float("nan")], "float"), ("a { b", "string"),
                 ("a\tb", "string"), (float("-inf"), "float")]
IDS = ["variable", "expression", "dollar", "newline", "nan", "infinity", "list-text", "list-number", "lone-brace",
       "tab", "minus-infinity"]


@pytest.mark.parametrize("value, kind", UNPUBLISHABLE, ids=IDS)
def test_a_default_argo_or_json_cant_take_is_refused(value, kind):
    with pytest.raises(ValidationError, match="finite number|can't hold"):
        Parameter(name="x", type=kind, many=isinstance(value, list), default=value)


@pytest.mark.parametrize("value, kind", UNPUBLISHABLE, ids=IDS)
def test_a_step_value_argo_or_json_cant_take_is_refused(value, kind):
    with pytest.raises(ValidationError, match="finite number|can't hold"):
        Value(value=value)


def test_ordinary_published_values_are_kept():
    assert Parameter(name="x", type="string", default="ngiab_cfe (v2) #1, 50%").default == "ngiab_cfe (v2) #1, 50%"
    assert Value(value=[0.5, -3.0, 1e300]).value == [0.5, -3.0, 1e300]

"""x-hydrowf-graph, the schema keyword that says where a config's nodes and edges are (design graph-hint.md)."""
import pytest
from pydantic import ValidationError

from hydrowf_core.models import ConfigSchema
from hydrowf_core.models.entries import graph_problem

ROW = {"type": "object", "properties": {"model": {"enum": ["a", "b"]}, "input": {"type": "string"},
                                        "from": {"type": "string"}, "output": {"type": "string"}}}
HINT = {"nodes": "/models", "edges": "/connections", "from": "from", "from_port": "output", "to": "model",
        "to_port": "input", "sources": ["forcing"], "ordered": True, "groups": "/groups", "group_label": "catchments",
        "defaults": "hydrowf/ngen-default-connections"}


def chain(**hint):
    """A schema shaped like ngen-model-chain 1.4.0 (models and connections through $defs, groups holding both)."""
    return {"type": "object", "$defs": {"models": {"type": "array", "items": {"enum": ["a", "b"]}},
                                        "connections": {"type": "array", "items": ROW}},
            "properties": {"models": {"$ref": "#/$defs/models"}, "connections": {"$ref": "#/$defs/connections"},
                           "groups": {"type": "array", "items": {"type": "object", "properties": {
                               "catchments": {"type": "array", "items": {"type": "string"}},
                               "models": {"$ref": "#/$defs/models"},
                               "connections": {"$ref": "#/$defs/connections"}}}}},
            "x-hydrowf-graph": {k: v for k, v in {**HINT, **hint}.items() if v is not None}}


def test_a_chain_s_hint_is_accepted_and_published():
    assert graph_problem(chain()) is None
    entry = ConfigSchema.model_validate({"kind": "schema", "id": "hydrowf/chain", "version": "1.5.0", "title": "c",
                                         "json_schema": chain()})
    assert entry.json_schema["x-hydrowf-graph"]["nodes"] == "/models"        # kept as written


def test_the_map_shape_takes_a_separator_and_no_ends():
    schema = {"type": "object", "properties": {"models": {"type": "array", "items": {"type": "string"}},
                                               "wiring": {"type": "object"}},
              "x-hydrowf-graph": {"nodes": "/models", "edges": "/wiring", "separator": "."}}
    assert graph_problem(schema) is None
    schema["x-hydrowf-graph"]["from"] = "a"
    assert "no from, to or ports" in graph_problem(schema)


def test_a_schema_without_the_hint_or_with_others_x_keys_is_left_alone():
    assert graph_problem({"type": "object"}) is None
    assert graph_problem({"type": "object", "x-acme-colour": "red"}) is None


@pytest.mark.parametrize(("change", "message"), [
    ({"nodes": "/model"}, "nodes: /model is not an array property"),
    ({"nodes": "/connections"}, "holds names"),
    ({"edges": "/models/x"}, "edges: /models/x is not an array or object property"),
    ({"to": "target"}, "target is not a property of the items of /connections"),
    ({"to_port": "inputs"}, "inputs is not a property"),
    ({"from": None}, "name their from and to fields"),
    ({"group_label": "names"}, "names is not a property of the items of /groups"),
    ({"groups": "/models"}, "groups: /models is not an array of objects"),
    ({"defaults": "ngen-default-connections"}, "not an entry id"),
    ({"nodes": "models"}, "x-hydrowf-graph nodes:"),                 # the keyword's own schema: a pointer
    ({"colour": "red"}, "Additional properties are not allowed"),
    ({"ordered": "yes"}, "x-hydrowf-graph ordered:"),
])
def test_a_wrong_hint_fails_the_publish_with_why(change, message):
    assert message in graph_problem(chain(**change))
    with pytest.raises(ValidationError, match="x-hydrowf-graph"):
        ConfigSchema.model_validate({"kind": "schema", "id": "hydrowf/chain", "version": "1.5.0", "title": "c",
                                     "json_schema": chain(**change)})


def test_group_label_needs_groups():
    assert "group_label names a field of groups" in graph_problem(chain(groups=None))


def test_a_misspelt_hydrowf_keyword_is_refused():
    schema = chain()
    schema["x-hydrowf-grpah"] = schema.pop("x-hydrowf-graph")
    assert graph_problem(schema) == ("x-hydrowf-grpah is not a hydrowf keyword: "
                                     "the one a schema takes is x-hydrowf-graph")

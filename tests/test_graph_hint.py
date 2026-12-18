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


def odd(**props):
    """chain() with some of its top-level properties replaced."""
    schema = chain()
    schema["properties"] = {**schema["properties"], **props}
    return schema


@pytest.mark.parametrize(("schema", "message"), [
    ({"type": "object", "x-hydrowf-graph": "x"}, "x-hydrowf-graph: 'x' is not of type 'object'"),
    ({"type": "object", "x-hydrowf-graph": []}, "is not of type 'object'"),
    (odd(models={"type": "array", "items": True}), "holds names"),
    (odd(models={"type": "array", "items": {"enum": [1, 2]}}), "holds names"),
    (odd(models={"type": ["array", "null"], "items": {"type": "string"}}), "is not an array property"),
    (odd(models=True), "is not an array property"),
    (odd(connections={"type": "array", "items": True}), "are objects (type: object)"),
    (odd(connections={"type": "array", "items": {"properties": ROW["properties"]}}), "are objects"),
    ({**chain(), "x-hydrowf-graph": {"nodes": "/models", "edges": "/connections", "sources": ["forcing\n"],
                                     "from": "from", "to": "model"}}, "x-hydrowf-graph sources/0:"),
])
def test_odd_shapes_are_refused_never_crash(schema, message):
    assert message in graph_problem(schema)


def test_the_map_shape_needs_its_separator():
    schema = {"type": "object", "properties": {"models": {"type": "array", "items": {"type": "string"}},
                                               "wiring": {"type": "object"}},
              "x-hydrowf-graph": {"nodes": "/models", "edges": "/wiring"}}
    assert "take a separator" in graph_problem(schema)


def test_a_problem_inside_a_group_says_so():
    schema = chain()
    group = schema["properties"]["groups"]["items"]["properties"]
    group["connections"] = {"type": "array", "items": {"type": "object", "properties": {"model": {"type": "string"}}}}
    assert graph_problem(schema).endswith("in each of /groups")


def test_group_label_needs_groups():
    assert "group_label names a field of groups" in graph_problem(chain(groups=None))


def test_a_misspelt_hydrowf_keyword_is_refused():
    schema = chain()
    schema["x-hydrowf-grpah"] = schema.pop("x-hydrowf-graph")
    assert graph_problem(schema) == ("x-hydrowf-grpah is not a hydrowf keyword: "
                                     "the one a schema takes is x-hydrowf-graph")


# The inputs shape (revision 2, §2.1): a realization's modules each list their inputs; a catalog says what each gives.
MODULE = {"type": "object", "properties": {"params": {"type": "object", "properties": {
    "model_type_name": {"type": "string"},
    "variables_names_map": {"type": "object", "additionalProperties": {"type": "string"}}}}}}
INPUTS = {"root": "/global", "nodes": "/formulations/0/params/modules", "node_name": "/params/model_type_name",
          "node_inputs": "/params/variables_names_map", "catalog": "hydrowf/ngiab-ciroh-models-catalog",
          "sources": ["forcing"], "groups": "/catchments"}


def realization(**hint):
    """A schema shaped like ngen-realization 2.0.1: modules under global's first formulation, catchments a map."""
    group = {"type": "object", "properties": {"formulations": {"type": "array", "items": {
        "type": "object", "properties": {"params": {"type": "object", "properties": {
            "modules": {"type": "array", "items": {"$ref": "#/$defs/module"}}}}}}}}}
    return {"type": "object", "$defs": {"module": MODULE, "group": group},
            "properties": {"global": {"$ref": "#/$defs/group"},
                           "catchments": {"type": "object", "additionalProperties": {"$ref": "#/$defs/group"}}},
            "x-hydrowf-graph": {k: v for k, v in {**INPUTS, **hint}.items() if v is not None}}


def test_a_realization_s_inputs_hint_is_accepted_and_published():
    assert graph_problem(realization()) is None
    assert graph_problem(realization(node_inputs=None, groups=None, root=None,
                                     nodes="/global/formulations/0/params/modules")) is None
    entry = ConfigSchema.model_validate({"kind": "schema", "id": "hydrowf/realization", "version": "2.0.1",
                                         "title": "r", "json_schema": realization()})
    assert entry.json_schema["x-hydrowf-graph"]["catalog"] == "hydrowf/ngiab-ciroh-models-catalog"


@pytest.mark.parametrize(("change", "message"), [
    ({"node_name": None}, "names its node_name"),
    ({"catalog": None}, "names its catalog"),
    ({"edges": "/x"}, "has no edges"),
    ({"defaults": "hydrowf/x"}, "has no defaults"),
    ({"ordered": True}, "has no ordered"),
    ({"root": "/nope"}, "root: /nope is not an object property"),
    ({"nodes": "/formulations/0/params"}, "is not an array property"),
    ({"nodes": "/formulations"}, "node_name: /params/model_type_name is not a string property of each node"),
    ({"node_name": "/params/variables_names_map"}, "is not a string property"),
    ({"node_inputs": "/params/model_type_name"}, "node_inputs: /params/model_type_name is not an object"),
    ({"catalog": "ngiab"}, "catalog: 'ngiab' is not an entry id"),
    ({"groups": "/global"}, "groups: /global is not a map of objects"),
    ({"groups": "/catchments/x"}, "is not an array of objects, or a map of them"),
    ({"group_label": "id"}, "labelled by their keys"),
])
def test_a_wrong_inputs_hint_fails_the_publish_with_why(change, message):
    assert message in graph_problem(realization(**change))
    with pytest.raises(ValidationError, match="x-hydrowf-graph"):
        ConfigSchema.model_validate({"kind": "schema", "id": "hydrowf/realization", "version": "2.0.1",
                                     "title": "r", "json_schema": realization(**change)})


def test_a_list_hint_still_needs_its_edges():
    assert "edges is required" in graph_problem(chain(edges=None))


def test_an_inputs_problem_inside_a_map_group_says_so():
    schema = realization()
    schema["properties"]["catchments"] = {"type": "object", "additionalProperties": {
        "type": "object", "properties": {"formulations": {"type": "array", "items": {"type": "object"}}}}}
    assert graph_problem(schema).endswith("in each of /catchments")


def test_node_inputs_alone_makes_it_the_inputs_shape():
    hint = {"nodes": "/global/formulations/0/params/modules", "node_inputs": "/params/variables_names_map"}
    assert "names its node_name" in graph_problem({**realization(), "x-hydrowf-graph": hint})


def test_list_and_map_hints_take_no_root_and_no_map_groups_as_before():
    assert "root is for the inputs shape" in graph_problem(chain(root="/groups"))
    schema = chain()
    schema["properties"]["groups"] = {"type": "object", "additionalProperties": schema["properties"]["groups"]["items"]}
    assert graph_problem(schema) == "x-hydrowf-graph groups: /groups is not an array of objects"


def test_a_numbered_segment_steps_into_an_array_in_any_shape():
    schema = chain(nodes="/groups/0/models", groups=None, group_label=None)
    assert graph_problem(schema) is None
    assert "is not an array property" in graph_problem(chain(nodes="/models/0/x", groups=None, group_label=None))


def odd_module(module):
    """realization() whose modules' items are `module`."""
    schema = realization()
    schema["$defs"]["module"] = module
    return schema


@pytest.mark.parametrize(("schema", "message"), [
    (odd_module(True), "holds objects (type: object)"),
    (odd_module({"type": "string"}), "holds objects (type: object)"),
    (odd_module({"type": "object", "properties": {"params": {"type": "object", "properties": {
        "model_type_name": {"enum": ["CFE", 3]}}}}}), "node_name: /params/model_type_name is not a string"),
    ({**realization(), "properties": {**realization()["properties"], "global": {"type": "array"}}},
     "root: /global is not an object property"),
    ({**realization(), "properties": {**realization()["properties"],
                                      "catchments": {"type": "object", "additionalProperties": True}}},
     "is not a map of objects"),
    ({**realization(), "properties": {**realization()["properties"],
                                      "catchments": {"type": "object", "additionalProperties": False}}},
     "is not a map of objects"),
])
def test_odd_inputs_shapes_are_refused_never_crash(schema, message):
    assert message in graph_problem(schema)


def test_node_name_may_be_an_enum_of_strings():
    enum = {"type": "object", "properties": {"params": {"type": "object", "properties": {
        "model_type_name": {"enum": ["CFE", "NoahOWP"]}, "variables_names_map": {"type": "object"}}}}}
    assert graph_problem(odd_module(enum)) is None

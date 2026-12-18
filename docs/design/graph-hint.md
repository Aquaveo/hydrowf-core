# x-hydrowf-graph: a schema says its configs hold a graph

Status: approved 2026-12-17; revision 2 (the inputs shape, §2.1) approved 2026-12-18.

## 1. Summary

Some configs describe parts that feed each other: a NextGen model chain lists models and which model's output feeds
which input. A client can draw that wiring, but only if it knows where the parts and links are in the value. A
schema says so with one keyword, `x-hydrowf-graph`: JSON Pointers to the parts (nodes) and links (edges), and which
fields of a link name its two ends.

- It is a platform keyword, like `x-hydrowf-schemas` on OGC inputs: defined here, checked when a schema is
  published, read by any client (the studio's Graph tab first: hydrowf-studio `docs/design/graph-tab.md`).
- It never affects validation: a config is valid or not by the schema's standard keywords alone.
- It is the only display keyword for now; anything else a client shows comes from standard JSON Schema (`title`,
  `description`).

## 2. The keyword

At the top level of a config schema:

```json
"x-hydrowf-graph": {
  "nodes": "/models",
  "edges": "/connections",
  "from": "from", "from_port": "output",
  "to": "model",  "to_port": "input",
  "sources": ["forcing"],
  "ordered": true,
  "groups": "/groups", "group_label": "catchments",
  "defaults": "hydrowf/ngen-default-connections"
}
```

| Field | Required | Meaning |
|---|---|---|
| `nodes` | yes | Pointer to an array of node names (strings), in order |
| `edges` | yes | Pointer to the edges: an array of objects, or an object (map shape, below) |
| `from`, `to` | list shape | In an edge object, the fields naming its source and target node |
| `from_port`, `to_port` | no | The fields naming what leaves the source and what it feeds in the target |
| `separator` | map shape | Splits `node<separator>port` addresses |
| `sources` | no | Names an edge may come from that aren't nodes (such as `forcing`) |
| `ordered` | no (false) | A **default** edge counts only when its source comes before its target in `nodes` |
| `groups` | no | Pointer to an array of objects that each hold a graph of their own, at the same `nodes` and `edges` pointers (relative to the object) |
| `group_label` | no | The field of a group that names it |
| `defaults` | no | A config id whose newest version holds default edges at the same `edges` pointer |

Pointers are into the **config's value** (`/models` is the value's `models`).

### Two shapes of edges

- **List**: `edges` points to an array of objects; `from` and `to` (and the optional ports) name their fields.
- **Map**: `edges` points to an object whose keys are targets and values sources, each `node<separator>port`
  (`{"b.rain": "a.runoff"}` with `separator: "."`). `from`, `to` and the ports aren't given.

A third shape, **inputs**, has no edges in the value: each node lists its own inputs, and a catalog says what
every node gives (§2.1).

### 2.1 The inputs shape (revision 2)

Some configs never name an input's producer: a NextGen realization says CFE's rain input reads the variable
`QINSUR`, and ngen finds at run time which module gives `QINSUR`. To draw it, a client needs what each kind of node
takes and gives, which the config doesn't hold. A **catalog**, a config of its own named by the hint, holds it, so
the model list can change (a new run image) without a new version of the schema that points at it.

```json
"x-hydrowf-graph": {
  "root": "/global",
  "nodes": "/formulations/0/params/modules",
  "node_name": "/params/model_type_name",
  "node_inputs": "/params/variables_names_map",
  "catalog": "hydrowf/ngiab-ciroh-models-catalog",
  "sources": ["forcing"],
  "groups": "/catchments"
}
```

| Field | Required | Meaning |
|---|---|---|
| `root` | no (`""`) | Pointer to the object the graph is in; `nodes` is relative to it. Groups are such objects too |
| `nodes` | yes | Pointer, relative to the root or a group, to an array of node **objects**, in order |
| `node_name` | inputs shape | Pointer, relative to a node object, to its name (a string, or an enum of strings): the key it has in the catalog |
| `node_inputs` | no | Pointer, relative to a node object, to a map from an input to the name it reads (and from an output to the name it gives under) |
| `catalog` | inputs shape | A config id whose newest version is the catalog (below) |
| `groups` | no | As in §2; here it may also point to an **object**, whose keys label the groups (no `group_label`) |

`edges`, `from`, `to`, the ports, `separator`, `ordered` and `defaults` aren't given in this shape.

The catalog's value has a fixed layout, defined here:

```json
{
  "nodes":   {"CFE": {"label": "cfe", "inputs": {"atmosphere_water__liquid_equivalent_precipitation_rate": "mm h-1", "…": ""},
                      "outputs": {"RAIN_RATE": "mm h-1", "…": ""}}, "…": {}},
  "sources": {"forcing": {"APCP_surface": "mm h^-1", "…": ""}}
}
```

A node's `inputs` and `outputs` are objects whose keys are the names (values, such as units, are for display);
`label` is optional, the name shown on the box. A source's object lists the names it gives.

## 3. The rule clients apply

For the value and each group:

1. Nodes: the strings at `nodes`.
2. Default edges, if `defaults` is set and its config is readable: those whose target is a node and whose source is a
   source or a node (and, when `ordered`, a node before the target), in the defaults' order. A later default for the
   same target and `to_port` replaces an earlier one.
3. The value's edges: each replaces the default for the same target and `to_port`, or adds one.
4. An edge naming a node that isn't in `nodes` or `sources` is still an edge; a client shows it as not in the graph.

The studio implements it in `graphOf` (graph-tab.md); hydrowf-tools tests its defaults against the same rule.

**Inputs shape**, for the root and each group:

1. Nodes: the objects at `nodes`; each is named by `node_name` and drawn with the catalog's `label` when it has one.
2. What each node gives: every output its catalog entry lists, under the name `node_inputs` maps it to (else its
   own). What each source gives: its catalog list.
3. For each input a node's catalog entry lists, the name it reads is `node_inputs[input]`, else the input's own name.
   Its edge comes from the one **other** node, or the one source, that gives that name: from a later node too (the
   config's tool decides what that means; ngen reads the time step before).
4. No giver: the input is drawn as unfed. Two or more: drawn from each, marked as a clash. A node the catalog
   doesn't have: its box is drawn, marked as not in the catalog, with edges only for the names it maps.
5. No readable catalog: the nodes are drawn without edges, said so.

This is the rule hydrowf-tools' `ngen-realization-prepare` checks a realization with before ngen starts, so the
graph shows what the check passed; the tool may know more about a node than its catalog entry (SLoTH gives the names
its `model_params` set), which the graph then shows as unfed.

## 4. Checked when a schema is published

`schema_problem` (`models/entries.py`) adds `graph_problem(json_schema)`, so a bad hint fails the publish with a
reason:

- `x-hydrowf-graph` matches a fixed JSON Schema for the keyword (the fields and types above; no others).
- Any other `x-hydrowf-*` key at the top level is refused (a typo would otherwise be ignored silently). Other `x-`
  keys are left alone.
- Each pointer resolves through the schema's `properties` (following `$ref` to `$defs`) to the right type: `nodes`
  to an array of strings (`type: string`, or an `enum` of strings); `edges` to an array whose items say
  `type: object` (list) or an object (map); `groups` to an array of objects in which `nodes` and `edges` resolve too.
  A `$ref` is followed alone: keywords beside it, and `allOf`, aren't read, so the properties a hint names are
  written plainly (directly or in a `$defs` entry).
- `from`, `to` and the ports are properties of the edge items; `group_label` a property of the group items.
- List shape needs `from` and `to`; map shape needs `separator` and has no `from`, `to` or ports.
- `defaults` is an entry id (`<namespace>/<name>`); whether it exists is not checked (a missing one only hides
  defaults, §3).
- Inputs shape (`node_name`, `node_inputs` or `catalog` given): `node_name` and `catalog` are required; `edges`, `from`, `to`,
  the ports, `separator`, `ordered` and `defaults` are refused. `root` resolves to an object; `nodes` (from the root,
  and from a group item) to an array of objects; `node_name` to a string (or an enum of strings) and `node_inputs` to an object, within the
  node items. `groups` may resolve to an object whose `additionalProperties` hold the nodes. `catalog` is an entry
  id, not checked to exist. `root` and map groups are refused in the list and map shapes, which don't read them.
- In any shape, a pointer segment that is a number steps into an array's `items` (clients already index arrays).
- Since `$ref` is followed alone and `if`/`then` isn't read, a schema names the properties its hint reaches plainly
  (a realization whose modules sit in a `then` declares them in a `$defs` entry too, changing nothing it accepts).

Changes to the keyword are additive only: new optional fields or shapes. A field never changes meaning; that would
be a new keyword. Schemas published with today's hint keep working.

## 5. Not in this change

- Display keywords (a tab's name, arrow labels): the edges property's `title` and the ports cover them.
- Checking a config's edges against its nodes at publish (a link to a model not in the chain): that is the schema's
  or the tool's to refuse, as now.

## 6. Tests

`graph_problem`: a valid hint (list and map shapes, groups, `$ref`d properties); each refusal in §4 with its
message; another `x-` key passes; a schema without the hint passes. Revision 2: a valid inputs-shape hint (root,
numbered segment, map groups); each of its refusals; a list- or map-shape hint is unchanged by it.

## 7. Phases

| # | Phase |
|---|---|
| 1 | `graph_problem` in `schema_problem`, with tests; this document |
| 2 | Revision 2: the inputs shape in `graph_problem`, with tests; this document's §2.1 and §3 |

Revision 2's first user (hydrowf-tools and the studio, each with its own design and PRs):

- hydrowf-tools: the catalog config (`hydrowf/ngiab-ciroh-models-catalog`, following a schema `hydrowf/ngen-model-catalog`; made from `models.json`, which the
  ngen-realization-builder image's build probes from the run image), the realization schema 2.0.1 with the hint,
  and the realization path moved onto 2.0.1 (datatype, prepare, pipelines, starter realizations). Model chains stop
  being run inputs: a chain only builds a realization (`ngen-build-realization`), saved as a config and run as one.
- studio: the inputs shape in `graphOf`, so a realization gets the Connections view a chain has.

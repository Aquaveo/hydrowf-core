# x-hydrowf-graph: a schema says its configs hold a graph

Status: approved 2026-12-17.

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

A third shape (each node lists its inputs) is left until a schema needs it; adding it is additive (§4).

## 3. The rule clients apply

For the value and each group:

1. Nodes: the strings at `nodes`.
2. Default edges, if `defaults` is set and its config is readable: those whose target is a node and whose source is a
   source or a node (and, when `ordered`, a node before the target), in the defaults' order. A later default for the
   same target and `to_port` replaces an earlier one.
3. The value's edges: each replaces the default for the same target and `to_port`, or adds one.
4. An edge naming a node that isn't in `nodes` or `sources` is still an edge; a client shows it as not in the graph.

The studio implements it in `graphOf` (graph-tab.md); hydrowf-tools tests its defaults against the same rule.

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

Changes to the keyword are additive only: new optional fields or shapes. A field never changes meaning; that would
be a new keyword. Schemas published with today's hint keep working.

## 5. Not in this change

- Display keywords (a tab's name, arrow labels): the edges property's `title` and the ports cover them.
- Checking a config's edges against its nodes at publish (a link to a model not in the chain): that is the schema's
  or the tool's to refuse, as now.

## 6. Tests

`graph_problem`: a valid hint (list and map shapes, groups, `$ref`d properties); each refusal in §4 with its
message; another `x-` key passes; a schema without the hint passes.

## 7. Phases

| # | Phase |
|---|---|
| 1 | `graph_problem` in `schema_problem`, with tests; this document |

# Configs: schema and config entries

Status: draft for review (2026-12-10). Builds on [user-data.md](user-data.md) (a datatype and its copies) and
[namespaces.md](namespaces.md) (who may publish an id).

## 0. Two new kinds

A **schema** is the rules for some settings. A **config** is one document that follows those rules. Their
relation is the one a datatype has with its data sources.

```
             the shape                 a copy / an instance
data         datatype  ngen-run@1.0.0  ◄─type──    data    my-basin-run@1.0.0
settings     schema    ngen-realization@1.0.0  ◄─type──    config  lstm-realization@0.1.0
```

| Kind | Holds | Example |
|---|---|---|
| `datatype` | how every copy of some data is stored | `hydrowf/ngen-run` |
| `data` | one copy, at one place | `alice/my-basin-run` |
| `schema` | a JSON Schema: which fields, their types, what is required | `hydrowf/ngen-realization` |
| `config` | one JSON object that the schema accepts | `alice/lstm-realization` |
| `tool` | a container and its parameters | `hydrowf/ngiab-run` |
| `pipeline` | steps of tools wired together | `hydrowf/ngiab-simulation` |

The platform never reads what a config means. It checks the config against its schema, hands it to the tool
as a file, and records it. Only the tool understands it. That is what lets the same two kinds serve any model:
a NextGen realization, a TEEHR evaluation's metrics, a calibration's parameter ranges, a tool's saved preset.

## 1. Goals and non-goals

Goals:
1. **A user can publish a config** and use it in their pipelines; a public config anyone can use.
2. **A tool declares which configs it takes** by the schema versions its parameter accepts. The canvas and
   the registry connect only a config whose schema the parameter accepts.
3. **A config is checked when it is published**, so a malformed one fails at upload, not minutes into a job.
4. **Changing a config re-runs the steps that read it**, never reuses a result made with another config.

Non-goals (later, if needed): a one-off config passed inline at execute; a tool writing a config as an
output (calibration results); configs as STAC Items; the studio's forms (task 9).

## 2. Entries

### 2.1 Schema (`kind: schema`)

```yaml
- kind: schema
  id: hydrowf/ngen-realization
  version: 1.0.0
  title: NextGen realization (portable, no per-run keys)
  json_schema:
    type: object
    required: [global]
    properties: {...}
```

`json_schema` is a JSON Schema, draft 2020-12. Rules, all checked by the model on its own:

- **It is a valid 2020-12 schema** (the meta-schema check). `$schema`, when given, is the 2020-12 URI.
- **Its top level says `type: object`.** Every config is a JSON object: a form can show it, a tool reads one
  file, and a later version can add fields.
- **`$ref` only names one of the schema's `$defs`** (`#/$defs/module`), and the `$defs` never refer to each
  other in a cycle or through more than 32 levels: a schema isn't recursive. `$id`, `$anchor`, `$dynamicRef` and `$dynamicAnchor` are refused.
  The registry never fetches a URL while validating (the validator also gets an empty `referencing.Registry`).
- **Its patterns are registry patterns**, at most 64. Every `pattern` must pass `pattern_problem` (pydantic's Rust
  engine: no lookarounds or backreferences; its own size and nesting limits). Python's `re` never sees them: not
  to match (its backtracking a crafted pattern and value could make take minutes), nor to compile (the meta-schema
  check runs without its format checker, since a crafted pattern overflows or recurses in `re`'s parser). So
  Rust's syntax applies: `\p{L}` works.
- **`$schema` goes at the top level only**: jsonschema switches to its own validator wherever it meets one, which
  would bypass the step budget and the Rust patterns.
- **Refused keywords, with why:** `patternProperties` (jsonschema matches its keys with Python's `re`; use
  `propertyNames: {pattern: ...}`), `unevaluatedProperties` and `unevaluatedItems` (jsonschema walks the schema
  again for them, outside the step budget), `uniqueItems` (it compares every item with every other), and earlier
  drafts' `dependencies`, `definitions`, `$recursiveRef`, `$recursiveAnchor` (2020-12 doesn't apply them, so
  nothing inside them would be checked). A `type` list names at most 7 types.
- **Every validation has a step budget**: 200,000 steps. Each keyword check costs one step, plus one per entry of
  its value (for `const` and `enum`, per value at any depth: they compare it whole), plus one per entry of the
  part of the config it checks for the keywords that loop over it (`additionalProperties`, `propertyNames`,
  `items`, `contains`), plus a step per 64 characters a `pattern` scans, plus each problem it finds, by the length
  of its message. A 6,500-entry per-catchment table near the size bound fits. A schema and a value can each be small and still multiply (`$ref` fan-out, `anyOf`
  under `additionalProperties`, a long `required` on every item of a long list); past the budget the config gets
  one problem saying so, instead of a hung worker. Only the first 20 problems are kept.
- **The registry also validates in a separate worker process** with a time and memory limit (task 4), so any
  cost these rules miss stops at one killed worker, not a hung registry.
- Only schema positions are read as keywords: data inside `const`, `enum`, `default` or `examples`, and a property
  named `$id`, is not.
- **`format` is an annotation**, as 2020-12 says by default: `format: date` documents, it doesn't check.
- **Bounds:** at most 64 KiB as JSON and 32 levels deep; no NaN or Infinity (not JSON). jsonschema is pinned to
  4.x, and a test lists the keywords it applies, so a release that adds one fails until it is reviewed.

The Python class is `ConfigSchema`, so it can't be mistaken for `SchemaRef`. `SchemaRef` is unrelated: an
Iceberg table's reference to a community table schema (`teehr.secondary_timeseries@0.8`), a string, not an
entry.

### 2.2 Config (`kind: config`)

```yaml
- kind: config
  id: alice/lstm-realization
  version: 0.1.0
  title: LSTM, one module
  type: {id: hydrowf/ngen-realization, version: 1.0.0}
  value:
    global:
      formulations: [...]
```

- `type` pins the schema version it follows, as a data source's `type` pins its datatype. (A field named
  `schema` would shadow pydantic's `BaseModel.schema`.)
- `value` is a JSON object, at most 256 KiB as JSON and 32 levels deep (checked by the model).
- **The value is valid for its schema**: a check across entries (`registry.check`), as a data source's place is
  checked against its datatype, since it needs the schema entry.
- Versions are immutable, as for tools and pipelines, except their labels (title, description, tags: since
  2026-12-31, [labels.md](labels.md)). Since 2026-12-15 the namespace's owners may withdraw a
  config (as any entry), once nothing that isn't withdrawn references it: a pipeline before its configs, a config
  before its schema. Withdrawn, it leaves listings and new references; read by id and version it still answers,
  so past jobs and memo keys that name it still resolve (hydrowf-registry store.withdraw).
- `produced_by` (optional): the job step whose file output the value was read from, when hydrowf-ogc saved a
  job's output as a config (design realization-builder.md 4). The registry takes it only from hydrowf-ogc, as a
  data source's.

## 3. Config parameters

A tool or pipeline parameter of `type: config`:

```yaml
inputs:
  - name: realization
    type: config
    schemas: [{id: hydrowf/ngen-realization, version: 1.0.0}]
    file_format: json               # json (default) or yaml: how the file the tool reads is written
    optional: true
```

- **`schemas`** lists the schema versions the parameter accepts, 1 to 8, pinned. A tool that handles
  `ngen-realization` 1.0.0 and 2.0.0 lists both. A tool that lists only 1.0.0 never receives a 2.0.0 config,
  even if 2.0.0 adds fields it doesn't understand. (Answers task 7's question: one parameter, several versions.)
- **The tool receives a file**, as for a file input. `path` defaults to `inputs/<name>.json` (or `.yaml`), and
  `{realization}` in `args` is that file's absolute path.
- **Not allowed** on a config parameter: `data`, `formats`, `symbols`, `pattern`, `many`, `default`.
  `file_format` is named so it can't be mistaken for `formats` (a file output's datatypes).
- **Only inputs.** A tool output of type config is a later step (non-goals).
- A pipeline input may be a config parameter, with its own `schemas`.

## 4. Where a config parameter gets its value

One new step source, next to `Value`, `PipelineInput`, `Link` and `DataInput`:

```yaml
steps:
  - name: run
    tool: {id: hydrowf/ngiab-run, version: 2.2.0}
    inputs:
      realization: {config: {id: alice/lstm-realization, version: 0.1.0}}    # ConfigInput
```

| Source | Feeds a config parameter when |
|---|---|
| `ConfigInput` | the config exists and its `type` is one of the parameter's `schemas` |
| `PipelineInput` | the pipeline input is a config parameter and each of its `schemas` is one of the tool parameter's (every config the run may pass, the tool takes) |
| `Value`, `Link`, `DataInput` | never: a constant, a step output or a data source is not a config |

A config source never feeds a non-config parameter.

A pipeline may also give a data source or config it reads a **label**: how it is shown in this pipeline (the
studio's canvas, run views), in place of the entry's title. Labels are keyed `id@version`, one per source:

```yaml
labels:
  alice/lstm-realization@0.1.0: LSTM, 2017 water year
  hydrowf/hydrofabric-v2.2@1.0.0: CONUS hydrofabric
```

A label is 1 to 64 characters of plain text on one line, no space at either end: control characters, line and
paragraph separators, bidi overrides and U+FEFF are refused. Its key must be a `DataInput` or `ConfigInput` some
step reads. Labels are display only: render, runs and memo keys never
read them. Changing a label is a new pipeline version; changing the entry's title is a new version of the entry.

At execute, a config pipeline input takes a reference to a registered config (its id and version). Its exact
JSON shape in the OGC process description is task 5's. hydrowf-ogc checks that the config exists, is visible
to the caller, and has one of the input's schemas before the job starts.

## 5. Running (task 3)

- The runtime renders with the configs a run uses, as it renders with data sources. It writes each config's
  value to the parameter's path (default `inputs/<name>.json`, or `.yaml`) as compact JSON, for
  `file_format: yaml` too: written so that YAML 1.1 readers (PyYAML) read the same value (below), one writer
  serves both. A config pipeline input's value is
  `<namespace>/<name>@<version>`; the caller's service passes the configs the caller may use.
- **Argo evaluates `{{...}}` anywhere in a workflow**, a raw artifact's text included (`{{=...}}` as an
  expression; checked on kind, Argo v4.1.6), and has no escape; and it hands the template to the pod in an
  env var, where `$(VAR)` is expanded and `$$` becomes `$`. So inside a JSON string every `{`, `}` and `$` is
  written `\uXXXX`, which the tool's parser reads back as the character; outside strings an object's `{` is
  followed by `"` or `}`. For YAML 1.1 readers, DEL, the C1 controls, U+2028, U+2029, U+FFFE, U+FFFF and lone surrogates are
  escaped too, and a number with an exponent gets a `.0` (`1.0e-05`). The file is the step template's own raw
  artifact, like a tool's `files`.
- **/ogc** offers a config pipeline input as a string, `<namespace>/<name>@<version>`, with the accepted
  schema versions in its description and in `x-hydrowf-schemas` (id@version), so a client can list the
  configs that fit. hydrowf-ogc renders with the caller's view of the registry (public entries and their own),
  so a run uses only configs its caller may use; anything else is a 400.
- **An input named after the config (`default_from`).** A single string pipeline input may say
  `default_from: <a config input of the same pipeline>`. When a run leaves it unset, its value is the chosen
  config's name and version, `<name>_<version>` with dots as dashes (`hydrowf/lstm-realization@0.1.0` →
  `lstm-realization_0-1-0`, which fits TEEHR's `configuration_name`); a given value wins, and `default` is
  the fallback when no config is chosen. The value is checked like a given one (its patterns, the tools'),
  and recorded in `hydrowf/inputs`, so Runs and Run again show it. /ogc says which input names it in
  `x-hydrowf-default-from`, so a client can show the name before the run. Tool parameters never take it, nor
  does an input that feeds a held-name parameter (`holds`), which must be exactly the datatype's name.
  - The label leaves the namespace out to stay short: `alice/quick` and `bob/quick`, or `teehr.metrics` and
    `teehr-metrics`, get the same label. Give a name when that matters.
  - A run records the label as its value, so a client that runs again with the recorded inputs and another
    config drops the recorded name when it equals the recorded config's label (the studio's Run dialog does),
    else it would keep the old config's name.
- **One run, several configs (fan-out).** A pipeline's config input may take `many` (1 to 32 configs; one such
  input per pipeline, never optional), and a step that reads it says `for_each: <that input>`. That step and
  every step linking from it, directly or not, are the branch: the run repeats them once per config, the n-th
  copy (1 for the first config given) named `<step>-<n>` and reading the n-th config; the other steps run once.
  `argo.fan_out` makes the copies before anything else, so Argo, statuses, logs, memo keys and keep see plain
  steps:
  - Only branch steps read the `many` input and the inputs named after it (`default_from`). Each copy is
    named after its own config. With several configs a given name is refused: one name for N results is the
    clash `default_from` exists to avoid. With one config, a given name wins as usual.
  - A pipeline output from the branch becomes `<output>_<n>`. `keep: ["<step>/<output>"]` keeps every copy's.
  - The DAG says `failFast: false`: a failed branch stops only itself. The run fails if any branch failed,
    and the kept outputs of the branches that succeeded are still collected.
  - `hydrowf/inputs` records the inputs as given (the list of configs; the name unset), so Run again offers
    the same choice. `hydrowf/branches` maps each copy to its step and config, so a client can fold the copies
    back into the step it drew.
  - A branch step's name is at most 37 characters (its copies' names are step names of 40), and no step, input or
    output may be named like a copy (`<step>-<n>`, `<input>_<n>`, `<output>_<n>`).
- A step's configs ride in its template, which Argo hands to the pod in one environment variable; past about
  128 KiB (Linux's limit for one string) Argo stores it in a ConfigMap the Workflow owns, so it goes with the run.
  The platform lets Argo's controller create ConfigMaps in the workflow namespace (hydrowf-deploy
  `local/argo-offload.yaml`; on kind a 200 KB config and a 60 KB config of `<` ran). A run's configs come to at
  most 1 MiB (each step carries its own copy), so any config up to 256 KiB runs.
- **The memo key includes a hash of the config's value** (sha256 of its JSON with sorted keys), so two
  configs, even two with the same id across a future inline path, never share a cached result.
- 256 KiB per config keeps a run's workflow object small: Argo stores the workflow in Kubernetes (etcd caps
  an object at about 1.5 MiB), and a config written into it adds its own size.

## 6. JSON stored, YAML accepted

Configs and schemas are stored as JSON, the form JSON Schema, the registry and /ogc work in. A person may
write YAML: `load_config_text(text)` in hydrowf-core turns a `.json` or `.yaml` upload into the JSON object
every service then validates. For YAML it:

- reads one document only, with no tags (`!!bool yes`, `!!int 0x1f`, `!!merge`);
- **refuses anchors and aliases** (a few lines of aliases can expand to gigabytes);
- **keeps dates and times as strings** (`start: 2018-01-01` is the text `"2018-01-01"`, not a date object
  that no JSON Schema `type` accepts);
- **reads only `true` and `false` as booleans**: `yes`, `no`, `on` and `off` stay strings (YAML 1.2, not 1.1);
- requires the result to be a JSON object within the bounds of 2.2.

## 7. Who may publish (task 4)

Following [namespaces.md](namespaces.md) and the registry's `publish_problem`:

- **A schema, anyone, in a namespace they may publish under.** It stores nothing and runs nothing, like a
  datatype.
- **A config, anyone, likewise.**
- **A public tool names only schemas of its own namespace or `hydrowf/`**, as for datatypes
  (`platform_tool_problem`), so nobody else decides what a public tool is fed.
- **A public config needs a public schema**: a public entry is checked only against public entries, which the
  store already does.

## 8. Where each part lands

| Part | Task |
|---|---|
| `ConfigSchema`, `Config`, config parameters, `ConfigInput`, `registry.check`, `load_config_text` | 2 (hydrowf-core) |
| The config file in the Argo step, the memo key | 3 (hydrowf-core) |
| Storing, publishing and loading them in the registry (section 7) | 4 (hydrowf-registry) |
| Config inputs in /ogc's process description and execute | 5 (hydrowf-ogc, hydrowf-core adapters/ogc.py) |
| `hydrowf/ngen-realization` 1.0.0 and ngiab-run's `realization` input | 6 |

## 9. Decided against

- **Python's `jsonschema` with its default `re` patterns.** Linear-time patterns are a rule the registry
  already keeps (`pattern_problem`); a schema shouldn't be a way around it.
- **A parameter naming a schema by id only** (as a parameter names a datatype). A new schema version would
  reach tools written for the old one.
- **Configs of any JSON value** (a list, a number). An object costs nothing and leaves room to grow.
- **Inline configs at execute in v1.** Every config a run used is then an entry with an id, which provenance
  (task 10) and the memo key can name. Publishing a private config is one call.

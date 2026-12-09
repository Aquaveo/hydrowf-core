# hydrowf-core

The hydrowf library: what an entry is, and how entries turn into runs. No web framework, no services.

| Package | Contents | Status |
|---|---|---|
| `hydrowf_core.models` | `Tool`, `DataSource`, `Pipeline`, `Parameter` (pydantic v2): validation and JSON Schema for forms, OGC process descriptions and agent tools | in use |
| `hydrowf_core.registry` | checks across entries (references, parameter and source compatibility) | in use |
| `hydrowf_core.adapters` | `argo.render` (pipeline → Argo Workflow); `argo_runtime.ArgoRuntime` (submit, status, outputs; `argo` extra); HPC later | Argo in use |
| `hydrowf_core.importers` | CWL and Argo templates → entries | optional, not planned yet |
| `hydrowf_core.drivers` | data drivers: Iceberg, STAC, files, external (optional extras) | planned |

Entry definitions themselves (tools, pipelines, datasets) live in
[hydrowf-tools](https://github.com/Aquaveo/hydrowf-tools); the backend services (OGC API, auth,
registry store) in [hydrowf-platform](https://github.com/Aquaveo/hydrowf-platform). Nothing in
this package knows a domain (ngen, FIM, …): that knowledge belongs in entry definitions.

## Validating inputs

An entry declares what a valid value looks like, so a wrong value given to a pipeline input is refused when a run
is submitted (render's `BadInputs`: the OGC API answers 400, nothing runs) and clients can check before sending (the
OGC process description's `pattern` / `allOf`). Patterns guard the values a caller types; a registered data source
given to a step and a step's output linked to the next step are not checked against them.

- `pattern` on a parameter: a regex the whole value must match. On `string` parameters it's the value; on `file`,
  `directory` and `dataset` parameters it's the whole `s3://` URL. Only inputs take one.
- `pattern` on a datatype: a value given for any parameter that carries it (`data: <datatype id>`) must match it, in
  every tool and pipeline, without repeating it. A parameter names a datatype by id, so the latest version's pattern applies:
  adding one is publishing a new datatype version.
- A pipeline input must match its own pattern, the patterns of the tool parameters it feeds, and the datatypes of
  all of those.

```yaml
- kind: datatype
  id: hydrowf/hydrofabric-gpkg
  version: 1.1.0
  title: Hydrofabric as a GeoPackage (ngen layout)
  storage: {driver: stac, format: other}
  pattern: '.+\.gpkg'            # s3://my-bucket/hydrofabric/v2.2/conus_nextgen.gpkg

- kind: tool
  ...
  inputs:
    - {name: feature, type: string, pattern: '(gage|cat|wb)-[0-9A-Za-z]+|[0-9]+'}
    - {name: hydrofabric, type: file, data: hydrowf/hydrofabric-gpkg}   # .gpkg, from its datatype
```

Patterns run on pydantic's regex engine (Rust) and are also JSON Schema patterns: no lookarounds or
backreferences, and the only `(?` group is `(?:...)`. The registry refuses one that breaks these rules.

## Develop

```sh
uv run --all-extras pytest -v
uv run --all-extras flake8 --max-line-length 120 src tests
```

`tests/test_argo_live.py` submits a small pipeline to a real Argo server when `HYDROWF_ARGO_HOST`
is set (see the file).

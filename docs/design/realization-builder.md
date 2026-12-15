# Realizations from runs: save an output as a config, and the realization builder

Status: phases 0–3 shipped (2026-12-14); §12 (the next pipeline version) proposed 2026-12-14. Covers two tasks of the "Realization swapping and data slots" group: save the realization
a run used as a config, and build a realization from a list of models. Both rest on one generic feature, so they are
designed together.

## 1. Problem

A NextGen realization (`hydrowf/ngen-realization` 1.0.0/2.0.0) is now a config chosen when running (ngiab-simulation
0.8.0+), named after itself in TEEHR (0.9.0) and run several at a time on one prepared basin (0.10.0). Two gaps are left:

1. **Making one.** Writing a realization means writing the JSON by hand, and the hard part is the wiring between
   modules: CFE reads its precipitation from the forcing, or from NOM's `QINSUR` when NOM runs before it. The NGIAB
   preprocessor already knows these rules (`create_realization.py`: `MODEL_REGISTRY`, `validate_models`,
   `create_modular_realization`), and `ngiab-models` uses them, but only inside a run folder.
2. **Keeping one.** The realization a run used lives inside its `ngen_run` folder, a single `.tgz` that is often
   gigabytes. There is no way to turn it into a config to tweak and run again.

Constraints: the studio, hydrowf-core and hydrowf-ogc stay general (no NextGen knowledge); NextGen knowledge lives in
registry entries and tool images; we reuse upstream's code rather than port it.

## 2. Names

| Name | What it is |
|---|---|
| **model chain** | a config of schema `hydrowf/ngen-model-chain@1.0.0`: which models run, in what order |
| **realization builder** | tool `hydrowf/ngen-realization-builder`: a model chain in, a portable realization file out (pipeline (B) is `hydrowf/ngen-build-realization`: a tool and a pipeline can't share an id@version) |
| **save output as config** | a generic hydrowf-ogc feature: a small file a job wrote becomes a config of a schema |

## 3. The pieces

```
                                   GENERIC (no NextGen knowledge)
┌───────────────────────────────────────────────────────────────────────────────────────────────┐
│ core:   Config.produced_by (optional; set only by hydrowf-ogc, as a data source's)            │
│ registry: accepts produced_by on a config only from hydrowf-ogc's service account             │
│ ogc:    POST /jobs/{job}/outputs/{step}/{output}/config/   (save output as config)            │
│ SDK:    OgcClient.save_output_as_config(...)                                                   │
│ studio: "Save as config…" on a job's file outputs; model chains edited by the schema form     │
└───────────────────────────────────────────────────────────────────────────────────────────────┘
                                   NEXTGEN (registry entries in hydrowf-ogc/registry/entries.yaml)
┌───────────────────────────────────────────────────────────────────────────────────────────────┐
│ datatype hydrowf/ngen-realization-file@1.0.0   a realization as one small JSON file           │
│ schema   hydrowf/ngen-model-chain@1.0.0        {models: [ordered, from the nine]}             │
│ tool     hydrowf/ngen-realization-builder@0.1.0 upstream's builder, in the preprocessor image  │
│ tool     hydrowf/ngiab-run@2.4.0               realization as config OR file; writes the one   │
│                                                it used as a 2nd output                         │
│ pipeline hydrowf/ngen-build-realization@0.1.0  (B) below                                       │
│ pipeline hydrowf/ngiab-simulation@0.11.0       (C) below: fan-out over model chains            │
└───────────────────────────────────────────────────────────────────────────────────────────────┘
```

## 4. Save output as config (generic)

The config counterpart of `publish_output` (kept output → data source). A data source *points at* bytes, so its output
must be kept; a config *copies* them into its value, so the output only has to exist while the job does.

```
client                                   hydrowf-ogc                                 registry
  POST /jobs/{job}/outputs/{step}/{output}/config/
  {id, version, title, description?, visibility?, schema: "<id>@<version>"}
      ─────────────────────────────────────►  1. the caller's own job (else 404)
                                              2. that step wrote that output (runtime.step_outputs), the key is
                                                 the job's own (job_of_key) (else 404)
                                              3. a file output, not a directory (else 400)
                                              4. size ≤ MAX_CONFIG_BYTES (256 KiB), from the object's size,
                                                 before reading it (else 400)
                                              5. read it; parse with load_config_text (JSON or YAML; a JSON
                                                 object) (else 400 with the parser's reason)
                                              6. build {kind: config, id, version, title, description,
                                                 visibility, type: schema, value,
                                                 produced_by: {job, pipeline, step, output, key?, configs}}
                                              7. publish as the caller (stored(), as publish_output)  ───►  check:
                                                                                                           schema exists,
                                                                                                           value follows it,
                                                                                                           caller's namespace,
                                                                                                           version new
      ◄─────────────────────────────────────  8. 201 + the entry;  registry errors passed through   ◄───
```

- The client sets only names and the schema (`id, version, title, description, visibility, schema`); everything else
  comes from the job. Unknown body fields: 400, as `PUBLISH_FIELDS` today.
- **Which schema:** the client chooses it (decision 1, §9). The registry's validation of the value against it is the
  safety: whatever a tool wrote, only a valid config is saved.
- **Provenance:** `Config.produced_by` reuses `ProducedBy` (decision 2, §9). The registry refuses it from anyone but
  hydrowf-ogc's service account, as for data sources (`app.py`, the `produced_by` check extended to configs).
- The step must have finished successfully; the job need not have (a fan-out branch that succeeded in a failed job can
  be saved).
- SDK: `OgcClient.save_output_as_config(job_id, step, output, config: dict) -> dict`, `config` the body above (as
  `publish_output` takes its entry).
- Studio: a "Save as config…" button on each file output in a job's results and kept outputs. Its dialog asks id
  (namespace prefilled), version, title and schema (the schemas the caller can see); on success the configs list
  refreshes. No knowledge of which schema fits which output in v1.

## 5. The NextGen entries

### 5.1 `hydrowf/ngen-realization-file@1.0.0` (datatype)
A realization as one JSON file: `storage: {driver: stac, format: other}`, `pattern: '.+\.json'`. What the builder
writes and `ngiab-run` 2.4.0 reads and writes.

### 5.2 `hydrowf/ngen-model-chain@1.0.0` (schema)
```yaml
json_schema:
  type: object
  required: [models]
  additionalProperties: false
  properties:
    models:
      type: array
      description: the models, in the order they run; the last one's output is routed
      minItems: 1
      maxItems: 9      # core refuses uniqueItems in schemas; repeats are left to upstream's validate_models
      items: {enum: [sloth, nom, cfe, casam, snow17, sac-sma, lstm, lstm_rust, dhbv2]}   # ngiab-models 0.4.0's
```
The studio's config form shows `models` as an ordered list of choices (configs.js: an array of an enum is a field). No
studio code knows it is NextGen.

### 5.3 `hydrowf/ngen-realization-builder@0.1.0` (tool)
- Image: the preprocessor image `ngiab-preprocess` 5.1.0 pins (upstream's code, MIT, at the version our runs use).
- Input `chain` (config, schemas `[ngen-model-chain@1.0.0]`); output `realization` (file, data
  `ngen-realization-file`, path `realization.json`). `network: false`, small cpu/ram, `memoizable: true` (same chain,
  same bytes).
- Script `.hydrowf/build_realization.py` (in `files`, run with `python3`):
  1. read the chain; `validate_models(models, routing=True)`: an error **or** a warning (an unmet dependency, e.g.
     "CFE requires SLoTH") fails the step with that text; a chain whose last model isn't routable fails too;
  2. `create_modular_realization(<tmp>, <any start/end>, models, routing=True, gage_id=None)`, `<tmp>` an absolute
     folder whose `config/` exists (upstream's default output root is inside its install, and it doesn't create
     `config/`): upstream builds the
     modules, their wiring (overrides for models earlier in the chain), SLoTH first, the routed output;
  3. read what it wrote; remove `time`, `global.forcing`, `output_root`, `routing` (the run folder's, kept by
     `ngiab-run`); write `realization.json`;
  4. check it against `ngen-realization@2.0.0` is the registry's job when saved, and `ngiab-run`'s when run.
- `gage_id=None` keeps upstream's calibrated-parameter path out: that is calibration's business.

### 5.4 `hydrowf/ngiab-run@2.4.0` (tool)
2.3.0 plus (its two realization inputs become one in 2.5.0, §12.2):
- input `realization_file` (file, data `ngen-realization-file`, optional). With `realization` (config) **and**
  `realization_file`: the script stops before ngen saying "give the realization as a config or a file, not both".
  With neither: the folder's own realization runs (as 2.1.1 did).
- output `realization` (file, data `ngen-realization-file`, path `realization.json`): the realization it is about to
  run (from the config, the file, or the folder), minus the four per-run keys, written **before** `os.execv` (nothing
  runs after it). Always written, so Argo always finds it.
- The rest of the script (join the folder's per-run keys, check init configs and libraries, run HelloNGEN.sh) is
  2.3.0's.

### 5.5 Pipelines

**(B) `hydrowf/ngen-build-realization@0.1.0`**: a model chain → a realization to save.
```
 input: chain (ngen-model-chain config)
 ┌───────────────────┐  realization.json   (pipeline output "realization")
 │ build-realization │────────────────────►  Save as config → <you>/<name>@x.y.z (ngen-realization@2.0.0)
 └───────────────────┘
```

**(C) `hydrowf/ngiab-simulation@0.11.0`**: one basin, N model chains, one run.
```
 inputs: feature, start_date, end_date, hydrofabric, hydrofabric_graph?,
         chains (ngen-model-chain configs, many: true), configuration_name (default_from: chains)

 ┌────────────┐   ┌────────┐ ngen_run ┌─────────────────────┐ realization file ┌───────┐ ngen_run ┌──────────┐
 │ preprocess │──►│ models │────┬────►│ build-realization-n │─────────────────►│ run-n │─────────►│ to-cng-n │
 └────────────┘   └────────┘    │     └─────────────────────┘           ┌─────►│       │          └──────────┘
                                └───────────────────────────────────────┘      └───────┘
 build-realization: for_each: chains  →  build-realization, run, to-cng are the branch (one per chain)
 run: ngen_run ← models.ngen_run; realization_file ← build-realization.realization
 to-cng: configuration_name ← each chain's label (my-chain_0-1-0)
 outputs: cng, run, realization  →  cng_n, run_n, realization_n
```
Realizations made in a run reach later steps as files: configs are chosen and checked before a run starts, so a step
can't create one for a later step (a link can't feed a config parameter). Any `realization_n` can be saved as a
config afterwards.

**(D) the realization a run used.** It matters when the realization did **not** come from a config: a run of the
folder's own realization, as the preprocessor or a calibration wrote it (a config is already a config). `ngiab-run`
2.4.0's `realization` output carries it; a pipeline exposes it as an output and "save as config" keeps it.
```
 … ─► ┌──────────────────────┐ ngen_run (.tgz, GBs) ──► to-cng …
      │ run (ngiab-run 2.4.0) │
      │ no realization given: │ realization.json (KBs) ──► Save as config → <you>/what-i-ran@0.1.0
      │ runs the folder's own │
      └──────────────────────┘
```
In v1, 0.11.0 exposes it (as `realization_n`, the same bytes the builder wrote). The pipelines that run the folder's
own realization (calibration 0.3.0, simulation 0.7.0, evaluation 0.3.0, rerun 0.1.0, on ngiab-run 2.1.x) move to
2.4.0 one at a time when needed: each needs one real run to confirm nothing else changed.

## 6. A full walk-through

```
1. Configs → New config → schema ngen-model-chain@1.0.0 → models: sloth, nom, cfe → publish alice/my-chain@0.1.0
2. Run hydrowf/ngen-build-realization@0.1.0 with chain = alice/my-chain@0.1.0           (~30 s, one small pod)
3. Runs → the job → result "realization" → Save as config… → alice/my-realization@0.1.0, ngen-realization@2.0.0
4. Run hydrowf/ngiab-simulation@0.10.0, realization = [alice/my-realization@0.1.0, hydrowf/lstm-realization@0.1.0]
   — or skip 2–3: run 0.11.0 with chains = [alice/my-chain@0.1.0, …] and save any branch's realization later
```

## 7. Alternatives considered

| Alternative | Why not |
|---|---|
| Realization builder in studio JS | the studio stays general; a port of upstream's rules would drift from upstream |
| Modules as registry configs (`ngen-module` schema) | more general, but nine copies of upstream's table to keep in sync; no user module can run until a tool stages its library and init files. Kept for later |
| Studio-only save (download the file, publish with the config form) | no trustworthy provenance; every client re-implements it |
| An ogc route that extracts a file from an output `.tgz` | streams gigabytes to find a few KB; rejected earlier |
| Build at run time only, no saved realization | the realization stops being a named, reusable config, which 0.8.0–0.10.0 are built on; (C) keeps both |

## 8. Edge cases

| Case | Result |
|---|---|
| chain with an unmet dependency (`[nom, cfe]`) | build-realization fails with upstream's message ("CFE requires SLoTH"); in (C) only that branch fails |
| chain whose last model isn't routable | build-realization fails saying so |
| saved file not JSON/YAML, not an object, or > 256 KiB | 400 with the reason; nothing published |
| value doesn't follow the chosen schema | the registry's 400/422, passed through, with where it fails |
| save from a directory output (`ngen_run`) | 400: only a file output becomes a config |
| step not finished, or failed | 404: "step X hasn't written Y" (as publishing a kept output) |
| version already published | the registry's 409 |
| someone else's job | 404 |
| a client sets produced_by on a config | the registry's 403 |
| ngiab-run given config and file | stops before ngen, saying to give one |
| the job is deleted | its outputs are gone: 404; configs saved from it stay (they hold their own value) |

## 9. Decisions in this design (confirm)

1. **The client picks the schema** when saving (v1). Later, a datatype may name its schema so the studio can prefill
   it and show the button only where it fits.
2. **Provenance is a real field**: `Config.produced_by`, set only by hydrowf-ogc. Costs a core model change (core →
   registry/ogc/SDK pins), the same rollout as `default_from`.

## 10. Testing plan

- **Prototype (done 2026-12-12): YES.** In the pinned preprocessor image, with no network and no basin files,
  `validate_models` + `create_modular_realization` built `[sloth, nom, cfe]`, `[lstm]`, `[nom, cfe]` and `[snow17]`.
  With the four per-run keys removed, all four pass `ngen-realization@2.0.0`, and `[sloth, nom, cfe]` is identical to
  the registered `hydrowf/sloth-nom-cfe-realization@0.1.0`. Findings: it needs an absolute output folder with
  `config/` made first; upstream only *warns* on `[nom, cfe]` ("CFE requires SLoTH") and `[snow17]` ("no
  rainfall-runoff model") and writes a realization anyway, so the tool's "a warning fails the step" is required.
- **core**: `Config.produced_by` accepted and round-tripped; its fields checked as a data source's.
- **registry**: a config with produced_by from a user → 403; from the ogc service account → stored.
- **ogc**: the endpoint's every row in §8 (fake runtime, fake bucket, fake registry); a happy path whose stored entry
  has produced_by and the parsed value; the new entries load and pass `check`; `build_realization.py` run on the nine
  single-model and known chains gives realizations that follow `ngen-realization@2.0.0` and match the fixtures
  `ngiab-models` produced (tests/fixtures/ngen-realizations); ngiab-run 2.4.0's script: file input, config input, both
  (refused), neither, and the written `realization` output (as the 2.3.0 script tests do); 0.11.0 renders N branches
  with build-realization → run wired by file.
- **SDK**: `save_output_as_config` sends the body and returns the entry; errors raise as other calls do.
- **studio**: unit tests for the save dialog's body; portal: make a chain with the form, run (B), save, run 0.10.0
  with it; run 0.11.0 with two chains.
- **live runs**: (B) once; (C) with two chains on gage-01031510, Oct 2017 (as 0.10.0's check); a broken chain
  (`[nom, cfe]`) in (C) fails only its branch.

## 11. Phases (each merged before the next)

| Phase | Repos | Work |
|---|---|---|
| 0 | scratch | the prototype in §10 |
| 1 | core, registry | `Config.produced_by`; the registry's check; pins (registry, ogc, SDK) |
| 2 | ogc, SDK | the save-output-as-config endpoint; SDK method |
| 3 | ogc | datatype, schema, builder tool, ngiab-run 2.4.0, pipelines (B) and (C); live runs |
| 4 | studio | "Save as config…"; SDK pin; portal test by the user (after §12's core change, so the button can use the datatype's schema) |

Phases 0–3 shipped 2026-12-12 to 2026-12-14: core #56 #57, registry #18, ogc #83 #84, SDK #24.
Size: about 2.5 days (phase 1: 0.5; 2: 0.5; 3: 1; 4: 0.5), more than the two tasks' 4 h each.

## 12. Next: one realization input, and the preparation split in two (proposed 2026-12-14)

Three things a portal test of 0.11.0 showed:

1. `ngiab-run` 2.4.0 takes the realization as a config **or** a file, two optional inputs and a rule ("not
   both") that only the script knows. A graph builder sees both and can't tell which to use.
2. The steps are named after how they work, not what they mean: "models" sounds like "the models that run", but it
   writes their input files.
3. A basin is cut again on every run. Cutting depends on the place only (feature, hydrofabric, subset type), not on
   the dates or the models, so it should be done once and reused.

### 12.1 A config can feed a file input (core, generic)

Core already hands a config to a step as a file: a config parameter's value is written into the workdir as JSON
(`argo.py`, `config_file`, a raw artifact). What's new is letting a **file** parameter take a config too:

- **`DataType.config_schema`** (optional, a schema ref): "a file of this datatype holds a value of this schema". It also
  answers §9.1: the studio can offer "Save as config…" only on outputs whose datatype names a schema, and prefill it.
- **Wiring** (`registry/validate.py`, `config_input_problem` and the pipeline-input check): a file parameter may be
  fed by a registered config (`ConfigInput`) or by a config pipeline input when its datatype names a schema and
  every schema the config (or the pipeline input's `schemas`) follows is that one. A file parameter whose datatype
  names no schema refuses a config, as today.
- **Rendering** (`argo.py`, `step_config` and where config artifacts are written): the config is written at the
  file parameter's `path` (default `inputs/<name>`) as `config_file` writes a config parameter's, braces escaped.
- **Memo key**: the config's value hash, as for a config parameter (`config_hash`): the bytes the tool reads.
- **`hydrowf/configs`** records it as it records a config parameter's (`<step>/<param> -> id@version`).
- No change to pipelines or tools that don't use it: existing entries render byte for byte as before.

```
 before (2.4.0)                               after (2.5.0 + §12.1)
 ┌───────────────────────────┐                ┌───────────────────────────┐
 │ run                       │                │ run                       │
 │  realization      (config)│  one or the    │  realization      (file,  │◄─ a step's file (Link)
 │  realization_file (file)  │  other         │   ngen-realization-file)  │◄─ or a saved config
 └───────────────────────────┘                └───────────────────────────┘
```

### 12.2 `hydrowf/ngiab-run@2.5.0`

2.4.0 with one realization input: `realization` (file, data `hydrowf/ngen-realization-file@1.1.0`, optional, path
`inputs/realization.json`). Given: it runs that realization; not given: the folder's own (as 2.4.0). The `--realization`
argument, the "not both" rule and its test go. Output `realization` as 2.4.0.
`hydrowf/ngen-realization-file@1.1.0`: 1.0.0 plus `config_schema: hydrowf/ngen-realization@2.0.0` (a datatype version never
changes, so naming a schema is a new version). A tool names an output's datatype by id and the newest version
applies, so builder 0.1.0 already writes 1.1.0: no 0.2.0 (it would only drop 0.1.0's cached results).

### 12.3 The preparation in two steps

The preprocessor's CLI already does the jobs separately: `-s` cuts the basin, `-f` gets forcings, `-r` writes the
model input files. Today `ngiab-preprocess` 5.1.0 runs `-s -f -r` and `ngiab-models` 0.4.0 runs `-r` again on its
folder. Split by what each depends on:

| Tool | CLI | Inputs | Output | Memoizable |
|---|---|---|---|---|
| `hydrowf/ngiab-subset@0.1.0` | `-s` | feature, subset_type, hydrofabric, hydrofabric_graph | `basin` (directory: the subset gpkg in an `ngen-run` layout) | yes |
| `hydrowf/ngiab-model-data@0.1.0` | `-f -r --models` | basin, start/end date, source, precip_max_gap, nwm_gw, models | `ngen_run` (the prepared folder) | yes |
| `hydrowf/ngen-realization-builder@0.1.0` | (§5.3) | chain | `realization` (`ngen-realization-file`, newest: 1.1.0) | yes |

All three run the same pinned preprocessor image. `hydrowf/hydrofabric-subset@0.1.0` (an early placeholder, image
`ghcr.io/example/...`) is not reused.

**Caching is publishing.** A run reuses a memoizable step only when an output written under the same memo key was
kept and published as data (ogc.md, "Reusing earlier outputs"). So the cached basin and "save the data so later runs
skip the step" are one mechanism: keep `subset`'s `basin`, publish it (e.g. `alice/gage-01031510-basin@0.1.0`); every
later run with the same feature, hydrofabric and subset type, in any pipeline using `ngiab-subset@0.1.0`, is `cached`
at that step and runs no pod for it. The same holds for `model-data` (same basin, dates, source and models).

**The hydrofabric needs a key.** Today it is an `s3://` URL to an upload, which leaves `subset` keyless (an `s3://`
input counts only by the produced_by of a published output that holds it): it would never be reused. Two ways give it
one, and both are supported:
- **A data block.** In a graph, the studio's data block is a `DataInput` (`{data: {id, version}}`), keyed by the data
  source's id@version: memoizable with no core change. The graph's author picks the hydrofabric once.
- **(b) a run input inside registered data** (core): an `s3://` pipeline input held by a **registered** data source
  (not only a published output) counts by that source's id@version. A shipped pipeline keeps `hydrofabric` as an
  input chosen at each run. It trusts a registered location not to change, as `DataInput` already does.

Both need the CONUS gpkg and graph registered as data sources of the datatypes `subset` takes
(`hydrowf/hydrofabric-gpkg`, `hydrowf/hydrofabric-graph`), one pair per deployment (the bucket differs). Hosted data
lives under `platform/<ns>/<name>/<version>/…` (core's location rule), so the local copy at
`my-bucket/hydrofabric/v2.2/` is copied there first. (b) answers only for such `platform/` data, which no user can
write over: a user's data under `users/` stays uncached by URL (a data block on it is still keyed). A URL no
registered data source holds still runs, uncached.

### 12.4 Pipelines

**(C') `hydrowf/ngiab-simulation@0.12.0`**: same inputs as 0.11.0; steps named for what they mean.
```
 feature, hydrofabric(+graph), subset_type        chains (many)
        │                                              │
        ▼                                              ▼
 ┌──────────────┐  basin                  ┌──────────────────────┐
 │ subset       │──────────┐              │ chain-to-realization │  for_each: chains; no place, no dates:
 │ (cached per  │          │              │ (builder 0.2.0)      │  starts with subset, fails a bad chain fast
 │  place)      │          ▼              └──────────┬───────────┘
 └──────────────┘  ┌──────────────────┐              │ realization (file)
   dates, source,  │ prepare-model-   │              │
   models ───────► │ data             │              │
                   └────────┬─────────┘              │
                            │ ngen_run               │
                            └──────────┬─────────────┘
                                       ▼
                              ┌────────────────┐  ngiab-run 2.5.0     ┌──────────┐
                              │ run            │─────────────────────►│ convert  │ ngiab-to-cng 0.7.0
                              └────────────────┘                      └──────────┘
 outputs: basin, run, cng, realization        (basin: a pipeline output, so it can be kept and published)
```

**(E) `hydrowf/ngiab-simulation-on-basin@0.1.0`**: (C') without `subset`; its first input is a `basin` (data,
`ngen-basin@1.0.0`): run on a basin someone saved, by name, with no hydrofabric at all. Memoization makes (C') skip
the cut anyway; (E) is for choosing a saved basin explicitly (a shared one, a hand-edited one).

**(F) a realization config run directly**: any pipeline whose `run` step's `realization` is fed by a config pipeline
input (schemas `[ngen-realization@2.0.0]`): §12.1 writes it as the file. 0.10.0's case, without a second tool input.

New datatype `hydrowf/ngen-basin@1.0.0` (directory, the `ngen-run` layout holding `config/<name>_subset.gpkg`).

### 12.5 Edge cases

| Case | Result |
|---|---|
| a config fed to a file parameter whose datatype names no schema | `check` refuses the pipeline |
| a config pipeline input allowing a schema the datatype doesn't name | `check` refuses the pipeline (subset rule, as config parameters) |
| a basin published by someone else, public | reused (caller's own first, then public), as any memoized output |
| a basin cut with a different subset type | another memo key: cut again |
| `-f -r` on a folder `-s` alone made | works: the same files as today's two steps (§12.6) |
| a basin outside VPU 01 | works: `--vpu 01` only gets past the CLI's input check (it wants a feature or a VPU) and skips its upstream lookup; with no `-s` it cuts nothing. `model-data` keeps it, with a comment |
| the hydrofabric given as an unregistered `s3://` URL | runs, never cached (keyless), as today |

### 12.6 Testing plan

- **Prototype (done 2026-12-14): YES.** In the pinned preprocessor image, `-s` alone (no network), then
  `--vpu 01 -o ngen-run -f -r --models <all 9>` on a fresh folder holding only the cut basin (no CONUS file; network
  on: forcings and model parameters are downloaded) gave the same folder as today's `preprocess` + `models`:
  gage-01031510, Oct 2017 (96 files) and gage-12468500, VPU 17 (42 files): realization and model files byte-identical,
  the gpkg's tables row for row, the forcings' data and attributes equal (only SQLite/HDF5 layout and the CLI's
  command history differ). In core, an `s3://` input answered as held by a registered data source keys a step exactly
  as a data block on it does. (Run outside Kubernetes on a tmpfs bind mount, the image hangs writing `forcings.nc`
  unless `HDF5_USE_FILE_LOCKING=FALSE`; cluster runs don't.)
- **core**: `DataType.config_schema`; wiring accepted/refused per §12.5; a config rendered at a file parameter's path with
  braces escaped; memo key and `hydrowf/configs` as for a config parameter; (b)'s key; every existing pipeline renders
  unchanged.
- **ogc**: entries load and pass `check`; 0.12.0 and (E) render; run 2.5.0's script with and without a realization.
- **live**: 0.12.0 twice on gage-01031510 with `basin` kept and published after the first: the second shows `subset`
  `cached` (and `prepare-model-data` too with the same dates); the same with the hydrofabric as data blocks in a
  studio graph; (E) on the published basin; (F) with a saved realization config.

### 12.7 Phases

| Phase | Repos | Work |
|---|---|---|
| 5 | scratch | §12.6 prototype (done 2026-12-14) |
| 6 | core | `DataType.config_schema`; config → file parameter; (b); pins (registry, ogc, SDK) |
| 7a | deployment | register the CONUS gpkg and graph as data sources (done 2026-12-14: hydrowf-deploy `local/platform-data.yaml`) |
| 7 | ogc | datatypes, `ngiab-subset`, `ngiab-model-data`, run 2.5.0, (C'), (E), (F) as `ngiab-realization-run@0.3.0`; live runs (done 2026-12-14) |
| 4 | studio | "Save as config…" (prefilled from `DataType.config_schema`); SDK pin; portal test by the user |

Phase 7 results (kind, 2026-12-14): 0.12.0 on gage-01031510 succeeded with `subset` keyed from the `platform/`
hydrofabric URL; after its kept basin was published, the same run showed `subset` `cached` (no pod); (E) on that
basin and (F) with a 2.0.0 config saved from a run succeeded. Seeding found that the registry loaded what an entry
references without a datatype's `config_schema` (every such datatype refused) and seeded datatypes before schemas:
fixed in hydrowf-registry. (F) takes 2.0.0 configs only (the datatype names 2.0.0); a 1.0.0 one is refused saying so.
The studio data-block variant of the cached-subset check is still to do with phase 4.

Size: not estimated here; the hours come from the task owner.

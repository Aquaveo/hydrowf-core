# Realizations from runs: save an output as a config, and the realization builder

Status: proposed (2026-12-12). Covers two tasks of the "Realization swapping and data slots" group: save the realization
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
| **realization builder** | tool `hydrowf/ngen-build-realization`: a model chain in, a portable realization file out |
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
│ tool     hydrowf/ngen-build-realization@0.1.0  upstream's builder, in the preprocessor image   │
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
      items: {enum: [sloth, nom, cfe, casam, snow17, sac-sma, lstm, lstm_rust, dhbv2]}   # ngiab-models 0.4.0's
```
The studio's config form shows `models` as an ordered list of choices (configs.js: an array of an enum is a field). No
studio code knows it is NextGen.

### 5.3 `hydrowf/ngen-build-realization@0.1.0` (tool)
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
2.3.0 plus:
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
| 4 | studio | "Save as config…"; SDK pin; portal test by the user |

Size: about 2.5 days (phase 1: 0.5; 2: 0.5; 3: 1; 4: 0.5), more than the two tasks' 4 h each.

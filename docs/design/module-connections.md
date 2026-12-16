# Choosing how a model chain's modules connect

Status: accepted 2026-12-15; built in hydrowf-ogc (`registry/entries.yaml`,
`tests/test_module_connections.py`) and hydrowf-tools (`nextgen/ngiab-run/catalog/probe.py`). Follows realization-builder.md (the model chain and the builder).

## 1. What we have today

| Entry | Kind | What it holds |
|---|---|---|
| `hydrowf/ngen-model-chain@1.0.0` | schema | a chain: `models`, a list of model names in order |
| e.g. `hydrowf/sloth-nom-cfe-chain@0.1.0` | config | `{"models": ["sloth", "nom", "cfe"]}` |
| `hydrowf/ngen-realization-builder@0.1.0` | tool | the chain in, a realization out, built by the NGIAB preprocessor's own code |
| `hydrowf/ngiab-simulation@0.14.0` | pipeline | subset → prepare → builder (one branch per chain) → run → convert |

```
 config my-chain                           builder step (ngiab-preprocess image)
 {"models": [sloth, nom, cfe]} ──────────► upstream data_processing.create_realization
                                             MODEL_REGISTRY, per model:
                                               defaults    cfe precip ← APCP_surface, pet ← sloth_pet
                                               overrides   with nom before: precip ← QINSUR, pet ← EVAPOTRANS
                                                   │ realization.json
                                                   ▼
                                           run (ngen) ──► convert
```

Every connection between modules is decided by upstream's Python code, inside the builder's image. The user controls
only the order of the models, and sees none of the names: CFE's inputs, NOM's outputs and their units are in the
models' source code.

## 2. The problem

A researcher comparing couplings can't say "NOM before CFE, but CFE reads the forcing's rain", "CFE takes PET from
NOM but not its precipitation" (the override changes both), or "NOM reads `APCP_surface` instead of `precip_rate`".

Letting them write connections raises two problems of its own:

- **They need the names.** CFE's precipitation input is `atmosphere_water__liquid_equivalent_precipitation_rate`;
  NOM's outputs are `QINSUR`, `EVAPOTRANS`, `ETRAN`, … Nothing in the platform lists them.
- **ngen doesn't catch mistakes** (phase 0, on the gage-01031510 basin in the pinned image):

| Mistake | What ngen does |
|---|---|
| a misspelt input name in `variables_names_map` | runs; the output is identical to the run without the line |
| a source nothing offers | aborts: `cannot find available data provider … {NOT_A_VAR}` |
| units it can't convert (CFE's `RAIN_RATE` in `m` to NOM's `PRCPNONC` in `mm/s`) | warns `Unit conversion failure` and passes the raw value |

The first and last give wrong results without failing. Whatever applies connections must check names and units.

## 3. The solution

```
 schema  ngen-model-chain@1.1.0                 config  ngiab-models-catalog@1.0.0  (schema ngen-model-catalog@1.0.0)
 config  a chain: models + connections            every chain model's BMI inputs/outputs with units, the forcing
            │                                     variables, which units convert; probed from the NGIAB image
            │                                          │ pinned by each pipeline
            ▼                                          ▼
 tool    ngen-realization-builder@0.2.0   1. upstream builds the default realization (as 0.1.0)
                                          2. each connection is checked against the catalog
                                          3. it replaces that input's entry in its module's variables_names_map
                                          4. SLoTH gets the constants the modules then read from it
            │ realization.json
            ▼
 run (ngiab-run 2.6.0, unchanged) ──► convert
```

### 3.1 Connections, in the chain (`hydrowf/ngen-model-chain@1.1.0`)

1.0.0 plus one optional property; every 1.0.0 value is valid under 1.1.0.

```yaml
models: [sloth, nom, cfe]
connections:
- cfe.atmosphere_water__liquid_equivalent_precipitation_rate <- forcing.APCP_surface
```

A line is `<model>.<input> <- <model>.<output>` or `<model>.<input> <- forcing.<variable>`, at most 64, each matching
`^[a-z0-9_-]+\.[A-Za-z0-9_~]+ <- [a-z0-9_-]+\.[A-Za-z0-9_~]+$` (checked by the registry at publish). The studio needs
no change: its config form shows a list of strings as a text box, one item per line. Whether a line makes sense is
NextGen knowledge, so the builder checks it.

### 3.2 The model catalog: a config of a new schema

Not a new kind of entry: a **config** (`hydrowf/ngiab-models-catalog@1.0.0`, public) of a new **schema**
(`hydrowf/ngen-model-catalog@1.0.0`). It has two readers: people, who open it in the studio like any config to look
names up, and the builder, which gets it as a second config input, pinned by the pipeline.

```yaml
image: awiciroh/ciroh-ngen-image@sha256:d5ee1a…        # the image the names were read from
forcing: {APCP_surface: mm h^-1, precip_rate: mm s^-1, TMP_2maboveground: K, …,
          land_surface_air__temperature: '', …}         # + the CSDMS names ngen's forcing provider answers to
models:                                                 # keyed by the chain's model names
  cfe: {source: probed, inputs: {atmosphere_water__liquid_equivalent_precipitation_rate: mm h-1, …},
        outputs: {Q_OUT: m, RAIN_RATE: m, …}}
  casam: {source: written, …}
units: {m/s: m h-1, mm h-1: m h-1, m: m, mm: m, K: K, degC: K, none: null, …}   # unit -> its group
```

`units` gives each unit string its group: strings in one group convert into each other under UDUNITS, as ngen
converts them; `null` is a string UDUNITS can't read (`none`, `unitless`), whose values ngen passes as they are. The
builder's image has no units library, so the probe computes the groups in the ngen image and the builder compares
labels.

**Made by** `nextgen/ngiab-run/catalog/probe.py` (hydrowf-tools), run by a maintainer once per NGIAB image, in a container of
that image, on a run folder ngiab-models prepared:

```
 NGIAB image + prepared run folder
     │ probe.py: for each model, in a process of its own, initialize it on one catchment's config file and ask
     │   its BMI for input/output names and units (C: ctypes on register_bmi_*; Fortran: register_bmi and
     │   libiso_c_bmi; Python: the class); forcing names and units from forcings.nc, the CSDMS aliases from the
     │   ngen binary; unit groups from libudunits2
     ▼
 catalog JSON ──► the config's value in registry/entries.yaml ──► seeded into the registry
```

Two models can't be asked from Python, as their BMI is C++ (`std::string` arguments): **casam** (LASAM), written from
NOAA-OWP/LGAR-C's `bmi_lgar.hxx` and `GetVarUnits` (every name checked to be in the image's library), and **sloth**,
which outputs whatever its `model_params` name: the catalog lists the ones upstream hands it
(`ALL_SLOTH_MODEL_PARAMS`). Both are marked `source: written`. Each model is probed in a process of its own: the three
Fortran libraries share symbol names, and loaded into one process they run each other's code.

**Why a config** and not a file inside the builder: people can read it in the studio; it is versioned and pinned like
tools, so old runs keep the catalog they used; and a new image needs a new catalog version, not a new builder.

### 3.3 The builder (`hydrowf/ngen-realization-builder@0.2.0`)

```
build(chain, catalog):
    realization = upstream.create_modular_realization(models)           # as 0.1.0; modules are in chain order
    if no connections: return it                                        # byte for byte 0.1.0's
    for each line:
        refuse unless it has the line's form
        refuse unless model is in the chain, and input is in catalog[model].inputs
        source is forcing: refuse unless name is in catalog.forcing
        source is a model: refuse unless it is another model in the chain and name is in its outputs
                           refuse if another model in the chain also outputs name      # ngen finds sources by name
                           if it runs after model: log "<input> reads <source> from the time step before (feedback)"
        refuse if both units have groups and the groups differ
        refuse if the input is already connected
        write name, or the name the source's module renames that output to, into the input's entry
    SLoTH's model_params = the ALL_SLOTH_MODEL_PARAMS constants the modules now read (or upstream's dummy one)
```

Every problem is listed at once, by line, and the step fails without writing a realization, as 0.1.0 fails a chain
upstream warns about. A source's module may rename an output in its own `variables_names_map` (upstream's dhbv2
offers `land_surface_water__runoff_volume_flux` as `streamflow`); ngen offers it under the new name, so that is the
name written.

### 3.4 Pipelines

`ngen-build-realization@0.2.0`, `ngiab-simulation@0.15.0` and `ngiab-simulation-on-basin@0.4.0` are their previous
versions with the chain input taking 1.0.0 or 1.1.0, the builder at 0.2.0, and the catalog pinned on its step:

```yaml
  - name: chain-to-realization
    tool: {id: hydrowf/ngen-realization-builder, version: 0.2.0}
    for_each: chains
    inputs:
      chain: {input: chains}
      catalog: {config: {id: hydrowf/ngiab-models-catalog, version: 1.0.0}}
```

On the canvas the graph is unchanged; the catalog shows as a fixed config on the builder step, and each run records
it in its `hydrowf/configs` annotation. `hydrowf/sloth-nom-cfe-raw-rain-chain@0.1.0` (public) is an example chain with
one connection: CFE reads the forcing's rain instead of NOM's `QINSUR`.

### 3.5 Example: `sloth → nom → cfe`, with one connection

```
 default (upstream)                                 cfe.…precipitation_rate <- forcing.APCP_surface
 forcing ─precip_rate─► nom ─QINSUR─────► cfe      forcing ─precip_rate─► nom    QINSUR (unused)
                            ─EVAPOTRANS─► cfe                                 nom ─EVAPOTRANS─► cfe
 sloth ─ice fractions, soil moisture────► cfe      forcing ─APCP_surface──────────────────────► cfe  (changed)
                                                   sloth ─ice fractions, soil moisture────────► cfe
```

Only CFE's entry for that input changes (`QINSUR` → `APCP_surface`); NOM still runs and still feeds CFE's evaporation.

### 3.6 Feedback: a source that runs later

ngen runs a chain one time step at a time, its modules in chain order. A module reading the output of one that runs
after it gets the value that module left at the end of the step before, and at the first step its initial value.
Measured in the image with sloth → CFE → NOM, CFE reading NOM's `QINSUR`: CFE's `RAIN_RATE(t)` equals NOM's
`QINSUR(t-1)` (converted) at 168 of 168 steps and `QINSUR(t)` at only 165 of 169; the first step reads 0. Allowed, and
logged by the builder, since the lag is easy to misread in results.

## 4. Alternatives considered

| Alternative | Why not |
|---|---|
| Nested connections, `{cfe: {<input>: <source>}}` | The studio's generic form shows nested objects only as raw JSON or YAML; lines of text get a real field. |
| An enum of every `<input> <- <source>` pair | Thousands of pairs, most invalid for a given chain. |
| Edit `variables_names_map` in a saved realization | Already possible; no checks, and the user must know ngen's map format. |
| Fork upstream's `MODEL_REGISTRY` defaults | The defaults stop following upstream; overriding upstream's output keeps upstream their source. |
| The catalog as a file inside the builder | Nobody can read it, and a new image means a new builder version. |
| A new entry kind for catalogs | hydrowf-core, registry and studio changes, for what a config of a schema already is. |
| A units library in the builder | The preprocessor's image has none; the groups, computed once by UDUNITS where ngen's runs, give the same answer. |
| Refuse a source that runs later | ngen supports it (two-way coupling); decided to allow it and log it. |

## 5. Edge cases

| Case | Handling |
|---|---|
| No `connections`, or an empty list | The realization is exactly 0.1.0's (tested). |
| A line not of the form | Refused at publish by the schema's pattern, and by the builder. |
| A model not in the chain, or a model reading its own output | Refused, naming the line. |
| An input, output or forcing name that doesn't exist | Refused, listing the real names. |
| Two models in the chain output the source's name | Refused: ngen resolves a source by name only. |
| Units in different groups | Refused (ngen would pass the raw value). Same group: ngen converts. A string without a group, or a forcing alias without units: allowed. |
| The same input connected twice | Refused, naming the first line. |
| A source that runs later | Allowed and logged (3.6). |
| A source output its module renames | The new name is written (3.3). |
| A chain upstream warns about (CFE without SLoTH) | Still refused, as in 0.1.0. |
| A forcing variable an older run folder lacks | ngen aborts at start-up, naming it. |
| A CSDMS forcing alias (`land_surface_air__pressure`, …) | Its units aren't in the catalog (`''`), so the units check lets it through: `nom.SFCTMP <- forcing.land_surface_air__pressure` would pass Pa as K. Known gap: the probe should give each alias the units of the variable ngen's provider serves it from, once that table is read from ngen's source. |
| A name another module offers (its own output, or one it renames to) | Refused for a model source and for a forcing source alike: ngen finds a source by name. |
| The NGIAB image changes | A test compares each new pipeline's catalog `image` with its run step's image; it fails until a catalog is probed in the new image and pinned. |

## 6. Verification

- **Phase 0** (prototype, then discarded): the probe reaches 7 of the 9 chain models; ngen's behaviour in §2 and §3.6.
- **hydrowf-ogc tests** (`tests/test_module_connections.py`), the builder's script run as its step runs it against a
  stand-in for upstream that builds upstream's own sloth → nom → cfe realization: no connections gives 0.1.0's
  realization; forcing and module connections land in the right entry; SLoTH's constants follow; feedback is
  logged; a renamed output is read by its new name; each refusal of §5 fails with its message, all at once; the schema
  takes every 1.0.0 chain; the catalog is valid, covers exactly the chain's models, matches ngiab-run 2.6.0's image,
  and knows every name upstream's own realizations (`tests/fixtures/ngen-realizations/chains`) use; the pipelines
  pin it and render each branch with its chain and the catalog.
- **In the preprocessor's image**: builder 0.2.0 on sloth → nom → cfe without and with connections, and on
  sloth → snow17 → casam.
- **Live, on kind** (job 3d3ad534, 2026-12-15): `ngiab-simulation-on-basin@0.4.0` on the gage-01031510 basin, one
  week, with `sloth-nom-cfe-chain` and `sloth-nom-cfe-raw-rain-chain`. Every step succeeded; the run folders' realizations
  have CFE's precipitation from `QINSUR` and from `APCP_surface`; CFE's `RAIN_RATE` totals differ in all 10 catchments
  (cat-2654: 3.16e-5 against 2.22e-5).

## 7. Decisions

1. Connections override upstream's defaults; without them the realization is today's.
2. A source may run later in the chain: a feedback, one time step late, logged by the builder.
3. Connections are lines of text, so the studio needs no change; the catalog is where people find the names.
4. The catalog is a config of its own schema, probed from the image where the model's BMI allows it, written from
   source where it doesn't (casam, sloth); pipelines pin its version.
5. Units that can't be converted are refused; units UDUNITS can't read pass.
6. The routed (main) output stays the last model's main output.

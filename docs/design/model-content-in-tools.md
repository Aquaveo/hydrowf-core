# Model content lives in hydrowf-tools, not in the platform

Status: accepted 2026-12-15.

## 1. The rule

The platform (hydrowf-core, hydrowf-ogc, hydrowf-registry, hydrowf-py, the studio) knows tools, datatypes, data,
schemas, configs and pipelines. It never knows which models they are about: NextGen, FIM, TEEHR.

| Thing | What it is | Where its source lives |
|---|---|---|
| A script (a builder, a probe, a wrapper) | code that runs | **hydrowf-tools**, as a container image: Dockerfile, script, tests |
| A tool entry ("run this image with these args") | an entry | production: the registry. Dev seed: **hydrowf-tools** |
| Datatypes, schemas, configs, data, pipelines | entries of generic kinds | production: the registry. Dev seed: **hydrowf-tools** |
| The kinds themselves, rendering, running, storing | platform code | core, ogc, registry, py, studio, with no model names |

In production the registry database is the source of truth: entries are published with the SDK or the studio. A
seed file only rebuilds a dev registry (local, kind).

## 2. What breaks the rule today

| Where | What | Size |
|---|---|---|
| hydrowf-ogc `registry/entries.yaml` | every entry the platform has ever published: 96 versions, all model content (NextGen, TEEHR, FIM, hydrofabric, NWM forcing) | 1 file |
| entry `hydrowf/ngen-realization-builder` | `build_realization.py` (7.4 kB) embedded in the entry's `files`, run in the preprocessor image | script as text |
| entry `hydrowf/ngiab-run` (2.6.0) | `ngiab_run.py` (7.4 kB) embedded the same way, run in the ngen image | script as text |
| hydrowf-tools `nextgen/ngiab-run/catalog/probe.py` | a script in the images repo, with no image | 1 file |
| hydrowf-ogc image | `COPY registry` + `HYDROWF_REGISTRY=/opt/hydrowf/registry/entries.yaml`: the image ships the entries | Dockerfile |
| hydrowf-ogc `pygeoapi-config.yml` | file-mode processes named `hydrowf:ngiab-simulation`, `…-calibration`, `…-rerun`, `…-evaluation`, `hydrowf:teehr-evaluation` | 5 resources |
| hydrowf-ogc tests | 18 files read the shipped `entries.yaml`; 6 test NextGen/TEEHR content itself (`test_realization_builder`, `test_module_connections`, `test_ngen_overrides`, `test_ngen_realization`, `test_ngiab_split`, `test_teehr_pipelines`) | tests |
| hydrowf-core `docs/design` | `realization-builder.md`, `module-connections.md` are NextGen designs | 2 docs |

The platform's **code** is already clean: in core, ogc, registry, py and the studio, NextGen names appear only in
comments and docstring examples.

## 3. The target layout

```
hydrowf-tools/
├── nextgen/
│   ├── ngiab-run/                  NEW Dockerfile: FROM awiciroh/ciroh-ngen-image@<digest>, + ngiab_run.py
│   │   ├── Dockerfile, ngiab_run.py, ngiab-run.cwl, README.md, tests/
│   ├── ngen-realization-builder/   NEW image: FROM ghcr.io/aquaveo/ngiab-preprocess@<digest>, + build_realization.py
│   │   ├── Dockerfile, build_realization.py, README.md, tests/   (builder + connection tests)
│   ├── ngiab-models-catalog/       NEW image: FROM ghcr.io/aquaveo/ngiab-run@<digest>, + probe.py
│   │   ├── Dockerfile, probe.py, README.md
│   ├── ... (cng-to-ngen, ngiab-preprocess, ngiab-to-cng, ngiab-calibrate, ngiab-teehr as today)
│   ├── entries.yaml                the NextGen dev seed: tools, datatypes, schemas, configs, data, pipelines
│   └── tests/                      pipeline tests: render, overrides, split (from hydrowf-ogc)
├── evaluation/
│   ├── teehr-evaluate/  (as today)
│   ├── entries.yaml                the TEEHR dev seed
│   └── tests/                      test_teehr_pipelines (from hydrowf-ogc)
├── fim/entries.yaml                hydrowf/fim.depth-grids
└── docs/design/                    realization-builder.md, module-connections.md (from hydrowf-core)
```

- **Images.** CI builds a tool folder with a Dockerfile and pushes it on a tag `<tool>/v<version>`, as it does
  today. A tool entry pins the pushed digest.
- **Entries.** The seed files hold the same entries as `registry/entries.yaml`, split by group. Old versions
  move unchanged, embedded scripts included: the registry stores them as they are, and runs of them keep working.
- **Order.** `hydrowf_registry.seed` takes one file. Dev setup seeds `evaluation/`, then `fim/`, then `nextgen/`:
  NextGen uses TEEHR's entries (`ngiab-to-cng` writes `teehr-timeseries`, `ngiab-evaluation` runs `teehr-evaluate`),
  and TEEHR and FIM use no one else's. Seeding skips what is stored, so the order only matters on an empty
  registry.
- **Tests.** hydrowf-tools CI gets a pytest job: `uv run pytest nextgen evaluation`, with hydrowf-core
  (git-pinned) for `render` and the entry models. Tests that start the ngen image stay marked as integration, as
  today. The content depends on the platform; the platform never depends on the content.

## 4. What changes in the entries

Only new versions change; stored versions stay as they are.

| Entry | New version | Change |
|---|---|---|
| `hydrowf/ngiab-run` | 2.7.0 | `image: ghcr.io/aquaveo/ngiab-run@<digest>`, `command: [python3, /opt/hydrowf/ngiab_run.py]`, no `files` |
| `hydrowf/ngen-realization-builder` | 0.3.0 | `image: ghcr.io/aquaveo/ngen-realization-builder@<digest>`, no `files` |
| the 4 pipelines pinning either | `ngiab-simulation` 0.16.0, `ngiab-simulation-on-basin` 0.5.0, `ngiab-realization-run` 0.5.0, `ngen-build-realization` 0.3.0 | the two new tool versions |

`ngiab-calibration`, `ngiab-evaluation` and `ngiab-rerun` pin `ngiab-run` 2.1.0, which has no embedded script, so
they don't change.

The run and build behaviour is the same; the check is the same live run as module connections (two chains on one
basin, every step successful, realizations as before).

## 5. hydrowf-ogc after the move

- `registry/` is deleted. The image no longer ships entries: `COPY registry` and the `HYDROWF_REGISTRY` default go.
- `pygeoapi-config.yml` has no model processes. Registry mode (`registry: {url}`) is how ogc runs. File mode stays
  as a feature, given `HYDROWF_REGISTRY` pointing at a mounted file, for dev without a registry service.
- Its tests split into three groups:

  | Group | Files | What happens |
  |---|---|---|
  | **A. Already independent** | `test_manager`, `test_processor`, `test_memo` | nothing: they use `tests/fixtures/entries.yaml` or entries built in the test |
  | **B. Generic tests that start the app on the shipped file** | `test_app`, `test_catalog`, `test_caller_pipelines`, `test_credentials`, `test_data`, `test_publish`, `test_uploads`, `test_save_config`, `test_registry_processes` | `HYDROWF_REGISTRY` points at `tests/fixtures/entries.yaml`. The fixture gains what two of them need and it lacks: a schema, a config of it, and a datatype naming the schema (`test_save_config`), and a tool for `test_registry_processes`. What they test (routes, auth, publishing, uploads, data) doesn't change. |
  | **C. Tests of the content** | `test_realization_builder`, `test_module_connections`, `test_ngen_overrides`, `test_ngen_realization`, `test_ngiab_split` (NextGen), `test_teehr_pipelines` (TEEHR) | move to hydrowf-tools with their fixtures (`tests/fixtures/ngen-realizations/`). They use hydrowf-core (`render`, `config_problems`, `ENTRIES`, `check`) and two 5-line helpers from ogc's `registry.py` (`load_entries`, `find_pipeline`), which come along as a test helper. No ogc dependency. |

  hydrowf-tools gains one more test: every seed file validates, and its references resolve across the groups (what
  ogc checked by loading the shipped file at startup).
- Docstring examples get neutral names (`example/simulation`), in ogc, core, py, registry.

## 6. Steps

| Step | Repos | Done when |
|---|---|---|
| 1. Images: `ngiab-run`, `ngen-realization-builder`, `ngiab-models-catalog` | tools | pushed by tag, digests known |
| 2. Content: seed files, entry versions of §4, content tests, designs | tools | tools CI green; seeded into the local registry; live run OK |
| 3. Platform: ogc without `registry/` and model processes; tests on fixtures; neutral examples | ogc, core, py, registry | each repo's CI green |
| 4. Dev setup: seed from hydrowf-tools; the ogc image without entries | deploy | local + kind rebuilt from the READMEs |

Step 3 waits for step 2: until the seed is in hydrowf-tools, the dev registry has no other source.

## 7. Decisions

1. **Test fixtures in platform repos** may keep realistic shapes (an `ngen-run` datatype, a `run` step) as test
   data. They never read the shipped seed, and nothing ships from them. Renaming every fixture to neutral names is
   churn for no behaviour change, so it isn't part of this. Proposed.
2. **The ogc image ships no entries**, and its default config has no processes. A dev without a registry service
   mounts a seed file. Proposed.
3. **NextGen designs move to hydrowf-tools `docs/design/`**, with a line left in hydrowf-core pointing there.
   Platform designs (configs, namespaces, user data, formats) stay in core and keep their examples. Proposed.
4. **The catalog probe becomes an image** `FROM` the `ngiab-run` image it describes, so the catalog always matches
   the image the pipelines run. Proposed.

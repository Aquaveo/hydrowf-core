# User data: datatypes, one space per user, kept outputs, uploads, public data and its catalog

Status: draft for review (2026-11-30). Builds on [formats-and-data-inputs.md](formats-and-data-inputs.md)
(data sources as inputs, STAC Items from manifests, Part D's read keys). The Iceberg driver is out of scope.

## 0. Three levels

This document moves between three levels; the word "type" is used only for the relation in level 2.

```
LEVEL 1  code: pydantic classes in hydrowf-core       Tool  DataType  DataSource  Pipeline
              "what an entry may say"                  (models/entries.py)
LEVEL 2  entries: objects of those classes, written    ngiab-run@2.1.0   ngen-run@1.0.0 ◄─type── my-basin-run@1.0.0
              as YAML (entries.yaml) or JSON (registry)
LEVEL 3  bytes in S3                                   users/<sub>/runs/<job>/run/ngen-run/ngen-run.tgz
```

An entry is written as text and validated into a level-1 object wherever it is read (the seed, the
registry's `Store.add`, /ogc's `usable_entries`). A datatype and a data source are both level-2 objects;
a data source's `type` points at a datatype, the way a row's foreign key points at a row of a lookup
table.

## 1. Goals

1. **Datatypes and data are separate entries.** A datatype is the shape of some data; a data source is one
   copy of it, at a place. Tool parameters name datatypes, so one tool runs on any copy (2).
2. **One space per user, 50 GB.** Everything a user stores counts toward it: their jobs' outputs, the
   outputs they keep, the data they upload.
3. **A user chooses at run time which step outputs to keep**, pipeline outputs or intermediate ones. Kept
   outputs outlive the job; the rest go (2.5).
4. **A user can upload data** and publish it as a data source.
5. **A user can make their data public. Everyone can discover, read and use public data**, through a STAC
   catalog that a STAC Browser shows, and in their own pipelines.
6. **An owner can delete their data.** Public data is withdrawn, not silently broken.

Non-goals: deleting a user's data when they are over quota (their running jobs pause instead, 6.3); group
sharing; private external sources (stored credentials); Iceberg reads at run time;
the studio's forms and buttons (they follow this work).

## 2. Datatypes and data

### 2.1 Why two kinds

A tool parameter names the data it carries by data entry id (`Parameter.data`, models/entries.py), and the check is
by id (`registry/validate.py` `data_input_problem`: `param.data != data.id`). Today one data entry (the former
`DataLego`) plays two parts:

- **a shape**: `ngen-run` has no location; it says what an NGIAB run folder is (one `.tgz`), and each run
  writes its own copy;
- **a copy**: `hydrofabric-v2.2` is the shape its parameters name *and* the one copy the platform hosts.

So a parameter that names `hydrofabric-v2.2` takes that one copy only: a second hydrofabric would need new
versions of every tool that reads it, and a user's kept NGIAB run can't fit `ngiab-run`'s parameter under a
name of its own. The same split exists everywhere else in the platform (a tool and a job's step, a
pipeline and a job); data is the one place where the definition and the thing were one entry.

Two kinds of entry, like a model and its instances:

| | `kind: datatype` | `kind: data` |
|---|---|---|
| is | the shape: what every copy looks like | one copy, at one place |
| holds | driver, format, archive, STAC hints (`item_from`, `extensions`, `properties`), Iceberg table schemas | `type` (required), where its bytes are, `extent`, `produced_by` |
| named by | tool parameters (`Parameter.data`, `Parameter.formats`) | pipeline step sources (`{data: {id, version}}`), `s3://` inputs |
| has bytes | never | always |

### 2.2 The models (hydrowf-core `models/entries.py`)

```yaml
- kind: datatype                          # the shape
  id: ngen-run
  version: 1.0.0
  title: NGIAB run folder
  storage: {driver: stac, format: other, archive: tgz}

- kind: data                              # a copy we host
  id: my-basin-run                        # its own name, owned by its publisher
  version: 1.0.0
  type: {id: ngen-run, version: 1.0.0}
  visibility: public
  location: users/<sub>/runs/<job>/run/ngen-run/ngen-run.tgz
  produced_by: {job: <job id>, pipeline: {id: ngiab-simulation, version: 0.2.0},
                step: run, output: ngen_run, key: <memo key>,
                configs: [{id: alice/my-lstm, version: 0.1.0}]}   # the run's configs (any step, run or reused)

- kind: datatype
  id: nwm-retrospective-forcing
  version: 1.0.0
  storage: {driver: external, format: zarr}

- kind: data                              # a copy someone else hosts
  id: nwm-retrospective-3.0-forcing
  version: 1.0.0
  type: {id: nwm-retrospective-forcing, version: 1.0.0}
  url: "s3://noaa-nwm-retrospective-3-0-pds/..."
  extent: {bbox: [-125, 24, -66, 50], start_datetime: 1979-02-01T00:00:00Z, end_datetime: 2023-01-31T23:00:00Z}
```

```python
class DataType(EntryBase):
    kind: Literal["datatype"] = "datatype"
    storage: StacShape | IcebergShape | ExternalShape     # discriminated by driver; no location, no url

class DataSource(EntryBase):
    kind: Literal["data"] = "data"
    type: EntryRef                         # required: the datatype it is a copy of
    location: HostedKey | None = None     # in our bucket: platform/… or users/<sub>/… (3)
    url: ExternalUrl | None = None        # someone else's public URL (plain_url, public_host, as today)
    tables: dict[str, str] | None = None  # Iceberg: where each table of the schema is (shape only, this work)
    extent: Extent | None = None          # 7.3
    produced_by: ProducedBy | None = None # 6.1
```

- `DataSource`: exactly one of `location`, `url`, `tables`. Which one must match the datatype's driver
  (`stac`: `location`, `external`: `url`, `iceberg`: `tables`); that is a cross-entry check (`check`), since
  it needs the datatype.
- `type` names a datatype the publisher may use; a public data source's datatype is public.
- `produced_by` only with a `location` that is a job's output (6.1).
- The fields are named `type` and `produced_by` (decided 2026-11-30). `Parameter.type` (`file`, `directory`,
  `dataset`) is a different model; the docstrings say which is which.

What moves out of today's data entry (the former `DataLego`):

| Today on the former `DataLego` | Goes to |
|---|---|
| `storage.driver`, `format`, `archive`, `extensions`, `item_from`, `properties` | `DataType.storage` |
| Iceberg `tables` (`TableSpec`, the schema) | `DataType.storage` |
| `storage.location` | `DataSource.location` |
| external `storage.url` (and `access`, still anonymous only) | `DataSource.url` |
| `data_kind` | gone (2.4) |

### 2.3 Checks

- **The parameter check** is one comparison: `param.data == data.type.id`. A parameter names a datatype by id; the
  data source pins the datatype's version in `type`.
- `Parameter.data` and `Parameter.formats` name datatypes (`check`: "tool X: parameter Y names Z, which is not a
  registered datatype").
- `managed_problem` / `data_input_problem` (`validate.py`) read the shape from the datatype and the
  place from the data source: a `stac` copy feeds a `file`/`directory` parameter (staged) or a `dataset` parameter
  (read in place); an `external` copy feeds a `dataset` parameter of a `network: true` tool; Iceberg is
  refused at run time, as today.

### 2.4 `data_kind` goes

`data_kind` (`external`, `managed`, `output`) described a point of view, not the data: whether data is an
input or an output depends on the step (parameters say that), "managed" data is an output someone kept, and
whether it is external is what its datatype's driver says. With the two kinds:

| `data_kind` was | Now |
|---|---|
| `output` | a datatype |
| `managed` | a data source with a `location` (or `tables`) |
| `external` | a data source with a `url` |

### 2.5 Lifetimes

| What | Goes when |
|---|---|
| an intermediate step output not kept | the job completes (Argo artifact GC `OnWorkflowCompletion` on that artifact) |
| a pipeline output not kept | the job is dismissed or reaches its TTL (30 days), as today |
| a kept output | its owner deletes it (6.4); never with the job (artifact GC `Never` on that artifact) |
| an upload, published | its owner deletes it |
| an upload in progress | it is published, or after 1 day (a lifecycle rule) |

All of it counts toward the owner's 50 GB while it exists.

### 2.6 Compatibility

Entries stored as today's `kind: data` with `data_kind` and `storage` don't validate against the new
models. Nothing is stored beyond kind, so:

- `entries.yaml` (hydrowf-ogc) is rewritten: the output-only data sources (`ngen-run`, `ngen-cng`,
  `hydrofabric-gpkg`, `hydrofabric-graph`, `fim.depth-grids`, `teehr-timeseries`, `teehr-metrics`,
  `teehr.secondary-timeseries`) become datatypes; `hydrofabric-v2.2` and `nwm-retrospective-3.0-forcing`
  each become a datatype and a data source; tools whose parameters named those two get new versions;
- kind's registry database is created again and seeded;
- after EKS, a change like this needs a migration of stored rows.

## 3. The bucket

```
<bucket>/
├── platform/<id>/<version>/<copy id>/…        platform data (tool-authors)
├── platform/lake/hydrowf/<name>/…             platform tables (lake-tables.md §2; not yet)
├── uploads/<sub>/<upload id>/…                an upload in progress: expires a day or so after it is written
└── users/<sub>/                               one user's runs and data
    ├── runs/<job>/<step>/<output>/…           job outputs (a .tgz output: …/<output>/<output>.tgz)
    ├── data/<id>/<version>/<copy id>/…        uploaded data, once published
    └── lake/<ns>/<name>/…                     the user's Iceberg tables (lake-tables.md §2; not yet)
```

The top level says what lifetime it has and who owns it; the next says what it is. A user's quota sums
`users/<sub>/` and `uploads/<sub>/`.

- **Jobs write only under `users/<sub>/runs/`.** `render` sets every output artifact's key (today only
  `archive: none` outputs get one, `argo.py` `output_artifact`; a `.tgz` output takes Argo's default key
  at the bucket root). Nothing a job writes can land in `platform/` or in another user's space, so the
  workflow-name guard (`argo.py` refuses `managed`) goes.
- **Step names, not pod names**, in keys. A retried step writes the same keys again; only a succeeded
  attempt's outputs are read (`ArgoRuntime.outputs` reads succeeded Pod nodes).
- **`<id>/<version>`** in a data path says what the bytes are when browsing the bucket. The copy id
  under it keeps two publishes of the same id@version from writing the same keys (the registry takes one).
- **`managed/` goes.** No stored entry has a location under it; it is only in code and tests (hydrowf-core
  `models/entries.py` `MANAGED_PREFIX`, `adapters/argo.py`, three test files; hydrowf-ogc
  `test_credentials.py`, `test_stepkeys.py`).
- `<sub>` is the Keycloak `sub` (a UUID). One that isn't a plain key part is refused, and uploads need a
  UUID: the writer's policy pins that segment's length (`users/????????-????-????-????-????????????/data/*`,
  and `uploads/????????-…/*`), because IAM's `*` spans `/`. `users/*/data/*` would also match a job output with a `data`
  folder anywhere inside (`users/<sub>/runs/<job>/fim/depth/data/x.tif`); with `?` (one character each)
  `/data/` can only be the third segment, where a run has `/runs/`. Checked on kind: uploads, `data/` and
  `platform/` allowed; run outputs with `data` or `uploads` segments, listing a job, and a non-UUID sub refused.
- **Uploads in progress are outside `users/`** so that one lifecycle rule expires them: a rule's filter is a
  literal prefix (and tags), so under `users/<sub>/uploads/` it would have to name `users/` and a tag every
  upload object carries, and nothing makes an S3 client tag (an `UploadPart` carries no tags, so a policy
  requiring them would refuse multipart uploads). The rule (hydrowf-deploy `s3-writer.sh`, `uploads-expire`):
  prefix `uploads/`, `Expiration` 1 day (counted from the next midnight UTC, so 1 to 2 days),
  `AbortIncompleteMultipartUpload` 1 day. Checked on kind (RustFS
  1.0.5): stored, and objects an upload key writes, multipart included, carry its `expiry-date`; `data/`
  objects don't. `render` refuses a workflow named `uploads`, as `users` and `platform`: an owner-less
  run's outputs would land under `<name>/`.

## 4. Runs

### 4.1 Choosing what to keep

```json
POST /processes/ngiab-simulation/execution
{"inputs": {...}, "keep": ["run/ngen_run", "to-cng/cng"]}
```

- `keep`: `<step>/<output>` names; each must be a file or directory output of a step of the pipeline
  (400 otherwise). It isn't part of OGC API - Processes' execute body, and pygeoapi passes the manager
  only `inputs` (as `data_dict`), `outputs` and `subscriber` (pygeoapi `api/processes.py`
  `execute_process`), so it would be dropped. hydrowf-ogc reads the POST body itself before pygeoapi
  does (the size cap, `hydrowf_ogc/app.py`): it takes `keep` from there and carries it to the manager the
  way it carries the caller, in the ContextVar `acting_as` sets (`caller.py`).
- `render(..., owner=, keep=)`: the artifacts named get `artifactGC: {strategy: Never}`; other
  intermediate artifacts (outputs that aren't pipeline outputs) get `OnWorkflowCompletion`; pipeline
  outputs keep the workflow's `OnWorkflowDeletion`.
- `render` records **every** step output's datatype, `hydrowf/step-formats =
  {"<step>/<output>": "<datatype id>@<version>"}` (today `hydrowf/formats` covers pipeline outputs only),
  and the keep list, `hydrowf/keep`.

### 4.2 Publishing a kept output

`POST /jobs/{id}/outputs/{step}/{output}/publish` (token) with `{entry}` (`id`, `version`, `title`,
`description`, `visibility`, `extent`):

1. `_run(job_id)`: the ownership gate (someone else's job is a 404).
2. The output was in `hydrowf/keep` and its step succeeded (404 otherwise).
3. The service builds the rest: `type` from `hydrowf/step-formats`; `location` = the output's key;
   `produced_by`; `owner`.
4. POST to the registry with the caller's token and hydrowf-ogc's service token (6.1); its refusals pass
   through.

No copy: the bytes stay where the step wrote them. Nothing writes there again (the step has finished, and
no key a user or step holds can write under `users/<sub>/runs/`), so the published version is
immutable. A kept output may be published once (a second publish of the same location: 409).

## 5. Uploads

1. `POST /data/uploads` (token): a new upload id and STS **write** keys for
   `uploads/<sub>/<upload id>/` only (`PutObject`, multipart, `ListBucket` and `GetObject` there),
   15 minutes, `Cache-Control: no-store`. Refused (413) when the caller is at their quota.
2. The client writes with any S3 client: a Zarr store or a folder of Parquet files is many objects. Object
   names are plain keys (letters, digits, `-_./`, no empty, `.` or `..` part), since each becomes part of a
   published key.
3. `POST /data/uploads/{upload id}/publish` (token) with `{id, version, title, type, description?,
   visibility?, extent?, file?, for?}` (the same verb as publishing a kept output, 4.2):
   - checks the upload is non-empty and the caller isn't past their quota, on a usage listed afresh (the
     upload is counted already: publishing moves it to `data/`, so being at the quota is fine; never checked
     for `{"for": "platform"}`);
   - builds `location: users/<sub>/data/<id>/<version>/<copy id>/[file]` and `owner`; `type` is a `stac`
     datatype;
   - validates it (hydrowf-core) before anything is read, copies server-side (multipart for large objects),
     publishes to the registry with the caller's token, and deletes the upload;
   - on a registry refusal (4xx) after the copy, deletes the copy and keeps the upload. After a 502/503 or an
     unexpected error the copy is kept and logged: the registry may have stored the entry with its answer
     lost, and an immutable id@version must not name bytes that are gone.

Uploads are copied because their keys can't be revoked: keys issued before publishing could still write for
up to 15 minutes. The published copy is under `data/`, which no key covers.

**Platform data** comes the same way: a caller in `tool-authors` publishes with `{"for": "platform"}`; the
upload is `uploads/<sub>/<upload id>/` as any other (its keys are the same either way, so `for` is the
publish request's), and the copy goes to `platform/<id>/<version>/<copy id>/` instead, owned by the group
`tool-authors`.

An upload with a `manifest.json` (the shape tools write, `hydrowf_ogc/stac.py`) gets a full STAC Item
(bbox, period, assets); without one, its Item lists the files and takes its extent from `extent`.

## 6. Ownership, visibility, quota, delete

### 6.1 Who may publish what (hydrowf-registry)

The rule for data follows **where its bytes are**, which is what it protects: Argo stages hosted data
with the cluster's credentials, so **a data source's `location` is a read capability**. Whoever may publish
a location can make a run read it.

| The entry | Who may publish it |
|---|---|
| a datatype | any signed-in user (it has no bytes; only tools give it meaning, and only tool-authors publish tools) |
| a tool | `tool-authors`, as today |
| data with a `url` | any signed-in user, as today |
| data with a `location` under `users/<sub>/` | only the user `<sub>` (tool-authors included: never someone else's prefix) |
| data with a `location` under `platform/`, or `tables` | `tool-authors` (tables: also users, through hydrowf-ogc, once [lake-tables.md](lake-tables.md) §10 lands) |
| data with any other `location` | nobody (422) |
| a pipeline | any signed-in user, as today |

- `produced_by` **only from hydrowf-ogc**: the request must carry hydrowf-ogc's service token (a Keycloak
  service account with the role `produced-by-writer`) next to the caller's, and the `location` must be
  under `users/<caller sub>/runs/<produced_by.job>/`. A user's token alone can't set it: it carries the
  step's memo key (8), which decides other people's runs, and a forged one would hand everyone whose step
  matches it the forger's bytes.
- **Public data says when it is** (`catalog_problem`): public data with a `location` or a `url` needs
  `extent.start_datetime` and `end_datetime` (422 otherwise), so the catalog finds all of it by time (7.2).
  hydrowf-ogc fills `extent` from the data's manifest when it publishes an upload or a kept output (7.3).
  Private data and Iceberg tables aren't checked, nor seeding or stored versions (a version published before the
  rule stays as it is, and can be withdrawn).
- An id's kind is fixed by its first version (`entry_ids.kind`, `store.py` `_claim`), so an id stays a
  datatype or data for good.
- These rules get their own tests.

### 6.2 Visibility

- `owner` (the default) or `public`. Public user data is visible to everyone in the registry, /ogc and the
  catalog, readable by anyone (6.5), and may be used by anyone's pipelines, public ones included.
- A public entry may reference only public entries, as today (`store.py` `_referenced`): a public pipeline
  can't use private data, and a public data source's datatype is public.

### 6.3 Quota

- Usage is the size of everything under `users/<sub>/` and `uploads/<sub>/` (two listings with the reader
  keys, summed; tables under `users/<sub>/lake/` too, once they exist: lake-tables.md §6), cached per
  user for a minute. `platform/` has no quota. Deleting data, dismissing a job and publishing an upload drop
  the cached usage; a listing that one of them overtook is never cached.
- `quota.gb: 50` in the manager config (it needs `downloads`, whose keys list the sizes). At it, new upload
  keys and executions are refused (413, "you're using N of 50 GB (runs …, data …, uploads …)"); publishing an
  upload only past it (5). Publishing a kept output adds no bytes and isn't refused. A bucket that can't be
  listed refuses (503), never passes.
- **Running jobs pause at the quota; no data is ever deleted to make room.** A step can write past the quota
  (sizes are only known once it uploads), so /ogc checks every `quota.check_seconds` (30) the owners of
  running jobs, and suspends (`ArgoRuntime.suspend`) the running jobs of an owner at or over it. A
  suspended job starts no new step; a step already running finishes and uploads its outputs (so a job can
  end a step over the quota), and nothing is collected while it waits. Its status says why and what to do:
  "paused: you're using N of 50 GB; delete data, then resume this job". `POST /ogc/jobs/{id}/resume`
  resumes it at its next step, nothing rerun: 409 if it isn't paused, 413 while the owner is still at the
  quota.
- **A job paused `quota.pause_days` (2) is stopped** (`ArgoRuntime.stop`): it fails, its kept outputs stay,
  the rest go as for any finished job (2.5), and the 30-day retention starts. Argo records no time for a
  suspend and has no call to annotate a workflow, so the clock is `RunStatus.paused_since`: when the suspended
  job went idle (its last step's finish, else its start, else its creation). A job paused again before the
  step after a resume starts counts from its earlier idle time (the resume needs room, so this takes another
  of the owner's jobs writing past the quota meanwhile). A step whose pod stays Pending (unschedulable, an
  image it can't pull) keeps the clock from starting, so that job is never stopped; it writes nothing. Argo
  also drops a stop's message; a stopped job is the one whose message is Argo's `Stopped with strategy 'Stop'`
  (`RunStatus.stopped`): /ogc uses stop for nothing else (deleting a job terminates it).
- Pausing rather than stopping at once keeps the job's intermediate outputs: stopping completes the job,
  and Argo collects the intermediate outputs nobody kept when a job completes.
- `GET /data/usage`: the caller's usage by part, in bytes: `runs`, `data`, `uploads` (`users/<sub>/runs/`, `users/<sub>/data/`, `uploads/<sub>/`;
  kept outputs are under `runs/`, telling them apart would need Argo per job), `other`, `total`, `quota`.

### 6.4 Delete and withdraw

Data in the lake adds steps (its generic table, its tag): [lake-tables.md](lake-tables.md) §6.

`DELETE /data/{id}/{version}` (owner). Every decision here reads the registry now with the caller's token,
never /ogc's snapshot (up to `ttl` old):

1. hydrowf-ogc reads the entry as stored (a withdrawn one answers too, so a retry finds its location). Refused
   before anything changes: a body for another id or version than asked, a location under someone else's
   `users/<sub>/` or platform data for a caller outside `tool-authors` (502), a kept output whose job still
   runs (409).
2. The registry marks the version **withdrawn** (a new column, `withdrawn_at`; the row and its body stay,
   so past jobs and other entries still read what it was). Withdrawn versions are left out of listings and
   can't be referenced by new entries; `GET /entries/{id}/{version}` still answers, with `withdrawn_at`. The
   registry decides who may; withdrawing again changes nothing.
3. hydrowf-ogc deletes the bytes, listed with the reader and deleted with the writer (which may delete job
   outputs, nothing else there): for uploaded or platform data the version's whole folder
   (`users/<sub>/data/<id>/<version>/`, `platform/<id>/<version>/`: a version is immutable, so the folder is
   its alone, copies left after a lost registry answer included); for a kept output its key and the keys
   under it, unless another live entry of the caller's covers it (the bytes stay, `kept_for` names it). A
   bucket failure is a 503; asking again finishes.
4. /ogc no longer offers pipelines that reference it (they fail `check_pipeline`: the data isn't among
   the entries the caller may use), and an execution naming it is refused (410): "data X@v was withdrawn by
   its owner", checked on the registry now at each execute that names data. Past jobs keep their record.

A kept output that was never published is deleted with `DELETE /jobs/{id}/outputs/{step}/{output}`: of a
finished job only (409 while it runs), and not while a live data source of the caller's covers it (409: withdraw
that). Publishing it afterwards is a 404. Dismissing a job deletes its not-kept outputs only. Datatypes aren't
deleted (they hold no bytes).

### 6.5 Reading

- Private data: its owner only. Public data: anyone, a token not needed.
- `GET /data/{id}/{version}/files/{path}`: a 302 to a presigned URL (`downloads.py`). A stable address,
  so catalog asset links don't expire.
- `GET /data/{id}/{version}/credentials`: read keys for its location (`credentials.py`), no-store. A token
  is needed, even for public data (keys are issued to someone), and `downloads` (to tell an object from a
  folder).
- In a run: by `{data: {id, version}}` in a pipeline, or as an `s3://` input (`check_inputs`, after the job
  and shared-prefix rules: the location of a data source the caller may use, private own or public, of one of
  the parameter's datatypes). A location ending in `/` takes any key under it; any other takes its exact key, and
  a key under it only when the bucket says the location is a folder (a kept directory output), never for one
  object: an upload of `f` and `f/x` published as `f` is `f` alone.

## 7. Discovery

### 7.1 `/data` in /ogc

| Route | Answer |
|---|---|
| `GET /datatypes` | the datatypes the caller may use |
| `GET /data[?type=<datatype id>&owner=me]` | data sources the caller may use (public and their own), with id, version, type, title, owner, visibility |
| `GET /data/{id}/{version}` | the entry, its files and their links |
| `DELETE /data/{id}/{version}` | 6.4 |
| `GET /data/usage` | 6.3 (a token) |

### 7.2 STAC catalog

hydrowf-ogc serves a STAC API (core, collections, OGC API Features, item search) under `/stac`
(`catalog.py`), built from the registry snapshot it already holds: anonymous calls see public data; with a
token, the caller's own private data too.

| STAC | hydrowf |
|---|---|
| Catalog | the platform: conformance, a `child` per Collection, search links, `service-doc` |
| Collection `<ns>:<name>` | a datatype with Items the caller may see; its extent is theirs |
| Item `<ns>:<name>@<version>` | a data source with a time: its owner, type, `produced_by` (a kept output), title, `hosted` |
| Assets | hosted: its manifest's outputs (else its first 100 files, or the one object), linked through `/data/{id}/{version}/files/{path}`; a Zarr store by its `s3://` address; the manifest as `metadata` |

- An Item's time and place come from its manifest (`stac.py`, as for job results), else its `extent` (7.3).
  Data with no time isn't an Item (public data always has one, 6.1; private data may not), nor are Iceberg
  tables (no files or URL to be an asset); they stay in `/data`.
- The manifest (the datatype's `item_from`) or the file list is read from the bucket **lazily**, on the first
  request for that version, and kept (an LRU of 4096 versions keyed by id, version and location; only what
  Items use, never the whole manifest). Reading it when published would need a publish hook, a store for it,
  and a backfill for data published before; a version never changes, so the first read is as good. A bucket
  that can't be read serves Items from `extent` and is left alone for 30 s (one entry's refused keys: that entry).
- **External data** (public) is an Item too, with differences:
  - its asset is the source URL itself, not a `/data/…/files/…` link: we hold no bytes or keys for it,
    and it is public (anonymous access). An `s3://` URL is kept as given (no guessed https link:
    endpoints differ), with the asset marked as S3;
  - hydrowf-ogc **never fetches it** to build the Item: the URL is the publisher's choice, and
    `public_host` is a first line of defense only (a public name can resolve to an internal address,
    models/entries.py), so fetching it would make the catalog a way into the cluster. Its extent is what the
    publisher states (7.3);
  - `hydrowf:hosted: false` on the Item: the platform doesn't keep it, and the link may stop working.
- An Item links its data source as `describedby` (not `alternate`, which STAC clients load as another STAC form
  of the Item).
- Search: `bbox` (antimeridian, 3D) or `intersects` (by the geometry's box), `datetime` (an instant or an
  interval, open at either end), `collections`, `ids`, `limit` (capped at 1000), `token`; GET and POST, with
  `self` and `next` links. It runs in memory over the caller's Items; past 4096 hosted versions every request
  reads them again, and a STAC database (pgstac) is for then. One entry whose Item can't be built is left out,
  never the catalog.
- **STAC Browser** (Radiant Earth's open-source UI) pointed at `/stac` is the catalog UI; the studio links to
  it. `/stac` answers any origin (CORS, every route's preflight, with the headers the browser asks for); no
  credentials are allowed, so a page can only send a token it already holds. Signing in to STAC Browser isn't
  wired: it shows public data.

### 7.3 `DataSource.extent`

For data whose bytes don't say where and when they are (external data, an upload without a manifest).
Required in its period for public data (6.1); hydrowf-ogc fills it from the manifest's period, and its bbox
unless the request gives one, when it publishes public data without it (no period anywhere: 422):

```yaml
extent: {bbox: [-125, 24, -66, 50], start_datetime: 1979-02-01T00:00:00Z, end_datetime: 2023-01-31T23:00:00Z}
```

`bbox` is WGS84 lon/lat with west <= east, as the manifest's; the period is both ends or neither. For the
catalog a manifest, when there is one, wins over it; a period UTC can't say (e.g. year 1 at +01:00) leaves the
entry out of the catalog (refusing it at publish is a follow-up). A version is immutable, so a period is added
by publishing a new version: cheap for external data and kept outputs (the same bytes), a re-upload for an
upload.

## 8. Memoization (designed here, built after the catalog)

A step whose result exists already isn't run again: the caller's own kept outputs are reused across their
runs, and public ones across everyone's (a hydrofabric subset for a gage is computed once).

### 8.1 Memo key

```
key(step) = sha256 of a canonical JSON of:
    tool id@version                       (immutable: image, command, args)
    the step's scalar values              (resolved: constants, pipeline inputs, parameter defaults)
    each data input:  data source id@version | the memo key of the upstream step and output it links from
                      | for an s3:// input, what wrote it: the produced_by key and output of the data source
                        whose location covers it, and the path below that location (none: no key)
    the datatype chosen for each output (id@version when registered)
```

`produced_by.key` is the step's key, which all its outputs share: the output and path are what tell two of
them apart. An s3:// input naming a whole output counts exactly as a link to it, so passing a published output
by its key hits the same as linking it. A float parameter hears `1` and `1.0` alike, and so does the key. A
`memoizable` tool can't take `{run}` (it differs every run).

Upstream keys feed downstream ones, so a rerun with the same inputs can hit at every step, and a changed
input misses from that step on. `render` records each memoizable step's key in `hydrowf/step-keys`
(`{"<step>": "<sha256>"}`); `produced_by.key` is the key of the step that wrote the output.

### 8.2 Which steps

- `Tool.memoizable: bool = False`, set by the tool's author: the same inputs give the same bytes (no
  randomness, no live data). `hydrofabric-subset` and `cng-to-ngen` would qualify; `ngiab-calibrate` doesn't, nor
  does `ngiab-to-cng`: it writes the run's id (`{run}`) into its output, and a memoizable tool can't take
  `{run}` (`check_tool`). An entry version never changes, so marking a tool is a new version, and a pipeline
  uses it from a new version too. The key names the tool by id@version, trusting its image not to change, so
  a memoizable tool's image must be pinned by digest (nothing checks it yet). None of the shipped entries is
  marked yet: `hydrofabric-subset`'s image is a placeholder tag, and `cng-to-ngen` only reads `ngiab-to-cng`
  outputs, which never have a key.
- A step that reads an `s3://` input with no key (a caller's file that isn't a data source with
  `produced_by`) has no key and always runs.
- External data counts by `id@version`: publishing a version of external data claims its content doesn't
  change (a live feed is published as a version per snapshot).

### 8.3 Lookup at execute

In DAG order, for each memoizable step: the data sources the caller may use (own and public, not withdrawn)
whose `produced_by.key` is the step's key and whose `type` is each output's datatype. When every output
the pipeline needs from the step has one, the step is dropped, and its links become `{data: …}` sources
for the later steps. Only kept and published outputs are hits (decided 2026-11-30): an output nobody kept
is never reused, so hits don't depend on other jobs' lifetimes.

The job's steps report a hit as `cached` (a new `STEP_STATUS` word, hydrowf-ogc `manager.py`), naming the
data source used.

As built in `render` (`reuse_plan`): a reused output must be a data source render is given, of the datatype its
step writes, whose `produced_by` is that step's key and output; every output the run needs from a reused step
(a pipeline output, a kept one, one a running step reads) must be reused. A step only reused steps read from
isn't run either (unless one of its outputs is a pipeline output or kept): a hit on `run` saves `preprocess`
too. A run with every step reused is a workflow whose entrypoint is a `suspend` of 0 seconds: no pod, done at
once (checked on kind, Argo v4.1.6). hydrowf/step-keys, hydrowf/cached and hydrowf/cached-outputs record it.

As built in hydrowf-ogc (`manager.py`, docs/ogc.md "Reusing earlier outputs"): the live data sources are read once at
execute (`data_now`, the caller's token), for the withdrawn-data check and for memo. An `s3://` input's key is the
`produced_by` of the live entry holding it (`data.holding`). Among matching entries the caller's own come first, then
public ones, then by id and newest version. Keys are recorded for every run; the execute body's `"memo": false`
turns reuse off. A registry that can't be read then runs every step (a step naming a data source is still a 503).
Publishing a kept output records its step's key in `produced_by.key` when the run's pipeline runs a memoizable
tool there. The key is the workflow's `hydrowf/step-keys` annotation, trusted as written, as `hydrowf/reads` is
for the step-key vendor: whoever may edit workflows is inside the trust boundary. That is hydrowf-ogc only
(hydrowf-deploy's README, "What it relies on": argo-server in `client` or `sso` mode, its port reachable only
from hydrowf-ogc), and cluster admins, who can read any secret. Signing the annotation with a service secret
would not take an editor out: they could change the step's image, arguments or `podSpecPatch` and keep the
signed key, so a signature would have to cover the spec too (normalised, since argo-server adds empty fields
when it stores a workflow). That would guard only against a leaked argo-server token, and the hydrowf-ogc pod
holds both. Not done.

### 8.4 Alternatives considered

| Alternative | Why not |
|---|---|
| Argo's `memoize` (a ConfigMap cache per template) | doesn't know visibility (one user would reuse another's private output); ConfigMaps hold 1 MB; entries name artifact keys our GC deletes with the job |
| Reuse any output still alive | hits would depend on other jobs' TTLs and quota eviction, and finding them means asking Argo per step |
| Pre-compute hydrofabric subsets for every gage | memoization gets the same for what people actually run |

## 9. Changes by repository

### 9.1 hydrowf-core

- `DataType` (new) and the slimmer `DataSource` (2.2); `Entry`, `ENTRIES` and `ENTRY` take the new kind;
  `data_kind` and `DataSource.storage` go.
- The hosted-key rule (replaces `managed_key` and `MANAGED_PREFIX`): a plain key under
  `platform/<id>/<version>/` or `users/<sub>/`.
- `validate.py`: parameters name datatypes; the parameter check is `param.data == data.type.id`; data's place matches
  its datatype's driver; `type` exists and is visible.
- `adapters/argo.py`: `output_artifact`, `output_formats` and `chosen_format` read datatypes;
  `data_input` takes the place from the data source and the shape from its datatype. `render(..., owner=,
  keep=)`: every output's key under `users/<owner>/runs/<job>/<step>/`, `.tgz` outputs included;
  per-artifact GC (4.1); `hydrowf/step-formats` and `hydrowf/keep`; `linked_prefix` moves with it; the
  `managed` workflow-name guard goes.
- `adapters/ogc.py`: data parameters described by their datatype.
- `ArgoRuntime.step_outputs(name)`; `RunStatus` reads the new annotations.
- Tests and fixtures (`tests/fixtures/entries.yaml`) in the new shape.
- Later (8): `Tool.memoizable`, `memo_key()`, `hydrowf/step-keys`, render takes hits as data sources.

### 9.2 hydrowf-registry

- `may_add` by kind and location (6.1); `produced_by` only with hydrowf-ogc's service token;
  `references()` includes a data source's `type`, and a tool's parameter datatypes.
- `entry_ids.data_kind` is dropped (an Alembic migration); `kind` fixes an id's kind, as today.
- `withdrawn_at` (a migration), `DELETE /entries/{id}/{version}` for the owner, listings without withdrawn
  versions; `GET /entries?kind=datatype`.
- Fixtures in the new shape; the hydrowf-core pin.

### 9.3 hydrowf-ogc

- `registry/entries.yaml` rewritten (2.6).
- Config, under `server.manager.connection`:
  ```yaml
  uploads: {role_arn: arn:aws:iam::123456789012:role/hydrowf-writer}   # writes uploads/*, users/*, platform/*
  quota: {gb: 50}
  ```
  The writer's keys: `HYDROWF_S3_WRITER_ACCESS_KEY` / `_SECRET_KEY` on kind, the pod's role on EKS.
- Execute reads `keep`; `render` gets `owner` and `keep`.
- `_may_read` and `check_inputs`: job keys are `users/<me>/runs/<job>/<step>/<output>`; data keys are
  under the location of a data source the caller may use; `_type_problem` compares datatypes.
- Routes: 4.2, 5, 6.4, 7.1, 7.2.
- `credentials.py`: a write session policy beside the read one.
- A Keycloak service account for hydrowf-ogc (`produced-by-writer`), its token sent with publishes that set
  `produced_by`.
- Later (8): lookup at execute, the `cached` step status.
- The hydrowf-core pin.

### 9.4 hydrowf-deploy

- `local/s3-writer.sh` and its policy: RustFS user `hydrowf-writer` with Put, Get, Delete, multipart and
  List on `uploads/<UUID>/*`, `users/<UUID>/data/*` and `platform/*`, and Delete alone on
  `users/<UUID>/runs/*` (withdrawn or deleted kept outputs; Argo writes runs), its keys in a Secret (as
  `s3-reader.sh`). The sub is pinned to a UUID's shape (`????????-????-…`), since IAM's `*` spans `/`.
- The `produced-by-writer` service account in the local Keycloak realm.
- `local/stac-browser.sh`: STAC Browser 5.2.0 (pinned by digest) beside kind, pointed at hydrowf-ogc's `/stac`.
- The uploads expiry rule (3), set by `s3-writer.sh`; on EKS the same rule, merged with the bucket's others.

### 9.5 hydrowf-studio

- `pipeline.js`: a data source fits a parameter when its `type` is the parameter's datatype (today it compares ids).
  The rest of the studio's data work (data list, upload, keep, publish) is its own work after phase 6.

## 10. Security

- Users write only `uploads/<sub>/<upload id>/`, with keys whose policy names that prefix. Every
  other key is written by Argo (job outputs, under `users/<sub>/runs/`) or hydrowf-ogc (published copies).
- The service sets `location`, `owner`, `produced_by` and (for kept outputs) `type`; the client's values
  for them are ignored or refused.
- The registry's location rules (6.1) are the check that matters most: a location is a read capability.
- Public read routes never list a prefix the entry doesn't name, and never follow a `..` part.
- Keep and publish pass the job ownership gate first.

## 11. Edge cases

| Case | Answer |
|---|---|
| `keep` names a step or output the pipeline doesn't have | 400 at execute |
| publish an output that wasn't kept, or whose step didn't succeed | 404 |
| publish the same kept output twice | 409 |
| publish from a job rendered before this work | 404: it recorded no keep list |
| publish an empty, missing or someone else's upload | 404 |
| publish the same upload twice | 404 usually: the first deleted it (not if that failed, or two run at once) |
| over quota | 413 on upload keys, publish and execute, with the usage |
| registry refuses during a publish | its status; the copy is deleted; the upload stays |
| registry down or its answer lost during a publish | 503 (or 502); the copy is kept and logged; the upload stays |
| a data source without `type`, or naming something that isn't a datatype | 422 |
| a data source with none, or more than one, of `location`, `url`, `tables` | 422 |
| a `location` on data whose datatype is `external` (or a `url` on `stac`) | 422 |
| a tool parameter naming a data source instead of a datatype | 422 |
| a new version changes an id's kind (datatype to data or back) | 409 (`kind` is fixed by the first version) |
| a location outside `platform/` and `users/` | 422 |
| a pipeline references withdrawn data | not offered by /ogc; executing it by id: 400 naming the data |
| a public pipeline references private data | 422 from the registry, as today |
| a user POSTs a data source with `produced_by` using their own token | 403 from the registry |
| a memo hit's data source is withdrawn between lookup and run | the run fails staging it; the next run misses and computes |

## 12. Alternatives considered

| Alternative | Why not |
|---|---|
| One data entry (the former `DataLego`) that is a type or a copy depending on whether it has a location | the dual entry (a copy that is its own type) is what tied parameters to one copy; two kinds make each entry one thing |
| Types as plain names, not entries | the shape (format, archive, STAC hints, table schemas) and the formats a tool can write would move onto every parameter that names it, repeated in each tool |
| Keep `data_kind`, renamed (`managed` to `hosted` or `local`, `output` to `ephemeral`) | it described a point of view, not the data (2.4); `ephemeral` would be untrue of a kept output |
| User data as versions of the datatype's id | breaks id ownership; mixes everyone's data under one id |
| Keep after the fact, by copying a job's output | the copy doubles storage, and an intermediate output nobody asked for would have to stay 30 days in case someone wants it (decided 2026-11-30: chosen at run time) |
| Job outputs at the bucket root, user data under `users/` | no per-user prefix for quota and deletion; the workflow-name guard stays the protection |
| Two buckets (runs, data) | one quota over both is what users have (decided 2026-11-30); lifetimes are per artifact, not per bucket |
| The platform as a user (`users/hydrowf/`) | the platform's publishers are tool-authors with their own `sub`, which breaks "`users/<sub>/` is yours", and the quota would need an exception |
| Presigned PUT URLs for uploads | one per object; a Zarr store has thousands |
| Public data permanent once published | decided 2026-11-30: delete is a withdraw |
| A STAC database now | the public snapshot fits in memory for now; pgstac when it doesn't |

## 13. Tests

| Where | What |
|---|---|
| core | `DataType` and `DataSource` rules (one place, it matches the driver, `type` required); parameters name datatypes; the parameter check by `type`; the hosted-key rule (`platform/`, `users/`, others refused); `produced_by` rules; keys under `users/<owner>/runs/` for file, directory and `.tgz` outputs; GC strategy per artifact for kept, intermediate and pipeline outputs; `hydrowf/step-formats` and `hydrowf/keep`; `step_outputs`; render reads archive and format from datatypes |
| registry | `may_add` by kind and location (own prefix ok; another user's prefix refused, tool-authors included; `platform/` and tables for tool-authors only; datatypes and urls for anyone); `produced_by` refused without hydrowf-ogc's service token; kind fixed by the first version; the `data_kind` column migration; `type` checked; withdraw: owner only, hidden from listings, refused as a new reference, still readable by id@version |
| ogc | the rewritten `entries.yaml` validates and its pipelines are offered; execute with `keep` (bad names 400); publish (not kept, not succeeded, twice, someone else's job); uploads (key policy scope, no-store, publish paths, copy deleted on refusal, platform uploads for tool-authors only); quota (413 with usage); `_may_read` with the new keys, public and private data; `/datatypes`, `/data`, files redirect, public without a token, private 404 to others; STAC collections, items, search; withdraw stops runs |
| kind | seed the rewritten `entries.yaml` into a new database; run `ngiab-simulation` keeping `run/ngen_run`: the intermediate `preprocess` output is gone after completion, the kept one stays after dismiss; publish it public as `my-run` (`type: ngen-run`); a second user finds it in `/stac` and STAC Browser, and runs their own one-step pipeline on it (`ngiab-run` with `{data: my-run}`); upload a GeoPackage (`type: hydrofabric-gpkg`), a write outside the upload prefix refused; withdraw `my-run`: the second user's pipeline is no longer offered and the bytes are gone; quota refusal with a small `quota.gb` |

## 14. Work breakdown

Each phase is its own PR, tested before the next.

1. **hydrowf-core**: `DataType` and the new `DataSource`; checks; the hosted-key rule; render and
   runtime changes (keys under `users/<owner>/runs/`, per-artifact GC, annotations, `step_outputs`).
2. **hydrowf-registry**: `may_add` by kind and location, `produced_by` from hydrowf-ogc only, the
   `data_kind` migration, `type` references, withdraw.
3. **hydrowf-deploy and hydrowf-ogc**: `entries.yaml` rewritten; writer user and service account; keep at
   execute, publish, uploads, quota, delete, `/datatypes` and `/data`; the studio's parameter match.
4. **hydrowf-ogc**: the STAC API; STAC Browser on kind.
5. **Memoization** (8): core keys and `memoizable`, lookup in hydrowf-ogc.
6. **kind end to end**, then the studio (keep checkboxes in the run form, data list, upload, publish,
   link to the catalog) as its own work.

## 15. Decisions (2026-11-30)

- Iceberg reads at run time are not part of this work; user data is `stac` data.
- Two kinds of entry for data: `datatype` (the shape; what tool parameters name) and `data` (one copy, at one
  place; it names its datatype with `type`).
- `data_kind` goes: it described a point of view, not the data.
- The bucket: `platform/` and `users/<sub>/` (`runs/`, `data/`, `uploads/`); `managed/` goes.
- Upload keys come from hydrowf-ogc.
- Any step output may be kept, chosen when the job is run.
- One space per user, 50 GB over everything.
- Outputs not kept: intermediate ones go when the job completes; pipeline outputs follow the TTL.
- Users may make their data public; public data is discovered through a STAC catalog.
- Deleting public data withdraws it.
- /ogc lists and serves data (`/datatypes`, `/data`, `/stac`); the registry stores the entries.
- The field for what produced an output is `produced_by`; only hydrowf-ogc sets it.
- Memoization reuses only kept and published outputs (own and public); designed here, built after the
  catalog.

Later:

- (2026-12-01) Uploads in progress move to `uploads/<sub>/`, out of `users/<sub>/`, so that one prefix
  rule expires them without tags (3); they still count toward their owner's quota.

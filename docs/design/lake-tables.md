# Tables and files in the lake

Status: decided 2027-01-01, revised the same day after two reviews. The choices made that day: Lakekeeper,
with OpenFGA deciding who reads lake bytes (option B); one visibility and one owner per entry for data in the
lake; the publish step as the one writer. Builds on [data-stack.md](data-stack.md) §5 (why Lakekeeper) and
[user-data.md](user-data.md) (kept outputs, publishing, deleting, quota). For data in the lake it changes
rules of [labels.md](labels.md) §2 (visibility), [namespaces.md](namespaces.md) (any member may add versions),
and user-data.md 6.1 (tables only from `tool-authors`) and 6.4 (deleting); each has a pointer here. Nothing
here runs yet; §10 is the order of work.

## 1. Three places

| Place | Holds | Lasts |
|---|---|---|
| hydrowf-registry | definitions (tools, pipelines, configs, datatypes) and one card per dataset: `name@version`, where its bytes are, visibility, `produced_by` | for good; a withdrawn version answers with `withdrawn_at` |
| The lake | bytes and table versions: S3, with Lakekeeper as the catalog and OpenFGA deciding who reads | until the version is deleted (§6) |
| Argo, behind hydrowf-ogc | runs: a job's parameters and resolved inputs | `retention.days`, 30 by default (hydrowf-ogc `manager.py`); kept outputs stay (`artifactGC` Never, `adapters/argo.py`) |

A pipeline version never changes and pins every step (`EntryRef`: pipelines never float to `latest`). Each run
of it is a job. A kept output, once published, is a data version.

## 2. What each entry is in Lakekeeper

| Registry | Lakekeeper | A version is |
|---|---|---|
| a namespace (a Keycloak username or top-level group, [namespaces.md](namespaces.md)) | a namespace of the same name | — |
| an entry with data in the lake | a namespace inside it, `[<namespace>, <name>]`, whose `location` is the entry's folder | — |
| data whose datatype's driver is `iceberg` (`DataSource.tables`) | one Iceberg table per table of the datatype, in the entry's namespace, named as the datatype names it | a tag named as the version, on each of the entry's tables |
| data with a `location` (files, folders) | one generic table per version, in the entry's namespace, named `v` + the version with `.` as `_` (`v1_0_0`); its `base-location` is the version's own folder, ending in `/` | the generic table itself |

- **hydrowf-ogc makes every identifier.** It derives them from the entry's id and version; nobody supplies one.
  The registry checks that `DataSource.tables` values are exactly these names (today core checks only the
  keys, `registry/validate.py`). So no entry can name another entry's table, and no grant can land on one.
  Entry names may hold `.`; a namespace level is an array item in the REST API, so only engines' SQL needs
  quoting (`` `alice`.`basin.v2`.`timeseries` `` in Spark).
- **One warehouse per cluster, rooted at the bucket** (no key prefix). Lakekeeper refuses a generic table
  outside the warehouse's prefix (§9), and file versions stay where they were written:
  `platform/<ns>/<name>/<version>/`, `users/<sub>/data/…` (uploads) or `users/<sub>/runs/<job>/<step>/<output>`
  (published outputs: publishing copies nothing).
- **The entry's folder** holds its tables (each in `<table id>/`, with `data/` and `metadata/`) and the
  manifests of its table versions (`manifests/<version>.json`). The entry's namespace decides where it is:
  - the `hydrowf` namespace (the platform's): `platform/lake/hydrowf/<name>/`. `lake` becomes a reserved
    namespace (core `RESERVED_NAMESPACES`), so `platform/lake/` is never an entry's `platform/<ns>/`;
  - any other namespace: `users/<owner sub>/lake/<ns>/<name>/`, in the owner's space, so the quota counts it
    (§6).
- **One generic table per file version**, because each version has its own folder and generic tables'
  locations can't nest. Two versions whose folders nest (one a file inside the other's folder) can't both be
  registered: publishing the second is refused.
- **One table per entry**, because a table's snapshots are its versions. A tag keeps a version readable, and
  time travel reads it (`VERSION AS OF '1.0.0'` in Spark).
- **The entry's first version fixes its kind.** Later versions name the same datatype id, with the same
  driver and the same mode (§3), so an entry never mixes tables and generic tables. A later datatype version
  may only add optional columns (Iceberg adds them without rewriting); the registry checks each datatype
  version against the one before, and any other change is a new entry. hydrowf-ogc resolves a `SchemaRef`
  through the registry when it creates the table.

## 3. Writing: publish is the one writer

- Tools write only their job's folder, as today. Only hydrowf-ogc holds `create`, `modify` or ownership in
  Lakekeeper; people get `select` and nothing else.
- **The registry enforces it:** data with `tables`, or whose location is to get a generic table, is published
  only with hydrowf-ogc's service token beside the caller's, as `produced_by` is today (hydrowf-registry
  `app.py`). The seed (hydrowf-registry `seed.py`) still writes platform data straight to the registry; the
  reconciler (§5) gives it its generic tables.
- **A tool's table output** is an output whose datatype is the Iceberg datatype: one folder of Parquet files
  per table, `<output>/<table>/`.
- **Append or replace**, per datatype (a new field of its Iceberg storage): `append` adds the version's rows to
  the ones before (TEEHR runs: version N's tag holds every earlier version's rows); `replace` makes the
  version's rows the whole table (a new hydrofabric release).
- **One writer per entry at a time.** A lock per entry that holds across hydrowf-ogc's replicas (a Kubernetes
  Lease or a Postgres advisory lock, §11) is taken by publishing, visibility changes (§5), the reconciler
  (§5) and cleanup (§6). A version must be above the table's newest tag.
- **Publishing a table version**, under the lock:
  1. check each Parquet folder against its table's schema; a mismatch refuses, nothing written;
  2. publish the card to the registry; a 4xx refuses, nothing written in the lake; after a 5xx or no answer,
     read the registry: the card may exist;
  3. look for a snapshot already stamped with this version (a retry after a commit whose tag failed); if there
     is none, commit the rows (PyIceberg `append`, or `overwrite` for `replace`), stamping the snapshot's
     summary through `snapshot_properties`: `hydrowf.entry`, `hydrowf.version`, `hydrowf.job`; then tag it
     with the version;
  4. a failed step 3 is retried, and survives a crash: the reconciler finishes any registry version whose tag
     is missing. One that can't be finished is withdrawn with a service withdraw (§10 step 3), since the
     caller's token has expired by then.
  Between 2 and 3, the registry lists a version whose tag doesn't exist yet: reading it fails until step 3
  finishes.
- **The copy.** Step 3 copies the rows into the table's own files, and the run's `manifest.json` into the
  entry's `manifests/<version>.json`. It reads the Parquet in batches, never a whole output in memory; an
  output too big for hydrowf-ogc's pod is committed by an Argo step instead (the limit is set in §10 step 4).
  The table no longer needs the kept run folder; releasing it is open (§11).
- **Publishing a file version:** the card, then the generic table over the version's folder (`format` is the
  datatype's; Lakekeeper doesn't read it), marked protected so a drop needs `force`; if the generic table
  fails, it is retried and finished as above.
- The first publish of an entry creates its Lakekeeper namespaces.

## 4. Reading

- **Engines** (PyIceberg, Spark, DuckDB, TEEHR) call Lakekeeper's Iceberg REST API with the person's Keycloak
  access token: audience `hydrowf-api`, which tokens from the `hydrowf-py` client carry (a device login, as in
  the SDK; hydrowf-deploy `local/keycloak-sdk-client.sh`). Lakekeeper asks OpenFGA, then answers with the
  table's metadata and vended S3 credentials: short-lived, limited to the table's folder, read-only with
  `select` (§9).
- **Public lake data needs a token** for engines, unlike public registry data. Without one, files are still
  read through hydrowf-ogc's `GET /data/{id}/{version}/files/{path}` (user-data.md 6.5); tables aren't.
- **TEEHR 0.8 needs no change.** The environment sets `REMOTE_CATALOG_REST_URI`, `REMOTE_WAREHOUSE_IDENTIFIER`,
  `REMOTE_CATALOG_S3_ENDPOINT` and `POLARIS_USE_STS=true`, which sends the standard
  `X-Iceberg-Access-Delegation: vended-credentials` header. The token goes in as
  `create_spark_session(polaris_token=…)`. The names say Polaris; the calls are plain Iceberg REST.
- **Browsers** (TiTiler maps, PMTiles, STAC Browser) don't call Lakekeeper. They keep today's platform reads
  and presigned URLs, which hydrowf-ogc gives only after the registry's visibility check.
- **Steps in a run** reading tables: settled with the driver (§10 step 2), starting from
  [formats-and-data-inputs.md](formats-and-data-inputs.md) D.4. Table versions aren't memo hits at first:
  reuse needs a kept output's location (hydrowf-ogc `manager.py`).

## 5. Permissions (option B)

Lakekeeper with OpenFGA decides who reads lake bytes. The registry decides what is listed, who may publish,
and is the truth for visibility: hydrowf-ogc makes the grants follow it, and is the only writer of grants.

| Entry visibility | hydrowf-ogc grants on each of the entry's objects |
|---|---|
| owner | `select` to the owner: `oidc~<sub>`, or for a `hydrowf` entry the role `tool-authors` |
| public | `select` to the owner and to the role `everyone` |
| group | as owner: the registry counts `group` as `owner` today (hydrowf-registry store) |

- **One owner per entry.** Grants sit on a table, which holds every version, so an entry in the lake has one
  owner: whoever published its first version. In a group namespace, other members may publish their own
  entries, but not versions of this one (namespaces.md lets any member add versions; lake data is the
  exception, as `publish_problem` already keeps a `users/<sub>/` location its user's). A `hydrowf` entry is
  owned by `tool-authors`, as platform data is (user-data.md 6.1): any tool-author may publish its versions
  and change its visibility; the role `tool-authors` is mirrored like a group (below).
- **One visibility per entry.** This changes labels.md §2 ("every version's `visibility`" stays as published)
  for data in the lake only. The owner changes it through hydrowf-ogc, never through the registry's labels
  edit, for every version at once, withdrawn ones included. A version is published only with the entry's
  visibility; another is refused. Tools, pipelines and configs keep one visibility per version.
- **Entries from before** (§10 step 5) may have versions by several members of a group, each with its own
  visibility. Each file version is its own generic table, so the backfill grants each version to its own
  version's owner, as the registry shows it today. Changing the visibility of such an entry is refused (409,
  naming the owners) while its versions have more than one owner.
- **The change is checked first.** Going private is refused while a public entry references the data (a public
  entry depends only on public ones, hydrowf-registry store). Going public requires every version's datatype
  to be public, as a new public entry's must be, and runs `catalog_problem` again. 409 or 422, saying why.
- **Order: narrow before, widen after**, under the entry's lock (§3). Going private, hydrowf-ogc removes
  grants, then writes the registry; going public, it writes the registry, then adds grants. A failure in
  between leaves the lake narrower than the registry, never wider.
- **A reconciler** in hydrowf-ogc rebuilds every lake entry's grants from the registry at start and every few
  minutes, taking each entry's lock and reading that entry from the registry fresh while it holds it: a
  service-only read of every data entry with its owner, visibility and `withdrawn_at` (§10 step 3), never
  hydrowf-ogc's cached view, which holds public entries only and may be a minute old (hydrowf-ogc
  `registry.py`). It also finishes publishes left half done (§3) and makes missing generic tables (seeded
  data). So a grant lost to a crash or a manual change doesn't last, and a pass can't undo a narrowing.
- **`everyone` holds every user.** OpenFGA's model has no all-users value for `select`, so hydrowf-ogc adds
  each user's `sub` to the role when it sees their token (adding is idempotent; a role member needs no
  Lakekeeper user record, §9). Someone who has never called hydrowf-ogc can't read public tables yet. A user
  disabled in Keycloak gets no token, so the membership gives them nothing.
- **Revoking isn't instant for bytes.** New requests are refused at once (§9), but credentials already vended
  stay valid until they expire: the storage profile's `sts-token-validity-seconds` (Lakekeeper's default
  3600), set to 900, the STS minimum, so at most 15 minutes.
- **Groups:** syncing Keycloak groups into roles is Lakekeeper+ (commercial). `tool-authors` now, and each
  group once `group` visibility comes to mean a group, is mirrored as a role from the token's `groups` claim:
  on each token hydrowf-ogc sets that `sub`'s group roles to exactly the token's groups, and the reconciler
  drops memberships not seen within the realm's longest session, since someone who left a group still gets
  valid tokens.
- **Bootstrap:** the platform, not a person, makes Lakekeeper's first admin and the warehouse. The prototype
  used hydrowf-ogc's service account; production's choice is open (§11).

## 6. Deleting, cleanup, quota

**Deleting** follows user-data.md 6.4: `DELETE /data/{id}/{version}` withdraws the version in the registry,
then deletes its bytes; an execution that names a withdrawn version is refused (410). All of it under the
entry's lock.

- **A file version:** hydrowf-ogc drops its generic table (`force`, `purgeRequested=false`), closing engine
  access first, then deletes the folder as today.
- **A table version:** hydrowf-ogc removes its tag. If it was the newest, the table's `main` goes back to the
  snapshot of the newest tag left. With `append`, a version's rows are also in every later version:
  withdrawing one in the middle removes only its tag, and the rows go only when the later versions are
  deleted too.
- **The whole entry** (every version withdrawn): hydrowf-ogc drops the Iceberg tables with purge (their files
  are the table's own copy), the manifests and the entry's namespaces.
- **No generic table is dropped with purge.** Its files are an upload's or a kept output's, deleted only by
  their own rules (above). Every generic table is protected (§3), the warehouse has soft deletion on, and
  Lakekeeper's S3 identity can't delete outside the lake folders (§8), so even a wrong purge deletes nothing
  else.

**Cleanup** is ours: the open-source Lakekeeper has no table maintenance (expiring snapshots, removing orphan
files and compaction are Lakekeeper+). A CronWorkflow running as hydrowf-ogc's service account, under each
entry's lock:

- expires the snapshots no tag and no `main` holds (a commit through Lakekeeper);
- then deletes, with the write credentials Lakekeeper vends to that account, files in each table's `data/`
  that no snapshot uses and that are older than three days, so a commit still being written is never swept.
  It never touches `metadata/` or `manifests/`.

**Quota** (user-data.md 6.3):

- A user's tables are under `users/<sub>/lake/`, so today's usage listing (hydrowf-ogc `quota.py`, everything
  under `users/<sub>/` and `uploads/<sub>/`) counts them. `lake` becomes a named part beside `runs` and `data`
  in `GET /ogc/data/usage` and the 413 message.
- Publishing a table version adds bytes (the commit copies the rows), unlike publishing a kept output: it is
  refused at the quota (413) on a fresh listing, and forgets the kept usage after. Until the kept run folder
  is released (§11), the rows count twice, in `runs/` and in `lake/`.
- Freeing space: deleting a table version frees bytes only once no later version holds its rows and cleanup
  has run; deleting the whole entry frees them at once. The 413 message says so when `lake` is most of the
  usage.
- Platform tables (`platform/lake/`) have no quota, as platform data has none.

## 7. Provenance

- **`produced_by.inputs`:** every registry data version the run read, as `name@version`, at most as many as
  `configs` may list. Optional in the model, so stored bodies stay readable (entries are `extra="forbid"` and
  hydrowf-ogc validates stored bodies), but hydrowf-ogc always sets it when it publishes. Inputs not in the
  registry (a caller's own `s3://` job output) aren't listed there; the manifest keeps their path and sha256.
  hydrowf-ogc starts writing it only after the registry has the new core (§10).
- Core allows `produced_by` on data with `tables` (today it needs a `location`, `models/entries.py`), and the
  registry's location rule for `produced_by` applies only to data with a location.
- The tool's `manifest.json` stays in a file version's folder; a table version's copy is in the entry's
  folder (§2).
- A table version's snapshot summary carries §3's stamp, so an engine that reads only the table can still
  tell which registry version a snapshot is.

## 8. Deployment

- Lakekeeper (one binary) and OpenFGA, each with its own database and role on a Postgres server: the
  registry's on a cluster; on kind, where the registry runs SQLite, a Postgres of their own. Neither can read
  the registry's tables.
- **OIDC:** `LAKEKEEPER__OPENID_PROVIDER_URI` is the realm; `LAKEKEEPER__OPENID_AUDIENCE=hydrowf-api`, which
  hydrowf-ogc and the registry already require; `LAKEKEEPER__OPENID_SUBJECT_CLAIM=sub`, so a person is
  `oidc~<sub>`, the registry's `owner`.
- **Storage: Lakekeeper's own S3 identity**, `hydrowf-lake`, not hydrowf-ogc's writer. IAM's `*` spans `/`
  (user-data.md §3), so the `<sub>` segment is pinned with `?`s, as the writer's policy does:
  - read and list on `platform/*`, `users/????????-????-????-????-????????????/data/*` and
    `users/????????-????-????-????-????????????/runs/*`, where generic tables are read;
  - read, write, delete and multipart on `users/????????-????-????-????-????????????/lake/*` and
    `platform/lake/*`, its tables.
  Vended credentials are narrowed from it, so they never reach further. The writer wouldn't do: it can only
  delete under `users/*/runs/*` (hydrowf-deploy `local/s3-writer-policy.json`), so generic tables over
  published outputs couldn't be read, and a purge could delete them. The writer's own `platform/*` gains an
  explicit deny on `platform/lake/*`, so only Lakekeeper writes platform tables.
- STS: on EKS, an IAM role for Lakekeeper; on kind, RustFS's STS with `assume-role-arn` (the prototype used
  the writer, §9). The storage profile sets `sts-token-validity-seconds: 900` (§5).
- **Ports:** OpenFGA's HTTP port defaults to 8080 (Keycloak's on kind), and Lakekeeper's metrics port to 9000
  (RustFS's port-forward). Both move.
- **OpenFGA** must be v1.11 or newer (Lakekeeper 0.15.3's compose file pins v1.14). Bootstrap with
  authorization on: changing it later needs `lakekeeper openfga reconcile`.

## 9. Prototype, 2027-01-01

Lakekeeper 0.15.3, OpenFGA 1.14.2 and the kind Keycloak, with a warehouse on RustFS whose STS role was
hydrowf-ogc's writer. The code was disposable and is in no repo. Results:

- An anonymous request got 401. To a user with no grant, the warehouse "does not exist".
- With `select` on the table, PyIceberg read the `1.0.0` tag through vended credentials. Those credentials
  could list the table's folder, but not read outside it or write inside it. An append with `select` only
  failed: storage refused the write before any commit.
- A revoked grant was refused at once. `select` for the role `everyone`, plus membership, read the table.
- hydrowf-ogc's service account added a `sub` Lakekeeper had never seen to a role.
- TEEHR 0.8's own Spark session, with §4's settings and the jars from its image, read the tag and its stamp.
- A generic table outside the warehouse's prefix was refused (`InvalidLocation`). A namespace's `location`
  placed its tables.

Not checked:

- a second, distinct user (grants are per `sub`);
- Lakekeeper refusing a commit, or a table or namespace created, by a `select`-only user (storage refused the
  write first);
- a nested namespace's own `location`; a generic table whose `base-location` is outside its namespace's
  `location` (every generic table here); base-locations that share a prefix (`…/1.0.1/` beside `…/1.0.10/`);
- generic tables read through vended credentials, and `hydrowf-lake`'s policy;
- PyIceberg 0.12 setting `main` back to an older snapshot;
- token expiry in a long Spark job;
- EKS.

## 10. Order of work

1. hydrowf-deploy: Postgres, Lakekeeper and OpenFGA on kind; the `hydrowf-lake` S3 identity and the writer's
   deny on `platform/lake/*`; the warehouse; the roles `everyone` and `tool-authors`.
2. hydrowf-core: the Iceberg driver (`hydrowf_core.drivers`); the storage's `append` or `replace`;
   `produced_by` on tables and `produced_by.inputs`; `lake` as a reserved namespace; the check that `tables`
   values are the derived names. It bumps every repo's core pin, readers first (hydrowf-ogc, hydrowf-py then
   studio, hydrowf-tools) and the registry last, so no reader meets a value it can't parse. The new file
   formats (PMTiles, FlatGeobuf, GeoPackage, CSV) ride along.
3. hydrowf-registry, for hydrowf-ogc's service token only: lake data published only with it; tables
   published by users through it (today `tool-authors` only); one owner per lake entry (`tool-authors` for
   `hydrowf`); an entry's driver, mode and datatype checked against its first version; the entry-wide
   visibility write; a read of every data entry with owner, visibility and `withdrawn_at`; a withdraw.
4. hydrowf-ogc: the per-entry lock; publishing into tables and generic tables (§3), with the size above which
   an Argo step commits; grants, `everyone` and `tool-authors`; the reconciler; visibility changes (§5);
   deleting (§6); the `lake` quota part (§6).
5. Backfill: generic tables and grants for existing file versions, each version granted to its own owner
   (§5). Versions whose folders nest inside another's get no generic table; hydrowf-ogc lists them for their
   owners, and they stay readable through `GET /data/…/files` only.
6. The cleanup CronWorkflow (§6).
7. hydrowf-py and studio: changing a lake entry's visibility.
8. TEEHR end to end: a run's TEEHR output published as a table version, read by TEEHR with a user's token.
9. The hydrofabric v2.2 in icefabric's table shapes.

Steps 1-4 come before any user can publish a table; step 5 before file versions count as in the lake.

## 11. Open

- Who bootstraps Lakekeeper in production: hydrowf-ogc's service account (simplest, as prototyped), or an admin
  client used only for setup.
- The per-entry lock: a Kubernetes Lease (no new store) or a Postgres advisory lock (needs a Postgres
  hydrowf-ogc reaches).
- Long TEEHR jobs: the direct-token path never refreshes the token, and TEEHR's refresh broker only works with
  Polaris.
- Releasing the kept run folder once its rows are in a table.
- Group visibility that means a group (§5).
- The checks §9 lists as not done, before step 4 ships.

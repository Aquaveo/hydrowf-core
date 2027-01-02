# Tables and files in the lake

Status: decided 2027-01-01. The choices made that day: Lakekeeper, with OpenFGA deciding who reads lake
bytes (option B); one visibility per entry for data in the lake; the publish step as the one writer. Builds on
[data-stack.md](data-stack.md) §5 (why Lakekeeper) and [user-data.md](user-data.md) (kept outputs,
publishing). It changes one rule of [labels.md](labels.md) (§5). Nothing here runs yet; §10 is the order of
work.

## 1. Three places

| Place | Holds | Lasts |
|---|---|---|
| hydrowf-registry | definitions (tools, pipelines, configs, datatypes) and one card per dataset: `name@version`, where its bytes are, visibility, `produced_by` | for good: withdrawn versions stay for past runs |
| The lake | bytes and table versions: S3, with Lakekeeper as the catalog and OpenFGA deciding who reads | as long as a registry version names them |
| Argo, behind hydrowf-ogc | runs: a job's parameters and resolved inputs | `retention.days`, 30 by default (hydrowf-ogc `manager.py`); kept outputs stay (`artifactGC` Never, `adapters/argo.py`) |

A pipeline version never changes and pins every step (`EntryRef`: pipelines never float to `latest`). Each run
of it is a job. A kept output, once published, is a data version.

## 2. What each entry is in Lakekeeper

| Registry | Lakekeeper | A version is |
|---|---|---|
| a namespace (a Keycloak username or top-level group, [namespaces.md](namespaces.md)) | a namespace of the same name, with `location` `s3://<bucket>/lake/<namespace>/` | — |
| data whose datatype's driver is `iceberg` (`DataSource.tables`) | one Iceberg table per table of the datatype, for the whole entry | a tag named as the version, on each of the entry's tables |
| data with a `location` (files, folders) | one generic table per version, its `base-location` the version's own folder | the generic table itself |

- **One warehouse per cluster, rooted at the bucket** (no key prefix). Lakekeeper refuses a generic table
  outside the warehouse's prefix (§9), and file versions stay where they were written:
  `platform/<ns>/<name>/<version>/`, `users/<sub>/data/…` (uploads), `users/<sub>/runs/<job>/<step>/<output>`
  (published outputs: publishing copies nothing).
- **Tables under `lake/<namespace>/`**, through the namespace's `location` (§9). A new top-level prefix: under
  `platform/` it could meet the entries of a namespace called `lake`.
- **One generic table per file version**, because each version has its own folder and generic tables'
  locations can't nest. Two versions whose folders nest (one a file inside the other's folder) can't both be
  registered: publishing the second is refused.
- **One table per entry**, because a table's snapshots are its versions. A tag keeps a version readable, and
  time travel reads it (`VERSION AS OF '1.0.0'` in Spark).
- `DataSource.tables` maps each of the datatype's tables to its catalog name, `<namespace>.<table>`. The
  version names the tag; no snapshot id is stored.

## 3. Writing: publish is the one writer

- Tools write only their job's folder, as today. No user and no tool gets `modify` on a table.
- **A table version:** hydrowf-ogc appends the kept output's Parquet to each of the entry's tables (PyIceberg
  `append`), tags the new snapshot with the version, and stamps the snapshot's summary through
  `snapshot_properties`: `hydrowf.entry`, `hydrowf.version`, `hydrowf.job`.
- The append copies the rows into the table's own files, so the table no longer needs the kept run folder.
  Releasing that folder is open (§11).
- **A file version:** hydrowf-ogc creates a generic table over the version's folder (`format` is the
  datatype's; Lakekeeper doesn't read it) and marks it protected, so a drop needs `force`.
- The first publish into a namespace creates the Lakekeeper namespace.

## 4. Reading

- **Engines** (PyIceberg, Spark, DuckDB, TEEHR) call Lakekeeper's Iceberg REST API with the person's Keycloak
  access token. Lakekeeper asks OpenFGA, then answers with the table's metadata and vended S3 credentials:
  short-lived, limited to the table's folder, read-only with `select` (§9).
- **TEEHR 0.8 needs no change.** The environment sets `REMOTE_CATALOG_REST_URI`, `REMOTE_WAREHOUSE_IDENTIFIER`,
  `REMOTE_CATALOG_S3_ENDPOINT` and `POLARIS_USE_STS=true`, which sends the standard
  `X-Iceberg-Access-Delegation: vended-credentials` header. The token goes in as
  `create_spark_session(polaris_token=…)`. The names say Polaris; the calls are plain Iceberg REST.
- **Browsers** (TiTiler maps, PMTiles, STAC Browser) don't call Lakekeeper. They keep today's platform reads
  and presigned URLs, which hydrowf-ogc gives only after the registry's visibility check.
- **Steps in a run** reading tables: settled with the driver (§10 step 2), starting from
  [formats-and-data-inputs.md](formats-and-data-inputs.md) D.4.

## 5. Permissions (option B)

Lakekeeper with OpenFGA decides who reads lake bytes. The registry still decides what is listed and who may
publish. hydrowf-ogc keeps the two in step, and is the only writer of grants.

| Entry visibility | hydrowf-ogc grants on each of the entry's objects |
|---|---|
| owner | `select` to the owner, `oidc~<sub>` |
| public | `select` to the owner and to the role `everyone` |
| group | as owner: the registry counts `group` as `owner` today (hydrowf-registry store) |

- **`everyone` holds every user.** OpenFGA's model has no all-users value for `select`, so hydrowf-ogc adds
  each user's `sub` to the role when it sees their token (adding is idempotent). A role member needs no
  Lakekeeper user record (§9). Someone who has never called hydrowf-ogc can't read public tables yet.
- **One visibility per entry.** Grants sit on a table, which holds every version, so data in the lake has one
  visibility for all its versions. This changes labels.md §2 ("every version's `visibility`" stays as
  published) for data in the lake only: the namespace's owners change visibility with one edit for the whole
  entry, as they change labels; hydrowf-ogc rewrites the grants; a version published later takes the entry's
  visibility. File versions are separate generic tables, but get the same grants, so the rule is the same.
  Tools, pipelines and configs keep one visibility per version.
- **Back to private:** removing `everyone`'s grant takes effect at once (§9). Copies people made already stay
  theirs.
- **Groups:** syncing Keycloak groups into roles is Lakekeeper+ (commercial). When `group` visibility comes to
  mean a group, hydrowf-ogc mirrors each group as a role from the token's `groups` claim, as it does
  `everyone`.
- **Bootstrap:** the platform, not a person, makes Lakekeeper's first admin and the warehouse. The prototype
  used hydrowf-ogc's service account; production's choice is open (§11).

## 6. Versions, withdrawal, cleanup

- A version's tag stays as long as the registry keeps the version, withdrawn versions included, so runs that
  used them can be run again.
- **Cleanup is ours.** The open-source Lakekeeper has no table maintenance (expiring snapshots, removing
  orphan files and compaction are Lakekeeper+). A CronWorkflow expires only snapshots no tag holds, then
  deletes files no snapshot uses.
- **No drop purges.** Dropping a generic table deletes every file under its location by default. hydrowf-ogc
  always drops with `purgeRequested=false`, every generic table is protected (§3), and the warehouse has soft
  deletion on, so a wrong drop can be undone.
- A version's files are deleted only by the platform's rules for kept outputs and uploads. Today nothing
  deletes them (§11).

## 7. Provenance

- **`produced_by.inputs`:** every data version the run read, as `name@version`. It is required, because the job
  record that lists them is gone after `retention.days`. `ProducedBy` has job, pipeline, step, output, key and
  configs today; `inputs` comes with the driver (§10 step 2).
- The tool's `manifest.json` stays in the version's folder: tool, run id, inputs with path and sha256, outputs,
  bbox.
- A table version's snapshot summary carries §3's stamp, so an engine that reads only the table can still
  tell which registry version a snapshot is.

## 8. Deployment

- Lakekeeper (one binary) and OpenFGA, each with its own database and role on the registry's Postgres server.
  Neither can read the registry's tables.
- **OIDC:** `LAKEKEEPER__OPENID_PROVIDER_URI` is the realm; `LAKEKEEPER__OPENID_AUDIENCE=hydrowf-api`, which
  hydrowf-ogc and the registry already require; `LAKEKEEPER__OPENID_SUBJECT_CLAIM=sub`, so a person is
  `oidc~<sub>`.
- **Storage:** S3 with STS. On EKS, AWS STS and a role for Lakekeeper. On kind, RustFS's STS, with
  `assume-role-arn` and the writer key (§9).
- **Ports:** OpenFGA's HTTP port defaults to 8080 (Keycloak's on kind), and Lakekeeper's metrics port to 9000
  (RustFS's port-forward). Both move.
- **OpenFGA** must be v1.11 or newer (Lakekeeper 0.15.3's compose file pins v1.14). Bootstrap with
  authorization on: changing it later needs `lakekeeper openfga reconcile`.

## 9. Prototype, 2027-01-01

Lakekeeper 0.15.3, OpenFGA 1.14.2 and the kind Keycloak, with a warehouse on RustFS. The code was disposable
and is in no repo. Results:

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
- Lakekeeper refusing a commit from a `select`-only user (storage refused the write first);
- token expiry in a long Spark job;
- EKS.

## 10. Order of work

1. hydrowf-deploy: Lakekeeper and OpenFGA on kind, the warehouse, the `everyone` role.
2. hydrowf-core: the Iceberg driver (`hydrowf_core.drivers`) and `produced_by.inputs`. It bumps every repo's core
   pin, readers first (hydrowf-ogc, hydrowf-py then studio, hydrowf-tools) and the registry last, so no reader
   meets a value it can't parse. The new file formats (PMTiles, FlatGeobuf, GeoPackage, CSV) ride along.
3. hydrowf-ogc and hydrowf-registry: publishing into tables and generic tables, grants, `everyone`, and the
   entry-wide visibility edit for data in the lake.
4. TEEHR end to end: a run's TEEHR output published as a table version, read by TEEHR with a user's token.
5. The hydrofabric v2.2 in icefabric's table shapes.

## 11. Open

- The prototype's checks with a second, distinct user, before step 3 ships.
- Who bootstraps Lakekeeper in production: hydrowf-ogc's service account (simplest, as prototyped), or an admin
  client used only for setup.
- Long TEEHR jobs: the direct-token path never refreshes the token, and TEEHR's refresh broker only works with
  Polaris.
- A user's table bytes sit under `lake/`, outside `users/<sub>/`, so quotas must count them.
- Releasing the kept run folder once its rows are in a table.
- Deleting the files of withdrawn versions: nothing does this today, for any data.

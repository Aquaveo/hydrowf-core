# The data stack

Status: decided 2027-01-01, proposed the same day. The decision changed §5: Lakekeeper, brought in now rather
than a SQL catalog once a trigger fires. This note is where storage technology is chosen: what runs now, what may
join later, what makes it join, and which Iceberg catalog tables use. [lake-tables.md](lake-tables.md) designs
tables and files in the lake.

## 1. Why

Research on versioning data (tables, arrays, files) named several tools: Iceberg, Lakekeeper, Polaris, Icechunk.
None of them was recorded anywhere the next reader would look, so a tool could join because it came up, not
because the platform needed it. From now on a technology joins only by changing this note.

## 2. The rule: nothing joins until triggered

- Every candidate in §4 has a trigger: a need measured on the platform, such as a cut that runs out of memory
  or copies that cost more than a set amount.
- Until its trigger fires, a candidate stays on paper. No image, no Helm chart, no placeholder entries.
- When a trigger fires, the PR that brings the candidate in changes its row here: the number that fired it,
  the version chosen, the date.
- Facts in §6 are checked again first. These projects release monthly, and §5's choice depends on them.
- Phase 4 is the one exception so far: it came in by decision on 2027-01-01, before a measured trigger. §5 says
  why.

## 3. What runs today

Data lives in three places ([lake-tables.md](lake-tables.md) §1):

- the registry holds definitions (tools, pipelines, configs, datatypes) and one card per dataset;
- the lake holds bytes and, once Lakekeeper is in, table versions;
- Argo holds runs, for `retention.days`.

| Need | Runs today | Where it is described |
|---|---|---|
| Object storage | the S3 API: RustFS locally; AWS S3 with STS sessions on the new EKS cluster | hydrowf-deploy `local/`; [formats-and-data-inputs.md](formats-and-data-inputs.md) D.6 |
| What exists, versions, who sees it | hydrowf-registry: SQLite locally, Postgres on a cluster | hydrowf-registry README |
| Finding data | STAC Items that hydrowf-ogc builds from registry entries, in memory; STAC Browser as the UI | [user-data.md](user-data.md) |
| Running tools | Argo Workflows, behind hydrowf-ogc's OGC API Processes | hydrowf-ogc |
| Maps | TiTiler | hydrowf-deploy |
| Login | Keycloak (OIDC) | hydrowf-deploy `local/README.md` |

Data is whole files and folders: COG, GeoParquet, Zarr, Parquet, NetCDF, PMTiles, FlatGeobuf, GeoPackage, CSV,
and anything else as `format: other`. Each version is its own copy under its own prefix. There are no tables yet:
`DataSource.tables` is a shape with no driver behind it (README, `hydrowf_core.drivers`: planned) until
lake-tables.md §10's work lands.

## 4. What may join, and what makes it join

| Phase | What it adds | Trigger | Technology | New service |
|---|---|---|---|---|
| 1. Shared datasets | notes, seed cleanup, crosswalks between hydrofabric releases | none (now) | none | none |
| 1b. Hydrofabric in layers | the hydrofabric as GeoParquet layers, a subset tool that reads them in place | first cuts too slow, or over the step's memory | GeoParquet 1.1, DuckDB or GDAL in the tool image | none |
| 2. Uploads of any shape | a tool that inspects an upload; converter tools that make a CNG copy | none (next) | libmagic, GDAL/OGR in tool images | none |
| 3. Shared bytes | one copy of a file that several versions hold | measured duplicate bytes worth the extra code | a manifest per version over files named by their sha256 (single files only) | none |
| 4. Tables | data changed in place over time, one tag per version; files under the same permissions (generic tables) | brought in 2027-01-01 by decision (§5): TEEHR evaluations and the hydrofabric, read by people's own engines | Apache Iceberg, format version 2 | Lakekeeper and OpenFGA (§5) |
| 5. Arrays changed over time | a Zarr dataset changed in place, one tag per version | the same trigger, for arrays | Icechunk | none (a library and one cleanup CronWorkflow) |

Only phase 4 brings a service. §5 compares the catalogs and records the choice.

**Converters write deterministically.** A converter tool (phase 2) given the same input and the same tool
version writes the same bytes: fixed chunking and row order, no timestamps or random ids in the file. A test in
the tool's repo checks it. A run repeated then changes no hash, and phase 3 can find shared bytes.

## 5. The Iceberg catalog (phase 4)

An Iceberg catalog records which metadata file is the current state of each table; a commit swaps that
pointer. What ours must do:

1. **Pin a version.** A registry version is one snapshot. It must stay readable while the version is live,
   so each version gets an Iceberg tag. Untagged snapshots may expire.
2. **One writer.** Tools write Parquet files under their job's prefix, as they write outputs today. Only the
   platform's publish step copies their rows into the table, commits and tags (lake-tables.md §3).
3. **Access follows the registry.** Who may read a table is the entry's visibility: owner or public (`group`
   counts as `owner` today). Bytes are read with short S3 sessions (formats-and-data-inputs.md D.3, D.4).
   Since people's own engines read tables directly, the catalog enforces it: the visibility is mirrored as
   grants (lake-tables.md §5).
4. **Geometry as WKB.** Format version 2, geometry in a `binary` column as WKB, its EPSG code on the column
   (core's `Column.crs`), and a bbox column. PyIceberg 0.12 can't read or write format 3 geometry values (§6).
5. **Cleanup.** Expired snapshots and the files no snapshot uses are deleted, within the quota rules.
6. **Runs in both places**: on EKS with S3 and STS, and on kind with RustFS.

| | A. PyIceberg SQL catalog | B. pg_lake: Postgres as the catalog | C. Lakekeeper | D. Apache Polaris |
|---|---|---|---|---|
| What it is | a table of pointers in a SQL database; a Python library | Postgres 16–19 extensions, plus pgduck_server (DuckDB) | an Iceberg REST catalog; Rust, one binary, Helm chart | an Iceberg REST catalog; Java (Quarkus) |
| Version checked | PyIceberg 0.12.0 | 3.7.5 | 0.15.3 | 1.10.0 |
| New service | none: a database of its own on the registry's Postgres server | a second Postgres built with the extensions, pgduck_server beside it (same machine: it listens on a Unix socket only); not a managed database, not the registry's | the catalog, and OpenFGA for table permissions | the catalog |
| Its own data | the pointer table | Postgres catalog tables, the `iceberg_tables` view | Postgres 15 or newer | Postgres or CockroachDB |
| Pins a version | yes: tags (`create_tag`) | no: snapshots expire by age (`max_snapshot_age`, 1800 s by default); its docs have no tags | yes: tags, set by the client in a commit | yes: tags, set by the client in a commit |
| Who can write | whoever holds the database role: only the publish step | only SQL in that Postgres (`COPY … FROM 's3://…'`); PyIceberg, Spark and iceberg-rust read through `iceberg_tables` but can't write | any client its permissions allow | any client its permissions allow |
| S3 access | the reader's and writer's own sessions | DuckDB's own credentials, covering every table, or vended by a REST catalog | vends short credentials or signs requests: AWS S3, MinIO, Ceph and other S3 stores | vends STS credentials, with the endpoint for S3-compatible stores |
| Permissions | none of its own: the registry decides | Postgres roles (`lake_read`, `lake_read_write`) | OIDC login (Keycloak), table level with OpenFGA: a second model beside the registry's | its own roles, or OPA; a documented Keycloak setup |
| Format, geometry | format 2 only: a SQL catalog can't keep format 3 metadata with PyIceberg 0.12 | writes format 2; geometry as WKB `binary` (with `pg_lake_spatial` and PostGIS) | the one way PyIceberg 0.12 keeps format 3 metadata | REST, like C |
| Cleanup | PyIceberg expires snapshots but deletes no files: our own sweep | built in: VACUUM expires, compacts, and deletes files no snapshot uses after 10 days | none in the open-source build (table maintenance is Lakekeeper+, commercial): our own sweep | not checked |
| Also | — | SQL and PostGIS over tables, transactions across several tables | — | pg_lake's writes to REST catalogs are tested against Polaris |

**Decision (2027-01-01): C, Lakekeeper, brought in now.** The proposal was to start with A and move to C once
tools or people outside the platform needed tables of their own. The first two datasets meet that condition
from the start, for reading:

1. **People's own engines read the tables.** TEEHR 0.8 reads its tables from an Iceberg REST catalog (Spark,
   `REMOTE_CATALOG_REST_URI`). icefabric serves the hydrofabric as Iceberg through PyIceberg. With A, those
   engines would need our S3 keys or a proxy; with C, each gets short credentials for the tables it may read.
2. **The catalog enforces access** (option B, lake-tables.md §5): Lakekeeper asks OpenFGA before it answers,
   and its credentials cover one table's folder, read-only for readers. Writing stays with the publish step.
3. **Files get the same permissions** through its generic tables (v0.13.0 and later).
4. One Rust binary and no JVM. Its database, and OpenFGA's, go on the registry's Postgres server (on kind,
   where the registry runs SQLite, a Postgres of their own).

The costs: OpenFGA is a second permission model beside the registry's, kept in step by hydrowf-ogc; table
cleanup is ours to write; Keycloak groups as roles need Lakekeeper+, so we mirror groups ourselves. A
prototype on kind passed (lake-tables.md §9).

**Considered, not chosen:**

- **A, the PyIceberg SQL catalog:** no per-table credentials for readers outside the platform.
- **B, pg_lake, is not the catalog for versioned data.** Snapshots expire by age and its docs name no tags, so
  it can't keep a registry version readable. It can join later as a query engine, for SQL and PostGIS over
  tables: it reads tables written elsewhere, by metadata file or through a REST catalog. Check again if a
  release adds tags or expiry that spares referenced snapshots.
- **D, Apache Polaris:** also REST with vended credentials, but a JVM service. TEEHR's client settings are
  named after it, yet it reads Lakekeeper unchanged (lake-tables.md §4).
- **lakeFS** (Git-like branches over a bucket): the Business Source License since v1.87.0 (2026-09-22);
  v1.86.0 was the last Apache-2.0 release. Its use grant doesn't cover serving CIROH users. It would also
  repeat what Iceberg tags and the catalog's permissions already do.
- **Delta Lake:** a table format, the same layer as Iceberg. Its protocol has no geometry type, and TEEHR 0.8
  and icefabric use Iceberg.

## 6. Facts checked 2027-01-01

Check these again before upgrading any of them.

- **pg_lake** (Snowflake-Labs/pg_lake, Apache-2.0): newest release v3.7.5, 2026-12-14; Postgres 16, 17, 18
  and 19. From its docs: `iceberg-catalogs.md` (Postgres is the default catalog; other engines read through
  `iceberg_tables` and "cannot write to tables created by pg_lake"; only format 2 is written),
  `iceberg-maintenance.md` (snapshot retention, VACUUM, autovacuum), `configuration.md` (pgduck_server only
  listens on a Unix socket), `spatial.md` (geometry as WKB `binary`). "pg_catalog" is Postgres's system schema,
  where pg_lake's functions install, not a catalog of its own.
- **Lakekeeper**: newest release v0.15.3, 2026-12-11. From its README: Postgres 15 or newer, OIDC login,
  OpenFGA for permissions, vended credentials and remote signing for S3 including MinIO and Ceph. From its
  docs:
  - generic tables came in v0.13.0 (2026-06-30): any format, the same permissions and vended credentials, no
    versions;
  - dropping a generic table deletes its files unless `purgeRequested=false`;
  - it needs OpenFGA v1.11 or newer, and its compose file pins v1.14;
  - OpenFGA's model gives `select` to users or role members, with no all-users value;
  - Lakekeeper+ (commercial) only: syncing Keycloak groups into roles, Cedar, and table maintenance.
- **lakeFS**: v1.89.1, 2026-12-23; Business Source License since v1.87.0.
- **Delta Lake**: 4.5.0, 2026-12-12; its `PROTOCOL.md` has no geometry type. Iceberg's spec has geometry from
  format 3.
- **Apache Polaris**: newest release 1.10.0, 2026-12-25. From its docs: the JDBC metastore supports only
  PostgreSQL and CockroachDB; S3 credentials are STS sessions, with `s3.endpoint` for MinIO or Ozone; a
  Keycloak identity provider guide.
- **PyIceberg**: 0.12.0, 2026-09-01, is still the newest release. It has `create_tag` and `remove_tag`;
  `ExpireSnapshots` removes snapshots from the metadata and deletes no files. The Iceberg status page marks
  PyIceberg's geometry read and write as not supported, and SQL, Glue and Hive catalogs can't keep format 3
  metadata with 0.12.0.

## 7. Not decided here

- The order of phase 4's work: lake-tables.md §10.
- Arrays (Icechunk) and shared bytes (manifests) get their own notes when their triggers fire.
- Releases of shared datasets such as the hydrofabric: shared-data.md, a note still to write
  (phase 1).

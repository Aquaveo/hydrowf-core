# The data stack

Status: proposed 2027-01-01. Nothing changes in today's platform. This note is where storage technology is
chosen: what runs now, what may join later, what makes it join, and which Iceberg catalog tables would use.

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

## 3. What runs today

| Need | Runs today | Where it is described |
|---|---|---|
| Object storage | the S3 API: RustFS locally; AWS S3 with STS sessions on the new EKS cluster | hydrowf-deploy `local/`; [formats-and-data-inputs.md](formats-and-data-inputs.md) D.6 |
| What exists, versions, who sees it | hydrowf-registry: SQLite locally, Postgres on a cluster | hydrowf-registry README |
| Finding data | STAC Items that hydrowf-ogc builds from registry entries, in memory; STAC Browser as the UI | [user-data.md](user-data.md) |
| Running tools | Argo Workflows, behind hydrowf-ogc's OGC API Processes | hydrowf-ogc |
| Maps | TiTiler | hydrowf-deploy |
| Login | Keycloak (OIDC) | hydrowf-deploy `local/README.md` |

Data is whole files and folders: COG, GeoParquet, Zarr, Parquet, NetCDF, PMTiles, FlatGeobuf, GeoPackage, CSV,
and anything else as `format: other`. Each version is its own copy under its own prefix. There are no tables: `DataSource.tables`
is a shape with no driver behind it (README, `hydrowf_core.drivers`: planned).

## 4. What may join, and what makes it join

| Phase | What it adds | Trigger | Technology | New service |
|---|---|---|---|---|
| 1. Shared datasets | notes, seed cleanup, crosswalks between hydrofabric releases | none (now) | none | none |
| 1b. Hydrofabric in layers | the hydrofabric as GeoParquet layers, a subset tool that reads them in place | first cuts too slow, or over the step's memory | GeoParquet 1.1, DuckDB or GDAL in the tool image | none |
| 2. Uploads of any shape | a tool that inspects an upload; converter tools that make a CNG copy | none (next) | libmagic, GDAL/OGR in tool images | none |
| 3. Shared bytes | one copy of a file that several versions hold | measured duplicate bytes worth the extra code | a manifest per version over files named by their sha256 (single files only) | none |
| 4. Tables | data changed in place over time, one snapshot per version | a dataset whose every version would be a full copy too large to keep, such as a time series appended daily | Apache Iceberg, format version 2 | a catalog (§5) |
| 5. Arrays changed over time | a Zarr dataset changed in place, one tag per version | the same trigger, for arrays | Icechunk | none (a library and one cleanup CronWorkflow) |

Only phase 4 brings a service. That is why §5 compares catalogs now, long before the trigger.

## 5. The Iceberg catalog (phase 4)

An Iceberg catalog records which metadata file is the current state of each table; a commit swaps that
pointer. What ours must do:

1. **Pin a version.** A registry version is one snapshot. It must stay readable while the version is live,
   so each version gets an Iceberg tag. Untagged snapshots may expire.
2. **One writer.** Tools write Parquet files under their job's prefix, as they write outputs today. Only the
   platform's publish step adds them to the table, commits and tags, as publishing works now.
3. **Access follows the registry.** Who may read a table is the entry's visibility: owner, groups, public.
   Bytes are read with short S3 sessions (formats-and-data-inputs.md D.3, D.4).
4. **Geometry as WKB.** Format version 2, geometry in a `binary` column as WKB, with an EPSG column and a bbox
   column. PyIceberg 0.12 can't read or write format 3 geometry values (§6).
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
| Cleanup | PyIceberg expires snapshots but deletes no files: our own sweep | built in: VACUUM expires, compacts, and deletes files no snapshot uses after 10 days | not checked | not checked |
| Also | — | SQL and PostGIS over tables, transactions across several tables | — | pg_lake's writes to REST catalogs are tested against Polaris |

**Recommendation.**

- **Start with A** when the trigger fires. It adds no service, pins versions with tags, matches the plan of
  format 2 with WKB, and keeps commits in the publish step. Its database is its own (a role that can't read
  the registry's tables). The file sweep is ours to write: one CronWorkflow, like Icechunk's cleanup.
- **Move to C** when either happens:
  1. tools or people outside the platform must write tables themselves, so per-table credentials replace
     "only publish writes";
  2. format 3 (geometry as a type) is needed and PyIceberg still can't keep format 3 metadata through a SQL
     catalog.

  C before D: one Rust binary and no JVM, unless the permission model has to be OPA's. Moving from A keeps the
  data where it is: the REST spec has a call that registers a table from its metadata file (check that
  Lakekeeper supports it at that time).
- **B is not the catalog for versioned data.** Snapshots expire by age and its docs name no tags, so it can't
  keep a registry version readable. It can join later as a query engine, for SQL and PostGIS over tables: it
  reads tables written elsewhere, by metadata file or through a REST catalog. Check again if a release adds
  tags or expiry that spares referenced snapshots.

## 6. Facts checked 2027-01-01

Check these again when phase 4's trigger fires.

- **pg_lake** (Snowflake-Labs/pg_lake, Apache-2.0): newest release v3.7.5, 2026-12-14; Postgres 16, 17, 18
  and 19. From its docs: `iceberg-catalogs.md` (Postgres is the default catalog; other engines read through
  `iceberg_tables` and "cannot write to tables created by pg_lake"; only format 2 is written),
  `iceberg-maintenance.md` (snapshot retention, VACUUM, autovacuum), `configuration.md` (pgduck_server only
  listens on a Unix socket), `spatial.md` (geometry as WKB `binary`). "pg_catalog" is Postgres's system schema,
  where pg_lake's functions install, not a catalog of its own.
- **Lakekeeper**: newest release v0.15.3, 2026-12-11. From its README: Postgres 15 or newer, OIDC login,
  OpenFGA for permissions, vended credentials and remote signing for S3 including MinIO and Ceph.
- **Apache Polaris**: newest release 1.10.0, 2026-12-25. From its docs: the JDBC metastore supports only
  PostgreSQL and CockroachDB; S3 credentials are STS sessions, with `s3.endpoint` for MinIO or Ozone; a
  Keycloak identity provider guide.
- **PyIceberg**: 0.12.0, 2026-09-01, is still the newest release. It has `create_tag` and `remove_tag`;
  `ExpireSnapshots` removes snapshots from the metadata and deletes no files. The Iceberg status page marks
  PyIceberg's geometry read and write as not supported, and SQL, Glue and Hive catalogs can't keep format 3
  metadata with 0.12.0.

## 7. Not decided here

- When phase 4 happens. It has no date, and may never come.
- Arrays (Icechunk) and shared bytes (manifests) get their own notes when their triggers fire.
- Releases of shared datasets such as the hydrofabric: shared-data.md (phase 1).

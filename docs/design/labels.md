# Editing an entry's labels

Status: decided 2027-01-01. It changes one rule of [tags.md](tags.md) and [configs.md](configs.md):
labels may now change after publishing.

## 1. Why

Until now a published version never changed. A typo in a title meant publishing a new version, and that new
version helped nobody:

- pipelines pin `id@version`, so they kept showing the old title;
- moving a pipeline to the new version gave its steps new memo keys, so they ran again.

This happened. `hydrowf/ngiab-subset@0.1.1` was 0.1.0 with its official tags (2026-12-18). A memo key hashes the
tool's `id@version`, so `subset`'s key changed, and the one published basin, written under 0.1.0's key, stopped
matching: every later run of `ngiab-simulation-realization` cut the same basin again (checked 2027-01-01 by
recomputing the key with only the version switched back).

Catalogs keep labels apart from content. Iceberg changes a table's `comment` property without making a snapshot.
Zenodo edits a record's metadata without a new version, while the files and the DOI stay the same. Unity
Catalog has `COMMENT ON`. We do the same.

## 2. The rule

- An entry's **labels** are its `title`, `description` and `tags`. No run reads them. `render()` doesn't, and
  memo keys don't contain them: `adapters/argo.py` `memo_input` keys data by `id@version` and a config by its
  value's hash.
- The namespace's owners may change an entry's labels in place.
- **What a run reads never changes.** Everything else in a version stays as published:
  - a tool's image and contract;
  - a config's value and schema;
  - a pipeline's steps;
  - data's `location`, `url` or `tables`, its `extent` and `produced_by`;
  - every version's `visibility`, except for data in the lake, which has one visibility per entry, changed by
    its owner through hydrowf-ogc, not by this edit ([lake-tables.md](lake-tables.md) §5, decided 2027-01-01).

## 3. Per entry

- One edit sets the labels of every version of the entry that the editor can see and nobody withdrew. Each
  version a pipeline pins then carries the new title, so a rename shows everywhere the entry is used.
- A version published later carries the labels it is published with.
- Withdrawn versions keep their labels: only past runs read them.
- In a group namespace, a member's private version isn't changed by another member, who can't see it.
  `group` visibility still counts as `owner` (hydrowf-registry store).

## 4. Who may

- The namespace's owners, as for publishing.
- A tool's labels need `tool-authors`, as publishing a tool does: they are what everyone reads before running
  its code.
- Where data's bytes are doesn't matter, because labels carry no read capability. So in a group namespace a member
  may rename a public upload of another member. Only the uploader may remove it (`publish_problem`: a
  `users/<sub>/` location is that user's).

## 5. The registry

```
PATCH /entries/{ns}/{name}
{"set": {"title": "Basin"}, "was": {"title": "Basn"}}
```

- `set` holds the new labels: any of `title`, `description` and `tags`. `was` holds the same keys, with the
  values the editor saw.
- Answers:
  - 200: the entry's versions the caller may see, as `GET /entries/{ns}/{name}` returns them, with the new labels;
  - 404: no version the caller may see;
  - 403: the namespace isn't theirs, or it is a tool and they aren't in `tool-authors`;
  - 409: `was` isn't the newest version's labels any more, because someone changed them in between;
  - 422: labels core refuses, a key other than the three, or `was` without the same keys as `set`.
- **Checked with core's own rules.** The registry builds a labels model from `EntryBase`'s three fields, so the
  limits are core's: a title of at most 200 characters, a description of at most 10,000, at most 10 tags, each
  matching the tag pattern and each appearing once.
  - Only the labels are checked, not the whole stored body. A version stored by an older core still gets renamed.
  - The stored JSON keeps every other key byte for byte: the three keys are replaced, nothing is dumped again.
- **One transaction:**
  1. lock the entry's versions the caller may see and nobody withdrew (`FOR UPDATE` on Postgres);
  2. compare `was` with the newest of them;
  3. write the labels into each body;
  4. add one `entry_edits` row per version that changed: id, version, by (the token's `sub`), at, the old labels
     and the new.
  - Versions that already had the new labels get no row. If nothing changes, the answer is 200 and no rows are
    written.
- **Why `was`:** a REST catalog commit for Iceberg can check the table but not a property's old value. Iceberg
  issue #18758 reports two concurrent property changes where one was silently lost. `was` is that missing check.
- A version published while the edit commits isn't locked, and it keeps the labels it was published with.
- The `db.py` rule becomes: rows are never updated, except to withdraw a version, to edit its labels, or,
  for data in the lake, to set the entry's visibility ([lake-tables.md](lake-tables.md) §5).

## 6. What else changes

- **hydrowf-py:** `RegistryClient.edit(entry_id, set, was)` returns the versions.
- **hydrowf-ogc:** no code. Its registry snapshot is read again every `ttl` (60 s), so titles in process
  descriptions and the STAC catalog follow within a minute. In `registry.py`, "a cached entry is never wrong"
  becomes "a cached entry's labels may be up to `ttl` old".
- **The studio:** Edit details on an entry you own (flowforge `docs/design/roomier-build-names.md` 4.3).
- **Memo keys, `render()`, past jobs:** nothing, because none of them read labels.

## 7. Not now

- **Changing content** (files, rows, values) without a new version that copies everything. Later, chosen by the
  data's shape:
  - tables: Iceberg snapshots and tags, once the Iceberg driver exists;
  - arrays: Icechunk;
  - other files: a per-version file list.
- Reading the change log over HTTP.
- Editing extent, or visibility (data in the lake aside: lake-tables.md §5).

## 8. Tests (hydrowf-registry)

- An owner's edit changes every live version they can see. Withdrawn versions don't change, and neither does
  another member's private one.
- The rest of each body is unchanged, and `GET` shows the new labels.
- A stale `was` is 409, and nothing changes.
- Another namespace is 403. A tool edited without `tool-authors` is 403.
- A group member renames another member's public upload.
- 422 for an unknown key, a 201-character title, a repeated tag, or `was` with different keys from `set`.
- One log row per version that changed; none when nothing changed.

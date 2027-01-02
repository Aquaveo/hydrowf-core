# Namespaced entry ids

Status: draft for review (2026-12-01). An addendum to [user-data.md](user-data.md); it comes before that
design's phase 3b (publishing kept outputs), since everything published from then on carries the new ids.

## 1. Why

Entry ids are one global namespace, first come first served (hydrowf-registry `entry_ids`: the first version
of an id claims it). That is the source of several problems the user-data work kept running into:

- **Squatting.** Anyone may publish a datatype, so a user can claim an id a platform tool will need
  (`fim.extent`) and then decide how that tool's outputs are stored: render uses a datatype's newest version,
  and only the id's owner can publish one.
- **Ownership needs its own machinery.** `entry_ids.owner` / `owner_group`, `?owner_group=` on the first
  version, and rules that compare the id's owner with the version's publisher (withdraw, user-data 6.4).
- **Names collide.** Two users can't both call their forcing data `gages`.
- **Dependencies are hidden.** A pipeline that names `my-forcing` depends on whoever owns that id; only the
  registry knows who.

## 2. The change

An entry id is `<namespace>/<name>`, as on Docker Hub and GitHub:

```yaml
- kind: datatype
  id: hydrowf/ngen-run                         # the platform's namespace
- kind: tool
  id: hydrowf/ngiab-run
  inputs: [{name: ngen_run, type: directory, data: hydrowf/ngen-run}]
- kind: data
  id: alice/my-basin-run                       # a user's namespace: their Keycloak username
  type: {id: hydrowf/ngen-run, version: 1.0.0}
- kind: pipeline
  id: usu-hydrology/basin-study                # a Keycloak group's namespace
```

**The namespace is the owner.** Who may publish under a namespace:

| Namespace | Who may publish there |
|---|---|
| `hydrowf` | members of the Keycloak group `tool-authors` (the platform) |
| a username, e.g. `alice` | that user |
| a group name, e.g. `usu-hydrology` | members of that Keycloak group |

What may be published at all is unchanged (user-data 6.1: tools need `tool-authors`; a data source's
location decides who may publish it). A tool-author publishing a tool under `alice/` (their own namespace)
or a group's namespace is allowed: the namespace says whose it is.

Not UUIDs: ids appear in YAML (`tool: {id, version}`, `data: …`) and in the catalog, so they must be
readable, and a UUID with a display name on top only moves the race for a good name to the display name.

## 3. Grammar (hydrowf-core `models/entries.py`)

```
Namespace = [a-z0-9](?:[a-z0-9-]{0,37}[a-z0-9])?          1-39 characters, GitHub's handle rule, no dots
Name      = [a-z0-9](?:[a-z0-9.\-]{0,61}[a-z0-9])?        1-63, ends alphanumeric, no "..", ".-" or "-."
EntryId   = <Namespace>/<Name>                             at most 103
```

- `EntryId` changes; `EntryRef.id`, `Parameter.data`, `Parameter.formats`, `Step.formats` and every other place that
  holds an id take the new form through it.
- Reserved namespaces nobody may use at all (the model refuses them): `users`, `platform`, `uploads`
  (bucket prefixes), `admin`, `api`. `hydrowf`, the platform's, is an ordinary namespace to the model; that
  only tool-authors publish under it is the registry's rule (section 4).
- A name starts and ends with a letter or digit and holds no `..`, `.-` or `-.`: it goes into a Kubernetes
  label value and a run's generateName (a DNS name).

## 4. Who a namespace belongs to (hydrowf-registry)

- **A user's namespace is their Keycloak username** (`preferred_username`), lower-cased. The realm must keep
  usernames immutable ("Edit username" off), and the HydroShare broker must map each person to one stable
  username. A username that doesn't fit `Namespace` (an e-mail address, say) gives no namespace: that user
  may publish only under a group they belong to (403 otherwise, saying why).
- **A group's namespace is its top-level Keycloak group name** (the `groups` claim, `/usu-hydrology`).
  Subgroups don't give namespaces.
- **A `namespaces` table** records each namespace the first time it is used: its kind (`user` or `group`)
  and whose (the user's `sub`, or the group's name). After that a namespace is never reassigned: a group
  can't take a name a user already publishes under, nor a user a group's, and a username that is later
  given to someone else (it shouldn't be, see above) doesn't inherit the namespace, since the `sub` differs.
  `hydrowf` is recorded by the seed, and so is every group that will publish (`seed --group <name>`): usernames
  are chosen by users and groups by admins, so a group's name is reserved before a same-named user can take it.
  If a namespace is ever taken by mistake, an admin reassigns it in the database (hydrowf-registry README).
- `entry_ids` keeps `kind` (an id stays a datatype, a tool…), and loses `owner` and `owner_group`: the
  namespace says who may publish new versions. `?owner_group=` goes.
- Withdraw (user-data 6.4): the namespace's owners, who may also publish where the bytes are.
- Public tools may name only datatypes of their own namespace or `hydrowf/` (squatting, section 1): a
  `hydrowf/` tool can't depend on `alice/` data shapes.

Routes take the namespace as a path segment: `GET /entries/{namespace}/{name}[/{version}]`,
`DELETE /entries/{namespace}/{name}/{version}`, `GET /entries?namespace=<ns>`.

## 5. Where ids meet names that can't hold a "/"

| Place | Rule |
|---|---|
| /ogc process ids (one URL path segment) | `<ns>:<name>@<version>` and `<ns>:<name>`, e.g. `hydrowf:ngiab-simulation@0.2.0` (":" is legal in a path segment; decided 2026-12-01) |
| STAC collection ids (in URL paths too) | the same `<ns>:<name>` |
| Argo workflow labels (values can't hold "/") | two labels: `hydrowf/namespace` and `hydrowf/pipeline` (the name) |
| `generateName` (a run without a name) | `<ns>-<name>-` |
| hosted data keys | `platform/<ns>/<name>/<version>/…` and `users/<sub>/data/<ns>/<name>/<version>/…` (user-data 3) |
| annotations (`hydrowf/formats`, `step-formats`) | JSON: the id as is |
| a tool's `{<output>_format}` | the datatype's **name** (`ngen-cng`), not its id: tools don't know namespaces, and released images (ngiab-to-cng) take the name. A parameter's `formats` must have distinct names |

S3 user paths keep the `sub` (`users/<sub>/…`): nobody reads them, and a `sub` never changes.

## 6. Changes by repository

| Repo | Change |
|---|---|
| hydrowf-core | `Namespace`, `EntryId` grammar, reserved names; render's labels and `generateName`; `hosted_key` and `_check_location` with the namespace; tests and fixtures with `hydrowf/` ids |
| hydrowf-registry | `namespaces` table, ownership by namespace (replaces the first-claim owner), routes with the namespace, the squatting rule; a migration (kind's database is created again: nothing beyond kind) |
| hydrowf-ogc | process ids `ns:name`; `registry/entries.yaml` with `hydrowf/` ids; labels read as two |
| hydrowf-studio | shows and sends namespaced ids; process ids `ns:name` |

The converter for `entries.yaml` prefixes every id, and every reference to one, with `hydrowf/`.

## 7. Edge cases

| Case | Answer |
|---|---|
| a user publishes under someone else's username | 403 |
| a user publishes under `hydrowf/` without `tool-authors` | 403 |
| a group member publishes under the group's namespace | allowed; any member may add versions (data in the lake: only the entry's owner, [lake-tables.md](lake-tables.md) §5) |
| a username that isn't a valid namespace | no user namespace: 403 under it, saying why; groups still work |
| a group named like an existing user namespace (or the reverse) | 403: the namespace is someone else's (as for any non-owner, who learns nothing more) |
| a name that is both a user's username and one of their groups, neither used yet | the group's: one member can't take a group's namespace for themselves |
| a user whose username is a group's name, before the group publishes | prevented by reserving the group's namespace (section 4) |
| a reserved namespace (`users`, `platform`…) | 422 |
| a public `hydrowf/` tool naming `alice/shape` | 422 (section 4) |
| an id without a namespace | 422 (the model) |

## 8. Alternatives considered

| Alternative | Why not |
|---|---|
| UUID ids, display names on top | unreadable in YAML and the catalog; the race for a good name moves to the display name |
| Keep one global namespace, add rules (option (b) on its own) | treats one symptom (squatting); ownership machinery and name collisions stay |
| The `sub` as a user's namespace | stable but unreadable (`0b9c6f7e-…/my-run`) |
| A handle each user chooses | flexible, but one more thing to build, reserve and moderate; usernames already exist |
| `ns/name` in /ogc paths, URL-encoded | clients encode `%2F` badly, and servers often refuse it |

## 9. Work breakdown

Before user-data phase 3b. Each its own PR:

1. **hydrowf-core**: the grammar, labels, `generateName`, hosted keys, fixtures.
2. **hydrowf-registry**: namespaces, ownership, routes, the squatting rule, the migration.
3. **hydrowf-ogc** (after its open PR merges): process ids, `entries.yaml`, labels.
4. **kind**: database created again and seeded; a run end to end with a namespaced pipeline.

## 10. Decisions (2026-12-01)

- Entry ids are `<namespace>/<name>`; not UUIDs.
- Publishing groups' namespaces are reserved when seeding; an admin may reassign a namespace by hand.
- A user's namespace is their Keycloak username; groups' namespaces are their top-level group names; the
  platform's is `hydrowf`.
- /ogc (and STAC) write ids as `<ns>:<name>`; YAML and the registry keep "/".
- S3 user paths keep the `sub`.

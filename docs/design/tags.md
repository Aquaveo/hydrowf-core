# Tags

Every entry (a tool, data, a datatype, a schema, a config, a pipeline) can carry `tags`. Tags are words that people
use to find entries, for example `nextgen`, `calibration` or `snow-17`. Clients filter by them.

## The rule

- `tags` is a list with at most 10 items. It defaults to `[]`, so entries written before tags existed stay valid.
- Each tag is lowercase letters and digits, in words joined by single hyphens (`^[a-z0-9]+(?:-[a-z0-9]+)*$`). A tag
  is at most 40 characters.
- A tag appears at most once in an entry's list. The order is the author's, and the order is kept.

These limits appear in the JSON schema (`maxItems`, `maxLength`, `pattern`), so a form can refuse a bad tag before
it sends the entry.

## Set per version

Tags belong to a version, just like its title and description. Since 2026-12-31, the namespace's owners may change
all three in place, for every version of the entry at once, without publishing a new version
([labels.md](labels.md)). Nothing a run reads changes.

## Official tags and user tags

There is no list of official tags here, or anywhere else. A tag is **official** when an entry in the platform's
namespace (`hydrowf/`, see [namespaces.md](namespaces.md)) carries it. Only the Keycloak group `tool-authors` can
publish in that namespace, so the people who publish the public catalogue decide which tags are official. Every
other tag is a user tag.

Anyone can put an official tag on their own entry. A search for `calibration` then finds users' work alongside the
platform's.

The core holds no domain words; the words are in the entries. Clients work out which tags are official, for example
the studio when it suggests tags or draws its filter chips.

## Rolling out

Every service validates entries against the core models, and those models refuse fields they don't know. So the
order is:

1. Release this change.
2. Move every service's hydrowf-core pin forward: the registry, ogc, hydrowf-py and the tools tests.
3. Only then write the first entry that has tags.

If an entry with tags reaches a service still on an old pin, that service can't read the entry.

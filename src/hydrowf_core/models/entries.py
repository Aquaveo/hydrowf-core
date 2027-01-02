"""hydrowf entry models (design sketch, pydantic v2).

Six kinds of entry live in one registry:
- Tool: compute (image + args + typed parameters)
- DataType: the shape of some data (how every copy is stored); what tool parameters name
- DataSource: one copy of a datatype, at one place (our bucket, someone else's URL, Iceberg tables)
- ConfigSchema: the rules for some settings (a JSON Schema); what config parameters name
- Config: one JSON object a schema accepts, handed to a tool as a file (design configs.md)
- Pipeline: steps of tools wired together

A Parameter of type file/directory/dataset names the datatype it carries, so the canvas only connects
matching parameters, and a data source fits a parameter when its `type` is that datatype. Storage specs are generic
(iceberg / stac / external): the platform knows kinds of data, never domains.

Not modelled here on purpose: who may create what (backend authorization, hydrowf-registry: by where a
data source's bytes are; tools by the tool-authors group).

"""
from __future__ import annotations

import hashlib
import ipaddress
import json
import math
import re
from contextvars import ContextVar
from collections.abc import Iterable, Mapping
from enum import Enum
from functools import lru_cache
from graphlib import CycleError, TopologicalSorter
from typing import Annotated, Literal, Union
from urllib.parse import urlsplit

import jsonschema
from pydantic import (AfterValidator, AwareDatetime, BaseModel, ConfigDict, Field, JsonValue, TypeAdapter,
                      ValidationError, model_validator)
from pydantic_core import SchemaError
from referencing import Registry

# An entry id is <namespace>/<name> (design namespaces.md): the namespace is its owner, a Keycloak username,
# a top-level group, or `hydrowf` (the platform); the name is [a-z0-9.-], at most 63, starting and ending with
# a letter or digit and with no "..", ".-" or "-." (a run's name goes into a Kubernetes label value and its
# generateName, a DNS name).
NAMESPACE = r"[a-z0-9](?:[a-z0-9-]{0,37}[a-z0-9])?"     # GitHub's handle rule: 1-39, no dots
NAME = r"[a-z0-9](?:[a-z0-9.\-]{0,61}[a-z0-9])?"
NAME_SEQUENCES = ("..", ".-", "-.")                     # not in a DNS label sequence
RESERVED_NAMESPACES = frozenset({"users", "platform", "uploads", "admin", "api"})   # bucket prefixes, routes


def unreserved(entry_id: str) -> str:
    """`entry_id` unless its namespace is one nobody may publish under, or its name holds a sequence a DNS name
    can't (it becomes part of a run's generateName)."""
    if namespace_of(entry_id) in RESERVED_NAMESPACES:
        raise ValueError(f"{entry_id}: the namespace {namespace_of(entry_id)!r} is reserved")
    if any(seq in name_of(entry_id) for seq in NAME_SEQUENCES):
        raise ValueError(f"{entry_id}: a name holds no {', '.join(repr(s) for s in NAME_SEQUENCES)}")
    return entry_id


EntryId = Annotated[str, Field(pattern=rf"^{NAMESPACE}/{NAME}$", max_length=103), AfterValidator(unreserved)]
ENTRY_ID = TypeAdapter(EntryId)                           # EntryId's check, for a plain string


def namespace_of(entry_id: str) -> str:
    """The namespace of an entry id: alice/my-run -> alice."""
    return entry_id.partition("/")[0]


def name_of(entry_id: str) -> str:
    """The name of an entry id within its namespace: alice/my-run -> my-run."""
    return entry_id.partition("/")[2]


def ogc_id(entry_id: str) -> str:
    """An entry id as one URL path segment, for /ogc process ids and STAC collection ids: hydrowf:ngen-run."""
    return entry_id.replace("/", ":", 1)


def entry_id_of(ogc: str) -> str:
    """ogc_id's inverse: hydrowf:ngen-run -> hydrowf/ngen-run. ValueError (a pydantic ValidationError) when
    the result isn't an entry id (no ":", two of them, a bad namespace or name)."""
    return ENTRY_ID.validate_python(ogc.replace(":", "/", 1) if ogc.count(":") == 1 else "")


SemVer = Annotated[str, Field(pattern=r"^\d+\.\d+\.\d+$", max_length=32)]   # bounded: services sort by it

# A word to find an entry by: lowercase words joined by hyphens (nextgen, snow-17). Set per version, like the title.
# A tag carried by an entry in the platform's namespace (hydrowf/) reads as official; clients work that out.
Tag = Annotated[str, Field(pattern=r"^[a-z0-9]+(?:-[a-z0-9]+)*$", max_length=40)]
MAX_TAGS = 10


def distinct(tags: list[str]) -> list[str]:
    if len(set(tags)) != len(tags):
        raise ValueError("a tag is listed twice")
    return tags


# a config pipeline input's value, <namespace>/<name>@<version>: the config a run uses (design configs.md 5).
# [0-9], not \d: Python's \d takes any Unicode digit, a client's (ECMA-262) only ASCII. Parts of at most 10 digits:
# a config versioned past that can't be named here (SemVer allows longer).
CONFIG_REF = rf"({NAMESPACE}/{NAME})@([0-9]{{1,10}}\.[0-9]{{1,10}}\.[0-9]{{1,10}})"


class Strict(BaseModel):
    model_config = ConfigDict(extra="forbid", frozen=True)


class Visibility(str, Enum):
    OWNER = "owner"
    GROUP = "group"
    PUBLIC = "public"


class EntryBase(Strict):
    id: EntryId
    version: SemVer                       # a change is a new version; only labels are edited in place (labels.md)
    title: Annotated[str, Field(max_length=200)]
    description: Annotated[str, Field(max_length=10_000)] = ""
    owner: str = ""                       # set by the backend from the Keycloak user, never by the form
    visibility: Visibility = Visibility.OWNER
    tags: Annotated[list[Tag], Field(max_length=MAX_TAGS), AfterValidator(distinct)] = []


class EntryRef(Strict):
    """A pinned reference to a registered entry: pipelines never float to 'latest'."""
    id: EntryId
    version: SemVer

    def key(self) -> tuple[str, str]:
        return (self.id, self.version)


# ------------------------------------------------------------------ data sources

class ColumnType(str, Enum):
    STRING = "string"
    INT = "int"
    LONG = "long"
    FLOAT = "float"
    DOUBLE = "double"
    BOOLEAN = "boolean"
    DATE = "date"
    TIMESTAMP = "timestamp"
    BINARY = "binary"
    GEOMETRY = "geometry"                 # stored as WKB; needs a CRS


class Column(Strict):
    name: str
    type: ColumnType
    required: bool = False
    crs: int | None = None                # EPSG code, geometry columns only


class SchemaRef(Strict):
    ref: str                              # a registered community schema, e.g. "teehr.secondary_timeseries@0.8"


# Iceberg partition transforms -> column types they accept (https://iceberg.apache.org/spec/#partition-transforms).
# Geometry is never a partition source: Iceberg v2 has no spatial transform, so spatial layout
# comes from bbox columns plus the sort order.
_T = ColumnType
PARTITION_SOURCE_TYPES: dict[str, frozenset[ColumnType]] = {
    "identity": frozenset(_T) - {_T.GEOMETRY},
    "year": frozenset({_T.DATE, _T.TIMESTAMP}),
    "month": frozenset({_T.DATE, _T.TIMESTAMP}),
    "day": frozenset({_T.DATE, _T.TIMESTAMP}),
    "hour": frozenset({_T.TIMESTAMP}),
    "bucket": frozenset({_T.INT, _T.LONG, _T.DATE, _T.TIMESTAMP, _T.STRING, _T.BINARY}),
    "truncate": frozenset({_T.INT, _T.LONG, _T.STRING, _T.BINARY}),
}


class Partition(Strict):
    """One Iceberg partition field (the transforms pyiceberg 0.12 provides)."""
    transform: Literal["identity", "year", "month", "day", "hour", "bucket", "truncate"]
    column: str
    width: int | None = None              # bucket count / truncate width


class TableSpec(Strict):
    columns: list[Column] | SchemaRef
    partition: list[Partition] = []
    sort: list[str] = []

    @model_validator(mode="after")
    def check_layout(self) -> TableSpec:
        """Reject a layout Iceberg can't build, before any table is created.

        With a SchemaRef the columns aren't known here; those specs are checked when the ref
        is resolved, so return early.
        """
        if isinstance(self.columns, SchemaRef):
            return self
        types = {c.name: c.type for c in self.columns}

        for p in self.partition:
            if p.column not in types:
                raise ValueError(f"partition column {p.column!r} is not a column of this table")
            col_type = types[p.column]
            allowed = PARTITION_SOURCE_TYPES[p.transform]
            if col_type not in allowed:
                names = ", ".join(sorted(t.value for t in allowed))
                raise ValueError(f"{p.transform}({p.column}) needs a column of type {names}; "
                                 f"{p.column!r} is {col_type.value}")
            if p.transform in ("bucket", "truncate"):
                if p.width is None or p.width <= 0:
                    raise ValueError(f"{p.transform}({p.column}) needs a positive width")
            elif p.width is not None:
                raise ValueError(f"{p.transform}({p.column}) takes no width")

        for name in self.sort:
            if name not in types:
                raise ValueError(f"sort column {name!r} is not a column of this table")

        for c in self.columns:
            if c.type == ColumnType.GEOMETRY and c.crs is None:
                raise ValueError(f"geometry column {c.name!r} needs a crs (EPSG code)")
            if c.type != ColumnType.GEOMETRY and c.crs is not None:
                raise ValueError(f"column {c.name!r} has a crs but is not a geometry column")
        return self


class IcebergStorage(Strict):
    """Tables: their schemas. Where each table is, is the data source's (DataSource.tables)."""
    driver: Literal["iceberg"]
    tables: dict[str, TableSpec]


PLAIN_KEY = re.compile(r"[A-Za-z0-9._/-]+")   # no {{ }} (Argo expands them in keys), no spaces or escapes
PLATFORM_PREFIX = "platform/"           # platform/<id>/<version>/...: the platform's data (tool-authors)
USERS_PREFIX = "users/"                 # users/<sub>/...: one user's runs/ and data/
UPLOADS_PREFIX = "uploads/"             # uploads/<sub>/<upload id>/...: uploads in progress, which expire


def k8s_name(name: str) -> str:
    """A parameter or step name as Kubernetes and the artifact keys spell it (my_out: my-out): an output's folder in
    a run's keys, and its Argo artifact name."""
    return name.replace("_", "-")


def plain_key_parts(key: str) -> list[str] | None:
    """The parts of `key` if it is a plain key (A-Z a-z 0-9 . _ / -) with no empty, `.` or `..` part; a
    trailing "/" (a folder) is allowed. None otherwise."""
    parts = key.removesuffix("/").split("/")
    if not PLAIN_KEY.fullmatch(key) or any(part in ("", ".", "..") for part in parts):
        return None
    return parts


def hosted_key(key: str | None) -> str | None:
    """`key` if it is a plain key where hosted data may live: platform/<ns>/<name>/<version>/<something> or
    users/<sub>/data/<ns>/<name>/<version>/<something> (sealed uploads) or users/<sub>/runs/<job>/<step>/
    <something> (a job's output). Never uploads/ (an upload in progress) or anywhere else. Which
    id, version and user it must name is the data source's check (DataSource) and the registry's (whose `sub`)."""
    if key is None:
        return None
    parts = plain_key_parts(key)
    shape = ("platform/<ns>/<name>/<version>/…, users/<sub>/data/<ns>/<name>/<version>/… or "
             "users/<sub>/runs/<job>/<step>/… (A-Z a-z 0-9 . _ / - only, no empty, . or .. part)")
    if parts is None:
        raise ValueError(f"location {key!r}: a plain key under {shape}")
    if parts[0] == PLATFORM_PREFIX.rstrip("/") and len(parts) >= 5:
        return key
    if parts[0] == USERS_PREFIX.rstrip("/") and (
            parts[2:3] == ["data"] and len(parts) >= 7 or parts[2:3] == ["runs"] and len(parts) >= 6):
        return key
    raise ValueError(f"location {key!r}: under {shape}")


class StacStorage(Strict):
    """Files in our bucket (or a job's output files): how every copy of this datatype is stored."""
    driver: Literal["stac"]
    format: Literal["cog", "zarr", "geoparquet", "parquet", "netcdf", "pmtiles", "flatgeobuf", "gpkg", "csv", "other"]
    extensions: list[str] = []            # STAC extensions, e.g. raster, projection, datacube
    # How a job's outputs of this datatype are stored: as files ("none": each file its own object, so STAC,
    # maps and readers reach them), or packed into one .tgz ("tgz": working data nobody browses). Files
    # keep no empty directories, file modes or symlinks: a working folder that needs them is "tgz". With
    # "none", a tool must write what its parameter says (a file for `file`, a directory for `directory`): a
    # directory written to a `file` parameter is stored under a key artifact GC won't clear.
    archive: Literal["none", "tgz"] = "none"
    item_from: str | None = "manifest.json"   # per-file metadata the producing tool writes
    properties: dict[str, str] = {}       # STAC property -> manifest / run field


URL_SYNTAX = re.compile(r"[{}$\s\x00-\x1f\x7f-\x9f]")   # Argo's {{ }}, Kubernetes' $(VAR), spaces, controls


def plain_url(url: str) -> str:
    """`url` if a command line can carry it as is: a tool gets an external URL in its args or env, where
    Argo expands {{...}} and Kubernetes $(VAR). Percent-encode such characters instead."""
    if URL_SYNTAX.search(url):
        raise ValueError("the URL may not hold {, }, $, spaces or control characters (percent-encode them)")
    return url


INTERNAL_SUFFIXES = (".local", ".internal", ".cluster.local", ".svc", ".lan", ".home.arpa")


def public_host(url: str) -> str:
    """`url`, if its host could be a public one: refuses a URL without a host, localhost names, and IP
    literals that are loopback, private, link-local (e.g. 169.254.169.254, cloud metadata), reserved,
    multicast or unspecified. A first line of defense only: a public name can still resolve to an
    internal address, so whatever fetches the URL must check the address it connects to."""
    host = (urlsplit(url).hostname or "").rstrip(".")     # a.svc.cluster.local. is a.svc.cluster.local
    if not host:
        raise ValueError("the URL needs a host")
    if host == "localhost" or host.endswith(".localhost"):
        raise ValueError(f"{host} is not a public host")
    # https: names a cluster or a LAN resolves (minio, *.svc.cluster.local, *.internal) aren't public.
    # s3:// names a bucket here, often one label (noaa-nwm-retrospective-3-0-pds): no rule for it.
    if url.startswith("https://") and ("." not in host or host.endswith(INTERNAL_SUFFIXES)):
        raise ValueError(f"{host} is not a public host name")
    try:
        address = ipaddress.ip_address(host)
    except ValueError:
        # Not an IP in standard form. Refuse the numeric shorthands many clients still connect to
        # (2130706433, 0x7f.1, 127.1 are all 127.0.0.1): a DNS name's last label is never numeric.
        if re.fullmatch(r"\d+|0x[0-9a-f]*", host.rsplit(".", 1)[-1]):
            raise ValueError(f"{host} is a numeric host; use a name or a standard public IP") from None
        return url
    if not address.is_global or address.is_multicast:
        raise ValueError(f"{host} is not a public address")
    return url


class ExternalStorage(Strict):
    """Someone else's public data, read in place by the tool from the data source's `url`."""
    driver: Literal["external"]
    format: Literal["zarr", "netcdf", "parquet", "cog", "pmtiles", "flatgeobuf", "gpkg", "csv", "api", "other"]
    access: Literal["anonymous"] = "anonymous"              # v1: no stored credentials


Storage = Annotated[Union[IcebergStorage, StacStorage, ExternalStorage], Field(discriminator="driver")]
ExternalUrl = Annotated[str, Field(pattern=r"^(s3|https)://", max_length=2048), AfterValidator(plain_url),
                        AfterValidator(public_host)]
TableName = Annotated[str, Field(pattern=r"^[A-Za-z0-9_][A-Za-z0-9_.\-]*$", max_length=255)]


class Holds(Strict):
    """The one name a datatype's file or directory has wherever a tool reads it, for data whose own files name it
    (an NGIAB run folder's config/<folder>_subset.gpkg): moved under another name, it no longer reads."""
    kind: Literal["file", "directory"]
    name: TableName                        # one path segment: no '/', no '..'


class DataType(EntryBase):
    """The shape of some data: what every copy looks like and how it is stored. Tool parameters name datatypes
    (Parameter.data, Parameter.formats), so one tool runs on any copy. A datatype has no bytes; its copies are data
    sources (DataSource.type) and the outputs of runs."""
    kind: Literal["datatype"] = "datatype"
    storage: Storage
    # the name its copies have in a tool's workdir; registry.check holds tool ports to it (holds_problems). Like
    # `pattern`, the latest version's is the one checked (datatype_holds)
    holds: Holds | None = None
    # a regex a pipeline input's value must match when it, or a tool parameter it feeds, carries this datatype
    # (the whole s3:// URL), and a data source of this version must match (its url, or its location key, which has
    # no bucket): say how the path ends, '.+\\.gpkg'. Step links aren't checked.
    # Parameters name a datatype by id, so its newest version's pattern is the one checked (datatype_patterns)
    pattern: str | None = None
    # a file of this datatype holds one JSON value of this schema: a config of that schema can feed a file parameter
    # that carries it (written into the step as that file, as a config parameter's is). Like `pattern`, the newest
    # version's is the one used (datatype_schemas)
    config_schema: EntryRef | None = None

    @model_validator(mode="after")
    def check_pattern(self) -> DataType:
        if self.pattern is not None and (problem := pattern_problem(self.pattern)):
            raise ValueError(f"datatype {self.id}: {problem}")
        return self


class Extent(Strict):
    """Where and when data is, for data whose bytes don't say (external data, an upload without a manifest):
    WGS84 lon/lat, west <= east and south <= north; the period is both ends or neither."""
    bbox: tuple[float, float, float, float] | None = None
    start_datetime: AwareDatetime | None = None
    end_datetime: AwareDatetime | None = None

    @model_validator(mode="after")
    def check_extent(self) -> Extent:
        if self.bbox is not None:
            west, south, east, north = self.bbox
            if not (-180 <= west <= east <= 180 and -90 <= south <= north <= 90):
                raise ValueError(f"bbox {list(self.bbox)}: WGS84 [west, south, east, north], west <= east, "
                                 "south <= north")
        if (self.start_datetime is None) != (self.end_datetime is None):
            raise ValueError("start_datetime and end_datetime go together")
        if self.start_datetime is not None and self.start_datetime > self.end_datetime:
            raise ValueError("start_datetime is after end_datetime")
        return self


JobName = Annotated[str, Field(pattern=r"^[a-z0-9](?:[-a-z0-9]{0,61}[a-z0-9])?$")]   # a workflow (DNS) name


MEMO_KEY = re.compile(r"[0-9a-f]{64}")             # a memo key: a sha256 (adapters/argo.py step_keys)


MAX_CONFIGS_USED = 64                  # distinct configs one run may use: what a produced_by names


class ProducedBy(Strict):
    """The job step that wrote a data source's bytes, or the file a config's value was read from. Set by the
    service that ran the job, never by a client (the registry takes it only from hydrowf-ogc). `key` is the
    step's memo key, when it has one (a data source's only: memoization trusts it, a config has none). `configs`
    are the configs the whole run used, in steps run or reused (hydrowf/configs), not only this step's or those
    before it: for a data source, what the catalog says was made with a config."""
    job: JobName
    pipeline: EntryRef
    step: Annotated[str, Field(pattern=r"^[a-z][a-z0-9-]*$", max_length=40)]   # a StepName
    output: Annotated[str, Field(pattern=r"^[a-z_][a-z0-9_]*$")]               # the tool's output parameter
    key: Annotated[str, Field(pattern=rf"^{MEMO_KEY.pattern}$")] | None = None   # sha256
    configs: Annotated[list[EntryRef], Field(min_length=1, max_length=MAX_CONFIGS_USED)] | None = None   # None: none


class DataSource(EntryBase):
    """One copy of a datatype (`type`), at one place: exactly one of `location` (our bucket), `url` (someone
    else's public URL) or `tables` (Iceberg). Which one must match the datatype's driver: a check across
    entries (registry.check), since it needs the datatype."""
    kind: Literal["data"] = "data"
    type: EntryRef                         # the datatype this is a copy of
    location: Annotated[str | None, Field(max_length=1024), AfterValidator(hosted_key)] = None
    url: ExternalUrl | None = None
    tables: Annotated[dict[TableName, TableName], Field(max_length=64)] | None = None   # table -> where it is
    extent: Extent | None = None
    produced_by: ProducedBy | None = None

    @model_validator(mode="after")
    def check_data(self) -> DataSource:
        places = [name for name in ("location", "url", "tables") if getattr(self, name) is not None]
        if len(places) != 1:
            raise ValueError(f"data {self.id}: exactly one of location, url or tables "
                             f"({', '.join(places) or 'none'} given)")
        if self.type.id == self.id:
            raise ValueError(f"data {self.id}: its type is a datatype, not itself")
        if self.location is not None:
            self._check_location(self.location.removesuffix("/").split("/"))
        elif self.produced_by is not None:
            raise ValueError(f"data {self.id}: produced_by goes with a job's output location")
        return self

    def _check_location(self, parts: list[str]) -> None:
        """The location names this entry (platform/<ns>/<name>/<version>/, users/<sub>/data/<ns>/<name>/
        <version>/) or the job step `produced_by` names (users/<sub>/runs/<job>/<step>/<output>)."""
        own = [namespace_of(self.id), name_of(self.id), self.version]
        if parts[0] == "platform" and parts[1:4] != own:
            raise ValueError(f"location {self.location!r}: platform data lives under "
                             f"platform/{self.id}/{self.version}/")
        if parts[0] == "users" and parts[2] == "data" and parts[3:6] != own:
            raise ValueError(f"location {self.location!r}: uploaded data lives under "
                             f"users/<sub>/data/{self.id}/{self.version}/")
        produced = self.produced_by
        if parts[0] == "users" and parts[2] == "runs":
            if produced and (parts[3] != produced.job or parts[4] != produced.step
                             or parts[5] != k8s_name(produced.output)):
                raise ValueError(f"location {self.location!r}: produced_by names job {produced.job}, step "
                                 f"{produced.step}, output {produced.output}, so the location is under "
                                 f"users/<sub>/runs/{produced.job}/{produced.step}/{k8s_name(produced.output)}/")
        elif produced:
            raise ValueError(f"data {self.id}: produced_by goes with a job's output location "
                             "(users/<sub>/runs/<job>/<step>/<output>)")


# ------------------------------------------------------------------ tools

SCALAR_TYPES = ("string", "int", "float", "boolean", "enum")
DATA_TYPES = ("file", "directory", "dataset")
Scalar = Union[str, int, float, bool]
# what an input may hold: a scalar, or a list of them for a `many` parameter
ParamValue = Union[Scalar, list[Scalar]]
MAX_ITEMS = 32                            # a `many` parameter's values: 1 to MAX_ITEMS items
# A value (typed at run time, a default, a step's constant) may not hold what a later stage reads as its own
# syntax: Argo's {{...}} (expanded, and expanded again, in args, env, paths and keys; there is no escape) and
# Kubernetes' $(VAR), nor control characters (newlines in args). Single characters, not sequences: a value is
# joined to tool text, which could complete them.
TEMPLATE_SYNTAX = re.compile(r"[{}$\x00-\x1f]")
MAX_SCHEMAS = 8                           # the schema versions one config parameter accepts
LIST_TYPES = ("string", "enum", "int", "float")   # the types a `many` parameter may have

# Python types a constant may have for each scalar parameter type (bool is an int in Python: keep it apart).
VALUE_TYPES = {"string": (str,), "enum": (str,), "int": (int,), "float": (int, float), "boolean": (bool,)}


def published_value_problem(value: object) -> str | None:
    """Why a value published in an entry (a default, a step's constant) can't reach a run, or None. It goes into
    a step's args as written, where Argo evaluates {{...}}, and a run's record is JSON, which has no NaN."""
    for item in value if isinstance(value, list) else [value]:
        if isinstance(item, float) and not math.isfinite(item):
            return "is not a finite number"
        if isinstance(item, str) and TEMPLATE_SYNTAX.search(item):
            return "can't hold {, }, $ or control characters (Argo and Kubernetes would read them as templates)"
    return None


@lru_cache(maxsize=256)
def whole_match(pattern: str) -> TypeAdapter:
    """pydantic's check that a string matches all of `pattern`. pydantic runs patterns on Rust's regex
    engine, in time linear in the value, and searches: hence the anchors (also the OGC schema's form).
    SchemaError when Rust's engine can't take the pattern (lookarounds, backreferences, \\Z)."""
    return TypeAdapter(Annotated[str, Field(pattern=anchored(pattern))])


OTHER_GROUP = re.compile(r"(?<!\\)\(\?(?!:)")   # (?P<n>, (?i), (?=: everything but (?:


def pattern_problem(pattern: str) -> str | None:
    """Why `pattern` can't be a registry pattern, or None: it is also the OGC schema's pattern, so the only (? group
    is (?:...), and pydantic's regex engine (Rust) must take it (no lookarounds, backreferences or \\Z)."""
    if OTHER_GROUP.search(pattern):
        return f"pattern {pattern!r}: the only (? group is (?:...), as JSON Schema clients read it"
    try:
        TypeAdapter(Annotated[str, Field(pattern=pattern)])   # alone: a)|(b would hide in the anchors
        whole_match(pattern)
    except SchemaError as err:
        return f"pattern {pattern!r} is not one pydantic's regex engine takes: {str(err).splitlines()[-1].strip()}"
    return None


def anchored(pattern: str) -> str:
    return f"^(?:{pattern})$"


def value_problem(param_type: str, symbols: list[str], value: Scalar, pattern: str | None = None) -> str | None:
    """Why `value` can't be a value of a parameter of `param_type`, or None if it can. `pattern` must match
    the whole of a string value."""
    allowed = VALUE_TYPES.get(param_type)
    if allowed is None:
        return f"a {param_type} parameter can't take a constant"
    if isinstance(value, bool) and bool not in allowed:
        return f"{value!r} is a boolean, the parameter is {param_type}"
    if not isinstance(value, allowed):
        return f"{value!r} is not a {param_type}"
    if param_type == "enum" and value not in symbols:
        return f"{value!r} is not one of {symbols}"
    if pattern is not None:
        if not value.isascii():           # Rust's \d also takes other scripts' digits
            return f"{value!r} does not match {pattern}"
        try:
            whole_match(pattern).validate_python(value)
        except ValidationError:
            return f"{value!r} does not match {pattern}"
    return None


def param_value_problem(param: Parameter, value: ParamValue) -> str | None:
    """Why `value` can't be a value of `param`, or None: for a `many` parameter, 1 to MAX_ITEMS items, each one
    value_problem takes; otherwise value_problem itself."""
    if not param.many:
        if isinstance(value, list):
            return f"{value!r} is a list, the parameter takes one {param.type}"
        return value_problem(param.type, param.symbols, value, param.pattern)
    if not isinstance(value, list):
        return f"{value!r} is not a list of {param.type}"
    if not 1 <= len(value) <= MAX_ITEMS:
        return f"a list of {len(value)} items: it takes 1 to {MAX_ITEMS}"
    for item in value:
        if problem := value_problem(param.type, param.symbols, item, param.pattern):
            return f"item {problem}"
    return None


def _container_path(absolute: bool):
    """Paths inside the container: relative ones sit under the tool's workdir. Never "..", so a
    staged input can't land outside it (pydantic's regex engine has no look-ahead, hence a function)."""
    def check(path: str) -> str:
        if not path or path.startswith("/") != absolute:
            raise ValueError(f"{path!r}: must be {'an absolute' if absolute else 'a relative'} path")
        if ".." in path.split("/"):
            raise ValueError(f"{path!r}: '..' is not allowed")
        return path
    return AfterValidator(check)


RelPath = Annotated[str, _container_path(absolute=False)]
AbsPath = Annotated[str, _container_path(absolute=True)]

PLACEHOLDER = re.compile(r"\{([a-z_][a-z0-9_]*)\}")
# Placeholders the runtime fills, next to the input names. {run} is this run's id as the runtime
# names it (Argo: the workflow name). It is only known when the run starts, so it can be used in
# args and env, not in paths (which are fixed before the run has a name).
RUNTIME_NAMES = ("workdir", "cpu", "run")


def word(value: Scalar) -> str:
    """A scalar as a command-line word: booleans as true/false, 4.0 as 4."""
    if isinstance(value, list):     # Tool's checks keep lists to whole args words (words): never str() one
        raise TypeError(f"{value!r}: a list is not one word")
    if isinstance(value, bool):
        return str(value).lower()
    if isinstance(value, float) and value.is_integer():
        return str(int(value))
    return str(value)


def fill(text: str, values: dict[str, Scalar]) -> str:
    """Replace each {name} in `text` with values[name] (booleans as true/false, 4.0 as 4)."""
    return PLACEHOLDER.sub(lambda match: word(values[match.group(1)]), text)


class Parameter(Strict):
    """An input or output of a tool or pipeline.

    file/directory: bytes the runtime moves through S3 (Argo artifacts); `path` says where they sit
    under the tool's workdir (inputs default to inputs/<name>; outputs must say).
    dataset: a reference to a stored dataset (Iceberg table, STAC collection, external URL) that
    the tool reads in place; nothing is copied.
    """
    name: Annotated[str, Field(pattern=r"^[a-z_][a-z0-9_]*$")]
    type: Literal["string", "int", "float", "boolean", "enum", "file", "directory", "dataset", "config"]
    data: EntryId | None = None            # file/directory/dataset: the datatype this parameter carries
    # config: the schema versions it accepts (pinned, 1 to MAX_SCHEMAS), and how the file the tool reads is
    # written (None: json). The tool reads the config as a file at `path` (default inputs/<name>.json or .yaml).
    schemas: Annotated[list[EntryRef], Field(max_length=MAX_SCHEMAS)] = []
    file_format: Literal["json", "yaml"] | None = None
    # file/directory outputs that can be written in several formats: the datatypes, the first is the
    # default. Instead of `data`. A pipeline step picks one (Step.formats); the tool reads the choice
    # from {<name>_format}.
    formats: Annotated[list[EntryId], Field(max_length=32)] = []
    symbols: list[str] = []               # enum only
    # string, file, directory, dataset: a regex the whole (ASCII) value must match (for file/directory/dataset,
    # the whole s3:// URL: '.+\\.gpkg'), run by pydantic on Rust's regex engine (pattern_problem)
    pattern: str | None = None
    optional: bool = False
    default: ParamValue | None = None         # scalars: used when a step leaves the input unconnected
    # string/enum/int/float: the value is a list of 1 to MAX_ITEMS of them, each checked like one value; in
    # args only as a whole word ("{models}"), which becomes one word per item. (Not `list`: it would shadow
    # the builtin in this class's postponed annotations.) A pipeline's config input: the run's branches, one per
    # config (Step.for_each, argo.fan_out).
    many: bool = False
    path: RelPath | None = None           # file/directory/config: may use {input} placeholders
    # pipeline inputs: when a run leaves this (single string) input unset, it is named after the config chosen
    # for the config input named here (argo.config_label); a given value wins, `default` is the fallback
    default_from: str | None = None
    description: str = ""

    @property
    def choices(self) -> list[str]:
        """The datatypes this parameter can carry: its formats, or its one `data` (none for scalars)."""
        return list(self.formats) or ([self.data] if self.data else [])

    @model_validator(mode="after")
    def check_param(self) -> Parameter:
        if self.formats:
            if self.type not in ("file", "directory"):
                raise ValueError(f"parameter {self.name}: only file/directory parameters list `formats`")
            if self.data:
                raise ValueError(f"parameter {self.name}: `formats` replaces `data`; give one or the other")
            if len(self.formats) < 2 or len(set(self.formats)) != len(self.formats):
                raise ValueError(f"parameter {self.name}: `formats` lists at least two different datatypes "
                                 "(one format is `data`)")
            names = [name_of(f) for f in self.formats]
            if len(set(names)) != len(names):     # the tool is told a format's name: {<output>_format}
                raise ValueError(f"parameter {self.name}: `formats` names two datatypes of one name "
                                 f"({', '.join(self.formats)}): the tool is told the name only")
        if self.type in DATA_TYPES and not self.choices:
            raise ValueError(f"parameter {self.name}: a {self.type} parameter needs `data` (a datatype id; "
                             "for outputs, or `formats`)")
        if self.type not in DATA_TYPES and self.data:
            raise ValueError(f"parameter {self.name}: only file/directory/dataset parameters carry `data`")
        if self.many and self.type not in (*LIST_TYPES, "config"):
            raise ValueError(f"parameter {self.name}: only {', '.join(LIST_TYPES)} parameters take `many` (and a "
                             "pipeline's config input)")
        if (self.type == "enum") != bool(self.symbols):
            raise ValueError(f"parameter {self.name}: `symbols` goes with type enum, and only with it")
        if self.path is not None and self.type not in ("file", "directory", "config"):
            raise ValueError(f"parameter {self.name}: only file/directory/config parameters have a `path`")
        self._check_config()
        if self.default_from is not None and (self.type != "string" or self.many):
            raise ValueError(f"parameter {self.name}: only a single string parameter takes `default_from`")
        if self.pattern is not None:
            if self.type not in ("string", *DATA_TYPES):
                raise ValueError(f"parameter {self.name}: only string, file, directory and dataset parameters "
                                 "have a `pattern`")
            if problem := pattern_problem(self.pattern):
                raise ValueError(f"parameter {self.name}: {problem}")
        if self.default is not None:
            problem = param_value_problem(self, self.default) or published_value_problem(self.default)
            if problem:
                raise ValueError(f"parameter {self.name}: default {problem}")
        return self

    def _check_config(self) -> None:
        """A config parameter lists the schema versions it accepts and nothing a value-carrying parameter has."""
        if self.type != "config":
            if self.schemas or self.file_format is not None:
                raise ValueError(f"parameter {self.name}: only config parameters have `schemas` and `file_format`")
            return
        if not self.schemas:
            raise ValueError(f"parameter {self.name}: a config parameter lists the schema versions it accepts "
                             "(`schemas`)")
        if len({ref.key() for ref in self.schemas}) != len(self.schemas):
            raise ValueError(f"parameter {self.name}: `schemas` lists a schema version twice")
        given = [name for name in ("data", "formats", "symbols", "pattern", "default")
                 if getattr(self, name) not in (None, [], False)]
        if given:
            raise ValueError(f"parameter {self.name}: a config parameter has no {', '.join(given)}")


class ArgGroup(Strict):
    """Words added only when input `when` is set (not missing, not None, not false)."""
    when: str
    args: Annotated[list[str], Field(min_length=1)]


class Tool(EntryBase):
    """A container tool. The runtime stages file/directory inputs at their paths under `workdir`,
    writes `files`, runs `command` (or the image's ENTRYPOINT) with `argv(...)`, then collects
    file/directory outputs from their paths."""
    kind: Literal["tool"] = "tool"
    # pinned: a tag or digest; a registry may have a port (localhost:5001/name), which is no tag
    image: Annotated[str, Field(pattern=r"^(?:[A-Za-z0-9.\-]+:[0-9]{1,5}/)?[^:@\s]+(:[\w.\-]+|@sha256:[0-9a-f]{64})$")]
    command: list[str] | None = None      # fixed words; None: the image's ENTRYPOINT
    args: list[Union[str, ArgGroup]] = []  # "{name}" is an input's value, {workdir}, {cpu} or {run}
    inputs: list[Parameter] = []
    outputs: list[Parameter] = []
    workdir: AbsPath = "/work"            # also where relative paths start
    env: dict[str, str] = {}              # values may use placeholders
    files: dict[RelPath, str] = {}        # extra files under workdir (path -> content), e.g. markers
    network: bool = False                 # the tool reads from the internet (public buckets, APIs)
    # its author's word that the same inputs give the same bytes (no randomness, no live data): a step's
    # kept and published outputs are then reused by later runs with the same memo key (step_keys)
    memoizable: bool = False
    cpu: float = 1
    ram_mb: int = 1024
    runs_on: list[Literal["argo", "hpc"]] = ["argo", "hpc"]

    @model_validator(mode="after")
    def check_tool(self) -> Tool:
        for side, params in (("input", self.inputs), ("output", self.outputs)):
            names = [p.name for p in params]
            if len(names) != len(set(names)):
                raise ValueError(f"{side} names must be unique")
        inputs = {p.name: p for p in self.inputs}
        for name in RUNTIME_NAMES:
            if name in inputs:
                raise ValueError(f"input {name!r}: the name is reserved for the runtime")
        for param in [*self.inputs, *self.outputs]:
            if param.default_from is not None:      # a run's choice: a tool's inputs are filled by its pipeline
                raise ValueError(f"parameter {param.name}: only pipeline inputs take `default_from`")
        for param in self.outputs:
            if param.type == "config":
                raise ValueError(f"output {param.name}: only inputs are config parameters")
            if param.pattern is not None:          # a value is checked when it's given: an output never is
                raise ValueError(f"output {param.name}: only inputs have a `pattern`")
            if param.many:
                raise ValueError(f"output {param.name}: only inputs take `many`")
        for param in self.inputs:
            if param.formats:
                raise ValueError(f"input {param.name}: only outputs list `formats`; an input takes one `data`")
            if param.type == "config" and param.many:       # a pipeline runs its step once per config instead
                raise ValueError(f"input {param.name}: a tool takes one config; only a pipeline's config input "
                                 "takes `many` (a step with `for_each` runs once per config)")
        choices = {format_name(p.name): p for p in self.outputs if p.formats}   # {<output>_format}
        for name in choices:
            if name in inputs:
                raise ValueError(f"input {name!r}: the name is reserved for the format of output "
                                 f"{choices[name].name!r}")
        for param in self.outputs:
            if param.type in ("file", "directory") and param.path is None:
                raise ValueError(f"output {param.name}: a {param.type} output needs a `path`")
        for word in self.command or []:
            if PLACEHOLDER.search(word):
                raise ValueError(f"command {word!r}: placeholders go in `args`, not `command`")

        used: set[str] = set()

        def check(text: str, where: str, group: str | None = None, in_path: bool = False,
                  always: bool = False) -> None:
            for name in PLACEHOLDER.findall(text):
                if name == "run" and in_path:
                    raise ValueError(f"{where} {text!r}: {{run}} is only known when the run starts; "
                                     "use it in args or env, not in paths")
                if name == "run" and self.memoizable:
                    raise ValueError(f"{where} {text!r}: a memoizable tool doesn't take {{run}}: it differs "
                                     "every run, so the same inputs wouldn't give the same bytes")
                if name in RUNTIME_NAMES:
                    continue
                if name in choices:
                    if in_path:
                        raise ValueError(f"{where} {text!r}: {{{name}}} is chosen by the pipeline; "
                                         "use it in args or env, not in paths")
                    if always:              # an ArgGroup may be left out: the tool would never hear it
                        used.add(name)
                    continue
                param = inputs.get(name)
                if param is None:
                    raise ValueError(f"{where} {text!r}: {{{name}}} is not an input")
                if param.many and (where != "args" or text != f"{{{name}}}"):
                    raise ValueError(f"{where} {text!r}: {{{name}}} is a list (many): it becomes one word per "
                                     "item, so it goes in args as a whole word")
                if param.optional and param.default is None and name != group:
                    raise ValueError(f"{where} {text!r}: {{{name}}} is optional; "
                                     f"put it in a group with when: {name}")

        for arg in self.args:
            if isinstance(arg, ArgGroup):
                if arg.when not in inputs:
                    raise ValueError(f"args group: when {arg.when!r} is not an input")
                for word in arg.args:
                    check(word, "args", group=arg.when)
            else:
                check(arg, "args", always=True)
        for key, value in self.env.items():
            check(value, f"env {key}", always=True)
        for param in self.inputs + self.outputs:
            if param.path:
                check(param.path, f"{param.name} path", in_path=True)
        for path, content in self.files.items():
            check(path, "files", in_path=True)
            if found := next((text for text in REWRITTEN if text in content), None):
                raise ValueError(f"files {path}: holds {found!r}, which {REWRITTEN[found]}, so the tool would read "
                                 "something else; write it another way, e.g. split the string in two")
        if unused := sorted(choices.keys() - used):
            raise ValueError(f"outputs with formats must tell the tool which one to write: pass "
                             f"{', '.join(f'{{{name}}}' for name in unused)} in args (not only in a group) or env")
        return self

    def argv(self, values: dict[str, ParamValue | None]) -> list[str]:
        """The container's arguments for one run.

        `values` has every input name (defaults already applied; unset optional inputs as None;
        file/directory inputs as their absolute paths) plus "workdir", "cpu", "run" and, for each
        output with formats, "<output>_format". Plain words are
        filled with `fill`; an ArgGroup's words are added (filled) only when values[group.when]
        is neither None nor False.
        """
        argv: list[str] = []
        for arg in self.args:
            if isinstance(arg, ArgGroup):
                if values.get(arg.when) not in (None, False):     # `is not`: 0 and "" still count as set
                    argv += [w for text in arg.args for w in words(text, values)]
            else:
                argv += words(arg, values)
        return argv


def words(text: str, values: dict[str, ParamValue | None]) -> list[str]:
    """The argv words one word of `args` becomes: `fill` makes it one word; a whole-word placeholder of a `many`
    input ("{models}", whose value is a list) becomes one word per item, each written as `word` writes it.
    (Tool's checks allow a list placeholder only as a whole word, so a list never meets `fill`.)"""
    whole = PLACEHOLDER.fullmatch(text)
    if whole and isinstance(value := values.get(whole.group(1)), list):
        return [word(item) for item in value]
    return [fill(text, values)]


# What Argo or Kubernetes rewrites in a step template's text, a tool's `files` included (they are written into
# the template as they are; a config's file escapes them instead, argo.config_file): Argo evaluates {{...}}, and
# the env var Argo hands the template over in expands $(VAR) and turns $$ into $ (checked on kind, Argo v4.1.6).
REWRITTEN = {"{{": "Argo fills in as a template", "$(": "Kubernetes expands as a variable",
             "$$": "Kubernetes turns into $"}


# ------------------------------------------------------------------ schemas and configs (design configs.md)

MAX_SCHEMA_BYTES = 64 * 1024              # a schema's json_schema, as JSON
MAX_CONFIG_BYTES = 256 * 1024             # a config's value, as JSON: the runtime writes it into the run's workflow
MAX_JSON_DEPTH = 32
MAX_SCHEMA_PATTERNS = 64                  # under searching's cache, so validating never rebuilds a pattern
# the work one validation may do, in steps (_counted): a schema and a value, each bounded, can still multiply
# ($ref fan-out, anyOf under additionalProperties, a long `required` on every item of a long list)
MAX_STEPS = 200_000
MAX_CONFIG_PROBLEMS = 20                  # a config's problems listed, then "and N more"
MAX_MESSAGE = 200                         # characters of one problem (jsonschema repeats the whole value)
DRAFT_2020_12 = "https://json-schema.org/draft/2020-12/schema"
# keywords a schema may not use, and why (design configs.md 2.1)
REFUSED_KEYWORDS = {
    "$id": "a schema's $refs point into its own $defs", "$anchor": "a schema's $refs point into its own $defs",
    "$dynamicRef": "a schema's $refs point into its own $defs",
    "$dynamicAnchor": "a schema's $refs point into its own $defs",
    "patternProperties": "jsonschema matches its keys with Python's re; use propertyNames with a pattern",
    "unevaluatedProperties": "jsonschema walks the schema again for it, outside the step budget",
    "unevaluatedItems": "jsonschema walks the schema again for it, outside the step budget",
    "uniqueItems": "it compares every item with every other",
    # earlier drafts' keywords: 2020-12 doesn't apply them, so nothing is checked inside them
    "dependencies": "a draft-07 keyword: use dependentRequired or dependentSchemas",
    "definitions": "a draft-07 keyword: use $defs", "$recursiveRef": "a 2019-09 keyword",
    "$recursiveAnchor": "a 2019-09 keyword",
}
MAX_TYPES = 7                             # JSON Schema's types; the meta-schema compares a `type` list's items pairwise
MAX_REF_CHAIN = 32                        # $defs reached through $defs: each one is stack frames in jsonschema
INSTANCE_LOOPS = ("additionalProperties", "contains", "items", "propertyNames")   # keywords that loop over the value
DEEP_VALUES = ("const", "enum")           # keywords that compare their whole value with the config's
DEF_REF = re.compile(r"#/\$defs/([A-Za-z0-9_.-]{1,64})")
# 2020-12's applicators: where a schema holds schemas (not data, as in const, enum, default or examples)
SUBSCHEMA = ("additionalProperties", "contains", "contentSchema", "else", "if", "items", "not", "propertyNames",
             "then")
SUBSCHEMA_MAPS = ("$defs", "dependentSchemas", "properties")
SUBSCHEMA_LISTS = ("allOf", "anyOf", "oneOf", "prefixItems")


def json_depth(value: object) -> int:
    """How many levels deep `value` (parsed JSON) is: a scalar is 1, {"a": 1} is 2. Stops counting past
    MAX_JSON_DEPTH (without recursion, so a deeply nested value can't exhaust the stack)."""
    deepest, stack = 0, [(value, 1)]
    while stack and deepest <= MAX_JSON_DEPTH:
        item, level = stack.pop()
        deepest = max(deepest, level)
        children = item.values() if isinstance(item, dict) else item if isinstance(item, list) else ()
        stack.extend((child, level + 1) for child in children)
    return deepest


def json_problem(value: object, limit: int) -> str | None:
    """Why `value` (parsed JSON) is too big to store: more than MAX_JSON_DEPTH levels, or `limit` bytes as JSON."""
    if json_depth(value) > MAX_JSON_DEPTH:            # first: json.dumps recurses
        return f"more than {MAX_JSON_DEPTH} levels deep"
    size = len(json.dumps(value, separators=(",", ":"), ensure_ascii=False).encode())
    if size > limit:
        return f"{size} bytes as JSON: at most {limit}"
    try:
        json.dumps(value, allow_nan=False)           # NaN and Infinity: strict parsers and jsonb refuse them
    except ValueError:
        return "not JSON: it holds NaN or Infinity"
    return None


def reason(err: jsonschema.ValidationError) -> str:
    """jsonschema's message, with "it" for the value when the message starts with the whole value and wouldn't
    fit ({...} has too many properties): the cut would keep the value and lose the reason."""
    shown = repr(err.instance)
    if len(err.message) > MAX_MESSAGE and err.message.startswith(shown):
        return "it" + err.message[len(shown):]
    return err.message


def short(text: str) -> str:
    return text if len(text) <= MAX_MESSAGE else text[:MAX_MESSAGE - 1] + "…"


@lru_cache(maxsize=256)
def searching(pattern: str) -> TypeAdapter:
    """pydantic's check that a string contains a match of `pattern`: JSON Schema's `pattern` (unanchored), on
    Rust's regex engine, in time linear in the value."""
    return TypeAdapter(Annotated[str, Field(pattern=pattern)])


def _pattern(validator, pattern: str, instance: object, schema: dict):
    """JSON Schema's `pattern` keyword on Rust's engine, not Python's re (whose backtracking a crafted pattern and
    value can make take minutes). shortcut: Rust's \\d and \\w also take other scripts' digits and letters,
    where JSON Schema's are ASCII; upgrade if a schema's pattern must refuse them."""
    if validator.is_type(instance, "string"):
        try:
            searching(pattern).validate_python(instance)
        except ValidationError:
            yield jsonschema.ValidationError(short(f"{instance!r} does not match {pattern!r}"))


class TooManySteps(Exception):
    """A validation took more than MAX_STEPS keyword checks."""


_steps_left: ContextVar[int] = ContextVar("steps_left", default=MAX_STEPS)


def _charge(steps: int) -> None:
    left = _steps_left.get() - steps
    if left < 0:
        raise TooManySteps
    _steps_left.set(left)


def _size(item: object) -> int:
    return len(item) if isinstance(item, (dict, list)) else 0


def _nodes(item: object) -> int:
    """Every value inside `item`, at any depth, itself included (the walk costs what it charges)."""
    count, stack = 0, [item]
    while stack:
        node = stack.pop()
        count += 1
        stack.extend(node.values() if isinstance(node, dict) else node if isinstance(node, list) else ())
    return count


def _counted(keyword: str, check):
    """`check` (a jsonschema keyword function) charging the validation's MAX_STEPS for the work it does: one step,
    plus one per entry of the keyword's value (`required` and `properties` loop over it), or per value at any depth
    for const and enum (they compare it whole), plus one per entry of the config's part for the keywords that loop
    over it (INSTANCE_LOOPS), plus a step per 64 characters of a string a pattern scans, plus each error it yields,
    by the size of its message (jsonschema writes the whole instance into some)."""
    def counted(validator, value, instance, schema):
        cost = 1 + (_nodes(value) if keyword in DEEP_VALUES else _size(value))
        cost += _size(instance) if keyword in INSTANCE_LOOPS else 0
        cost += len(instance) // 64 if keyword == "pattern" and isinstance(instance, str) else 0
        _charge(cost)
        for error in check(validator, value, instance, schema) or ():
            _charge(1 + len(error.message) // 64)
            yield error
    return counted


# the validator configs are checked with: draft 2020-12, patterns on Rust's engine, every keyword charged against
# MAX_STEPS, `format` an annotation only (no format checker). Private: only config_problems sets the budget.
_CONFIG_VALIDATOR = jsonschema.validators.extend(jsonschema.Draft202012Validator, {
    keyword: _counted(keyword, check)
    for keyword, check in {**jsonschema.Draft202012Validator.VALIDATORS, "pattern": _pattern}.items()})


def schema_nodes(root: dict) -> list[dict]:
    """Every schema object in `root`, itself included, through the applicators only."""
    found, stack = [], [root]
    while stack:
        node = stack.pop()
        found.append(node)
        inner = [node[k] for k in SUBSCHEMA if k in node]
        inner += [s for k in SUBSCHEMA_MAPS if isinstance(node.get(k), dict) for s in node[k].values()]
        inner += [s for k in SUBSCHEMA_LISTS if isinstance(node.get(k), list) for s in node[k]]
        stack.extend(s for s in inner if isinstance(s, dict))      # true and false are schemas with nothing inside
    return found


def schema_problem(json_schema: dict) -> str | None:
    """Why `json_schema` can't be a registry schema (design configs.md 2.1), or None: a valid draft 2020-12 schema
    of a JSON object, none of REFUSED_KEYWORDS, every $ref "#/$defs/<name>" with no cycle among them, and at most
    MAX_SCHEMA_PATTERNS patterns, each a registry pattern (pattern_problem)."""
    if json_schema.get("$schema", DRAFT_2020_12) != DRAFT_2020_12:
        return f"$schema is {json_schema['$schema']!r}: schemas are JSON Schema draft 2020-12 ({DRAFT_2020_12})"
    if json_schema.get("type") != "object":
        return "the top level says type: object (every config is a JSON object)"
    for node in schema_nodes(json_schema):  # before the meta check, which these would make slow
        if refused := next((k for k in REFUSED_KEYWORDS if k in node), None):
            return f"{refused} is not allowed: {REFUSED_KEYWORDS[refused]}"
        if isinstance(node.get("type"), list) and len(node["type"]) > MAX_TYPES:
            return f"a type list names at most {MAX_TYPES} types"
    try:      # first: the walk below relies on each keyword's type. No format checker: it compiles patterns with
        # Python's re, which a crafted pattern overflows or recurses in; pattern_problem checks them on Rust's
        _CONFIG_VALIDATOR.check_schema(json_schema, format_checker=None)
    except jsonschema.SchemaError as err:
        where = "/".join(str(part) for part in err.absolute_path) or "the top level"
        return short(f"not a valid JSON Schema at {where}: {err.message}")
    defs = json_schema.get("$defs", {})
    patterns: set[str] = set()
    for node in schema_nodes(json_schema):
        if "$schema" in node and node is not json_schema:   # jsonschema would switch to its own validator there
            return "$schema goes at the top level only"
        if "$ref" in node and not ((m := DEF_REF.fullmatch(node["$ref"])) and m.group(1) in defs):
            return short(f"$ref {node['$ref']!r}: a $ref names one of the schema's $defs, #/$defs/<name>")
        if "pattern" in node:
            patterns.add(node["pattern"])
    if len(patterns) > MAX_SCHEMA_PATTERNS:             # before compiling any of them
        return f"{len(patterns)} patterns: at most {MAX_SCHEMA_PATTERNS}"
    for pattern in sorted(patterns):
        if problem := pattern_problem(pattern):        # a long pattern shortened, so the reason still shows
            shown = repr(pattern[:40] + "…") if len(pattern) > 40 else repr(pattern)
            return short(problem.replace(repr(pattern), shown))
    graph_refs = {name: {DEF_REF.fullmatch(n["$ref"]).group(1) for n in schema_nodes(body) if "$ref" in n}
                  for name, body in defs.items() if isinstance(body, dict)}
    graph = TopologicalSorter(graph_refs)
    try:
        order = list(graph.static_order())         # a def comes after the defs it refers to
    except CycleError as err:
        return f"$defs refer to each other in a cycle ({' -> '.join(err.args[1])}): a schema isn't recursive"
    chain: dict[str, int] = {}
    for name in order:
        chain[name] = 1 + max((chain[ref] for ref in graph_refs.get(name, ())), default=0)
        if chain[name] > MAX_REF_CHAIN:
            return f"$defs refer through more than {MAX_REF_CHAIN} levels ({name})"
    return graph_problem(json_schema)


# x-hydrowf-graph (design graph-hint.md): a schema says where its configs' nodes and edges are, for clients to draw.
# Never part of validation; checked here so a wrong hint fails the publish instead of showing nothing.
GRAPH_KEY = "x-hydrowf-graph"
# \Z, not $: jsonschema matches with Python's re, where $ also takes a trailing newline (GRAPH_HINT is never published)
_POINTER = {"type": "string", "pattern": r"^(/[A-Za-z0-9_.-]{1,64}){1,8}\Z"}    # plain keys: no ~ escapes
_FIELD = {"type": "string", "pattern": r"^[A-Za-z0-9_.-]{1,64}\Z"}
GRAPH_HINT = {"type": "object", "required": ["nodes"], "additionalProperties": False, "properties": {
    "nodes": _POINTER, "edges": _POINTER, "groups": _POINTER, "root": _POINTER, "node_name": _POINTER,
    "node_inputs": _POINTER, "catalog": {"type": "string", "maxLength": 103},
    "from": _FIELD, "to": _FIELD, "from_port": _FIELD, "to_port": _FIELD, "group_label": _FIELD,
    "separator": {"type": "string", "minLength": 1, "maxLength": 4},
    "sources": {"type": "array", "maxItems": 16, "uniqueItems": True, "items": _FIELD},
    "ordered": {"type": "boolean"},
    "defaults": {"type": "string", "maxLength": 103}}}
_LIST_OR_MAP = ("edges", "from", "to", "from_port", "to_port", "separator", "ordered", "defaults")   # not inputs shape
_GRAPH_VALIDATOR = jsonschema.Draft202012Validator(GRAPH_HINT)


def graph_problem(json_schema: dict) -> str | None:
    """Why the schema's x-hydrowf-graph can't be read, or None (none, or a good one): no other x-hydrowf-* key at
    the top level; the hint as GRAPH_HINT says; its pointers resolve through the schema's properties (and $defs) to
    the right types; its fields are properties of what they name (design graph-hint.md §4). Only on a schema the rest
    of schema_problem accepted: it follows $refs without checking them, so cyclic $defs would never end. $ref is
    followed alone (keywords beside it, and allOf, aren't read), as the design says."""
    if other := next((k for k in json_schema if k.startswith("x-hydrowf-") and k != GRAPH_KEY), None):
        return f"{other} is not a hydrowf keyword: the one a schema takes is {GRAPH_KEY}"
    if GRAPH_KEY not in json_schema:
        return None
    hint = json_schema[GRAPH_KEY]
    if error := next(iter(_GRAPH_VALIDATOR.iter_errors(hint)), None):
        where = "/".join(str(part) for part in error.absolute_path)
        return short(f"{GRAPH_KEY}{' ' + where if where else ''}: {error.message}")
    inputs_shape = any(k in hint for k in ("node_name", "node_inputs", "catalog"))    # revision 2, §2.1
    if inputs_shape:
        if missing := next((k for k in ("node_name", "catalog") if k not in hint), None):
            return f"{GRAPH_KEY}: the inputs shape (each node lists its inputs) names its {missing}"
        if extra := next((k for k in _LIST_OR_MAP if k in hint), None):
            return f"{GRAPH_KEY}: the inputs shape (each node lists its inputs) has no {extra}"
    elif "edges" not in hint:
        return f"{GRAPH_KEY}: edges is required, or node_name and catalog for the inputs shape"
    elif "root" in hint:
        return f"{GRAPH_KEY}: root is for the inputs shape (node_name and catalog); list and map edges have none"
    defs = json_schema.get("$defs", {})

    def deref(node):
        while isinstance(node, dict) and "$ref" in node:
            node = defs[DEF_REF.fullmatch(node["$ref"]).group(1)]     # schema_problem checked every $ref
        return node if isinstance(node, dict) else {}

    def at(root, pointer):
        node = deref(root)
        for part in pointer.split("/")[1:]:
            step = node.get("properties", {}).get(part)
            if step is None and part.isdigit() and node.get("type") == "array":
                step = node.get("items")                   # a numbered segment: an item of the array
            node = deref(step)
            if not node:
                return None
        return node

    def names_of(node):                                   # a string, or an enum of strings
        return node.get("type") == "string" or (isinstance(node.get("enum"), list)
                                                and all(isinstance(n, str) for n in node["enum"]))

    def inputs_in(root, where):
        nodes = at(root, hint["nodes"])
        if nodes is None or nodes.get("type") != "array":
            return f"{GRAPH_KEY} nodes: {hint['nodes']} is not an array property{where}"
        item = deref(nodes.get("items"))
        if item.get("type") != "object":
            return f"{GRAPH_KEY} nodes: {hint['nodes']} holds objects (type: object){where}"
        name = at(item, hint["node_name"])
        if name is None or not names_of(name):
            return f"{GRAPH_KEY} node_name: {hint['node_name']} is not a string property of each node{where}"
        if "node_inputs" in hint:
            inputs = at(item, hint["node_inputs"])
            if inputs is None or inputs.get("type") != "object":
                return f"{GRAPH_KEY} node_inputs: {hint['node_inputs']} is not an object property of each node{where}"
        return None

    def graph_in(root, where):
        if inputs_shape:
            return inputs_in(root, where)
        nodes, edges = at(root, hint["nodes"]), at(root, hint["edges"])
        if nodes is None or nodes.get("type") != "array":
            return f"{GRAPH_KEY} nodes: {hint['nodes']} is not an array property{where}"
        if not names_of(deref(nodes.get("items"))):
            return f"{GRAPH_KEY} nodes: {hint['nodes']} holds names (strings){where}"
        if edges is None or edges.get("type") not in ("array", "object"):
            return f"{GRAPH_KEY} edges: {hint['edges']} is not an array or object property{where}"
        ends = [k for k in ("from", "to", "from_port", "to_port") if k in hint]
        if edges["type"] == "object":                      # the map shape: "target<sep>port": "source<sep>port"
            if ends or "separator" not in hint:
                return f"{GRAPH_KEY}: edges as a map take a separator, and no from, to or ports{where}"
            return None
        if "from" not in hint or "to" not in hint:
            return f"{GRAPH_KEY}: edges as a list name their from and to fields{where}"
        items = deref(edges.get("items"))
        if items.get("type") != "object":
            return f"{GRAPH_KEY} edges: the items of {hint['edges']} are objects (type: object){where}"
        fields = items.get("properties", {})
        if missing := next((hint[k] for k in ends if hint[k] not in fields), None):
            return f"{GRAPH_KEY}: {missing} is not a property of the items of {hint['edges']}{where}"
        return None

    root = json_schema
    if "root" in hint:
        root = at(json_schema, hint["root"])
        if root is None or root.get("type") != "object":
            return f"{GRAPH_KEY} root: {hint['root']} is not an object property"
    if problem := graph_in(root, ""):
        return problem
    if "groups" in hint:
        groups = at(json_schema, hint["groups"]) or {}
        if inputs_shape and groups.get("type") == "object":       # a map: its keys label the groups
            item = deref(groups.get("additionalProperties"))
            if item.get("type") != "object":
                return f"{GRAPH_KEY} groups: {hint['groups']} is not a map of objects (additionalProperties)"
            if "group_label" in hint:
                return f"{GRAPH_KEY}: groups as a map are labelled by their keys, with no group_label"
        elif groups.get("type") == "array" and deref(groups.get("items")).get("type") == "object":
            item = deref(groups["items"])
            if "group_label" in hint and hint["group_label"] not in item.get("properties", {}):
                return f"{GRAPH_KEY}: {hint['group_label']} is not a property of the items of {hint['groups']}"
        else:
            return (f"{GRAPH_KEY} groups: {hint['groups']} is not an array of objects"
                    + (", or a map of them" if inputs_shape else ""))
        if problem := graph_in(item, f" in each of {hint['groups']}"):
            return problem
    elif "group_label" in hint:
        return f"{GRAPH_KEY}: group_label names a field of groups, which isn't given"
    for field in ("defaults", "catalog"):
        if field in hint:
            try:
                ENTRY_ID.validate_python(hint[field])
            except ValidationError:
                return f"{GRAPH_KEY} {field}: {hint[field]!r} is not an entry id (<namespace>/<name>)"
    return None


def config_problems(value: dict, json_schema: dict) -> list[str]:
    """What is wrong with config `value` for `json_schema` (a schema schema_problem accepts), each problem with
    where in the value it is: the first MAX_CONFIG_PROBLEMS found, in value order, then how many more. A validation
    over MAX_STEPS, or one jsonschema fails at, is one problem."""
    token = _steps_left.set(MAX_STEPS)
    errors, more = [], 0
    try:
        for error in _CONFIG_VALIDATOR(json_schema, registry=Registry()).iter_errors(value):   # Registry: no fetches
            if len(errors) < MAX_CONFIG_PROBLEMS:      # keep the first ones only: the rest are counted
                errors.append(error)
            else:
                more += 1
    except TooManySteps:
        return [f"checking it took more than {MAX_STEPS} steps: the schema is too costly for a value this size"]
    except Exception as err:                   # a schema problem schema_problem missed: say so, don't crash check()
        return [short(f"the schema couldn't be applied ({type(err).__name__}: {err})")]
    finally:
        _steps_left.reset(token)
    errors.sort(key=lambda err: [(0, part, "") if isinstance(part, int) else (1, 0, str(part))
                                 for part in err.absolute_path])
    problems = [short(f"{'/'.join(str(part) for part in err.absolute_path) or 'the top level'}: {reason(err)}")
                for err in errors]
    if more:
        problems.append(f"and {more} more")
    return problems


class ConfigSchema(EntryBase):
    """The rules for some settings: a JSON Schema (draft 2020-12) of a JSON object. A config follows one schema
    version (Config.type); a config parameter lists the versions it accepts (Parameter.schemas). A schema has no
    value; its configs have. design configs.md 2.1"""
    kind: Literal["schema"] = "schema"
    json_schema: dict[str, JsonValue]

    @model_validator(mode="after")
    def check_json_schema(self) -> ConfigSchema:
        if problem := json_problem(self.json_schema, MAX_SCHEMA_BYTES) or schema_problem(self.json_schema):
            raise ValueError(f"schema {self.id}: {problem}")
        return self


class Config(EntryBase):
    """One JSON object that schema `type` accepts: settings a tool reads as a file. Whether the schema accepts it
    is a check across entries (registry.check), since it needs the schema. design configs.md 2.2"""
    kind: Literal["config"] = "config"
    type: EntryRef                         # the schema version it follows
    value: dict[str, JsonValue]
    produced_by: ProducedBy | None = None  # saved from a job's file output (design realization-builder.md 4)

    @model_validator(mode="after")
    def check_value(self) -> Config:
        if problem := json_problem(self.value, MAX_CONFIG_BYTES):
            raise ValueError(f"config {self.id}: its value is {problem}")
        if self.type.id == self.id:
            raise ValueError(f"config {self.id}: its type is a schema, not itself")
        if self.produced_by is not None and self.produced_by.key is not None:
            raise ValueError(f"config {self.id}: produced_by has no memo key (memoization reuses data, not configs)")
        return self


# ------------------------------------------------------------------ pipelines

# Where a step input gets its value. Exactly one of these shapes (extra="forbid" keeps them apart).
class Value(Strict):
    value: str | int | float | bool | list[Scalar]   # a constant, fixed in the pipeline

    @model_validator(mode="after")
    def check_value(self) -> Value:
        if problem := published_value_problem(self.value):
            raise ValueError(f"value {problem}")
        return self


class PipelineInput(Strict):
    input: str                            # a pipeline input, filled per run (job / OGC execute)


class Link(Strict):
    step: str                             # another step's output: the edge of the graph
    output: str


class DataInput(Strict):
    data: EntryRef                         # a registered data source (a copy of the parameter's datatype)


class ConfigInput(Strict):
    config: EntryRef                       # a registered config (its schema one the parameter accepts)


Source = Union[Value, PipelineInput, Link, DataInput, ConfigInput]
StepName = Annotated[str, Field(pattern=r"^[a-z][a-z0-9-]*$", max_length=40)]   # also the Argo task name
# How a pipeline shows a data source or config it reads: plain text on one line, no space at either end. Refused
# anywhere: C0/C1 controls, line and paragraph separators, bidi overrides and isolates (a label that displays as
# something else), and U+FEFF (whitespace to JS's \s, not to Rust's or Python's: forms and service would differ).
NOT_TEXT = r"\x00-\x1f\x7f-\x9f\u2028\u2029\u202a-\u202e\u2066-\u2069\ufeff"
Label = Annotated[str, Field(min_length=1, max_length=64,
                             pattern=rf"^[^\s{NOT_TEXT}](?:[^{NOT_TEXT}]*[^\s{NOT_TEXT}])?$")]


class Step(Strict):
    name: StepName
    tool: EntryRef
    inputs: dict[str, Source] = {}        # tool input parameter name -> where its value comes from
    formats: dict[str, EntryId] = {}       # tool output parameter name -> the format it writes (Parameter.formats)
    # the pipeline's config input that takes `many`: the step, and every step after it, runs once per config
    for_each: str | None = None


def format_name(output: str) -> str:
    """The placeholder (and argv value) that tells a tool which format to write to `output`."""
    return f"{output}_format"


def latest_datatypes(entries: Iterable[Entry]) -> dict[str, DataType]:
    """Datatype id -> its latest version (by SemVer): the one render uses for archive, records and patterns."""
    latest: dict[str, DataType] = {}
    for entry in entries:
        if isinstance(entry, DataType) and (entry.id not in latest or
                                            semver(entry.version) > semver(latest[entry.id].version)):
            latest[entry.id] = entry
    return latest


def datatype_patterns(entries: Iterable[Entry]) -> dict[str, str]:
    """{datatype id: pattern} from each datatype's latest version (a parameter names its datatype by id)."""
    return {i: d.pattern for i, d in latest_datatypes(entries).items() if d.pattern}


def datatype_holds(entries: Iterable[Entry]) -> dict[str, Holds]:
    """{datatype id: what it holds} from each datatype's latest version (a parameter names its datatype by id)."""
    return {i: d.holds for i, d in latest_datatypes(entries).items() if d.holds}


def datatype_schemas(entries: Iterable[Entry]) -> dict[str, EntryRef]:
    """{datatype id: the schema its files hold} from each datatype's latest version (a parameter names its datatype
    by id)."""
    return {i: d.config_schema for i, d in latest_datatypes(entries).items() if d.config_schema}


def accepted_schemas(param: Parameter, schema_of: Mapping[str, EntryRef]) -> list[EntryRef] | None:
    """The schema versions a config fed to `param` may follow: a config parameter's `schemas`, or the one a file
    parameter's datatype names (`schema_of`: datatype_schemas); None when `param` takes no config."""
    if param.type == "config":
        return list(param.schemas)
    if param.type == "file" and param.data in schema_of:
        return [schema_of[param.data]]
    return None


def held_values(tool: Tool, holds_of: Mapping[str, Holds]) -> dict[str, str]:
    """{input name: the one value it may take}: for a tool from before its datatype held a name, a port whose whole
    path is "{p}" (holds_problems lets it through only when p's default is that name), so the folder keeps it."""
    return {match.group(1): holds_of[d].name for p in tool.inputs + tool.outputs for d in p.choices
            if d in holds_of and (match := PLACEHOLDER.fullmatch(p.path or ""))}


def input_patterns(pipeline: Pipeline, param: Parameter, tools: Mapping[tuple[str, str], Tool],
                   patterns_of: Mapping[str, str], holds_of: Mapping[str, Holds] | None = None) -> list[str]:
    """Every pattern a value of pipeline input `param` must match, without repeats: its own and its datatype's,
    then those of each tool parameter it feeds and their datatypes' (`patterns_of`: datatype_patterns), and the
    one name a held_values parameter takes (`holds_of`: datatype_holds; a Holds name is [A-Za-z0-9_.-], and
    only '.' is escaped: JSON Schema's ECMA regex refuses '\\-' under the u flag)."""
    found: list[str] = []
    if param.type == "config":      # its value names a config (config_inputs checks it), even one fed to a file
        return found

    def add(*patterns: str | None) -> None:
        found.extend(p for p in dict.fromkeys(patterns) if p and p not in found)
    add(param.pattern, *(patterns_of.get(d) for d in param.choices))
    for step in pipeline.steps:
        tool = tools.get(step.tool.key())
        for name, src in step.inputs.items():
            if isinstance(src, PipelineInput) and src.input == param.name and tool is not None:
                fed = next((p for p in tool.inputs if p.name == name), None)
                if fed is not None:
                    held = held_values(tool, holds_of or {}).get(name)
                    add(fed.pattern, *(patterns_of.get(d) for d in fed.choices), held and held.replace(".", r"\."))
    return found


def semver(version: str) -> tuple[int, ...]:
    """An entry version as numbers, for ordering versions: 1.10.0 is newer than 1.9.0."""
    return tuple(int(part) for part in version.split("."))      # SemVer: at most 32 characters


def chosen_format(step: Step, param: Parameter) -> str | None:
    """The datatype `step` writes to its tool's output `param`: the step's choice, else the first format."""
    return step.formats.get(param.name) or next(iter(param.choices), None)


class Pipeline(EntryBase):
    """Steps wired together. Checks here only need the pipeline itself; checks that need the
    tools and data sources (parameters exist, types match) are in hydrowf_core.registry."""
    kind: Literal["pipeline"] = "pipeline"
    inputs: list[Parameter] = []               # what a run must provide
    outputs: dict[str, Link] = {}         # pipeline output name -> a step output
    steps: Annotated[list[Step], Field(min_length=1)]
    # "id@version" of a data source or config a step reads -> its label in this pipeline. Display only: a new
    # label is a new pipeline version, never a new data or config version, and no run or memo key reads it.
    labels: dict[Annotated[str, Field(max_length=136)], Label] = {}      # 136: an EntryId, "@", a SemVer

    @model_validator(mode="after")
    def check_wiring(self) -> Pipeline:
        names = [s.name for s in self.steps]
        if len(set(names)) != len(names):
            raise ValueError(f"step names must be unique: {sorted(n for n in set(names) if names.count(n) > 1)}")
        declared = {p.name for p in self.inputs}
        by_name = {p.name: p for p in self.inputs}
        for param in self.inputs:
            if param.formats:
                raise ValueError(f"pipeline input {param.name}: only tool outputs list `formats`")
            if param.default_from is None:
                continue
            source = by_name.get(param.default_from)
            if source is None or source is param or source.type != "config":
                raise ValueError(f"pipeline input {param.name}: `default_from` names another input of this "
                                 f"pipeline, a config input; {param.default_from!r} isn't one")
        for s in self.steps:
            for param, src in s.inputs.items():
                if isinstance(src, PipelineInput) and src.input not in declared:
                    raise ValueError(f"step {s.name}.{param}: pipeline input {src.input!r} is not declared")
                if isinstance(src, Link) and src.step not in names:
                    raise ValueError(f"step {s.name}.{param}: links to unknown step {src.step!r}")
        for out, link in self.outputs.items():
            if link.step not in names:
                raise ValueError(f"pipeline output {out}: links to unknown step {link.step!r}")
        read = {"@".join(src.data.key() if isinstance(src, DataInput) else src.config.key())
                for s in self.steps for src in s.inputs.values() if isinstance(src, (DataInput, ConfigInput))}
        for k in self.labels:
            if k not in read:
                raise ValueError(f"label {k!r}: no step reads that data source or config")
        self.order()                      # raises on a cycle
        self._check_fan_out()
        return self

    def fan_out_input(self) -> Parameter | None:
        """The config input that takes `many` (a run's branches, one per config), if the pipeline has one."""
        return next((p for p in self.inputs if p.type == "config" and p.many), None)

    def branch(self) -> list[str]:
        """The steps a run repeats once per config of fan_out_input, in step order: each `for_each` step and every
        step that links from one of them, directly or not."""
        found: set[str] = {s.name for s in self.steps if s.for_each}
        by_name = {s.name: s for s in self.steps}
        for name in self.order():                     # a step after the steps it links from
            if any(isinstance(src, Link) and src.step in found for src in by_name[name].inputs.values()):
                found.add(name)
        return [s.name for s in self.steps if s.name in found]

    def _check_fan_out(self) -> None:
        """One config input takes `many`, and a run repeats the steps that read it (branch) once per config: they
        alone read it and the inputs named after it (default_from), and their copies' names fit (fan_out)."""
        fans = [p.name for p in self.inputs if p.type == "config" and p.many]
        if len(fans) > 1:
            raise ValueError(f"pipeline inputs {', '.join(fans)}: a run repeats its steps once per config of one "
                             "input; only one config input takes `many`")
        fan = self.fan_out_input()
        for s in self.steps:
            if s.for_each is None:
                continue
            if fan is None or s.for_each != fan.name:
                raise ValueError(f"step {s.name}: `for_each` names the pipeline's config input that takes `many`; "
                                 f"{s.for_each!r} isn't one")
            if not any(isinstance(src, PipelineInput) and src.input == fan.name for src in s.inputs.values()):
                raise ValueError(f"step {s.name}: it runs once per config of {fan.name}, so it reads that input")
        if fan is None:
            return
        if fan.optional:
            raise ValueError(f"pipeline input {fan.name}: a run's branches are its configs: it can't be optional")
        branch = self.branch()
        if not branch:
            raise ValueError(f"pipeline input {fan.name} takes `many`: a step runs once per config "
                             f"(`for_each: {fan.name}`)")
        per = {fan.name} | {p.name for p in self.inputs if p.default_from == fan.name}     # differ per branch
        for s in self.steps:
            for param, src in s.inputs.items():
                if s.name not in branch and isinstance(src, PipelineInput) and src.input in per:
                    raise ValueError(f"step {s.name}.{param}: {src.input} differs per config of {fan.name}: only "
                                     "the steps run once per config (`for_each`, and the steps after it) read it")
        for name in branch:
            if len(name) > 37:                        # its copies are <name>-1 to <name>-32, step names of 40
                raise ValueError(f"step {name}: runs once per config, as {name}-<n>: at most 37 characters")
        copies = re.compile(rf"(?:{'|'.join(map(re.escape, sorted(per)))})_[0-9]+")
        clash = [p.name for p in self.inputs if copies.fullmatch(p.name)]
        clash += [out for out in self.outputs if re.fullmatch(r".*_[0-9]+", out)
                  and out.rpartition("_")[0] in {o for o, link in self.outputs.items() if link.step in branch}]
        if clash:
            raise ValueError(f"{', '.join(clash)}: the run names its per-config copies <name>_<n>; rename these")
        steps = re.compile(rf"(?:{'|'.join(map(re.escape, branch))})-[0-9]+")
        if clash := [s.name for s in self.steps if steps.fullmatch(s.name)]:
            raise ValueError(f"steps {', '.join(clash)}: the run names its per-config step copies <step>-<n>; "
                             "rename these")

    def order(self) -> list[str]:
        """Step names so that every step comes after the steps it links from.

        Raises ValueError on a cycle (including a step linking to itself). The Argo adapter
        uses the same order for task dependencies; the HPC adapter for the CWL step order.
        """
        graph = TopologicalSorter()
        for s in self.steps:                              # add every step, even unlinked ones
            graph.add(s.name, *(src.step for src in s.inputs.values() if isinstance(src, Link)))
        try:
            return list(graph.static_order())
        except CycleError as err:
            raise ValueError(f"steps form a cycle: {' -> '.join(err.args[1])}") from None


def run_hash(pipeline: Pipeline) -> str:
    """The sha256 of what a run of `pipeline` does: its inputs, outputs and steps (tools pinned by version) as
    canonical JSON. Equal hashes run the same, whatever the id, version, title, owner, tags or labels (display only).
    Defaults are left out, so a field added later with a default keeps every hash."""
    runs = pipeline.model_dump(mode="json", include={"inputs", "outputs", "steps"}, exclude_defaults=True)
    return hashlib.sha256(json.dumps(runs, sort_keys=True, separators=(",", ":"),
                                     ensure_ascii=False).encode()).hexdigest()


Entry = Annotated[Union[Tool, DataType, DataSource, ConfigSchema, Config, Pipeline], Field(discriminator="kind")]
ENTRIES = TypeAdapter(list[Entry])

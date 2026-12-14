"""Cross-entry checks: run on the whole registry (or a registry plus an entry about to be saved).

The models validate each entry on its own. What needs other entries is here:
- a tool's file/directory/dataset parameter names a datatype that exists
- a data source's `type` is a registered datatype, and its place matches that datatype's driver: a
  `location` for stac, a `url` for external, `tables` (the same tables) for iceberg; that `url` or `location`
  matches the pattern of the datatype version it names
- a pipeline step's tool exists (at the pinned version) and is a tool
- every step input is a parameter of that tool; every required parameter is given
- each source fits its parameter: same kind (scalar type, file, directory, dataset) and same datatype
  (an input with a default may stay unconnected); a link carries the format its step chose, and only a
  file or directory output can be linked: into a parameter of its own kind, or into a later step's dataset
  parameter of its datatype, read in place unless that datatype packs outputs into one .tgz (design D.7)
- a step's format choices name outputs that list formats, and one of their formats
- a config's value fits the schema version its `type` names; a config parameter's `schemas` are registered
  schemas; a config parameter is fed by a registered config of one of those schemas (ConfigInput), or by a
  pipeline input of type config whose schemas the tool parameter all accepts; nothing else feeds it (design
  configs.md 4). A file parameter whose datatype names a schema (DataType.config_schema, its newest
  version's) takes a config of that schema the same two ways, written into the step as that file; a datatype's
  config_schema is a registered schema
- a data source feeds a parameter when its `type` is the parameter's datatype and its driver can serve the parameter:
  external data a dataset parameter of a tool that declares `network: true` (the tool reads the URL in place);
  hosted STAC data a file or directory parameter (staged from its `location`: a key ending in "/", or one
  .tgz, is a directory) or a dataset parameter (read in place with keys the runtime hands the step, render's
  `reader`; never a .tgz); Iceberg data a dataset parameter (no runtime adapter reads it yet: render refuses
  it, check doesn't, since a pipeline's wiring doesn't depend on the runtime)

Returns a list of problems instead of raising on the first one, so a form can show them all.
"""
from __future__ import annotations

from collections.abc import Iterable, Mapping

from hydrowf_core.models.entries import (Config, ConfigInput, ConfigSchema, DataInput, DataSource, DataType, Entry,
                                         ExternalStorage, Holds, IcebergStorage, Link, Parameter, Pipeline,
                                         EntryRef, PipelineInput, PLACEHOLDER, StacStorage, Step, Tool, Value,
                                         accepted_schemas, chosen_format, config_problems, datatype_holds,
                                         datatype_schemas,
                                         held_values, param_value_problem, semver, value_problem)


def check(entries: Iterable[Entry]) -> list[str]:
    entries = list(entries)
    by_key = {(entry.id, entry.version): entry for entry in entries}
    problems = [f"{k[0]}@{k[1]} is defined more than once"
                for k in by_key if sum((x.id, x.version) == k for x in entries) > 1]
    datatype_ids = {entry.id for entry in entries if isinstance(entry, DataType)}
    holds_of = datatype_holds(entries)
    for entry in entries:
        if isinstance(entry, Tool):
            for param in entry.inputs + entry.outputs:
                for data in param.choices:
                    if data not in datatype_ids:
                        problems.append(f"tool {entry.id}@{entry.version}: parameter {param.name}: "
                                        f"{data!r} is not a registered datatype")
            problems += schemas_problems(f"tool {entry.id}@{entry.version}", entry.inputs, by_key)
            problems += holds_problems(entry, holds_of)
        elif isinstance(entry, Config):
            problem = config_problem(entry, by_key)
            if problem:
                problems.append(f"config {entry.id}@{entry.version}: {problem}")
        elif isinstance(entry, DataSource):
            problem = data_problem(entry, by_key)
            if problem:
                problems.append(f"data {entry.id}@{entry.version}: {problem}")
        elif isinstance(entry, Pipeline):
            problems += check_pipeline(entry, by_key)
        elif isinstance(entry, DataType) and entry.config_schema is not None and not isinstance(
                by_key.get(entry.config_schema.key()), ConfigSchema):
            ref = entry.config_schema
            problems.append(f"datatype {entry.id}@{entry.version}: config_schema {ref.id}@{ref.version} is not a "
                            "registered schema")
    return problems


def holds_problems(tool: Tool, holds_of: Mapping[str, Holds]) -> list[str]:
    """Why `tool`'s ports would move data whose datatype holds a name (holds_of: datatype_holds) away from it: a
    port of another kind, an input elsewhere, a path a value can change. Outputs may sit under another fixed name
    (a copy beside the input it was made from); the files inside keep theirs. A tool from before the datatype held
    a name keeps a whole path "{p}" whose string input p defaults to the name: held_values pins p to it."""
    strings = {p.name: p for p in tool.inputs if p.type == "string" and not p.many}
    problems = []
    for port in tool.inputs + tool.outputs:
        for data in port.choices:
            if (held := holds_of.get(data)) is None:
                continue
            what = f"tool {tool.id}@{tool.version}: parameter {port.name}: {data} is a {held.kind} named {held.name!r}"
            path = port.path or f"inputs/{port.name}"
            legacy = (match := PLACEHOLDER.fullmatch(path)) and strings.get(match.group(1))
            if port.type != held.kind:
                problems.append(f"{what}, not a {port.type}")
            elif legacy and legacy.default == held.name:
                continue
            elif PLACEHOLDER.search(path):
                problems.append(f"{what}: its path {path!r} can't take a value")
            elif port in tool.inputs and path != held.name:
                problems.append(f"{what}: read it at {held.name!r}, not {path!r}")
    return problems


PLACE = {"stac": "location", "external": "url", "iceberg": "tables"}     # driver -> the data source's field


def data_problem(data: DataSource, by_key: dict[tuple[str, str], Entry]) -> str | None:
    """Why `data` doesn't fit its datatype: the datatype isn't registered, the place isn't the one its
    driver reads (a `location` for stac, a `url` for external, the same `tables` for iceberg), or that place
    doesn't match the pattern of the datatype version it names (its `url`, or its `location` key: the bucket
    isn't part of it, so a datatype's pattern says how the path ends)."""
    datatype = by_key.get(data.type.key())
    if not isinstance(datatype, DataType):
        return f"type {data.type.id}@{data.type.version} is not a registered datatype"
    driver = datatype.storage.driver
    if getattr(data, PLACE[driver]) is None:
        given = next(name for name in PLACE.values() if getattr(data, name) is not None)
        return f"{datatype.id} is {driver} data, which is at a `{PLACE[driver]}`, not a `{given}`"
    if isinstance(datatype.storage, StacStorage) and datatype.storage.archive == "tgz" \
            and not data.location.endswith(".tgz"):
        return f"{datatype.id} keeps each copy as one .tgz, so its location ends in .tgz, not {data.location!r}"
    if isinstance(datatype.storage, IcebergStorage) and set(data.tables) != set(datatype.storage.tables):
        return (f"its tables {sorted(data.tables)} are not {datatype.id}'s "
                f"{sorted(datatype.storage.tables)}")
    place = data.url or data.location                # tables: no one path to match
    if datatype.pattern and place and (problem := value_problem("string", [], place, datatype.pattern)):
        return f"its {PLACE[driver]} {problem}, {datatype.id}@{datatype.version}'s pattern"
    return None


def schemas_problems(where: str, params: list[Parameter], by_key: dict[tuple[str, str], Entry]) -> list[str]:
    """The schema versions config parameters among `params` accept that aren't registered schemas."""
    return [f"{where}: parameter {param.name}: {ref.id}@{ref.version} is not a registered schema"
            for param in params for ref in param.schemas if not isinstance(by_key.get(ref.key()), ConfigSchema)]


def config_problem(config: Config, by_key: dict[tuple[str, str], Entry]) -> str | None:
    """Why `config` doesn't fit its schema: the schema version isn't registered, or its value breaks the rules."""
    schema = by_key.get(config.type.key())
    if not isinstance(schema, ConfigSchema):
        return f"type {config.type.id}@{config.type.version} is not a registered schema"
    problems = config_problems(config.value, schema.json_schema)
    if problems:
        return f"its value doesn't fit {schema.id}@{schema.version}: {'; '.join(problems)}"
    return None


def no_config(param: Parameter) -> str:
    """Why `param`, which accepted_schemas says takes no config, can't take one."""
    if param.type == "file":
        return f"a file parameter takes a config only when its datatype names a schema ({param.data} names none)"
    return f"a {param.type} parameter can't take a config"


def config_input_problem(param: Parameter, src: ConfigInput, by_key: dict[tuple[str, str], Entry],
                         schema_of: Mapping[str, EntryRef]) -> str | None:
    """Why the config `src` names can't feed `param`: a parameter that takes no config (accepted_schemas;
    `schema_of`: datatype_schemas), not a registered config, or a schema the parameter doesn't accept. Whether its
    value fits its schema is check()'s, once per config."""
    accepts = accepted_schemas(param, schema_of)
    if accepts is None:
        return no_config(param)
    config = by_key.get(src.config.key())
    if not isinstance(config, Config):
        return f"{src.config.id}@{src.config.version} is not a registered config"
    if config.type not in accepts:
        accepted = ", ".join(f"{ref.id}@{ref.version}" for ref in accepts)
        return f"config {config.id} follows {config.type.id}@{config.type.version}; the parameter accepts {accepted}"
    return None


def pipeline_config_problem(upstream: Parameter, accepts: list[EntryRef]) -> str | None:
    """Why pipeline input `upstream` (a config parameter) can't feed a tool parameter taking configs of `accepts`
    (accepted_schemas), or None. A run passes the pipeline input any config of one of upstream.schemas."""
    refused = [f"{ref.id}@{ref.version}" for ref in upstream.schemas if ref not in accepts]
    if refused:   # subset, not overlap: a run may pass any of them, so the tool must take every one
        return f"it allows {', '.join(refused)}, which the tool doesn't accept"
    return None


def check_pipeline(p: Pipeline, by_key: dict[tuple[str, str], Entry]) -> list[str]:
    where = f"pipeline {p.id}@{p.version}"
    problems: list[str] = schemas_problems(where, p.inputs, by_key)
    tools: dict[str, Tool] = {}
    for s in p.steps:
        tool = by_key.get(s.tool.key())
        if isinstance(tool, Tool):
            tools[s.name] = tool
        else:
            problems.append(f"{where}: step {s.name}: {s.tool.id}@{s.tool.version} is not a registered tool")

    pipeline_inputs = {param.name: param for param in p.inputs}
    branch = set(p.branch())                     # a step there reads one config of the `many` one (argo.fan_out)
    one_each = {name: param.model_copy(update={"many": False}) if param is p.fan_out_input() else param
                for name, param in pipeline_inputs.items()}
    steps = {s.name: s for s in p.steps}
    holds_of = datatype_holds(by_key.values())
    schema_of = datatype_schemas(by_key.values())
    for s in p.steps:
        tool = tools.get(s.name)
        if tool is None:
            continue
        held = held_values(tool, holds_of)
        problems += [f"{where}: step {s.name}: {problem}" for problem in format_problems(s, tool)]
        params = {param.name: param for param in tool.inputs}
        for name in sorted(s.inputs.keys() - params.keys()):
            problems.append(f"{where}: step {s.name}: {tool.id} has no input {name!r}")
        for name, param in params.items():
            src = s.inputs.get(name)
            if src is None:
                if not param.optional and param.default is None:
                    problems.append(f"{where}: step {s.name}: required input {name!r} is not connected")
                continue
            problem = source_problem(param, src, one_each if s.name in branch else pipeline_inputs, tools, by_key,
                                     steps, tool, schema_of)
            if not problem and name in held:
                problem = held_problem(src, held[name], pipeline_inputs)
            if problem:
                problems.append(f"{where}: step {s.name}.{name}: {problem}")

    for out, link in p.outputs.items():
        tool = tools.get(link.step)
        if tool and link.output not in {param.name for param in tool.outputs}:
            problems.append(f"{where}: output {out}: {tool.id} has no output {link.output!r}")
    return problems


def held_problem(src: Value | PipelineInput | Link | DataInput | ConfigInput, name: str,
                 pipeline_inputs: dict[str, Parameter]) -> str | None:
    """Why `src` could give a held_values parameter a value other than `name`, or None. A pipeline input's other
    values are refused on execute (input_patterns); here its default, and its absence: an optional input a run
    leaves out or sets to null is None, not the tool's default, and would name the folder "None"."""
    if isinstance(src, Value) and src.value != name:
        return f"{src.value!r}: must be {name!r}: the files in that folder name it"
    if isinstance(src, PipelineInput):
        upstream = pipeline_inputs[src.input]
        if upstream.default_from is not None:
            return f"pipeline input {src.input} is named after a config (default_from): it must be {name!r}"
        if upstream.default not in (None, name):
            return f"pipeline input {src.input}'s default {upstream.default!r}: must be {name!r}"
        if upstream.optional:
            return f"pipeline input {src.input} is optional: a run may leave it null, so make it required"
    return None


def data_input_problem(param: Parameter, src: DataInput, by_key: dict[tuple[str, str], Entry],
                       tool: Tool) -> str | None:
    """Why the data source `src` names can't feed `param` of `tool` (see the module docstring)."""
    if param.type not in ("file", "directory", "dataset"):
        return f"a {param.type} parameter can't take a data source"
    data = by_key.get(src.data.key())
    if not isinstance(data, DataSource):
        return f"{src.data.id}@{src.data.version} is not a registered data source"
    if param.data != data.type.id:
        return f"data {data.id} is {data.type.id}, the parameter wants {param.data}"
    problem = data_problem(data, by_key)
    if problem:
        return f"data {data.id}: {problem}"
    storage = by_key[data.type.key()].storage
    if isinstance(storage, ExternalStorage):
        if param.type != "dataset":
            return (f"external data {data.id} is read in place: it feeds a dataset parameter, "
                    f"not a {param.type} parameter")
        if not tool.network:
            return f"external data {data.id} is read from the internet: {tool.id} must declare network: true"
        return None
    if isinstance(storage, StacStorage):
        return hosted_problem(data.id, data.location, param.type, storage.archive)
    if param.type != "dataset":                           # Iceberg: tables, read in place
        return (f"{storage.driver} data {data.id} is read in place: it feeds a dataset parameter, "
                f"not a {param.type} parameter")
    return None                                          # whether a runtime can read it is the adapter's call


def hosted_problem(data_id: str, location: str, param_type: str, archive: str = "none") -> str | None:
    """Why hosted data at `location` can't feed a `param_type` parameter: Argo stages it, with its own
    credentials, as the file or directory the location names (a key ending in "/" is a directory, and so
    is one .tgz, which Argo unpacks); a dataset parameter reads files in place, with read keys the runtime
    hands the step (render's `reader`), so never a .tgz."""
    if param_type == "dataset":
        if archive == "tgz":
            return f"data {data_id} is one .tgz ({location}): a dataset parameter reads files in place, not a .tgz"
        return None
    kind = "directory" if location.endswith("/") or archive == "tgz" else "file"
    if kind != param_type:
        return f"data {data_id} is a {kind} ({location}), the parameter wants a {param_type}"
    return None


def linked_read_problem(what: str, data: str, by_key: dict[tuple[str, str], Entry]) -> str | None:
    """Why a later step's dataset parameter can't read the step output `what` (of datatype `data`) in place: the
    datatype's newest version, which render stores the output by, keeps it as one .tgz."""
    versions = [x for x in by_key.values() if isinstance(x, DataType) and x.id == data]
    newest = max(versions, key=lambda x: semver(x.version), default=None)
    if newest is not None and isinstance(newest.storage, StacStorage) and newest.storage.archive == "tgz":
        return (f"{what} is stored as one .tgz ({data}: archive tgz): a dataset parameter reads files in place, "
                "so it can't read it")
    return None


def format_problems(step: Step, tool: Tool) -> list[str]:
    """What is wrong with `step`'s format choices for `tool`."""
    outputs = {param.name: param for param in tool.outputs}
    problems = []
    for output, data in step.formats.items():
        param = outputs.get(output)
        if param is None:
            problems.append(f"formats: {tool.id} has no output {output!r}")
        elif not param.formats:
            problems.append(f"formats: output {output!r} of {tool.id} has one format, {param.data!r}")
        elif data not in param.formats:
            problems.append(f"formats: output {output!r} of {tool.id} writes {', '.join(param.formats)}, "
                            f"not {data!r}")
    return problems


def source_problem(param: Parameter, src: Value | PipelineInput | Link | DataInput | ConfigInput,
                   pipeline_inputs: dict[str, Parameter], tools: dict[str, Tool],
                   by_key: dict[tuple[str, str], Entry], steps: dict[str, Step], tool: Tool,
                   schema_of: Mapping[str, EntryRef]) -> str | None:
    """Why `src` can't feed `param` of `tool`, or None if it can (`schema_of`: datatype_schemas)."""
    if isinstance(src, Value):
        return param_value_problem(param, src.value)
    if isinstance(src, DataInput):
        return data_input_problem(param, src, by_key, tool)
    if isinstance(src, ConfigInput):
        return config_input_problem(param, src, by_key, schema_of)
    if isinstance(src, PipelineInput):
        upstream = pipeline_inputs[src.input]          # declared: the Pipeline model checked it
        what = f"pipeline input {src.input}"
        data = upstream.data
        if upstream.many != param.many:                # a list is one word per item; a scalar is one word
            return (f"{what} is {'a list of ' if upstream.many else 'one '}{upstream.type}, the parameter takes "
                    f"{'a list' if param.many else 'one'}")
        if upstream.type == "config":
            accepts = accepted_schemas(param, schema_of)
            if accepts is None:
                return f"{what} is a config input: {no_config(param)}"
            problem = pipeline_config_problem(upstream, accepts)
            return f"{what}: {problem}" if problem else None
        if upstream.type == param.type and upstream.default is not None and param.pattern is not None and (
                problem := param_value_problem(param, upstream.default)):
            return f"{what}'s default {problem}"       # a registry mistake: at load, not on execute
    else:
        tool = tools.get(src.step)
        if tool is None:
            return None                                 # already reported: unknown tool
        upstream = next((o for o in tool.outputs if o.name == src.output), None)
        if upstream is None:
            return f"{tool.id} has no output {src.output!r}"
        what = f"{src.step}.{src.output}"
        if upstream.type not in ("file", "directory"):
            return f"{what} is a {upstream.type} output: only file and directory outputs can be linked"
        data = chosen_format(steps[src.step], upstream)  # the format that step writes
        if param.type == "dataset" and data == param.data:
            return linked_read_problem(what, data, by_key)   # read in place from a key render gives it (D.7)
    if (upstream.type, data) != (param.type, param.data):
        return (f"{what} is {upstream.type}{f' of {data}' if data else ''}, "
                f"the parameter wants {param.type}{f' of {param.data}' if param.data else ''}")
    return None

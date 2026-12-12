"""Pipeline -> OGC API - Processes process description (the dict pygeoapi serves at /processes/{id}).

The shape is pygeoapi's PROCESS_METADATA (pygeoapi/process/hello_world.py). pygeoapi adds the rest
itself: it sets `id` from its config key and `outputTransmission` when missing.

Only the pipeline's own inputs are exposed: a step input the pipeline fixes or leaves at the tool's
default is not part of the API. File and directory parameters are s3:// URIs, which is what the Argo
adapter stages (argo.s3_key). A config input is the config to use, <namespace>/<name>@<version> (one the caller
may use: render checks it); `x-hydrowf-schemas` lists the schema versions it accepts, as id@version, so a client
can offer the configs that fit. `x-hydrowf-default-from` names the config input an unset string input is named
after (argo.config_label), so a client can show the name before the run. Outputs are the s3:// links
ArgoRuntime.outputs returns.
"""
from __future__ import annotations

from collections.abc import Iterable

from hydrowf_core.models.entries import (CONFIG_REF, MAX_ITEMS, DataType, Entry, Parameter, Pipeline, Tool, anchored,
                                         chosen_format, datatype_holds, datatype_patterns, input_patterns,
                                         ogc_id)

S3_URI = r"^s3://[^/]+/.+"
JSON_TYPES = {"string": "string", "int": "integer", "float": "number", "boolean": "boolean"}


class UnsupportedForOgc(ValueError):
    """The pipeline has something the process description can't express yet."""


def param_schema(param: Parameter) -> dict:
    """The JSON Schema of one parameter's value, e.g. {"type": "integer", "default": 6}."""
    match param:
        case Parameter(type="enum", symbols=symbols):
            schema = {"type": "string", "enum": list(symbols)}
        case Parameter(type="config"):         # the config to use, by id and version
            schema = {"type": "string", "pattern": anchored(CONFIG_REF)}
        case Parameter(type="file" | "directory" | "dataset"):     # a dataset: an s3:// key read in place
            schema = {"type": "string", "format": "uri", "pattern": S3_URI}
        case Parameter(type=t) if t in JSON_TYPES:
            schema = {"type": JSON_TYPES[t]}
            if param.pattern is not None:      # JSON Schema patterns aren't anchored; ours match whole values
                schema["pattern"] = anchored(param.pattern)
        case _:
            raise UnsupportedForOgc(f"parameter {param.name}: {param.type} parameters need a data driver")
    if param.many:                         # a list: the schema above is each item's
        schema = {"type": "array", "items": schema, "minItems": 1, "maxItems": MAX_ITEMS}
    if param.default is not None:          # False and 0 are real defaults
        schema["default"] = param.default
    return schema


def describe(param: Parameter, data_titles: dict[str, str], data: str | None = None) -> str:
    """The parameter's description, followed by the title of the datatype it carries (`data`: the format a
    step chose for an output that has several)."""
    parts = [param.description] if param.description else []
    if param.schemas:
        parts.append(f"(a config following {' or '.join(f'{ref.id}@{ref.version}' for ref in param.schemas)})")
    data = data or param.data
    if data in data_titles:
        parts.append(f"({data_titles[data]})")
    return " ".join(parts)


def process_description(pipeline: Pipeline, entries: Iterable[Entry]) -> dict:
    """The OGC process description of `pipeline`.

    `entries` must contain the steps' tools and the datatypes their parameters carry (registry.check has
    passed on them).
    """
    entries = list(entries)
    tools = {(x.id, x.version): x for x in entries if isinstance(x, Tool)}
    data_titles = {x.id: x.title for x in entries if isinstance(x, DataType)}
    patterns_of = datatype_patterns(entries)
    holds_of = datatype_holds(entries)
    steps = {s.name: s for s in pipeline.steps}

    inputs = {}
    for param in pipeline.inputs:
        schema = param_schema(param)
        found = input_patterns(pipeline, param, tools, patterns_of, holds_of)   # render enforces every one
        if param.type == "string":
            each = schema["items"] if param.many else schema    # a list: the patterns are each item's
            each.pop("pattern", None)
            match found:
                case []:
                    pass
                case [one]:
                    each["pattern"] = anchored(one)
                case several:                 # a value fed to two tools must fit both
                    each["allOf"] = [{"pattern": anchored(p)} for p in several]
        elif found:                            # file/directory/dataset: the s3:// pattern stays, theirs beside it
            schema["allOf"] = [{"pattern": anchored(p)} for p in found]
        inputs[param.name] = {
            "title": param.name,
            "description": describe(param, data_titles),
            "schema": schema,
            "minOccurs": 0 if param.optional or param.default is not None or param.default_from else 1,
            "maxOccurs": 1,
            **({"x-hydrowf-schemas": [f"{ref.id}@{ref.version}" for ref in param.schemas]} if param.schemas else {}),
            **({"x-hydrowf-default-from": param.default_from} if param.default_from else {}),
        }

    outputs = {}
    for name, link in pipeline.outputs.items():
        tool = tools.get(steps[link.step].tool.key())
        if tool is None:
            raise UnsupportedForOgc(f"output {name}: step {link.step} has no registered tool")
        param = next(o for o in tool.outputs if o.name == link.output)
        outputs[name] = {"title": name, "schema": param_schema(param),
                         "description": describe(param, data_titles, chosen_format(steps[link.step], param))}

    return {
        "id": ogc_id(pipeline.id),                 # one URL path segment: hydrowf:ngiab-simulation
        "version": pipeline.version,
        "title": pipeline.title,
        "description": pipeline.description,
        "jobControlOptions": ["async-execute"],     # a run takes minutes: never block the request
        "keywords": ["hydrowf", "pipeline"],
        "inputs": inputs,
        "outputs": outputs,
    }

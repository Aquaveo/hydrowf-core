"""Pipeline -> OGC API - Processes process description (the dict pygeoapi serves at /processes/{id}).

The shape is pygeoapi's PROCESS_METADATA (pygeoapi/process/hello_world.py). pygeoapi adds the rest
itself: it sets `id` from its config key and `outputTransmission` when missing.

Only the pipeline's own inputs are exposed: a step input the pipeline fixes or leaves at the tool's
default is not part of the API. File and directory parameters are s3:// URIs, which is what the Argo
adapter stages (argo.s3_key). Outputs are the s3:// links ArgoRuntime.outputs returns.
"""
from __future__ import annotations

from collections.abc import Iterable

from hydrowf_core.models.entries import (DataType, Entry, Pipeline, PipelineInput, Parameter, Tool, anchored,
                                         chosen_format, ogc_id)

S3_URI = r"^s3://[^/]+/.+"
JSON_TYPES = {"string": "string", "int": "integer", "float": "number", "boolean": "boolean"}


class UnsupportedForOgc(ValueError):
    """The pipeline has something the process description can't express yet."""


def param_schema(param: Parameter) -> dict:
    """The JSON Schema of one parameter's value, e.g. {"type": "integer", "default": 6}."""
    match param:
        case Parameter(type="enum", symbols=symbols):
            schema = {"type": "string", "enum": list(symbols)}
        case Parameter(type="file" | "directory" | "dataset"):     # a dataset: an s3:// key read in place
            schema = {"type": "string", "format": "uri", "pattern": S3_URI}
        case Parameter(type=t) if t in JSON_TYPES:
            schema = {"type": JSON_TYPES[t]}
            if param.pattern is not None:      # JSON Schema patterns aren't anchored; ours match whole values
                schema["pattern"] = anchored(param.pattern)
        case _:
            raise UnsupportedForOgc(f"parameter {param.name}: {param.type} parameters need a data driver")
    if param.default is not None:          # False and 0 are real defaults
        schema["default"] = param.default
    return schema


def describe(param: Parameter, data_titles: dict[str, str], data: str | None = None) -> str:
    """The parameter's description, followed by the title of the datatype it carries (`data`: the format a
    step chose for an output that has several)."""
    parts = [param.description] if param.description else []
    data = data or param.data
    if data in data_titles:
        parts.append(f"({data_titles[data]})")
    return " ".join(parts)


def patterns(param: Parameter, pipeline: Pipeline, tools: dict) -> list[str]:
    """Every pattern a value of pipeline input `param` must match: its own, then those of the tool parameters
    it feeds (render enforces both)."""
    found = [param.pattern] if param.pattern else []
    for step in pipeline.steps:
        tool = tools.get(step.tool.key())
        for name, src in step.inputs.items():
            if isinstance(src, PipelineInput) and src.input == param.name and tool is not None:
                fed = next((p for p in tool.inputs if p.name == name), None)
                if fed is not None and fed.pattern and fed.pattern not in found:
                    found.append(fed.pattern)
    return found


def process_description(pipeline: Pipeline, entries: Iterable[Entry]) -> dict:
    """The OGC process description of `pipeline`.

    `entries` must contain the steps' tools and the datatypes their parameters carry (registry.check has
    passed on them).
    """
    entries = list(entries)
    tools = {(x.id, x.version): x for x in entries if isinstance(x, Tool)}
    data_titles = {x.id: x.title for x in entries if isinstance(x, DataType)}
    steps = {s.name: s for s in pipeline.steps}

    inputs = {}
    for param in pipeline.inputs:
        schema = param_schema(param)
        if param.type == "string":             # file parameters keep param_schema's s3:// pattern
            schema.pop("pattern", None)
            match patterns(param, pipeline, tools):
                case []:
                    pass
                case [one]:
                    schema["pattern"] = anchored(one)
                case several:                 # a value fed to two tools must fit both
                    schema["allOf"] = [{"pattern": anchored(p)} for p in several]
        inputs[param.name] = {
            "title": param.name,
            "description": describe(param, data_titles),
            "schema": schema,
            "minOccurs": 0 if param.optional or param.default is not None else 1,
            "maxOccurs": 1,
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

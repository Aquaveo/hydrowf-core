"""Pipeline -> Argo Workflow (a dict: yaml.safe_dump it for `argo submit`, or post it to the API).

Values are resolved when the workflow is written: each step becomes one container template with
its argument list filled in (Tool.argv). File and directory parameters become Argo artifacts:
- a pipeline input is an s3://<bucket>/<key> URL; Argo reads the key from its default artifact
  repository (the bucket is not passed on)
- a link between steps is `from: {{tasks.<step>.outputs.artifacts.<output>}}`, except into a dataset parameter
  (below)
- a registered data source as a step input (DataInput), read as its datatype says: external data gives a
  dataset parameter of a network tool its URL (the tool reads it in place); hosted STAC data is staged from
  its `location` key for a file or directory parameter. Iceberg data has no driver here yet.
- a dataset parameter reads our bucket in place: a hosted data source's location, or a pipeline dataset input
  (an s3:// key in the bucket, like a file input). The tool gets s3://<bucket>/<key>, and the step gets
  read keys for exactly those keys (`Reader`): an init container presents the pod's projected
  service-account token to the vendor and writes an AWS credentials file the tool's SDK reads. The
  workflow's hydrowf/reads annotation records each step's keys, which is what the vendor scopes to.
  A dataset parameter may also read an earlier step's output in place (a link): that output's key is then
  <run>/<step>/<output>/ (linked_prefix), which render knows; it needs the workflow's name.
- with an `owner` (the caller's service passes the user's id), every output is stored under
  users/<owner>/runs/<run>/<step>/<output>/: the owner's own space, by step name. Without one (a run
  outside hydrowf-ogc), under Argo's {{workflow.name}}/{{pod.name}}/<output>/, and no workflow is named
  `platform` or `users`, whose outputs would land under the prefixes hosted data lives in
- `keep` names the step outputs (<step>/<output>) that outlive the run: their artifacts are never collected
  (artifactGC Never); an intermediate output nobody kept (not a pipeline output) goes when the run completes
  (OnWorkflowCompletion); a pipeline output goes when the workflow is deleted (OnWorkflowDeletion, the
  workflow's). The hydrowf/step-formats annotation records every step output's datatype (<step>/<output>
  -> id@version), and hydrowf/keep the keep list
- a tool's `files` are raw artifacts, and so is a config a config parameter takes (design configs.md 5): a registered
  one (ConfigInput), or the one a config pipeline input names (<namespace>/<name>@<version>; the caller's service puts
  the configs the caller may use in `entries`). A file parameter whose datatype names a schema
  (DataType.config_schema) takes one the same ways, as its file (reads_config). It is written at the parameter's path
  (default: inputs/<name>.json, or .yaml, for a config parameter; inputs/<name> for a file one) as JSON, every brace
  inside a string escaped (config_file): Argo evaluates {{...}} anywhere in a workflow, raw artifacts included,
  {{=...}} as an expression. A step's memo key holds the sha256 of each config's value, and hydrowf/configs records
  which ones the run used (<step>/<param> -> id@version).
- hydrowf/inputs records the run's value for every pipeline input (defaults applied, null for an optional one
  not given), when that JSON is at most MAX_INPUTS_RECORD long: what a run used, read back by its owner.
- an output is stored as files (archive: none), unless its datatype's storage says archive: tgz, in
  which case Argo packs it into one .tgz (its default), <output>.tgz. Files get an explicit key under
  the output's folder: a directory's ends in "/", because Argo's artifact GC deletes the files under a key
  only when it does (workflow/artifacts/s3/s3.go, v4.1.6), and a file's keeps its file name (its extension)
- {run} in args and env becomes {{workflow.name}}, which Argo fills when the pod starts
- an output that can be written in several formats (Parameter.formats) is written in the one its step chose
  (Step.formats, else the first): {<output>_format} is that datatype's name (its id without the namespace:
  a parameter's formats have distinct names), and its storage decides the
  archive. The workflow's hydrowf/formats annotation records each pipeline output's datatype as
  id@version, the version being the latest one at render time
- memoization (design user-data.md 8): step_keys gives each step of a `memoizable` tool its memo key, which
  hydrowf/step-keys records (a published kept output carries it in produced_by.key). A step whose outputs are
  reused (`hits`: data sources whose produced_by.key is its key) isn't run: the later steps read those entries as
  data sources, and hydrowf/cached (<step>/<output> -> id@version) and hydrowf/cached-outputs (pipeline
  output -> id@version) record them. A run with every step reused is one suspend of 0 seconds: no pod

What running on Argo v4.1.6 taught us (hydrowf-platform docs/argo-findings.md):
- a workflow whose entrypoint is a `suspend` of duration "0" succeeds at once with one Suspend node and no
  pod (checked on kind)
- the emissary executor needs the container `command`; with `args` only it asks the image registry
  for the ENTRYPOINT, which fails for images the registry won't describe (local, private). Pass
  `entrypoint` for tools that leave `command` empty, or the image must be in a public registry.
- an output artifact is one exact path.
- the workdir is an emptyDir volume; inputs are staged inside it.
"""
from __future__ import annotations

import hashlib
import json
import math
import re
from collections.abc import Callable, Iterable, Mapping
from dataclasses import dataclass, field
from typing import NamedTuple

from pydantic import TypeAdapter, ValidationError

from hydrowf_core.models.entries import (CONFIG_REF, MAX_CONFIGS_USED, MEMO_KEY, PLATFORM_PREFIX, UPLOADS_PREFIX,
                                         USERS_PREFIX,
                                         Config, ConfigInput, DataInput, DataSource, DataType, Entry, EntryRef,
                                         ExternalStorage, Holds, JobName, Link, ParamValue, Parameter, Pipeline,
                                         PipelineInput, StacStorage, Step, TEMPLATE_SYNTAX, Tool,
                                         Value, accepted_schemas, chosen_format, datatype_holds,
                                         datatype_patterns,
                                         datatype_schemas,
                                         fill, format_name,
                                         input_patterns,
                                         k8s_name, latest_datatypes, name_of, namespace_of, plain_key_parts,
                                         param_value_problem, run_hash, value_problem, MAX_ITEMS)
from hydrowf_core.registry.validate import data_input_problem

FILE_TYPES = ("file", "directory")
RUN_NAME = "{{workflow.name}}"          # {run}: Argo puts the workflow's name here when the pod starts
MAX_KEEP_DAYS = 3650                    # ttlStrategy's seconds are an int32 in Argo: under 24855 days
MAX_TEXT = 1024                         # before any registry pattern runs on it
# hydrowf/inputs at most this long, or left out: Argo allows 256 KiB for all of a workflow's annotations
MAX_INPUTS_RECORD = 64 * 1024
MAX_DRAFT_BODY = 64 * 1024              # hydrowf/draft-body, the same share of those 256 KiB: larger is refused
MAX_ANNOTATIONS = 256 * 1024            # Kubernetes' limit for all of an object's annotations, keys included
MAX_CONFIG_FILES = 1024 * 1024          # a run's config files, all steps: etcd stores the workflow (~1.5 MiB)
Entrypoint = Callable[[str], "list[str] | None"]


class UnsupportedForArgo(ValueError):
    """The pipeline uses something this adapter can't run yet."""


CONFIG_VALUE = re.compile(CONFIG_REF)          # a config pipeline input's value


def config_key(value: object) -> tuple[str, str] | None:
    """(id, version) of a config pipeline input's value, "<namespace>/<name>@<version>"; None when it isn't one."""
    match = CONFIG_VALUE.fullmatch(value) if isinstance(value, str) else None
    return (match.group(1), match.group(2)) if match else None


def config_label(value: object) -> str | None:
    """A config pipeline input's value as a name (default_from): "<name>_<version>", dots as dashes, which fits
    [A-Za-z0-9][A-Za-z0-9_-]* (e.g. TEEHR's configuration_name); None when the value isn't a config's."""
    key = config_key(value)
    return None if key is None else f"{name_of(key[0])}_{key[1]}".replace(".", "-")


def config_inputs(pipeline: Pipeline, values: Mapping[str, ParamValue | None],
                  entries: Iterable[Entry]) -> dict[str, Config]:
    """Config pipeline input name -> the config the run's value names, for the inputs that have one (not one that
    takes `many`: each of its configs is checked, and fan_out gives each its own input). BadInputs when it isn't
    among `entries` (the configs the caller's service lets this caller use) or follows a schema version the input
    doesn't accept."""
    configs = {(x.id, x.version): x for x in entries if isinstance(x, Config)}
    chosen: dict[str, Config] = {}
    for param in pipeline.inputs:
        if param.type != "config" or values.get(param.name) is None:
            continue
        for ref in values[param.name] if param.many else [values[param.name]]:
            config = configs.get(config_key(ref))
            if config is None:
                raise BadInputs(f"input {param.name}: {ref} is not a config this run can use")
            if config.type not in param.schemas:
                accepted = ", ".join(f"{ref.id}@{ref.version}" for ref in param.schemas)
                raise BadInputs(f"input {param.name}: {config.id}@{config.version} follows "
                                f"{config.type.id}@{config.type.version}; the input accepts {accepted}")
            if not param.many:
                chosen[param.name] = config
    return chosen


def string_escaped(char: str) -> bool:
    r"""A character config_file writes as \uXXXX inside a string: braces ({{...}} is Argo's template syntax), $
    ($(VAR) is expanded in the env var Argo hands the template over in; checked on kind, Argo v4.1.6), and what a
    YAML 1.1 reader (PyYAML) refuses or folds: DEL, the C1 controls, U+2028, U+2029
    (line breaks to it, which eat the spaces around them), U+FFFE, U+FFFF, lone surrogates."""
    return char in "{}$\x7f\u2028\u2029\ufffe\uffff" or "\x80" <= char <= "\x9f" or "\ud800" <= char <= "\udfff"


def config_file(value: dict) -> str:
    r"""A config's value as the file its tool reads: compact JSON that a YAML reader reads as the same value too,
    so it serves file_format yaml as well. Argo evaluates {{...}} anywhere in a workflow, raw artifacts included
    ({{=...}} as an expression), and has no escape: inside strings the characters string_escaped names are written
    \uXXXX, which the tool's parser reads back as the character. Outside strings an object's { is followed by " or
    }, so the text never holds "{{". A number with an exponent gets a ".0" mantissa (1e-05 -> 1.0e-05): YAML 1.1
    reads 1e-05 as text."""
    out: list[str] = []
    in_string = escaped = in_number = dot = False
    for char in json.dumps(value, separators=(",", ":"), ensure_ascii=False):
        if in_string:
            if escaped:
                escaped = False
            elif char == "\\":
                escaped = True
            elif char == '"':
                in_string = False
            elif string_escaped(char):
                out.append(f"\\u{ord(char):04x}")
                continue
        elif char == '"':
            in_string, in_number = True, False
        elif char in "-0123456789" and not in_number:
            in_number, dot = True, False
        elif in_number and char == ".":
            dot = True
        elif in_number and char in "eE" and not dot:
            out.append(".0")
            dot = True
        elif char not in "0123456789+-eE.":
            in_number = False
        out.append(char)
    text = "".join(out)
    if "{{" in text:                       # never: the rule above leaves none; Argo must never see one
        raise UnsupportedForArgo("a config's file would hold {{, which Argo evaluates")
    return text


def config_hash(config: Config) -> str:
    """The sha256 of a config's value as canonical JSON: what a memo key holds for it."""
    return hashlib.sha256(json.dumps(config.value, sort_keys=True, separators=(",", ":"),
                                     ensure_ascii=False).encode()).hexdigest()


LABEL_VALUE = re.compile(r"(?:[A-Za-z0-9](?:[-A-Za-z0-9_.]{0,61}[A-Za-z0-9])?)?")   # Kubernetes' rule
LABEL_NAME = r"[A-Za-z0-9](?:[-A-Za-z0-9_.]{0,61}[A-Za-z0-9])?"
DNS_LABEL = r"[a-z0-9](?:[-a-z0-9]{0,61}[a-z0-9])?"
LABEL_KEY = re.compile(rf"(?:(?=[^/]{{1,253}}/){DNS_LABEL}(?:\.{DNS_LABEL})*/)?{LABEL_NAME}")   # [prefix/]name
# render() sets these itself: a pipeline's id <ns>/<name> as two labels (a label value can't hold "/"), and its
# version, or for a draft run the start of its run hash
RESERVED_LABELS = ("hydrowf/namespace", "hydrowf/pipeline", "hydrowf/version", "hydrowf/draft")


READS_DIR = "/var/run/hydrowf"                 # in a step that reads in place: token/ and aws/ live here
# an image pinned by digest, from a registry that may have a port; nothing Argo or Kubernetes would expand
PINNED_IMAGE = re.compile(r"([A-Za-z0-9.\-]+(:[0-9]+)?/)?[a-z0-9._/\-]+@sha256:[0-9a-f]{64}")
PLAIN_URL = re.compile(r"https?://[A-Za-z0-9.\-]+(:[0-9]+)?(/[A-Za-z0-9._~/\-]*)?")   # no {{ }}, $( ), spaces


@dataclass(frozen=True)
class Reader:
    """How a step that reads our bucket in place gets read keys (hydrowf-core docs/design Part D.4).

    An init container (`image`: anything with curl, pinned by digest) POSTs the pod's projected
    service-account token (audience `audience`) to `vendor_url`, and writes the answer, an AWS credentials
    file, where the tool's SDK finds it (AWS_SHARED_CREDENTIALS_FILE). The tool reaches S3 at `s3_endpoint`
    (AWS_ENDPOINT_URL; on AWS the regional endpoint) in `region`. `bucket` is the artifact repository's.
    """
    image: str
    vendor_url: str
    bucket: str
    s3_endpoint: str
    region: str = "us-east-1"
    audience: str = "hydrowf-vendor"
    token_seconds: int = 600

    def __post_init__(self):
        if not PINNED_IMAGE.fullmatch(self.image):
            raise ValueError(f"reader: image {self.image!r} must be pinned by digest (name@sha256:...)")
        for name in ("vendor_url", "s3_endpoint"):
            if not PLAIN_URL.fullmatch(getattr(self, name)):
                raise ValueError(f"reader: {name} {getattr(self, name)!r} is not a plain http(s) URL")
        if not re.fullmatch(r"[a-z0-9][a-z0-9.\-]{1,61}[a-z0-9]", self.bucket):
            raise ValueError(f"reader: bucket {self.bucket!r} is not an S3 bucket name")
        if not re.fullmatch(r"[a-z0-9-]+", self.region) or not re.fullmatch(r"[A-Za-z0-9.\-]+", self.audience):
            raise ValueError("reader: region and audience are plain names")
        if not 600 <= self.token_seconds <= 86400:            # Kubernetes refuses projected tokens under 10 min
            raise ValueError("reader: token_seconds is 600 to 86400")


def reader_parts(reader: Reader) -> tuple[list[dict], list[dict], list[dict], list[dict]]:
    """(volumes, init containers, the tool's env, the tool's volume mounts) for a step that reads in place.
    The token goes in the request body (curl --data-binary @file): no shell, nothing Kubernetes expands."""
    volumes = [
        {"name": "hydrowf-token", "projected": {"sources": [{"serviceAccountToken": {
            "audience": reader.audience, "expirationSeconds": reader.token_seconds, "path": "token"}}]}},
        {"name": "hydrowf-aws", "emptyDir": {"medium": "Memory"}},       # the keys never touch a disk
    ]
    init = [{
        "name": "hydrowf-keys",
        "image": reader.image,
        "command": ["curl", "--fail", "--silent", "--show-error", "--retry", "3", "--retry-connrefused",
                    "--max-time", "30", "--data-binary", f"@{READS_DIR}/token/token",
                    "--output", f"{READS_DIR}/aws/credentials", reader.vendor_url],
        "resources": {"requests": {"cpu": "10m", "memory": "16Mi"}, "limits": {"memory": "64Mi"}},
        "volumeMounts": [{"name": "hydrowf-token", "mountPath": f"{READS_DIR}/token", "readOnly": True},
                         {"name": "hydrowf-aws", "mountPath": f"{READS_DIR}/aws"}],
    }]
    credentials = f"{READS_DIR}/aws/credentials"
    host = reader.s3_endpoint.split("://", 1)[1].split("/", 1)[0]
    env = [
        # botocore, s3fs, xarray, DuckDB: the vended file, our endpoint, and nothing that would win over them
        # (keys in the env come before the file, AWS_PROFILE could name another profile, AWS_CONFIG_FILE add a
        # credential_process, AWS_ENDPOINT_URL_S3 come before AWS_ENDPOINT_URL). Empty means unset, and
        # these override the image's own ENV too.
        {"name": "AWS_SHARED_CREDENTIALS_FILE", "value": credentials},
        {"name": "AWS_PROFILE", "value": "default"},
        {"name": "AWS_CONFIG_FILE", "value": f"{READS_DIR}/aws/config"},          # absent: no extra config
        {"name": "AWS_ACCESS_KEY_ID", "value": ""},
        {"name": "AWS_SECRET_ACCESS_KEY", "value": ""},
        {"name": "AWS_SESSION_TOKEN", "value": ""},
        {"name": "AWS_ENDPOINT_URL", "value": reader.s3_endpoint},
        {"name": "AWS_ENDPOINT_URL_S3", "value": reader.s3_endpoint},
        {"name": "AWS_REGION", "value": reader.region},
        {"name": "AWS_DEFAULT_REGION", "value": reader.region},
        # GDAL and rasterio (COGs): the same file, the endpoint without its scheme, path-style addressing
        {"name": "CPL_AWS_CREDENTIALS_FILE", "value": credentials},
        {"name": "AWS_S3_ENDPOINT", "value": host},
        {"name": "AWS_HTTPS", "value": "YES" if reader.s3_endpoint.startswith("https") else "NO"},
        {"name": "AWS_VIRTUAL_HOSTING", "value": "FALSE"},
    ]
    mounts = [{"name": "hydrowf-aws", "mountPath": f"{READS_DIR}/aws", "readOnly": True}]
    return volumes, init, env, mounts


def check_labels(labels: Mapping[str, str]) -> dict[str, str]:
    """`labels` if every key and value is a valid Kubernetes label; ValueError otherwise. Callers build
    label selectors from them, so a value like "a,b" or "x!=y" must never get through."""
    for key, value in labels.items():
        if not (isinstance(key, str) and isinstance(value, str)
                and LABEL_KEY.fullmatch(key) and LABEL_VALUE.fullmatch(value)):
            raise ValueError(f"{key}={value!r} is not a valid Kubernetes label")
    return dict(labels)


def draft_body(pipeline: Pipeline) -> str:
    """`pipeline` as compact JSON, for hydrowf/draft-body: in its own key order (what was drawn, read back as it
    was), `kind` included (an Entry needs it), defaults left out (room; a field added later reads back the same)."""
    return json.dumps({"kind": pipeline.kind, **pipeline.model_dump(mode="json", exclude_defaults=True)},
                      separators=(",", ":"), ensure_ascii=False)


class BadInputs(ValueError):
    """The run's input values don't fit the pipeline's inputs, or a draft run's pipeline is too large to run."""


def s3_key(url: object) -> str:
    if not isinstance(url, str) or not url.startswith("s3://") or url.count("/") < 3:
        raise BadInputs(f"{url!r}: a file, directory or dataset input is an s3://<bucket>/<key> URL")
    return url.split("/", 3)[3]


def pipeline_values(pipeline: Pipeline, inputs: Mapping[str, ParamValue]) -> dict[str, ParamValue | None]:
    """The run's value for every pipeline input (given, else the chosen config's label (default_from), else the
    parameter's default); checks each one. An input named after the configs of one that takes `many` is left
    unset (each branch is named after its config: fan_out); given, it takes one config."""
    unknown = sorted(inputs.keys() - {p.name for p in pipeline.inputs})
    if unknown:
        raise BadInputs(f"{pipeline.id} has no inputs {unknown}")
    fan = next((p for p in pipeline.inputs if p.type == "config" and p.many), None)    # fan_out_input
    values: dict[str, ParamValue | None] = {}
    for param in pipeline.inputs:
        fanned = fan is not None and param.default_from == fan.name
        if param.name in inputs:                # given wins; then the chosen config's name; then the default
            value = inputs[param.name]
            chosen = inputs.get(fan.name) if fanned else None
            if isinstance(chosen, list) and len(chosen) > 1 and value is not None:
                raise BadInputs(f"input {param.name}: {len(chosen)} configs are chosen for {fan.name}: leave it "
                                "unset, and each one's results are named after it")
        elif fanned:
            value = None                        # named per branch
        else:
            value = (param.default_from and config_label(inputs.get(param.default_from))) or param.default
        if isinstance(value, list) and (not param.many or len(value) > MAX_ITEMS):    # before any per-item work
            raise BadInputs(f"input {param.name}: {param_value_problem(param, value)}")
        texts = value if isinstance(value, list) else [value]
        if any(isinstance(t, float) and not math.isfinite(t) for t in texts):     # JSON has no NaN or Infinity
            raise BadInputs(f"input {param.name}: not a finite number")
        for text in texts if param.name in inputs else ():      # the caller's text; defaults are the registry's
            if not isinstance(text, str):
                continue
            if len(text) > MAX_TEXT:
                raise BadInputs(f"input {param.name}: longer than {MAX_TEXT} characters")
            if TEMPLATE_SYNTAX.search(text):
                raise BadInputs(f"input {param.name}: {{, }}, $ and control characters are not allowed "
                                "(Argo and Kubernetes would read them as templates)")
        if value is None:
            if not param.optional and not fanned:
                raise BadInputs(f"input {param.name} is required")
        elif param.type in FILE_TYPES or param.type == "dataset":       # a dataset: a key read in place
            s3_key(value)
        elif param.type == "config":
            refs = value if param.many else [value]
            if not isinstance(refs, list) or not refs:
                raise BadInputs(f"input {param.name}: a list of 1 to {MAX_ITEMS} configs")
            if bad := next((ref for ref in refs if config_key(ref) is None), None):
                raise BadInputs(f"input {param.name}: a config input is <namespace>/<name>@<version>, not {bad!r}")
            if len(set(refs)) != len(refs):
                raise BadInputs(f"input {param.name}: lists a config twice")
        elif problem := param_value_problem(param, value):
            raise BadInputs(f"input {param.name}: {problem}")
        values[param.name] = value
    return values


def fan_out(pipeline: Pipeline, inputs: Mapping[str, ParamValue]
            ) -> tuple[Pipeline, dict[str, ParamValue], dict[str, dict[str, str]]]:
    """The pipeline a run of `inputs` (pipeline_values has passed) runs, its inputs, and its branches. For a pipeline
    whose config input takes `many` (Pipeline.fan_out_input): its branch steps are copied once per config, the n-th
    as <step>-<n> (1 for the first config given), reading input <input>_<n> (that config) for the `many` input and
    for each input named after it (default_from), with links between them rewired to the copies, and a pipeline
    output from them as <output>_<n>. Branches: {"<step>-<n>": {"step": <step>, "config": <its config>}}. Any other
    pipeline is returned as it is, with no branches."""
    fan = pipeline.fan_out_input()
    if fan is None:
        return pipeline, dict(inputs), {}
    named = [p for p in pipeline.inputs if p.default_from == fan.name]
    per = {fan.name, *(p.name for p in named)}
    branch = pipeline.branch()
    params = [p for p in pipeline.inputs if p.name not in per]
    values = {k: v for k, v in inputs.items() if k not in per}
    steps = [s for s in pipeline.steps if s.name not in branch]
    outputs = {out: link for out, link in pipeline.outputs.items() if link.step not in branch}
    branches: dict[str, dict[str, str]] = {}
    for n, config in enumerate(inputs[fan.name], 1):
        params.append(fan.model_copy(update={"name": f"{fan.name}_{n}", "many": False}))
        values[f"{fan.name}_{n}"] = config
        for param in named:
            params.append(param.model_copy(update={"name": f"{param.name}_{n}", "default_from": f"{fan.name}_{n}"}))
            if inputs.get(param.name) is not None:
                values[f"{param.name}_{n}"] = inputs[param.name]
        for step in (s for s in pipeline.steps if s.name in branch):
            wired = {name: PipelineInput(input=f"{src.input}_{n}")
                     if isinstance(src, PipelineInput) and src.input in per
                     else Link(step=f"{src.step}-{n}", output=src.output)
                     if isinstance(src, Link) and src.step in branch else src for name, src in step.inputs.items()}
            steps.append(step.model_copy(update={"name": f"{step.name}-{n}", "inputs": wired, "for_each": None}))
            branches[f"{step.name}-{n}"] = {"step": step.name, "config": config}
        outputs |= {f"{out}_{n}": Link(step=f"{link.step}-{n}", output=link.output)
                    for out, link in pipeline.outputs.items() if link.step in branch}
    copy = pipeline.model_copy(update={"inputs": params, "steps": steps, "outputs": outputs})
    return Pipeline.model_validate(copy.model_dump()), values, branches


def fanned_keep(keep: Iterable[str], branches: Mapping[str, Mapping[str, str]]) -> list[str]:
    """`keep` ("<step>/<output>") for the pipeline fan_out runs: a branch step's output is each copy's."""
    copies: dict[str, list[str]] = {}
    for name, branch in branches.items():
        copies.setdefault(branch["step"], []).append(name)
    fanned: list = []
    for ref in keep:                                # the caller's: keep_strategies checks each one
        step, _, output = ref.partition("/") if isinstance(ref, str) else ("", "", "")
        fanned += [f"{name}/{output}" for name in copies[step]] if step in copies else [ref]
    return fanned


def check_input_patterns(pipeline: Pipeline, values: Mapping[str, ParamValue | None],
                         tools: Mapping[tuple[str, str], Tool], patterns_of: Mapping[str, str],
                         holds_of: Mapping[str, Holds]) -> None:
    """BadInputs when a pipeline input's value (a string, or a file, directory or dataset input's s3:// URL) doesn't
    match a pattern it must (input_patterns: its own, the tool parameters' it feeds, their datatypes'). Values from
    data sources and step links aren't pipeline inputs: not checked here."""
    for param in pipeline.inputs:
        value = values.get(param.name)
        texts = [v for v in (value if isinstance(value, list) else [value]) if isinstance(v, str)]
        if not texts:                           # unset; only strings and s3:// URLs carry patterns
            continue
        for pattern in input_patterns(pipeline, param, tools, patterns_of, holds_of):
            for text in texts:                  # a list: each item
                if problem := value_problem("string", [], text, pattern):
                    raise BadInputs(f"input {param.name}: {problem}")


def data_input(step: Step, tool: Tool, param: Parameter, src: DataInput,
               data: Mapping[tuple[str, str], DataSource | DataType], reader: Reader | None = None
               ) -> tuple[str | None, dict | None, str | None]:
    """What a registered data source gives `param`: (a value, None, the key read in place or None) or (None,
    an artifact source, None). `data` holds the data sources and their datatypes. The same rules as
    registry.check, checked again here: an external URL is the one thing anyone may publish that reaches a
    container's command line."""
    where = f"step {step.name}.{param.name}"
    entry = data.get(src.data.key())
    if not isinstance(entry, DataSource):
        raise UnsupportedForArgo(f"{where}: {src.data.id}@{src.data.version} is not a registered data source")
    datatype = data.get(entry.type.key())
    problem = data_input_problem(param, src, {src.data.key(): entry, entry.type.key(): datatype}, tool)
    if problem:
        raise UnsupportedForArgo(f"{where}: {problem}")
    storage = datatype.storage
    if isinstance(storage, ExternalStorage):
        return entry.url, None, None                              # public: read in place, no keys
    if isinstance(storage, StacStorage) and param.type == "dataset":
        return in_place(where, entry.location, reader), None, entry.location
    if isinstance(storage, StacStorage):
        return None, {"s3": {"key": entry.location}}, None        # staged like an s3:// pipeline input
    raise UnsupportedForArgo(f"{where}: {entry.id} is {storage.driver} data: Argo has no driver for it yet")


def in_place(where: str, key: str, reader: Reader | None) -> str:
    """The s3:// URL a dataset parameter gets for `key` in our bucket, read in place with the step's keys."""
    if reader is None:
        raise UnsupportedForArgo(f"{where}: reading the bucket in place needs read keys for the step "
                                 "(render's reader: the vendor and its init image)")
    return f"s3://{reader.bucket}/{key}"


def caller_read(where: str, url: object, reader: Reader | None) -> str:
    """The key a caller's dataset input reads in place: in our bucket, a plain key with no empty, `.` or `..`
    part. It becomes what the step's read keys cover (hydrowf/reads), so nothing else gets through: not the
    whole bucket, not another bucket's key moved onto ours."""
    if reader is None:
        in_place(where, "", None)                  # the same refusal
    if not isinstance(url, str) or not url.startswith(f"s3://{reader.bucket}/"):
        raise BadInputs(f"{where}: a dataset input is an s3://{reader.bucket}/<key> URL")
    key = url[len(f"s3://{reader.bucket}/"):]
    if plain_key_parts(key) is None:
        raise BadInputs(f"{where}: {key!r} is not a plain key (A-Z a-z 0-9 . _ / -, no empty, . or .. part)")
    return key


def task_inputs(step: Step, tool: Tool, values: dict[str, ParamValue | None],
                data: Mapping[tuple[str, str], DataSource | DataType] | None = None, reader: Reader | None = None,
                input_types: Mapping[str, str] | None = None, linked: Mapping[tuple[str, str], str] | None = None,
                configs: Mapping[tuple[str, str], Config] | None = None, chosen: Mapping[str, Config] | None = None,
                schema_of: Mapping[str, EntryRef] | None = None
                ) -> tuple[dict[str, ParamValue | None], dict[str, dict], list[str]]:
    """Where each of the tool's inputs comes from, for one step.

    Returns (scalars, artifacts, reads):
    - scalars: input name -> value, for every non-file input (unset optional ones as None)
    - artifacts: input name -> Argo artifact source, for file/directory inputs that have one:
      {"s3": {"key": ...}} from a pipeline input or a hosted data source, {"from": "{{tasks...}}"} from a link;
      and for inputs that read a config and have one (reads_config), {"raw": {"data": <config_file>}}
    - reads: the keys in our bucket the step reads in place (dataset parameters), which its read keys cover

    `input_types` is the pipeline's input name -> parameter type: a dataset parameter reads in place only from a
    `dataset` pipeline input (whose value the caller's service checked as one), never from any other.
    `linked`: (step, output) -> the key of an earlier step's output that a dataset parameter reads in place.
    `configs`: the registered configs by (id, version), for ConfigInput; `chosen`: config_inputs; `schema_of`:
    datatype_schemas, for a file parameter fed a config.
    """
    scalars: dict[str, ParamValue | None] = {}
    artifacts: dict[str, dict] = {}
    reads: list[str] = []
    where = f"step {step.name}"
    for param in tool.inputs:                      # the parameters, so unconnected ones get their default
        src = step.inputs.get(param.name)
        if reads_config(param, src, input_types or {}):
            config = step_config(f"{where}.{param.name}", param, src, configs or {}, chosen or {},
                                 accepted_schemas(param, schema_of or {}) or [])
            if config is None:
                if param.type == "config":
                    scalars[param.name] = None      # optional and unconnected: argv needs every name
            else:
                artifacts[param.name] = {"raw": {"data": config_file(config.value)}}
            continue
        if isinstance(src, DataInput):
            value, artifact, read = data_input(step, tool, param, src, data or {}, reader)
            if artifact is not None:
                artifacts[param.name] = artifact
            else:
                scalars[param.name] = value
            reads += [read] if read else []
            continue
        if isinstance(src, Link) and param.type == "dataset":     # read in place from the key render gave it
            key = (linked or {}).get((src.step, src.output))
            if key is None:                       # registry.check refuses such a link; never a KeyError here
                raise UnsupportedForArgo(f"{where}.{param.name}: {src.step}.{src.output} has no key to read in place")
            scalars[param.name] = in_place(f"{where}.{param.name}", key, reader)
            reads.append(key)
            continue
        if isinstance(src, Link):
            artifacts[param.name] = {"from": f"{{{{tasks.{src.step}.outputs.artifacts.{k8s_name(src.output)}}}}}"}
            continue
        if isinstance(src, Value):
            if param.type == "dataset":
                raise UnsupportedForArgo(f"{where}.{param.name}: a dataset parameter takes a data source or a "
                                         "dataset input, not a constant")
            value = src.value
        elif isinstance(src, PipelineInput):
            value = values[src.input]                # its patterns: check_input_patterns
        else:
            value = param.default
        if param.type == "dataset" and isinstance(src, PipelineInput):
            if (input_types or {}).get(src.input) != "dataset":
                raise UnsupportedForArgo(f"{where}.{param.name}: a dataset parameter reads only from a dataset "
                                         f"input, not from {src.input!r}")
            if value is not None:                 # the caller's own job output (hydrowf-ogc checks whose)
                key = caller_read(f"{where}.{param.name}", value, reader)
                scalars[param.name] = in_place(f"{where}.{param.name}", key, reader)
                reads.append(key)
            else:
                scalars[param.name] = None
        elif param.type not in FILE_TYPES:
            scalars[param.name] = value            # None too: argv needs every name
        elif value is not None:                   # an unset optional file is simply not staged
            artifacts[param.name] = {"s3": {"key": s3_key(value)}}
    return scalars, artifacts, reads


def reads_config(param: Parameter, src: object, input_types: Mapping[str, str]) -> bool:
    """Whether `param` reads a config: a config parameter, or a file parameter a config feeds (a registered one, or
    a config pipeline input's: registry.check holds it to the schema the file's datatype names)."""
    return param.type == "config" or (param.type == "file" and (
        isinstance(src, ConfigInput) or isinstance(src, PipelineInput) and input_types.get(src.input) == "config"))


def step_config(where: str, param: Parameter, src: object, configs: Mapping[tuple[str, str], Config],
                chosen: Mapping[str, Config], accepts: list[EntryRef] | None = None) -> Config | None:
    """The config a parameter that reads one gets (reads_config): the registered one a ConfigInput names, or the
    one a pipeline input chose (config_inputs); None when nothing feeds it. `accepts`: the schema versions it
    takes (accepted_schemas; default: the parameter's own). UnsupportedForArgo for anything registry.check
    refuses."""
    if isinstance(src, ConfigInput):
        config = configs.get(src.config.key())
        if config is None:
            raise UnsupportedForArgo(f"{where}: {src.config.id}@{src.config.version} is not a registered config")
    elif isinstance(src, PipelineInput):
        config = chosen.get(src.input)
    elif src is None:
        config = None
    else:
        raise UnsupportedForArgo(f"{where}: a config parameter takes a config or a config input")
    if config is not None and config.type not in (param.schemas if accepts is None else accepts):
        raise UnsupportedForArgo(f"{where}: {config.id} follows {config.type.id}@{config.type.version}, which "
                                 "the parameter doesn't accept")
    return config


def resources(tool: Tool) -> dict:
    """The step container's Kubernetes resources, from the tool's cpu and ram_mb.

    requests: what the scheduler reserves on a node for the step (where it can run).
    limits: the most the step may use once running. Past a memory limit the kernel kills the
    container (OOMKilled, the step fails); past a CPU limit it is only slowed down (throttled).
    Without limits a step can take a whole node from everyone else's steps.
    """
    requests = {"cpu": fill("{cpu}", {"cpu": tool.cpu}), "memory": f"{tool.ram_mb}Mi"}
    # Memory is capped at the request: a step that outgrows its ram_mb fails alone, instead of
    # pushing the node out of memory and taking other users' steps with it. CPU is not capped:
    # a step may use idle cores, and when cores are short Kubernetes shares them by request, so a
    # busy step slows the others down to their requested cores at worst, never below.
    return {"requests": requests, "limits": {"memory": requests["memory"]}}


def output_archives(entries: Iterable[Entry]) -> dict[str, str]:
    """Datatype id -> how its outputs are stored ("none" or "tgz"), from the latest version of each
    datatype, when that version has STAC storage. An output whose datatype isn't here is stored as files."""
    return {id: entry.storage.archive for id, entry in latest_datatypes(entries).items()
            if isinstance(entry.storage, StacStorage)}


def output_formats(pipeline: Pipeline, entries: Iterable[Entry]) -> dict[str, str]:
    """Pipeline output name -> the datatype it is written as, id@version: the format its step chose, at
    that datatype's latest version. Outputs whose tool or datatype isn't in `entries` are left out."""
    entries = list(entries)
    tools = {(x.id, x.version): x for x in entries if isinstance(x, Tool)}
    latest = latest_datatypes(entries)
    steps = {s.name: s for s in pipeline.steps}
    found = {}
    for out, link in pipeline.outputs.items():
        step = steps[link.step]
        tool = tools.get(step.tool.key())
        param = next((p for p in tool.outputs if p.name == link.output), None) if tool else None
        data = chosen_format(step, param) if param else None
        if data in latest:
            found[out] = f"{data}@{latest[data].version}"
    return found


OUTPUT_PREFIX = "{{workflow.name}}/{{pod.name}}"     # the artifact repository's default key format


def output_artifact(param: Parameter, path: str, archives: Mapping[str, str], data: str | None = None,
                    prefix: str | None = None, in_place: bool = False, gc: str | None = None) -> dict:
    """The Argo output artifact of `param`, stored as its datatype says: `data`, the format the step
    writes (default: the parameter's first). Its key is under `prefix` (users/<owner>/runs/<run>/<step>, or
    <run>/<step> for an output a later step reads in place: linked_prefix), else Argo's own prefix (the
    workflow and pod names it fills in). `in_place`: a later step reads it in place, so it can't be one
    .tgz. `gc`: this artifact's own artifact GC strategy (keep_strategies)."""
    name = k8s_name(param.name)
    artifact: dict = {"name": name, "path": path}
    if gc:
        artifact["artifactGC"] = {"strategy": gc}
    data = data or next(iter(param.choices), "")
    if archives.get(data, "none") == "tgz":
        if in_place:                            # registry.check refuses it; a dataset parameter reads files
            raise UnsupportedForArgo(f"output {param.name} is stored as one .tgz: it can't be read in place")
        if prefix is not None:                  # Argo's default archive, at a key of ours
            artifact["s3"] = {"key": f"{prefix}/{name}/{name}.tgz"}
        return artifact                         # else Argo's default: one <name>.tgz under OUTPUT_PREFIX
    artifact["archive"] = {"none": {}}          # each file its own object
    prefix = prefix or OUTPUT_PREFIX
    if param.type == "directory":                # the trailing "/" makes artifact GC delete the files
        artifact["s3"] = {"key": f"{prefix}/{name}/"}
    else:                                       # its own folder: two outputs can share a file name
        artifact["s3"] = {"key": f"{prefix}/{name}/{path.rsplit('/', 1)[-1]}"}
    return artifact


def linked_prefix(run: str, step: str, owner: str | None = None) -> str:
    """Where a step's outputs are stored when render names the key itself: every output of an owner's run
    (users/<owner>/runs/<run>/<step>), and, without an owner, the outputs a later step reads in place
    (<run>/<step>), whose key the later step's argument and read keys (hydrowf/reads) name before the run
    starts. The output's folder is k8s_name(output), as for every output (my_out: my-out)."""
    return f"{USERS_PREFIX}{owner}/runs/{run}/{step}" if owner else f"{run}/{step}"


OWNER = re.compile(r"[A-Za-z0-9._-]{1,128}")    # a Keycloak sub (a UUID): one plain key part
RUN_NAME_RULE = TypeAdapter(JobName)            # an owner's run name is a key part, and ProducedBy.job


def keep_strategies(pipeline: Pipeline, tools: Mapping[tuple[str, str], Tool],
                    keep: Iterable[str]) -> dict[tuple[str, str], str]:
    """(step, output) -> its artifact GC strategy, for the step outputs that don't follow the workflow's
    (OnWorkflowDeletion): each kept one (`keep`: "<step>/<output>") Never, each intermediate one nobody kept
    OnWorkflowCompletion. BadInputs for a name that isn't a file or directory output of a step."""
    steps = {s.name: s for s in pipeline.steps}
    pipeline_outputs = {(link.step, link.output) for link in pipeline.outputs.values()}
    kept: set[tuple[str, str]] = set()
    for name in keep:
        step_name, _, output = name.partition("/") if isinstance(name, str) else ("", "", "")
        step = steps.get(step_name)
        tool = tools.get(step.tool.key()) if step else None
        if step and tool is None:                   # the step loop's refusal, not a 400 about keep
            raise UnsupportedForArgo(f"step {step_name}: {step.tool.id}@{step.tool.version} is not a registered tool")
        param = next((p for p in tool.outputs if p.name == output), None) if tool else None
        if param is None or param.type not in FILE_TYPES:
            raise BadInputs(f"keep: {name!r} is not <step>/<output> naming a file or directory output of a step")
        kept.add((step_name, output))
    strategies = {key: "Never" for key in kept}
    for step in pipeline.steps:
        tool = tools.get(step.tool.key())
        for param in tool.outputs if tool else []:
            key = (step.name, param.name)
            if param.type in FILE_TYPES and key not in kept and key not in pipeline_outputs:
                strategies[key] = "OnWorkflowCompletion"
    return strategies


def step_formats(pipeline: Pipeline, tools: Mapping[tuple[str, str], Tool],
                 latest: Mapping[str, DataType]) -> dict[str, str]:
    """"<step>/<output>" -> the datatype it is written as, id@version (the format its step chose, at that
    datatype's latest version), for every file or directory output of every step whose datatype is known."""
    found = {}
    for step in pipeline.steps:
        tool = tools.get(step.tool.key())
        for param in tool.outputs if tool else []:
            data = chosen_format(step, param)
            if param.type in FILE_TYPES and data in latest:
                found[f"{step.name}/{param.name}"] = f"{data}@{latest[data].version}"
    return found


def linked_keys(template: dict, step: str, outputs: Iterable[str]) -> dict[tuple[str, str], str]:
    """(step, output) -> the key `template` (container_template's) stores each of these outputs under, for
    the later steps that read them in place. Taken from the template, whose paths the step's inputs filled,
    and checked as caller_read checks a caller's key: a file name a caller's input made can't widen a read."""
    names = {k8s_name(o): o for o in outputs}
    found = {}
    for artifact in template["outputs"]["artifacts"]:
        if artifact["name"] in names:
            key = artifact["s3"]["key"]
            if plain_key_parts(key) is None:
                raise BadInputs(f"step {step}: output {names[artifact['name']]}'s key {key!r} is not a plain key "
                                "(A-Z a-z 0-9 . _ / -), so a later step can't read it in place")
            found[(step, names[artifact["name"]])] = key
    return found


def in_place_links(pipeline: Pipeline, tools: Mapping[tuple[str, str], Tool]) -> set[tuple[str, str]]:
    """(step, output) for each step output that a later step's dataset parameter reads in place."""
    found = set()
    for step in pipeline.steps:
        tool = tools.get(step.tool.key())
        for param in tool.inputs if tool else []:
            src = step.inputs.get(param.name)
            if param.type == "dataset" and isinstance(src, Link):
                found.add((src.step, src.output))
    return found


def default_path(param: Parameter) -> str:
    """Where an input is staged when its parameter has no `path`: inputs/<name>, a config's with its extension."""
    return f"inputs/{param.name}.{param.file_format or 'json'}" if param.type == "config" else f"inputs/{param.name}"


def container_template(step: Step, tool: Tool, scalars: dict[str, ParamValue | None], staged: Iterable[str],
                       entrypoint: Entrypoint | None, archives: Mapping[str, str] | None = None,
                       reader: Reader | None = None, reads: Iterable[str] = (),
                       linked: Mapping[str, str] | None = None, in_place: Iterable[str] = (),
                       gc: Mapping[str, str] | None = None) -> dict:
    """One step's Argo template: stage inputs and files under the workdir, run, collect outputs. `linked`:
    output name -> the key prefix render gives it (linked_prefix); `in_place`: the outputs a later step
    reads in place; `gc`: output name -> its own artifact GC strategy."""
    formats = {p.name: chosen_format(step, p) for p in tool.outputs}
    runtime = {**scalars, "workdir": tool.workdir, "cpu": tool.cpu, "run": RUN_NAME,
               # the tool is told the datatype's name (ngen-cng), not its id: tools don't know namespaces
               **{format_name(p.name): name_of(formats[p.name]) for p in tool.outputs if p.formats}}

    def at(path: str) -> str:
        filled = fill(path, runtime)          # inputs may fill it: check what they made, not the template
        if filled.startswith("/") or any(part in ("", ".", "..") for part in filled.split("/")):
            raise BadInputs(f"step {step.name}: path {path!r} becomes {filled!r}, outside {tool.workdir}")
        return f"{tool.workdir}/{filled}"

    paths = {p.name: at(p.path or default_path(p)) for p in tool.inputs if p.name in staged}
    values = {**runtime, **{p.name: None for p in tool.inputs if p.type in FILE_TYPES}, **paths}
    raws = {name: src["raw"] for name, src in staged.items() if "raw" in src} if isinstance(staged, Mapping) else {}
    in_artifacts = [{"name": k8s_name(name), "path": path, **({"raw": raws[name]} if name in raws else {})}
                    for name, path in paths.items()]       # a config's file is the template's own, like `files`
    in_artifacts += [{"name": f"file-{n}", "path": at(path), "raw": {"data": content}}
                     for n, (path, content) in enumerate(tool.files.items())]

    command = tool.command if tool.command is not None else (entrypoint(tool.image) if entrypoint else None)
    container: dict = {"image": tool.image}
    if command:
        container["command"] = list(command)
    container["args"] = tool.argv(values)
    container["workingDir"] = tool.workdir
    env = [{"name": k, "value": fill(v, values)} for k, v in tool.env.items()]
    container["resources"] = resources(tool)
    container["volumeMounts"] = [{"name": "work", "mountPath": tool.workdir}]
    volumes: list[dict] = [{"name": "work", "emptyDir": {}}]
    template: dict = {"name": f"step-{step.name}"}
    if list(reads):
        if reader is None:
            raise UnsupportedForArgo(f"step {step.name}: reading the bucket in place needs render's reader")
        more_volumes, init, aws_env, mounts = reader_parts(reader)
        names = {e["name"] for e in aws_env}
        # in a step that reads with vended keys the tool sets no AWS_* (nor the other names above)
        env = [e for e in env if not e["name"].startswith("AWS_") and e["name"] not in names] + aws_env
        volumes += more_volumes
        container["volumeMounts"] += mounts
        template["initContainers"] = init
    if env:
        container["env"] = env

    return {
        **template,
        "inputs": {"artifacts": in_artifacts},
        "outputs": {"artifacts": [output_artifact(p, at(p.path), archives or {}, formats[p.name],
                                                  (linked or {}).get(p.name), p.name in set(in_place),
                                                  (gc or {}).get(p.name))
                                  for p in tool.outputs if p.type in FILE_TYPES]},
        "volumes": volumes,
        "container": container,
    }


MEMO_VERSION = "hydrowf-memo/1"                    # in every memo key: a new one invalidates them all
NO_KEY = object()


class HeldBy(NamedTuple):
    """An s3:// input inside a registered data source that no run wrote: its id@version, and the path below its
    location ("" for the whole). Keyed as a DataInput naming it is (memo_input), so a link and a data block share
    a key."""
    data: str
    path: str = ""


# What an s3:// input is, for memo keys: (the memo key of the step that wrote it, that step's output, the path
# below the output's location, "" for the whole output), or HeldBy a registered data source no run wrote.
# hydrowf-ogc gives it from the data source whose location covers the input; None when there is none. Equal keys
# must mean equal bytes, and core checks neither answer, so the caller's service answers HeldBy only for hosted
# data no run wrote, that no user can write over (platform/...), that the caller may use as a data block, with
# path "" only when the input's key is exactly the data source's location (what a data block on it stages).
InputKey = Callable[[str], "tuple[str, str, str] | HeldBy | None"]


def memo_value(param: Parameter, value: ParamValue | None) -> ParamValue | None:
    """A value as the tool hears it: an int on a float parameter is that float (fill writes 1 and 1.0 alike)."""
    if isinstance(value, list):
        return [memo_value(param, item) for item in value]
    if param.type == "float" and isinstance(value, int) and not isinstance(value, bool):
        return float(value)
    return value


def memo_input(param: Parameter, src: object, values: Mapping[str, ParamValue | None], keys: Mapping[str, str],
               input_key: InputKey | None, configs: Mapping[tuple[str, str], Config] | None = None,
               chosen: Mapping[str, Config] | None = None, input_types: Mapping[str, str] | None = None,
               schema_of: Mapping[str, EntryRef] | None = None) -> object:
    """What one input parameter contributes to its step's memo key, or NO_KEY when it makes the step keyless. An
    s3:// input naming a whole output counts as a link to it (the same bytes, the same entry); a file inside
    one adds its path; one inside a registered data source no run wrote (HeldBy) counts as a DataInput naming it
    does. A config counts by its value's hash (config_hash): the bytes the tool reads, as a config or a file."""
    if reads_config(param, src, input_types or {}):
        config = step_config(param.name, param, src, configs or {}, chosen or {},
                             accepted_schemas(param, schema_of or {}) or [])
        return {"config": config_hash(config) if config else None}
    if isinstance(src, DataInput):
        return {"data": f"{src.data.id}@{src.data.version}"}
    if isinstance(src, Link):
        upstream = keys.get(src.step)
        return {"link": upstream, "output": src.output} if upstream else NO_KEY
    if isinstance(src, Value):
        return {"value": memo_value(param, src.value)}
    if isinstance(src, PipelineInput):
        value = values[src.input]
        if value is None or (param.type not in FILE_TYPES and param.type != "dataset"):
            return {"value": memo_value(param, value)}
        found = input_key(value) if input_key else None
        if not found:
            return NO_KEY
        if isinstance(found, HeldBy):
            return {"data": found.data, **({"path": found.path} if found.path else {})}
        key, output, path = found
        return {"link": key, "output": output, **({"path": path} if path else {})}
    return {"value": memo_value(param, param.default)}


def step_keys(pipeline: Pipeline, entries: Iterable[Entry], inputs: Mapping[str, ParamValue],
              input_key: InputKey | None = None) -> dict[str, str]:
    """Step name -> its memo key (hydrowf-core design user-data.md 8.1), for the steps that have one: the
    sha256 of a canonical JSON of the tool's id@version, each input (its resolved value; a data source's
    id@version; the upstream step's key and output; for an s3:// input, what `input_key` says wrote it) and the
    datatype each file or directory output is written as (with its version when known). A step whose tool
    isn't `memoizable`, or that reads anything without a key (a keyless s3:// input, a keyless upstream step),
    has none, nor do the steps downstream of it. Equal keys mean equal bytes, as far as the tools' authors
    say. BadInputs for inputs render would refuse, UnsupportedForArgo for a config the step can't take."""
    entries = list(entries)
    tools = {(x.id, x.version): x for x in entries if isinstance(x, Tool)}
    latest = latest_datatypes(entries)
    config_inputs(pipeline, pipeline_values(pipeline, inputs), entries)     # errors name the inputs as given
    pipeline, inputs, _ = fan_out(pipeline, inputs)
    values = pipeline_values(pipeline, inputs)
    check_input_patterns(pipeline, values, tools, datatype_patterns(entries), datatype_holds(entries))
    configs = {(x.id, x.version): x for x in entries if isinstance(x, Config)}
    chosen = config_inputs(pipeline, values, entries)
    input_types = {param.name: param.type for param in pipeline.inputs}
    schema_of = datatype_schemas(entries)
    steps = {s.name: s for s in pipeline.steps}
    keys: dict[str, str] = {}
    for name in pipeline.order():
        step = steps[name]
        tool = tools.get(step.tool.key())
        if tool is None or not tool.memoizable:
            continue
        memo_inputs = {}
        for param in tool.inputs:
            entry = memo_input(param, step.inputs.get(param.name), values, keys, input_key, configs, chosen,
                               input_types, schema_of)
            if entry is NO_KEY:
                break
            memo_inputs[param.name] = entry
        else:
            formats = {}
            for param in tool.outputs:
                if param.type in FILE_TYPES and (fmt := chosen_format(step, param)):
                    formats[param.name] = f"{fmt}@{latest[fmt].version}" if fmt in latest else fmt
            body = {"memo": MEMO_VERSION, "tool": f"{tool.id}@{tool.version}", "inputs": memo_inputs,
                    "formats": formats}
            canonical = json.dumps(body, sort_keys=True, separators=(",", ":"), ensure_ascii=False)
            keys[name] = hashlib.sha256(canonical.encode()).hexdigest()
    return keys


@dataclass(frozen=True)
class Reuse:
    """What a run with reused outputs leaves out and records (reuse_plan)."""
    skipped: frozenset[str] = frozenset()      # steps not run: reused ones, and those only they read from
    keep: tuple[str, ...] = ()                 # the keep list without the reused outputs
    cached: dict[str, str] = field(default_factory=dict)            # "<step>/<output>" -> id@version reused
    cached_outputs: dict[str, str] = field(default_factory=dict)    # pipeline output -> id@version reused


def reuse_plan(pipeline: Pipeline, tools: Mapping[tuple[str, str], Tool],
               data: Mapping[tuple[str, str], DataSource | DataType], keep: Iterable[str],
               memo_keys: Mapping[str, str], hits: Mapping[str, Mapping[str, EntryRef]]) -> Reuse:
    """Check `memo_keys` and `hits` against the pipeline, and plan the run: a reused output must be a data source
    in `data`, of the datatype its step writes there, whose produced_by is that step's memo key and that
    output; every output the run needs from a reused step (a pipeline output, a kept one, one a running step
    reads) must be reused. A step is skipped when it is reused, or when every step that reads it is skipped
    and nothing else needs it (none of its outputs is a pipeline output or kept). ValueError otherwise."""
    steps = {s.name: s for s in pipeline.steps}
    if bad := sorted(step for step, key in memo_keys.items() if step not in steps or not MEMO_KEY.fullmatch(key)):
        raise ValueError(f"memo keys for steps the pipeline doesn't have, or not sha256: {', '.join(bad)}")
    if unknown := sorted(set(hits) - set(steps)):
        raise ValueError(f"reused steps the pipeline doesn't have: {', '.join(unknown)}")
    keep_strategies(pipeline, tools, list(keep))      # a bad keep name is BadInputs, reused step or not
    cached = {}
    for step_name, outputs in hits.items():
        step = steps[step_name]
        tool = tools.get(step.tool.key())
        if tool is None:
            raise ValueError(f"step {step_name}: {step.tool.id}@{step.tool.version} is not a registered tool")
        params = {p.name: p for p in tool.outputs}
        for output, ref in outputs.items():
            where = f"{step_name}.{output}"
            param = params.get(output)
            if param is None or param.type not in FILE_TYPES:
                raise ValueError(f"{where} isn't a file or directory output of its tool")
            entry = data.get(ref.key())
            if not isinstance(entry, DataSource):
                raise ValueError(f"{where}: {ref.id}@{ref.version} isn't a data source given to render")
            if entry.type.id != chosen_format(step, param):
                raise ValueError(f"{where}: {ref.id}@{ref.version} is {entry.type.id}, not what the step writes")
            produced = entry.produced_by
            if produced is None or produced.key is None or produced.key != memo_keys.get(step_name) \
                    or produced.output != output:
                raise ValueError(f"{where}: {ref.id}@{ref.version} wasn't written by a step of this memo key "
                                 "as this output")
            cached[f"{step_name}/{output}"] = f"{ref.id}@{ref.version}"
    cached_outputs = {}
    for out, link in pipeline.outputs.items():
        if link.step in hits:
            if f"{link.step}/{link.output}" not in cached:
                raise ValueError(f"output {out} comes from {link.step}.{link.output}, reused without it")
            cached_outputs[out] = cached[f"{link.step}/{link.output}"]
    kept = []
    for ref in keep:                                    # keep_strategies checks every name left
        if isinstance(ref, str) and ref in cached:
            continue                                    # a reused output is kept already
        if isinstance(ref, str) and ref.partition("/")[0] in hits:
            raise ValueError(f"keep {ref}: its step is reused, and this output with it isn't")
        kept.append(ref)
    readers: dict[str, set[str]] = {name: set() for name in steps}
    for step in pipeline.steps:
        for src in step.inputs.values():
            if isinstance(src, Link):
                readers[src.step].add(step.name)
    needed = {link.step for link in pipeline.outputs.values()} | {
        ref.partition("/")[0] for ref in kept if isinstance(ref, str)}
    skipped = set(hits)
    for name in reversed(pipeline.order()):             # readers come after: decided first
        if name not in skipped and name not in needed and readers[name] and readers[name] <= skipped:
            skipped.add(name)
    return Reuse(frozenset(skipped), tuple(kept), cached, cached_outputs)


def reused(step: Step, hits: Mapping[str, Mapping[str, EntryRef]]) -> Step:
    """`step` with its links to reused steps (`hits`) as {data: ...} sources: the entry reused for that
    output. ValueError for a link to a reused step's output that has no entry."""
    inputs = {}
    for param, src in step.inputs.items():
        if isinstance(src, Link) and src.step in hits:
            entry = hits[src.step].get(src.output)
            if entry is None:
                raise ValueError(f"step {step.name} reads {src.step}.{src.output}, which was reused without it")
            src = DataInput(data=entry)
        inputs[param] = src
    return step.model_copy(update={"inputs": inputs})


def render(pipeline: Pipeline, entries: Iterable[Entry], inputs: Mapping[str, ParamValue],
           entrypoint: Entrypoint | None = None, name: str | None = None,
           labels: Mapping[str, str] | None = None, keep_days: int | None = None,
           reader: Reader | None = None, owner: str | None = None, keep: Iterable[str] = (),
           memo_keys: Mapping[str, str] | None = None, hits: Mapping[str, Mapping[str, EntryRef]] | None = None,
           draft: bool = False) -> dict:
    """An Argo Workflow that runs `pipeline` once with `inputs`.

    `entries` must contain the steps' tools (registry.check has passed on them). `entrypoint(image)`
    gives the ENTRYPOINT of images whose tool leaves `command` empty. `name` names the workflow (the
    caller's id for the run, e.g. a pygeoapi job id); without it Argo generates `<ns>-<name>-xxxxx` (the
    API server cuts the prefix to 58 characters).
    Argo copies the name into a pod label, so keep it a DNS name of 63 characters or less.
    `labels` are the caller's own workflow labels (e.g. who submitted the run); they can't replace
    hydrowf/namespace, hydrowf/pipeline (the pipeline id's two halves), hydrowf/version or hydrowf/draft.

    `draft` runs a pipeline that isn't published (the caller has checked it as registry.check would): no
    hydrowf/version label, so no lookup ever finds a published pipeline for it, but hydrowf/draft (the run hash's
    first 12 characters), and the annotations hydrowf/draft (run_hash) and hydrowf/draft-body (the pipeline as
    given, draft_body): the run's only record of what it ran. A body over MAX_DRAFT_BODY is BadInputs.

    `reader` lets dataset parameters read our bucket in place (Reader); without it such a pipeline is refused.

    `owner` (the user's id, one plain key part) stores every output under users/<owner>/runs/<run>/<step>/;
    it needs `name`, a DNS label (it is a key part, and the job in ProducedBy). `keep` ("<step>/<output>",
    BadInputs for one that isn't a step's file or directory output) names the outputs that outlive the run;
    it needs `owner`, so what is never collected is in the owner's space. Keys are by step name: `argo retry`
    of a failed run writes a step's outputs to the same keys again, and an intermediate output collected when
    the run failed (OnWorkflowCompletion) can't feed the retried steps.

    Deleting the workflow deletes its output artifacts and archived logs too (artifactGC). With
    `keep_days`, Argo deletes the workflow, and so its outputs, that many days after it finishes.

    `memo_keys` (step_keys) are recorded in hydrowf/step-keys. `hits` (step -> {output: data source}) are steps
    whose outputs are reused, not run (memoization): they are left out, the later steps read the reused entries
    as {data: ...} sources (they must be in `entries`), and hydrowf/cached and hydrowf/cached-outputs record
    them, and hydrowf/skipped the steps not run because only reused steps read from them. Every output the
    pipeline needs from a reused step must have an entry (ValueError otherwise); a `keep` of one is dropped (it
    is kept already). hydrowf/formats still gives a reused pipeline output's datatype at its latest version: the
    reused entry's own is in hydrowf/cached-outputs. With every step reused, the workflow runs no pod: its
    entrypoint is a suspend of 0 seconds, so the job still exists, done at once.
    """
    if name in (PLATFORM_PREFIX.rstrip("/"), USERS_PREFIX.rstrip("/"), UPLOADS_PREFIX.rstrip("/")):
        raise ValueError(f"a workflow can't be named {name!r}: its outputs would land under {name}/")
    if owner is not None:
        if not isinstance(owner, str) or not OWNER.fullmatch(owner) or owner in (".", ".."):
            raise ValueError(f"owner {owner!r}: one plain key part (A-Z a-z 0-9 . _ -)")
        if not name:
            raise ValueError("an owner's run needs a name: its outputs are stored under users/<owner>/runs/<name>/")
        try:
            RUN_NAME_RULE.validate_python(name)
        except ValidationError:
            raise ValueError(f"an owner's run name {name!r}: a DNS label (a-z 0-9 -, at most 63)") from None
    elif list(keep):
        raise ValueError("keep needs an owner: what is never collected must be in the owner's space")
    if keep_days is not None and (isinstance(keep_days, bool) or not isinstance(keep_days, int)
                                  or not 1 <= keep_days <= MAX_KEEP_DAYS):
        raise ValueError(f"keep_days={keep_days!r}: a whole number of days, 1 to {MAX_KEEP_DAYS}")
    extra = check_labels(labels or {})
    if reserved := sorted(set(extra) & set(RESERVED_LABELS)):
        raise ValueError(f"{', '.join(reserved)}: render() sets these labels itself")
    body = draft_body(pipeline) if draft else ""        # as given: fan_out below rewrites `pipeline`
    if len(body.encode()) > MAX_DRAFT_BODY:
        raise BadInputs(f"the pipeline is {-(-len(body.encode()) // 1024)} KiB: a draft runs at most "
                        f"{MAX_DRAFT_BODY // 1024} KiB; publish it to run it")
    hashed = run_hash(pipeline) if draft else ""
    entries = list(entries)
    tools = {(x.id, x.version): x for x in entries if isinstance(x, Tool)}
    archives = output_archives(entries)
    data = {(x.id, x.version): x for x in entries if isinstance(x, (DataSource, DataType))}
    given = pipeline_values(pipeline, inputs)       # as the caller gave them: what hydrowf/inputs records
    config_inputs(pipeline, given, entries)         # errors name the inputs as given, not fan_out's copies
    pipeline, inputs, branches = fan_out(pipeline, inputs)
    keep = fanned_keep(keep, branches)
    values = pipeline_values(pipeline, inputs)
    check_input_patterns(pipeline, values, tools, datatype_patterns(entries), datatype_holds(entries))
    configs = {(x.id, x.version): x for x in entries if isinstance(x, Config)}
    chosen = config_inputs(pipeline, values, entries)
    steps = {s.name: s for s in pipeline.steps}
    hits = {step: dict(outputs) for step, outputs in (hits or {}).items()}
    plan = reuse_plan(pipeline, tools, data, list(keep), dict(memo_keys or {}), hits) if hits else None
    if plan is None and memo_keys:
        reuse_plan(pipeline, tools, data, (), dict(memo_keys), {})      # the keys are checked all the same
    skipped = plan.skipped if plan else frozenset()
    keep = list(plan.keep) if plan else list(keep)
    templates, tasks = [], []
    reads: dict[str, list[str]] = {}                # step -> the keys it reads in place
    input_types = {param.name: param.type for param in pipeline.inputs}
    schema_of = datatype_schemas(entries)
    links_in_place = {(s, out) for s, out in in_place_links(pipeline, tools) if s not in skipped}
    gc = keep_strategies(pipeline, tools, list(keep))
    if links_in_place and not name:
        step, output = min(links_in_place)
        raise UnsupportedForArgo(f"reading step {step}'s output {output} in place needs the workflow's name "
                                 "(render's name): the reading step's argument and read keys name its key")
    linked: dict[tuple[str, str], str] = {}         # (step, output) -> its key, for the steps that read it
    written = 0                                     # bytes of config files, all steps
    used_configs: dict[str, str] = {}               # "<step>/<param>" -> the config's id@version
    for step_name in pipeline.order():
        if planned := tools.get(steps[step_name].tool.key()):   # run or reused: its configs made what the run has
            for param in planned.inputs:
                src = steps[step_name].inputs.get(param.name)
                if reads_config(param, src, input_types) and (config := step_config(
                        f"step {step_name}.{param.name}", param, src, configs, chosen,
                        accepted_schemas(param, schema_of) or [])):
                    used_configs[f"{step_name}/{param.name}"] = f"{config.id}@{config.version}"
        if step_name in skipped:                    # reused, or only reused steps read it: not run
            continue
        step = reused(steps[step_name], hits)
        tool = tools.get(step.tool.key())
        if tool is None:
            raise UnsupportedForArgo(f"step {step_name}: {step.tool.id}@{step.tool.version} is not a registered tool")
        if "argo" not in tool.runs_on:
            raise UnsupportedForArgo(f"step {step_name}: {tool.id} does not run on argo")
        scalars, artifacts, step_reads = task_inputs(step, tool, values, data, reader, input_types, linked, configs,
                                                     chosen, schema_of)
        ours = f"s3://{reader.bucket}/" if reader else ""
        if step_reads and any(isinstance(v, str) and v.startswith("s3://") and not v.startswith(ours)
                              for x in scalars.values() for v in (x if isinstance(x, list) else [x])):
            # the step's S3 endpoint and keys are ours: an external s3:// source would go to our endpoint
            raise UnsupportedForArgo(f"step {step_name}: a step that reads our bucket in place can't also read "
                                     "another s3:// bucket")
        read_later = {out for s, out in links_in_place if s == step_name}
        if owner:                                   # every output, at a key render names
            prefixes = {p.name: linked_prefix(name, step_name, owner) for p in tool.outputs if p.type in FILE_TYPES}
        else:
            prefixes = {out: linked_prefix(name, step_name) for out in read_later}
        template = container_template(step, tool, scalars, artifacts, entrypoint, archives, reader, step_reads,
                                      prefixes, read_later,
                                      {out: strategy for (s, out), strategy in gc.items() if s == step_name})
        linked.update(linked_keys(template, step_name, read_later))   # the keys the later steps will read
        templates.append(template)
        if step_reads:
            reads[step_name] = step_reads
        task: dict = {"name": step_name, "template": f"step-{step_name}"}
        deps = sorted({src.step for src in step.inputs.values() if isinstance(src, Link)})
        if deps:
            task["dependencies"] = deps
        step_written = sum(len(src["raw"]["data"].encode()) for src in artifacts.values() if "raw" in src)
        written += step_written
        if written > MAX_CONFIG_FILES:              # each step carries its own copy
            raise UnsupportedForArgo(f"the run's config files come to {written} bytes: at most {MAX_CONFIG_FILES}")
        passed = {n: src for n, src in artifacts.items() if "raw" not in src}     # raw ones are the template's
        if passed:
            task["arguments"] = {"artifacts": [{"name": k8s_name(n), **src} for n, src in passed.items()]}
        tasks.append(task)
    if len(set(used_configs.values())) > MAX_CONFIGS_USED:      # what its outputs' produced_by can name
        raise UnsupportedForArgo(f"the run uses {len(set(used_configs.values()))} configs: at most {MAX_CONFIGS_USED}")

    outputs = {out: f"{link.step}/{k8s_name(link.output)}" for out, link in pipeline.outputs.items()
               if link.step not in hits}
    formats = output_formats(pipeline, entries)
    dag = {"tasks": tasks, **({"failFast": False} if branches else {})}    # a failed branch stops only itself
    main = {"name": "main", "dag": dag} if tasks else {"name": "main", "suspend": {"duration": "0"}}
    used = json.dumps(given)
    workflow = {
        "apiVersion": "argoproj.io/v1alpha1",
        "kind": "Workflow",
        "metadata": {
            **({"name": name} if name else {"generateName": f"{pipeline.id.replace('/', '-')}-"}),
            "labels": {**extra, "hydrowf/namespace": namespace_of(pipeline.id),
                       "hydrowf/pipeline": name_of(pipeline.id),
                       **({"hydrowf/draft": hashed[:12]} if draft else {"hydrowf/version": pipeline.version})},
            "annotations": {
                "hydrowf/outputs": json.dumps(outputs),       # pipeline output -> task/artifact
                "hydrowf/formats": json.dumps(formats),       # pipeline output -> datatype id@version
                # <step>/<output> -> datatype id@version, for every step output; and the outputs kept
                "hydrowf/step-formats": json.dumps(step_formats(pipeline, tools, latest_datatypes(entries))),
                "hydrowf/keep": json.dumps(sorted(f"{s}/{o}" for (s, o), g in gc.items() if g == "Never")),
                **({"hydrowf/reads": json.dumps(reads)} if reads else {}),   # step -> keys it reads in place
                **({"hydrowf/step-keys": json.dumps(dict(memo_keys))} if memo_keys else {}),   # step -> memo key
                **({"hydrowf/configs": json.dumps(used_configs)} if used_configs else {}),   # step/param -> config
                **({"hydrowf/branches": json.dumps(branches)} if branches else {}),   # step copy -> step, config
                **({"hydrowf/inputs": used} if len(used) <= MAX_INPUTS_RECORD else {}),     # input -> its value
                **({"hydrowf/draft": hashed, "hydrowf/draft-body": body} if draft else {}),   # what a draft ran
                # "<step>/<output>" -> the data source reused for it; pipeline output -> the same
                **({"hydrowf/cached": json.dumps(plan.cached),
                    "hydrowf/cached-outputs": json.dumps(plan.cached_outputs),
                    # not run because only reused steps read from them (not reused themselves)
                    "hydrowf/skipped": json.dumps(sorted(plan.skipped - set(hits)))} if plan else {}),
            },
        },
        "spec": {
            "entrypoint": "main",
            "artifactGC": {"strategy": "OnWorkflowDeletion"},
            **({"ttlStrategy": {"secondsAfterCompletion": keep_days * 86400}} if keep_days is not None else {}),
            "templates": [main] + templates,
        },
    }
    record = sum(len(k.encode()) + len(v.encode()) for k, v in workflow["metadata"]["annotations"].items())
    if record > MAX_ANNOTATIONS:        # say it here, not as the API server's opaque 422 at submit
        raise UnsupportedForArgo(f"the run's record is {-(-record // 1024)} KiB: Argo keeps at most "
                                 f"{MAX_ANNOTATIONS // 1024} KiB (fewer configs, or a smaller pipeline)")
    return workflow

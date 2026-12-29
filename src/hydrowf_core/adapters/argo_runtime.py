"""Submit Argo Workflows and read their status and outputs (needs the `argo` extra: Hera's API client).

    runtime = ArgoRuntime("https://argo-server:2746", bucket="my-bucket")
    name = runtime.submit(render(pipeline, entries, inputs))
    runtime.status(name)      # RunStatus(phase="Running", steps={"preprocess": "Running"}, ...)
    runtime.outputs(name)     # {"run": "s3://my-bucket/<name>/<pod>/ngen-run.tgz"} once the step succeeded
    runtime.step_outputs(name)   # {"run/ngen_run": "s3://..."}: every step's outputs, intermediate ones too
    runtime.list("hydrowf/ngiab-simulation")   # [RunStatus, ...] of that pipeline's runs (all without it)
    runtime.suspend(name)     # no new step starts; a running one finishes and uploads its outputs
    runtime.resume(name)      # carries on at the next step
    runtime.stop(name)        # ends a run (Failed) without collecting the outputs it kept
    runtime.delete(name)

The bucket is the cluster's artifact repository bucket: Argo records only the key of each output.
"""
from __future__ import annotations

import json
import math
from collections.abc import Mapping
from dataclasses import dataclass, field
from datetime import datetime

from hera.exceptions import InternalServerError, NotFound
from hera.workflows import WorkflowsService
from hera.workflows import models as m

from hydrowf_core.adapters.argo import check_labels
from hydrowf_core.models.entries import (ENTRY_ID, MEMO_KEY, ParamValue, Pipeline, k8s_name, name_of, namespace_of,
                                         plain_key_parts)

FINISHED = ("Succeeded", "Failed", "Error")
DONE = ("Succeeded", "Skipped", "Omitted")          # step phases that count toward progress
BUSY = ("Pending", "Running")                       # step phases of a pod still at work
# Argo's message for a run ended by stop(), whatever message the stop request carried (v4.1.6)
STOPPED = "Stopped with strategy 'Stop'"


@dataclass(frozen=True)
class RunStatus:
    name: str
    phase: str                            # Pending, Running, Succeeded, Failed or Error
    message: str = ""                     # Argo's reason when a run fails
    steps: dict[str, str] = field(default_factory=dict)    # step (task) name -> phase
    pipeline: str = ""                    # the pipeline's id, <ns>/<name>, from the two labels render() sets
    created_at: datetime | None = None
    started_at: datetime | None = None
    finished_at: datetime | None = None
    progress: str = ""                    # "<done>/<total>" of the planned steps, e.g. "2/3"
    labels: dict[str, str] = field(default_factory=dict)   # the workflow's labels, render()'s and the caller's
    # pipeline output -> the datatype it was written as, "id@version" (render()'s hydrowf/formats); {} for
    # runs rendered before formats
    formats: dict[str, str] = field(default_factory=dict)
    # "<step>/<output>" -> the datatype it was written as, for every step output (hydrowf/step-formats); {}
    # for runs rendered before it
    step_formats: dict[str, str] = field(default_factory=dict)
    # the "<step>/<output>" outputs kept past the run (hydrowf/keep); None for runs rendered before it
    keep: list[str] | None = None
    # step -> the keys it reads in place (render()'s hydrowf/reads): what a step's read keys may cover
    reads: dict[str, list[str]] = field(default_factory=dict)
    # step -> its memo key (render()'s hydrowf/step-keys): what a kept output published from it is keyed by
    step_keys: dict[str, str] = field(default_factory=dict)
    # "<step>/<output>" -> the data source reused for it, id@version (hydrowf/cached): steps not run
    cached: dict[str, str] = field(default_factory=dict)
    # pipeline output -> the data source reused for it, id@version (hydrowf/cached-outputs)
    cached_outputs: dict[str, str] = field(default_factory=dict)
    # steps not run because only reused steps read from them (hydrowf/skipped)
    skipped: list[str] = field(default_factory=list)
    # "<step>/<param>" -> the config it read, id@version (render()'s hydrowf/configs); {} without configs
    configs: dict[str, str] = field(default_factory=dict)
    # step copy -> {"step": the pipeline's step, "config": the config it runs with} (hydrowf/branches, fan_out)
    branches: dict[str, dict[str, str]] = field(default_factory=dict)
    # pipeline input -> the value the run used (render()'s hydrowf/inputs); None when not recorded (a run
    # rendered before it, or values too long to record)
    inputs: dict[str, ParamValue | None] | None = None
    # a draft run (render(draft=True)): its run hash (hydrowf/draft), "" for a published pipeline's run; and the
    # pipeline it ran as JSON (hydrowf/draft-body), read by `draft` only when asked (a job list needs only the hash)
    draft_hash: str = ""
    draft_body: str = ""
    uid: str = ""                         # the Workflow object's uid (its step pods' controlling owner)
    # step -> (the name of the pod Argo made for it, that node's phase): what a pod claiming to be a step
    # must match (Argo's pod naming v2: <workflow>-<template>-<node id's hash>)
    step_pods: dict[str, tuple[str, str]] = field(default_factory=dict)
    suspended: bool = False               # suspend()ed and not resume()d (the workflow's spec.suspend)
    # a suspended run with no step at work: since when (see paused_since()); None otherwise
    paused_since: datetime | None = None

    @property
    def draft(self) -> Pipeline | None:
        """The pipeline a draft run ran; None for a published pipeline's run, or a body that no longer validates."""
        if not self.draft_hash:
            return None
        try:
            return Pipeline.model_validate_json(self.draft_body)
        except ValueError:
            return None

    @property
    def finished(self) -> bool:
        return self.phase in FINISHED

    @property
    def stopped(self) -> bool:
        """Ended by stop(), rather than by a step failing or by delete()'s terminate."""
        return self.finished and self.message.startswith(STOPPED)


class ArgoRuntime:
    def __init__(self, host: str, bucket: str, namespace: str = "argo", token: str | None = None,
                 verify_ssl: bool = True, service: WorkflowsService | None = None):
        self.bucket = bucket
        self.namespace = namespace
        self.service = service or WorkflowsService(host=host, namespace=namespace, token=token,
                                                   verify_ssl=verify_ssl)

    def submit(self, workflow: dict) -> str:
        """Create the workflow (render()'s dict) and return its generated name."""
        request = m.WorkflowCreateRequest(workflow=m.Workflow.model_validate(workflow))
        return self.service.create_workflow(request, namespace=self.namespace).metadata.name

    def _get(self, name: str) -> m.Workflow:
        """The workflow `name`; NotFound, as Argo's own, for one being deleted: see being_deleted()."""
        workflow = self.service.get_workflow(name=name, namespace=self.namespace)
        if being_deleted(workflow):
            raise NotFound(f"workflow {name} is being deleted")
        return workflow

    def status(self, name: str) -> RunStatus:
        return run_status(self._get(name))

    def list(self, pipeline: str | None = None, labels: Mapping[str, str] | None = None) -> list[RunStatus]:
        """The runs render() made (they carry the hydrowf/pipeline label), newest first; only
        `pipeline`'s runs (an id, <ns>/<name>) when it is given, and only those carrying every one of `labels`."""
        if pipeline:                    # an entry id: a bare name (pre-namespace) would match nothing, silently
            pipeline = ENTRY_ID.validate_python(pipeline)
            namespace, name = namespace_of(pipeline), name_of(pipeline)
            check_labels({"hydrowf/namespace": namespace, "hydrowf/pipeline": name})
            selector = [f"hydrowf/namespace={namespace}", f"hydrowf/pipeline={name}"]
        else:
            selector = ["hydrowf/pipeline"]
        selector += [f"{key}={value}" for key, value in check_labels(labels or {}).items()]
        workflow_list = self.service.list_workflows(namespace=self.namespace, label_selector=",".join(selector))
        runs = [run_status(workflow) for workflow in workflow_list.items or [] if not being_deleted(workflow)]

        runs.sort(key=lambda run: (run.created_at is not None, run.created_at), reverse=True)
        return runs

    def delete(self, name: str) -> None:
        """Stop the workflow if it is still running, then delete it. Its pods go with it, and its
        artifacts too when render() wrote it: Argo deletes them afterwards, in a pod (artifactGC).
        If that fails, the workflow stays, being deleted, until its artifact-gc finalizer is removed. A run
        being deleted is gone already: NotFound, as for every read (being_deleted()).

        A run is terminated first because Argo collects artifacts only once a run has completed: a
        running workflow that is only deleted waits on its artifact-gc finalizer and keeps running,
        steps and all, until it ends on its own. Argo refuses to terminate a completed run (a 500),
        so a run that finishes between the status check and the terminate is deleted all the same.
        """
        if not self.status(name).finished:
            try:
                self.service.terminate_workflow(
                    name=name, req=m.WorkflowTerminateRequest(name=name, namespace=self.namespace),
                    namespace=self.namespace)
            except InternalServerError:
                if not self.status(name).finished:      # not the race: a real failure
                    raise
        self.service.delete_workflow(name=name, namespace=self.namespace)

    def suspend(self, name: str) -> None:
        """Start no new step. A step already running finishes and uploads its outputs; the run stays Running,
        and nothing is collected, until resume() or stop()."""
        self.service.suspend_workflow(
            name=name, req=m.WorkflowSuspendRequest(name=name, namespace=self.namespace), namespace=self.namespace)

    def resume(self, name: str) -> None:
        """Carry a suspended run on at its next step; the steps that finished aren't run again."""
        self.service.resume_workflow(
            name=name, req=m.WorkflowResumeRequest(name=name, namespace=self.namespace), namespace=self.namespace)

    def stop(self, name: str) -> None:
        """End a run: it fails (RunStatus.stopped), and its finish time starts the retention clock. Unlike
        delete()'s terminate it still runs exit handlers; its kept outputs stay, the rest follow artifactGC.
        Argo replaces the reason with STOPPED, so the caller keeps its own. A run that completes before the stop
        lands (Argo refuses with a 500, as for delete()'s terminate) is left as it ended."""
        try:
            self.service.stop_workflow(
                name=name, req=m.WorkflowStopRequest(name=name, namespace=self.namespace),
                namespace=self.namespace)
        except InternalServerError:
            if not self.status(name).finished:          # not the race: a real failure
                raise

    def outputs(self, name: str) -> dict[str, str]:
        """Pipeline output name -> s3://<bucket>/<key>, for each output whose step has succeeded.

        render() writes the annotation hydrowf/outputs = {"<output>": "<task>/<artifact>"}. Each Pod
        node's display_name is its task name, and node.outputs.artifacts lists what it uploaded
        (artifact.name, artifact.s3.key).
        """
        wf = self._get(name)
        keys = succeeded_keys(wf)
        found: dict[str, str] = {}
        for output, ref in outputs_of(wf.metadata.annotations or {}).items():
            task, artifact = ref.split("/", 1)
            if key := keys.get((task, artifact)):
                found[output] = f"s3://{self.bucket}/{key}"
        return found

    def step_outputs(self, name: str) -> dict[str, str]:
        """"<step>/<output>" -> s3://<bucket>/<key>, for every step output the run recorded (render()'s
        hydrowf/step-formats) whose step has succeeded: pipeline outputs and intermediate ones. {} for a run
        rendered before step-formats. An output collected since (an intermediate one nobody kept, once the
        run completed) is listed all the same: Argo keeps the key, not whether the object is still there."""
        wf = self._get(name)
        keys = succeeded_keys(wf)
        found: dict[str, str] = {}
        for ref in step_formats_of(wf.metadata.annotations or {}):
            step, output = ref.split("/", 1)
            if key := keys.get((step, k8s_name(output))):
                found[ref] = f"s3://{self.bucket}/{key}"
        return found


def output_key(key: object, run: str, step: str, artifact: str) -> bool:
    """Whether `key` is where render() stores `step`'s output `artifact` in run `run`: a plain key, at
    users/<owner>/runs/<run>/<step>/<artifact>/… (an owner's run), <run>/<step>/<artifact>/… (read in place
    without an owner) or <run>/<pod>/<artifact>[.tgz|/…] (Argo's default). Anyone who may edit workflows
    could change a status's keys, and callers delete and publish at them."""
    parts = plain_key_parts(key) if isinstance(key, str) else None
    if parts is None:
        return False
    folder = key.endswith("/")                 # a directory output: the folder itself, "/" and all
    if parts[0] == "users":
        return parts[2:6] == ["runs", run, step, artifact] and (len(parts) >= 7 or len(parts) == 6 and folder)
    return len(parts) >= 3 and parts[0] == run and run != "platform" and (
        parts[2] == artifact and (len(parts) >= 4 or folder) or parts[2] == f"{artifact}.tgz" and len(parts) == 3)


def succeeded_keys(wf: m.Workflow) -> dict[tuple[str, str], str]:
    """(step, artifact name) -> its key, for every artifact of every succeeded step whose key is where
    render() puts it (output_key); unfinished steps have no outputs yet."""
    found = {}
    for node in ((wf.status and wf.status.nodes) or {}).values():
        if node.type != "Pod" or node.phase != "Succeeded" or not node.outputs:
            continue
        for artifact in node.outputs.artifacts or []:
            key = artifact.s3.key if artifact.s3 else None
            if output_key(key, wf.metadata.name, node.display_name, artifact.name):
                found[(node.display_name, artifact.name)] = key
    return found


def time(t: m.Time | None) -> datetime | None:
    return t.root if t is not None else None


def plan(wf: m.Workflow) -> list[str]:
    """The task names of the workflow's entrypoint DAG: every step render() planned, including the
    ones Argo hasn't created a node for yet. [] for a workflow without a DAG entrypoint."""
    spec = wf.spec
    main = next((t for t in spec.templates or [] if t.name == spec.entrypoint), None) if spec else None
    return [task.name for task in main.dag.tasks] if main and main.dag else []


def progress(steps: dict[str, str], planned: list[str], argo_progress: str) -> str:
    """Done over planned steps, as "<done>/<total>"; Argo's own progress when there is no plan.

    `steps` is step name -> phase for the steps that have a node (run_status's `steps`). A step is
    done when it did its work (Succeeded) or a `when:` condition left it out (Skipped, Omitted);
    a Failed step is finished but not done.
    """
    if not planned:
        return argo_progress
    done = sum(steps.get(step) in DONE for step in planned)
    return f"{done}/{len(planned)}"


def outputs_of(annotations: dict[str, str]) -> dict[str, str]:
    """The hydrowf/outputs annotation as {output: "<task>/<artifact>"}; {} when it is missing or isn't that
    shape, like formats_of."""
    try:
        found = json.loads(annotations.get("hydrowf/outputs", "{}"))
    except ValueError:
        return {}
    if not isinstance(found, dict) or not all(isinstance(k, str) and isinstance(v, str) and "/" in v
                                              for k, v in found.items()):
        return {}
    return found


def plain_key(key: object) -> bool:
    return isinstance(key, str) and plain_key_parts(key) is not None


def reads_of(annotations: dict[str, str]) -> dict[str, list[str]]:
    """The hydrowf/reads annotation as {step: [keys]}; {} when it is missing or isn't that shape, or any key
    isn't a plain key (no empty, `.` or `..` part). Read keys are scoped to it, so it is checked here again:
    render writes it, but anyone who may edit workflows could change it."""
    try:
        found = json.loads(annotations.get("hydrowf/reads", "{}"))
    except ValueError:
        return {}
    if not isinstance(found, dict) or not all(
            isinstance(step, str) and isinstance(keys, list) and keys and all(plain_key(k) for k in keys)
            for step, keys in found.items()):
        return {}
    return found


def formats_of(annotations: dict[str, str]) -> dict[str, str]:
    """The hydrowf/formats annotation as {output: "id@version"}; {} when it is missing or isn't that shape
    (render() writes it, but anyone who may edit workflows could change it)."""
    try:
        found = json.loads(annotations.get("hydrowf/formats", "{}"))
    except ValueError:
        return {}
    if not isinstance(found, dict) or not all(isinstance(k, str) and isinstance(v, str) and "@" in v
                                              for k, v in found.items()):
        return {}
    return found


def step_formats_of(annotations: dict[str, str]) -> dict[str, str]:
    """The hydrowf/step-formats annotation as {"<step>/<output>": "id@version"}; {} when it is missing or
    isn't that shape, like formats_of."""
    found = formats_of({"hydrowf/formats": annotations.get("hydrowf/step-formats", "{}")})
    return found if all(k.count("/") == 1 for k in found) else {}


def json_map(annotations: dict[str, str], name: str) -> dict[str, str]:
    """An annotation holding a JSON {text: text}; {} when it is missing or isn't that shape."""
    try:
        found = json.loads(annotations.get(name, "{}"))
    except ValueError:
        return {}
    if not isinstance(found, dict) or not all(isinstance(k, str) and isinstance(v, str) for k, v in found.items()):
        return {}
    return found


def skipped_of(annotations: dict[str, str]) -> list[str]:
    """hydrowf/skipped as [step]: the steps not run because only reused steps read from them; [] when it
    isn't that shape."""
    try:
        found = json.loads(annotations.get("hydrowf/skipped", "[]"))
    except ValueError:
        return []
    return found if isinstance(found, list) and all(isinstance(step, str) for step in found) else []


def step_keys_of(annotations: dict[str, str]) -> dict[str, str]:
    """hydrowf/step-keys as {step: sha256}; {} when it is missing or any value isn't a memo key (a published
    output carries it in produced_by: anyone who may edit workflows could change the annotation)."""
    found = json_map(annotations, "hydrowf/step-keys")
    return found if all(MEMO_KEY.fullmatch(v) for v in found.values()) else {}


def cached_of(annotations: dict[str, str]) -> dict[str, str]:
    """hydrowf/cached as {"<step>/<output>": "id@version"}; {} when it isn't that shape."""
    found = json_map(annotations, "hydrowf/cached")
    return found if all(k.count("/") == 1 and "@" in v for k, v in found.items()) else {}


def cached_outputs_of(annotations: dict[str, str]) -> dict[str, str]:
    """hydrowf/cached-outputs as {pipeline output: "id@version"}; {} when it isn't that shape."""
    found = json_map(annotations, "hydrowf/cached-outputs")
    return found if all("@" in v for v in found.values()) else {}


def branches_of(annotations: dict[str, str]) -> dict[str, dict[str, str]]:
    """hydrowf/branches as {step copy: {"step", "config"}}; {} when it is missing or isn't that shape."""
    try:
        found = json.loads(annotations.get("hydrowf/branches", "{}"))
    except ValueError:
        return {}
    if not isinstance(found, dict) or not all(
            isinstance(v, dict) and v.keys() == {"step", "config"} and all(isinstance(x, str) for x in v.values())
            for v in found.values()):
        return {}
    return found


def refuse_constant(name: str) -> float:
    raise ValueError(f"{name} is not a JSON number")


def inputs_of(annotations: dict[str, str]) -> dict[str, ParamValue | None] | None:
    """hydrowf/inputs as {input: value}; None when it is missing or isn't that shape."""
    try:
        found = json.loads(annotations["hydrowf/inputs"], parse_constant=refuse_constant)   # no NaN, Infinity
    except (KeyError, ValueError):
        return None

    def plain(v: object) -> bool:                  # 1e999 loads as inf: a JSON answer can't carry it back
        return isinstance(v, (str, int, bool, type(None))) or (isinstance(v, float) and math.isfinite(v))
    if not isinstance(found, dict) or not all(
            plain(v) or (isinstance(v, list) and all(plain(i) for i in v)) for v in found.values()):
        return None
    return found


def draft_of(annotations: dict[str, str]) -> tuple[str, str]:
    """hydrowf/draft and hydrowf/draft-body as (run hash, body); ("", "") for a run of a published pipeline."""
    hashed = annotations.get("hydrowf/draft", "")
    if not MEMO_KEY.fullmatch(hashed):              # a sha256, as a memo key is
        return "", ""
    return hashed, annotations.get("hydrowf/draft-body", "")


def keep_of(annotations: dict[str, str]) -> list[str] | None:
    """The hydrowf/keep annotation as ["<step>/<output>", ...]; None when it is missing (a run rendered
    before keep) or isn't that shape."""
    if "hydrowf/keep" not in annotations:
        return None
    try:
        found = json.loads(annotations["hydrowf/keep"])
    except ValueError:
        return None
    if not isinstance(found, list) or not all(isinstance(k, str) and k.count("/") == 1 for k in found):
        return None
    return found


def step_pods(workflow: str, nodes: list) -> dict[str, tuple[str, str]]:
    """Step -> (pod name, phase) for the Pod nodes of `workflow`, by Argo's pod naming v2 (its default):
    <workflow>-<template>-<the node id after "<workflow>-">. Argo names a retry's or loop's pod nodes eval(0),
    eval(1): they are steps of their own here, which render records no reads for. Two Pod nodes with one
    display name would make the pod ambiguous: that step is left out (defensive; Argo doesn't make them)."""
    found: dict[str, tuple[str, str]] = {}
    seen: set[str] = set()
    for node in nodes:
        step, node_id = node.display_name, node.id or ""
        if not node_id.startswith(f"{workflow}-") or not node.template_name:
            continue
        if step in seen:
            found.pop(step, None)
            continue
        seen.add(step)
        found[step] = (f"{workflow}-{node.template_name}-{node_id[len(workflow) + 1:]}", node.phase or "Pending")
    return found


def paused_since(suspended: bool, pods: list, started_at: datetime | None,
                 created_at: datetime | None) -> datetime | None:
    """Since when a run has been paused: suspended, with no step pod at work (BUSY). Argo records no time for
    a suspend, so this is when the run went idle: its last step's finish, else its start, else its creation.
    None while it isn't suspended, or while a step it started before the suspend still runs; a pod that stays
    Pending (unschedulable, an image it can't pull) keeps it None, and the run is never stopped for it.

    `pods` are the run's Pod nodes (m.NodeStatus: phase, finished_at)."""
    if not suspended or any((n.phase or "Pending") in BUSY for n in pods):
        return None
    finished = [t for n in pods if (t := time(n.finished_at))]
    return max(finished, default=None) or started_at or created_at


def pipeline_of(labels: Mapping[str, str]) -> str:
    """The pipeline id a run's labels name: <hydrowf/namespace>/<hydrowf/pipeline>; the bare name for runs
    rendered before namespaces (no hydrowf/namespace label); "" without one."""
    name, namespace = labels.get("hydrowf/pipeline", ""), labels.get("hydrowf/namespace", "")
    return f"{namespace}/{name}" if namespace and name else name


def being_deleted(wf: m.Workflow) -> bool:
    """Whether `wf` was deleted and has ended, or is ending (delete()'s terminate, or a stop, sets spec.shutdown
    at once; the phase follows within seconds): Argo keeps it, held by its artifact-gc finalizer, until its
    artifacts are collected (seconds; for good if that fails: then only Argo shows it). It is gone: nothing of it
    is listed, read or run on. A run deleted while it runs and not shut down (outside delete()) keeps running,
    so it stays visible, for delete() to terminate."""
    ending = wf.status is None or wf.status.phase in FINISHED or bool(wf.spec.shutdown)
    return wf.metadata.deletion_timestamp is not None and ending


def run_status(wf: m.Workflow) -> RunStatus:
    """A RunStatus from one workflow (a get_workflow answer or a list_workflows item)."""
    meta, status = wf.metadata, wf.status
    labels = dict(meta.labels or {})
    common = dict(pipeline=pipeline_of(labels), labels=labels, created_at=time(meta.creation_timestamp),
                  formats=formats_of(meta.annotations or {}), reads=reads_of(meta.annotations or {}),
                  step_formats=step_formats_of(meta.annotations or {}), keep=keep_of(meta.annotations or {}),
                  step_keys=step_keys_of(meta.annotations or {}), cached=cached_of(meta.annotations or {}),
                  cached_outputs=cached_outputs_of(meta.annotations or {}),
                  skipped=skipped_of(meta.annotations or {}),
                  configs=json_map(meta.annotations or {}, "hydrowf/configs"),
                  branches=branches_of(meta.annotations or {}),
                  inputs=inputs_of(meta.annotations or {}), uid=meta.uid or "")
    common["draft_hash"], common["draft_body"] = draft_of(meta.annotations or {})
    suspended = bool(wf.spec.suspend) and (status is None or status.phase not in FINISHED)
    if status is None:                                   # the controller hasn't picked it up yet
        return RunStatus(meta.name, "Pending", **common, suspended=suspended,
                         paused_since=paused_since(suspended, [], None, common["created_at"]))
    pods = [n for n in (status.nodes or {}).values() if n.type == "Pod"]
    steps = {n.display_name: n.phase or "Pending" for n in pods}
    return RunStatus(meta.name, status.phase or "Pending", status.message or "", steps, **common,
                     step_pods=step_pods(meta.name, pods), suspended=suspended,
                     paused_since=paused_since(suspended, pods, time(status.started_at), common["created_at"]),
                     started_at=time(status.started_at), finished_at=time(status.finished_at),
                     progress=progress(steps, plan(wf), status.progress or ""))

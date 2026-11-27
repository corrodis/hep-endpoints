"""The job table between the IRI compute calls and the endpoints.

An HTTP call must answer at once, while starting a server can take minutes. So the calls only read and write this
table, and one loop (`JobStore.step`, run by a thread) does all the work with the endpoints: it hands new jobs over,
asks for the state of unfinished ones, cancels, and gives each endpoint its tick (the idle stop). Records are one
JSON file per job, so the table survives a restart.

Only the endpoint interface is used: submit(handle, script, Resources), status(handle) with JobStatus.queued and
exit_code, cancel(handle), and tick() where the endpoint has it.
"""
from __future__ import annotations

import json
import logging
import math
import os
import re
import shlex
import threading
import time
import uuid
from dataclasses import asdict, dataclass, field
from pathlib import Path
from typing import Callable, Dict, List, Optional

from .. import EndpointError, JobStatus, Resources
from .resources import ComputeResource

FINAL = ("completed", "failed", "canceled")
log = logging.getLogger("hependpoints.iri")


class SpecError(ValueError):
    """The job description asks for something this service cannot do."""


@dataclass
class Job:
    id: str
    resource_id: str
    spec: dict
    script: str
    resources: dict
    created: float
    state: str = "new"
    message: str = ""
    exit_code: Optional[int] = None
    time: float = 0.0
    handed: bool = False            # the endpoint has the job
    cancel: bool = False            # a cancel was asked for
    cancel_sent: bool = False
    meta: dict = field(default_factory=dict)

    def as_iri(self, include_spec: bool = False) -> dict:
        return {"id": self.id,
                "status": {"state": self.state, "time": self.time, "message": self.message or None,
                           "exit_code": self.exit_code, "meta_data": self.meta or None},
                "job_spec": self.spec if include_spec else None}


def ignored(spec: dict, project: str = "") -> List[str]:
    """What the job description asks for that has no meaning here: batch-system attributes (queue, account other than
    the one project, scheduler options). The job runs anyway; the list goes into its meta_data and the log."""
    attrs = spec.get("attributes") or {}
    notes = []
    if attrs.get("queue_name"):
        notes.append(f"queue_name {attrs['queue_name']!r}: the resource chooses where the job runs")
    if attrs.get("account") and attrs["account"] != project:
        notes.append(f"account {attrs['account']!r}: not a project here (the one project is {project!r})")
    if attrs.get("custom_attributes"):
        notes.append(f"custom_attributes {', '.join(map(str, attrs['custom_attributes']))}: no scheduler options here")
    return notes


def plan(resource: ComputeResource, spec: dict) -> tuple:
    """(bash script, Resources) for an IRI job description on `resource`; SpecError for what cannot be served."""
    exe = spec.get("executable")
    if not exe:
        raise SpecError("the job needs an executable")
    attrs = spec.get("attributes") or {}
    for key, why in (("container", "jobs run in the server's own image"),
                     ("reservation_id", "there are no reservations")):
        if attrs.get(key) or spec.get(key):
            raise SpecError(f"{key} is not supported: {why}")
    if spec.get("launcher") not in (None, "", "single"):
        raise SpecError("only the launcher 'single' is supported: a job is one process on one server")
    for key in ("directory", "stdin_path", "stdout_path", "stderr_path", "pre_launch", "post_launch"):
        if spec.get(key) and not os.path.isabs(spec[key]):
            raise SpecError(f"{key} must be an absolute path")
    if resource.shared_fs and spec.get("directory") and not os.path.isdir(spec["directory"]):
        raise SpecError(f"the directory {spec['directory']} does not exist")

    res = spec.get("resources") or {}
    if (res.get("node_count") or 1) > 1:
        raise SpecError("node_count must be 1: a job runs on one server")
    gpus = res.get("gpu_cores_per_process") or 0
    if gpus and not resource.gpu:
        raise SpecError(f"{resource.id} has no GPU; submit to a GPU resource")
    if gpus > 1:
        raise SpecError(f"{resource.id} gives one GPU")
    seconds = attrs.get("duration") or 3600
    resources = Resources(
        cores=(res.get("cpu_cores_per_process") or 1) * (res.get("process_count") or 1),
        mem_gb=max(1, math.ceil((res.get("memory") or 2 * 1024**3) / 1024**3)),     # IRI gives bytes
        gpus=1 if resource.gpu else 0,
        gpu_type=resource.gpu_type if resource.gpu else "",
        minutes=max(1, math.ceil(seconds / 60)),
    )

    q = shlex.quote
    lines = []
    if spec.get("directory"):
        lines.append(f"cd {q(spec['directory'])} || exit 1")
    for name, value in (spec.get("environment") or {}).items():
        if not re.fullmatch(r"[A-Za-z_][A-Za-z0-9_]*", name):
            raise SpecError(f"{name!r} is not a name for an environment variable")
        lines.append(f"export {name}={q(str(value))}")
    if spec.get("pre_launch"):
        lines.append(f"source {q(spec['pre_launch'])}")
    cmd = " ".join(q(str(a)) for a in [exe, *(spec.get("arguments") or [])])
    for key, op in (("stdin_path", "<"), ("stdout_path", ">"), ("stderr_path", "2>")):
        if spec.get(key):
            cmd += f" {op} {q(spec[key])}"
    lines += [cmd, "rc=$?"]
    if spec.get("post_launch"):
        lines.append(f"source {q(spec['post_launch'])}")
    lines.append("exit $rc")
    return "\n".join(lines) + "\n", resources


class JobStore:
    def __init__(self, resources: List[ComputeResource], jobs_dir: Path, poll_s: float = 10.0,
                 clock: Callable[[], float] = time.time, project: str = ""):
        self.resources: Dict[str, ComputeResource] = {r.id: r for r in resources}
        self.project = project
        self.poll_s, self.clock = poll_s, clock
        self.dir = Path(jobs_dir)
        self.dir.mkdir(parents=True, exist_ok=True)
        os.chmod(self.dir, 0o700)                   # job descriptions hold environments: the user's alone
        self._lock = threading.Lock()
        self.wake = threading.Event()
        self._stop = threading.Event()
        self._thread: Optional[threading.Thread] = None
        self.jobs: Dict[str, Job] = {}
        for p in sorted(self.dir.glob("*.json")):
            job = Job(**json.loads(p.read_text()))
            self.jobs[job.id] = job

    def _save(self, job: Job) -> None:
        p = self.dir / f"{job.id}.json"
        tmp = p.with_suffix(".tmp")
        tmp.write_text(json.dumps(asdict(job), indent=1))
        os.replace(tmp, p)

    def _set(self, job: Job, state: str, message: str = "", exit_code: Optional[int] = None, **meta) -> None:
        with self._lock:
            if job.state in FINAL:
                return
            if state != job.state:
                job.time = self.clock()
                code = f" (exit {exit_code})" if exit_code is not None else ""
                log.info("job %s (%s): %s%s%s", job.id, job.resource_id, state, code, f": {message}" if message
                         and state in ("failed", "queued") else "")
            job.state, job.message = state, message
            if exit_code is not None:
                job.exit_code = exit_code
            job.meta.update({k: v for k, v in meta.items() if v})
            self._save(job)

    # -- what the HTTP calls use ---------------------------------------------------------------------------------
    def submit(self, resource_id: str, spec: dict) -> Job:
        resource = self.resources.get(resource_id)
        if resource is None:
            raise SpecError(f"{resource_id!r} is not a compute resource here; choose from {', '.join(self.resources)}")
        script, resources = plan(resource, spec)
        now = self.clock()
        notes = ignored(spec, self.project)
        job = Job(id="j" + uuid.uuid4().hex[:12], resource_id=resource_id, spec=spec, script=script,
                  resources=asdict(resources), created=now, time=now, meta={"ignored": notes} if notes else {})
        with self._lock:
            self.jobs[job.id] = job
            self._save(job)
        log.info("job %s (%s): submitted, %s%s", job.id, resource_id, spec.get("name") or spec.get("executable"),
                 "; ignored: " + "; ".join(notes) if notes else "")
        self.wake.set()
        return job

    def get(self, resource_id: str, job_id: str) -> Optional[Job]:
        job = self.jobs.get(job_id)
        return job if job and job.resource_id == resource_id else None

    def list(self, resource_id: str, historical: bool = False) -> List[Job]:
        jobs = [j for j in self.jobs.values() if j.resource_id == resource_id and (historical or j.state not in FINAL)]
        return sorted(jobs, key=lambda j: j.created)

    def cancel(self, resource_id: str, job_id: str) -> Optional[Job]:
        job = self.get(resource_id, job_id)
        if job is None:
            return None
        with self._lock:
            if job.state not in FINAL:
                job.cancel = True
                self._save(job)
                log.info("job %s (%s): cancel requested", job.id, resource_id)
        self.wake.set()
        return job

    # -- the loop ------------------------------------------------------------------------------------------------
    def step(self) -> None:
        """One pass over the unfinished jobs, oldest first, then each endpoint's tick."""
        for job in sorted((j for j in self.jobs.values() if j.state not in FINAL), key=lambda j: j.created):
            try:
                self._work(job)
            except EndpointError as e:
                if job.handed:
                    self._set(job, job.state, f"the last check failed: {e}"[:300])
                else:                               # the launch was refused (no capacity, a server in the way)
                    self._set(job, "failed", str(e)[:300])
        seen = set()
        for r in self.resources.values():
            ep = r.endpoint
            if id(ep) in seen or not hasattr(ep, "tick"):
                continue
            seen.add(id(ep))
            try:
                ep.tick()
            except EndpointError:
                pass

    def _work(self, job: Job) -> None:
        ep = self.resources[job.resource_id].endpoint
        if job.cancel and not job.handed:
            return self._set(job, "canceled", "canceled before it was launched")
        if not job.handed:
            self._set(job, "queued", "launching (a server is started if none runs)")
            rec = ep.submit(job.id, job.script, Resources(**job.resources))
            with self._lock:
                job.handed = True
                job.meta["log"] = str(Path(rec.remote_dir) / "job.log")
                self._save(job)
        if job.cancel and not job.cancel_sent:
            ep.cancel(job.id)
            with self._lock:
                job.cancel_sent = True
                self._save(job)
        js: JobStatus = ep.status(job.id)
        if js.state == "working":
            self._set(job, "queued" if js.queued else "active", js.message, server=js.site_state)
        elif js.state == "completed":
            self._set(job, "completed", js.message, exit_code=js.exit_code, server=js.site_state)
        elif js.state == "cancelled":
            self._set(job, "canceled", js.message, exit_code=js.exit_code, server=js.site_state)
        else:
            self._set(job, "failed", js.message, exit_code=js.exit_code, server=js.site_state)

    def start(self) -> None:
        def loop():
            while not self._stop.is_set():
                try:
                    self.step()
                except Exception as e:  # noqa: BLE001 -- the loop must outlive one bad pass
                    log.exception("job loop: %s: %s", type(e).__name__, e)
                self.wake.wait(self.poll_s)
                self.wake.clear()
        self._thread = threading.Thread(target=loop, name="hepep-iri-jobs", daemon=True)
        self._thread.start()

    def stop(self) -> None:
        self._stop.set()
        self.wake.set()
        if self._thread is not None:
            self._thread.join(timeout=5)

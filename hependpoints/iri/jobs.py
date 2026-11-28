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
import tarfile
import threading
import time
import uuid
from dataclasses import asdict, dataclass, field
from pathlib import Path
from typing import Callable, Dict, List, Optional

from .. import EndpointError, JobStatus, Resources
from . import remote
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


PATH_KEYS = ("directory", "stdin_path", "stdout_path", "stderr_path", "pre_launch", "post_launch")


def inside(path: str, top: Path) -> bool:
    real, top = Path(os.path.realpath(path)), Path(os.path.realpath(top))
    return real == top or top in real.parents


def plan(resource: ComputeResource, spec: dict, workspace: Optional[Path] = None,
         image: Optional[str] = None) -> tuple:
    """(bash script, Resources) for an IRI job description on `resource`; SpecError for what cannot be served.

    With a `workspace` (agent mode) the job runs contained: its directory is required, and it and every other path
    must lie in the workspace, the only storage its container sees; output not sent elsewhere goes to stdout.txt and
    stderr.txt in the directory. A `container` may only name the configured `image` and bring no volume mounts."""
    exe = spec.get("executable")
    if not exe:
        raise SpecError("the job needs an executable")
    attrs = spec.get("attributes") or {}
    container = spec.get("container") or attrs.get("container")
    if container:
        if workspace is None:
            raise SpecError("container is not supported: jobs run in the server's own image")
        if not isinstance(container, dict):
            raise SpecError("container must be an object with an image")
        if container.get("volume_mounts"):
            raise SpecError("container: no volume mounts; an agent job sees its workspace only")
        wanted = container.get("image")
        if wanted not in (None, "", image, os.path.basename(str(image or "")).rstrip("/")):
            raise SpecError(f"container image {wanted!r} is not offered; leave it out or name "
                            f"{os.path.basename(str(image or ''))!r}")
    if attrs.get("reservation_id") or spec.get("reservation_id"):
        raise SpecError("reservation_id is not supported: there are no reservations")
    if workspace is not None:
        if not spec.get("directory"):
            raise SpecError("an agent job needs a directory, inside the workspace")
        spec = {**spec, "stdout_path": spec.get("stdout_path") or os.path.join(spec["directory"], "stdout.txt"),
                "stderr_path": spec.get("stderr_path") or os.path.join(spec["directory"], "stderr.txt")}
    if spec.get("launcher") not in (None, "", "single"):
        raise SpecError("only the launcher 'single' is supported: a job is one process on one server")
    for key in PATH_KEYS:
        if spec.get(key) and not os.path.isabs(spec[key]):
            raise SpecError(f"{key} must be an absolute path")
        if workspace is not None and spec.get(key) and not inside(spec[key], workspace):
            raise SpecError(f"{key} {spec[key]} is outside the workspace {workspace}, the only storage an agent job "
                            "sees")
    if not resource.shared_fs:
        # the job does not see the service's files: its directory is carried to it and back (see .remote), so there
        # must be one, and every path of the description must lie in it
        if not spec.get("directory"):
            raise SpecError(f"a job on {resource.id} needs a directory: it is carried to the job and back")
        spec = {**spec, "stdout_path": spec.get("stdout_path") or os.path.join(spec["directory"], "stdout.txt"),
                "stderr_path": spec.get("stderr_path") or os.path.join(spec["directory"], "stderr.txt")}
        for key in PATH_KEYS:
            if spec.get(key) and not inside(spec[key], Path(spec["directory"])):
                raise SpecError(f"{key} {spec[key]} is outside the job's directory, the only files a job on "
                                f"{resource.id} gets")
    if spec.get("directory") and not os.path.isdir(spec["directory"]):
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

    if resource.shared_fs:
        q = where = shlex.quote
    else:                                   # paths become relative to the job's own copy of the directory
        q, top = shlex.quote, os.path.realpath(spec["directory"])

        def where(path: str) -> str:
            rel = os.path.relpath(os.path.realpath(path), top)
            return f'"${remote.WORK}"' + ("" if rel == "." else "/" + shlex.quote(rel))
    lines = []
    if spec.get("directory"):
        lines.append(f"cd {where(spec['directory'])} || exit 1")
    for name, value in (spec.get("environment") or {}).items():
        if not re.fullmatch(r"[A-Za-z_][A-Za-z0-9_]*", name):
            raise SpecError(f"{name!r} is not a name for an environment variable")
        lines.append(f"export {name}={q(str(value))}")
    if spec.get("pre_launch"):
        lines.append(f"source {where(spec['pre_launch'])}")
    cmd = " ".join(q(str(a)) for a in [exe, *(spec.get("arguments") or [])])
    for key, op in (("stdin_path", "<"), ("stdout_path", ">"), ("stderr_path", "2>")):
        if spec.get(key):
            cmd += f" {op} {where(spec[key])}"
    lines += [cmd, "rc=$?"]
    if spec.get("post_launch"):
        lines.append(f"source {where(spec['post_launch'])}")
    lines.append("exit $rc")
    return "\n".join(lines) + "\n", resources


class JobStore:
    def __init__(self, resources: List[ComputeResource], jobs_dir: Path, poll_s: float = 10.0,
                 clock: Callable[[], float] = time.time, project: str = "", workspace: Optional[Path] = None):
        self.resources: Dict[str, ComputeResource] = {r.id: r for r in resources}
        self.project = project
        self._asked: Dict[str, float] = {}          # when each job's endpoint was last asked (poll_s)
        self.workspace = workspace                  # agent mode: every job contained, in the workspace
        if workspace is not None and any(r.contain is None for r in resources):
            raise ValueError("agent mode needs a containment for every compute resource")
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
        contained = self.workspace is not None
        script, resources = plan(resource, spec, self.workspace, resource.contain.image if contained else None)
        admit = getattr(resource.endpoint, "admit_resources", None)
        if admit is not None:
            try:
                admit(resources)                    # what the endpoint can never serve is refused now, with the reason
            except EndpointError as e:
                raise SpecError(str(e)) from None
        now = self.clock()
        here = [j for j in self.jobs.values() if j.resource_id == resource_id]
        active = sum(j.state not in FINAL for j in here)
        if resource.max_active and active >= resource.max_active:
            raise SpecError(f"{resource_id} takes {resource.max_active} unfinished jobs at once, and has {active}; "
                            "wait for one to end or cancel one")
        today = sum(now - j.created < 86400 for j in here)
        if resource.max_per_day and today >= resource.max_per_day:
            raise SpecError(f"{resource_id} takes {resource.max_per_day} jobs in 24 hours, and has had {today}")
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
        """One pass over the unfinished jobs, oldest first, then each endpoint's tick. Cancels go out first, so that a
        status check that frees the server does not launch a waiting job whose cancel is already asked for."""
        mine = [j for j in self.jobs.values() if j.resource_id in self.resources]   # not those of another backend
        for job in sorted((j for j in mine if j.state not in FINAL and j.cancel and j.handed
                           and not j.cancel_sent), key=lambda j: j.created):
            try:
                self.resources[job.resource_id].endpoint.cancel(job.id)
                with self._lock:
                    job.cancel_sent = True
                    self._save(job)
            except EndpointError as e:
                self._set(job, job.state, f"the cancel failed, retried: {e}"[:300])
        for job in sorted((j for j in mine if j.state not in FINAL), key=lambda j: j.created):
            try:
                self._work(job)
            except EndpointError as e:
                if job.handed:
                    self._set(job, job.state, f"the last check failed: {e}"[:300])
                else:                               # the launch was refused (no capacity, a server in the way)
                    self._set(job, "failed", str(e)[:1500])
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
        resource = self.resources[job.resource_id]
        ep = resource.endpoint
        if job.cancel and not job.handed:
            return self._set(job, "canceled", "canceled before it was launched")
        if not job.handed:
            self._set(job, "queued", "handed to the endpoint")
            contain = resource.contain if self.workspace is not None else None
            extra = {"contain": contain} if contain is not None else {}
            script = job.script
            if not resource.shared_fs:              # the job's directory travels to it (see .remote)
                if "staged" not in job.meta:
                    tar = self.dir / f"{job.id}.in.tar"
                    sha, size = remote.pack(job.spec["directory"], tar, resource.stage_limit_mb)
                    staged = ep.stage_file(str(tar), "jobdir", f"{job.id}.tar", sha, size)
                    with self._lock:
                        job.meta["staged"] = staged
                        self._save(job)
                    tar.unlink(missing_ok=True)
                # large results go to storage the job writes to directly: a directory of its own under the
                # endpoint's output directory, which is all its token may write to
                out_dir = getattr(ep, "output_dir", "")
                data_out = f"{out_dir}/{job.id}/data" if out_dir else ""
                script = remote.wrap(ep, job.meta["staged"], job.script, data_out)
                if data_out:
                    job.meta["data_out"] = data_out
            rec = ep.submit(job.id, script, Resources(**job.resources), **extra)
            with self._lock:
                job.handed = True
                job.meta["log"] = (str(Path(rec.remote_dir) / "job.log") if resource.shared_fs
                                   else str(self.dir / f"{job.id}.log"))
                self._save(job)
        elif resource.poll_s and self.clock() - self._asked.get(job.id, 0.0) < resource.poll_s and not (
                job.cancel and not job.cancel_sent):
            return                                  # asked a moment ago: a queue far away is not asked every pass
        if job.cancel and not job.cancel_sent:
            ep.cancel(job.id)
            with self._lock:
                job.cancel_sent = True
                self._save(job)
        js: JobStatus = ep.status(job.id)
        self._asked[job.id] = self.clock()
        if js.state != "working" and not resource.shared_fs and not job.meta.get("returned"):
            try:                                    # the results come home before the job is reported as ended
                remote.bring_back(ep, job.id, job.spec["directory"], self.dir / f"{job.id}.log")
                note = ""
            except (EndpointError, OSError, tarfile.TarError) as e:
                note = f"; its files could not be brought back: {e}"[:200]
            with self._lock:
                job.meta["returned"] = True
                self._save(job)
            js = JobStatus(js.state, (js.message or "") + note, js.site_state, js.job_id, exit_code=js.exit_code)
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

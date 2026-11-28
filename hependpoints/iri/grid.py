"""The grid backend: one IRI resource, `grid`, in front of the FNAL grid (hependpoints.jobsub).

One IRI job is one grid job, under the Analysis role, with a cap on everything, because a grid is built for many
jobs and this service is not yet trusted with many:

  HEPEP_GRID_MAX_ACTIVE     unfinished jobs at once (default 5)
  HEPEP_GRID_MAX_PER_DAY    jobs submitted in 24 hours (default 20)
  HEPEP_GRID_MAX_CORES      cores per job (default 1)
  HEPEP_GRID_MAX_MEM_GB     memory per job (default 4)
  HEPEP_GRID_MAX_MINUTES    lifetime per job (default 480)
  HEPEP_GRID_STAGE_MB       largest job directory carried to the job and back (default 100)
  HEPEP_GRID_POLL_S         how often the queue is asked about a job (default 60)
  HEPEP_GRID_DRY_RUN        1: nothing is submitted; the job fails with the jobsub_submit line it would have run
  HEPEP_GRID_STOP_FILE      while this file exists nothing is submitted and the resource reports "down"
                            (default <state>/grid/STOP)

The endpoint's own settings are HEPEP_JOBSUB_* (group, workdir, output_dir, stage_dir, image, disk; see
hependpoints.jobsub), and two of this backend's:

  HEPEP_JOBSUB_HOST_SETUP    a shell line that makes the grid commands (ifdh) available on this host; run once at
                             start, and its environment is used for every command
  HEPEP_JOBSUB_WORKER_SETUP  the same for the worker, run first in every job

A worker does not see the service's files, so a job's directory is carried to it and back (hependpoints.iri.remote).
The endpoint never obtains credentials: the user's grid token must be valid where the service runs. There is no
agent mode on the grid yet: a job there runs with the user's token.
"""
from __future__ import annotations

import os
import shlex
import shutil
import subprocess
from pathlib import Path

from .. import EndpointError, JobRecord, Resources, site
from ..jobsub import JobsubEndpoint
from ..runners import local_runner
from .config import Settings
from .resources import Backend, ComputeResource

GROUP = "grid"
ROLES = ("", "Analysis")                    # never a production role from this service


class CappedJobsub(JobsubEndpoint):
    """The jobsub endpoint with this backend's caps, dry run and stop file."""

    def __init__(self, max_cores: int, max_mem_gb: float, stop_file: Path, dry_run: bool, **kw):
        super().__init__(**kw)
        self.max_cores, self.max_mem_gb, self.stop_file, self.dry_run = max_cores, max_mem_gb, stop_file, dry_run

    def stopped(self) -> bool:
        return self.stop_file.exists()

    def admit_resources(self, r: Resources) -> None:
        if self.stopped():
            raise EndpointError(f"grid: submissions are stopped ({self.stop_file} exists)")
        if r.gpus:
            raise EndpointError("grid: no GPU jobs from this service yet")
        if r.cores > self.max_cores:
            raise EndpointError(f"grid: {r.cores} cores asked for, at most {self.max_cores} per job here")
        if r.mem_gb > self.max_mem_gb:
            raise EndpointError(f"grid: {r.mem_gb} GB asked for, at most {self.max_mem_gb:g} GB per job here")
        super().admit_resources(r)

    def stage_file(self, src: str, kind: str, name: str, sha256: str, size: int) -> str:
        if self.dry_run:
            return self.staged_path(kind, sha256, name)         # nothing is copied in a dry run
        return super().stage_file(src, kind, name, sha256, size)

    def submit(self, handle: str, script: str, resources: Resources) -> JobRecord:
        self.admit_resources(resources)
        if self.dry_run:
            argv = " ".join(shlex.quote(a) for a in self.submit_argv(handle, "<token>", resources))
            raise EndpointError(f"dry run (HEPEP_GRID_DRY_RUN): nothing submitted; it would have run: {argv}")
        return super().submit(handle, script, resources)


def host_environment(setup: str) -> dict:
    """The environment after `setup` (a shell line) ran in a clean login-like shell: used for every grid command."""
    p = subprocess.run(["bash", "-c", f"{setup} >/dev/null 2>&1; env -0"], capture_output=True, timeout=600)
    env = dict(e.split("=", 1) for e in p.stdout.decode(errors="replace").split("\0") if "=" in e)
    if "PATH" not in env:
        raise EndpointError(f"grid: HEPEP_JOBSUB_HOST_SETUP gave no environment (exit {p.returncode})")
    return env


def build(cfg: Settings, endpoint: JobsubEndpoint = None) -> Backend:
    if cfg.agent:
        raise site.SiteConfigError("the grid backend has no agent mode yet: a grid job runs with the user's token")
    role = site.setting("HEPEP_JOBSUB_ROLE") or ""
    if role not in ROLES:
        raise site.SiteConfigError(f"HEPEP_JOBSUB_ROLE={role!r}: this service submits with the Analysis role only")
    state = cfg.state / "grid"
    stop_file = Path(site.setting("HEPEP_GRID_STOP_FILE") or state / "STOP")
    ep = endpoint
    env = None
    if ep is None:
        setup = site.setting("HEPEP_JOBSUB_HOST_SETUP")
        env = host_environment(setup) if setup else None
        ep = CappedJobsub(
            max_cores=int(site.number("HEPEP_GRID_MAX_CORES", 1)), max_mem_gb=site.number("HEPEP_GRID_MAX_MEM_GB", 4),
            stop_file=stop_file, dry_run=(site.setting("HEPEP_GRID_DRY_RUN") or "").lower() in ("1", "true", "yes"),
            state_dir=state, name="grid", max_minutes=site.number("HEPEP_GRID_MAX_MINUTES", 480),
            worker_setup=site.setting("HEPEP_JOBSUB_WORKER_SETUP") or "",
            runner=local_runner(env) if env is not None else None)
    if not ep.stage_dir:
        raise site.SiteConfigError("the grid backend needs HEPEP_JOBSUB_STAGE_DIR: where job directories are put "
                                   "for the jobs to fetch")
    path = (env or os.environ).get("PATH", "")

    def alive() -> bool:
        return not ep.stopped() and shutil.which("jobsub_submit", path=path) is not None

    def startup_check() -> None:
        if not ep.host and shutil.which("jobsub_submit", path=path) is None:
            raise EndpointError("grid: jobsub_submit is not on the PATH of this host")

    compute = (ComputeResource(
        "grid", ep, f"The FNAL grid through jobsub, one job per IRI job (group {ep.group}, Analysis role). Limits of "
        f"this service: {ep.max_cores} core(s) and {ep.max_mem_gb:g} GB per job, at most "
        f"{(ep.max_minutes or 0) / 60:g} h; a job does not see the service's files, its directory is carried to it "
        "and back when it ends.", shared_fs=False, group=GROUP, alive=alive,
        poll_s=site.number("HEPEP_GRID_POLL_S", 60), max_active=int(site.number("HEPEP_GRID_MAX_ACTIVE", 5)),
        max_per_day=int(site.number("HEPEP_GRID_MAX_PER_DAY", 20)),
        stage_limit_mb=site.number("HEPEP_GRID_STAGE_MB", 100)),)
    return Backend(compute=compute, startup_check=startup_check)

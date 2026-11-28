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

  HEPEP_JOBSUB_HOST_SETUP    a shell line that makes ifdh available on this host. It is run for ifdh only (through
                             a small wrapper), never for jobsub_submit and its credential helpers, which must
                             see the user's plain environment
  HEPEP_JOBSUB_WORKER_SETUP  the same for the worker, run first in every job
  HEPEP_GRID_TOKEN_COMMAND   a command that gets or renews the grid token without asking anyone anything (for
                             htgettoken: with --nooidc --nossh), and fails when it cannot
  HEPEP_GRID_TOKEN_EVERY_S   how often it is run (default 1800)

A worker does not see the service's files, so a job's directory is carried to it and back (hependpoints.iri.remote).

Credentials. The grid commands need the user's grid token: a bearer token of a few hours, renewed from a vault token
of some days, which is got with the user's Kerberos ticket. With HEPEP_GRID_TOKEN_COMMAND the service checks at start
that the command succeeds (and refuses to start otherwise, saying what to do), and runs it again regularly: that
renews the bearer token for as long as the vault token lasts, and the vault token for as long as the Kerberos ticket
does. When it fails, the resource is "down" with the reason and takes no new jobs; jobs already on the grid keep
their place and are asked about again once the user has renewed the credentials (kinit, then the token command),
with no restart. The service never runs kinit and never starts a login that needs a person.

There is no agent mode on the grid yet: a job there runs with the user's token.
"""
from __future__ import annotations

import logging
import os
import shlex
import shutil
import subprocess
import time
from pathlib import Path
from typing import Callable, Optional

from .. import EndpointError, JobRecord, Resources, site
from ..jobsub import JobsubEndpoint
from ..runners import local_runner
from .config import Settings
from .resources import Backend, ComputeResource

GROUP = "grid"
ROLES = ("", "Analysis")                    # never a production role from this service
log = logging.getLogger("hependpoints.iri")


class Credentials:
    """The grid token, kept alive with a command that needs no person (see the module text)."""

    def __init__(self, command: str, run: Callable, every_s: float = 1800.0, clock: Callable[[], float] = time.time):
        self.command, self.run, self.every_s, self.clock = command, run, every_s, clock
        self.ok, self.reason, self.checked = True, "", None

    def refresh(self, force: bool = False) -> bool:
        """Run the command if it is due (sooner while it fails); True when the credentials are good."""
        due = self.every_s if self.ok else min(60.0, self.every_s)
        if not force and self.checked is not None and self.clock() - self.checked < due:
            return self.ok
        try:
            p = self.run(["bash", "-c", self.command], None, 120)
            ok, why = p.returncode == 0, (p.stderr or p.stdout or b"").decode(errors="replace").strip()[-300:]
        except (OSError, subprocess.SubprocessError) as e:
            ok, why = False, str(e)
        if ok != self.ok or self.checked is None:
            log.info("grid credentials: %s", "good" if ok else f"NOT VALID ({why or 'the token command failed'})")
        self.ok, self.checked = ok, self.clock()
        self.reason = "" if ok else ("the grid token could not be renewed: " + (why or "the token command failed")
                                     + "; renew your credentials (kinit, then the token command)")
        return ok


class CappedJobsub(JobsubEndpoint):
    """The jobsub endpoint with this backend's caps, dry run and stop file."""

    def __init__(self, max_cores: int, max_mem_gb: float, stop_file: Path, dry_run: bool,
                 credentials: Optional[Credentials] = None, **kw):
        super().__init__(**kw)
        self.max_cores, self.max_mem_gb, self.stop_file, self.dry_run = max_cores, max_mem_gb, stop_file, dry_run
        self.credentials = credentials

    def tick(self) -> None:
        """Called by the service's job loop on every pass: renew the token when it is due."""
        if self.credentials is not None:
            self.credentials.refresh()

    def stopped(self) -> bool:
        return self.stop_file.exists()

    def admit_resources(self, r: Resources) -> None:
        if self.stopped():
            raise EndpointError(f"grid: submissions are stopped ({self.stop_file} exists)")
        if self.credentials is not None and not self.credentials.ok:
            raise EndpointError("grid: " + self.credentials.reason)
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


def host_environment(setup: str, bin_dir: Path) -> dict:
    """This process's environment with an `ifdh` in front that runs `setup` (a shell line) first. Only ifdh gets
    the setup: a product setup changes library and Python paths, and jobsub_submit's credential helper failed with
    them (2026-11-27)."""
    bin_dir.mkdir(parents=True, exist_ok=True)
    wrapper = bin_dir / "ifdh"
    q = shlex.quote(str(bin_dir))
    wrapper.write_text("#!/bin/bash\n# written by hependpoints.iri.grid: ifdh with its setup, for this command only\n"
                       f'PATH=$(printf %s "$PATH" | sed -e "s|^"{q}":||")\n{setup} >/dev/null 2>&1\n'
                       'exec ifdh "$@"\n')
    wrapper.chmod(0o700)
    p = subprocess.run([str(wrapper), "--help"], capture_output=True, timeout=600)
    if b"Usage" not in p.stdout + p.stderr:
        raise EndpointError("grid: HEPEP_JOBSUB_HOST_SETUP does not give a working ifdh: "
                            + (p.stderr or p.stdout).decode(errors="replace").strip()[-200:])
    return {**os.environ, "PATH": f"{bin_dir}{os.pathsep}{os.environ.get('PATH', '')}"}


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
        env = host_environment(setup, state / "bin") if setup else None
        command = site.setting("HEPEP_GRID_TOKEN_COMMAND")
        creds = Credentials(command, local_runner(env), site.number("HEPEP_GRID_TOKEN_EVERY_S", 1800)) if command \
            else None
        ep = CappedJobsub(credentials=creds, 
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
        creds = getattr(ep, "credentials", None)
        return (not ep.stopped() and shutil.which("jobsub_submit", path=path) is not None
                and (creds is None or creds.ok))

    def startup_check() -> None:
        creds = getattr(ep, "credentials", None)
        if not ep.host and shutil.which("jobsub_submit", path=path) is None:
            raise EndpointError("grid: jobsub_submit is not on the PATH of this host")
        if creds is not None and not creds.refresh(force=True):
            raise EndpointError("grid: no valid grid credentials. " + creds.reason + ", then start again")

    compute = (ComputeResource(
        "grid", ep, f"The FNAL grid through jobsub, one job per IRI job (group {ep.group}, Analysis role). Limits of "
        f"this service: {ep.max_cores} core(s) and {ep.max_mem_gb:g} GB per job, at most "
        f"{(ep.max_minutes or 0) / 60:g} h; a job does not see the service's files, its directory is carried to it "
        "and back when it ends.", shared_fs=False, group=GROUP, alive=alive,
        poll_s=site.number("HEPEP_GRID_POLL_S", 60), max_active=int(site.number("HEPEP_GRID_MAX_ACTIVE", 5)),
        max_per_day=int(site.number("HEPEP_GRID_MAX_PER_DAY", 20)),
        stage_limit_mb=site.number("HEPEP_GRID_STAGE_MB", 100)),)
    return Backend(compute=compute, startup_check=startup_check)

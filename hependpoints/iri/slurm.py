"""The Slurm backend: one IRI resource in front of a Slurm cluster reached by ssh (hependpoints.slurm_ssh).

  HEPEP_SLURM_RESOURCE       the resource's id (default "slurm")
  HEPEP_SLURM_HOST           the login node, as ssh takes it (user@host)
  HEPEP_SLURM_SSH_OPTIONS    further ssh options, e.g. a ProxyCommand through a gateway (BatchMode is always set:
                             the service can answer no prompt, so host keys must be accepted once by hand)
  HEPEP_SLURM_WORKDIR        job directories on the cluster, on a filesystem all its nodes mount
  HEPEP_SLURM_ACCOUNT        the Slurm account; "-" where the cluster needs none
  HEPEP_SLURM_CPU_PARTITION  the partition
  HEPEP_SLURM_CHECK_COMMAND  a command that succeeds while the cluster can be reached without asking anyone
                             anything (e.g. a valid Kerberos ticket); checked at start and every
                             HEPEP_SLURM_CHECK_EVERY_S (default 1800)

One IRI job is one batch job, with caps, as on the grid:

  HEPEP_SLURM_MAX_ACTIVE (5), HEPEP_SLURM_MAX_PER_DAY (20), HEPEP_SLURM_MAX_CORES (4), HEPEP_SLURM_MAX_MEM_GB (8),
  HEPEP_SLURM_MAX_MINUTES (480), HEPEP_SLURM_STAGE_MB (100), HEPEP_SLURM_POLL_S (30), HEPEP_SLURM_DRY_RUN,
  HEPEP_SLURM_STOP_FILE (default <state>/slurm/STOP)

The cluster does not see the service's files, so a job's directory is carried to it and back
(hependpoints.iri.remote), here over the ssh connection itself: packed, written under the work directory, unpacked
by the job, and its state at the end fetched with the job's output. No token is involved. There is no agent mode:
on a cluster with shared accounts a job is not even separated from other people's.
"""
from __future__ import annotations

import shlex
import subprocess
from pathlib import Path
from typing import Optional, Sequence

from .. import EndpointError, JobRecord, JobStatus, Resources, site
from ..slurm_ssh import SlurmSSHEndpoint
from .config import Settings
from .grid import Credentials
from .resources import Backend, ComputeResource

GROUP = "slurm"


def ssh_runner(host: str, options: Sequence[str] = (), connect_timeout: int = 15):
    """Each command on `host` through ssh, never prompting, with the site's extra options (a gateway hop)."""
    def run(cmd: Sequence[str], stdin: Optional[bytes], timeout: float) -> subprocess.CompletedProcess:
        remote = " ".join(shlex.quote(c) for c in cmd)
        argv = ["ssh", "-o", "BatchMode=yes", "-o", f"ConnectTimeout={connect_timeout}", *options, host, remote]
        if stdin is None:
            return subprocess.run(argv, stdin=subprocess.DEVNULL, capture_output=True, timeout=timeout)
        return subprocess.run(argv, input=stdin, capture_output=True, timeout=timeout)
    return run


class CappedSlurm(SlurmSSHEndpoint):
    """The Slurm endpoint with this backend's caps, dry run and stop file, a place to put a job's directory, and
    the fields the service reads (queued, exit_code)."""
    copy_command = "cp"                     # the staged directory is on a filesystem the job mounts

    def __init__(self, max_cores: int, max_mem_gb: float, max_minutes: float, stop_file: Path, dry_run: bool,
                 credentials: Optional[Credentials] = None, **kw):
        super().__init__(**kw)
        self.max_cores, self.max_mem_gb, self.max_minutes = max_cores, max_mem_gb, max_minutes
        self.stop_file, self.dry_run, self.credentials = stop_file, dry_run, credentials

    def stopped(self) -> bool:
        return self.stop_file.exists()

    def tick(self) -> None:
        if self.credentials is not None:
            self.credentials.refresh()

    def header(self, handle, r, choice=None, after=()) -> str:
        text = super().header(handle, r, choice, after)
        return text.replace("#SBATCH -A -\n", "") if self.account == "-" else text      # a cluster with no accounts

    def admit_resources(self, r: Resources) -> None:
        if self.stopped():
            raise EndpointError(f"{self.name}: submissions are stopped ({self.stop_file} exists)")
        if self.credentials is not None and not self.credentials.ok:
            raise EndpointError(f"{self.name}: " + self.credentials.reason)
        if r.gpus:
            raise EndpointError(f"{self.name}: no GPU jobs from this service")
        for value, limit, what in ((r.cores, self.max_cores, "cores"), (r.mem_gb, self.max_mem_gb, "GB"),
                                   (r.minutes, self.max_minutes, "min")):
            if value > limit:
                raise EndpointError(f"{self.name}: {value} {what} asked for, at most {limit:g} {what} per job here")
        super().admit_resources(r)

    def stage_file(self, src: str, kind: str, name: str, sha256: str, size: int) -> str:
        """Put the local file `src` under the work directory (over ssh) and return its path there."""
        dest = f"{self.workdir}/.staged/{kind}/{sha256[:16]}/{name}"
        if self.dry_run:
            return dest
        d, q = shlex.quote(dest.rsplit("/", 1)[0]), shlex.quote(dest)
        got = self._sh(f"set -e; mkdir -p {d}; cat > {q}.part; mv {q}.part {q}; sha256sum {q} | cut -c1-64",
                       stdin=Path(src).read_bytes(), timeout=1800).strip()
        if got != sha256:
            raise EndpointError(f"{self.name}: the staged copy {dest} does not match {src}")
        return dest

    def submit(self, handle: str, script: str, resources: Resources, after: Sequence[str] = ()) -> JobRecord:
        self.admit_resources(resources)
        if self.dry_run:
            raise EndpointError(f"dry run (HEPEP_SLURM_DRY_RUN): nothing submitted; the job file would have been:\n"
                                + self.header(handle, self.shape(resources)))
        return super().submit(handle, script, resources, after)

    def status(self, handle: str) -> JobStatus:
        js = super().status(handle)
        code = None
        if js.state != "working" and " exit " in (js.message or ""):
            first = js.message.rsplit(" exit ", 1)[1].split(":")[0]
            code = int(first) if first.isdigit() else None
        return JobStatus(js.state, js.message, js.site_state, js.job_id,
                         queued=js.state == "working" and js.site_state in ("PENDING", "CONFIGURING", "REQUEUED", ""),
                         exit_code=code)


def build(cfg: Settings, endpoint: SlurmSSHEndpoint = None) -> Backend:
    if cfg.agent:
        raise site.SiteConfigError("the Slurm backend has no agent mode")
    state = cfg.state / "slurm"
    ep = endpoint
    if ep is None:
        host = site.require("HEPEP_SLURM_HOST")
        options = shlex.split(site.setting("HEPEP_SLURM_SSH_OPTIONS") or "")
        command = site.setting("HEPEP_SLURM_CHECK_COMMAND")
        from ..runners import local_runner
        creds = Credentials(command, local_runner(), site.number("HEPEP_SLURM_CHECK_EVERY_S", 1800)) if command \
            else None
        ep = CappedSlurm(
            max_cores=int(site.number("HEPEP_SLURM_MAX_CORES", 4)), max_mem_gb=site.number("HEPEP_SLURM_MAX_MEM_GB", 8),
            max_minutes=site.number("HEPEP_SLURM_MAX_MINUTES", 480),
            stop_file=Path(site.setting("HEPEP_SLURM_STOP_FILE") or state / "STOP"),
            dry_run=(site.setting("HEPEP_SLURM_DRY_RUN") or "").lower() in ("1", "true", "yes"),
            credentials=creds, host=host, state_dir=state, name="slurm", runner=ssh_runner(host, options))

    def alive() -> bool:
        creds = getattr(ep, "credentials", None)
        return not ep.stopped() and (creds is None or creds.ok)

    def startup_check() -> None:
        creds = getattr(ep, "credentials", None)
        if creds is not None and not creds.refresh(force=True):
            raise EndpointError(f"{ep.name}: the cluster cannot be reached. " + creds.reason)

    rid = site.setting("HEPEP_SLURM_RESOURCE", "slurm")
    compute = (ComputeResource(
        rid, ep, f"A Slurm cluster reached by ssh, one batch job per IRI job. Limits of this service: {ep.max_cores} "
        f"cores and {ep.max_mem_gb:g} GB per job, at most {ep.max_minutes / 60:g} h; a job does not see the service's "
        "files, its directory is carried to it and back when it ends.", shared_fs=False, group=GROUP, alive=alive,
        poll_s=site.number("HEPEP_SLURM_POLL_S", 30), max_active=int(site.number("HEPEP_SLURM_MAX_ACTIVE", 5)),
        max_per_day=int(site.number("HEPEP_SLURM_MAX_PER_DAY", 20)),
        stage_limit_mb=site.number("HEPEP_SLURM_STAGE_MB", 100)),)
    return Backend(compute=compute, startup_check=startup_check)

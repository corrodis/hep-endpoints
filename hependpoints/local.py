"""The machine the caller runs on, as an endpoint: jobs run as detached processes here, within a budget meant for a
shared interactive machine, optionally contained (hependpoints.apptainer.Containment).

    <workdir>/<handle>/{job.sh, job.log, job.pid, job.done, out/}      (see hependpoints.detached)

Budget (arguments, else the environment):

  max_jobs      HEPEP_LOCAL_MAX_JOBS      jobs running at once (default 2)
  cores         HEPEP_LOCAL_CORES         cores all running jobs share (default 2); each job is pinned with taskset
                                          to the cores it asked for (default 1), so it cannot use more however many
                                          threads it starts, and learns their number from HEPEP_CORES and
                                          OMP_NUM_THREADS
  mem_gb        HEPEP_LOCAL_MEM_GB        memory all running jobs share (default half of the machine's); each job's
                                          share is its address-space limit (ulimit -v), which programs that reserve
                                          much more than they use may hit
  max_minutes   HEPEP_LOCAL_MAX_MINUTES   longest wall time (default 1440, a day)
  nice          HEPEP_LOCAL_NICE          priority (default 10)
  workdir       HEPEP_LOCAL_WORKDIR       job directories (default <state root>/local/jobs)

A job that asks for more than the whole budget, or for a GPU, is refused at submit. One that does not fit what is
free now waits, in order (``JobStatus.queued``), and is started by a later ``status`` call. A job whose process is
gone without an exit record (the machine rebooted, or the job was killed from outside) is failed.
"""
from __future__ import annotations

import contextlib
import fcntl
import logging
import os
import shlex
import signal
import subprocess
import time
from pathlib import Path
from typing import Callable, List, Optional

from . import EndpointError, JobRecord, JobStatus, Resources, StateDir, detached, site, spec_sha
from .apptainer import Containment
from .environment import DEFAULT as DEFAULT_ENVIRONMENT, JobEnvironment

log = logging.getLogger("hependpoints.local")


def machine_mem_gb() -> float:
    return os.sysconf("SC_PAGE_SIZE") * os.sysconf("SC_PHYS_PAGES") / 1024 ** 3


class LocalEndpoint:
    name = "local"

    def __init__(self, workdir: Optional[str] = None, state_dir: Optional[Path] = None, max_jobs: Optional[int] = None,
                 cores: Optional[int] = None, mem_gb: Optional[float] = None, max_minutes: Optional[int] = None,
                 nice: Optional[int] = None, environment: Optional[JobEnvironment] = None,
                 clock: Callable[[], float] = time.time, start: Optional[Callable[[str], None]] = None):
        def num(value, name, default):
            return value if value is not None else site.number(name, default)
        self.state = StateDir(Path(state_dir) if state_dir is not None else site.state_dir("local"))
        self.workdir = Path(workdir or site.setting("HEPEP_LOCAL_WORKDIR") or self.state.root / "jobs")
        self.max_jobs = int(num(max_jobs, "HEPEP_LOCAL_MAX_JOBS", 2))
        self.cores = int(num(cores, "HEPEP_LOCAL_CORES", 2))
        self.mem_gb = float(num(mem_gb, "HEPEP_LOCAL_MEM_GB", round(machine_mem_gb() / 2, 1)))
        self.max_minutes = int(num(max_minutes, "HEPEP_LOCAL_MAX_MINUTES", 1440))
        self.nice = int(num(nice, "HEPEP_LOCAL_NICE", 10))
        self.env = environment or DEFAULT_ENVIRONMENT
        self.clock = clock
        self._start = start or (lambda line: subprocess.run(["bash", "-c", line], check=True))
        allowed = sorted(os.sched_getaffinity(0))
        if self.cores > len(allowed):
            raise EndpointError(f"local: {self.cores} cores asked for, the machine lets this process use "
                                f"{len(allowed)}")
        self.cpus = allowed[-self.cores:]           # the last ones: interactive work tends to land on the first

    # -- files ---------------------------------------------------------------------------------------------------
    def _dir(self, handle: str) -> Path:
        return self.workdir / handle

    def _records(self) -> List[JobRecord]:
        return [r for r in (self.state.get(p.stem) for p in sorted(self.state.root.glob("*.json"))) if r]

    def _record(self, handle: str) -> JobRecord:
        rec = self.state.get(handle)
        if rec is None:
            raise EndpointError(f"local: no job {handle!r}")
        return rec

    @contextlib.contextmanager
    def _lock(self):
        with open(self.state.root / ".lock", "w") as fh:
            fcntl.flock(fh, fcntl.LOCK_EX)
            try:
                yield
            finally:
                fcntl.flock(fh, fcntl.LOCK_UN)

    # -- budget --------------------------------------------------------------------------------------------------
    def admit_resources(self, r: Resources) -> None:
        if r.gpus:
            raise EndpointError("local: no GPU here")
        if r.cores > self.cores:
            raise EndpointError(f"local: {r.cores} cores asked for, all jobs together get {self.cores}")
        if r.mem_gb > self.mem_gb:
            raise EndpointError(f"local: {r.mem_gb} GB asked for, all jobs together get {self.mem_gb:g} GB")
        if r.minutes > self.max_minutes:
            raise EndpointError(f"local: {r.minutes} min asked for, at most {self.max_minutes} min here")

    def _running(self) -> List[JobRecord]:
        return [r for r in self._records() if r.final is None and r.resources.get("launched_at")
                and self._job_state(r).state == "working"]

    def _queue(self) -> List[JobRecord]:
        return sorted((r for r in self._records() if r.final is None and not r.resources.get("launched_at")),
                      key=lambda r: r.submitted_at)

    def _free(self, running: List[JobRecord]):
        held = {c for r in running for c in r.resources.get("cpus", [])}
        mem = self.mem_gb - sum(r.resources.get("mem_gb", 0) for r in running)
        return [c for c in self.cpus if c not in held], mem

    # -- interface -----------------------------------------------------------------------------------------------
    def submit(self, handle: str, script: str, resources: Resources,
               contain: Optional[Containment] = None) -> JobRecord:
        with self._lock():
            sha = spec_sha(script, resources)
            old = self.state.get(handle)
            if old is not None:
                if old.spec_sha != sha:
                    raise EndpointError(f"{handle!r} was already submitted with a different script or resources")
                return old
            self.admit_resources(resources)
            d = self._dir(handle)
            (d / "out").mkdir(parents=True, exist_ok=True)
            os.chmod(d, 0o700)
            top = d if contain is None else d / "box"         # a container sees box/ only, not the control files
            for sub in (("out", "home", "tmp") if contain is not None else ()):
                (top / sub).mkdir(parents=True, exist_ok=True)
            (top / "job.sh").write_text(
                f"#!/bin/bash\nexport {self.env.job_dir_var}={shlex.quote(str(top))} "
                f"{self.env.out_var}={shlex.quote(str(top / 'out'))}\numask 077\n" + self.env.preamble + script)
            rec = JobRecord(handle, sha, "", str(d), self.clock(), dict(resources.__dict__))
            if contain is not None:
                rec.resources["contain"] = contain.to_dict()
            self.state.put(rec)
            self._advance_locked()
            return self._record(handle)

    def _advance(self) -> None:
        with self._lock():
            self._advance_locked()

    def _advance_locked(self) -> None:
        """Start waiting jobs, oldest first, while the next one fits; a job that does not fit holds the ones behind
        it (no overtaking: a big job would wait for ever behind a stream of small ones)."""
        running = self._running()
        for rec in self._queue():
            cpus, mem = self._free(running)
            need = max(1, int(rec.resources.get("cores", 1)))
            if len(running) >= self.max_jobs or need > len(cpus) or rec.resources.get("mem_gb", 0) > mem:
                return
            self._launch(rec, cpus[:need])
            running.append(rec)

    def _launch(self, rec: JobRecord, cpus: List[int]) -> None:
        d, res = Path(rec.remote_dir), rec.resources
        n, kb = len(cpus), int(float(res.get("mem_gb", 1)) * 1024 * 1024)
        limits = f"ulimit -v {kb}; exec nice -n {self.nice} taskset -c {','.join(map(str, cpus))}"
        contain = res.get("contain")
        if contain:
            box = d / "box"
            c = Containment.from_dict(contain)
            c = c.but(rw=c.rw + (str(box),))
            cmd = c.shell(["bash", str(box / "job.sh")], home=str(box / "home"), tmp=str(box / "tmp"),
                          outside={"HEPEP_CORES": str(n), "OMP_NUM_THREADS": str(n)})
        else:
            cmd = f"env HEPEP_CORES={n} OMP_NUM_THREADS={n} bash {shlex.quote(str(d / 'job.sh'))}"
        wall = max(1, int(res.get("minutes", 60))) * 60
        self._start(detached.line(d, wall, f"( {limits} {cmd} )"))
        res.update(launched_at=self.clock(), cpus=cpus)
        self.state.put(rec)
        log.info("job %s started here on cores %s, %s GB%s", rec.handle, ",".join(map(str, cpus)),
                 res.get("mem_gb"), ", contained" if contain else "")

    def _job_state(self, rec: JobRecord) -> JobStatus:
        if rec.final:
            return JobStatus(**rec.final)
        d, t0 = Path(rec.remote_dir), rec.resources.get("launched_at", rec.submitted_at)
        code = detached.exit_code(d)
        pid = (d / "job.pid").read_text().strip() if (d / "job.pid").exists() else ""
        if code is not None:
            cancelled, timedout = (d / "cancelled").exists(), (d / "timedout").exists()
            state = "completed" if code == 0 else ("cancelled" if cancelled and not timedout else "failed")
            js = JobStatus(state, "timed out (wall time)" if timedout else f"exit {code}", "", rec.job_id,
                           exit_code=code)
        elif not pid.isdigit():
            if self.clock() - t0 < 60:
                return JobStatus("working", "", "", rec.job_id)
            js = (JobStatus("cancelled", "cancelled before it started", "", rec.job_id) if (d / "cancelled").exists()
                  else JobStatus("failed", "the job did not start", "", rec.job_id))
        elif _alive(int(pid)):
            return JobStatus("working", "", "", rec.job_id)
        elif detached.exit_code(d) is not None:         # it ended between the two looks
            return self._job_state(rec)
        else:
            js = JobStatus("failed", "the job's process is gone without an exit record (killed from outside, or the "
                           "machine restarted)", "", rec.job_id)
        rec.final = js.__dict__.copy()
        rec.resources["ended_at"] = self.clock()
        self.state.put(rec)
        return js

    def status(self, handle: str) -> JobStatus:
        rec = self._record(handle)
        if rec.final:
            return JobStatus(**rec.final)
        self._advance()
        rec = self._record(handle)
        if rec.final:
            return JobStatus(**rec.final)
        if not rec.resources.get("launched_at"):
            ahead = [r.handle for r in self._queue()].index(handle)
            return JobStatus("working", f"queued ({ahead} ahead): waiting for cores or memory", "", rec.job_id,
                             queued=True)
        js = self._job_state(rec)
        if js.state != "working":
            self._advance()
        return js

    def fetch(self, handle: str, dest: Path) -> List[Path]:
        import shutil
        rec = self._record(handle)
        src, target = Path(rec.remote_dir), Path(dest) / handle
        target.mkdir(parents=True, exist_ok=True)
        if (src / "out").is_dir():
            shutil.copytree(src / "out", target / "out", dirs_exist_ok=True)
        if (src / "job.log").exists():
            shutil.copy2(src / "job.log", target / "job.log")
        return sorted(p for p in target.rglob("*") if p.is_file())

    def cancel(self, handle: str) -> str:
        with self._lock():
            rec = self._record(handle)
            if rec.final:
                return rec.final["state"]
            if not rec.resources.get("launched_at"):
                rec.final = JobStatus("cancelled", "cancelled while queued", "", rec.job_id).__dict__.copy()
                rec.resources["ended_at"] = self.clock()
                self.state.put(rec)
                return "cancelled"
        d = Path(rec.remote_dir)
        (d / "cancelled").write_text(str(self.clock()))      # the marker first, then the pid (hependpoints.detached)
        pid = (d / "job.pid").read_text().strip() if (d / "job.pid").exists() else ""
        if pid.isdigit():
            with contextlib.suppress(ProcessLookupError, PermissionError):
                os.killpg(int(pid), signal.SIGTERM)
        return "cancelled"


def _alive(pid: int) -> bool:
    try:
        os.kill(pid, 0)
    except ProcessLookupError:
        return False
    except PermissionError:
        return False                                # another user's process has the pid now: ours is gone
    return True

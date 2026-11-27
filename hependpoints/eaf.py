"""Fermilab EAF (Elastic Analysis Facility): an endpoint that runs jobs in the user's JupyterHub server, a CPU server or
one on an A100 MIG slice, driven from an FNAL interactive host with a hub API token.

EAF has no batch queue and no ssh: one server per user, either a CPU server or one holding one MIG slice (1g.10gb,
2g.20gb or 4g.40gb). A job is
a script started detached in a server terminal (websocket); it reads its inputs in place from FNAL storage and writes
``<workdir>/<handle>/{job.sh, job.log, job.pid, job.done, out/}`` on storage that EAF and the controlling host both
mount (under ``shared_prefix``), which that host reads directly: no transfer. The adapter

* starts the server when none runs: a CPU server (``cpu_profile``, ``cpu_image``) for a job that asks for no GPU, else a
  GPU server, trying slices in ``slices`` order (by default 2g.20gb, then 1g.10gb; 4g.40gb only when listed or asked
  for); a slice that does not become ready within ``slice_timeout_s`` counts as unavailable and its spawn is cancelled;
  reports "no capacity" when none starts. A job can ask for one slice with ``Resources.gpu_type`` ("1g.10gb",
  "2g.20gb" or "4g.40gb"); then only that slice is tried;
* runs a job in the server that is already up when it can: a CPU job runs on any server, a GPU job needs a GPU server.
  A GPU job with a gpu_type needs that slice. A server that does not fit is replaced only when the endpoint started
  it (see ``take_over``);
* runs one job at a time (one slice per user) and queues the rest: a submit while a job runs is recorded as queued
  (state ``working``, message "queued") and launched, oldest first, by the next ``status`` call that finds the slice
  free, so the points of a batch run back to back on one slice;
* keeps the server alive while jobs run: every ``status`` call posts user activity to the hub (the idle culler counts
  only activity) and jobs write a heartbeat; ``max_age_s`` (if the hub enforces one) refuses jobs whose wall time
  would outlive the server, and a job that dies with its server is reported ``failed`` with that reason;
* maps states from the files: ``job.done`` holds the exit code (also in ``JobStatus.exit_code``); no ``job.done``
  and a live server is ``working``; no ``job.done`` and no server, or a job past its wall time, is ``failed``; a job
  waiting for the slice is ``working`` with ``JobStatus.queued`` set;
* cancels by killing the job's process group (``job.pid``), not the server (a queued job is just dropped);
* runs a job contained when ``submit`` is given a ``Containment`` (hependpoints.apptainer): its script, home and /tmp
  then live in ``<workdir>/<handle>/box``, the only part of the job directory the container sees (the control files
  job.pid, job.done and job.log stay outside it), and a GPU job gets ``--nv``;
* stops the server when it falls idle: ``after_results`` and ``status`` stop it once no job runs or waits and
  ``linger_s`` (default 120 s) have passed since the last job ended; ``stop_idle`` does the same at once
  (``python -m hependpoints.eaf stop-idle``, or a cron). Inside the linger a detached watcher process waits it out
  (``idle_stop="watcher"``, the default); a caller that keeps running, such as a server, sets ``idle_stop="inline"``
  and calls ``tick()`` regularly instead, so no process is left behind;
* runs in the user's default server, or in a named server (``server_name``) so that the user's own default server
  is never in the way; a named server is removed when it is stopped;
* stops only a server it started itself. The user may have started their one server by hand, with notebooks open in
  it: such a server is used for jobs but never stopped. The endpoint records the ``started`` time of each server it
  starts (``.server-owned`` in the state dir) and counts a server as its own only when the hub reports that time.
  ``take_over`` treats every server as its own; ``stop_idle(force=True)`` (``stop-idle --force``) stops any server.

Configuration (arguments, else the environment):

  workdir         $HEPEP_EAF_WORKDIR         job directories, under shared_prefix (required)
  shared_prefix   $HEPEP_EAF_SHARED_PREFIX   storage prefix mounted by EAF and by the controlling host (required)
  token_file      $HEPEP_EAF_TOKEN_FILE, else $EAF_TOKEN_FILE   hub API token, mode 600 (needed for hub calls)
  hub             $HEPEP_EAF_HUB             default https://analytics-hub.fnal.gov
  linger_s        $HEPEP_EAF_LINGER_S, else $EAF_LINGER_S    default 120
  max_age_s       $HEPEP_EAF_MAX_AGE_S, else $EAF_MAX_AGE_S  server lifetime cap, if the hub enforces one
  take_over       $HEPEP_EAF_TAKE_OVER (1/true)  also stop servers this endpoint did not start (default off)
  server_name     $HEPEP_EAF_SERVER_NAME     a named server to run jobs in (the hub must allow named servers); unset
                                             or "-": the user's default server
  launch_wait_s   $HEPEP_EAF_LAUNCH_WAIT_S   0 (default): a submit whose server cannot be had now raises ("no capacity",
                                             a server in the way). > 0: the job is queued with the reason instead,
                                             retried at most every launch_retry_s (60 s), and fails after this many
                                             seconds
  idle_stop       $HEPEP_EAF_IDLE_STOP       "watcher" (default: a detached process stops the server after the linger)
                                             or "inline" (the caller calls tick())
  state_dir       $HEPEP_STATE_DIR/<name>    local job records (default ~/.hependpoints/eaf)
  environment     JobEnvironment             variable prefix, preamble, and the ``runtime`` hook (``runtime()``)
  profile, image  the hub spawner profile and the GPU image pattern (FNAL EAF defaults below)
  slices          $HEPEP_EAF_SLICES          GPU slices to try, in order, comma-separated (default 2g.20gb,1g.10gb)
  slice_timeout_s $HEPEP_EAF_SLICE_TIMEOUT_S how long one slice may take to start (default 180 s, at most
                                             start_timeout_s)
  cpu_profile     $HEPEP_EAF_CPU_PROFILE     spawner profile of a CPU server (FNAL EAF default below)
  cpu_image       $HEPEP_EAF_CPU_IMAGE       image of a CPU server (default: the hub's generic AL9 image)

A missing required setting raises hependpoints.site.SiteConfigError naming it. ``hub_client`` is injectable for
tests (see FakeHub in the tests). Subclasses may read other variable names by overriding the *_VARS attributes, and
point the idle watcher at their own module with WATCHER_MODULE.
"""
from __future__ import annotations

import json
import logging
import os
import re
import shlex
import ssl
import time
import urllib.error
import urllib.request
from pathlib import Path
from typing import Callable, Dict, List, Optional, Sequence

from . import EndpointError, JobRecord, JobStatus, Resources, StateDir, site, spec_sha
from .apptainer import Containment
from .environment import DEFAULT as DEFAULT_ENVIRONMENT, JobEnvironment

PROFILE = "fife-sl7-unpriv-gpu-a100"
IMAGE = "fife-al9-unpriv-htcondor-gpu-a100-{gb}gb"
SLICES = ("2g.20gb", "1g.10gb")        # 4g.40gb only when a job asks for it or the setting lists it
CPU_PROFILE = "fife-sl7-unpriv-interactive-htcondor"
CPU_IMAGE = "AL9-pixi"
log = logging.getLogger("hependpoints.eaf")      # server actions at INFO; silent unless the caller configures it
SLICE_GB = {"4g.40gb": 40, "2g.20gb": 20, "1g.10gb": 10}
HUB = "https://analytics-hub.fnal.gov"


class HubClient:
    """The JupyterHub REST calls the endpoint needs (token auth), plus terminal stdin over a websocket.

    server_name "" is the user's default server; any other name is a named server (if the hub allows them), which
    is removed again when stopped, so that it does not keep one of the user's named-server places."""

    def __init__(self, hub: str, token_file: str, timeout_s: float = 60.0, server_name: str = ""):
        self.hub, self.token_file, self.timeout_s = hub.rstrip("/"), token_file, timeout_s
        self.server_name = server_name

    def _server_path(self) -> str:
        user = self.user()["name"]
        return f"/hub/api/users/{user}/servers/{self.server_name}" if self.server_name else f"/hub/api/users/{user}/server"

    def _token(self) -> str:
        if not self.token_file or not os.path.exists(self.token_file):
            raise EndpointError("eaf: no hub token file (HEPEP_EAF_TOKEN_FILE); make one at <hub>/hub/token")
        if os.stat(self.token_file).st_mode & 0o077:
            raise EndpointError(f"eaf: {self.token_file} is readable by others; chmod 600 it")
        return open(self.token_file).read().strip()

    def call(self, method: str, path: str, body: Optional[dict] = None):
        req = urllib.request.Request(self.hub + path, method=method,
                                     data=None if body is None else json.dumps(body).encode(),
                                     headers={"Authorization": "token " + self._token(),
                                              "Content-Type": "application/json"})
        try:
            with urllib.request.urlopen(req, timeout=self.timeout_s, context=ssl.create_default_context()) as r:
                data = r.read()
                return r.status, (json.loads(data) if data else None)
        except urllib.error.HTTPError as e:
            raise EndpointError(f"eaf: {method} {path} -> HTTP {e.code}: {e.read().decode(errors='replace')[:300]}")
        except (urllib.error.URLError, TimeoutError) as e:
            raise EndpointError(f"eaf: {method} {path} failed: {e} (EAF is reachable only from the FNAL network)")

    def user(self) -> dict:
        return self.call("GET", "/hub/api/user")[1]

    def server(self) -> Optional[dict]:
        return (self.user().get("servers") or {}).get(self.server_name)

    def start(self, options: dict) -> None:
        try:
            self.call("POST", self._server_path(), options)
        except EndpointError as e:
            if self.server_name and "maximum" in str(e):
                raise EndpointError(f"{e} -- the hub allows only so many named servers: remove one you no longer "
                                    "need at the hub's home page, or set HEPEP_EAF_SERVER_NAME=- to use the default "
                                    "server") from None
            raise

    def stop(self) -> None:
        self.call("DELETE", self._server_path(), {"remove": True} if self.server_name else None)

    def activity(self, when: str) -> None:
        """Report activity for this server (the hub's idle culler counts activity, not CPU)."""
        self.call("POST", f"/hub/api/users/{self.user()['name']}/activity",
                  {"last_activity": when, "servers": {self.server_name: {"last_activity": when}}})

    def user_name(self) -> str:
        return self.user()["name"]

    def send(self, line: str) -> None:
        """Type one line into a new server terminal (needs the optional websocket-client package)."""
        import websocket
        s = self.server()
        if not (s and s.get("ready")):
            raise EndpointError("eaf: no running server")
        _, term = self.call("POST", s["url"] + "api/terminals", {})
        url = self.hub.replace("https://", "wss://") + s["url"] + f"terminals/websocket/{term['name']}"
        ws = websocket.create_connection(url, header=["Authorization: token " + self._token()], timeout=30)
        try:
            ws.send(json.dumps(["stdin", line + "\r"]))
            time.sleep(2)
        finally:
            ws.close()


def slice_of(options: Optional[dict]) -> str:
    img = (options or {}).get("imagegpu", "")
    for name, gb in SLICE_GB.items():
        if img.endswith(f"-{gb}gb"):
            return name
    return ""


def kind_of(server: Optional[dict]) -> str:
    """"gpu" or "cpu": the kind of a server, from the options it was started with (by this endpoint or at the hub's
    form). A server whose options say nothing of a GPU counts as a CPU server."""
    opts = (server or {}).get("user_options") or {}
    if slice_of(opts) or "gpu" in str(opts.get("profile", "")) or any(
            str(k).endswith("imagegpu") and v for k, v in opts.items()):
        return "gpu"
    return "cpu"


class EAFEndpoint:
    WORKDIR_VARS = ("HEPEP_EAF_WORKDIR",)
    SHARED_PREFIX_VARS = ("HEPEP_EAF_SHARED_PREFIX",)
    TOKEN_VARS = ("HEPEP_EAF_TOKEN_FILE", "EAF_TOKEN_FILE")
    LINGER_VARS = ("HEPEP_EAF_LINGER_S", "EAF_LINGER_S")
    MAX_AGE_VARS = ("HEPEP_EAF_MAX_AGE_S", "EAF_MAX_AGE_S")
    TAKE_OVER_VARS = ("HEPEP_EAF_TAKE_OVER",)
    CPU_PROFILE_VARS = ("HEPEP_EAF_CPU_PROFILE",)
    CPU_IMAGE_VARS = ("HEPEP_EAF_CPU_IMAGE",)
    SLICES_VARS = ("HEPEP_EAF_SLICES",)
    IDLE_STOP_VARS = ("HEPEP_EAF_IDLE_STOP",)
    SERVER_NAME_VARS = ("HEPEP_EAF_SERVER_NAME",)
    LAUNCH_WAIT_VARS = ("HEPEP_EAF_LAUNCH_WAIT_S",)
    SLICE_TIMEOUT_VARS = ("HEPEP_EAF_SLICE_TIMEOUT_S",)
    CONFIG_HINT = site.DEFAULT_HINT
    WATCHER_MODULE = "hependpoints.eaf"

    def __init__(self, workdir: str | None = None, shared_prefix: str | None = None,
                 state_dir: str | Path | None = None, token_file: Optional[str] = None, hub: str | None = None,
                 slices: Optional[Sequence[str]] = None, slice_timeout_s: Optional[float] = None,
                 start_timeout_s: float = 420.0, poll_s: float = 10.0, hub_client: Optional[HubClient] = None,
                 linger_s: Optional[float] = None, max_age_s: Optional[float] = None,
                 clock: Callable[[], float] = time.time, sleep: Callable[[float], None] = time.sleep,
                 name: str = "eaf", environment: Optional[JobEnvironment] = None, profile: str = PROFILE,
                 image: str = IMAGE, take_over: Optional[bool] = None, cpu_profile: Optional[str] = None,
                 cpu_image: Optional[str] = None, idle_stop: Optional[str] = None,
                 server_name: Optional[str] = None, launch_wait_s: Optional[float] = None,
                 launch_retry_s: float = 60.0, **_ignored):
        self.name = name
        self.workdir = (workdir or site.require(*self.WORKDIR_VARS, hint=self.CONFIG_HINT)).rstrip("/")
        self.shared_prefix = shared_prefix or site.require(*self.SHARED_PREFIX_VARS, hint=self.CONFIG_HINT)
        if not self.workdir.startswith(self.shared_prefix):
            raise EndpointError(f"eaf: workdir must be under {self.shared_prefix} (shared by EAF and the host)")
        if slices is None:
            env_slices = self._first(self.SLICES_VARS)
            slices = [s.strip() for s in env_slices.split(",") if s.strip()] if env_slices else SLICES
        bad = [s for s in slices if s not in SLICE_GB]
        if bad or not slices:
            raise EndpointError(f"eaf: unknown slices {bad}; choose from {list(SLICE_GB)}")
        self.slices = tuple(slices)
        self.profile, self.image = profile, image
        self.cpu_profile = cpu_profile or self._first(self.CPU_PROFILE_VARS) or CPU_PROFILE
        self.cpu_image = cpu_image or self._first(self.CPU_IMAGE_VARS) or CPU_IMAGE
        self.idle_stop = idle_stop or self._first(self.IDLE_STOP_VARS) or "watcher"
        if self.idle_stop not in ("watcher", "inline"):
            raise EndpointError(f"eaf: idle_stop must be 'watcher' or 'inline', not {self.idle_stop!r}")
        self.env = environment or DEFAULT_ENVIRONMENT
        self.state = StateDir(Path(state_dir).expanduser() if state_dir is not None else site.state_dir(name))
        # inline: a stop is due once the linger has passed (also after a restart, if a server of ours may still run)
        self._stop_pending = self.idle_stop == "inline" and self._owned_file.exists()
        name = server_name if server_name is not None else (self._first(self.SERVER_NAME_VARS) or "")
        self.server_name = "" if name == "-" else name
        wait = launch_wait_s if launch_wait_s is not None else self._first(self.LAUNCH_WAIT_VARS)
        self.launch_wait_s, self.launch_retry_s = float(wait or 0), float(launch_retry_s)
        if self.server_name and not re.fullmatch(r"[A-Za-z0-9][A-Za-z0-9_-]{0,63}", self.server_name):
            raise EndpointError(f"eaf: server_name {self.server_name!r}: letters, digits, _ and - only")
        self.hub = hub_client or HubClient(hub or site.setting("HEPEP_EAF_HUB", HUB),
                                           token_file or self._first(self.TOKEN_VARS) or "",
                                           server_name=self.server_name)
        self.start_timeout_s, self.poll_s = start_timeout_s, poll_s
        if slice_timeout_s is None:
            env_st = self._first(self.SLICE_TIMEOUT_VARS)
            slice_timeout_s = float(env_st) if env_st else min(180.0, start_timeout_s)
        self.slice_timeout_s = float(slice_timeout_s)
        self.clock, self.sleep = clock, sleep
        self.linger_s = float(self._first(self.LINGER_VARS) or 120 if linger_s is None else linger_s)
        env_age = self._first(self.MAX_AGE_VARS)
        self.max_age_s = float(env_age) if max_age_s is None and env_age else max_age_s
        self.take_over = (take_over if take_over is not None
                          else (self._first(self.TAKE_OVER_VARS) or "").lower() in ("1", "true", "yes"))

    @staticmethod
    def _first(names) -> Optional[str]:
        for n in names:
            v = site.setting(n)
            if v:
                return v
        return None

    def runtime(self) -> Dict[str, str]:
        """Named shell definitions supplied by the experiment's JobEnvironment.runtime hook."""
        if self.env.runtime is None:
            raise EndpointError(f"{self.name}: no runtime hook configured (JobEnvironment.runtime)")
        return self.env.runtime(self)

    # -- files on shared storage ------------------------------------------------------------------------------------
    def _dir(self, handle: str) -> Path:
        return Path(self.workdir) / handle

    def _read(self, handle: str, name: str) -> Optional[str]:
        p = self._dir(handle) / name
        return p.read_text() if p.exists() else None

    # -- server --------------------------------------------------------------------------------------------------
    @property
    def _owned_file(self) -> Path:
        return self.state.root / ".server-owned"

    def _mark_ours(self, s: dict) -> None:
        """Remember the server this endpoint just started, by the start time the hub reports for it."""
        self._owned_file.write_text((s or {}).get("started") or "")

    def owns(self, s: Optional[dict]) -> bool:
        """True when `s` is a server this endpoint started (or take_over is set). A server the user started by hand,
        or one whose start time is unknown, is not ours."""
        if not s:
            return False
        if self.take_over:
            return True
        started = s.get("started") or ""
        try:
            return bool(started) and self._owned_file.read_text().strip() == started
        except FileNotFoundError:
            return False

    def _ready_server(self, resources: Resources) -> dict:
        """A server that can run the job: the running one if it fits (any server for a CPU job, a GPU server for a GPU
        job), else a new one. A CPU server in the way of a GPU job is stopped first only if it is ours."""
        want = "gpu" if resources.gpus else "cpu"
        s = self.hub.server()
        if s and s.get("pending") == "spawn":         # started by someone else just now: wait for it
            t0 = self.clock()
            while self.clock() - t0 < self.start_timeout_s:
                self.sleep(self.poll_s)
                s = self.hub.server()
                if s and s.get("ready"):
                    break
                if not (s and s.get("pending")):
                    break
        s = self.hub.server()
        if s and s.get("ready"):
            if self._fits(s, resources):
                return s
            have = slice_of(s.get("user_options")) or kind_of(s)
            need = resources.gpu_type or "a GPU server"
            if not self.owns(s):
                raise EndpointError(f"eaf: a server ({have}) that this endpoint did not start is running, and the job "
                                    f"needs {need}: stop it at the hub (or set HEPEP_EAF_TAKE_OVER=1)")
            log.info("stopping our idle server %s (%s): the next job needs %s", self._label(), have, need)
            self.hub.stop()                             # our idle server of the wrong kind or size: replaced
            self._owned_file.unlink(missing_ok=True)
            s = self._wait_gone()
        if s and s.get("pending"):
            raise EndpointError("eaf: a server is starting or stopping; retry shortly")
        if want == "cpu":
            return self._start({"profile": self.cpu_profile, "imagecpu": self.cpu_image}, "the CPU server",
                               self.start_timeout_s)
        tried = []
        for sl in ((resources.gpu_type,) if resources.gpu_type else self.slices):
            try:
                return self._start({"profile": self.profile, "imagegpu": self.image.format(gb=SLICE_GB[sl])}, sl,
                                   self.slice_timeout_s)
            except EndpointError as e:
                log.info("%s", e)
                tried.append(sl)
        raise EndpointError(f"eaf: no capacity: no slice of {tried} started within {self.slice_timeout_s:.0f} s")

    @staticmethod
    def _fits(s: dict, resources: Resources) -> bool:
        """A CPU job runs on any server; a GPU job needs a GPU server, and the asked-for slice if it names one."""
        if not resources.gpus:
            return True
        if kind_of(s) != "gpu":
            return False
        return not resources.gpu_type or slice_of(s.get("user_options")) == resources.gpu_type

    def _start(self, options: dict, what: str, timeout_s: float) -> dict:
        """Start a server with these options and wait for it; on a timeout cancel the spawn and raise."""
        log.info("starting server %s: %s", self._label(), what)
        self.hub.start(options)
        t0 = self.clock()
        while self.clock() - t0 < timeout_s:
            s = self.hub.server()
            if s and s.get("ready"):
                self._mark_ours(s)
                log.info("server %s ready after %.0f s", self._label(), self.clock() - t0)
                return s
            self.sleep(self.poll_s)
        self.hub.stop()                                 # cancel the spawn that did not get its resources
        self.sleep(self.poll_s)
        raise EndpointError(f"eaf: no capacity: {what} did not start within {timeout_s:.0f} s")

    def _wait_gone(self) -> Optional[dict]:
        """Wait until the stopped server is gone; EndpointError if it is still there after start_timeout_s."""
        t0 = self.clock()
        while True:
            s = self.hub.server()
            if not s:
                return None
            if self.clock() - t0 >= self.start_timeout_s:
                raise EndpointError("eaf: the previous server did not stop in time; retry shortly")
            self.sleep(self.poll_s)

    def _records(self) -> List[JobRecord]:
        return [JobRecord(**json.loads(p.read_text())) for p in sorted(self.state.root.glob("*.json"))]

    def _running_job(self) -> Optional[str]:
        """Handle of a launched job that still runs here (one slice per user), or None."""
        for rec in self._records():
            if rec.final is None and rec.resources.get("launched_at") and self._job_state(rec).state == "working":
                return rec.handle
        return None

    def _queue(self) -> List[JobRecord]:
        """Jobs waiting for the slice, oldest first."""
        q = [r for r in self._records() if r.final is None and not r.resources.get("launched_at")]
        return sorted(q, key=lambda r: r.submitted_at)

    def _server_age(self, s: dict) -> Optional[float]:
        st = s.get("started")
        if not st:
            return None
        import datetime as _dt
        t = _dt.datetime.fromisoformat(st.replace("Z", "+00:00")).timestamp()
        return self.clock() - t

    def launch_line(self, d: Path, resources: Resources, contain: Optional[Containment] = None) -> str:
        """The line typed into a server terminal: one detached process group (setsid), its leader's pid in job.pid
        for cancel, a watchdog for the wall time, and the exit code in job.done (143 on TERM, with a marker telling
        a cancel from a timeout). With `contain`, the job script runs in its container, which sees d/box."""
        q = {k: shlex.quote(str(d / k)) for k in ("job.sh", "job.log", "job.pid", "job.done", "timedout", "job.alive",
                                                    "cancelled")}
        # job.done is written whole (a temporary file renamed), so a reader never sees it half written; a cancel that
        # came before the pid existed left the "cancelled" marker, which the job checks right after writing its pid
        done = lambda rc: f"echo exit={rc} > {q['job.done']}.tmp && mv {q['job.done']}.tmp {q['job.done']}"  # noqa: E731
        wall = max(1, int(resources.minutes)) * 60
        run = f"bash {q['job.sh']}"
        if contain is not None:
            box = d / "box"
            c = contain.but(rw=contain.rw + (str(box),), gpu=bool(resources.gpus))
            # nproc inside a container without /proc sees the whole machine, not the server: measured outside
            run = c.shell(["bash", str(box / "job.sh")], home=str(box / "home"), tmp=str(box / "tmp"),
                          outside={"HEPEP_CORES": "$(nproc)", "OMP_NUM_THREADS": "$(nproc)"})
        inner = (f"trap {shlex.quote(done(143) + '; exit 143')} TERM; echo $$ > {q['job.pid']}; "
                 f"[ -e {q['cancelled']} ] && {{ {done(143)}; exit 143; }}; "
                 f"( sleep {wall}; echo 1 > {q['timedout']}; kill -TERM -- -$$ ) & w=$!; "
                 f"( while :; do date +%s > {q['job.alive']}; sleep 60; done ) & hb=$!; "
                 f"{run}; rc=$?; kill $w $hb 2>/dev/null; {done('$rc')}")
        return f"setsid nohup bash -c {shlex.quote(inner)} > {q['job.log']} 2>&1 < /dev/null &"

    def header(self, d: Path) -> str:
        return (f"#!/bin/bash\nexport {self.env.job_dir_var}={shlex.quote(str(d))} "
                f"{self.env.out_var}={shlex.quote(str(d / 'out'))}\numask 077\n"
                "command -v nvidia-smi >/dev/null && nvidia-smi -L\n")

    # -- interface -----------------------------------------------------------------------------------------------
    def _lock(self):
        """One submit/launch at a time across threads and processes (callers submit independent steps from threads,
        and two concurrent server starts get HTTP 500 from the hub): an flock on the state dir."""
        import contextlib
        import fcntl

        @contextlib.contextmanager
        def held():
            with open(self.state.root / ".lock", "w") as fh:
                fcntl.flock(fh, fcntl.LOCK_EX)
                try:
                    yield
                finally:
                    fcntl.flock(fh, fcntl.LOCK_UN)
        return held()

    def admit_resources(self, resources: Resources) -> None:
        """Check deterministic lifetime/device restrictions without starting a server."""
        if resources.gpus > 1:
            raise EndpointError("eaf: one MIG slice per user; gpus must be 0 or 1")
        if resources.gpus and resources.gpu_type and resources.gpu_type not in SLICE_GB:
            raise EndpointError(f"eaf: gpu_type {resources.gpu_type!r} is not a slice; choose from {list(SLICE_GB)}")
        if self.max_age_s and 60 * resources.minutes > self.max_age_s:
            raise EndpointError(f"eaf: wall time {resources.minutes} min exceeds the server lifetime "
                                f"{self.max_age_s / 60:.0f} min")

    def submit(self, handle: str, script: str, resources: Resources,
               contain: Optional[Containment] = None) -> JobRecord:
        with self._lock():
            return self._submit(handle, script, resources, contain)

    def _submit(self, handle: str, script: str, resources: Resources,
                contain: Optional[Containment] = None) -> JobRecord:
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
        if contain is None:
            (d / "job.sh").write_text(self.header(d) + self.env.preamble + script)
        else:                                       # the container sees box/ only, not the control files beside it
            box = d / "box"
            for sub in ("out", "home", "tmp"):
                (box / sub).mkdir(parents=True, exist_ok=True)
            (box / "job.sh").write_text(self.header(box) + self.env.preamble + script)
        rec = JobRecord(handle, sha, "", str(d), self.clock(), dict(resources.__dict__))
        if contain is not None:
            rec.resources["contain"] = contain.to_dict()
        if self._running_job() or self._queue():
            self.state.put(rec)                     # queued: launched by a later status call
            return rec
        try:
            self._launch(rec)                       # may raise "no capacity": nothing recorded then
        except EndpointError as e:
            if not self.launch_wait_s:
                raise
            self._launch_failed(rec, e)             # launch_wait_s: queued with the reason, retried later
        return rec

    def _label(self) -> str:
        return repr(self.server_name) if self.server_name else "(default)"

    def _launch_failed(self, rec: JobRecord, e: EndpointError) -> None:
        log.info("job %s not launched yet, retried later: %s", rec.handle, e)
        rec.resources["last_launch_error"] = str(e)[:300]
        rec.resources["last_launch_try"] = self.clock()
        self.state.put(rec)

    def _expired(self, rec: JobRecord) -> bool:
        """With launch_wait_s: a queued job that could not be launched within it is failed, with the last reason."""
        if not (self.launch_wait_s and rec.final is None and not rec.resources.get("launched_at")
                and rec.resources.get("last_launch_error")
                and self.clock() - rec.submitted_at > self.launch_wait_s):
            return False
        rec.final = JobStatus("failed", f"could not be started within {self.launch_wait_s / 60:.0f} min: "
                              + rec.resources["last_launch_error"], "", rec.job_id).__dict__.copy()
        rec.resources["ended_at"] = self.clock()
        self.state.put(rec)
        return True

    def _launch(self, rec: JobRecord) -> None:
        res = Resources(**{k: rec.resources[k] for k in Resources.__dataclass_fields__ if k in rec.resources})
        s = self._ready_server(res)
        if self.max_age_s:
            age = self._server_age(s) or 0.0
            if age + 60 * res.minutes > self.max_age_s:
                raise EndpointError(f"eaf: the server ({age / 60:.0f} min old) would reach its lifetime "
                                    f"{self.max_age_s / 60:.0f} min before a {res.minutes} min job ends; retry after it stops")
        contain = rec.resources.get("contain")
        self.hub.send(self.launch_line(Path(rec.remote_dir), res,
                                       Containment.from_dict(contain) if contain else None))
        log.info("job %s launched in server %s (%s)%s", rec.handle, self._label(),
                 slice_of(s.get("user_options")) or kind_of(s), ", contained" if contain else "")
        rec.resources.update(slice=slice_of(s.get("user_options")), server=kind_of(s), launched_at=self.clock())
        self.state.put(rec)

    def _advance(self) -> None:
        """Launch the oldest queued job if the slice is free (one job at a time)."""
        with self._lock():
            self._advance_locked()

    def _advance_locked(self) -> None:
        if self._running_job():
            return
        q = [r for r in self._queue() if not self._expired(r)]
        if not q:
            return
        last = q[0].resources.get("last_launch_try")
        if self.launch_wait_s and last and self.clock() - last < self.launch_retry_s:
            return                              # tried a moment ago: no new spawn attempt yet
        try:
            self._launch(q[0])
        except EndpointError as e:              # no capacity now: stays queued, reported in its status message
            self._launch_failed(q[0], e)

    def _record(self, handle: str) -> JobRecord:
        rec = self.state.get(handle)
        if rec is None:
            raise EndpointError(f"{self.name}: no job {handle!r}")
        return rec

    def _job_state(self, rec: JobRecord) -> JobStatus:
        """State of a launched job from its files and the server (no queue handling, no side effects but caching)."""
        if rec.final:
            return JobStatus(**rec.final)
        slice_ = rec.resources.get("slice") or rec.resources.get("server", "")
        t0 = rec.resources.get("launched_at", rec.submitted_at)
        h = rec.handle
        done = self._read(h, "job.done")
        if done is not None and done.strip().split("=")[-1].isdigit():
            code = done.strip().split("=")[-1]
            cancelled, timedout = self._read(h, "cancelled") is not None, self._read(h, "timedout") is not None
            state = "completed" if code == "0" else ("cancelled" if cancelled and not timedout else "failed")
            js = JobStatus(state, "timed out (wall time)" if timedout else f"exit {code}", slice_, rec.job_id,
                           exit_code=int(code) if code.isdigit() else None)
        elif self.clock() - t0 > 60 * rec.resources.get("minutes", 60) + 120:
            js = JobStatus("failed", "no exit record after the wall time (server culled or stopped?)", slice_, rec.job_id)
        elif self._read(h, "job.pid") is None and self.clock() - t0 > 120:
            js = (JobStatus("cancelled", "cancelled before it started", slice_, rec.job_id)
                  if self._read(h, "cancelled") is not None else
                  JobStatus("failed", "the job never started in the server terminal", slice_, rec.job_id))
        else:
            s = self.hub.server()
            if not (s and s.get("ready")):
                alive = self._read(h, "job.alive")
                last = f"; last heartbeat {self.clock() - float(alive):.0f} s ago" if alive and alive.strip().isdigit() else ""
                js = JobStatus("failed", "the EAF server stopped before the job finished (culled, or stopped by hand)"
                               + last, slice_, rec.job_id)
            else:
                return JobStatus("working", "", slice_, rec.job_id)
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
        if not rec.resources.get("launched_at") and (rec.final or self._expired(rec)):
            return JobStatus(**rec.final)               # cancelled or given up while queued
        if not rec.resources.get("launched_at"):
            ahead = [r.handle for r in self._queue()].index(handle)
            err = rec.resources.get("last_launch_error", "")
            return JobStatus("working", f"queued ({ahead} ahead){'; ' + err if err else ''}", "", rec.job_id,
                             queued=True)
        js = self._job_state(rec)
        if js.state == "working":
            self.keepalive()
        else:
            self._advance()
            self._stop_when_idle()
        return js

    def keepalive(self) -> None:
        """Tell the hub the server is in use (its idle culler counts activity, not CPU)."""
        try:
            import datetime as _dt
            now = _dt.datetime.fromtimestamp(self.clock(), _dt.timezone.utc).strftime("%Y-%m-%dT%H:%M:%S.000Z")
            if hasattr(self.hub, "activity"):
                self.hub.activity(now)
            else:
                self.hub.call("POST", f"/hub/api/users/{self.hub.user_name()}/activity", {"last_activity": now})
        except (EndpointError, AttributeError, KeyError):
            pass                                    # best effort: a failed ping must not fail a status call

    def fetch(self, handle: str, dest: Path) -> List[Path]:
        """Copy out/ and job.log into dest/<handle>/ (both are on shared storage already)."""
        import shutil
        rec = self._record(handle)
        src, target = Path(rec.remote_dir), Path(dest) / handle
        if (src / "out").is_dir():
            shutil.copytree(src / "out", target / "out", dirs_exist_ok=True)
        target.mkdir(parents=True, exist_ok=True)
        if (src / "job.log").exists():
            shutil.copy2(src / "job.log", target / "job.log")
        return sorted(p for p in target.rglob("*") if p.is_file())

    def cancel(self, handle: str) -> str:
        rec = self._record(handle)
        if rec.final:
            return rec.final["state"]
        if not rec.resources.get("launched_at"):            # queued: drop it
            rec.final = JobStatus("cancelled", "cancelled while queued", "", rec.job_id).__dict__.copy()
            rec.resources["ended_at"] = self.clock()
            self.state.put(rec)
            return "cancelled"
        st = self._job_state(rec)
        if st.state != "working":
            return st.state
        # the marker first, then the pid: a job that writes its pid after this finds the marker and stops at once
        (Path(rec.remote_dir) / "cancelled").write_text(str(self.clock()))
        pid = (self._read(handle, "job.pid") or "").strip()
        if pid.isdigit():
            self.hub.send(f"kill -TERM -- -{pid} 2>/dev/null || kill -TERM {pid}")
        return "cancelled"

    def after_results(self, handle: str) -> None:
        """Called once a job's results are read: launch the next queued job, or stop an idle server."""
        self._advance()
        self._stop_when_idle()

    def _stop_when_idle(self) -> bool:
        """Stop the server if nothing runs or waits and the linger has passed; otherwise, when it is only the linger
        that keeps it, leave a detached watcher that stops it once the linger has passed. A caller that polls
        `status` until a job ends and never calls again (no `after_results`) must not leave a slice running.
        True if a stop was sent now."""
        if self._running_job() or self._queue():
            return False
        if self.stop_idle(linger=True):
            return True
        ends = [r.resources.get("ended_at", 0.0) for r in self._records()]
        if self.linger_s > 0 and ends and self.clock() - max(ends) < self.linger_s:
            if self.idle_stop == "inline":
                self._stop_pending = True               # tick() stops it once the linger has passed
            else:
                self._spawn_watcher()
        return False

    def tick(self) -> bool:
        """For a caller that keeps running (idle_stop="inline"): call this regularly, every few seconds to a minute.
        Stops the endpoint's own server once nothing runs or waits and linger_s have passed since the last job ended.
        Cheap when nothing is due (no hub call). True if a stop was sent."""
        if not self._stop_pending:
            return False
        with self._lock():
            if self._running_job() or self._queue():
                self._stop_pending = False              # work arrived: its end schedules the next stop
                return False
            if self.stop_idle(linger=True):
                self._stop_pending = False
                return True
            ends = [r.resources.get("ended_at", 0.0) for r in self._records()]
            if ends and self.clock() - max(ends) < self.linger_s:
                return False                            # still inside the linger
            self._stop_pending = False                  # no server, or not ours: nothing to do
            return False

    def _watcher_argv(self) -> List[str]:
        import sys
        return [sys.executable, "-m", self.WATCHER_MODULE, "stop-idle", "--wait",
                "--state-dir", str(self.state.root), "--workdir", self.workdir,
                "--shared-prefix", self.shared_prefix]

    def _spawn_watcher(self) -> None:
        """Start `python -m <WATCHER_MODULE> stop-idle --wait` detached, unless one already waits."""
        import subprocess
        pidf = self.state.root / ".watcher.pid"
        if pidf.exists():
            try:
                os.kill(int(pidf.read_text().strip()), 0)
                return                                  # one is already waiting
            except (ValueError, ProcessLookupError, PermissionError):
                pass
        env = dict(os.environ, HEPEP_EAF_LINGER_S=str(self.linger_s))
        env.setdefault("HEPEP_EAF_TOKEN_FILE", getattr(self.hub, "token_file", "") or "")
        log = open(self.state.root / ".watcher.log", "a")
        pr = subprocess.Popen(self._watcher_argv(), stdin=subprocess.DEVNULL, stdout=log, stderr=log, env=env,
                              start_new_session=True)
        pidf.write_text(str(pr.pid))

    def wait_and_stop(self, max_wait_s: float = 3600.0) -> bool:
        """Sleep until linger_s after the last job ended, then stop the server if still idle (a new job resets it)."""
        t0 = self.clock()
        while self.clock() - t0 < max_wait_s:
            if self._running_job() or self._queue():
                return False                            # work arrived: its own after_results will handle the stop
            ends = [r.resources.get("ended_at", 0.0) for r in self._records()]
            left = self.linger_s - (self.clock() - max(ends)) if ends else 0.0
            if left <= 0:
                return self.stop_idle(linger=True)
            self.sleep(min(left + 1, 60))
        return False

    def stop_idle(self, linger: bool = False, force: bool = False) -> bool:
        """Stop the server when no job runs or waits; with linger, only linger_s after the last job ended (so points
        arriving in a burst reuse the slice). Only a server this endpoint started is stopped, unless force. True if a
        stop was sent."""
        if self._running_job() or self._queue():
            return False
        if linger:
            ends = [r.resources.get("ended_at", 0.0) for r in self._records()]
            if ends and self.clock() - max(ends) < self.linger_s:
                return False
        s = self.hub.server()
        if s and (s.get("ready") or s.get("pending")) and (force or self.owns(s)):
            log.info("stopping server %s: %s", self._label(), "forced" if force else
                     f"idle, linger of {self.linger_s:.0f} s over" if linger else "idle")
            self.hub.stop()
            self._owned_file.unlink(missing_ok=True)
            return True
        return False


def main(argv=None, endpoint_cls=EAFEndpoint, default_state_dir: Optional[str] = None) -> int:
    """python -m hependpoints.eaf {server|jobs|stop-idle} [--state-dir D] (needs HEPEP_EAF_TOKEN_FILE).

    An experiment package reuses this with its own endpoint class and default state dir."""
    import argparse
    ap = argparse.ArgumentParser(description=main.__doc__)
    ap.add_argument("cmd", choices=("server", "jobs", "stop-idle"))
    ap.add_argument("--state-dir", default=default_state_dir or str(site.state_dir("eaf")))
    ap.add_argument("--workdir", default=None, help="job directories (default: the endpoint's)")
    ap.add_argument("--shared-prefix", default=None, help="shared storage prefix (default: the endpoint's)")
    ap.add_argument("--wait", action="store_true", help="stop-idle: wait for the linger time first (the watcher)")
    ap.add_argument("--force", action="store_true",
                    help="stop-idle: stop the server even if this endpoint did not start it (e.g. started by hand)")
    a = ap.parse_args(argv)
    kw = {k: v for k, v in (("workdir", a.workdir), ("shared_prefix", a.shared_prefix)) if v}
    ep = endpoint_cls(state_dir=a.state_dir, **kw)
    if a.cmd == "server":
        s = ep.hub.server()
        print(json.dumps(s and {k: s.get(k) for k in ("ready", "pending", "started", "user_options")}, indent=1))
    elif a.cmd == "jobs":
        for rec in ep._records():
            print(rec.handle, ep.status(rec.handle).__dict__)
    elif a.wait:
        try:
            print(time.strftime("%F %T"), "watcher:", "stopped" if ep.wait_and_stop() else "not stopped (work arrived)")
        finally:
            (ep.state.root / ".watcher.pid").unlink(missing_ok=True)
    else:
        print("stopped" if ep.stop_idle(force=a.force) else
              "not stopped (a job runs, no server, or a server this endpoint did not start: --force)")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())

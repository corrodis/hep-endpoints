"""EAF endpoint against a fake JupyterHub; the launch line runs for real in a local bash (no EAF, no network)."""
import os
import shutil
import subprocess
import sys
import time

import pytest

from hependpoints import EndpointError, JobRecord, Resources, site
from hependpoints.eaf import EAFEndpoint, main, slice_of
from hependpoints.environment import JobEnvironment


class FakeHub:
    """Server life cycle in memory; `send` runs the typed line in a local bash, as the EAF terminal would.
    available: slices that start; others never become ready."""

    def __init__(self, available=("2g.20gb",), run=True, cpu=True):
        self.available, self.run, self.cpu = set(available), run, cpu
        self.srv, self.starts, self.stops, self.sent, self.pings = None, [], 0, [], 0

    def server(self):
        return self.srv

    def start(self, options):
        kind = "cpu" if "imagecpu" in options else slice_of(options)
        self.starts.append(kind)
        ok = self.cpu if kind == "cpu" else kind in self.available
        self.srv = {"ready": ok, "pending": None if ok else "spawn", "url": "/user/u/", "user_options": options,
                    "started": f"2026-01-01T00:00:{len(self.starts):02d}Z"}

    def stop(self):
        self.stops += 1
        self.srv = None

    def user_name(self):
        return "u"

    def call(self, method, path, body=None):
        if path.endswith("/activity"):
            self.pings += 1
        return 200, None

    def send(self, line):
        self.sent.append(line)
        if self.run:
            subprocess.run(["bash", "-c", line], check=True)


class Clock:
    def __init__(self):
        self.t = 1000.0

    def __call__(self):
        return self.t

    def sleep(self, s):
        self.t += s


def make(tmp_path, hub, clock=None, **kw):
    clock = clock or Clock()
    return EAFEndpoint(workdir=str(tmp_path / "work"), state_dir=tmp_path / "jobs", hub_client=hub, clock=clock,
                       sleep=clock.sleep, start_timeout_s=60, poll_s=10, shared_prefix=str(tmp_path), **kw), clock


@pytest.fixture
def setsid_on_path(tmp_path_factory, monkeypatch):
    """The launch line needs util-linux setsid; where it is missing (macOS) put a small stand-in on PATH that starts
    a new session and execs its arguments, which is all the launch line relies on."""
    if shutil.which("setsid") is None:
        d = tmp_path_factory.mktemp("bin")
        shim = d / "setsid"
        shim.write_text(f"#!{sys.executable}\nimport os, sys\nos.setsid()\nos.execvp(sys.argv[1], sys.argv[1:])\n")
        shim.chmod(0o755)
        monkeypatch.setenv("PATH", f"{d}{os.pathsep}{os.environ['PATH']}")


needs_setsid = pytest.mark.usefixtures("setsid_on_path")


@pytest.fixture(autouse=True)
def watchers(monkeypatch):
    """Record watcher spawns instead of starting a detached process against a real hub."""
    spawned = []
    monkeypatch.setattr(EAFEndpoint, "_spawn_watcher", lambda self: spawned.append(self.state.root))
    return spawned


def wait_pid(ep, h, timeout=10):
    t0 = time.time()
    while not (ep._dir(h) / "job.pid").exists() and time.time() - t0 < timeout:
        time.sleep(0.1)


def wait_done(ep, h, timeout=20):
    t0 = time.time()
    while (ep._dir(h) / "job.done").exists() is False and time.time() - t0 < timeout:
        time.sleep(0.1)


def test_slice_fallback_and_no_capacity(tmp_path):
    hub = FakeHub(available=("1g.10gb",), run=False)
    ep, _ = make(tmp_path, hub, slices=("4g.40gb", "2g.20gb", "1g.10gb"))
    ep.submit("p1", "true\n", Resources(gpus=1, minutes=5))
    assert hub.starts == ["4g.40gb", "2g.20gb", "1g.10gb"] and hub.stops == 2      # the two stuck spawns cancelled
    assert ep.state.get("p1").resources["slice"] == "1g.10gb"
    hub2 = FakeHub(available=(), run=False)
    ep2, _ = make(tmp_path / "b", hub2)
    with pytest.raises(EndpointError, match="no capacity"):
        ep2.submit("p2", "true\n", Resources(gpus=1, minutes=5))


@needs_setsid
def test_run_complete_fetch_and_idempotent(tmp_path):
    hub = FakeHub()
    ep, clock = make(tmp_path, hub)
    script = 'echo hello; echo \'{"x": 1.5}\' > "$HEPEP_OUT/metrics.json"\n'
    rec = ep.submit("p1", script, Resources(minutes=5))
    wait_done(ep, "p1")
    assert ep.status("p1").state == "completed" and ep.status("p1").exit_code == 0
    files = ep.fetch("p1", tmp_path / "fetched")
    assert any(p.name == "metrics.json" for p in files) and "hello" in (tmp_path / "fetched/p1/job.log").read_text()
    assert ep.submit("p1", script, Resources(minutes=5)).spec_sha == rec.spec_sha                     # same job back
    with pytest.raises(EndpointError, match="different"):
        ep.submit("p1", "echo other\n", Resources(minutes=5))


@needs_setsid
def test_failure_one_job_at_a_time_and_cancel(tmp_path):
    hub = FakeHub()
    ep, clock = make(tmp_path, hub)
    ep.submit("bad", "exit 3\n", Resources(minutes=5))
    wait_done(ep, "bad")
    assert ep.status("bad").state == "failed" and "exit 3" in ep.status("bad").message
    assert ep.status("bad").exit_code == 3 and not ep.status("bad").queued
    ep.submit("long", "sleep 30\n", Resources(minutes=5))
    wait_pid(ep, "long")
    ep.submit("other", "true\n", Resources(minutes=5))                 # slice busy: queued, not refused
    st = ep.status("other")
    assert st.state == "working" and st.message.startswith("queued") and st.queued and st.exit_code is None
    assert not ep.status("long").queued                                # launched and running
    assert ep.cancel("long") == "cancelled"
    wait_done(ep, "long")
    assert ep.status("long").state == "cancelled"                      # this call also launches "other"
    wait_done(ep, "other")
    assert ep.status("other").state == "completed"
    assert ep.stop_idle() and hub.srv is None                          # nothing runs or waits: the server is stopped
    assert not ep.stop_idle()                                          # and not stopped twice


@needs_setsid
def test_wall_time_watchdog(tmp_path):
    hub = FakeHub()
    ep, _ = make(tmp_path, hub)
    line = ep.launch_line(ep._dir("x"), Resources(minutes=1))
    assert "sleep 60" in line and "kill -TERM -- -$$" in line and "timedout" in line
    # the watchdog for real, with a 2 s wall time: the job is killed, marked timed out and reported failed
    d = ep._dir("slow")
    (d / "out").mkdir(parents=True)
    (d / "job.sh").write_text("sleep 30\n")
    subprocess.run(["bash", "-c", line.replace("sleep 60", "sleep 2").replace(str(ep._dir("x")), str(d))], check=True)
    ep.state.put(JobRecord("slow", "sha", "", str(d), ep.clock(), {"minutes": 1, "slice": "2g.20gb"}))
    wait_done(ep, "slow", timeout=15)
    st = ep.status("slow")
    assert st.state == "failed" and "timed out" in st.message


def test_status_without_exit_record(tmp_path):
    hub = FakeHub(run=False)                       # the typed line never runs: no pid, no done
    ep, clock = make(tmp_path, hub)
    ep.submit("lost", "true\n", Resources(minutes=5))
    assert ep.status("lost").state == "working"
    clock.t += 200
    assert ep.status("lost").state == "failed" and "never started" in ep.status("lost").message


def test_workdir_must_be_shared(tmp_path):
    with pytest.raises(EndpointError, match="shared"):
        EAFEndpoint(workdir="/elsewhere/x", shared_prefix=str(tmp_path), state_dir=tmp_path, hub_client=FakeHub())


def test_queue_order_keepalive_and_linger_stop(tmp_path):
    hub = FakeHub(available=("4g.40gb",), run=False)   # first slice starts; jobs never run: files written by hand
    ep, clock = make(tmp_path, hub, linger_s=120)
    for h in ("a", "b", "c"):
        ep.submit(h, f"echo {h}\n", Resources(minutes=5))
        clock.t += 1
    assert [r.handle for r in ep._queue()] == ["b", "c"]
    assert ep.status("c").message == "queued (1 ahead)"
    (ep._dir("a") / "job.pid").write_text("1")
    assert ep.status("a").state == "working" and hub.pings == 1       # keepalive posted while working
    (ep._dir("a") / "job.done").write_text("exit=0\n")
    assert ep.status("a").state == "completed"                        # and "b" is launched in the same call
    assert ep.state.get("b").resources.get("launched_at") and not ep.state.get("c").resources.get("launched_at")
    assert ep.cancel("c") == "cancelled" and ep.status("c").state == "cancelled"
    (ep._dir("b") / "job.pid").write_text("2"); (ep._dir("b") / "job.done").write_text("exit=0\n")
    assert ep.status("b").state == "completed"
    assert hub.srv is not None                                        # within linger: the server stays
    clock.t += 121
    ep.after_results("b")
    assert hub.srv is None and hub.stops == 1                         # past linger, nothing queued: stopped


def test_server_lifetime_cap_and_cull_report(tmp_path):
    hub = FakeHub(run=False)
    ep, clock = make(tmp_path, hub, max_age_s=3600)
    with pytest.raises(EndpointError, match="lifetime"):
        ep.submit("long", "true\n", Resources(minutes=90))
    ep.submit("j", "true\n", Resources(minutes=5))
    (ep._dir("j") / "job.pid").write_text("1"); (ep._dir("j") / "job.alive").write_text(str(int(clock.t)))
    clock.t += 300
    hub.srv = None                                                    # the hub culled the server
    st = ep.status("j")
    assert st.state == "failed" and "server stopped" in st.message and "last heartbeat 300 s ago" in st.message


def test_concurrent_submits_start_one_server(tmp_path):
    """Callers submit independent steps from threads: one server start, the second job queued."""
    import threading
    hub = FakeHub(available=("4g.40gb",), run=False)
    lock = threading.Lock()
    orig = hub.start

    def start(options):                        # a second start while one exists is the hub's HTTP 500
        with lock:
            assert hub.srv is None, "second server start"
            orig(options)
    hub.start = start
    ep, _ = make(tmp_path, hub)
    errs = []

    def go(h):
        try:
            ep.submit(h, f"echo {h}\n", Resources(minutes=5))
        except Exception as e:                 # noqa: BLE001
            errs.append(e)
    th = [threading.Thread(target=go, args=(h,)) for h in ("s1", "s2")]
    [t.start() for t in th]
    [t.join() for t in th]
    assert not errs and len(hub.starts) == 1
    launched = [h for h in ("s1", "s2") if ep.state.get(h).resources.get("launched_at")]
    assert len(launched) == 1 and len(ep._queue()) == 1


def test_watcher_stops_after_linger(tmp_path):
    hub = FakeHub(available=("4g.40gb",), run=False)
    ep, clock = make(tmp_path, hub, linger_s=120)
    ep.submit("w", "true\n", Resources(minutes=5))
    (ep._dir("w") / "job.pid").write_text("1"); (ep._dir("w") / "job.done").write_text("exit=0\n")
    assert ep.status("w").state == "completed" and hub.srv is not None          # inside the linger: kept
    spawned = []
    ep._spawn_watcher = lambda: spawned.append(1)
    ep.after_results("w")
    assert spawned == [1]                                                       # nobody may call again: a watcher
    assert ep.wait_and_stop() and hub.srv is None                               # sleeps out the linger, then stops
    assert clock.t >= ep.state.get("w").resources["ended_at"] + 120


def test_status_alone_stops_the_server_after_the_job(tmp_path, watchers):
    """A caller that polls status until the job ends and never calls after_results: the end of the job schedules the
    stop (a watcher inside the linger), and the server is stopped once the linger has passed."""
    hub = FakeHub(available=("4g.40gb",), run=False)
    ep, clock = make(tmp_path, hub, linger_s=60)
    ep.submit("p", "true\n", Resources(minutes=5))
    (ep._dir("p") / "job.pid").write_text("1")
    assert ep.status("p").state == "working" and watchers == []                  # running: no stop, no watcher
    (ep._dir("p") / "job.done").write_text("exit=0\n")
    assert ep.status("p").state == "completed" and hub.srv is not None          # inside the linger: kept ...
    assert watchers == [ep.state.root]                                          # ... with a watcher to stop it
    assert ep.wait_and_stop() and hub.srv is None and hub.stops == 1
    ep.after_results("p")
    assert watchers == [ep.state.root] and hub.stops == 1                       # stopped already: no second watcher


def test_status_stops_at_once_without_linger(tmp_path, watchers):
    hub = FakeHub(available=("4g.40gb",), run=False)
    ep, _ = make(tmp_path, hub, linger_s=0)
    ep.submit("z", "true\n", Resources(minutes=5))
    (ep._dir("z") / "job.pid").write_text("1"); (ep._dir("z") / "job.done").write_text("exit=3\n")
    assert ep.status("z").state == "failed" and hub.srv is None and watchers == []


def test_no_watcher_while_a_queued_job_takes_the_slice(tmp_path, watchers):
    hub = FakeHub(available=("4g.40gb",), run=False)
    ep, clock = make(tmp_path, hub, linger_s=60)
    ep.submit("q1", "true\n", Resources(minutes=5))
    clock.t += 1
    ep.submit("q2", "true\n", Resources(minutes=5))
    (ep._dir("q1") / "job.pid").write_text("1"); (ep._dir("q1") / "job.done").write_text("exit=0\n")
    assert ep.status("q1").state == "completed"
    assert ep.state.get("q2").resources.get("launched_at") and watchers == [] and hub.srv is not None


def test_environment_prefix_preamble_and_runtime_hook(tmp_path):
    hub = FakeHub(run=False)
    env = JobEnvironment(var_prefix="MYEXP", preamble="source /path/to/setup.sh",
                         runtime=lambda ep: {"a": f"A() {{ ( cd {ep.workdir} && \"$@\" ); }}\n"})
    ep, _ = make(tmp_path, hub, environment=env)
    ep.submit("j", "echo hi\n", Resources(minutes=5))
    text = (ep._dir("j") / "job.sh").read_text()
    assert "export MYEXP_JOB_DIR=" in text and "MYEXP_OUT=" in text and "HEPEP_" not in text
    assert text.index("source /path/to/setup.sh\n") < text.index("echo hi")
    assert ep.runtime()["a"].startswith("A() {") and str(tmp_path / "work") in ep.runtime()["a"]
    bare, _ = make(tmp_path / "b", FakeHub(run=False))
    with pytest.raises(EndpointError, match="runtime hook"):
        bare.runtime()


def test_settings_from_environment_fail_closed(tmp_path, monkeypatch):
    with pytest.raises(site.SiteConfigError, match="HEPEP_EAF_WORKDIR"):
        EAFEndpoint(state_dir=tmp_path, hub_client=FakeHub())
    monkeypatch.setenv("HEPEP_EAF_WORKDIR", str(tmp_path / "shared/work"))
    with pytest.raises(site.SiteConfigError, match="HEPEP_EAF_SHARED_PREFIX"):
        EAFEndpoint(state_dir=tmp_path, hub_client=FakeHub())
    monkeypatch.setenv("HEPEP_EAF_SHARED_PREFIX", str(tmp_path / "shared"))
    monkeypatch.setenv("EAF_LINGER_S", "30")
    monkeypatch.setenv("HEPEP_EAF_MAX_AGE_S", "7200")
    ep = EAFEndpoint(hub_client=FakeHub())
    assert ep.linger_s == 30 and ep.max_age_s == 7200
    assert ep.state.root == site.state_dir("eaf")
    monkeypatch.setenv("HEPEP_EAF_TOKEN_FILE", str(tmp_path / "token"))
    assert EAFEndpoint(state_dir=tmp_path / "s").hub.token_file == str(tmp_path / "token")


def test_watcher_command_names_the_module_and_settings(tmp_path):
    ep, _ = make(tmp_path, FakeHub(run=False))
    argv = ep._watcher_argv()
    assert argv[1:4] == ["-m", "hependpoints.eaf", "stop-idle"]
    assert argv[argv.index("--shared-prefix") + 1] == str(tmp_path)
    assert argv[argv.index("--workdir") + 1] == ep.workdir


def test_cli_stop_idle_with_endpoint_factory(tmp_path, capsys):
    hub = FakeHub(available=("4g.40gb",), run=False)
    hub.start({"imagegpu": "x-40gb"})                  # started outside the endpoint (by hand)

    def factory(**kw):
        return EAFEndpoint(hub_client=hub, **kw)
    args = ["stop-idle", "--state-dir", str(tmp_path / "s"), "--workdir", str(tmp_path / "w"),
            "--shared-prefix", str(tmp_path)]
    assert main(args, endpoint_cls=factory) == 0
    assert "not stopped" in capsys.readouterr().out and hub.srv is not None
    assert main(args + ["--force"], endpoint_cls=factory) == 0
    assert "stopped" in capsys.readouterr().out and hub.srv is None


def by_hand(hub, started="2025-12-31T23:00:00Z"):
    """A server the user started at the hub, with notebooks in it."""
    hub.srv = {"ready": True, "pending": None, "url": "/user/u/", "started": started,
               "user_options": {"profile": "p", "imagegpu": "x-20gb"}}


def test_a_server_started_by_hand_is_used_but_never_stopped(tmp_path, watchers):
    hub = FakeHub(run=False)
    by_hand(hub)
    ep, clock = make(tmp_path, hub, linger_s=60)
    ep.submit("h", "true\n", Resources(minutes=5))
    assert hub.starts == [] and ep.state.get("h").resources["launched_at"]          # ran in the user's server
    (ep._dir("h") / "job.pid").write_text("1"); (ep._dir("h") / "job.done").write_text("exit=0\n")
    assert ep.status("h").state == "completed"
    clock.t += 61
    ep.after_results("h")
    assert not ep.stop_idle() and not ep.wait_and_stop()
    assert hub.stops == 0 and hub.srv["started"] == "2025-12-31T23:00:00Z"
    assert ep.stop_idle(force=True) and hub.srv is None                             # only when forced


def test_only_the_server_the_endpoint_started_is_its_own(tmp_path, watchers):
    hub = FakeHub(run=False)
    ep, clock = make(tmp_path, hub, linger_s=0)
    ep.submit("a", "true\n", Resources(minutes=5))
    assert ep.owns(hub.srv) and hub.starts == ["cpu"]
    by_hand(hub, "2026-02-02T00:00:00Z")                 # the user stopped it and started their own
    assert not ep.owns(hub.srv)
    (ep._dir("a") / "job.pid").write_text("1"); (ep._dir("a") / "job.done").write_text("exit=0\n")
    assert ep.status("a").state == "completed" and hub.srv is not None and hub.stops == 0
    assert not ep.owns({"ready": True})                   # no start time reported: not ours


def test_take_over_stops_any_server(tmp_path, monkeypatch, watchers):
    hub = FakeHub(run=False)
    by_hand(hub)
    monkeypatch.setenv("HEPEP_EAF_TAKE_OVER", "1")
    ep, _ = make(tmp_path, hub, linger_s=0)
    assert ep.take_over and ep.owns(hub.srv)
    assert ep.stop_idle() and hub.srv is None
    assert not make(tmp_path / "b", FakeHub(), take_over=False)[0].take_over


def test_a_cpu_job_starts_a_cpu_server(tmp_path, monkeypatch):
    hub = FakeHub(run=False)
    ep, _ = make(tmp_path, hub)
    ep.submit("c", "true\n", Resources(minutes=5))
    assert hub.starts == ["cpu"] and ep.owns(hub.srv)
    assert hub.srv["user_options"] == {"profile": "fife-sl7-unpriv-interactive-htcondor", "imagecpu": "AL9-pixi"}
    assert ep.state.get("c").resources["server"] == "cpu" and ep.status("c").site_state == "cpu"
    assert "command -v nvidia-smi >/dev/null && nvidia-smi -L" in (ep._dir("c") / "job.sh").read_text()
    monkeypatch.setenv("HEPEP_EAF_CPU_PROFILE", "p-cpu")
    monkeypatch.setenv("HEPEP_EAF_CPU_IMAGE", "img-cpu")
    ep2, _ = make(tmp_path / "b", FakeHub())
    assert (ep2.cpu_profile, ep2.cpu_image) == ("p-cpu", "img-cpu")
    assert make(tmp_path / "c", FakeHub(), cpu_image="x")[0].cpu_image == "x"


def test_a_cpu_server_that_does_not_start_is_no_capacity(tmp_path):
    hub = FakeHub(run=False, cpu=False)
    ep, _ = make(tmp_path, hub)
    with pytest.raises(EndpointError, match="no capacity: the CPU server"):
        ep.submit("c", "true\n", Resources(minutes=5))
    assert hub.stops == 1 and hub.srv is None and ep.state.get("c") is None        # spawn cancelled, nothing kept


def test_a_gpu_job_replaces_our_idle_cpu_server(tmp_path, watchers):
    hub = FakeHub(run=False)
    ep, clock = make(tmp_path, hub, linger_s=600)
    ep.submit("c", "true\n", Resources(minutes=5))
    (ep._dir("c") / "job.pid").write_text("1"); (ep._dir("c") / "job.done").write_text("exit=0\n")
    assert ep.status("c").state == "completed" and hub.srv is not None             # lingering CPU server
    ep.submit("g", "true\n", Resources(gpus=1, minutes=5))
    assert hub.starts == ["cpu", "2g.20gb"] and hub.stops == 1                       # the CPU server stopped
    assert ep.state.get("g").resources["slice"] == "2g.20gb" and ep.owns(hub.srv)


def test_a_cpu_server_started_by_hand_refuses_a_gpu_job(tmp_path):
    hub = FakeHub(run=False)
    hub.srv = {"ready": True, "pending": None, "url": "/user/u/", "started": "by-hand",
               "user_options": {"profile": "some-cpu-profile", "imagecpu": "x"}}
    ep, _ = make(tmp_path, hub)
    with pytest.raises(EndpointError, match="did not start"):
        ep.submit("g", "true\n", Resources(gpus=1, minutes=5))
    assert hub.stops == 0 and hub.srv["started"] == "by-hand"
    ep.submit("c", "true\n", Resources(minutes=5))                                 # a CPU job runs in it
    assert hub.starts == [] and ep.state.get("c").resources["server"] == "cpu"


def test_a_cpu_job_runs_on_a_gpu_server_that_is_up(tmp_path):
    hub = FakeHub(run=False)
    by_hand(hub)
    ep, _ = make(tmp_path, hub)
    ep.submit("c", "true\n", Resources(minutes=5))
    assert hub.starts == [] and ep.state.get("c").resources["server"] == "gpu"


def test_kind_of():
    from hependpoints.eaf import kind_of
    assert kind_of({"user_options": {"profile": "fife-sl7-unpriv-gpu-a100", "imagegpu": "x-10gb"}}) == "gpu"
    assert kind_of({"user_options": {"imagegpu": "something-40gb"}}) == "gpu"
    assert kind_of({"user_options": {"profile": "fife-sl7-unpriv-interactive-htcondor", "imagecpu": "AL9"}}) == "cpu"
    assert kind_of({"user_options": {}}) == "cpu" and kind_of(None) == "cpu"


def test_default_slice_order_never_takes_the_largest(tmp_path):
    hub = FakeHub(available=("4g.40gb",), run=False)
    ep, clock = make(tmp_path, hub)
    assert ep.slices == ("2g.20gb", "1g.10gb") and ep.slice_timeout_s == 60      # min(180, start_timeout_s)
    t0 = clock.t
    with pytest.raises(EndpointError, match="no slice of \\['2g.20gb', '1g.10gb'\\] started within 60 s"):
        ep.submit("g", "true\n", Resources(gpus=1, minutes=5))
    assert hub.starts == ["2g.20gb", "1g.10gb"] and clock.t - t0 < 2 * (60 + 2 * ep.poll_s)


def test_slice_settings_from_the_environment(tmp_path, monkeypatch):
    monkeypatch.setenv("HEPEP_EAF_SLICES", "1g.10gb, 4g.40gb")
    monkeypatch.setenv("HEPEP_EAF_SLICE_TIMEOUT_S", "30")
    ep, _ = make(tmp_path, FakeHub())
    assert ep.slices == ("1g.10gb", "4g.40gb") and ep.slice_timeout_s == 30
    monkeypatch.setenv("HEPEP_EAF_SLICES", "1g.10gb,8g.80gb")
    with pytest.raises(EndpointError, match="unknown slices"):
        make(tmp_path / "b", FakeHub())


def test_a_job_can_ask_for_one_slice(tmp_path, watchers):
    hub = FakeHub(available=("1g.10gb", "2g.20gb", "4g.40gb"), run=False)
    ep, _ = make(tmp_path, hub, linger_s=600)
    with pytest.raises(EndpointError, match="not a slice"):
        ep.submit("x", "true\n", Resources(gpus=1, gpu_type="a100", minutes=5))
    ep.submit("big", "true\n", Resources(gpus=1, gpu_type="4g.40gb", minutes=5))
    assert hub.starts == ["4g.40gb"] and ep.state.get("big").resources["slice"] == "4g.40gb"
    (ep._dir("big") / "job.pid").write_text("1"); (ep._dir("big") / "job.done").write_text("exit=0\n")
    assert ep.status("big").state == "completed"
    ep.submit("any", "true\n", Resources(gpus=1, minutes=5))                    # no size asked: the 40gb server
    assert hub.starts == ["4g.40gb"] and ep.state.get("any").resources["slice"] == "4g.40gb"
    (ep._dir("any") / "job.pid").write_text("2"); (ep._dir("any") / "job.done").write_text("exit=0\n")
    assert ep.status("any").state == "completed"
    ep.submit("small", "true\n", Resources(gpus=1, gpu_type="1g.10gb", minutes=5))   # ours, wrong size: replaced
    assert hub.starts == ["4g.40gb", "1g.10gb"] and hub.stops == 1


def test_a_slice_started_by_hand_of_another_size_refuses_the_job(tmp_path):
    hub = FakeHub(run=False)
    by_hand(hub)                                                                   # a 2g.20gb server
    ep, _ = make(tmp_path, hub)
    with pytest.raises(EndpointError, match=r"\(2g.20gb\) that this endpoint did not start.*needs 1g.10gb"):
        ep.submit("s", "true\n", Resources(gpus=1, gpu_type="1g.10gb", minutes=5))
    ep.submit("t", "true\n", Resources(gpus=1, gpu_type="2g.20gb", minutes=5))
    assert hub.starts == [] and hub.stops == 0


def test_inline_idle_stop_needs_no_watcher(tmp_path, watchers):
    hub = FakeHub(run=False)
    ep, clock = make(tmp_path, hub, linger_s=120, idle_stop="inline")
    assert not ep.tick()                                                           # nothing due, no hub call
    ep.submit("j", "true\n", Resources(minutes=5))
    (ep._dir("j") / "job.pid").write_text("1"); (ep._dir("j") / "job.done").write_text("exit=0\n")
    assert ep.status("j").state == "completed" and watchers == []                  # no detached process
    clock.t += 60
    assert not ep.tick() and hub.srv is not None                                   # inside the linger
    clock.t += 61
    assert ep.tick() and hub.srv is None and hub.stops == 1
    assert not ep.tick() and hub.stops == 1


def test_inline_idle_stop_after_a_restart_and_with_new_work(tmp_path, watchers):
    hub = FakeHub(run=False)
    ep, clock = make(tmp_path, hub, linger_s=120, idle_stop="inline")
    ep.submit("a", "true\n", Resources(minutes=5))
    (ep._dir("a") / "job.pid").write_text("1"); (ep._dir("a") / "job.done").write_text("exit=0\n")
    assert ep.status("a").state == "completed"
    again = EAFEndpoint(workdir=ep.workdir, state_dir=ep.state.root, hub_client=hub, clock=clock, sleep=clock.sleep,
                        shared_prefix=str(tmp_path), linger_s=120, idle_stop="inline")      # the caller restarted
    clock.t += 30
    again.submit("b", "true\n", Resources(minutes=5))                             # work arrived in the linger
    assert not again.tick() and hub.srv is not None and hub.starts == ["cpu"]       # reused, not stopped
    (ep._dir("b") / "job.pid").write_text("2"); (ep._dir("b") / "job.done").write_text("exit=0\n")
    assert again.status("b").state == "completed"
    clock.t += 121
    assert again.tick() and hub.srv is None


def test_inline_idle_stop_leaves_a_server_started_by_hand(tmp_path, watchers):
    hub = FakeHub(run=False)
    by_hand(hub)
    ep, clock = make(tmp_path, hub, linger_s=10, idle_stop="inline")
    ep.submit("h", "true\n", Resources(minutes=5))
    (ep._dir("h") / "job.pid").write_text("1"); (ep._dir("h") / "job.done").write_text("exit=0\n")
    assert ep.status("h").state == "completed"
    clock.t += 11
    assert not ep.tick() and hub.srv is not None and not ep._stop_pending


def test_idle_stop_setting(tmp_path, monkeypatch):
    monkeypatch.setenv("HEPEP_EAF_IDLE_STOP", "inline")
    assert make(tmp_path, FakeHub())[0].idle_stop == "inline"
    with pytest.raises(EndpointError, match="idle_stop"):
        make(tmp_path / "b", FakeHub(), idle_stop="cron")


class RecordingHub:
    """A HubClient whose HTTP calls are recorded; the hub's answers come from `servers`."""

    def __new__(cls, server_name="", servers=None, refuse_start=None):
        from hependpoints.eaf import HubClient

        class Rec(HubClient):
            def call(self, method, path, body=None):
                self.calls.append((method, path, body))
                if method == "GET" and path == "/hub/api/user":
                    return 200, {"name": "u", "servers": self.servers}
                if method == "POST" and self.refuse_start and path.endswith(("/server", "/servers/" + self.server_name)):
                    raise EndpointError(f"eaf: POST {path} -> HTTP 400: {self.refuse_start}")
                return 202, None
        h = Rec("https://hub.example", token_file="", server_name=server_name)
        h.calls, h.servers, h.refuse_start = [], servers or {}, refuse_start
        return h


def test_hub_calls_for_the_default_and_a_named_server():
    d = RecordingHub(servers={"": {"ready": True}, "other": {"ready": True, "x": 1}})
    assert d.server() == {"ready": True}
    d.start({"profile": "p"}); d.stop(); d.activity("T")
    assert [c for c in d.calls if c[0] != "GET"] == [
        ("POST", "/hub/api/users/u/server", {"profile": "p"}), ("DELETE", "/hub/api/users/u/server", None),
        ("POST", "/hub/api/users/u/activity", {"last_activity": "T", "servers": {"": {"last_activity": "T"}}})]
    n = RecordingHub("hepep", servers={"": {"ready": True}, "hepep": {"ready": False, "pending": "spawn"}})
    assert n.server() == {"ready": False, "pending": "spawn"}
    n.start({"profile": "p"}); n.stop(); n.activity("T")
    assert [c for c in n.calls if c[0] != "GET"] == [
        ("POST", "/hub/api/users/u/servers/hepep", {"profile": "p"}),
        ("DELETE", "/hub/api/users/u/servers/hepep", {"remove": True}),                 # removed: frees the place
        ("POST", "/hub/api/users/u/activity", {"last_activity": "T", "servers": {"hepep": {"last_activity": "T"}}})]


def test_a_full_named_server_place_says_what_to_do():
    n = RecordingHub("hepep", refuse_start="User u already has the maximum of 1 named servers.")
    with pytest.raises(EndpointError, match="maximum of 1 named servers.*HEPEP_EAF_SERVER_NAME=-"):
        n.start({"profile": "p"})


def test_server_name_setting(tmp_path, monkeypatch):
    assert make(tmp_path, FakeHub())[0].server_name == ""
    monkeypatch.setenv("HEPEP_EAF_SERVER_NAME", "hepep")
    monkeypatch.setenv("HEPEP_EAF_TOKEN_FILE", str(tmp_path / "t"))
    ep = EAFEndpoint(workdir=str(tmp_path / "w"), shared_prefix=str(tmp_path), state_dir=tmp_path / "s")
    assert ep.server_name == "hepep" and ep.hub.server_name == "hepep"
    monkeypatch.setenv("HEPEP_EAF_SERVER_NAME", "-")
    assert EAFEndpoint(workdir=str(tmp_path / "w"), shared_prefix=str(tmp_path), state_dir=tmp_path / "s2").hub.server_name == ""
    with pytest.raises(EndpointError, match="server_name"):
        make(tmp_path / "b", FakeHub(), server_name="bad/name")


def test_keepalive_reports_activity_of_the_endpoints_server(tmp_path):
    hub = RecordingHub("hepep", servers={"hepep": {"ready": True, "url": "/user/u/hepep/", "started": "s",
                                                    "user_options": {"imagecpu": "x"}}})
    ep, _ = make(tmp_path, hub, server_name="hepep")
    ep.keepalive()
    assert hub.calls[-1][1] == "/hub/api/users/u/activity" and "hepep" in hub.calls[-1][2]["servers"]


def test_with_launch_wait_a_blocked_job_waits_as_queued(tmp_path):
    hub = FakeHub(run=False)
    hub.srv = {"ready": True, "pending": None, "url": "/user/u/", "started": "by-hand",
               "user_options": {"profile": "some-cpu-profile", "imagecpu": "x"}}
    ep, clock = make(tmp_path, hub, launch_wait_s=3600)
    ep.submit("g", "true\n", Resources(gpus=1, minutes=5))                       # no raise: recorded as queued
    st = ep.status("g")
    assert st.state == "working" and st.queued and "did not start" in st.message
    clock.t += 30
    hub.srv = None                                                               # the user stopped their server
    assert ep.status("g").queued and hub.starts == []                            # retried at most once a minute
    clock.t += 31
    st = ep.status("g")
    assert not st.queued and ep.state.get("g").resources["slice"] == "2g.20gb"   # launched now


def test_with_launch_wait_a_job_gives_up_after_the_wait(tmp_path):
    hub = FakeHub(available=(), run=False)                                       # no slice ever free
    ep, clock = make(tmp_path, hub, launch_wait_s=600)
    ep.submit("g", "true\n", Resources(gpus=1, minutes=5))
    assert ep.status("g").queued and "no capacity" in ep.status("g").message
    tries = len(hub.starts)
    clock.t += 30
    ep.status("g")
    assert len(hub.starts) == tries                                              # no new spawn within a minute
    clock.t += 700
    st = ep.status("g")
    assert st.state == "failed" and "could not be started within 10 min: eaf: no capacity" in st.message
    assert ep.status("g").state == "failed"                                      # final, cached


def test_without_launch_wait_a_blocked_submit_still_raises(tmp_path, monkeypatch):
    hub = FakeHub(available=(), run=False)
    ep, _ = make(tmp_path, hub)
    assert ep.launch_wait_s == 0
    with pytest.raises(EndpointError, match="no capacity"):
        ep.submit("g", "true\n", Resources(gpus=1, minutes=5))
    monkeypatch.setenv("HEPEP_EAF_LAUNCH_WAIT_S", "120")
    assert make(tmp_path / "b", FakeHub())[0].launch_wait_s == 120


def test_server_actions_are_logged(tmp_path, caplog, watchers):
    import logging
    caplog.set_level(logging.INFO, logger="hependpoints.eaf")
    hub = FakeHub(available=("1g.10gb",), run=False)
    ep, clock = make(tmp_path, hub, linger_s=0, server_name="hepep")
    ep.submit("c", "true\n", Resources(minutes=5))
    (ep._dir("c") / "job.pid").write_text("1"); (ep._dir("c") / "job.done").write_text("exit=0\n")
    ep.status("c")                                                      # ends; linger 0: stopped at once
    ep.submit("g", "true\n", Resources(gpus=1, minutes=5))              # 2g.20gb not free, then 1g.10gb
    text = "\n".join(r.getMessage() for r in caplog.records)
    for line in ("starting server 'hepep': the CPU server", "server 'hepep' ready after", "job c launched in server "
                 "'hepep' (cpu)", "stopping server 'hepep': idle, linger of 0 s over",
                 "no capacity: 2g.20gb did not start", "job g launched in server 'hepep' (1g.10gb)"):
        assert line in text, (line, text)


def test_a_job_of_another_size_waits_for_the_running_one(tmp_path, watchers):
    """A 1g.10gb job submitted while a 2g.20gb job runs waits as queued; the running job is not disturbed, and the
    server is replaced only once it has ended."""
    hub = FakeHub(available=("1g.10gb", "2g.20gb"), run=False)
    ep, clock = make(tmp_path, hub, linger_s=600, server_name="hepep")
    ep.submit("big", "sleep 100\n", Resources(gpus=1, gpu_type="2g.20gb", minutes=5))
    (ep._dir("big") / "job.pid").write_text("1")
    clock.t += 1
    ep.submit("small", "true\n", Resources(gpus=1, gpu_type="1g.10gb", minutes=5))
    st = ep.status("small")
    assert st.queued and st.message.startswith("queued (0 ahead)")
    assert ep.status("big").state == "working" and hub.starts == ["2g.20gb"] and hub.stops == 0
    (ep._dir("big") / "job.done").write_text("exit=0\n")
    assert ep.status("big").state == "completed"                     # this call also launches "small"
    assert hub.starts == ["2g.20gb", "1g.10gb"] and hub.stops == 1
    assert ep.state.get("small").resources["slice"] == "1g.10gb" and not ep.status("small").queued


@needs_setsid
def test_a_cancel_before_the_job_has_a_pid_stops_it_at_its_start(tmp_path):
    """The typed line may run after the cancel (the terminal is slow, or the job was just launched): the cancel leaves
    a marker, and the job stops as soon as it has written its pid, before its script runs."""
    hub = FakeHub(run=False)                     # the terminal runs nothing until we say so
    ep, _ = make(tmp_path, hub)
    ep.submit("h", "touch ran\nsleep 60\n", Resources(cores=1, mem_gb=1, gpus=0, minutes=5))
    assert ep.cancel("h") == "cancelled" and (ep._dir("h") / "cancelled").exists()
    subprocess.run(["bash", "-c", hub.sent[-1]], check=True, cwd=tmp_path)   # now the line runs
    wait_done(ep, "h")
    st = ep.status("h")
    assert st.state == "cancelled" and st.exit_code == 143 and not (tmp_path / "ran").exists()


def test_a_half_written_exit_record_is_not_an_end(tmp_path):
    hub = FakeHub(run=False)
    ep, _ = make(tmp_path, hub)
    ep.submit("h", "true\n", Resources(cores=1, mem_gb=1, gpus=0, minutes=5))
    (ep._dir("h") / "job.pid").write_text("1\n")
    (ep._dir("h") / "job.done").write_text("")                 # created, not yet written
    assert ep.status("h").state == "working"
    (ep._dir("h") / "job.done").write_text("exit=0\n")
    assert ep.status("h").state == "completed"

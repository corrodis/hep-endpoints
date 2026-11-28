"""The local endpoint: real jobs on this machine, within its budget of jobs, cores and memory."""
import json
import os
import shutil
import signal
import sys
import time

import pytest

from hependpoints import EndpointError, Resources
from hependpoints.apptainer import Containment
from hependpoints.local import LocalEndpoint
from test_eaf import setsid_on_path                             # noqa: F401  (fixture)

pytestmark = [pytest.mark.usefixtures("setsid_on_path"),
              pytest.mark.skipif(shutil.which("taskset") is None or not hasattr(os, "sched_getaffinity")
                                 or len(os.sched_getaffinity(0)) < 2, reason="needs taskset and two cores")]


def make(tmp_path, **kw):
    kw = {"cores": 2, "mem_gb": 4, "max_jobs": 2, **kw}
    return LocalEndpoint(workdir=str(tmp_path / "work"), state_dir=tmp_path / "state", **kw)


def res(cores=1, mem_gb=1, minutes=5, gpus=0):
    return Resources(cores=cores, mem_gb=mem_gb, gpus=gpus, minutes=minutes)


def wait(ep, h, states=("completed", "failed", "cancelled"), timeout=20):
    t0 = time.time()
    while time.time() - t0 < timeout:
        st = ep.status(h)
        if st.state in states and not (st.state == "working" and st.queued and "working" in states):
            return st
        time.sleep(0.1)
    raise AssertionError(f"{h}: {ep.status(h)}")


def test_a_job_runs_pinned_with_its_core_count(tmp_path):
    ep = make(tmp_path)
    ep.submit("a", 'echo "cores $HEPEP_CORES $OMP_NUM_THREADS"; taskset -pc $$ | sed "s/.*: //" > "$HEPEP_JOB_DIR/out/cpus"\n'
              'nice > "$HEPEP_JOB_DIR/out/nice"\n', res())
    st = wait(ep, "a")
    assert st.state == "completed" and st.exit_code == 0
    d = tmp_path / "work" / "a"
    assert "cores 1 1" in (d / "job.log").read_text()
    assert (d / "out" / "cpus").read_text().strip() == str(ep.cpus[0]) and (d / "out" / "nice").read_text().strip() == "10"


def test_two_jobs_run_at_once_and_a_third_waits(tmp_path):
    ep = make(tmp_path)
    for h in ("a", "b", "c"):
        ep.submit(h, "sleep 2\n", res())
    assert not ep.status("a").queued and not ep.status("b").queued
    st = ep.status("c")
    assert st.state == "working" and st.queued and "waiting for cores or memory" in st.message
    cpus = {tuple(ep.state.get(h).resources["cpus"]) for h in ("a", "b")}
    assert cpus == {(ep.cpus[0],), (ep.cpus[1],)}                       # each on a core of its own
    wait(ep, "a")
    assert wait(ep, "c").state == "completed"


def test_a_two_core_job_waits_for_both_and_memory_counts_too(tmp_path):
    ep = make(tmp_path, mem_gb=3)
    ep.submit("small", "sleep 2\n", res(cores=1, mem_gb=1))
    ep.submit("big", "true\n", res(cores=2, mem_gb=1))
    ep.submit("after", "true\n", res(cores=1, mem_gb=1))                # no overtaking the big one
    assert ep.status("big").queued and ep.status("after").queued
    assert wait(ep, "big").state == "completed" and wait(ep, "after").state == "completed"
    ep.submit("m1", "sleep 2\n", res(mem_gb=2))
    ep.submit("m2", "true\n", res(mem_gb=2))                            # 2 + 2 > 3 GB: waits
    assert ep.status("m2").queued
    assert wait(ep, "m2").state == "completed"


def test_what_does_not_fit_the_whole_budget_is_refused(tmp_path):
    ep = make(tmp_path, max_minutes=60)
    for r, why in ((res(cores=3), "cores"), (res(mem_gb=5), "GB"), (res(gpus=1), "GPU"), (res(minutes=61), "min")):
        with pytest.raises(EndpointError, match=why):
            ep.submit(f"x{why}", "true\n", r)


def test_the_memory_limit_holds(tmp_path):
    ep = make(tmp_path)
    ep.submit("hog", f'{sys.executable} -c "x = bytearray(1536 * 1024 * 1024)"\n', res(mem_gb=1))
    st = wait(ep, "hog")
    assert st.state == "failed" and "MemoryError" in (tmp_path / "work" / "hog" / "job.log").read_text()


def test_cancel_running_and_waiting_jobs(tmp_path):
    ep = make(tmp_path, max_jobs=1)
    ep.submit("run", "sleep 30\n", res())
    ep.submit("wait", "sleep 30\n", res())
    t0 = time.time()
    while not (tmp_path / "work" / "run" / "job.pid").exists():
        assert time.time() - t0 < 10
        time.sleep(0.05)
    assert ep.cancel("wait") == "cancelled" and ep.status("wait").state == "cancelled"
    assert ep.cancel("run") == "cancelled"
    st = wait(ep, "run")
    assert st.state == "cancelled" and st.exit_code == 143


def test_a_job_killed_from_outside_is_failed(tmp_path):
    ep = make(tmp_path)
    ep.submit("k", "sleep 30\n", res())
    t0 = time.time()
    while not (tmp_path / "work" / "k" / "job.pid").exists():
        assert time.time() - t0 < 10
        time.sleep(0.05)
    os.killpg(int((tmp_path / "work" / "k" / "job.pid").read_text()), signal.SIGKILL)   # no trap, no exit record
    st = wait(ep, "k")
    assert st.state == "failed" and "gone without an exit record" in st.message


def test_a_contained_job_gets_its_cores_and_box(tmp_path):
    from test_iri_agent import FAKE_APPTAINER
    app = tmp_path / "apptainer"
    app.write_text(FAKE_APPTAINER.format(python=sys.executable))
    app.chmod(0o755)
    ws = tmp_path / "ws"
    ws.mkdir()
    ep = make(tmp_path)
    c = Containment(image=str(tmp_path), apptainer=str(app), rw=(str(ws),), ro=("/usr",))
    ep.submit("c", 'echo "cores $HEPEP_CORES" > out.txt\n', res(cores=2), contain=c)
    assert wait(ep, "c").state == "completed"
    box = tmp_path / "work" / "c" / "box"
    call = json.loads((box / "apptainer.json").read_text())
    opts = [tuple(o) for o in call["opts"]]
    assert ("--containall",) in opts and ("--no-mount", "proc") not in opts          # here a job gets its own /proc
    assert ("--bind", f"{box}:{box}") in opts and ("--bind", f"{ws}:{ws}") in opts
    assert (box / "home" / "out.txt").read_text() == "cores 2\n"

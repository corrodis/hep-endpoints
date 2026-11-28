"""The IRI service with the local backend: jobs on this machine, normal and agent mode."""
import json
import os
import shutil
import stat
import sys
import time

import pytest

pytest.importorskip("fastapi")
pytest.importorskip("httpx")

from fastapi.testclient import TestClient                       # noqa: E402

from hependpoints.iri.app import create_app                     # noqa: E402
from hependpoints.iri.config import Settings                    # noqa: E402
from hependpoints.iri.facility import assemble                  # noqa: E402
from hependpoints.iri.jobs import FINAL, JobStore               # noqa: E402
from hependpoints.iri.local import build                        # noqa: E402
from hependpoints.local import LocalEndpoint                    # noqa: E402
from test_eaf import setsid_on_path                             # noqa: E402,F401  (fixture)
from test_iri_agent import FAKE_APPTAINER                       # noqa: E402

pytestmark = [pytest.mark.usefixtures("setsid_on_path"),
              pytest.mark.skipif(shutil.which("taskset") is None or not hasattr(os, "sched_getaffinity")
                                 or len(os.sched_getaffinity(0)) < 2, reason="needs taskset and two cores")]


class LocalService:
    def __init__(self, tmp_path, monkeypatch, agent=False):
        self.ws = tmp_path / "ws"
        self.ws.mkdir()
        kw = {}
        if agent:
            app = tmp_path / "apptainer"
            app.write_text(FAKE_APPTAINER.format(python=sys.executable))
            app.chmod(0o755)
            token = tmp_path / "agent-token"
            token.write_text("agent-secret\n")
            token.chmod(0o600)
            monkeypatch.setenv("HEPEP_CONTAIN_IMAGE", str(tmp_path))
            monkeypatch.setenv("HEPEP_CONTAIN_APPTAINER", str(app))
            monkeypatch.setenv("HEPEP_CONTAIN_RO", "/usr")
            kw = {"agent": True, "agent_workspace": self.ws, "agent_token_file": token}
        self.cfg = Settings(backend="local", roots=(self.ws,), state_dir=tmp_path / "state", user="u", poll_s=0.01, **kw)
        self.ep = LocalEndpoint(workdir=str(tmp_path / "jobs"), state_dir=tmp_path / "state" / "local", cores=2,
                                mem_gb=4, max_jobs=2)
        self.backend = assemble(self.cfg, [build(self.cfg, endpoint=self.ep)])
        self.store = JobStore(list(self.backend.compute), self.cfg.jobs_dir, poll_s=0.01,
                              workspace=self.ws if agent else None)
        self.http = TestClient(create_app(self.cfg, self.store, self.backend))
        self.token = "agent-secret" if agent else (tmp_path / "state" / "token").read_text().strip()

    def call(self, method, path, **kw):
        return self.http.request(method, f"/api/v1/{path}", headers={"Authorization": f"Bearer {self.token}"}, **kw)

    def run(self, job_id, timeout_s=20):
        t0 = time.time()
        while time.time() - t0 < timeout_s:
            self.store.step()
            st = self.call("GET", f"compute/status/local-cpu/{job_id}").json()["status"]
            if st["state"] in FINAL:
                return st
            time.sleep(0.05)
        raise AssertionError(st)


def job(d, script="echo cores $HEPEP_CORES", **extra):
    return {"executable": "/bin/bash", "arguments": ["-c", script], "directory": str(d),
            "stdout_path": str(d / "out.txt"), "attributes": {"duration": 60}, **extra}


def test_a_job_on_this_machine_with_a_token_of_its_own(tmp_path, monkeypatch):
    svc = LocalService(tmp_path, monkeypatch)
    token_file = tmp_path / "state" / "token"
    assert stat.S_IMODE(token_file.stat().st_mode) == 0o600 and len(svc.token) >= 32      # made at the first start
    assert [r["id"] for r in svc.http.get("/api/v1/compute/resources").json()] == ["local-cpu"]
    r = svc.call("POST", "compute/job/local-cpu", json=job(svc.ws, resources={"cpu_cores_per_process": 2}))
    assert r.status_code == 200, r.text
    assert svc.run(r.json()["id"])["state"] == "completed"
    assert (svc.ws / "out.txt").read_text() == "cores 2\n"
    assert svc.http.get("/api/v1/account/projects", headers={"Authorization": "Bearer wrong"}).status_code == 401


def test_what_exceeds_the_budget_is_refused_at_submit(tmp_path, monkeypatch):
    svc = LocalService(tmp_path, monkeypatch)
    for spec, why in ((job(svc.ws, resources={"cpu_cores_per_process": 3}), "cores"),
                      (job(svc.ws, resources={"memory": 8 * 1024 ** 3}), "GB"),
                      (job(svc.ws, attributes={"duration": 2 * 86400}), "min")):
        r = svc.call("POST", "compute/job/local-cpu", json=spec)
        assert r.status_code == 400 and why in r.json()["detail"], r.text


def test_agent_mode_runs_jobs_contained_with_their_own_proc(tmp_path, monkeypatch):
    svc = LocalService(tmp_path, monkeypatch, agent=True)
    d = svc.ws / "j"
    d.mkdir()
    r = svc.call("POST", "compute/job/local-cpu", json=job(d))
    assert svc.run(r.json()["id"])["state"] == "completed"
    call = json.loads((tmp_path / "jobs" / r.json()["id"] / "box" / "apptainer.json").read_text())
    opts = [tuple(o) for o in call["opts"]]
    assert ("--containall",) in opts and ("--no-mount", "proc") not in opts
    assert (d / "out.txt").read_text() == "cores 1\n"
    outside = tmp_path / "elsewhere"
    outside.mkdir()
    assert svc.call("POST", "compute/job/local-cpu", json=job(outside)).status_code == 400


def test_unfinished_jobs_of_another_backend_in_the_table_are_left_alone(tmp_path, monkeypatch):
    svc = LocalService(tmp_path, monkeypatch)
    from hependpoints.iri.jobs import Job
    other = Job(id="jother", resource_id="eaf-cpu", spec={}, script="", resources={}, created=1.0, state="active",
                handed=True, cancel=True)
    svc.store.jobs[other.id] = other
    svc.store.step()                                              # no KeyError, nothing done to it
    assert svc.store.jobs["jother"].state == "active" and not svc.store.jobs["jother"].cancel_sent

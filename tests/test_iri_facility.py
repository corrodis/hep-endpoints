"""Several backends as one facility: the EAF resources (fake hub) and local-cpu in one service, one token."""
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

from hependpoints import site                                   # noqa: E402
from hependpoints.eaf import EAFEndpoint                        # noqa: E402
from hependpoints.iri import eaf as iri_eaf, local as iri_local  # noqa: E402
from hependpoints.iri.app import create_app                     # noqa: E402
from hependpoints.iri.config import Settings                    # noqa: E402
from hependpoints.iri.facility import assemble, load            # noqa: E402
from hependpoints.iri.jobs import FINAL, JobStore               # noqa: E402
from hependpoints.local import LocalEndpoint                    # noqa: E402
from test_eaf import setsid_on_path                             # noqa: E402,F401  (fixture)
from test_iri import FakeHub                                    # noqa: E402
from test_iri_agent import FAKE_APPTAINER                       # noqa: E402

pytestmark = [pytest.mark.usefixtures("setsid_on_path"),
              pytest.mark.skipif(shutil.which("taskset") is None or not hasattr(os, "sched_getaffinity")
                                 or len(os.sched_getaffinity(0)) < 2, reason="needs taskset and two cores")]


class Both:
    def __init__(self, tmp_path, monkeypatch, agent=False):
        self.shared = tmp_path / "shared"
        self.ws = self.shared / "ws"
        self.ws.mkdir(parents=True)
        kw = {}
        if agent:
            app = tmp_path / "apptainer"
            app.write_text(FAKE_APPTAINER.format(python=sys.executable))
            app.chmod(0o755)
            token = tmp_path / "agent-token"
            token.write_text("agent-secret\n")
            token.chmod(0o600)
            for k, v in (("HEPEP_CONTAIN_IMAGE", tmp_path), ("HEPEP_CONTAIN_APPTAINER", app), ("HEPEP_CONTAIN_RO", "/usr")):
                monkeypatch.setenv(k, str(v))
            kw = {"agent": True, "agent_workspace": self.ws, "agent_token_file": token}
        self.cfg = Settings(backend="eaf,local", roots=(self.ws,), state_dir=tmp_path / "state", user="u",
                            poll_s=0.01, **kw)
        self.hub = FakeHub()
        eaf = EAFEndpoint(workdir=str(self.shared / "eaf-jobs"), shared_prefix=str(self.shared),
                          state_dir=tmp_path / "state" / "eaf", hub_client=self.hub, start_timeout_s=2, poll_s=0.01,
                          linger_s=0, idle_stop="inline", launch_wait_s=3600, launch_retry_s=0)
        local = LocalEndpoint(workdir=str(tmp_path / "local-jobs"), state_dir=tmp_path / "state" / "local", cores=2,
                              mem_gb=4)
        self.facility = assemble(self.cfg, [iri_eaf.build(self.cfg, endpoint=eaf),
                                            iri_local.build(self.cfg, endpoint=local)])
        self.store = JobStore(list(self.facility.compute), self.cfg.jobs_dir, poll_s=0.01,
                              workspace=self.ws if agent else None)
        self.http = TestClient(create_app(self.cfg, self.store, self.facility))
        self.token = "agent-secret" if agent else (tmp_path / "state" / "token").read_text().strip()
        self.jobs = {"eaf-cpu": self.shared / "eaf-jobs", "local-cpu": tmp_path / "local-jobs"}

    def call(self, method, path, **kw):
        return self.http.request(method, f"/api/v1/{path}", headers={"Authorization": f"Bearer {self.token}"}, **kw)

    def run(self, resource, spec, timeout_s=20):
        r = self.call("POST", f"compute/job/{resource}", json=spec)
        assert r.status_code == 200, r.text
        t0 = time.time()
        while time.time() - t0 < timeout_s:
            self.store.step()
            st = self.call("GET", f"compute/status/{resource}/{r.json()['id']}").json()["status"]
            if st["state"] in FINAL:
                return r.json()["id"], st
            time.sleep(0.05)
        raise AssertionError(st)


def job(d, name):
    return {"executable": "/bin/bash", "arguments": ["-c", f"echo {name} > {name}.txt"], "directory": str(d),
            "attributes": {"duration": 60}}


def test_one_service_offers_both_and_runs_a_job_on_each(tmp_path, monkeypatch):
    svc = Both(tmp_path, monkeypatch)
    listed = {r["id"]: (r["resource_type"], r["current_status"]) for r in svc.http.get("/api/v1/status/resources").json()}
    assert listed["local-cpu"] == ("compute", "up") and listed["eaf-cpu"] == ("compute", "unknown")   # each its own
    assert listed["storage"][0] == "storage" and {"eaf-gpu", "eaf-gpu-10gb"} <= set(listed)
    assert stat.S_IMODE((tmp_path / "state" / "token").stat().st_mode) == 0o600      # one token of the service's own
    for resource in ("eaf-cpu", "local-cpu"):
        _, st = svc.run(resource, job(svc.ws, resource))
        assert st["state"] == "completed" and (svc.ws / f"{resource}.txt").read_text() == resource + "\n"
    assert svc.http.get("/api/v1/account/projects", headers={"Authorization": "Bearer good-token"}).status_code == 401
    # a job is asked about on the resource it was sent to
    jid, _ = svc.run("local-cpu", job(svc.ws, "again"))
    assert svc.call("GET", f"compute/status/eaf-cpu/{jid}").status_code == 404


def test_in_agent_mode_each_resource_contains_its_jobs_its_own_way(tmp_path, monkeypatch):
    svc = Both(tmp_path, monkeypatch, agent=True)
    calls = {}
    for resource in ("eaf-cpu", "local-cpu"):
        jid, st = svc.run(resource, job(svc.ws, resource))
        assert st["state"] == "completed", st
        calls[resource] = [tuple(o) for o in json.loads(
            (svc.jobs[resource] / jid / "box" / "apptainer.json").read_text())["opts"]]
    assert ("--no-mount", "proc") in calls["eaf-cpu"] and ("--no-mount", "proc") not in calls["local-cpu"]
    for opts in calls.values():
        assert ("--containall",) in opts and ("--bind", f"{svc.ws}:{svc.ws}") in opts
    outside = tmp_path / "elsewhere"
    outside.mkdir()
    for resource in ("eaf-cpu", "local-cpu"):
        assert svc.call("POST", f"compute/job/{resource}", json=job(outside, "x")).status_code == 400


def test_backends_from_the_setting(tmp_path, monkeypatch):
    with pytest.raises(site.SiteConfigError, match="unknown condor"):
        load(Settings(backend="local,condor", state_dir=tmp_path))
    monkeypatch.setenv("HEPEP_LOCAL_CORES", "1")
    cfg = Settings(backend="local", state_dir=tmp_path / "s")
    fac = assemble(cfg, load(cfg))
    assert [r.id for r in fac.compute] == ["local-cpu"] and fac.storage.roots == (tmp_path / "s" / "local" / "jobs",)
    with pytest.raises(site.SiteConfigError, match="same resource"):
        assemble(cfg, load(cfg) + load(cfg))

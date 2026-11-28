"""The IRI service with the Slurm backend, against a fake cluster (tests/fakeslurm.py): the endpoint's command lines
run in a local bash with stand-in Slurm commands, and a submitted job is run as a compute node would run it. No ssh
and no cluster is contacted."""
import json
import os
import subprocess
import sys
import time
from pathlib import Path

import pytest

pytest.importorskip("fastapi")
pytest.importorskip("httpx")

from fastapi.testclient import TestClient                       # noqa: E402

from hependpoints import site                                   # noqa: E402
from hependpoints.iri.app import create_app                     # noqa: E402
from hependpoints.iri.config import Settings                    # noqa: E402
from hependpoints.iri.facility import assemble                  # noqa: E402
from hependpoints.iri.grid import Credentials                   # noqa: E402
from hependpoints.iri.jobs import FINAL, JobStore               # noqa: E402
from hependpoints.iri.slurm import CappedSlurm, build, ssh_runner  # noqa: E402
from hependpoints.runners import local_runner                   # noqa: E402

FAKE = Path(__file__).with_name("fakeslurm.py")


class Cluster:
    """The fake cluster: its commands on PATH, its "shared filesystem" a local directory, and the compute side."""
    def __init__(self, root: Path):
        self.root, self.bin, self.fs = root / "slurm", root / "slurm-bin", root / "cluster-home"
        for d in (self.root, self.bin, self.fs):
            d.mkdir(parents=True)
        for name in ("sbatch", "squeue", "sacct", "scancel"):
            p = self.bin / name
            p.write_text(f"#!/bin/sh\nexec {sys.executable} {FAKE} {name} \"$@\"\n")
            p.chmod(0o755)
        self.env = dict(os.environ, PATH=f"{self.bin}{os.pathsep}{os.environ['PATH']}", FAKESLURM_DIR=str(self.root))
        self.runner = local_runner(self.env)

    def jobs(self):
        return json.loads((self.root / "state.json").read_text())["jobs"] if (self.root / "state.json").exists() else {}

    def set(self, jid, **kw):
        data = {"jobs": self.jobs()}
        data["jobs"][jid].update(kw)
        (self.root / "state.json").write_text(json.dumps(data))

    def run(self, jid):
        """Run the job as a compute node would: its script, output to the file its header names."""
        job = self.jobs()[jid]
        self.set(jid, state="RUNNING")
        with open(job["out"], "w") as out:
            rc = subprocess.run(["bash", job["script"]], env=self.env, stdout=out, stderr=subprocess.STDOUT,
                                cwd=Path(job["script"]).parent).returncode
        self.set(jid, state="COMPLETED" if rc == 0 else "FAILED", code=f"{rc}:0")
        return rc


class SlurmService:
    def __init__(self, tmp_path, monkeypatch, dry_run=False, **settings):
        for k, v in {"HEPEP_SLURM_POLL_S": 0, "HEPEP_SLURM_RESOURCE": "mc1", **settings}.items():
            monkeypatch.setenv(k, str(v))
        self.cluster = Cluster(tmp_path)
        self.ws = tmp_path / "ws"
        self.ws.mkdir()
        self.cfg = Settings(backend="slurm", roots=(self.ws,), state_dir=tmp_path / "state", user="u", poll_s=0.01)
        self.stop = tmp_path / "STOP"
        self.ep = CappedSlurm(max_cores=4, max_mem_gb=8, max_minutes=480, stop_file=self.stop, dry_run=dry_run,
                              host="login.example", account="-", cpu_partition="mc1",
                              workdir=str(self.cluster.fs / "hepep"), state_dir=tmp_path / "state" / "slurm",
                              runner=self.cluster.runner, name="slurm")
        self.facility = assemble(self.cfg, [build(self.cfg, endpoint=self.ep)])
        self.store = JobStore(list(self.facility.compute), self.cfg.jobs_dir, poll_s=0.01)
        self.http = TestClient(create_app(self.cfg, self.store, self.facility))
        self.token = (tmp_path / "state" / "token").read_text().strip()

    def call(self, method, path, **kw):
        return self.http.request(method, f"/api/v1/{path}", headers={"Authorization": f"Bearer {self.token}"}, **kw)

    def status(self, jid):
        self.store.step()
        return self.call("GET", f"compute/status/mc1/{jid}").json()["status"]

    def slurm_id(self):
        return sorted(self.cluster.jobs(), key=int)[-1]


def job(d, **extra):
    return {"executable": "/bin/bash", "arguments": ["run.sh"], "directory": str(d),
            "attributes": {"duration": 600}, **extra}


def test_a_job_directory_travels_to_the_cluster_and_back(tmp_path, monkeypatch):
    svc = SlurmService(tmp_path, monkeypatch)
    assert [r["id"] for r in svc.http.get("/api/v1/compute/resources").json()] == ["mc1"]
    d = svc.ws / "j"
    d.mkdir()
    (d / "run.sh").write_text('echo "ran with $(cat input.txt)"; echo made > result.txt\n')
    (d / "input.txt").write_text("the input\n")
    r = svc.call("POST", "compute/job/mc1", json=job(d, resources={"cpu_cores_per_process": 2}))
    assert r.status_code == 200, r.text
    jid = r.json()["id"]
    assert svc.status(jid)["state"] == "queued"                              # pending in the queue
    header = svc.cluster.jobs()[svc.slurm_id()]["header"]
    assert "#SBATCH -p mc1" in header and "#SBATCH -c 2" in header and "#SBATCH -t 10" in header
    assert not any(h.startswith("#SBATCH -A") for h in header)               # the cluster has no accounts ("-")
    assert not (d / "result.txt").exists()
    assert svc.cluster.run(svc.slurm_id()) == 0
    st = svc.status(jid)
    assert st["state"] == "completed" and st["exit_code"] == 0, st
    assert (d / "result.txt").read_text() == "made\n" and (d / "stdout.txt").read_text() == "ran with the input\n"
    assert (svc.cfg.jobs_dir / f"{jid}.log").exists()                        # the job's slurm.out


def test_a_failing_job_reports_its_exit_code_and_brings_files_back(tmp_path, monkeypatch):
    svc = SlurmService(tmp_path, monkeypatch)
    d = svc.ws / "f"
    d.mkdir()
    (d / "run.sh").write_text("echo partial > partial.txt; exit 3\n")
    jid = svc.call("POST", "compute/job/mc1", json=job(d)).json()["id"]
    svc.status(jid)
    assert svc.cluster.run(svc.slurm_id()) == 3
    st = svc.status(jid)
    assert st["state"] == "failed" and st["exit_code"] == 3 and (d / "partial.txt").read_text() == "partial\n"


def test_caps_dry_run_stop_file_and_cancel(tmp_path, monkeypatch):
    svc = SlurmService(tmp_path, monkeypatch, HEPEP_SLURM_MAX_ACTIVE=1)
    d = svc.ws / "j"
    d.mkdir()
    (d / "run.sh").write_text("true\n")
    for spec, why in ((job(d, resources={"cpu_cores_per_process": 5}), "cores"),
                      (job(d, resources={"memory": 16 * 1024 ** 3}), "GB"),
                      (job(d, attributes={"duration": 9 * 3600}), "min"),
                      ({k: v for k, v in job(d).items() if k != "directory"}, "needs a directory")):
        r = svc.call("POST", "compute/job/mc1", json=spec)
        assert r.status_code == 400 and why in r.json()["detail"], (why, r.text)
    svc.stop.write_text("")
    r = svc.call("POST", "compute/job/mc1", json=job(d))
    assert r.status_code == 400 and "stopped" in r.json()["detail"]
    assert {x["id"]: x["current_status"] for x in svc.http.get("/api/v1/status/resources").json()}["mc1"] == "down"
    svc.stop.unlink()
    jid = svc.call("POST", "compute/job/mc1", json=job(d)).json()["id"]
    assert svc.call("POST", "compute/job/mc1", json=job(d)).status_code == 400          # one at once
    assert svc.status(jid)["state"] == "queued"
    assert svc.call("DELETE", f"compute/cancel/mc1/{jid}").status_code == 204
    t0 = time.time()
    while svc.status(jid)["state"] not in FINAL:
        assert time.time() - t0 < 10
    assert svc.status(jid)["state"] == "canceled"

    dry = SlurmService(tmp_path / "dry", monkeypatch, dry_run=True)
    d2 = dry.ws / "j"
    d2.mkdir()
    (d2 / "run.sh").write_text("true\n")
    jid = dry.call("POST", "compute/job/mc1", json=job(d2)).json()["id"]
    st = dry.status(jid)
    assert st["state"] == "failed" and "dry run" in st["message"] and "#SBATCH -p mc1" in st["message"]
    assert dry.cluster.jobs() == {} and not (dry.cluster.fs / "hepep").exists()        # nothing sent, nothing staged


def test_the_reachability_check_and_settings(tmp_path, monkeypatch):
    svc = SlurmService(tmp_path, monkeypatch)
    flag = tmp_path / "ticket"
    svc.ep.credentials = Credentials(f'test -e {flag} || {{ echo "no Kerberos ticket" >&2; exit 1; }}',
                                     local_runner(), every_s=1800)
    fac = assemble(svc.cfg, [build(svc.cfg, endpoint=svc.ep)])
    with pytest.raises(Exception, match="cannot be reached.*no Kerberos ticket"):
        fac.startup_check()
    flag.write_text("")
    fac.startup_check()
    with pytest.raises(site.SiteConfigError, match="no agent mode"):
        build(Settings(backend="slurm", state_dir=tmp_path, agent=True, agent_workspace=tmp_path))
    run = ssh_runner("u@login.example", ["-o", "ProxyCommand=ssh -W %h:%p gw.example"])
    monkeypatch.setattr(subprocess, "run", lambda argv, **kw: argv)
    argv = run(["bash", "-c", "sinfo"], None, 5)
    assert argv[:3] == ["ssh", "-o", "BatchMode=yes"] and "ProxyCommand=ssh -W %h:%p gw.example" in argv \
        and argv[-2:] == ["u@login.example", "bash -c sinfo"]

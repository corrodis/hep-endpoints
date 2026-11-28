"""The IRI service with the grid backend, against the fake grid of test_jobsub (stand-in jobsub_* and ifdh commands;
a submitted job is run as a worker would run it). No schedd, token or dCache is contacted."""
import time

import pytest

pytest.importorskip("fastapi")
pytest.importorskip("httpx")

from fastapi.testclient import TestClient                       # noqa: E402

from hependpoints import site                                   # noqa: E402
from hependpoints.iri.app import create_app                     # noqa: E402
from hependpoints.iri.config import Settings                    # noqa: E402
from hependpoints.iri.facility import assemble                  # noqa: E402
from hependpoints.iri.grid import CappedJobsub, build           # noqa: E402
from hependpoints.iri.jobs import FINAL, JobStore               # noqa: E402
from test_jobsub import Grid                                    # noqa: E402


class GridService:
    def __init__(self, tmp_path, monkeypatch, dry_run=False, **settings):
        for k, v in {"HEPEP_GRID_POLL_S": 0, **settings}.items():
            monkeypatch.setenv(k, str(v))
        self.grid = Grid(tmp_path)
        self.ws = tmp_path / "ws"
        self.ws.mkdir()
        self.cfg = Settings(backend="grid", roots=(self.ws,), state_dir=tmp_path / "state", user="u", poll_s=0.01)
        self.stop = tmp_path / "STOP"
        self.ep = CappedJobsub(max_cores=1, max_mem_gb=4, stop_file=self.stop, dry_run=dry_run, group="testexp",
                               workdir=str(tmp_path / "submit"), output_dir=str(self.grid.dcache / "out"),
                               stage_dir=str(self.grid.dcache / "stage"), state_dir=tmp_path / "state" / "grid",
                               runner=self.grid.runner, max_minutes=480, name="grid")
        self.facility = assemble(self.cfg, [build(self.cfg, endpoint=self.ep)])
        self.store = JobStore(list(self.facility.compute), self.cfg.jobs_dir, poll_s=0.01)
        self.http = TestClient(create_app(self.cfg, self.store, self.facility))
        self.token = (tmp_path / "state" / "token").read_text().strip()
        self.tmp = tmp_path

    def call(self, method, path, **kw):
        return self.http.request(method, f"/api/v1/{path}", headers={"Authorization": f"Bearer {self.token}"}, **kw)

    def status(self, jid):
        self.store.step()
        return self.call("GET", f"compute/status/grid/{jid}").json()["status"]

    def grid_id(self):
        return sorted(self.grid.state()["jobs"])[-1]


def job(d, **extra):
    return {"executable": "/bin/bash", "arguments": ["run.sh"], "directory": str(d),
            "attributes": {"duration": 600}, **extra}


def test_a_job_directory_travels_to_the_worker_and_back(tmp_path, monkeypatch):
    svc = GridService(tmp_path, monkeypatch)
    d = svc.ws / "j"
    d.mkdir()
    (d / "run.sh").write_text('echo "in $(basename $PWD) with $(cat input.txt)"; echo made > result.txt\n')
    (d / "input.txt").write_text("the input\n")
    r = svc.call("POST", "compute/job/grid", json=job(d))
    assert r.status_code == 200, r.text
    jid = r.json()["id"]
    st = svc.status(jid)
    assert st["state"] == "queued" and svc.grid.submits == 1               # idle in the queue
    argv = svc.grid.job(svc.grid_id())["argv"]
    assert "--cpu=1" in argv and "--expected-lifetime=10m" in argv
    assert not (d / "result.txt").exists()                                   # nothing ran here
    p = svc.grid.run(svc.grid_id(), tmp_path)                                # the worker runs the job
    assert p.returncode == 0, p.stdout + p.stderr
    st = svc.status(jid)
    assert st["state"] == "completed" and st["exit_code"] == 0, st
    assert (d / "result.txt").read_text() == "made\n"                        # the results are home
    assert (d / "stdout.txt").read_text() == "in work with the input\n"
    assert (svc.cfg.jobs_dir / f"{jid}.log").exists() and st["meta_data"]["log"].endswith(f"{jid}.log")


def test_a_failing_job_still_brings_its_files_back(tmp_path, monkeypatch):
    svc = GridService(tmp_path, monkeypatch)
    d = svc.ws / "f"
    d.mkdir()
    (d / "run.sh").write_text("echo partial > partial.txt; exit 3\n")
    jid = svc.call("POST", "compute/job/grid", json=job(d)).json()["id"]
    svc.status(jid)
    svc.grid.run(svc.grid_id(), tmp_path)
    st = svc.status(jid)
    assert st["state"] == "failed" and st["exit_code"] == 3 and (d / "partial.txt").read_text() == "partial\n"


def test_limits_and_refusals(tmp_path, monkeypatch):
    svc = GridService(tmp_path, monkeypatch, HEPEP_GRID_MAX_ACTIVE=1, HEPEP_GRID_MAX_PER_DAY=2)
    d = svc.ws / "j"
    d.mkdir()
    (d / "run.sh").write_text("true\n")
    other = svc.ws / "other"
    other.mkdir()
    refused = [(job(d, resources={"cpu_cores_per_process": 2}), "cores"),
               (job(d, resources={"memory": 8 * 1024 ** 3}), "GB"),
               (job(d, attributes={"duration": 9 * 3600}), "lifetime"),
               (job(d, stdout_path=str(other / "out.txt")), "outside the job's directory"),
               ({k: v for k, v in job(d).items() if k != "directory"}, "needs a directory")]
    for spec, why in refused:
        r = svc.call("POST", "compute/job/grid", json=spec)
        assert r.status_code == 400 and why in r.json()["detail"], (why, r.text)
    first = svc.call("POST", "compute/job/grid", json=job(d))
    assert first.status_code == 200
    r = svc.call("POST", "compute/job/grid", json=job(d))                    # one unfinished job at once
    assert r.status_code == 400 and "unfinished jobs at once" in r.json()["detail"]
    svc.status(first.json()["id"])
    svc.grid.run(svc.grid_id(), tmp_path)
    assert svc.status(first.json()["id"])["state"] == "completed"
    assert svc.call("POST", "compute/job/grid", json=job(d)).status_code == 200
    r = svc.call("POST", "compute/job/grid", json=job(d))                    # two a day
    assert r.status_code == 400 and ("24 hours" in r.json()["detail"] or "at once" in r.json()["detail"])


def test_a_directory_too_large_to_carry_fails_the_job(tmp_path, monkeypatch):
    svc = GridService(tmp_path, monkeypatch, HEPEP_GRID_STAGE_MB=0.001)
    d = svc.ws / "big"
    d.mkdir()
    (d / "run.sh").write_text("true\n")
    (d / "data.bin").write_bytes(b"x" * 10000)
    jid = svc.call("POST", "compute/job/grid", json=job(d)).json()["id"]
    st = svc.status(jid)
    assert st["state"] == "failed" and "larger than" in st["message"] and svc.grid.submits == 0


def test_dry_run_submits_nothing_and_shows_the_command(tmp_path, monkeypatch):
    svc = GridService(tmp_path, monkeypatch, dry_run=True)
    d = svc.ws / "j"
    d.mkdir()
    (d / "run.sh").write_text("true\n")
    jid = svc.call("POST", "compute/job/grid", json=job(d)).json()["id"]
    st = svc.status(jid)
    assert st["state"] == "failed" and "dry run" in st["message"] and "jobsub_submit" in st["message"]
    assert svc.grid.submits == 0 and not (svc.grid.dcache / "stage").exists()


def test_the_stop_file_stops_submissions(tmp_path, monkeypatch):
    svc = GridService(tmp_path, monkeypatch)
    d = svc.ws / "j"
    d.mkdir()
    (d / "run.sh").write_text("true\n")
    svc.stop.write_text("stopped by hand\n")
    r = svc.call("POST", "compute/job/grid", json=job(d))
    assert r.status_code == 400 and "stopped" in r.json()["detail"] and svc.grid.submits == 0
    status = {x["id"]: x["current_status"] for x in svc.http.get("/api/v1/status/resources").json()}
    assert status["grid"] == "down"
    svc.stop.unlink()
    assert svc.call("POST", "compute/job/grid", json=job(d)).status_code == 200


def test_a_queued_job_is_cancelled_with_jobsub_rm(tmp_path, monkeypatch):
    svc = GridService(tmp_path, monkeypatch)
    d = svc.ws / "j"
    d.mkdir()
    (d / "run.sh").write_text("sleep 100\n")
    jid = svc.call("POST", "compute/job/grid", json=job(d)).json()["id"]
    assert svc.status(jid)["state"] == "queued"
    assert svc.call("DELETE", f"compute/cancel/grid/{jid}").status_code == 204
    t0 = time.time()
    while svc.status(jid)["state"] not in FINAL:
        assert time.time() - t0 < 10
    assert svc.status(jid)["state"] == "canceled" and any("jobsub_rm" in c for c in svc.grid.calls)


def test_only_the_analysis_role_and_no_agent_mode(tmp_path, monkeypatch):
    monkeypatch.setenv("HEPEP_JOBSUB_ROLE", "Production")
    with pytest.raises(site.SiteConfigError, match="Analysis role only"):
        build(Settings(backend="grid", state_dir=tmp_path))
    monkeypatch.delenv("HEPEP_JOBSUB_ROLE")
    with pytest.raises(site.SiteConfigError, match="no agent mode"):
        build(Settings(backend="grid", state_dir=tmp_path, agent=True, agent_workspace=tmp_path))


def test_credentials_are_checked_at_start_and_kept_alive(tmp_path, monkeypatch):
    from hependpoints import EndpointError
    from hependpoints.iri.grid import Credentials
    from hependpoints.runners import local_runner
    flag = tmp_path / "token-ok"
    command = f'echo run >> {tmp_path}/runs; test -e {flag} || {{ echo "no vault token" >&2; exit 1; }}'
    svc = GridService(tmp_path, monkeypatch)
    now = [1000.0]
    svc.ep.credentials = Credentials(command, local_runner(), every_s=1800, clock=lambda: now[0])
    fac = assemble(svc.cfg, [build(svc.cfg, endpoint=svc.ep)])
    with pytest.raises(EndpointError, match="no valid grid credentials.*no vault token.*kinit"):
        fac.startup_check()                                       # the service would refuse to start
    flag.write_text("")
    fac.startup_check()
    d = svc.ws / "j"
    d.mkdir()
    (d / "run.sh").write_text("true\n")
    assert svc.call("POST", "compute/job/grid", json=job(d)).status_code == 200
    runs = lambda: len((tmp_path / "runs").read_text().split())
    n = runs()
    svc.store.step()                                              # not due: the command is not run on every pass
    assert runs() == n
    now[0] += 1801
    svc.store.step()                                              # due: renewed
    assert runs() == n + 1 and svc.ep.credentials.ok
    flag.unlink()                                                 # the vault token ran out
    now[0] += 1801
    svc.store.step()
    status = {x["id"]: x["current_status"] for x in svc.http.get("/api/v1/status/resources").json()}
    assert status["grid"] == "down"
    r = svc.call("POST", "compute/job/grid", json=job(d))
    assert r.status_code == 400 and "could not be renewed" in r.json()["detail"] and "kinit" in r.json()["detail"]
    flag.write_text("")                                           # the user renewed; retried within a minute
    now[0] += 61
    svc.store.step()
    assert svc.ep.credentials.ok
    assert {x["id"]: x["current_status"] for x in svc.http.get("/api/v1/status/resources").json()}["grid"] == "up"


def test_the_host_setup_reaches_ifdh_only(tmp_path):
    import subprocess
    from hependpoints.iri.grid import host_environment
    tools = tmp_path / "tools"
    tools.mkdir()
    (tools / "ifdh").write_text('#!/bin/bash\necho "Usage: ifdh; MARK=$MARK"\n')
    (tools / "ifdh").chmod(0o755)
    env = host_environment(f"export PATH={tools}:$PATH MARK=set-by-setup", tmp_path / "bin")
    run = lambda cmd: subprocess.run(["bash", "-c", cmd], env=env, capture_output=True, text=True).stdout.strip()
    assert run("ifdh cp a b") == "Usage: ifdh; MARK=set-by-setup"          # ifdh runs with the setup
    assert run('echo "${MARK:-unset}"') == "unset"                          # nothing else does


def test_dcache_scratch_is_a_second_storage_and_jobs_write_large_data_there(tmp_path, monkeypatch):
    """dCache scratch as a storage resource: described for direct access (v2), a few file calls for small files,
    written once; a grid job learns where it may write large results and they are found there."""
    grid_root = tmp_path / "dcache"                                  # the fake grid's "dCache" is this directory
    monkeypatch.setenv("HEPEP_IRI_DCACHE_ROOT", str(grid_root))
    monkeypatch.setenv("HEPEP_IRI_DCACHE_XROOTD", "root://door.example:1094//store/scratch/u")
    svc = GridService(tmp_path, monkeypatch)
    listed = {r["id"]: r["resource_type"] for r in svc.http.get("/api/v1/status/resources").json()}
    assert listed["dcache-scratch"] == "storage" and listed["storage"] == "storage"
    v2 = lambda method, path, **kw: svc.http.request(method, f"/api/v2/{path}",
                                                     headers={"Authorization": f"Bearer {svc.token}"}, **kw)
    [loc] = v2("GET", "storage/locations/dcache-scratch").json()
    assert loc["logical_name"] == "scratch" and loc["filesystem"] == "dCache" and loc["path"] == str(grid_root)
    [ep] = v2("GET", "storage/access-endpoints/dcache-scratch").json()
    assert ep["protocol"] == "xrootd" and ep["endpoint"].startswith("root://door.example") \
        and "streaming" in ep["capabilities"] and ep["resource_id"] == "dcache-scratch"
    assert v2("GET", "storage/access-endpoints/storage").json() == []       # the working storage has none

    d = svc.ws / "j"
    d.mkdir()
    (d / "run.sh").write_text('ifdh mkdir_p "$HEPEP_DATA_OUT" && echo big > big.root && '
                              'ifdh cp big.root "$HEPEP_DATA_OUT/big.root" && rm big.root\n')
    jid = svc.call("POST", "compute/job/grid", json=job(d)).json()["id"]
    svc.status(jid)
    assert svc.grid.run(svc.grid_id(), tmp_path).returncode == 0
    st = svc.status(jid)
    assert st["state"] == "completed" and not (d / "big.root").exists()      # the large file did not travel back
    data_out = st["meta_data"]["data_out"]
    assert data_out == f"{grid_root}/out/{jid}/data"

    def out(response):
        assert response.status_code in (200, 201), response.text
        t = svc.call("GET", f"task/{response.json()['task_id']}").json()
        assert t["status"] == "completed", t
        return t["result"]["output"]
    assert [e["name"] for e in out(svc.call("GET", "filesystem/ls/dcache-scratch", params={"path": data_out}))] \
        == ["big.root"]
    assert out(svc.call("GET", "filesystem/view/dcache-scratch",
                        params={"path": f"{data_out}/big.root"}))["content"] == "big\n"
    # written once: an upload does not replace a file; what a write-once store cannot do is not offered
    up = lambda name, data: svc.call("POST", "filesystem/upload/dcache-scratch", params={"path": f"{data_out}/{name}"},
                                     files={"file": (name, data, "application/octet-stream")})
    assert out(up("note.txt", b"one")) == f"{data_out}/note.txt"
    t = svc.call("GET", f"task/{up('note.txt', b'two').json()['task_id']}").json()
    assert t["status"] == "failed" and (grid_root / "out" / jid / "data" / "note.txt").read_text() == "one"
    r = svc.call("POST", "filesystem/cp/dcache-scratch", json={"path": f"{data_out}/note.txt",
                                                               "target_path": f"{data_out}/copy.txt"})
    assert r.status_code == 501 and "written once" in r.json()["detail"]
    assert svc.call("GET", "filesystem/view/dcache-scratch", params={"path": str(d / "run.sh")}).status_code == 403
    assert svc.call("GET", "filesystem/view/storage", params={"path": f"{data_out}/big.root"}).status_code == 403

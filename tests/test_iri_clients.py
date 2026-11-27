"""The IRI service against the clients of the doe-iri project: amsc-iri (v1) and amsc-iri-v2, generated from the
specifications, whose strict models read every answer; and the toolkit built on them (amscrot). The service runs
on a local port with the fake hub of test_iri. Skipped where the clients are not installed (they are not
dependencies of the package):

    uv pip install amsc-iri amsc-iri-v2 "amscrot-py @ git+https://github.com/doe-iri/iri-facility-api-toolkit"
"""
import socket
import threading
import time

import pytest

v1 = pytest.importorskip("amsc_iri")
v2 = pytest.importorskip("amsc_iri_v2")
uvicorn = pytest.importorskip("uvicorn")

from test_iri import TOKEN, Service, spec                        # noqa: E402
from test_eaf import setsid_on_path                             # noqa: E402,F401  (fixture)

pytestmark = pytest.mark.usefixtures("setsid_on_path")
FINAL = ("completed", "failed", "canceled")


@pytest.fixture
def served(tmp_path, monkeypatch):
    """The service on a free local port, its job loop running; HOME is a temporary directory (the toolkit keeps
    credentials and a cache in ~/.amscrot)."""
    monkeypatch.setenv("HOME", str(tmp_path / "home"))
    svc = Service(tmp_path)
    svc.backend.alive = lambda: True                             # the hub answers: the resources are "up"
    with socket.socket() as s:
        s.bind(("127.0.0.1", 0))
        port = s.getsockname()[1]
    server = uvicorn.Server(uvicorn.Config(svc.http.app, host="127.0.0.1", port=port, log_level="warning"))
    thread = threading.Thread(target=server.run, daemon=True)
    thread.start()
    svc.store.start()
    t0 = time.time()
    while not server.started:
        assert time.time() - t0 < 10, "the service did not start"
        time.sleep(0.05)
    svc.base = f"http://127.0.0.1:{port}"
    yield svc
    svc.store.stop()
    server.should_exit = True
    thread.join(5)


def client(mod, svc, version):
    cfg = mod.Configuration(host=svc.base, access_token=TOKEN)          # the clients add /api/<version>
    return mod.ApiClient(cfg)


def output(mod, api_client, answer):
    """A filesystem call answers with a task; the task's output, read through the client's models."""
    t0 = time.time()
    while True:
        task = mod.TaskApi(api_client).get_task(answer.task_id)
        if str(getattr(task.status, "value", task.status)) in FINAL:
            assert str(getattr(task.status, "value", task.status)) == "completed", task
            return task.result["output"] if isinstance(task.result, dict) else task.result
        assert time.time() - t0 < 10
        time.sleep(0.05)


def wait_job(mod, api_client, resource_id, job_id, timeout_s=20):
    t0 = time.time()
    while True:
        job = mod.ComputeApi(api_client).get_job(resource_id, job_id)
        state = str(getattr(job.status.state, "value", job.status.state))
        if state in FINAL:
            return job, state
        assert time.time() - t0 < timeout_s, job
        time.sleep(0.1)


def read_everything(mod, c):
    """The status, facility and account calls, each through the client's models."""
    status, facility, account = mod.StatusApi(c), mod.FacilityApi(c), mod.AccountApi(c)
    resources = status.get_resources()
    assert {r.id for r in resources} >= {"eaf-cpu", "eaf-storage"}
    assert status.get_resource("eaf-cpu").id == "eaf-cpu"
    assert facility.get_facility().id
    [site] = facility.get_sites()
    assert facility.get_site(site.id).id == site.id
    assert status.get_incidents() == []
    assert account.get_capabilities() == []
    [project] = account.get_projects()
    assert account.get_project(project.id).id == project.id
    assert account.get_project_allocations_by_project(project.id) == []
    assert [r.id for r in mod.ComputeApi(c).get_compute_resources()] == [r.id for r in resources
                                                                          if r.id.startswith("eaf-") and r.id != "eaf-storage"]
    assert [r.id for r in mod.FilesystemApi(c).get_filesystem_resources()] == ["eaf-storage"]


def test_v1_client(served):
    c = client(v1, served, "v1")
    read_everything(v1, c)
    fs, compute = v1.FilesystemApi(c), v1.ComputeApi(c)
    d = served.work / "v1run"
    output(v1, c, fs.mkdir("eaf-storage", v1.PostMakeDirRequest(path=str(d), parent=True)))
    output(v1, c, fs.upload("eaf-storage", str(d / "run.sh"), ("run.sh", b"echo from-v1 > result.txt\n")))
    job = compute.launch_job("eaf-cpu", v1.JobSpec.from_dict(spec(d)))
    job, state = wait_job(v1, c, "eaf-cpu", job.id)
    assert state == "completed" and job.status.exit_code == 0
    assert any(j.id == job.id for j in compute.get_jobs("eaf-cpu", historical=True))
    names = {e["name"] for e in output(v1, c, fs.ls("eaf-storage", str(d)))}
    assert {"run.sh", "result.txt"} <= names
    f = str(d / "result.txt")
    assert output(v1, c, fs.download("eaf-storage", f)) == "from-v1\n"
    assert output(v1, c, fs.view("eaf-storage", f))["content"] == "from-v1\n"
    assert output(v1, c, fs.head("eaf-storage", f, lines=1))["content"] == "from-v1\n"
    assert output(v1, c, fs.tail("eaf-storage", f, bytes=3))["content"] == "v1\n"
    assert output(v1, c, fs.stat("eaf-storage", f))["size"] == 8
    assert len(output(v1, c, fs.checksum("eaf-storage", f))["checksum"]) == 64
    assert "text" in output(v1, c, fs.file("eaf-storage", f)).lower()
    output(v1, c, fs.cp("eaf-storage", v1.PostCopyRequest(path=f, target_path=str(d / "copy.txt"))))
    output(v1, c, fs.mv("eaf-storage", v1.PostMoveRequest(path=str(d / "copy.txt"), target_path=str(d / "moved.txt"))))
    output(v1, c, fs.symlink("eaf-storage", v1.PostFileSymlinkRequest(path=f, link_path=str(d / "link"))))
    output(v1, c, fs.compress("eaf-storage", v1.PostCompressRequest(path=str(d), target_path=str(d.parent / "a.tgz"))))
    output(v1, c, fs.extract("eaf-storage", v1.PostExtractRequest(path=str(d.parent / "a.tgz"),
                                                                  target_path=str(d.parent / "unpacked"))))
    assert (d.parent / "unpacked" / "v1run" / "moved.txt").read_text() == "from-v1\n"
    output(v1, c, fs.rm("eaf-storage", str(d / "moved.txt")))
    assert not (d / "moved.txt").exists()
    tasks = v1.TaskApi(c).get_tasks()
    assert tasks and v1.TaskApi(c).delete_task(tasks[0].id)


def test_v2_client(served):
    c = client(v2, served, "v2")
    read_everything(v2, c)
    assert v2.AccountApi(c).whoami().username == "u"
    [loc] = v2.StorageApi(c).get_storage_locations("eaf-storage")
    assert loc.path == str(served.work.resolve())
    assert v2.StorageApi(c).get_storage_access_endpoints("eaf-storage") == []
    fs, compute = v2.FilesystemApi(c), v2.ComputeApi(c)
    d = served.work / "v2run"
    output(v2, c, fs.mkdir("eaf-storage", v2.PostMakeDirRequest(path=str(d), parent=True)))
    output(v2, c, fs.upload("eaf-storage", str(d / "run.sh"), ("run.sh", b"echo from-v2 > result.txt\n")))
    job = compute.launch_job("eaf-cpu", v2.JobSpec.from_dict(spec(d)))
    job, state = wait_job(v2, c, "eaf-cpu", job.id)
    assert state == "completed" and job.status.exit_code == 0
    f = str(d / "result.txt")
    names = {e["name"] for e in output(v2, c, fs.ls("eaf-storage", v2.PostLsRequest(path=str(d))))}
    assert {"run.sh", "result.txt"} <= names
    assert output(v2, c, fs.download("eaf-storage", v2.PostDownloadRequest(path=f))) == "from-v2\n"
    assert output(v2, c, fs.view("eaf-storage", v2.PostViewRequest(path=f)))["content"] == "from-v2\n"
    assert output(v2, c, fs.head("eaf-storage", v2.PostHeadRequest(path=f, lines=1)))["content"] == "from-v2\n"
    assert output(v2, c, fs.tail("eaf-storage", v2.PostTailRequest(path=f, bytes=3)))["content"] == "v2\n"
    assert output(v2, c, fs.stat("eaf-storage", v2.PostStatRequest(path=f)))["size"] == 8
    assert len(output(v2, c, fs.checksum("eaf-storage", v2.PostChecksumRequest(path=f)))["checksum"]) == 64
    assert "text" in output(v2, c, fs.file("eaf-storage", v2.PostFileRequest(path=f))).lower()
    output(v2, c, fs.rm("eaf-storage", v2.PostRmRequest(path=f)))
    assert not (d / "result.txt").exists()


def test_a_job_is_cancelled_through_the_client(served):
    c = client(v1, served, "v1")
    d = served.work / "long"
    d.mkdir()
    (d / "run.sh").write_text("sleep 30\n")
    job = v1.ComputeApi(c).launch_job("eaf-cpu", v1.JobSpec.from_dict(spec(d)))
    t0 = time.time()
    while str(getattr(v1.ComputeApi(c).get_job("eaf-cpu", job.id).status.state, "value", "")) != "active":
        assert time.time() - t0 < 20
        time.sleep(0.1)
    v1.ComputeApi(c).cancel_job("eaf-cpu", job.id)
    _, state = wait_job(v1, c, "eaf-cpu", job.id)
    assert state == "canceled"


@pytest.mark.parametrize("version", [1, 2])
def test_the_amsc_toolkit_runs_a_job(served, tmp_path, monkeypatch, version):
    """What an AmSC user does with the toolkit: credentials, discovery, a session with one job, plan, apply, wait,
    the output files fetched, and direct file access. The toolkit finds the version itself (v2 first); for v1 the
    test pins it."""
    pytest.importorskip("amscrot")
    from amscrot.client.client import Client
    from amscrot.client.job import Job, JobServiceType, JobSpec, JobType
    monkeypatch.chdir(tmp_path)                                  # the session keeps its files under the cwd
    d = served.work / f"amsc{version}"
    d.mkdir()
    creds = tmp_path / "home" / ".amscrot" / "credentials.yml"     # in the temporary HOME of `served`
    creds.parent.mkdir(parents=True)
    creds.write_text(f"fnal:\n  client_type: AMSC_IRI\n  api_key: {TOKEN}\n  api_endpoint: {served.base}\n"
                     + ("  api_version: 1\n" if version == 1 else ""))
    client = Client(create_service_clients=True)
    svc = client.get_service_client("fnal")
    assert svc.api_version == version
    found = svc.discover()
    assert {i.data["id"] for i in found.by_type("compute")} >= {"eaf-cpu"}
    job = Job(name="hello", type=JobType.COMPUTE, resource_id="eaf-cpu", service_type=JobServiceType.BATCH,
              service_client=svc,
              job_spec=JobSpec(executable="/bin/bash", arguments=["-c", "echo hello from $PWD"],
                               attributes={"directory": str(d), "stdout_path": str(d / "out.log"),
                                           "stderr_path": str(d / "err.log"), "duration": 60}))
    session = client.create_session("s")
    session.add_job(job)
    session.plan()
    session.apply()
    results = session.wait(timeout=30, interval=0.2)
    assert str(getattr(results["hello"].state, "value", results["hello"].state)).lower() == "completed", results
    fetched = session.fetch_output_files(jobs=[job])
    assert open(fetched["hello"]["stdout"]).read() == f"hello from {d}\n"
    fs = svc.filesystem
    local = tmp_path / "in.txt"
    local.write_text("input\n")
    fs.upload("eaf-storage", local_path=str(local), remote_path=str(d / "in.txt"))
    assert (d / "in.txt").read_text() == "input\n"
    listing = fs.ls("eaf-storage", str(d))                       # the toolkit reads results as text: its parser
    assert {"in.txt", "out.log"} <= {e["name"] for e in type(fs)._parse_ls_entries(listing)}, listing
    assert fs.checksum("eaf-storage", str(d / "in.txt"))
    assert fs.head("eaf-storage", str(d / "out.log"), lines=1)
    fs.cp("eaf-storage", str(d / "in.txt"), str(d / "copy.txt"))
    fs.mv("eaf-storage", str(d / "copy.txt"), str(d / "moved.txt"))
    fs.symlink("eaf-storage", str(d / "link"), str(d / "moved.txt"))
    # Not compress / extract: the toolkit sends the source as "source_path", which its own client models drop, so
    # no server gets a source (checked 2026-11-27); test_v1_client and test_v2_client cover both calls.
    fs.rm("eaf-storage", str(d / "moved.txt"))
    assert not (d / "moved.txt").exists()
    fs.download("eaf-storage", remote_path=str(d / "out.log"), local_path=str(tmp_path / "back.log"))
    assert (tmp_path / "back.log").read_text() == f"hello from {d}\n"


def test_the_toolkit_example_runs(served, tmp_path):
    """examples/amsc_toolkit_job.py, as the user runs it against the real EAF, here against the fake hub."""
    pytest.importorskip("amscrot")
    import os
    import subprocess
    import sys
    from pathlib import Path
    example = Path(__file__).resolve().parent.parent / "examples" / "amsc_toolkit_job.py"
    env = {**os.environ, "IRI_TOKEN": TOKEN, "IRI_BASE": served.base}
    work = served.work / "check"
    work.mkdir()
    r = subprocess.run([sys.executable, str(example), str(work)], env=env, capture_output=True, text=True, timeout=120)
    assert r.returncode == 0, r.stdout + r.stderr
    for line in ("toolkit speaks IRI v2", "job completed", "stdout: hello from", "compress: completed",
                 "extract: completed", "rm of the unpacked directory: gone"):
        assert line in r.stdout, r.stdout
    assert not (tmp_path / "home" / ".amscrot").exists()          # the example keeps its credentials in work

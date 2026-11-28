"""The IRI service end to end, as an IRI client sees it: a fake JupyterHub behind the EAF endpoint, and the line the
endpoint types into the server terminal run in a local bash, as the EAF terminal would run it. No EAF, no network."""
import json
import time

import pytest

pytest.importorskip("fastapi")
pytest.importorskip("httpx")

from fastapi.testclient import TestClient                       # noqa: E402

from hependpoints import EndpointError                          # noqa: E402
from hependpoints.eaf import EAFEndpoint, slice_of              # noqa: E402
from hependpoints.iri import PREFIX                              # noqa: E402
from hependpoints.iri.app import create_app                     # noqa: E402
from hependpoints.iri.config import Settings                    # noqa: E402
from hependpoints.iri.eaf import build                          # noqa: E402
from hependpoints.iri.facility import assemble                  # noqa: E402
from hependpoints.iri.jobs import FINAL, JobStore               # noqa: E402
from test_eaf import setsid_on_path                             # noqa: E402,F401  (fixture)

TOKEN = "good-token"
AUTH = {"Authorization": f"Bearer {TOKEN}"}
pytestmark = pytest.mark.usefixtures("setsid_on_path")


class FakeHub:
    """Server life cycle in memory; `send` runs the typed line in a local bash."""
    hub = ""

    def __init__(self):
        self.srv, self.starts, self.stops, self.sent, self.token = None, [], 0, [], TOKEN

    def _token(self):
        if not self.token:
            raise EndpointError("eaf: no hub token file (HEPEP_EAF_TOKEN_FILE)")
        return self.token

    def server(self):
        return self.srv

    def start(self, options):
        self.starts.append(options)
        self.srv = {"ready": True, "pending": None, "url": "/user/u/", "user_options": options,
                    "started": f"start-{len(self.starts)}"}

    def stop(self):
        self.stops += 1
        self.srv = None

    def user_name(self):
        return "u"

    def call(self, method, path, body=None):
        return 200, None

    def send(self, line):
        import subprocess
        self.sent.append(line)
        subprocess.run(["bash", "-c", line], check=True)


class Service:
    def __init__(self, tmp_path):
        self.work = tmp_path / "shared" / "work"
        self.work.mkdir(parents=True)
        self.state = tmp_path / "state"
        self.token_file = tmp_path / "service-token"            # the service's own token, not the hub's
        self.token_file.write_text(TOKEN + "\n")
        self.token_file.chmod(0o600)
        self.cfg = Settings(roots=(self.work,), state_dir=self.state, user="u", project="proj", poll_s=0.01,
                            token=self.token_file)
        self.hub = FakeHub()
        self.endpoint = EAFEndpoint(workdir=str(self.work / "jobs"), shared_prefix=str(tmp_path / "shared"),
                                    state_dir=self.state / "eaf", hub_client=self.hub, start_timeout_s=2,
                                    poll_s=0.01, linger_s=0, idle_stop="inline", launch_wait_s=3600,
                                    launch_retry_s=0)
        self.backend = assemble(self.cfg, [build(self.cfg, endpoint=self.endpoint)])
        self.new_app()

    def new_app(self):
        self.store = JobStore(list(self.backend.compute), self.cfg.jobs_dir, poll_s=0.01, project=self.cfg.project)
        self.http = TestClient(create_app(self.cfg, self.store, self.backend))

    def url(self, path):
        return f"{PREFIX}/{path}"

    def get(self, path, **kw):
        return self.http.get(self.url(path), headers=AUTH, **kw)

    def post(self, path, **kw):
        return self.http.post(self.url(path), headers=AUTH, **kw)

    def output(self, response):
        """The output of the task a filesystem call answered with."""
        assert response.status_code in (200, 201), response.text
        task = self.get(f"task/{response.json()['task_id']}").json()
        assert task["status"] == "completed", task
        return task["result"]["output"]

    def run(self, job_id, resource="eaf-cpu", timeout_s=20.0):
        """Step the job loop until the job is final; its IRI status."""
        t0 = time.time()
        while time.time() - t0 < timeout_s:
            self.store.step()
            status = self.get(f"compute/status/{resource}/{job_id}").json()["status"]
            if status["state"] in FINAL:
                self.store.step()                       # one more pass: the idle stop
                return status
            time.sleep(0.05)
        raise AssertionError(f"job {job_id} did not finish: {status}")


@pytest.fixture
def svc(tmp_path):
    return Service(tmp_path)


def script(svc, name, text):
    d = svc.work / "run1"
    assert svc.output(svc.post("filesystem/mkdir/storage", json={"path": str(d), "parent": True}))["type"] == "directory"
    r = svc.post("filesystem/upload/storage", params={"path": str(d / name)},
                 files={"file": (name, text.encode(), "application/octet-stream")})
    assert svc.output(r) == str(d / name)
    return d


def spec(d, name="run.sh", **extra):
    return {"executable": "/bin/bash", "arguments": [name], "directory": str(d), "name": "t",
            "stdout_path": str(d / "out.txt"), "stderr_path": str(d / "err.txt"),
            "attributes": {"duration": 120}, **extra}


def test_open_calls_need_no_token_and_the_rest_do(svc):
    r = svc.http.get(svc.url("status/resources"))
    assert r.status_code == 200
    assert {x["id"]: x["resource_type"] for x in r.json()} == {
        "eaf-cpu": "compute", "eaf-gpu": "compute", "eaf-gpu-10gb": "compute", "eaf-gpu-20gb": "compute",
        "eaf-gpu-40gb": "compute", "storage": "storage"}
    assert svc.http.get(svc.url("facility")).status_code == 200
    for headers in ({}, {"Authorization": "Bearer wrong"}, {"Authorization": f"token {TOKEN}"}):
        r = svc.http.get(svc.url("account/projects"), headers=headers)
        assert r.status_code == 401 and r.json()["status"] == 401
    assert svc.get("account/projects").json()[0]["id"] == "proj"
    r = svc.http.get(svc.url("account/projects"), headers={"Authorization": "Bearer hub-token"})
    assert r.status_code == 401                                              # the hub token is not a client's token
    svc.token_file.unlink()                                                  # the service's token file is missing
    r = svc.get("account/projects")
    assert r.status_code == 503 and "token file" in r.json()["detail"]


def test_a_job_from_upload_to_result(svc):
    d = script(svc, "run.sh", 'echo "{\\"x\\": $((6 * $N))}" > results.json\necho done\n')
    r = svc.post("compute/job/eaf-cpu", json=spec(d, environment={"N": "7"}))
    assert r.status_code == 200, r.text
    job = r.json()
    assert job["status"]["state"] == "new" and job["job_spec"]["executable"] == "/bin/bash"
    assert svc.post("compute/status/eaf-cpu", json={}).json()[0]["id"] == job["id"]

    status = svc.run(job["id"])
    assert (status["state"], status["exit_code"]) == ("completed", 0)
    assert svc.hub.starts == [{"profile": svc.endpoint.cpu_profile, "imagecpu": svc.endpoint.cpu_image}]

    view = svc.output(svc.get("filesystem/view/storage", params={"path": str(d / "results.json")}))
    assert json.loads(view["content"]) == {"x": 42}
    names = [e["name"] for e in svc.output(svc.get("filesystem/ls/storage", params={"path": str(d)}))]
    assert names == ["err.txt", "out.txt", "results.json", "run.sh"]
    assert svc.output(svc.get("filesystem/tail/storage", params={"path": str(d / "out.txt"), "lines": 1}))["content"] == "done\n"
    # finished jobs leave the default listing, and the server the service started is stopped again
    assert svc.post("compute/status/eaf-cpu", json={}).json() == []
    assert len(svc.post("compute/status/eaf-cpu", params={"historical": "true"}, json={}).json()) == 1
    assert svc.hub.stops == 1 and svc.hub.srv is None


def test_a_failing_job_reports_its_exit_code(svc):
    d = script(svc, "run.sh", "exit 3\n")
    status = svc.run(svc.post("compute/job/eaf-cpu", json=spec(d)).json()["id"])
    assert (status["state"], status["exit_code"]) == ("failed", 3)


def test_cancel(svc):
    d = script(svc, "run.sh", "sleep 60\n")
    job_id = svc.post("compute/job/eaf-cpu", json=spec(d)).json()["id"]
    svc.store.step()
    assert svc.get(f"compute/status/eaf-cpu/{job_id}").json()["status"]["state"] == "active"
    assert svc.http.delete(svc.url(f"compute/cancel/eaf-cpu/{job_id}"), headers=AUTH).status_code == 204
    assert svc.run(job_id)["state"] == "canceled"
    assert svc.http.delete(svc.url("compute/cancel/eaf-cpu/nope"), headers=AUTH).status_code == 404


def test_a_second_job_waits_as_queued(svc):
    d = script(svc, "run.sh", "sleep 60\n")
    first = svc.post("compute/job/eaf-cpu", json=spec(d)).json()["id"]
    second = svc.post("compute/job/eaf-cpu", json=spec(d)).json()["id"]
    svc.store.step()
    assert svc.get(f"compute/status/eaf-cpu/{first}").json()["status"]["state"] == "active"
    st = svc.get(f"compute/status/eaf-cpu/{second}").json()["status"]
    assert st["state"] == "queued" and st["message"].startswith("queued")
    for j in (first, second):
        svc.http.delete(svc.url(f"compute/cancel/eaf-cpu/{j}"), headers=AUTH)
    assert svc.run(first)["state"] == "canceled" and svc.run(second)["state"] == "canceled"


def test_the_users_own_server_is_used_but_never_stopped(svc):
    svc.hub.srv = {"ready": True, "pending": None, "url": "/user/u/", "started": "by-hand",
                   "user_options": {"profile": "some-cpu-profile", "imagecpu": "x"}}
    d = script(svc, "run.sh", "true\n")
    assert svc.run(svc.post("compute/job/eaf-cpu", json=spec(d)).json()["id"])["state"] == "completed"
    assert svc.hub.starts == [] and svc.hub.stops == 0 and svc.hub.srv["started"] == "by-hand"


def test_a_gpu_job_waits_while_a_cpu_server_started_by_hand_is_in_the_way(svc):
    svc.hub.srv = {"ready": True, "pending": None, "url": "/user/u/", "started": "by-hand",
                   "user_options": {"profile": "some-cpu-profile", "imagecpu": "x"}}
    d = script(svc, "run.sh", "true\n")
    job_id = svc.post("compute/job/eaf-gpu", json=spec(d)).json()["id"]
    svc.store.step()
    status = svc.get(f"compute/status/eaf-gpu/{job_id}").json()["status"]
    assert status["state"] == "queued" and "did not start" in status["message"]
    assert svc.hub.stops == 0 and svc.hub.starts == []
    svc.hub.srv = None                                                       # the user stopped their server
    assert svc.run(job_id, "eaf-gpu")["state"] == "completed"
    assert slice_of(svc.hub.starts[0]) == svc.endpoint.slices[0]


def test_gpu_jobs_start_gpu_servers_of_the_asked_size(svc):
    d = script(svc, "run.sh", "true\n")
    r = svc.post("compute/job/eaf-gpu-10gb", json=spec(d, resources={"gpu_cores_per_process": 1}))
    assert svc.run(r.json()["id"], "eaf-gpu-10gb")["state"] == "completed"
    assert slice_of(svc.hub.starts[0]) == "1g.10gb" and svc.hub.starts[0]["profile"] == svc.endpoint.profile
    r = svc.post("compute/job/eaf-gpu", json=spec(d))
    assert svc.run(r.json()["id"], "eaf-gpu")["state"] == "completed"
    assert slice_of(svc.hub.starts[1]) == svc.endpoint.slices[0]


def test_what_cannot_be_served_is_refused_with_a_reason(svc):
    d = script(svc, "run.sh", "true\n")
    for bad, word in ((spec(d, container={"image": "x"}), "container"),
                      (spec(d, resources={"node_count": 2}), "node_count"),
                      (spec(d, resources={"gpu_cores_per_process": 1}), "no GPU"),
                      (spec(d, directory="relative"), "absolute"),
                      (spec(d, directory=str(d / "missing")), "does not exist"),
                      ({"arguments": ["x"]}, "executable")):
        r = svc.post("compute/job/eaf-cpu", json=bad)
        assert r.status_code == 400 and word in r.json()["detail"], r.text
    assert svc.post("compute/job/storage", json=spec(d)).status_code == 404
    assert svc.get("compute/status/eaf-cpu/nope").status_code == 404


def test_files_stay_inside_the_roots(svc, tmp_path):
    outside = tmp_path / "secret.txt"
    outside.write_text("no")
    (svc.work / "link").symlink_to(outside)
    for path in (str(outside), str(svc.work / "link"), str(svc.work / ".." / "secret.txt"), "relative", ""):
        assert svc.get("filesystem/view/storage", params={"path": path}).status_code == 403, path
    r = svc.post("filesystem/upload/storage", params={"path": str(tmp_path / "new.txt")},
                 files={"file": ("f", b"x", "application/octet-stream")})
    assert r.status_code == 403 and not (tmp_path / "new.txt").exists()
    assert svc.get("filesystem/ls/eaf-cpu", params={"path": str(svc.work)}).status_code == 404


def test_a_missing_file_is_a_failed_task_and_missing_calls_say_so(svc):
    r = svc.get("filesystem/view/storage", params={"path": str(svc.work / "nothing.json")})
    task = svc.get(f"task/{r.json()['task_id']}").json()
    assert task["status"] == "failed" and "No such file" in task["result"]["error"]
    assert svc.http.put(svc.url("filesystem/chown/storage"), headers=AUTH, json={"path": "/x"}).status_code == 501
    assert svc.get("filesystem/mkdir/storage", params={"path": "/"}).status_code == 405
    # how some clients ask whether upload exists: an empty path must not answer 501
    r = svc.post("filesystem/upload/storage", params={"path": ""}, files={"file": ("probe", b"", "application/octet-stream")})
    assert r.status_code == 400


def test_jobs_survive_a_restart(svc):
    d = svc.work / "run2"
    d.mkdir()
    (d / "run.sh").write_text("true\n")
    job = svc.store.submit("eaf-cpu", spec(d))
    svc.new_app()                                                           # the service restarted
    assert svc.store.jobs[job.id].spec == job.spec
    assert svc.run(job.id)["state"] == "completed"


def test_settings_from_a_preset(tmp_path, monkeypatch):
    from hependpoints.iri.config import from_env
    p = tmp_path / "p.env"
    p.write_text(f"HEPEP_IRI_PROJECT=exp\nHEPEP_IRI_ROOTS={tmp_path}/a:{tmp_path}/b\nHEPEP_IRI_PORT=9000\n")
    monkeypatch.setenv("HEPEP_PRESET", str(p))
    cfg = from_env()
    assert (cfg.project, cfg.port, cfg.roots) == ("exp", 9000, (tmp_path / "a", tmp_path / "b"))


def test_the_service_runs_jobs_in_a_named_server_of_its_own(tmp_path, monkeypatch):
    shared = tmp_path / "shared"
    for k, v in (("HEPEP_EAF_SHARED_PREFIX", shared), ("HEPEP_EAF_WORKDIR", shared / "jobs"),
                 ("HEPEP_EAF_TOKEN_FILE", tmp_path / "t")):
        monkeypatch.setenv(k, str(v))
    backend = build(Settings(state_dir=tmp_path / "state"))
    ep = backend.compute[0].endpoint
    assert ep.server_name == "hepep" and ep.hub.server_name == "hepep" and ep.idle_stop == "inline"
    monkeypatch.setenv("HEPEP_EAF_SERVER_NAME", "-")
    assert build(Settings(state_dir=tmp_path / "state2")).compute[0].endpoint.hub.server_name == ""


def test_job_transitions_are_logged(svc, caplog):
    import logging
    caplog.set_level(logging.INFO, logger="hependpoints.iri")
    d = script(svc, "run.sh", "exit 3\n")
    job_id = svc.post("compute/job/eaf-cpu", json=spec(d)).json()["id"]
    svc.run(job_id)
    text = "\n".join(r.getMessage() for r in caplog.records)
    assert f"job {job_id} (eaf-cpu): submitted" in text and f"job {job_id} (eaf-cpu): failed (exit 3): exit 3" in text


def test_sites_incidents_events_and_capabilities(svc):
    get = lambda p: svc.http.get(svc.url(p))                                 # all open, as in the specification
    [site] = get("facility/sites").json()
    assert site["id"] == "local" and get("facility/sites/local").json() == site
    assert get("facility").json()["site_uris"] == [site["self_uri"]]
    assert sorted(u.rsplit("/", 1)[1] for u in site["resource_uris"]) == sorted(
        r["id"] for r in get("status/resources").json())
    assert all(r["site_uri"] == site["self_uri"] for r in get("status/resources").json())
    for listing in ("status/incidents", "status/events", "account/capabilities"):
        assert get(listing).json() == []
        r = get(listing + "/x")
        assert r.status_code == 404 and r.headers["content-type"] == "application/problem+json"
    assert get("facility/sites/elsewhere").status_code == 404


def test_errors_are_problem_documents_and_missing_calls_answer_501(svc):
    r = svc.http.put(svc.url("compute/job/eaf-cpu/abc"), headers=AUTH, json={})
    assert r.status_code == 501 and r.json()["title"] == "Not Implemented"
    for r, code in ((svc.get("no/such/call"), 404), (svc.http.patch(svc.url("facility")), 405),
                    (svc.get("filesystem/head/storage", params={"path": "/x", "lines": "many"}), 422)):
        assert r.status_code == code and r.headers["content-type"] == "application/problem+json", r.text
        assert r.json()["status"] == code
    assert svc.get("account/projects/proj/project_allocations/a1").status_code == 404


def test_head_and_tail_by_lines_or_bytes(svc):
    f = svc.work / "f.txt"
    f.write_text("".join(f"line {i}\n" for i in range(30)))
    head = lambda **p: svc.output(svc.get("filesystem/head/storage", params={"path": str(f), **p}))
    tail = lambda **p: svc.output(svc.get("filesystem/tail/storage", params={"path": str(f), **p}))
    assert head()["content"].count("\n") == 10                                # default: 10 lines
    assert tail(lines=2)["content"] == "line 28\nline 29\n"
    assert head(bytes=6) == {"content": "line 0", "content_type": "bytes", "start_position": 0, "end_position": 6}
    size = f.stat().st_size
    assert tail(bytes=8) == {"content": "line 29\n", "content_type": "bytes", "start_position": size - 8,
                             "end_position": size}
    assert svc.get("filesystem/head/storage", params={"path": str(f), "lines": 1, "bytes": 1}).status_code == 400


def test_a_task_can_be_deleted(svc):
    tid = svc.get("filesystem/ls/storage", params={"path": str(svc.work)}).json()["task_id"]
    assert svc.http.delete(svc.url(f"task/{tid}"), headers=AUTH).status_code == 200
    assert svc.get(f"task/{tid}").status_code == 404
    assert svc.http.delete(svc.url(f"task/{tid}"), headers=AUTH).status_code == 404


def test_batch_attributes_that_mean_nothing_here_are_noted_not_refused(svc):
    d = script(svc, "run.sh", "echo hi\n")
    plain = svc.post("compute/job/eaf-cpu", json=spec(d, attributes={"duration": 60, "account": "proj"})).json()
    assert plain["status"]["meta_data"] is None                                # the one project: nothing to say
    attrs = {"duration": 60, "queue_name": "regular", "account": "m1234", "custom_attributes": {"qos": "debug"}}
    job = svc.post("compute/job/eaf-cpu", json=spec(d, attributes=attrs)).json()
    notes = job["status"]["meta_data"]["ignored"]
    assert [n.split()[0] for n in notes] == ["queue_name", "account", "custom_attributes"]
    assert "'proj'" in notes[1] and "qos" in notes[2]
    status = svc.run(job["id"])
    assert status["state"] == "completed" and status["meta_data"]["ignored"] == notes


def test_job_records_are_private(svc):
    svc.post("compute/job/eaf-cpu", json=spec(script(svc, "run.sh", "true\n")))
    for d in (svc.cfg.jobs_dir, svc.state / "eaf"):
        assert d.stat().st_mode & 0o077 == 0, d


OPEN = {"facility", "facility/sites", "facility/sites/{site_id}", "status/resources", "status/resources/{resource_id}",
        "status/incidents", "status/incidents/{incident_id}", "status/events", "status/events/{event_id}",
        "compute/resources", "filesystem/resources", "account/capabilities", "account/capabilities/{capability_id}",
        "docs", "openapi.json", "docs/oauth2-redirect"}


def test_every_call_but_the_open_ones_needs_the_token(svc):
    """Walks every route of the app, so that a call added later without the token check fails here."""
    checked = 0
    routes = [(mount.path, r) for mount in svc.http.app.routes for r in getattr(mount, "routes", ())]
    assert {m for m, _ in routes} == {"/api/v1", "/api/v2"}
    for mount, route in routes:
        rel = route.path.lstrip("/")
        for method in sorted(getattr(route, "methods", ()) or ()):
            if method == "HEAD":
                continue
            url = mount + "/" + rel.replace("{", "").replace("}", "")
            for headers in ({}, {"Authorization": "Bearer wrong"}):
                r = svc.http.request(method, url, headers=headers, params={"path": str(svc.work)},
                                     json={"path": str(svc.work), "target_path": str(svc.work / "x"),
                                           "link_path": str(svc.work / "y")})
                if rel in OPEN:
                    assert r.status_code != 401, (method, rel)
                else:
                    assert r.status_code == 401, (method, rel, r.status_code)
            checked += rel not in OPEN
    assert checked >= 60                                                      # the walk did find the calls
    assert sorted(p.name for p in svc.work.iterdir()) == ["jobs"]             # and nothing was done without it


def test_files_download_checksum_and_type(svc):
    f = svc.work / "a.txt"
    f.write_text("hello\n")
    b = svc.work / "b.bin"
    b.write_bytes(bytes(range(256)))
    out = lambda call, path: svc.output(svc.get(f"filesystem/{call}/storage", params={"path": str(path)}))
    assert out("download", f) == "hello\n"
    r = svc.get("filesystem/download/storage", params={"path": str(b)})           # binary: fails, as at NERSC
    task = svc.get(f"task/{r.json()['task_id']}").json()
    assert task["status"] == "failed" and "not UTF-8 text" in task["result"]["error"]
    import hashlib
    assert out("checksum", f) == {"algorithm": "SHA-256", "checksum": hashlib.sha256(b"hello\n").hexdigest()}
    assert "text" in out("file", f).lower() and "directory" in out("file", svc.work).lower()
    lines = svc.work / "l.txt"
    lines.write_text("".join(f"{i}\n" for i in range(5)))
    assert svc.output(svc.get("filesystem/head/storage",
                              params={"path": str(lines), "lines": 2, "skipTrailing": True}))["content"] == "0\n1\n2\n"
    assert svc.output(svc.get("filesystem/tail/storage",
                              params={"path": str(lines), "lines": 2, "skipHeading": True}))["content"] == "2\n3\n4\n"


def test_cp_mv_symlink_compress_extract(svc):
    w = svc.work
    (w / "d" / "sub").mkdir(parents=True)
    (w / "d" / "sub" / "x.txt").write_text("x")
    (w / "d" / "y.log").write_text("y")
    post = lambda call, **body: svc.output(svc.post(f"filesystem/{call}/storage", json=body))
    assert post("cp", path=str(w / "d"), target_path=str(w / "d2"))["type"] == "directory"
    assert (w / "d2" / "sub" / "x.txt").read_text() == "x"
    (w / "into").mkdir()
    assert post("mv", path=str(w / "d2"), target_path=str(w / "into"))["name"] == "d2"       # into a directory
    assert (w / "into" / "d2" / "y.log").exists() and not (w / "d2").exists()
    assert post("symlink", path=str(w / "d" / "y.log"), link_path=str(w / "ln"))["type"] == "symlink"
    assert (w / "ln").read_text() == "y"
    post("compress", path=str(w / "d"), target_path=str(w / "d.tgz"), match_pattern=r"\.txt$")
    post("extract", path=str(w / "d.tgz"), target_path=str(w / "out"))
    assert (w / "out" / "d" / "sub" / "x.txt").read_text() == "x" and not (w / "out" / "d" / "y.log").exists()
    r = svc.post("filesystem/compress/storage", json={"path": str(w / "d"), "target_path": str(w / "e"),
                                                          "compression": "zip"})
    assert r.status_code == 400
    assert svc.post("filesystem/chmod/storage", json={"path": str(w), "mode": "700"}).status_code == 501
    assert svc.http.put(svc.url("filesystem/chmod/storage"), headers=AUTH, json={}).status_code == 501


def test_nothing_leaves_the_roots(svc, tmp_path):
    w = svc.work
    outside = tmp_path / "outside"
    outside.mkdir()
    (outside / "keep.txt").write_text("keep")
    (w / "out_link").symlink_to(outside)
    (w / "f.txt").write_text("f")
    post = lambda call, **body: svc.post(f"filesystem/{call}/storage", json=body)
    assert post("cp", path=str(outside / "keep.txt"), target_path=str(w / "k")).status_code == 403
    assert post("cp", path=str(w / "f.txt"), target_path=str(outside / "f")).status_code == 403
    assert post("cp", path=str(w), target_path=str(w / "copy"), dereference=True).status_code == 403   # via the link
    assert post("mv", path=str(w / "f.txt"), target_path=str(outside)).status_code == 403
    assert post("symlink", path=str(outside), link_path=str(w / "l2")).status_code == 403
    assert post("compress", path=str(w), target_path=str(w / "all.tgz"), dereference=True).status_code == 403
    assert post("extract", path=str(w / "f.txt"), target_path=str(outside / "x")).status_code == 403
    assert not (outside / "f").exists() and not (outside / "f.txt").exists()
    # an archive whose members point outside is refused member by member: a failed task, nothing written outside
    import io, tarfile
    bad = w / "bad.tar"
    with tarfile.open(bad, "w") as tar:
        info = tarfile.TarInfo("../../escaped.txt")
        info.size = 1
        tar.addfile(info, io.BytesIO(b"e"))
    r = post("extract", path=str(bad), target_path=str(w / "x"))
    task = svc.get(f"task/{r.json()['task_id']}").json()
    assert task["status"] == "failed" and not list(tmp_path.rglob("escaped.txt"))


def test_rm_is_careful(svc, tmp_path, caplog):
    w = svc.work
    outside = tmp_path / "outside"
    outside.mkdir()
    (outside / "keep.txt").write_text("keep")
    (w / "link").symlink_to(outside)
    (w / "dir" / "inner").mkdir(parents=True)
    (w / "dir" / "inner" / "f").write_text("f")
    (w / "dir" / "inner" / "out").symlink_to(outside)           # a link inside a removed tree
    rm = lambda path: svc.http.delete(svc.url("filesystem/rm/storage"), headers=AUTH, params={"path": str(path)})
    for path in (w, str(w) + "/", str(w / "dir") + "/..", outside / "keep.txt", w / "link" / "keep.txt", "relative", ""):
        assert rm(path).status_code == 403, path                 # a root, outside, through a link, not absolute
    import logging
    with caplog.at_level(logging.INFO, logger="hependpoints.iri"):
        assert svc.output(rm(w / "link")).endswith("removed")    # the link goes, not what it points to
        assert svc.output(rm(w / "dir")).endswith("removed")
    assert (outside / "keep.txt").read_text() == "keep"
    assert not (w / "link").exists() and not (w / "dir").exists() and w.is_dir()
    assert sum("filesystem rm" in r.message for r in caplog.records) == 2


def v2(svc, method, path, **kw):
    return svc.http.request(method, f"/api/v2/{path}", headers=AUTH, **kw)


def v2_output(svc, response):
    assert response.status_code in (200, 201), response.text
    task = v2(svc, "GET", f"task/{response.json()['task_id']}").json()
    assert task["status"] == "completed", task
    assert response.json()["task_uri"].startswith("http://testserver/api/v2/task/")
    return task["result"]["output"]


def test_v2_a_job_the_way_a_v2_client_runs_it(svc):
    """The calls a v2 client makes (beamkit's, against NERSC): whoami, POST filesystem/resources, mkdir, POST ls,
    upload, submit, status, POST download."""
    assert v2(svc, "GET", "account/whoami").json() == {"username": "u"}
    [fs] = v2(svc, "POST", "filesystem/resources", json={}).json()
    assert fs["id"] == "storage" and fs["_links"]["self"]["href"].endswith("/api/v2/status/resources/storage")
    d = svc.work / "v2run"
    v2_output(svc, v2(svc, "POST", "filesystem/mkdir/storage", json={"path": str(d)}))
    r = v2(svc, "POST", "filesystem/upload/storage", params={"path": str(d / "run.sh")},
           files={"file": ("run.sh", b"echo v2 > result.txt\n", "application/octet-stream")})
    v2_output(svc, r)
    assert [e["name"] for e in v2_output(svc, v2(svc, "POST", "filesystem/ls/storage", json={"path": str(d)}))] \
        == ["run.sh"]
    job = v2(svc, "POST", "compute/job/eaf-cpu", json=spec(d)).json()
    status = svc.run(job["id"])                                              # the job table is shared by v1 and v2
    assert status["state"] == "completed"
    assert v2(svc, "GET", f"compute/status/eaf-cpu/{job['id']}", params={"include_spec": "false"}).json()[
        "status"]["state"] == "completed"
    assert v2_output(svc, v2(svc, "POST", "filesystem/download/storage",
                             json={"path": str(d / "result.txt")})) == "v2\n"


def test_v2_reads_take_a_body_and_the_v1_forms_say_so(svc):
    f = svc.work / "f.txt"
    f.write_text("".join(f"{i}\n" for i in range(5)))
    body = {"path": str(f)}
    out = lambda call, **extra: v2_output(svc, v2(svc, "POST", f"filesystem/{call}/storage", json={**body, **extra}))
    assert out("head", lines=2)["content"] == "0\n1\n"
    assert out("tail", bytes=2)["content"] == "4\n"
    assert out("tail", lines=2, skipHeading=True)["content"] == "2\n3\n4\n"
    assert out("view", size=0)["content"].startswith("0\n")                  # size 0: as much as allowed
    assert out("stat")["size"] == f.stat().st_size and len(out("checksum")["checksum"]) == 64
    assert "text" in out("file").lower()
    assert out("rm").endswith("removed") and not f.exists()
    r = v2(svc, "GET", "filesystem/ls/storage", params={"path": str(svc.work)})
    assert r.status_code == 405 and r.headers["content-type"] == "application/problem+json"
    assert v2(svc, "POST", "filesystem/chmod/storage", json={"path": str(svc.work), "mode": "700"}).status_code == 501
    assert svc.get("account/whoami").status_code == 404                     # v2 only
    assert svc.http.post(svc.url("filesystem/resources")).status_code == 405  # v1 lists them with GET


def test_v2_status_objects_link_to_themselves_and_storage_is_described(svc):
    get = lambda p: svc.http.get(f"/api/v2/{p}").json()
    for obj in (get("facility"), get("facility/sites/local"), *get("status/resources")):
        assert obj["_links"]["self"]["href"] == obj["self_uri"] and "/api/v2/" in obj["self_uri"]
    assert "_links" not in svc.http.get(svc.url("facility")).json()          # v1 objects stay as they were
    [loc] = v2(svc, "GET", "storage/locations/storage").json()
    assert loc["path"] == str(svc.work.resolve()) and loc["access"]["write"] and loc["logical_name"] == "project"
    assert v2(svc, "GET", "storage/locations/storage", params={"logicalpath": "scratch"}).json() == []
    assert v2(svc, "GET", "storage/access-endpoints/storage").json() == []
    assert v2(svc, "GET", "storage/locations/eaf-cpu").status_code == 404
    assert svc.http.get("/api/v2/openapi.json").json()["info"]["title"].endswith("(IRI v2)")


def test_v2_names_types_and_compression_with_urns(svc):
    kinds = {r["id"]: r["resource_type"] for r in svc.http.get("/api/v2/status/resources").json()}
    assert kinds["eaf-cpu"] == "urn:doe-iri:resource:compute" and kinds["storage"] == "urn:doe-iri:resource:storage"
    only = svc.http.get("/api/v2/status/resources", params={"resource_type": "urn:doe-iri:resource:storage"}).json()
    assert [r["id"] for r in only] == ["storage"]
    assert [r["id"] for r in v2(svc, "GET", "compute/resources").json()][0] == "eaf-cpu"
    (svc.work / "d").mkdir()
    (svc.work / "d" / "x").write_text("x")
    v2_output(svc, v2(svc, "POST", "filesystem/compress/storage", json={
        "path": str(svc.work / "d"), "target_path": str(svc.work / "d.tar.xz"), "compression": "urn:doe-iri:compression:xz"}))
    import tarfile
    with tarfile.open(svc.work / "d.tar.xz") as tar:
        assert "d/x" in tar.getnames()

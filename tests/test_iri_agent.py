"""Agent mode: every job contained, the filesystem calls limited to the workspace, a token of its own. A fake
apptainer records how it was called and runs the job command, so the job runs through the fake hub as in test_iri;
the containment itself (what the container sees) was checked on the real EAF, not here."""
import json
import os
import stat
import sys
import time

import pytest

pytest.importorskip("fastapi")
pytest.importorskip("httpx")

from fastapi.testclient import TestClient                       # noqa: E402

from hependpoints.apptainer import Containment                  # noqa: E402
from hependpoints.eaf import EAFEndpoint                        # noqa: E402
from hependpoints.iri.app import create_app                     # noqa: E402
from hependpoints.iri.config import Settings                    # noqa: E402
from hependpoints.iri.eaf import build                          # noqa: E402
from hependpoints.iri.facility import assemble                  # noqa: E402
from hependpoints.iri.jobs import FINAL, JobStore               # noqa: E402
from test_eaf import setsid_on_path                             # noqa: E402,F401  (fixture)
from test_iri import TOKEN as HUB_TOKEN, FakeHub                # noqa: E402

pytestmark = pytest.mark.usefixtures("setsid_on_path")
AGENT_TOKEN = "agent-token-for-tests"
FAKE_APPTAINER = '''#!{python}
"""Records its arguments next to the job (box/apptainer.json), then runs the command after the image in the home
it was given, with only the variables it was given: what the real apptainer does, minus the container."""
import json, os, sys
args = sys.argv[1:]
if args[0] == "build":                                  # hepep-iri prepare: make the sandbox directory
    os.makedirs(args[-2]); open(os.path.join(args[-2], "built-from"), "w").write(args[-1]); sys.exit(0)
assert args[0] == "exec", args
i, opts, env, home = 1, [], {{}}, None
while args[i].startswith("--"):
    if args[i] in ("--no-mount", "--home", "--pwd", "--bind", "--env"):
        opts.append([args[i], args[i + 1]])
        if args[i] == "--env":
            k, _, v = args[i + 1].partition("="); env[k] = v
        if args[i] == "--home":
            home = args[i + 1]
        i += 2
    else:
        opts.append([args[i]]); i += 1
image, cmd = args[i], args[i + 1:]
env.update({{k[len("APPTAINERENV_"):]: v for k, v in os.environ.items() if k.startswith("APPTAINERENV_")}})
json.dump({{"opts": opts, "image": image, "cmd": cmd}}, open(os.path.join(home, "..", "apptainer.json"), "w"))
os.chdir(home)
os.execvpe(cmd[0], cmd, {{"PATH": os.environ["PATH"], "HOME": home, **env}})
'''


class AgentService:
    def __init__(self, tmp_path, monkeypatch):
        self.shared = tmp_path / "shared"
        self.ws = self.shared / "agent-work"
        self.ws.mkdir(parents=True)
        self.other = self.shared / "mine"                   # the user's own files, outside the workspace
        self.other.mkdir()
        (self.other / "secret.txt").write_text("not for agents")
        self.image = tmp_path / "images" / "el9"
        self.image.mkdir(parents=True)
        self.cache = tmp_path / "spack-cache"
        self.cache.mkdir()
        self.apptainer = tmp_path / "bin" / "apptainer"
        self.apptainer.parent.mkdir()
        self.apptainer.write_text(FAKE_APPTAINER.format(python=sys.executable))
        self.apptainer.chmod(0o755)
        self.token_file = tmp_path / "agent-token"
        self.token_file.write_text(AGENT_TOKEN + "\n")
        self.token_file.chmod(0o600)
        for k, v in (("HEPEP_CONTAIN_IMAGE", self.image), ("HEPEP_CONTAIN_APPTAINER", self.apptainer),
                     ("HEPEP_CONTAIN_SPACK_CACHE", self.cache), ("HEPEP_CONTAIN_RO", "/usr")):
            monkeypatch.setenv(k, str(v))
        self.cfg = Settings(roots=(self.ws,), state_dir=tmp_path / "state", user="u", project="proj", poll_s=0.01,
                            agent=True, agent_workspace=self.ws, agent_token_file=self.token_file)
        self.hub = FakeHub()
        self.endpoint = EAFEndpoint(workdir=str(self.shared / "eaf-jobs"), shared_prefix=str(self.shared),
                                    state_dir=tmp_path / "state" / "eaf", hub_client=self.hub, start_timeout_s=2,
                                    poll_s=0.01, linger_s=0, idle_stop="inline", launch_wait_s=3600,
                                    launch_retry_s=0)
        self.backend = assemble(self.cfg, [build(self.cfg, endpoint=self.endpoint)])
        self.store = JobStore(list(self.backend.compute), self.cfg.jobs_dir, poll_s=0.01, project="proj",
                              workspace=self.ws)
        self.http = TestClient(create_app(self.cfg, self.store, self.backend))
        self.auth = {"Authorization": f"Bearer {AGENT_TOKEN}"}

    def get(self, path, **kw):
        return self.http.get(f"/api/v1/{path}", headers=self.auth, **kw)

    def post(self, path, **kw):
        return self.http.post(f"/api/v1/{path}", headers=self.auth, **kw)

    def run(self, job_id, resource="eaf-cpu", timeout_s=20.0):
        t0 = time.time()
        while time.time() - t0 < timeout_s:
            self.store.step()
            status = self.get(f"compute/status/{resource}/{job_id}").json()["status"]
            if status["state"] in FINAL:
                return status
            time.sleep(0.05)
        raise AssertionError(f"job {job_id} did not finish: {status}")

    def call(self, job_id):
        """How the (fake) apptainer was called for this job."""
        return json.loads((self.shared / "eaf-jobs" / job_id / "box" / "apptainer.json").read_text())


@pytest.fixture
def agent(tmp_path, monkeypatch):
    return AgentService(tmp_path, monkeypatch)


def job(d, **extra):
    return {"executable": "/bin/bash", "arguments": ["-c", "echo hi from $PWD; echo $SPACK_USER_CACHE_PATH; "
                                                           "echo cores $HEPEP_CORES $OMP_NUM_THREADS"],
            "directory": str(d), "attributes": {"duration": 60}, **extra}


def test_a_job_runs_contained_and_sees_only_what_is_bound(agent):
    d = agent.ws / "job1"
    d.mkdir()
    r = agent.post("compute/job/eaf-cpu", json=job(d))
    assert r.status_code == 200, r.text
    status = agent.run(r.json()["id"])
    assert status["state"] == "completed", status
    cores = os.cpu_count() and len(os.sched_getaffinity(0))
    assert (d / "stdout.txt").read_text() == f"hi from {d}\n{agent.cache}\ncores {cores} {cores}\n"
    call = agent.call(r.json()["id"])
    opts = [tuple(o) for o in call["opts"]]
    box = agent.shared / "eaf-jobs" / r.json()["id"] / "box"
    assert ("--containall",) in opts and ("--no-mount", "proc") in opts and ("--nv",) not in opts
    binds = [v for o, *v in opts if o == "--bind" for v in v]
    assert f"{agent.ws}:{agent.ws}" in binds and f"{box}:{box}" in binds and f"{box}/tmp:/tmp" in binds
    assert f"/usr:/usr:ro" in binds and f"{agent.cache}:{agent.cache}:ro" in binds
    assert not any(str(agent.other) in b or b.startswith(str(agent.shared) + ":") for b in binds)
    assert ("--home", str(box / "home")) in opts and ("--env", f"SPACK_USER_CACHE_PATH={agent.cache}") in opts
    assert call["image"] == str(agent.image) and call["cmd"] == ["bash", str(box / "job.sh")]
    # the control files stay outside what the container sees
    assert not (box / "job.pid").exists() and (box.parent / "job.pid").exists()


def test_a_gpu_job_gets_the_gpu_and_only_what_it_needs_for_it(agent, monkeypatch):
    """As checked on the EAF: --nv cannot work with --containall's minimal /dev there, and the MIG slice is found only
    through /proc/driver/nvidia, /proc/devices and NVIDIA_VISIBLE_DEVICES; still no home and no other /proc."""
    monkeypatch.setenv("NVIDIA_VISIBLE_DEVICES", "MIG-test")
    monkeypatch.delenv("CUDA_VISIBLE_DEVICES", raising=False)
    d = agent.ws / "g"
    d.mkdir()
    r = agent.post("compute/job/eaf-gpu-10gb", json={**job(d), "arguments": ["-c", "env | sort"]})
    assert agent.run(r.json()["id"], "eaf-gpu-10gb")["state"] == "completed"
    opts = [tuple(o) for o in agent.call(r.json()["id"])["opts"]]
    assert ("--nv",) in opts and ("--containall",) not in opts and ("--cleanenv",) in opts
    assert ("--no-mount", "proc,home,cwd,tmp,hostfs") in opts
    binds = [v for o, v in (o for o in opts if len(o) == 2) if o == "--bind"]
    assert "/proc/driver/nvidia:/proc/driver/nvidia:ro" in binds and "/proc/devices:/proc/devices:ro" in binds
    assert not [b for b in binds if b.startswith("/proc") and b.split(":")[0] not in ("/proc/driver/nvidia",
                                                                                       "/proc/devices")]
    seen = (d / "stdout.txt").read_text()
    assert "NVIDIA_VISIBLE_DEVICES=MIG-test" in seen and "CUDA_VISIBLE_DEVICES" not in seen   # unset: not passed


def test_only_the_agent_token_is_taken(agent):
    for token in (HUB_TOKEN, "wrong", ""):
        r = agent.http.get("/api/v1/account/projects", headers={"Authorization": f"Bearer {token}"})
        assert r.status_code == 401
    assert agent.get("account/projects").status_code == 200
    agent.token_file.chmod(0o640)
    r = agent.get("account/projects")
    assert r.status_code == 503 and "chmod 600" in r.json()["detail"]


def test_paths_outside_the_workspace_and_other_images_are_refused(agent):
    d = agent.ws / "j"
    d.mkdir()
    refused = [
        job(agent.other),                                                      # directory outside
        job(d, stdout_path=str(agent.other / "out.txt")),                      # output outside
        job(d, stdin_path=str(agent.ws / ".." / "mine" / "secret.txt")),       # out through ..
        {k: v for k, v in job(d).items() if k != "directory"},                 # no directory
        job(d, container={"image": "docker://busybox"}),                       # another image
        job(d, container={"image": "el9", "volume_mounts": [{"source": "/", "target": "/host"}]}),
    ]
    (agent.ws / "link").symlink_to(agent.other)
    refused.append(job(agent.ws / "link"))                                     # out through a link
    for spec in refused:
        r = agent.post("compute/job/eaf-cpu", json=spec)
        assert r.status_code == 400, (spec, r.text)
    assert agent.post("compute/job/eaf-cpu", json=job(d, container={"image": "el9"})).status_code == 200


def test_the_filesystem_calls_serve_the_workspace_only(agent):
    r = agent.get("filesystem/view/storage", params={"path": str(agent.other / "secret.txt")})
    assert r.status_code == 403
    (agent.ws / "a.txt").write_text("ok")
    tid = agent.get("filesystem/view/storage", params={"path": str(agent.ws / "a.txt")}).json()["task_id"]
    assert agent.get(f"task/{tid}").json()["result"]["output"]["content"] == "ok"
    r = agent.http.request("DELETE", "/api/v1/filesystem/rm/storage", headers=agent.auth,
                           params={"path": str(agent.ws)})
    assert r.status_code == 403                                                # never the workspace itself
    assert "Agent mode" in agent.http.get("/api/v1/facility").json()["description"]


def test_a_contained_job_can_be_cancelled(agent):
    d = agent.ws / "long"
    d.mkdir()
    jid = agent.post("compute/job/eaf-cpu", json={**job(d), "arguments": ["-c", "sleep 30"]}).json()["id"]
    t0 = time.time()
    while agent.get(f"compute/status/eaf-cpu/{jid}").json()["status"]["state"] != "active":
        agent.store.step()
        assert time.time() - t0 < 20
        time.sleep(0.05)
    assert agent.http.delete(f"/api/v1/compute/cancel/eaf-cpu/{jid}", headers=agent.auth).status_code == 204
    assert agent.run(jid)["state"] == "canceled"


def test_the_normal_mode_still_refuses_containers(tmp_path):
    from hependpoints.iri.jobs import SpecError, plan
    from hependpoints.iri.resources import ComputeResource
    with pytest.raises(SpecError, match="container is not supported"):
        plan(ComputeResource("x", None, ""), {"executable": "/bin/true", "container": {"image": "el9"}})


def test_containment_command_line():
    c = Containment("/img", apptainer="/a", rw=("/w",), ro=("/cvmfs",), env=(("K", "v"),), mount_proc=False)
    assert c.argv(["bash", "j.sh"], "/w/h", "/w/t") == [
        "/a", "exec", "--containall", "--no-mount", "proc", "--home", "/w/h", "--pwd", "/w/h", "--bind", "/w/t:/tmp",
        "--bind", "/w:/w", "--bind", "/cvmfs:/cvmfs:ro", "--env", "K=v", "/img", "bash", "j.sh"]
    assert Containment.from_dict(c.to_dict()) == c
    assert "--nv" in c.but(gpu=True).argv(["x"], "/h", "/t") and "--no-mount" not in c.but(mount_proc=True).argv(
        ["x"], "/h", "/t")


def test_prepare_makes_workspace_token_image_and_cache(tmp_path, monkeypatch):
    from hependpoints.iri.agent import prepare
    app = tmp_path / "apptainer"
    app.write_text(FAKE_APPTAINER.format(python=sys.executable))
    app.chmod(0o755)
    ws, tf, img, cache = tmp_path / "ws", tmp_path / "t" / "token", tmp_path / "img" / "el9", tmp_path / "cache"
    for k, v in (("HEPEP_CONTAIN_APPTAINER", app), ("HEPEP_CONTAIN_IMAGE", img),
                 ("HEPEP_CONTAIN_IMAGE_SOURCE", "docker://example/el9:1"), ("HEPEP_CONTAIN_SPACK_CACHE", cache),
                 ("HEPEP_CONTAIN_SPACK_WARMUP", 'mkdir -p "$SPACK_USER_CACHE_PATH/cache/providers"')):
        monkeypatch.setenv(k, str(v))
    cfg = Settings(agent=True, agent_workspace=ws, agent_token_file=tf)
    assert prepare(cfg) == 0
    assert stat.S_IMODE(ws.stat().st_mode) == 0o700 and stat.S_IMODE(tf.stat().st_mode) == 0o600
    token = tf.read_text()
    assert len(token.strip()) >= 32
    assert (img / "built-from").read_text() == "docker://example/el9:1" and (cache / "cache" / "providers").is_dir()
    assert not (img.parent / ".apptainer-tmp").exists()
    assert prepare(cfg) == 0 and tf.read_text() == token                     # a second run keeps the token

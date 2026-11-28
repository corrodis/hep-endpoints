#!/usr/bin/env python3
"""Run one job through the IRI service with the AmSC toolkit (amscrot), the way an AmSC user would at a DOE
facility, then try the file calls. Needs the toolkit (not a dependency of hep-endpoints):

    uv pip install amsc-iri amsc-iri-v2 "amscrot-py @ git+https://github.com/doe-iri/iri-facility-api-toolkit"

    IRI_TOKEN   the bearer token: the content of the service's token file, which it names at start (read from the
                environment, never printed)
    IRI_BASE    the service without the version (default http://127.0.0.1:8460); the toolkit finds the version

    python3 amsc_toolkit_job.py <a new directory under the service's storage roots> [resource]

The toolkit keeps its credentials and a cache in ~/.amscrot; this script points HOME at <directory>/.amsc-home
instead, so nothing is written to the home directory. Compress and extract go through the generated v2 client
directly: the toolkit's own compress/extract drop the source path (a toolkit bug, 2026-11-27).
"""
import os
import sys
import time
from pathlib import Path


def plain(x):
    """An enum's value, lower case (the toolkit hands back enums)."""
    return str(getattr(x, "value", x)).lower()


def step(text):
    print(f"{time.strftime('%T')} {text}", flush=True)


def main():
    if len(sys.argv) < 2 or "IRI_TOKEN" not in os.environ:
        sys.exit(__doc__)
    work, resource = Path(sys.argv[1]).resolve(), (sys.argv[2] if len(sys.argv) > 2 else "eaf-cpu")
    base = os.environ.get("IRI_BASE", "http://127.0.0.1:8460").rstrip("/")
    home = work / ".amsc-home"
    (home / ".amscrot").mkdir(parents=True, exist_ok=True)
    creds = home / ".amscrot" / "credentials.yml"
    creds.write_text(f"fnal:\n  client_type: AMSC_IRI\n  api_key: {os.environ['IRI_TOKEN']}\n  api_endpoint: {base}\n")
    creds.chmod(0o600)
    os.environ["HOME"] = str(home)                       # before the toolkit is imported
    os.chdir(work)                                       # its sessions are kept under the working directory

    from amscrot.client.client import Client
    from amscrot.client.job import Job, JobServiceType, JobSpec, JobType

    client = Client(create_service_clients=True)
    svc = client.get_service_client("fnal")
    step(f"toolkit speaks IRI v{svc.api_version} to {base}")
    found = svc.discover()
    for item in found.by_type("compute"):
        step(f"compute {item.data['id']:14} {plain(item.data.get('current_status'))}")
    fs = svc.filesystem
    storage = next(i.data["id"] for i in found.by_type("storage"))     # the service's storage resource
    job_dir = work / "job"
    fs.mkdir(storage, str(job_dir))
    job = Job(name="hello", type=JobType.COMPUTE, resource_id=resource, service_type=JobServiceType.BATCH,
              service_client=svc,
              job_spec=JobSpec(executable="/bin/bash",
                               arguments=["-c", "echo hello from $(hostname), $(nproc) cores, in $PWD"],
                               attributes={"directory": str(job_dir), "stdout_path": str(job_dir / "out.log"),
                                           "stderr_path": str(job_dir / "err.log"), "duration": 600}))
    session = client.create_session(f"check-{int(time.time())}")
    session.add_job(job)
    session.plan()
    session.apply()
    step(f"job submitted to {resource}; waiting (a server may have to start first, 1-3 min)")
    status = session.wait(timeout=1800, interval=10)["hello"]
    step(f"job {plain(status.state)}" + (f": {status.message}" if status.message else ""))
    out = session.fetch_output_files(jobs=[job])["hello"]["stdout"]
    step("stdout: " + open(out).read().strip())

    local = work / "upload-me.txt"
    local.write_text("uploaded through the toolkit\n")
    fs.upload(storage, local_path=str(local), remote_path=str(job_dir / "in.txt"))
    names = sorted(e["name"] for e in type(fs)._parse_ls_entries(fs.ls(storage, str(job_dir))))
    step(f"ls job: {names}")
    step(f"checksum in.txt: {fs.checksum(storage, str(job_dir / 'in.txt'))}")
    fs.cp(storage, str(job_dir / "in.txt"), str(job_dir / "copy.txt"))
    fs.mv(storage, str(job_dir / "copy.txt"), str(job_dir / "moved.txt"))
    fs.symlink(storage, str(job_dir / "link"), str(job_dir / "moved.txt"))
    step(f"cp, mv, symlink: link -> {os.readlink(job_dir / 'link')}")

    import amsc_iri_v2 as v2
    api = v2.ApiClient(v2.Configuration(host=base, access_token=os.environ["IRI_TOKEN"]))
    files, tasks = v2.FilesystemApi(api), v2.TaskApi(api)

    def done(answer):
        while True:
            t = tasks.get_task(answer.task_id)
            if str(getattr(t.status, "value", t.status)) in ("completed", "failed", "canceled"):
                return str(getattr(t.status, "value", t.status))
            time.sleep(0.5)
    t = done(files.compress(storage, v2.PostCompressRequest(path=str(job_dir),
                                                                 target_path=str(work / "job.tar.gz"))))
    step(f"compress: {t}")
    t = done(files.extract(storage, v2.PostExtractRequest(path=str(work / "job.tar.gz"),
                                                               target_path=str(work / "unpacked"))))
    step(f"extract: {t}; unpacked: {sorted(p.name for p in (work / 'unpacked' / 'job').iterdir())}")
    fs.rm(storage, str(work / "unpacked"))
    step(f"rm of the unpacked directory: {'gone' if not (work / 'unpacked').exists() else 'STILL THERE'}")
    return 0 if plain(status.state) == "completed" else 1


if __name__ == "__main__":
    raise SystemExit(main())

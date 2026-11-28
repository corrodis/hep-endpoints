#!/usr/bin/env python3
"""Run one small job through the IRI service (hepep-iri) and print what it wrote.

    IRI_TOKEN   the bearer token: the content of the service's token file, which it names at start (read from the
                environment, never printed)
    IRI_URL     the service (default http://127.0.0.1:8460/api/v1)

    python3 iri_hello_job.py <directory under the service's storage roots> [resource] [--sleep S] [--cancel-after N]
                             [--script FILE]

The resource is one the service lists, e.g. eaf-cpu (default), eaf-gpu-10gb or local-cpu; the files go to the
storage resource it lists. --sleep makes the job
sleep S seconds before it ends; --cancel-after cancels it N seconds after it became active; --script runs that local
file instead of the built-in script. While the service is
unreachable (restarted), the script waits for it, for up to five minutes.

Only the standard library is used, so that the calls are easy to read: this is what any IRI client does.
"""
import argparse
import json
import os
import sys
import time
import urllib.error
import urllib.parse
import urllib.request
import uuid

URL = os.environ.get("IRI_URL", "http://127.0.0.1:8460/api/v1").rstrip("/")
SCRIPT = """\
echo "host: $(hostname), cores: $(nproc), started: $(date +%T)"
echo "in: $(pwd)"; df -h . | tail -1
command -v nvidia-smi >/dev/null && nvidia-smi -L
python3 -c 'import json, platform; print(json.dumps({"python": platform.python_version(), "answer": 6 * 7}))' > results.json
"""


def call(method, path, body=None, params=None, upload=None, patience_s=300):
    """One request; waits while the service cannot be reached (it may be restarting)."""
    t0 = time.time()
    while True:
        try:
            return _call(method, path, body, params, upload)
        except urllib.error.URLError as e:
            if isinstance(e, urllib.error.HTTPError) or time.time() - t0 > patience_s:
                raise
            print(f"  (service unreachable: {e.reason}; waiting)", flush=True)
            time.sleep(5)


def _call(method, path, body=None, params=None, upload=None):
    url = f"{URL}/{path}" + ("?" + urllib.parse.urlencode(params) if params else "")
    headers = {"Authorization": "Bearer " + os.environ["IRI_TOKEN"], "Accept": "application/json"}
    data = None
    if upload is not None:                          # multipart/form-data with one part, "file"
        mark = uuid.uuid4().hex
        data = (f'--{mark}\r\nContent-Disposition: form-data; name="file"; filename="f"\r\n'
                f"Content-Type: application/octet-stream\r\n\r\n").encode() + upload + f"\r\n--{mark}--\r\n".encode()
        headers["Content-Type"] = f"multipart/form-data; boundary={mark}"
    elif body is not None:
        data, headers["Content-Type"] = json.dumps(body).encode(), "application/json"
    try:
        with urllib.request.urlopen(urllib.request.Request(url, data=data, headers=headers, method=method)) as r:
            text = r.read()
            return json.loads(text) if text else None
    except urllib.error.HTTPError as e:
        sys.exit(f"{method} {path}: HTTP {e.code}: {e.read().decode(errors='replace')}")


def output(answer):
    """A filesystem call answers with a task; its result holds the output."""
    while True:
        task = call("GET", f"task/{answer['task_id']}")
        if task["status"] in ("completed", "failed", "canceled"):
            if task["status"] != "completed":
                sys.exit(f"task {task['status']}: {task['result']}")
            return task["result"]["output"]
        time.sleep(1)


def main():
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("directory")
    ap.add_argument("resource", nargs="?", default="eaf-cpu")
    ap.add_argument("--sleep", type=int, default=0)
    ap.add_argument("--cancel-after", type=float, default=None)
    ap.add_argument("--script", default=None, help="a local file to run instead of the built-in script")
    a = ap.parse_args()
    if "IRI_TOKEN" not in os.environ:
        sys.exit("set IRI_TOKEN")
    where, resource = os.path.abspath(a.directory), a.resource
    storage = None
    for r in call("GET", "status/resources"):
        print(f"resource {r['id']:12} {r['resource_type']:8} {r['current_status']}")
        storage = storage or (r["id"] if r["resource_type"].endswith("storage") else None)   # the files go there
    output(call("POST", f"filesystem/mkdir/{storage}", body={"path": where, "parent": True}))
    body = open(a.script).read() if a.script else SCRIPT
    output(call("POST", f"filesystem/upload/{storage}", params={"path": f"{where}/run.sh"}, upload=(body + (f"sleep {a.sleep}\n" if a.sleep else "") + "echo ended: $(date +%T)\n").encode()))
    job = call("POST", f"compute/job/{resource}", body={
        "name": "hello", "executable": "/bin/bash", "arguments": ["run.sh"], "directory": where,
        "stdout_path": f"{where}/stdout.txt", "stderr_path": f"{where}/stderr.txt",
        "resources": {"node_count": 1}, "attributes": {"duration": 600}})
    print("job", job["id"], flush=True)
    last, active_at, cancelled, said = None, None, False, time.time()
    while True:
        status = call("GET", f"compute/status/{resource}/{job['id']}")["status"]
        now = (status["state"], status["message"])
        if now != last:
            print(f"  {time.strftime('%T')} {status['state']}" + (f": {status['message']}" if status["message"] else ""),
                  flush=True)
            last, since, said = now, time.time(), time.time()
        elif time.time() - said >= 60:                  # nothing new: say so once a minute
            print(f"  {time.strftime('%T')} still {status['state']} ({(time.time() - since) / 60:.0f} min)", flush=True)
            said = time.time()
        if status["state"] == "active" and active_at is None:
            active_at = time.time()
        if a.cancel_after is not None and active_at and not cancelled and time.time() - active_at > a.cancel_after:
            call("DELETE", f"compute/cancel/{resource}/{job['id']}")
            print(f"  {time.strftime('%T')} cancel sent", flush=True)
            cancelled = True
        if status["state"] in ("completed", "failed", "canceled"):
            break
        time.sleep(3)
    for name in ("stdout.txt", "stderr.txt", "results.json"):
        print(f"--- {name}")
        answer = call("GET", f"filesystem/view/{storage}", params={"path": f"{where}/{name}"})
        task = call("GET", f"task/{answer['task_id']}")
        print(task["result"]["output"]["content"].rstrip() if task["status"] == "completed" else "(none)")
    print("exit code:", status.get("exit_code"))
    return 0 if status["state"] == "completed" else 1


if __name__ == "__main__":
    raise SystemExit(main())

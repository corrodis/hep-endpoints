#!/usr/bin/env python3
"""Run one small job through the IRI service (hepep-iri) and print what it wrote.

    IRI_TOKEN   the bearer token: the EAF hub token (read from the environment, never printed)
    IRI_URL     the service (default http://127.0.0.1:8460/api/v1)

    python3 iri_hello_job.py <directory under the service's storage roots> [resource]

The resource is one of eaf-cpu (default), eaf-gpu, eaf-gpu-10gb, eaf-gpu-20gb, eaf-gpu-40gb.

Only the standard library is used, so that the calls are easy to read: this is what any IRI client does.
"""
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
echo "host: $(hostname), cores: $(nproc)"
command -v nvidia-smi >/dev/null && nvidia-smi -L
python3 -c 'import json, platform; print(json.dumps({"python": platform.python_version(), "answer": 6 * 7}))' > results.json
"""


def call(method, path, body=None, params=None, upload=None):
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
    if len(sys.argv) < 2 or "IRI_TOKEN" not in os.environ:
        sys.exit(__doc__)
    where, resource = os.path.abspath(sys.argv[1]), (sys.argv[2] if len(sys.argv) > 2 else "eaf-cpu")
    for r in call("GET", "status/resources"):
        print(f"resource {r['id']:12} {r['resource_type']:8} {r['current_status']}")
    output(call("POST", "filesystem/mkdir/eaf-storage", body={"path": where, "parent": True}))
    output(call("POST", "filesystem/upload/eaf-storage", params={"path": f"{where}/run.sh"}, upload=SCRIPT.encode()))
    job = call("POST", f"compute/job/{resource}", body={
        "name": "hello", "executable": "/bin/bash", "arguments": ["run.sh"], "directory": where,
        "stdout_path": f"{where}/stdout.txt", "stderr_path": f"{where}/stderr.txt",
        "resources": {"node_count": 1}, "attributes": {"duration": 600}})
    print("job", job["id"])
    last = None
    while True:
        status = call("GET", f"compute/status/{resource}/{job['id']}")["status"]
        now = (status["state"], status["message"])
        if now != last:
            print(f"  {status['state']}" + (f": {status['message']}" if status["message"] else ""))
            last = now
        if status["state"] in ("completed", "failed", "canceled"):
            break
        time.sleep(3)
    for name in ("stdout.txt", "stderr.txt", "results.json"):
        print(f"--- {name}")
        print(output(call("GET", "filesystem/view/eaf-storage", params={"path": f"{where}/{name}"}))["content"].rstrip())
    return 0 if status["state"] == "completed" else 1


if __name__ == "__main__":
    raise SystemExit(main())

"""A fake Slurm cluster for the IRI Slurm backend tests: stand-ins for sbatch, squeue, sacct and scancel, run as real
commands on PATH (``fakeslurm.py <command> args...``). State lives in $FAKESLURM_DIR/state.json. Only what the
endpoint relies on is modelled; the test runs a submitted job itself, as a compute node would."""
import json
import os
import re
import sys
from pathlib import Path

STATE = Path(os.environ.get("FAKESLURM_DIR", ".")) / "state.json"


def load():
    return json.loads(STATE.read_text()) if STATE.exists() else {"jobs": {}}


def save(data):
    STATE.write_text(json.dumps(data))


def jobid(args):
    return args[args.index("-j") + 1] if "-j" in args else args[-1]


def main():
    cmd, args = sys.argv[1], sys.argv[2:]
    data = load()
    if cmd == "sbatch":
        script = Path(args[-1]).resolve()
        text = script.read_text()
        out = re.search(r"^#SBATCH -o (\S+)", text, re.M)
        jid = str(100 + len(data["jobs"]) + 1)
        data["jobs"][jid] = {"script": str(script), "out": out.group(1) if out else "", "state": "PENDING",
                             "code": "0:0", "argv": args, "header": [l for l in text.splitlines() if l.startswith("#SBATCH")]}
        save(data)
        print(jid)
    elif cmd == "squeue":
        job = data["jobs"].get(jobid(args))
        if job and job["state"] in ("PENDING", "RUNNING"):
            print(f"{job['state']}|None")
    elif cmd == "sacct":
        job = data["jobs"].get(jobid(args))
        if job:
            print(f"{job['state']}|{job['code']}")
    elif cmd == "scancel":
        job = data["jobs"].get(args[-1])
        if job and job["state"] in ("PENDING", "RUNNING"):
            job["state"] = "CANCELLED by 1000"
            save(data)
    else:
        sys.exit(f"fakeslurm: unknown command {cmd}")


if __name__ == "__main__":
    main()

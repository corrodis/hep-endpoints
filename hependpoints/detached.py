"""A job started detached from the shell that starts it, with its state in files in its directory: the shared part of
the EAF endpoint (which types the line into a server terminal) and the local endpoint (which runs it itself).

    <dir>/job.pid     the pid of the job's process group leader (for cancel)
    <dir>/job.done    exit=<code>, written whole (a temporary file renamed), so a reader never sees half of it
    <dir>/job.alive   a heartbeat, the time once a minute
    <dir>/timedout    the watchdog ended the job at its wall time
    <dir>/cancelled   written by a cancel before it reads the pid; the job checks it right after writing its pid,
                      so a cancel that comes before the job has started stops it there
    <dir>/job.log     what the job wrote to stdout and stderr
"""
from __future__ import annotations

import shlex
from pathlib import Path
from typing import Optional

FILES = ("job.sh", "job.log", "job.pid", "job.done", "timedout", "job.alive", "cancelled")


def line(d: Path, wall_s: int, run: Optional[str] = None) -> str:
    """The shell line that starts `run` (default: bash <d>/job.sh) detached: one process group (setsid), its leader's
    pid in job.pid, a watchdog for the wall time, a heartbeat, and the exit code in job.done (143 on TERM)."""
    q = {k: shlex.quote(str(d / k)) for k in FILES}
    run = run or f"bash {q['job.sh']}"

    def done(rc):
        return f"echo exit={rc} > {q['job.done']}.tmp && mv {q['job.done']}.tmp {q['job.done']}"
    inner = (f"trap {shlex.quote(done(143) + '; exit 143')} TERM; echo $$ > {q['job.pid']}; "
             f"[ -e {q['cancelled']} ] && {{ {done(143)}; exit 143; }}; "
             f"( sleep {int(wall_s)}; echo 1 > {q['timedout']}; kill -TERM -- -$$ ) & w=$!; "
             f"( while :; do date +%s > {q['job.alive']}; sleep 60; done ) & hb=$!; "
             f"{run}; rc=$?; kill $w $hb 2>/dev/null; {done('$rc')}")
    return f"setsid nohup bash -c {shlex.quote(inner)} > {q['job.log']} 2>&1 < /dev/null &"


def exit_code(d: Path) -> Optional[int]:
    """The code in job.done, or None while there is none (no file yet, or not yet written)."""
    try:
        code = (Path(d) / "job.done").read_text().strip().split("=")[-1]
    except OSError:
        return None
    return int(code) if code.isdigit() else None

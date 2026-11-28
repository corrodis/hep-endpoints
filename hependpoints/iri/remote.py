"""A job on a resource that does not see the service's files (shared_fs False: the grid).

An IRI job names a directory on the service's storage, and its paths (stdout, stderr, scripts) lie in it. Where the
job cannot see that directory, the service carries it there and back:

  at launch    the directory is packed (at most the resource's stage_limit_mb), put where the job can fetch it
               (the endpoint's ``stage_file``), and the job unpacks it into a work directory of its own
  in the job   the command runs in that work directory; every path of the description is taken relative to it
  at the end   the work directory is packed into the job's output; when the job is final the service unpacks it
               over the original directory, so the client finds its results where it expects them

Files appear in the directory only when the job has ended, not while it runs. Large data should not travel this
way: a job writes it to storage it can reach (dCache), and the directory carries scripts, configuration and logs.
"""
from __future__ import annotations

import hashlib
import os
import shlex
import tarfile
import tempfile
from pathlib import Path

from .. import EndpointError

WORK = "W"                                  # the shell variable of the job's work directory


def pack(directory: str, tar_path: Path, limit_mb: float) -> tuple:
    """Pack `directory` into `tar_path` (sorted, links as links); (sha256, size). Refused above `limit_mb`."""
    top = Path(directory)
    total = 0
    for d, _dirs, names in os.walk(top):
        for n in names:
            p = Path(d) / n
            if not p.is_symlink():
                total += p.stat().st_size
        if total > limit_mb * 1024 * 1024:
            raise EndpointError(f"the job directory {directory} is larger than {limit_mb:g} MB, the most that is "
                                "carried to a job that does not see it; keep large data on storage the job reaches")
    with tarfile.open(tar_path, "w") as tar:
        for p in sorted(top.rglob("*")):
            tar.add(p, arcname=str(p.relative_to(top)), recursive=False)
    data = tar_path.read_bytes()
    return hashlib.sha256(data).hexdigest(), len(data)


def wrap(endpoint, staged: str, script: str, data_out: str = "") -> str:
    """The job text for the endpoint: fetch and unpack the directory, run `script` (written against $W), pack the
    work directory into the job's output. `data_out`, if given, is a directory on storage the job can write to
    directly, for large results: the job finds it in $<PREFIX>_DATA_OUT, and makes it before its first write."""
    job_dir, out = f"${endpoint.env.job_dir_var}", f"${endpoint.env.out_var}"
    data = f"export {endpoint.env.var_prefix}_DATA_OUT={shlex.quote(data_out)}\n" if data_out else ""
    return (data + f'{WORK}="{job_dir}/work"; mkdir -p "${WORK}" || exit 96\n'
            f'{endpoint.copy_command} {shlex.quote(staged)} "{job_dir}/in.tar" && tar -C "${WORK}" -xf '
            f'"{job_dir}/in.tar" || {{ echo "the job directory could not be fetched"; exit 96; }}\n'
            f"(\n{script})\nrc=$?\n"
            f'tar -C "${WORK}" -cf "{out}/work.tar" . || rc=97\n'
            "exit $rc\n")


def bring_back(endpoint, handle: str, directory: str, log_to: Path) -> None:
    """Unpack the ended job's work directory over `directory`, and keep the job's own log at `log_to`."""
    with tempfile.TemporaryDirectory(dir=str(log_to.parent)) as tmp:
        endpoint.fetch(handle, Path(tmp))
        got = Path(tmp) / handle
        work = got / "out" / "work.tar"
        if work.exists():
            with tarfile.open(work) as tar:
                tar.extractall(directory, filter="data")
        for name in ("job.log", "slurm.out"):       # the job's own log, as the endpoint names it
            if (got / name).exists():
                log_to.write_bytes((got / name).read_bytes())
                break

"""The local backend: the IRI resource in front of the machine the service runs on (hependpoints.local).

  local-cpu      jobs on this machine, within its budget (HEPEP_LOCAL_*: by default two jobs, two cores and half the
                 memory between them, a day at most); meant for small jobs next to the user's interactive work

Without HEPEP_IRI_ROOTS the filesystem calls serve the local job directory. In agent mode every job runs contained
(hependpoints.apptainer.Containment), with a /proc of its own, which a host allows.
"""
from __future__ import annotations

from pathlib import Path

from ..local import LocalEndpoint
from .agent import containment
from .config import Settings
from .resources import Backend, ComputeResource

GROUP = "local"


def build(cfg: Settings, endpoint: LocalEndpoint = None) -> Backend:
    ep = endpoint or LocalEndpoint(state_dir=cfg.state / "local")
    Path(ep.workdir).mkdir(parents=True, exist_ok=True)
    compute = (ComputeResource(
        "local-cpu", ep, f"The machine this service runs on, shared with interactive users: up to {ep.max_jobs} jobs "
        f"with {ep.cores} cores and {ep.mem_gb:g} GB between them, at most {ep.max_minutes / 60:g} h each; for small "
        "jobs. A job is pinned to the cores it asks for (default 1).", group=GROUP, alive=lambda: True,
        contain=containment(cfg, mount_proc=True) if cfg.agent else None),)     # a host allows a /proc of its own
    return Backend(compute=compute, roots=(Path(ep.workdir),))

"""The local backend: the IRI resource in front of the machine the service runs on (hependpoints.local).

  local-cpu      jobs on this machine, within its budget (HEPEP_LOCAL_*: by default two jobs, two cores and half the
                 memory between them, a day at most); meant for small jobs next to the user's interactive work
  local-storage  the directories the filesystem calls serve (HEPEP_IRI_ROOTS, default the local job directory)

There is no hub token here, so the bearer token is a file of the service's own: HEPEP_IRI_TOKEN_FILE (default
<state root>/iri/token), written with a random token at the first start. In agent mode it is the agent token, and
every job runs contained (hependpoints.apptainer.Containment), with a /proc of its own, which a host allows.
"""
from __future__ import annotations

from pathlib import Path

from .. import site
from ..local import LocalEndpoint
from .agent import containment, ready_check, token_file_check
from .config import Settings
from .resources import Backend, ComputeResource, StorageResource

GROUP = "local"


def build(cfg: Settings, endpoint: LocalEndpoint = None) -> Backend:
    ep = endpoint or LocalEndpoint(state_dir=cfg.state / "local")
    Path(ep.workdir).mkdir(parents=True, exist_ok=True)
    roots = cfg.roots or (Path(ep.workdir),)
    compute = (ComputeResource(
        "local-cpu", ep, f"The machine this service runs on, shared with interactive users: up to {ep.max_jobs} jobs "
        f"with {ep.cores} cores and {ep.mem_gb:g} GB between them, at most {ep.max_minutes / 60:g} h each; for small "
        "jobs. A job is pinned to the cores it asks for (default 1).", group=GROUP),)
    storage = StorageResource("local-storage", tuple(roots), "Directories on the machine this service runs on",
                              group=GROUP)
    if cfg.agent:
        contain = containment(cfg, mount_proc=True)
        return Backend(compute=compute, storage=storage, check_token=token_file_check(cfg.agent_token_file),
                       alive=lambda: True, contain=contain,
                       notes={"token_hint": "Send the agent token (the one in HEPEP_IRI_AGENT_TOKEN_FILE) as the "
                                            "bearer token.", "startup_check": ready_check(cfg, contain),
                              "mode": "agent"})
    token_file = Path(site.setting("HEPEP_IRI_TOKEN_FILE") or cfg.state / "token")
    return Backend(compute=compute, storage=storage, check_token=token_file_check(token_file, create=True),
                   alive=lambda: True,
                   notes={"token_hint": f"Send the token in {token_file} as the bearer token."})

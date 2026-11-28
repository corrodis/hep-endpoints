"""The EAF backend: the IRI resources in front of the user's EAF server (hependpoints.eaf).

  eaf-cpu        a CPU server
  eaf-gpu        a GPU slice, in the order of the slices setting (HEPEP_EAF_SLICES)
  eaf-gpu-10gb   exactly a 1g.10gb slice; eaf-gpu-20gb, eaf-gpu-40gb likewise

The directories the filesystem calls serve (HEPEP_IRI_ROOTS, default the EAF job directory) must lie on storage the
EAF servers mount at the same path (HEPEP_EAF_SHARED_PREFIX).

Jobs run in a named server of their own (HEPEP_EAF_SERVER_NAME, default "hepep"; "-" for the user's default server),
so the server the user works in is never in the way. A job whose server cannot be had now (no free slice, a server
in the way) waits as queued with the reason, for up to an hour (HEPEP_EAF_LAUNCH_WAIT_S), then fails.

The hub token in HEPEP_EAF_TOKEN_FILE is what the endpoint uses for its own hub calls; clients never send it (the
service's bearer token is its own, see hependpoints.iri.auth). The endpoint
runs with idle_stop="inline": the service's job loop stops the server it started once it falls idle. Its job records
are kept apart from other users of the EAF endpoint, in <state root>/iri/eaf.

In agent mode (hepep-iri --agent) every job runs contained (hependpoints.apptainer.Containment): it sees the agent
workspace, /cvmfs and a Spack cache, read-only, and nothing else of the user's; the bearer token is the agent token
(HEPEP_IRI_AGENT_TOKEN_FILE), and the hub token stays with the service. The container is started without /proc: an
EAF server refuses to mount a new one, and binding its own would expose the environments of the user's processes.

  HEPEP_CONTAIN_IMAGE           the image the jobs run in (an unpacked directory: SIF files cannot be mounted there)
  HEPEP_CONTAIN_APPTAINER       apptainer (default: OSG's build on /cvmfs)
  HEPEP_CONTAIN_RO              read-only binds, ':'-separated (default /cvmfs)
  HEPEP_CONTAIN_SPACK_CACHE     a prepared Spack cache, bound read-only as SPACK_USER_CACHE_PATH (optional)
"""
from __future__ import annotations

import sys
import time
import urllib.request
from pathlib import Path
from typing import Callable

from .. import EndpointError, site
from ..eaf import EAFEndpoint
from .agent import containment
from .config import Settings
from .resources import Backend, ComputeResource

GROUP = "eaf"
SERVER_NAME = "hepep"
LAUNCH_WAIT_S = 3600.0          # a job whose server cannot be had waits as queued this long, then fails


def alive_check(hub: str, ttl_s: float = 60.0) -> Callable[[], bool]:
    """True when the hub answers its open version call; asked at most once a minute."""
    last = {"at": 0.0, "up": False}

    def alive() -> bool:
        if time.time() - last["at"] > ttl_s:
            try:
                with urllib.request.urlopen(hub.rstrip("/") + "/hub/api/", timeout=10) as r:
                    last["up"] = r.status == 200
            except OSError:
                last["up"] = False
            last["at"] = time.time()
        return last["up"]
    return alive


def build(cfg: Settings, endpoint: EAFEndpoint = None) -> Backend:
    ep = endpoint or EAFEndpoint(state_dir=cfg.state / "eaf", idle_stop="inline",
                                 server_name=site.setting("HEPEP_EAF_SERVER_NAME", SERVER_NAME),
                                 launch_wait_s=site.number("HEPEP_EAF_LAUNCH_WAIT_S", LAUNCH_WAIT_S))
    if ep.idle_stop != "inline":                    # the service's loop ticks; no detached watcher
        ep.idle_stop = "inline"
        ep._stop_pending = ep._owned_file.exists()
    roots = cfg.roots or (Path(ep.workdir),)
    for r in roots:
        if not str(r).startswith(ep.shared_prefix):
            print(f"hepep-iri: warning: {r} is not under {ep.shared_prefix}, which the EAF servers mount; jobs will "
                  "not see files there", file=sys.stderr)
    Path(ep.workdir).mkdir(parents=True, exist_ok=True)

    contain = containment(cfg, mount_proc=False) if cfg.agent else None
    hub_url = getattr(ep.hub, "hub", "")
    alive = alive_check(hub_url) if hub_url else None
    also = {"alive": alive, "contain": contain}

    compute = (
        ComputeResource("eaf-cpu", ep, "A CPU server of the Elastic Analysis Facility (8 cores when tested); one job at a time.", group=GROUP, **also),
        ComputeResource("eaf-gpu", ep, "A GPU slice (A100 MIG) of the Elastic Analysis Facility, in the configured "
                        f"order ({', '.join(ep.slices)}); the server has few CPU cores (2 when tested); one job at a time.", gpu=True, group=GROUP, **also),
        *(ComputeResource(f"eaf-gpu-{gb}gb", ep, f"A {gb} GB GPU slice (A100 MIG, {sl}) of the Elastic Analysis "
                          "Facility; the server has few CPU cores (2 when tested); one job at a time.", gpu=True, gpu_type=sl, group=GROUP, **also)
          for sl, gb in (("1g.10gb", 10), ("2g.20gb", 20), ("4g.40gb", 40))),
    )
    return Backend(compute=compute, roots=tuple(roots), startup_check=ep.hub._token)

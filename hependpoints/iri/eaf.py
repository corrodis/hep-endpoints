"""The EAF backend: the IRI resources in front of the user's EAF server (hependpoints.eaf).

  eaf-cpu        a CPU server
  eaf-gpu        a GPU slice, in the order of the slices setting (HEPEP_EAF_SLICES)
  eaf-gpu-10gb   exactly a 1g.10gb slice; eaf-gpu-20gb, eaf-gpu-40gb likewise
  eaf-storage    the directories the filesystem calls serve (HEPEP_IRI_ROOTS, default the EAF job directory); they
                 must lie on storage the EAF servers mount at the same path (HEPEP_EAF_SHARED_PREFIX)

Jobs run in a named server of their own (HEPEP_EAF_SERVER_NAME, default "hepep"; "-" for the user's default server),
so the server the user works in is never in the way. A job whose server cannot be had now (no free slice, a server
in the way) waits as queued with the reason, for up to an hour (HEPEP_EAF_LAUNCH_WAIT_S), then fails.

The bearer token of a request must be the hub token in HEPEP_EAF_TOKEN_FILE, the one the endpoint uses for its own
hub calls; so the service holds no secret of its own, and the file must be readable by the user only. The endpoint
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

import hmac
import os
import sys
import time
import urllib.request
from pathlib import Path
from typing import Callable

from .. import EndpointError, site
from ..apptainer import DEFAULT_APPTAINER, Containment
from ..eaf import EAFEndpoint
from .config import Settings
from .resources import Backend, ComputeResource, StorageResource, Unavailable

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


def containment(cfg: Settings) -> Containment:
    """The agent jobs' container: the workspace read-write, /cvmfs and the Spack cache read-only, no /proc."""
    image = site.setting("HEPEP_CONTAIN_IMAGE")
    if not image:
        raise site.SiteConfigError("agent mode needs HEPEP_CONTAIN_IMAGE, the image agent jobs run in (prepare it "
                                   "with: hepep-iri prepare)")
    ro = [p for p in (site.setting("HEPEP_CONTAIN_RO", "/cvmfs") or "").split(":") if p.strip()]
    env = []
    cache = site.setting("HEPEP_CONTAIN_SPACK_CACHE")
    if cache:
        ro.append(cache)
        env.append(("SPACK_USER_CACHE_PATH", cache))
    return Containment(image=image, apptainer=site.setting("HEPEP_CONTAIN_APPTAINER", DEFAULT_APPTAINER),
                       rw=(str(cfg.agent_workspace),), ro=tuple(ro), env=tuple(env), mount_proc=False)


def agent_token_check(token_file: Path) -> Callable[[str], bool]:
    def check(token: str) -> bool:
        try:
            if os.stat(token_file).st_mode & 0o077:
                raise Unavailable(f"{token_file} is readable by others; chmod 600 it")
            real = token_file.read_text().strip()
        except OSError as e:
            raise Unavailable(f"the agent token file {token_file}: {e.strerror}") from None
        return bool(real) and hmac.compare_digest(token.encode(), real.encode())
    return check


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

    def check_token(token: str) -> bool:
        try:
            real = ep.hub._token()
        except EndpointError as e:
            raise Unavailable(str(e)) from None
        return hmac.compare_digest(token.encode(), real.encode())

    contain = containment(cfg) if cfg.agent else None

    compute = (
        ComputeResource("eaf-cpu", ep, "A CPU server of the Elastic Analysis Facility (8 cores when tested); one job at a time.", group=GROUP),
        ComputeResource("eaf-gpu", ep, "A GPU slice (A100 MIG) of the Elastic Analysis Facility, in the configured "
                        f"order ({', '.join(ep.slices)}); the server has few CPU cores (2 when tested); one job at a time.", gpu=True, group=GROUP),
        *(ComputeResource(f"eaf-gpu-{gb}gb", ep, f"A {gb} GB GPU slice (A100 MIG, {sl}) of the Elastic Analysis "
                          "Facility; the server has few CPU cores (2 when tested); one job at a time.", gpu=True, gpu_type=sl, group=GROUP)
          for sl, gb in (("1g.10gb", 10), ("2g.20gb", 20), ("4g.40gb", 40))),
    )
    storage = StorageResource("eaf-storage", tuple(roots), "Directories that the EAF servers and this machine both "
                              "mount", group=GROUP)
    hub_url = getattr(ep.hub, "hub", "")
    if contain is None:
        return Backend(compute=compute, storage=storage, check_token=check_token,
                       alive=alive_check(hub_url) if hub_url else None,
                       notes={"token_hint": "Send the EAF hub token (the one in HEPEP_EAF_TOKEN_FILE) as the bearer "
                                            "token.", "startup_check": lambda: ep.hub._token()})

    def agent_ready() -> None:
        ep.hub._token()                             # the service itself still talks to the hub
        for what, path in (("the workspace", cfg.agent_workspace), ("the image", Path(contain.image)),
                           ("the agent token file", cfg.agent_token_file)):
            if not path.exists():
                raise EndpointError(f"agent mode: {what} {path} does not exist; run: hepep-iri prepare")
        try:
            agent_token_check(cfg.agent_token_file)("")     # private and readable
        except Unavailable as e:
            raise EndpointError(str(e)) from None
    return Backend(compute=compute, storage=storage, check_token=agent_token_check(cfg.agent_token_file),
                   alive=alive_check(hub_url) if hub_url else None, contain=contain,
                   notes={"token_hint": "Send the agent token (the one in HEPEP_IRI_AGENT_TOKEN_FILE) as the bearer "
                                        "token.", "startup_check": agent_ready, "mode": "agent"})

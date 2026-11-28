"""One facility from several backends: all their compute resources, one storage resource, one token check.

    HEPEP_IRI_BACKEND=eaf,local      the EAF resources and local-cpu in one service

The storage resource (`storage`) serves HEPEP_IRI_ROOTS; without that setting, the directories the first backend's
jobs use. In agent mode it is the agent workspace, and every compute resource must come with a containment.

  HEPEP_IRI_DCACHE_ROOT      a directory on dCache: offered as a second storage resource, `dcache-scratch`
  HEPEP_IRI_DCACHE_XROOTD    the XRootD address of that directory, given to clients as its access endpoint
"""
from __future__ import annotations

import importlib
from pathlib import Path
from typing import Optional, Sequence

from .. import EndpointError, site
from . import auth
from .config import Settings
from .resources import Backend, Facility, StorageResource, Unavailable

BACKENDS = {"eaf": "hependpoints.iri.eaf", "local": "hependpoints.iri.local", "grid": "hependpoints.iri.grid",
            "slurm": "hependpoints.iri.slurm"}


def load(cfg: Settings) -> list:
    """Each configured backend, built from the settings."""
    if not cfg.backends:
        raise site.SiteConfigError("HEPEP_IRI_BACKEND names no backend")
    unknown = [b for b in cfg.backends if b not in BACKENDS]
    if unknown:
        raise site.SiteConfigError(f"HEPEP_IRI_BACKEND: unknown {', '.join(unknown)}; known: {', '.join(BACKENDS)}")
    return [importlib.import_module(BACKENDS[b]).build(cfg) for b in cfg.backends]


def assemble(cfg: Settings, backends: Sequence[Backend]) -> Facility:
    compute = tuple(r for b in backends for r in b.compute)
    ids = [r.id for r in compute]
    if len(set(ids)) != len(ids):
        raise site.SiteConfigError(f"two backends offer the same resource: {sorted(i for i in ids if ids.count(i) > 1)}")
    if cfg.agent:
        missing = [r.id for r in compute if r.contain is None]
        if missing:
            raise site.SiteConfigError(f"agent mode: no containment for {', '.join(missing)}")
        roots, what = (cfg.agent_workspace,), "The agent workspace"
    else:
        roots = cfg.roots or next((b.roots for b in backends if b.roots), ())
        what = "Directories of this service"
    if not roots:
        raise site.SiteConfigError("no storage: set HEPEP_IRI_ROOTS")
    check_token, hint = auth.for_service(cfg)

    def startup_check() -> None:
        for b in backends:
            if b.startup_check is not None:
                b.startup_check()
        if cfg.agent:
            images = {r.contain.image for r in compute}
            for name, path in [("the workspace", cfg.agent_workspace), ("the agent token file", cfg.agent_token_file),
                               *(("the image", Path(i)) for i in sorted(images))]:
                if not path.exists():
                    raise EndpointError(f"agent mode: {name} {path} does not exist; run: hepep-iri prepare")
        try:
            check_token("")                         # the token file is there and private
        except Unavailable as e:
            raise EndpointError(str(e)) from None
    storages = [StorageResource("storage", tuple(Path(r) for r in roots), what)]
    dcache = None if cfg.agent else site.setting("HEPEP_IRI_DCACHE_ROOT")
    if dcache:
        storages.append(dcache_storage(Path(dcache), site.setting("HEPEP_IRI_DCACHE_XROOTD")))
    return Facility(compute=compute, storages=tuple(storages), check_token=check_token, token_hint=hint,
                    startup_check=startup_check)


#: What a write-once store offers of the filesystem calls: no copy in place, no links, no archives.
DCACHE_COMMANDS = frozenset({"ls", "stat", "view", "head", "tail", "file", "checksum", "download", "mkdir", "upload",
                             "rm", "mv"})


def dcache_storage(root: Path, xrootd: Optional[str]) -> StorageResource:
    """dCache scratch as a second storage resource: where grid jobs put large data, and where every resource that
    has a grid token can read it. The filesystem calls serve small files there (a log, a listing); large files are
    read and written directly through the access endpoint, which is what storage/access-endpoints is for."""
    endpoints = ()
    if xrootd:
        endpoints = ({"id": "dcache-xrootd", "protocol": "xrootd", "display_name": "dCache XRootD door",
                      "auth_type": "bearer token (WLCG)", "capabilities": ["list", "read", "write", "streaming"],
                      "endpoint": xrootd},)
    return StorageResource("dcache-scratch", (root,), "dCache scratch: large data, written once, purged when unused",
                           logical_name="scratch", filesystem="dCache", write_once=True, commands=DCACHE_COMMANDS,
                           access_endpoints=endpoints)

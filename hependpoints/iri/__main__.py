"""Start the service: ``python -m hependpoints.iri`` or ``hepep-iri`` (settings from the environment or a preset)."""
from __future__ import annotations

import logging
import sys

from .. import EndpointError, site
from . import VERSIONS
from .config import from_env

BACKENDS = {"eaf": "hependpoints.iri.eaf"}


def build(cfg):
    import importlib

    from .app import create_app
    from .jobs import JobStore
    if cfg.backend not in BACKENDS:
        raise site.SiteConfigError(f"HEPEP_IRI_BACKEND={cfg.backend!r}; known: {', '.join(BACKENDS)}")
    backend = importlib.import_module(BACKENDS[cfg.backend]).build(cfg)
    store = JobStore(list(backend.compute), cfg.jobs_dir, poll_s=cfg.poll_s, project=cfg.project)
    return create_app(cfg, store, backend), store, backend


def main() -> int:
    try:
        import uvicorn
    except ImportError:
        print("hepep-iri: needs the extra 'iri' (pip install 'hep-endpoints[iri]')", file=sys.stderr)
        return 2
    try:
        cfg = from_env()
        app, store, backend = build(cfg)
        check = backend.notes.get("startup_check")
        if check:
            check()                                 # e.g. the token file exists and is private
    except (site.SiteConfigError, EndpointError) as e:
        print(f"hepep-iri: {e}", file=sys.stderr)
        return 2
    logging.basicConfig(level=logging.INFO, format="hepep-iri %(asctime)s %(message)s", datefmt="%Y-%m-%d %H:%M:%S",
                        stream=sys.stdout, force=True)
    store.start()
    urls = ", ".join(f"http://{cfg.host}:{cfg.port}/api/{v}" for v in VERSIONS)
    print(f"hepep-iri: IRI at {urls} for {cfg.user}; backend {cfg.backend}; files "
          f"under {', '.join(map(str, backend.storage.roots))}; job table in {cfg.jobs_dir}", flush=True)
    try:
        uvicorn.run(app, host=cfg.host, port=cfg.port, log_level="info", access_log=cfg.access_log)
    finally:
        store.stop()
    return 0


if __name__ == "__main__":
    raise SystemExit(main())

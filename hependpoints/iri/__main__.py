"""Start the service: ``python -m hependpoints.iri`` or ``hepep-iri`` (settings from the environment or a preset).

    hepep-iri                 the service for the user: jobs run as the user; the bearer token is the service's own
                              (hependpoints.iri.auth), written at the first start
    hepep-iri --agent         agent mode: every job contained, the filesystem calls limited to the agent workspace,
                              its own token (see hependpoints.iri.agent and hependpoints.iri.eaf)
    hepep-iri prepare         make what agent mode needs: workspace, agent token, image, Spack cache
"""
from __future__ import annotations

import argparse
import logging
import sys

from .. import EndpointError, site
from . import VERSIONS
from .config import from_env

def build(cfg):
    from . import facility
    from .app import create_app
    from .jobs import JobStore
    fac = facility.assemble(cfg, facility.load(cfg))
    store = JobStore(list(fac.compute), cfg.jobs_dir, poll_s=cfg.poll_s, project=cfg.project,
                     workspace=cfg.agent_workspace if cfg.agent else None)
    return create_app(cfg, store, fac), store, fac


def main(argv=None) -> int:
    ap = argparse.ArgumentParser(prog="hepep-iri", description=__doc__,
                                 formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("command", nargs="?", choices=["serve", "prepare"], default="serve")
    ap.add_argument("--agent", action="store_true", help="agent mode (implied by prepare)")
    ap.add_argument("--force", action="store_true", help="prepare: rebuild the image and the Spack cache")
    a = ap.parse_args(argv)
    if a.command == "prepare":
        from .agent import prepare
        try:
            return prepare(from_env(agent=True), force=a.force)
        except site.SiteConfigError as e:
            print(f"hepep-iri prepare: {e}", file=sys.stderr)
            return 2
    try:
        import uvicorn
    except ImportError:
        print("hepep-iri: needs the extra 'iri' (pip install 'hep-endpoints[iri]')", file=sys.stderr)
        return 2
    try:
        cfg = from_env(agent=a.agent)
        app, store, backend = build(cfg)
        backend.startup_check()                     # e.g. the hub token and the service's token file are there
    except (site.SiteConfigError, EndpointError) as e:
        print(f"hepep-iri: {e}", file=sys.stderr)
        return 2
    logging.basicConfig(level=logging.INFO, format="hepep-iri %(asctime)s %(message)s", datefmt="%Y-%m-%d %H:%M:%S",
                        stream=sys.stdout, force=True)
    store.start()
    urls = ", ".join(f"http://{cfg.host}:{cfg.port}/api/{v}" for v in VERSIONS)
    mode = "AGENT MODE (jobs contained), " if cfg.agent else ""
    token = cfg.agent_token_file if cfg.agent else cfg.token_file
    print(f"hepep-iri: {mode}IRI at {urls} for {cfg.user}; resources {', '.join(r.id for r in backend.compute)}; "
          f"files under {', '.join(map(str, backend.storage.roots))}; bearer token in {token}; job table in "
          f"{cfg.jobs_dir}", flush=True)
    try:
        uvicorn.run(app, host=cfg.host, port=cfg.port, log_level="info", access_log=cfg.access_log)
    finally:
        store.stop()
    return 0


if __name__ == "__main__":
    raise SystemExit(main())

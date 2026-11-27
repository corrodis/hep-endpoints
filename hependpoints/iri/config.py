"""The service's own settings, read like every other hep-endpoints setting: the environment first, then the preset."""
from __future__ import annotations

import getpass
from dataclasses import dataclass
from pathlib import Path
from typing import Optional, Tuple

from .. import site


@dataclass(frozen=True)
class Settings:
    backend: str = "eaf"
    host: str = "127.0.0.1"
    port: int = 8460
    roots: Tuple[Path, ...] = ()            # empty: the backend's default
    project: str = "default"
    facility_name: str = "hep-endpoints IRI service (per user)"
    organization: str = ""
    user: str = ""
    poll_s: float = 10.0
    access_log: bool = False                # one log line per HTTP request (a polling client makes many)
    state_dir: Optional[Path] = None        # default: <state root>/iri

    @property
    def jobs_dir(self) -> Path:
        return (self.state_dir or site.state_dir("iri")) / "jobs"


def from_env() -> Settings:
    roots = tuple(Path(p).expanduser() for p in (site.setting("HEPEP_IRI_ROOTS") or "").split(":") if p.strip())
    for r in roots:
        if not r.is_absolute():
            raise site.SiteConfigError(f"HEPEP_IRI_ROOTS: {r} is not an absolute path")
    port = site.number("HEPEP_IRI_PORT", 8460)
    return Settings(
        backend=site.setting("HEPEP_IRI_BACKEND", "eaf"),
        host=site.setting("HEPEP_IRI_HOST", "127.0.0.1"),
        port=int(port),
        roots=roots,
        project=site.setting("HEPEP_IRI_PROJECT", "default"),
        facility_name=site.setting("HEPEP_IRI_FACILITY_NAME", Settings.facility_name),
        organization=site.setting("HEPEP_IRI_ORGANIZATION", ""),
        user=getpass.getuser(),
        poll_s=site.number("HEPEP_IRI_POLL_S", 10.0),
        access_log=(site.setting("HEPEP_IRI_ACCESS_LOG") or "").lower() in ("1", "true", "yes"),
    )

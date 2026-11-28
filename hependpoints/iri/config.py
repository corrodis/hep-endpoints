"""The service's own settings, read like every other hep-endpoints setting: the environment first, then the preset."""
from __future__ import annotations

import getpass
from dataclasses import dataclass
from pathlib import Path
from typing import Optional, Tuple

from .. import site


@dataclass(frozen=True)
class Settings:
    backend: str = "eaf"                    # one backend, or several separated by commas
    host: str = "127.0.0.1"
    port: int = 8460
    roots: Tuple[Path, ...] = ()            # empty: the backend's default
    project: str = "default"
    facility_name: str = "hep-endpoints IRI service (per user)"
    organization: str = ""
    user: str = ""
    poll_s: float = 10.0
    access_log: bool = False                # one log line per HTTP request (a polling client makes many)
    state_dir: Optional[Path] = None        # default: <state root>/iri (agent mode: <state root>/iri-agent)
    # Agent mode (hepep-iri --agent): every job runs contained, the filesystem calls serve the workspace only, and
    # the bearer token is the one in agent_token_file, not the service's normal one.
    agent: bool = False
    agent_workspace: Optional[Path] = None
    agent_token_file: Optional[Path] = None
    token: Optional[Path] = None            # normal mode: the service's own token (default <state>/token)

    @property
    def backends(self) -> Tuple[str, ...]:
        return tuple(b.strip() for b in self.backend.split(",") if b.strip())

    @property
    def token_file(self) -> Path:
        return self.token or self.state / "token"

    @property
    def state(self) -> Path:
        return self.state_dir or site.state_dir("iri-agent" if self.agent else "iri")

    @property
    def jobs_dir(self) -> Path:
        return self.state / "jobs"


def _path(name: str, default: Optional[Path]) -> Optional[Path]:
    value = site.setting(name)
    p = Path(value).expanduser() if value else default
    if p is not None and not p.is_absolute():
        raise site.SiteConfigError(f"{name}: {p} is not an absolute path")
    return p


def from_env(agent: bool = False) -> Settings:
    roots = tuple(Path(p).expanduser() for p in (site.setting("HEPEP_IRI_ROOTS") or "").split(":") if p.strip())
    for r in roots:
        if not r.is_absolute():
            raise site.SiteConfigError(f"HEPEP_IRI_ROOTS: {r} is not an absolute path")
    port = site.number("HEPEP_IRI_AGENT_PORT" if agent else "HEPEP_IRI_PORT", 8461 if agent else 8460)
    workspace = token_file = None
    if agent:
        workspace = _path("HEPEP_IRI_AGENT_WORKSPACE", None)
        if workspace is None:
            raise site.SiteConfigError("agent mode needs HEPEP_IRI_AGENT_WORKSPACE, the one directory agent jobs and "
                                       "the filesystem calls may use")
        token_file = _path("HEPEP_IRI_AGENT_TOKEN_FILE", site.state_dir("iri-agent") / "token")
        roots = (workspace,)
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
        agent=agent, agent_workspace=workspace, agent_token_file=token_file,
        token=_path("HEPEP_IRI_TOKEN_FILE", None),
    )

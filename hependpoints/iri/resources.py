"""What the service is made of: compute resources (each an endpoint, with what its jobs get and how to tell whether
it is up), the storage the filesystem calls serve, and the check of the bearer token.

A backend (hependpoints.iri.eaf, hependpoints.iri.local) contributes compute resources; several backends make one
facility (hependpoints.iri.facility). Storage belongs to the service, not to a backend: it is a filesystem, and
which compute resources mount it is a property of the site.
"""
from __future__ import annotations

from dataclasses import dataclass, field
from pathlib import Path
from typing import Callable, Optional, Tuple

from ..apptainer import Containment


@dataclass(frozen=True)
class ComputeResource:
    id: str
    endpoint: object                      # a hependpoints endpoint (submit / status / cancel)
    description: str
    gpu: bool = False                     # jobs here get one GPU
    gpu_type: str = ""                    # and of this type ("" = the endpoint's choice)
    shared_fs: bool = True                # the job sees the service's files at the same paths
    group: str = ""
    alive: Optional[Callable[[], bool]] = None      # is it up (for status/resources); None: not known
    contain: Optional[Containment] = None           # agent mode: how its jobs are contained
    poll_s: float = 0.0                   # ask the endpoint about a job at most this often (0: every pass)
    max_active: int = 0                   # unfinished jobs here at once (0: no limit)
    max_per_day: int = 0                  # jobs submitted here in 24 hours (0: no limit)
    stage_limit_mb: float = 100.0         # shared_fs False: largest job directory carried to the job and back


@dataclass(frozen=True)
class StorageResource:
    id: str
    roots: Tuple[Path, ...]
    description: str
    group: str = ""
    logical_name: str = "project"                   # v2 storage/locations: home, scratch, project, ...
    filesystem: str = ""                            # a label, e.g. "dCache"
    write_once: bool = False                        # files cannot be overwritten or appended to (dCache)
    commands: Optional[frozenset] = None            # the filesystem calls offered; None: all the service has
    access_endpoints: Tuple[dict, ...] = ()         # v2 storage/access-endpoints: how to reach it directly


@dataclass
class Backend:
    """What one backend hands to the service."""
    compute: Tuple[ComputeResource, ...]
    roots: Tuple[Path, ...] = ()                    # where its jobs keep files, if the service names no roots
    startup_check: Optional[Callable[[], None]] = None      # raises EndpointError when it cannot work (e.g. no token)
    notes: dict = field(default_factory=dict)


@dataclass
class Facility:
    """The whole service: every backend's compute resources, the storage, and who may use them."""
    compute: Tuple[ComputeResource, ...]
    storages: Tuple[StorageResource, ...]           # the first is the main one (working files)
    check_token: Callable[[str], bool]              # True when the bearer token is accepted; may raise Unavailable
    token_hint: str = ""
    startup_check: Optional[Callable[[], None]] = None

    @property
    def storage(self) -> StorageResource:
        return self.storages[0]


class Unavailable(Exception):
    """The token cannot be checked now (e.g. its file is missing)."""

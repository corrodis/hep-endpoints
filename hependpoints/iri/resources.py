"""The IRI resources a backend offers: compute resources (each an endpoint plus what its jobs may ask for) and one
storage resource (the directories the filesystem calls serve)."""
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


@dataclass(frozen=True)
class StorageResource:
    id: str
    roots: Tuple[Path, ...]
    description: str
    group: str = ""


@dataclass
class Backend:
    """What a backend hands to the service."""
    compute: Tuple[ComputeResource, ...]
    storage: StorageResource
    check_token: Callable[[str], bool]    # True when the bearer token is the user's; may raise Unavailable
    alive: Optional[Callable[[], bool]] = None     # is the site up (for status/resources)
    notes: dict = field(default_factory=dict)
    contain: Optional[Containment] = None           # agent mode: how every job is contained


class Unavailable(Exception):
    """The token cannot be checked now (e.g. its file is missing)."""

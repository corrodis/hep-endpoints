"""Site configuration: every host, account, user and storage path comes from arguments or the environment, never
from the package.

hep-endpoints reads only ``HEPEP_*`` variables (each endpoint module lists its own). An experiment package can pass
values explicitly, or subclass an endpoint to read its own variable names. A missing variable raises
:class:`SiteConfigError` naming it; nothing falls back to a user name or a built-in site path.

  HEPEP_STATE_DIR   root of the local job records (default ``~/.hependpoints``; one subdirectory per endpoint)
  HEPEP_PRESET      a preset: the name of a file in hependpoints/presets/ (``<name>.env``) or the path of one

A preset is a file of ``HEPEP_*=value`` lines (``#`` comments, blank lines) that sets the defaults of a site or an
experiment in one place. ``$USER`` and ``$HOME`` in a value are filled in; nothing else is expanded. A variable set
in the environment always wins over the preset. Add a preset by dropping a file into hependpoints/presets/, or keep
it anywhere and point HEPEP_PRESET at its path.
"""
from __future__ import annotations

import getpass
import os
import re
import warnings
from pathlib import Path
from typing import Dict, List

DEFAULT_HINT = "see the hep-endpoints README"


class SiteConfigError(RuntimeError):
    """A site variable needed by this call is not set."""


PRESET_DIR = Path(__file__).with_name("presets")
_KEY = re.compile(r"HEPEP_[A-Z0-9_]+")
_preset_cache: Dict[tuple, Dict[str, str]] = {}


def presets() -> List[str]:
    """Names of the presets shipped with the package."""
    return sorted(p.stem for p in PRESET_DIR.glob("*.env"))


def preset_path(name: str) -> Path:
    """The file of a preset given by name (hependpoints/presets/<name>.env) or by path."""
    if "/" in name or name.endswith(".env"):
        return Path(name).expanduser()
    p = PRESET_DIR / f"{name}.env"
    if not p.exists():
        raise SiteConfigError(f"no preset {name!r}; shipped: {', '.join(presets()) or 'none'} (or give a file path)")
    return p


def read_preset(path) -> Dict[str, str]:
    """The settings of a preset file; SiteConfigError for a line that is not HEPEP_<NAME>=value."""
    path = Path(path)
    try:
        text = path.read_text()
    except OSError as e:
        raise SiteConfigError(f"preset {path}: {e.strerror or e}") from None
    user, home = getpass.getuser(), str(Path.home())
    values = {}
    for n, line in enumerate(text.splitlines(), 1):
        line = line.strip()
        if not line or line.startswith("#"):
            continue
        key, sep, value = (s.strip() for s in line.partition("="))
        if not sep or not _KEY.fullmatch(key):
            raise SiteConfigError(f"preset {path}:{n}: expected HEPEP_<NAME>=value, got {line[:80]!r}")
        for var, sub in (("USER", user), ("HOME", home)):
            value = value.replace("${" + var + "}", sub).replace("$" + var, sub)
        values[key] = value
    return values


def preset_values() -> Dict[str, str]:
    """The settings of the preset named by $HEPEP_PRESET ({} when unset), read once per file version."""
    name = os.environ.get("HEPEP_PRESET", "").strip()
    if not name:
        return {}
    path = preset_path(name)
    try:
        key = (str(path), path.stat().st_mtime_ns)
    except OSError:
        key = (str(path), None)
    if key not in _preset_cache:
        _preset_cache.clear()
        _preset_cache[key] = read_preset(path)
    return _preset_cache[key]


def _lookup(name):
    return os.environ.get(name) or preset_values().get(name) or None


def setting(name, default=None):
    """Value of a site variable (the environment, else the preset), or default when it is unset or empty."""
    return _lookup(name) or default


def require(name, *alternatives, hint=DEFAULT_HINT):
    """Value of the first set variable among name and alternatives; SiteConfigError when none is set."""
    for n in (name, *alternatives):
        value = _lookup(n)
        if value:
            return value
    names = " or ".join((name, *alternatives))
    raise SiteConfigError(f"set {names} ({hint})")


def number(name, default=None):
    """A numeric site variable as float, default when unset; SiteConfigError when it is not a number."""
    value = setting(name)
    if value is None:
        return default
    try:
        return float(value)
    except ValueError:
        raise SiteConfigError(f"{name}={value!r} is not a number") from None


_warned_home = set()


def state_root() -> Path:
    """Root of the local job records: $HEPEP_STATE_DIR (or the preset's), else ~/.hependpoints. Warns once when it
    lies in the home directory, which on shared machines is often small and slow."""
    root = Path(setting("HEPEP_STATE_DIR", "~/.hependpoints")).expanduser()
    try:
        home = Path.home().resolve()
        inside = root.resolve() == home or home in root.resolve().parents
    except (OSError, RuntimeError):
        inside = False
    if inside and str(root) not in _warned_home:
        _warned_home.add(str(root))
        warnings.warn(f"hep-endpoints: job records go to {root}, inside the home directory; set HEPEP_STATE_DIR or "
                      "HEPEP_PRESET to keep them elsewhere", stacklevel=2)
    return root


def state_dir(endpoint_name: str) -> Path:
    """Default state dir of one endpoint: <state_root>/<endpoint_name>."""
    return state_root() / endpoint_name

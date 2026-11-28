"""``hepep-iri prepare``: what agent mode needs before its first start, made once on the machine the service runs on.

  the workspace          HEPEP_IRI_AGENT_WORKSPACE, mode 0700: the only directory agent jobs and the filesystem
                         calls use
  the agent token        HEPEP_IRI_AGENT_TOKEN_FILE, mode 0600: a random token, the bearer token of agent clients
                         (it is never the EAF hub token, which stays with the service)
  the image              HEPEP_CONTAIN_IMAGE, built from HEPEP_CONTAIN_IMAGE_SOURCE (e.g. docker://...) as an
                         unpacked directory (``apptainer build --sandbox``); its temporary files go next to it
  the Spack cache        HEPEP_CONTAIN_SPACK_CACHE, filled by running HEPEP_CONTAIN_SPACK_WARMUP (a shell line,
                         e.g. the experiment's setup script) with SPACK_USER_CACHE_PATH pointing at it; jobs then get
                         it read-only and skip the minutes a fresh Spack home costs

Each step is skipped when its result exists; ``--force`` redoes the image and the cache (never the token).
"""
from __future__ import annotations

import os
import secrets
import shutil
import subprocess
import tempfile
from pathlib import Path

from .. import site
from ..apptainer import DEFAULT_APPTAINER, Containment
from .config import Settings


def say(text: str) -> None:
    print(f"hepep-iri prepare: {text}", flush=True)


def prepare(cfg: Settings, force: bool = False) -> int:
    ws = cfg.agent_workspace
    ws.mkdir(parents=True, exist_ok=True)
    os.chmod(ws, 0o700)
    say(f"workspace {ws}")

    tf = cfg.agent_token_file
    if not tf.exists():
        tf.parent.mkdir(parents=True, exist_ok=True)
        fd = os.open(tf, os.O_WRONLY | os.O_CREAT | os.O_EXCL, 0o600)
        with os.fdopen(fd, "w") as fh:
            fh.write(secrets.token_urlsafe(32) + "\n")
        say(f"agent token written to {tf} (mode 600)")
    else:
        os.chmod(tf, 0o600)
        say(f"agent token {tf} kept")

    apptainer = site.setting("HEPEP_CONTAIN_APPTAINER", DEFAULT_APPTAINER)
    image = Path(site.require("HEPEP_CONTAIN_IMAGE", "the image agent jobs run in"))
    source = site.setting("HEPEP_CONTAIN_IMAGE_SOURCE")
    if force and image.exists() and source:
        subprocess.run(["chmod", "-R", "u+rwX", str(image)], check=False)
        shutil.rmtree(image)
    if not image.exists():
        if not source:
            say(f"{image} does not exist and HEPEP_CONTAIN_IMAGE_SOURCE is not set: nothing to build it from")
            return 2
        image.parent.mkdir(parents=True, exist_ok=True)
        tmp = image.parent / ".apptainer-tmp"           # not /tmp or the home directory: both are small
        tmp.mkdir(exist_ok=True)
        env = {**os.environ, "APPTAINER_TMPDIR": str(tmp), "APPTAINER_CACHEDIR": str(tmp / "cache")}
        say(f"building {image} from {source} (a few minutes)")
        r = subprocess.run([apptainer, "build", "--sandbox", "--fix-perms", str(image), source], env=env)
        shutil.rmtree(tmp, ignore_errors=True)
        if r.returncode:
            say("the image build failed")
            return r.returncode
    say(f"image {image}")

    cache = site.setting("HEPEP_CONTAIN_SPACK_CACHE")
    warmup = site.setting("HEPEP_CONTAIN_SPACK_WARMUP")
    if cache and warmup:
        cache_p = Path(cache)
        if force and cache_p.exists():
            subprocess.run(["chmod", "-R", "u+rwX", cache], check=False)
            shutil.rmtree(cache_p)
        if not (cache_p / "cache").exists():
            cache_p.mkdir(parents=True, exist_ok=True)
            say(f"filling the Spack cache {cache} (about a minute)")
            with tempfile.TemporaryDirectory(dir=cache_p.parent) as home:  # a fresh home, so nothing else is read
                # a clean environment: a setup already sourced in this shell would make the warmup a no-op
                env = {"PATH": "/usr/bin:/bin", "HOME": home, "USER": os.environ.get("USER", ""),
                       "LANG": os.environ.get("LANG", "C"), "SPACK_USER_CACHE_PATH": cache}
                r = subprocess.run(["bash", "-c", warmup + " >/dev/null"], env=env)
            if r.returncode or not (cache_p / "cache").exists():
                say("filling the Spack cache failed")
                return r.returncode or 1
        say(f"Spack cache {cache}")
    return 0


def containment(cfg: Settings, mount_proc: bool) -> Containment:
    """The agent jobs' container: the workspace read-write, /cvmfs and the Spack cache read-only; its own /proc
    where the host allows one (mount_proc), else none (inside a container such as an EAF server)."""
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
                       rw=(str(cfg.agent_workspace),), ro=tuple(ro), env=tuple(env), mount_proc=mount_proc)

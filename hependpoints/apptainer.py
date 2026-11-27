"""Apptainer for jobs: a contained job (Containment), and a SIF image inside a grid job that is itself a container
(nested Apptainer), on workers with or without /dev/fuse.

Containment describes a job that sees only what is bound into its container: its own folder, read-only software
(/cvmfs) and whatever else is listed, but not the user's home, other storage or the environment of the process that
starts it (``--containall``). The backends only wrap their job command with ``Containment.argv``; the policy (which
jobs must be contained, what they may bind) belongs to the caller. Where a new /proc cannot be mounted (inside a
container such as an EAF server), ``mount_proc=False`` leaves the job without /proc: binding the outer /proc instead
would show the environments of the user's other processes, which can hold tokens.

A GPU job in such a container cannot use ``--containall`` with ``--nv`` (the minimal /dev cannot take the MIG
capability devices), and the driver finds a MIG slice only through /proc/driver/nvidia, /proc/devices and the
NVIDIA_VISIBLE_DEVICES of the outer container. So a GPU job without /proc gets the outer /dev (the container's own,
not a host's), those two parts of /proc read-only, and those variables, but still no home, no other storage, no
working directory and no other part of /proc (checked on the EAF, 2026-11-27).

A grid job that ships its own image runs it with the Apptainer of the worker (for FNAL grid workers the OSG build on
/cvmfs, which runs unprivileged inside the job's container). Mounting a SIF file needs FUSE (squashfuse); many grid
workers have no /dev/fuse, so ``apptainer exec image.sif`` fails there. The image can still run from a sandbox
directory: ``apptainer build --sandbox DIR image.sif`` unpacks it without FUSE (seconds to a minute for a few
hundred MB; the sandbox needs about 3-4 times the SIF size on the job's disk).

``sandbox_fallback`` renders the shell for a job script: try the SIF with a check command; when that fails, build the
sandbox in the job directory, delete the SIF, and run the check again from the sandbox. Afterwards the image variable
names what to pass to ``apptainer exec`` and the mode variable says ``sif`` or ``sandbox``. The rendered text uses
only the job's own variables; all names and paths are arguments.
"""
from __future__ import annotations

import shlex
from dataclasses import asdict, dataclass, replace
from typing import Dict, List, Sequence, Tuple

#: OSG's build on /cvmfs: runs unprivileged on hosts and inside containers that allow user namespaces.
DEFAULT_APPTAINER = "/cvmfs/oasis.opensciencegrid.org/mis/apptainer/current/bin/apptainer"
#: What a GPU job without /proc needs of the outer container to find its MIG slice.
GPU_PROC = ("/proc/driver/nvidia", "/proc/devices")
GPU_VARIABLES = ("NVIDIA_VISIBLE_DEVICES", "NVIDIA_DRIVER_CAPABILITIES", "CUDA_VISIBLE_DEVICES")


@dataclass(frozen=True)
class Containment:
    """How a job is contained: ``argv(command, home, tmp)`` is the command line that runs `command` in `image`, with
    `rw` bound read-write and `ro` read-only, each at its own path, `home` as the job's home and working directory,
    `tmp` as its /tmp, and nothing else of the host. `env` holds the only variables the job gets from outside;
    `gpu` adds ``--nv``."""
    image: str
    apptainer: str = DEFAULT_APPTAINER
    rw: Tuple[str, ...] = ()
    ro: Tuple[str, ...] = ()
    env: Tuple[Tuple[str, str], ...] = ()
    mount_proc: bool = True
    gpu: bool = False

    def argv(self, command: Sequence[str], home: str, tmp: str) -> List[str]:
        if self.gpu and not self.mount_proc:            # see the module text: the outer /dev, two parts of /proc
            a = [self.apptainer, "exec", "--cleanenv", "--ipc", "--pid", "--no-mount", "proc,home,cwd,tmp,hostfs",
                 "--bind", f"{home}:{home}"]
            for p in GPU_PROC:
                a += ["--bind", f"{p}:{p}:ro"]
        else:
            a = [self.apptainer, "exec", "--containall"]
            if not self.mount_proc:
                a += ["--no-mount", "proc"]
        a += ["--home", home, "--pwd", home, "--bind", f"{tmp}:/tmp"]
        for p in self.rw:
            a += ["--bind", f"{p}:{p}"]
        for p in self.ro:
            a += ["--bind", f"{p}:{p}:ro"]
        for k, v in self.env:
            a += ["--env", f"{k}={v}"]
        if self.gpu:
            a.append("--nv")
        return a + [self.image, *command]

    def shell(self, command: Sequence[str], home: str, tmp: str, outside: Dict[str, str] = None) -> str:
        """``argv`` as one line for the outer shell, with variables taken from it: `outside` maps a name to a shell
        expression evaluated there (e.g. the core count), and a GPU job gets the outer GPU variables. They reach the
        job as APPTAINERENV_<name>, which ``--cleanenv`` lets through."""
        words = [f'"APPTAINERENV_{k}={v}"' for k, v in (outside or {}).items()]
        if self.gpu:            # only those that are set: an empty CUDA_VISIBLE_DEVICES would hide every GPU
            words += [f'${{{v}+"APPTAINERENV_{v}=${v}"}}' for v in GPU_VARIABLES]
        return ("env " + " ".join(words) + " " if words else "") + shlex.join(self.argv(command, home, tmp))

    def but(self, **changes) -> "Containment":
        return replace(self, **changes)

    def to_dict(self) -> dict:
        d = asdict(self)
        d["rw"], d["ro"], d["env"] = list(self.rw), list(self.ro), [list(kv) for kv in self.env]
        return d

    @classmethod
    def from_dict(cls, d: dict) -> "Containment":
        return cls(**{**d, "rw": tuple(d.get("rw", ())), "ro": tuple(d.get("ro", ())),
                      "env": tuple(tuple(kv) for kv in d.get("env", ()))})


def sandbox_fallback(apptainer: str = '"$APPT"', sif: str = '"$W/img.sif"', sandbox: str = '"$W/img"',
                     tmpdir: str = '"$W/apptmp"', log: str = '"$W/sandbox.log"',
                     check: str = 'python3 -c "$CHECK"', image_var: str = "IMG", mode_var: str = "MODE",
                     fail_rc: int = 4) -> str:
    """Shell lines (each a quoted shell word or expression, as written into the job) that set `image_var` to a
    runnable image: `sif` if ``apptainer exec --cleanenv <sif> <check>`` succeeds, else a sandbox built at `sandbox`
    (``APPTAINER_TMPDIR`` set to `tmpdir` for the build, `log` keeps its output). Exits `fail_rc` when neither runs.
    `mode_var` is set to ``sif`` or ``sandbox``; the build time is printed."""
    I, M = image_var, mode_var
    return (
        f"{I}={sif}; {M}=sif\n"
        f"if ! {apptainer} exec --cleanenv \"${I}\" {check}; then\n"
        f"  echo \"SIF mount failed (no /dev/fuse on this worker?): building a sandbox\"; t1=$SECONDS\n"
        f"  export APPTAINER_TMPDIR={tmpdir}; mkdir -p \"$APPTAINER_TMPDIR\"\n"
        f"  {apptainer} build --sandbox {sandbox} \"${I}\" > {log} 2>&1 || "
        f"{{ tail -5 {log}; echo \"sandbox build failed\"; exit {fail_rc}; }}\n"
        f"  rm -f \"${I}\"; rm -rf \"$APPTAINER_TMPDIR\"; {I}={sandbox}; {M}=sandbox\n"
        f"  echo \"sandbox $((SECONDS-t1)) s\"\n"
        f"  {apptainer} exec --cleanenv \"${I}\" {check} || "
        f"{{ echo \"nested apptainer failed (sandbox)\"; exit {fail_rc}; }}\n"
        "fi\n")

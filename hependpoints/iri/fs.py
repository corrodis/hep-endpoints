"""The filesystem calls: plain file operations as the user, kept inside the configured directories.

Each function returns what IRI calls the task's ``output``. A path outside the roots raises Refused (the caller
answers 403); anything the filesystem itself refuses raises OSError (the caller reports a failed task).
"""
from __future__ import annotations

import datetime as dt
import grp
import hashlib
import os
import pwd
import re
import shutil
import stat as st
import subprocess
import tarfile
from pathlib import Path
from typing import Iterable, Optional

MAX_BYTES = 5 * 1024 * 1024     # the limit IRI v1 sets for view and upload


class Refused(Exception):
    pass


class Files:
    def __init__(self, roots: Iterable[Path]):
        self.roots = tuple(Path(os.path.realpath(r)) for r in roots)

    def resolve(self, path: str | None) -> Path:
        """The real path, or Refused when it is not absolute or leaves the roots (also through a link)."""
        if not path or not os.path.isabs(path):
            raise Refused("give an absolute path")
        real = Path(os.path.realpath(path))
        if not any(real == r or r in real.parents for r in self.roots):
            raise Refused(f"{path} is outside the directories this service serves "
                          f"({', '.join(map(str, self.roots))})")
        return real

    def place(self, path: str | None) -> Path:
        """A path as named, without following a link at its end (what rm, mv, a new link or a target act on): its
        directory must be inside the roots, and it must not be a root itself."""
        if not path or not os.path.isabs(path):
            raise Refused("give an absolute path")
        norm = Path(os.path.normpath(path))
        if norm.name in ("", ".."):
            raise Refused(f"{path} names no file")
        p = self.resolve(str(norm.parent)) / norm.name
        if p in self.roots:
            raise Refused(f"{path} is one of the directories this service serves; it is not touched as a whole")
        return p

    def _links_stay_inside(self, top: Path) -> None:
        """Refused when following the links under `top` would leave the roots (cp, compress with dereference)."""
        for d, dirs, names in os.walk(top):
            for n in dirs + names:
                q = os.path.join(d, n)
                if os.path.islink(q):
                    self.resolve(q)

    @staticmethod
    def _entry(p: Path, name: str | None = None) -> dict:
        s = p.lstat()
        kind = ("directory" if st.S_ISDIR(s.st_mode) else "symlink" if st.S_ISLNK(s.st_mode)
                else "file" if st.S_ISREG(s.st_mode) else "other")

        def named(db, key):
            try:
                return db(key)[0]
            except KeyError:
                return str(key)
        return {
            "name": name or p.name, "type": kind,
            "link_target": os.readlink(p) if kind == "symlink" else None,
            "user": named(pwd.getpwuid, s.st_uid), "group": named(grp.getgrgid, s.st_gid),
            "permissions": st.filemode(s.st_mode)[1:],
            "last_modified": dt.datetime.fromtimestamp(s.st_mtime, dt.timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ"),
            "size": str(s.st_size),
        }

    def ls(self, path: str, show_hidden: bool = False) -> list[dict]:
        p = self.resolve(path)
        if not p.is_dir():
            return [self._entry(p)]
        return [self._entry(c) for c in sorted(p.iterdir()) if show_hidden or not c.name.startswith(".")]

    def view(self, path: str, size: int = MAX_BYTES, offset: int = 0) -> dict:
        p = self.resolve(path)
        size, offset = max(0, min(int(size), MAX_BYTES)), max(0, int(offset))
        with open(p, "rb") as fh:
            fh.seek(offset)
            data = fh.read(size)
        return {"content": data.decode("utf-8", errors="replace"), "content_type": "bytes",
                "start_position": offset, "end_position": offset + len(data)}

    def lines(self, path: str, n: int = 10, tail: bool = False, skip: bool = False) -> dict:
        """The first or last n lines (of at most the last or first 5 MB). With skip, everything but them: head
        without the last n lines (skipTrailing), tail without the first n (skipHeading)."""
        p = self.resolve(path)
        n = max(0, int(n))
        with open(p, "rb") as fh:
            if tail:
                fh.seek(max(0, p.stat().st_size - MAX_BYTES))
            text = fh.read(MAX_BYTES).decode("utf-8", errors="replace")
        all_lines = text.splitlines(keepends=True)
        if skip:                                    # head without the last n = the first len-n, and so on
            n = max(0, len(all_lines) - n)
        chosen = (all_lines[-n:] if n else []) if tail else all_lines[:n]
        start = len(all_lines) - len(chosen) if tail else 0
        return {"content": "".join(chosen), "content_type": "lines",
                "start_position": start, "end_position": start + len(chosen)}

    def bytes(self, path: str, n: int, tail: bool = False, skip: bool = False) -> dict:
        """The first or last n bytes (at most 5 MB); with skip, everything but them (see lines)."""
        p = self.resolve(path)
        size = p.stat().st_size
        if skip:
            n = max(0, size - int(n))
        n = max(0, min(int(n), MAX_BYTES))
        with open(p, "rb") as fh:
            start = max(0, size - n) if tail else 0
            fh.seek(start)
            data = fh.read(n)
        return {"content": data.decode("utf-8", errors="replace"), "content_type": "bytes",
                "start_position": start, "end_position": start + len(data)}

    def stat(self, path: str, dereference: bool = False) -> dict:
        p = self.resolve(path)
        s = p.stat() if dereference else p.lstat()
        return {"mode": s.st_mode, "ino": s.st_ino, "dev": s.st_dev, "nlink": s.st_nlink, "uid": s.st_uid,
                "gid": s.st_gid, "size": s.st_size, "atime": int(s.st_atime), "ctime": int(s.st_ctime),
                "mtime": int(s.st_mtime)}

    def mkdir(self, path: str, parent: bool = False) -> dict:
        p = self.resolve(path)
        p.mkdir(parents=parent, exist_ok=parent)
        return self._entry(p)

    def upload(self, path: str, data: bytes) -> str:
        if len(data) > MAX_BYTES:
            raise Refused(f"the file is larger than {MAX_BYTES} bytes")
        p = self.resolve(path)
        tmp = p.with_name(p.name + ".part")
        tmp.write_bytes(data)
        os.replace(tmp, p)
        return str(p)

    def download(self, path: str) -> str:
        """A small file whole, as text. As at NERSC, a file that is not UTF-8 text cannot be downloaded (the
        specification gives the result as a string and says nothing about binary files): the task fails."""
        p = self.resolve(path)
        if p.stat().st_size > MAX_BYTES:
            raise Refused(f"{path} is larger than {MAX_BYTES} bytes; read it in parts with view")
        try:
            return p.read_bytes().decode("utf-8")
        except UnicodeDecodeError:
            raise OSError(f"{path} is not UTF-8 text; download gives text only") from None

    def checksum(self, path: str) -> dict:
        h = hashlib.sha256()
        with open(self.resolve(path), "rb") as fh:
            for block in iter(lambda: fh.read(1 << 20), b""):
                h.update(block)
        return {"algorithm": "SHA-256", "checksum": h.hexdigest()}

    def file(self, path: str) -> str:
        """The type, as the `file` command says it (the link itself, not what it points to)."""
        p = self.place(path) if os.path.islink(path or "") else self.resolve(path)
        try:
            return subprocess.run(["file", "-b", "--", str(p)], capture_output=True, text=True, timeout=30,
                                  check=True).stdout.strip()
        except (OSError, subprocess.SubprocessError):
            return self._entry(p)["type"]

    def rm(self, path: str) -> str:
        """Remove a file, a link (not what it points to) or a directory with everything in it."""
        p = self.place(path)
        if p.is_dir() and not p.is_symlink():
            shutil.rmtree(p)                        # does not follow links inside
        else:
            p.unlink()
        return f"{p} removed"

    def _target(self, src: Path, target_path: str) -> Path:
        t = self.place(target_path)
        return t / src.name if t.is_dir() and not t.is_symlink() else t        # into a directory, as cp and mv do

    def cp(self, path: str, target_path: str, dereference: bool = False) -> dict:
        src = self.resolve(path) if dereference else self.place(path)
        if dereference and src.is_dir():
            self._links_stay_inside(src)
        t = self._target(src, target_path)
        if src.is_dir() and not src.is_symlink():
            shutil.copytree(src, t, symlinks=not dereference)
        else:
            shutil.copy2(src, t, follow_symlinks=dereference)
        return self._entry(t)

    def mv(self, path: str, target_path: str) -> dict:
        src = self.place(path)
        if not os.path.lexists(src):
            raise FileNotFoundError(2, "No such file or directory", str(src))
        t = self._target(src, target_path)
        shutil.move(str(src), str(t))
        return self._entry(t)

    def symlink(self, path: str, link_path: str) -> dict:
        """A new link at link_path to path; both inside the roots. The link is relative, so that the directory can be
        moved, packed and unpacked (extract refuses absolute links)."""
        target, link = self.resolve(path), self.place(link_path)
        link.symlink_to(os.path.relpath(target, link.parent))
        return self._entry(link)

    COMPRESSION = {"none": "", "gzip": "gz", "bzip2": "bz2", "xz": "xz"}

    def compress(self, path: str, target_path: str, match_pattern: Optional[str] = None, dereference: bool = False,
                 compression: str = "gzip") -> dict:
        """A tar archive of path (a file or a directory), the members filtered by match_pattern (a regex on
        their path inside the archive; directories are kept so that matching files below them are reached)."""
        if compression not in self.COMPRESSION:
            raise ValueError(f"compression {compression!r}: one of {', '.join(self.COMPRESSION)}")
        src = self.resolve(path)
        if dereference and src.is_dir():
            self._links_stay_inside(src)
        t = self.place(target_path)
        rx = re.compile(match_pattern) if match_pattern else None

        def keep(info):
            return info if rx is None or info.isdir() or rx.search(info.name) else None
        mode = "w:" + self.COMPRESSION[compression] if self.COMPRESSION[compression] else "w"
        tmp = t.with_name(t.name + ".part")
        try:
            with tarfile.open(tmp, mode, dereference=dereference) as tar:
                tar.add(src, arcname=src.name, filter=keep)
        except BaseException:
            tmp.unlink(missing_ok=True)
            raise
        os.replace(tmp, t)
        return self._entry(t)

    def extract(self, path: str, target_path: str, compression: str = "gzip") -> dict:
        """Unpack a tar archive into the directory target_path (made if missing). The compression is read from the
        archive itself; members that would land outside the directory, or links leading out of it, are refused."""
        if compression not in self.COMPRESSION:
            raise ValueError(f"compression {compression!r}: one of {', '.join(self.COMPRESSION)}")
        if not hasattr(tarfile, "data_filter"):
            raise Refused("extract needs a Python whose tarfile has extraction filters (3.10.12 or later)")
        src = self.resolve(path)
        t = self.place(target_path)
        t.mkdir(parents=True, exist_ok=True)
        try:
            with tarfile.open(src, "r:*") as tar:
                tar.extractall(t, filter="data")
        except tarfile.TarError as e:               # not an archive, or a member that would leave target_path
            raise OSError(f"{type(e).__name__}: {e}") from None
        return self._entry(t)


class WriteOnceFiles(Files):
    """Storage whose files are written once and whose listings are costly (dCache): an upload never replaces a
    file, and a listing is refused beyond MAX_LIST entries rather than asking the name server about each."""
    MAX_LIST = 1000

    def ls(self, path: str, show_hidden: bool = False) -> list[dict]:
        p = self.resolve(path)
        if p.is_dir() and sum(1 for _ in os.scandir(p)) > self.MAX_LIST:
            raise Refused(f"{path} has more than {self.MAX_LIST} entries; list a subdirectory")
        return super().ls(path, show_hidden)

    def upload(self, path: str, data: bytes) -> str:
        if len(data) > MAX_BYTES:
            raise Refused(f"the file is larger than {MAX_BYTES} bytes")
        p = self.resolve(path)
        with open(p, "xb") as fh:                   # fails if it exists: files here are written once
            fh.write(data)
        return str(p)


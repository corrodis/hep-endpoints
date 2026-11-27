"""The filesystem calls: plain file operations as the user, kept inside the configured directories.

Each function returns what IRI calls the task's ``output``. A path outside the roots raises Refused (the caller
answers 403); anything the filesystem itself refuses raises OSError (the caller reports a failed task).
"""
from __future__ import annotations

import datetime as dt
import grp
import os
import pwd
import stat as st
from pathlib import Path
from typing import Iterable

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

    def lines(self, path: str, n: int = 10, tail: bool = False) -> dict:
        """The first or last n lines (of at most the last or first 5 MB)."""
        p = self.resolve(path)
        n = max(0, int(n))
        with open(p, "rb") as fh:
            if tail:
                fh.seek(max(0, p.stat().st_size - MAX_BYTES))
            text = fh.read(MAX_BYTES).decode("utf-8", errors="replace")
        all_lines = text.splitlines(keepends=True)
        chosen = (all_lines[-n:] if n else []) if tail else all_lines[:n]
        start = len(all_lines) - len(chosen) if tail else 0
        return {"content": "".join(chosen), "content_type": "lines",
                "start_position": start, "end_position": start + len(chosen)}

    def bytes(self, path: str, n: int, tail: bool = False) -> dict:
        """The first or last n bytes (at most 5 MB)."""
        p = self.resolve(path)
        n = max(0, min(int(n), MAX_BYTES))
        with open(p, "rb") as fh:
            start = max(0, p.stat().st_size - n) if tail else 0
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

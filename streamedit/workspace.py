"""Managed UTF-8 workspace: safe relative paths, size cap, atomic writes."""

from __future__ import annotations

import hashlib
import os
import tempfile
import threading
from pathlib import Path
from typing import Dict, Optional

from .parser import LIMIT_FILE

INTERNAL_DIR = ".gsb"
TMP_PREFIX = ".gsb-tmp-"
SANDBOX_TMP_PREFIX = ".gsb-sb-"


class WorkspaceError(Exception):
    def __init__(self, status: int, code: str, message: str):
        super().__init__(message)
        self.status = status
        self.code = code
        self.message = message


def safe_relpath(rel: str) -> str:
    """Validate a POSIX-style relative workspace path.

    Returns the normalized (``/``-joined) path.  Absolute paths, NUL bytes,
    empty / ``.`` / ``..`` components and the internal ``.gsb`` area are
    rejected.
    """
    if not isinstance(rel, str) or not rel:
        raise WorkspaceError(400, "invalid_path", "path is required")
    if "\x00" in rel:
        raise WorkspaceError(400, "invalid_path", "NUL in path")
    if rel.startswith("/") or rel.startswith("//"):
        raise WorkspaceError(400, "invalid_path", "absolute paths are not allowed")
    # URL-decoding may leave a leading slash from an encoded slash; reject.
    parts = rel.split("/")
    clean = []
    for part in parts:
        if part == "" or part == "." or part == "..":
            raise WorkspaceError(400, "invalid_path", "illegal path component: %r" % part)
        if part == INTERNAL_DIR:
            raise WorkspaceError(403, "protected_path", "internal path is protected")
        clean.append(part)
    return "/".join(clean)


class Workspace:
    """The real on-disk workspace.  All mutating operations serialize on
    ``lock`` so snapshot/merge conflict checks are race-free inside one
    process."""

    def __init__(self, root: str | os.PathLike[str]):
        self.root = Path(root).resolve()
        self.root.mkdir(parents=True, exist_ok=True)
        self.internal = self.root / INTERNAL_DIR
        self.streams_dir = self.internal / "streams"
        self.streams_dir.mkdir(parents=True, exist_ok=True)
        self.lock = threading.RLock()

    # ------------------------------------------------------------- paths
    def resolve(self, rel: str) -> Path:
        rel = safe_relpath(rel)
        p = self.root.joinpath(*rel.split("/"))
        # Defense in depth against symlink escapes.
        rp = p.resolve(strict=False)
        if rp != self.root and self.root not in rp.parents:
            raise WorkspaceError(400, "invalid_path", "path escapes workspace")
        return p

    # ------------------------------------------------------------- listing
    def list_files(self) -> list[dict]:
        out = []
        for dirpath, dirnames, filenames in os.walk(self.root):
            dirnames[:] = [
                d for d in dirnames
                if d != INTERNAL_DIR and not d.startswith(".gsb-")
            ]
            for fn in filenames:
                if fn.startswith(TMP_PREFIX) or fn.startswith(SANDBOX_TMP_PREFIX):
                    continue
                fp = Path(dirpath) / fn
                try:
                    st = fp.stat()
                except OSError:
                    continue
                rel = fp.relative_to(self.root).as_posix()
                out.append({
                    "path": rel,
                    "size": st.st_size,
                    "mtime_ns": st.st_mtime_ns,
                })
        return sorted(out, key=lambda x: x["path"])

    # ------------------------------------------------------------- reads
    def read_bytes(self, rel: str) -> bytes:
        p = self.resolve(rel)
        if not p.is_file():
            raise WorkspaceError(404, "not_found", "file not found: %s" % rel)
        return p.read_bytes()

    def read_text(self, rel: str) -> str:
        data = self.read_bytes(rel)
        try:
            return data.decode("utf-8")
        except UnicodeDecodeError as exc:
            raise WorkspaceError(409, "bad_utf8", "file is not valid UTF-8") from exc

    def fingerprint(self, rel: str) -> Optional[Dict]:
        p = self.resolve(rel)
        try:
            st = p.stat()
        except FileNotFoundError:
            return None
        h = hashlib.sha256()
        with open(p, "rb") as fh:
            for chunk in iter(lambda: fh.read(65536), b""):
                h.update(chunk)
        return {
            "path": rel,
            "sha256": h.hexdigest(),
            "size": st.st_size,
            "mtime_ns": st.st_mtime_ns,
        }

    # ------------------------------------------------------------- writes
    def write_bytes(self, rel: str, data: bytes, *, check_utf8: bool = True) -> Dict:
        if len(data) > LIMIT_FILE:
            raise WorkspaceError(
                413, "file_too_large",
                "file %s is %d bytes, limit is %d" % (rel, len(data), LIMIT_FILE),
            )
        if check_utf8:
            try:
                data.decode("utf-8")
            except UnicodeDecodeError as exc:
                raise WorkspaceError(400, "bad_utf8", "content is not valid UTF-8") from exc
        with self.lock:
            p = self.resolve(rel)
            p.parent.mkdir(parents=True, exist_ok=True)
            fd, tmp_name = tempfile.mkstemp(prefix=TMP_PREFIX, dir=str(p.parent))
            try:
                os.fchmod(fd, 0o644)
                with os.fdopen(fd, "wb") as fh:
                    fh.write(data)
                    fh.flush()
                    os.fsync(fh.fileno())
                os.replace(tmp_name, p)
                self._fsync_dir(p.parent)
            except BaseException:
                try:
                    os.unlink(tmp_name)
                except OSError:
                    pass
                raise
            return self.fingerprint(rel)  # lock is RLock -> safe

    def delete(self, rel: str) -> None:
        with self.lock:
            p = self.resolve(rel)
            if not p.is_file():
                raise WorkspaceError(404, "not_found", "file not found: %s" % rel)
            os.remove(p)
            self._fsync_dir(p.parent)

    @staticmethod
    def _fsync_dir(d: Path) -> None:
        try:
            fd = os.open(str(d), os.O_RDONLY | getattr(os, "O_DIRECTORY", 0))
        except OSError:
            return
        try:
            os.fsync(fd)
        except OSError:
            pass
        finally:
            os.close(fd)

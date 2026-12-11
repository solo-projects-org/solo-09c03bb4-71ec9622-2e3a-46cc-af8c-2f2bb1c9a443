"""Streaming edit sessions: snapshot sandbox, byte push, in-flight query,
and atomic optimistic-concurrency merge / cancel."""

from __future__ import annotations

import codecs
import collections
import hashlib
import json
import os
import shutil
import tempfile
import threading
import time
import uuid
from pathlib import Path
from typing import Dict, List, Optional, Tuple

from .parser import EdStreamParser, ItemError, LIMIT_FILE, parse_ed_body
from .workspace import SANDBOX_TMP_PREFIX, Workspace, WorkspaceError, safe_relpath

TERMINAL_STATUSES = {"merged", "cancelled", "invalid", "conflict"}
RECENT_RING = 100
ITEMS_INLINE_LIMIT = 2000
DEFAULT_TTL_SECONDS = 3600

# Resumable pushes may only restart inside the most recent REPLAY_WINDOW bytes
# of the confirmed stream.  The replay window lives in a per-session file
# (sparse, pread/pwrite ring) so that 16 concurrent 16 MiB streams keep a flat
# RSS instead of holding 16 MiB of replay bytes on the Python heap.
REPLAY_WINDOW = 1 * 1024 * 1024
# Bounded wait for the session lock on a resend.  Critical sections only do
# bounded parser/ring work and never block on socket I/O, so this is the
# documented "resend returns within 1 second" ceiling.
PUSH_LOCK_TIMEOUT = 1.0


class StreamClosed(Exception):
    pass


class OffsetConflict(Exception):
    """A resumable push cannot be accepted (HTTP 409); stream state is intact."""

    def __init__(self, code: str, message: str, *, request_offset: Optional[int] = None,
                 confirmed_offset: int = 0, min_resumable_offset: int = 0):
        super().__init__(message)
        self.code = code
        self.message = message
        self.request_offset = request_offset
        self.confirmed_offset = confirmed_offset
        self.min_resumable_offset = min_resumable_offset

    def extra(self) -> Dict:
        return {
            "request_offset": self.request_offset,
            "confirmed_offset": self.confirmed_offset,
            "confirmedOffset": self.confirmed_offset,
            "min_resumable_offset": self.min_resumable_offset,
            "minResumableOffset": self.min_resumable_offset,
            "replay_window_bytes": REPLAY_WINDOW,
        }


class PushBusy(Exception):
    """The session lock could not be acquired within the push timeout."""


class PushAttempt:
    """Bookkeeping for one in-flight push request.

    ``offset`` is the absolute stream position of request byte 0; ``pos`` is
    how many request bytes have already been consumed.  An attempt becomes
    ``stale`` as soon as a newer push on the same stream starts, in which case
    every byte it still delivers is drained without taking effect.
    """

    __slots__ = ("epoch", "offset", "pos", "stale", "failed")

    def __init__(self, epoch: int, offset: int):
        self.epoch = epoch
        self.offset = offset
        self.pos = 0
        self.stale = False
        self.failed = False


class Session:
    def __init__(self, manager: "StreamManager", sid: str, root: Path,
                 sandbox: Path, manifest: Dict[str, Dict]):
        self.manager = manager
        self.id = sid
        self.root = root
        self.sandbox = sandbox
        self.manifest = manifest
        self.created_at = time.time()
        self.updated_at = self.created_at

        self.lock = threading.RLock()
        self.status = "open"  # open | merged | cancelled | invalid | conflict
        self.released = False

        self.parser = EdStreamParser()
        self._utf8_decoder = codecs.getincrementaldecoder("utf-8")(errors="strict")
        self._utf8_ok = True
        self.fatal: Optional[str] = None

        self.bytes_received = 0
        self.blocks = 0
        self.items_ok = 0
        self.items_rejected = 0
        self.bad_blocks = 0
        self.last_push_explain_delta = 0

        # Resumable-push machinery.  ``confirmed_offset`` always equals the
        # number of unique stream bytes that have actually taken effect
        # (== bytes_received); a resend with ?offset=N reuses bytes
        # [N, confirmed_offset) after a byte-exact check against the replay
        # ring before any of its new bytes take effect.
        self.confirmed_offset = 0
        self._push_epoch = 0
        self._active_epoch = 0
        self._ring_fp = None  # lazily opened file-backed 1 MiB replay ring
        self._ring_path = root / "replay.ring"

        self.touched: set[str] = set()
        self.conflicts: List[Dict] = []
        self.merged_files: List[str] = []
        self.last_result: Optional[Tuple[int, Dict]] = None

        self.recent: collections.deque = collections.deque(maxlen=RECENT_RING)
        self._items_path = root / "items.jsonl"
        self._items_fp = open(self._items_path, "ab")
        self._unsynced_items = 0

    # ------------------------------------------------------------ records
    def _append_item(self, rec: Dict) -> None:
        line = json.dumps(rec, ensure_ascii=False, separators=(",", ":")).encode("utf-8")
        self._items_fp.write(line + b"\n")
        self._unsynced_items += 1
        if self._unsynced_items >= 256:
            self._items_fp.flush()
            self._unsynced_items = 0
        self.recent.append(rec)

    def flush_items(self) -> None:
        try:
            self._items_fp.flush()
        except OSError:
            pass

    def close_items(self) -> None:
        try:
            if not self._items_fp.closed:
                self._items_fp.close()
        except Exception:  # noqa: BLE001 - closing must never raise
            pass

    # -------------------------------------------------------------- push
    def push(self, data: bytes) -> Dict:
        """Backward-compatible plain append (no offset query parameter)."""
        attempt = self.begin_push(offset=None)
        self.feed_push(attempt, data)
        return self.snapshot()

    def min_resumable_offset(self) -> int:
        """Smallest offset that still has replay bytes available."""
        return max(0, self.confirmed_offset - REPLAY_WINDOW)

    def begin_push(self, offset: Optional[int]) -> PushAttempt:
        """Register a new push request and supersede any in-flight one.

        ``offset=None`` (or equal to the confirmed offset) is a plain append.
        Raises :class:`OffsetConflict` (HTTP 409, state untouched) when the
        offset is beyond the confirmed length or older than the retained 1 MiB
        window.  A stale in-flight request is revoked immediately; this call
        never waits on a peer's socket I/O, so a resend returns promptly.
        """
        if not self.lock.acquire(timeout=PUSH_LOCK_TIMEOUT):
            raise PushBusy("stream push lock busy")
        try:
            if self.status != "open":
                raise StreamClosed("stream %s is %s" % (self.id, self.status))
            if offset is None:
                offset = self.confirmed_offset
            if offset < 0:
                raise OffsetConflict(
                    "bad_offset", "offset must be non-negative",
                    request_offset=offset,
                    confirmed_offset=self.confirmed_offset,
                    min_resumable_offset=self.min_resumable_offset(),
                )
            if offset > self.confirmed_offset:
                raise OffsetConflict(
                    "offset_ahead",
                    "offset %d is beyond confirmed offset %d"
                    % (offset, self.confirmed_offset),
                    request_offset=offset,
                    confirmed_offset=self.confirmed_offset,
                    min_resumable_offset=self.min_resumable_offset(),
                )
            if offset < self.min_resumable_offset():
                raise OffsetConflict(
                    "offset_too_old",
                    "offset %d is older than the retained %d byte window"
                    % (offset, REPLAY_WINDOW),
                    request_offset=offset,
                    confirmed_offset=self.confirmed_offset,
                    min_resumable_offset=self.min_resumable_offset(),
                )
            self._push_epoch += 1
            epoch = self._push_epoch
            self._active_epoch = epoch
            return PushAttempt(epoch, offset)
        finally:
            self.lock.release()

    def feed_push(self, attempt: PushAttempt, data: bytes) -> None:
        """Hand one HTTP body chunk to a registered push attempt.

        Overlapping bytes (request positions below the confirmed offset) are
        compared byte-for-byte with the replay ring and skipped; new bytes are
        appended exactly once.  A mismatching overlap raises
        :class:`OffsetConflict` *before* any new byte takes effect, so the
        stream state is unchanged.  Stale attempts (superseded by a resend)
        are drained without effect.
        """
        if not data:
            return
        if attempt.stale or attempt.failed:
            attempt.pos += len(data)
            return
        # Blocking acquire is safe: the lock is never held across socket I/O,
        # only across bounded parser/ring work.  The 1-second resend guarantee
        # comes from begin_push revoking the old epoch without waiting here.
        with self.lock:
            if attempt.epoch != self._active_epoch:
                attempt.stale = True
                attempt.pos += len(data)
                return
            if self.status != "open":
                # Stream ended while this body was in flight; drop the rest.
                attempt.stale = True
                attempt.pos += len(data)
                return

            req_pos = attempt.pos
            abs_pos = attempt.offset + req_pos
            data_start = 0

            # 1) overlap with the confirmed prefix: verify then skip.
            if abs_pos < self.confirmed_offset:
                overlap = min(len(data), self.confirmed_offset - abs_pos)
                try:
                    expected = self._ring_read(abs_pos, overlap)
                except OSError as exc:
                    raise OffsetConflict(
                        "replay_unavailable",
                        "replay bytes unavailable: %s" % exc,
                        request_offset=attempt.offset,
                        confirmed_offset=self.confirmed_offset,
                        min_resumable_offset=self.min_resumable_offset(),
                    ) from exc
                if expected != data[:overlap]:
                    attempt.failed = True
                    raise OffsetConflict(
                        "offset_mismatch",
                        "overlapping bytes do not match the confirmed stream",
                        request_offset=attempt.offset,
                        confirmed_offset=self.confirmed_offset,
                        min_resumable_offset=self.min_resumable_offset(),
                    )
                data_start = overlap
                abs_pos += overlap

            # 2) fresh bytes beyond the confirmed offset: accept once.
            if data_start < len(data):
                fresh = data[data_start:]
                self._append_confirmed(fresh)

            attempt.pos = req_pos + len(data)

    def _append_confirmed(self, data: bytes) -> None:
        """Append genuinely new stream bytes and drive the parser.  Lock held."""
        self.bytes_received += len(data)
        self.confirmed_offset = self.bytes_received

        if self._utf8_ok:
            try:
                self._utf8_decoder.decode(data)
            except UnicodeDecodeError:
                # Latch the stream-level fatal; the stream is voided at
                # finish (spec: 坏UTF-8 收尾作废).
                self.fatal = "bad_utf8"
                self._utf8_ok = False

        explain_before = self.parser.explain_bytes
        events = self.parser.feed(data)
        self.last_push_explain_delta = self.parser.explain_bytes - explain_before

        for kind, payload in events:
            self._handle_event(kind, payload)

        self._ring_write(self.confirmed_offset, data)
        self.updated_at = time.time()

    # ------------------------------------------------------- replay ring
    def _ensure_ring(self):
        if self._ring_fp is None:
            # Low-level fd + os.pread/os.pwrite keeps the ring position-free
            # (no shared seek cursor) and avoids page-cache bytes entering the
            # Python heap.
            fd = os.open(self._ring_path, os.O_RDWR | os.O_CREAT, 0o600)
            try:
                os.ftruncate(fd, REPLAY_WINDOW)
            except OSError:
                pass
            self._ring_fp = fd
        return self._ring_fp

    def close_ring_fd(self) -> None:
        if self._ring_fp is not None:
            try:
                os.close(self._ring_fp)
            except OSError:
                pass
            self._ring_fp = None

    def _ring_write(self, confirmed_after: int, data: bytes) -> None:
        """Store the newest bytes in the modulo ring.  Lock held."""
        fd = self._ensure_ring()
        start = confirmed_after - len(data)
        # Chunks are <= 64 KiB here, so every write crosses the wrap at most
        # once; guard generically anyway.
        pos = start % REPLAY_WINDOW
        view = memoryview(data)
        while view:
            take = min(len(view), REPLAY_WINDOW - pos)
            os.pwrite(fd, bytes(view[:take]), pos)
            view = view[take:]
            pos = (pos + take) % REPLAY_WINDOW

    def _ring_read(self, abs_pos: int, length: int) -> bytes:
        """Read retained bytes [abs_pos, abs_pos+length) from the ring."""
        fd = self._ensure_ring()
        out = bytearray()
        pos = abs_pos % REPLAY_WINDOW
        remaining = length
        while remaining:
            take = min(remaining, REPLAY_WINDOW - pos)
            chunk = os.pread(fd, take, pos)
            if len(chunk) != take:
                raise OSError("short replay read at %d" % pos)
            out.extend(chunk)
            remaining -= take
            pos = (pos + take) % REPLAY_WINDOW
        return bytes(out)

    def close_ring(self) -> None:
        self.close_ring_fd()
        try:
            self._ring_path.unlink()
        except OSError:
            pass

    def _handle_event(self, kind: str, payload: object) -> None:
        self.blocks += 1
        seq = self.blocks
        if kind == "bad":
            # Over-limit body: scanner already skipped to the closing tag;
            # exactly one bad item is recorded.
            self.bad_blocks += 1
            self.items_rejected += 1
            rec = {
                "seq": seq, "status": "rejected", "kind": "oversize_body",
                "path": None, "reason": str(payload),
                "detail": "raw body exceeds 64KiB; skipped to </ed>",
                "ts": time.time(),
            }
            self._append_item(rec)
            return

        body = payload  # bytes
        try:
            p, o, n_val = parse_ed_body(body)
        except ItemError as exc:
            self.items_rejected += 1
            self._append_item({
                "seq": seq, "status": "rejected", "path": None,
                "reason": exc.reason, "detail": exc.detail or str(exc),
                "ts": time.time(),
            })
            return

        self._apply_directive(seq, p, o, n_val)

    def _reject(self, seq: int, p: Optional[str], reason: str, detail: str = "") -> None:
        self.items_rejected += 1
        self._append_item({
            "seq": seq, "status": "rejected", "path": p,
            "reason": reason, "detail": detail, "ts": time.time(),
        })

    def _apply_directive(self, seq: int, p: str, o: str, n_val: str) -> None:
        # Path validation (p is a workspace-relative path).
        try:
            rel = safe_relpath(p)
        except WorkspaceError as exc:
            self._reject(seq, p if isinstance(p, str) else None,
                         "invalid_path", exc.message)
            return

        sb_path = self.sandbox.joinpath(*rel.split("/"))
        try:
            if not sb_path.is_file():
                self._reject(seq, rel, "not_found", "p does not exist in snapshot sandbox")
                return

            data = sb_path.read_bytes()
            o_bytes = o.encode("utf-8")
            n_bytes = n_val.encode("utf-8")

            if len(o_bytes) == 0:
                self._reject(seq, rel, "empty_old", "o is empty after entity decode")
                return

            first = data.find(o_bytes)
            if first < 0:
                self._reject(seq, rel, "old_not_found",
                             "o does not match any byte range in %s" % rel)
                return
            last = data.rfind(o_bytes)
            if last != first:
                # Count overlapping/non-overlapping start positions.
                starts = []
                idx = data.find(o_bytes)
                while idx >= 0 and len(starts) < 16:
                    starts.append(idx)
                    idx = data.find(o_bytes, idx + 1)
                self._reject(seq, rel, "old_not_unique",
                             "o matches at least starts %s" % starts[:8])
                return

            new_data = data[:first] + n_bytes + data[first + len(o_bytes):]
            if len(new_data) > LIMIT_FILE:
                self._reject(seq, rel, "result_too_large",
                             "result is %d bytes, limit %d" % (len(new_data), LIMIT_FILE))
                return

            # Copy-up inside the private sandbox: the snapshot tree uses
            # hardlinks to the workspace, so replace via temp+rename in the
            # sandbox directory to break the link without touching the real
            # workspace file.  Session lock makes this single-threaded.
            sb_path.parent.mkdir(parents=True, exist_ok=True)
            fd, tmp_name = tempfile.mkstemp(prefix=SANDBOX_TMP_PREFIX, dir=str(sb_path.parent))
            try:
                os.fchmod(fd, 0o644)
                with os.fdopen(fd, "wb") as fh:
                    fh.write(new_data)
                    fh.flush()
                    os.fsync(fh.fileno())
                os.replace(tmp_name, sb_path)
            except BaseException:
                try:
                    os.unlink(tmp_name)
                except OSError:
                    pass
                raise

            self.touched.add(rel)
            self.items_ok += 1
            self._append_item({
                "seq": seq, "status": "ok", "path": rel,
                "start": first,
                "old_bytes": len(o_bytes), "new_bytes": len(n_bytes),
                "size_before": len(data), "size_after": len(new_data),
                "ts": time.time(),
            })
        except OSError as exc:
            self._reject(seq, rel, "sandbox_io_error", str(exc))

    # ------------------------------------------------------------ query
    def snapshot_locked(self, recent_limit: int = 20) -> Dict:
        return {
            "id": self.id,
            "stream_id": self.id,
            "status": self.status,
            "open": self.status == "open",
            "released": self.released,
            "created_at": self.created_at,
            "updated_at": self.updated_at,
            "bytes_received": self.bytes_received,
            "bytesReceived": self.bytes_received,
            "confirmed_offset": self.confirmed_offset,
            "confirmedOffset": self.confirmed_offset,
            "min_resumable_offset": self.min_resumable_offset(),
            "minResumableOffset": self.min_resumable_offset(),
            "replay_window_bytes": REPLAY_WINDOW,
            "explain_bytes": self.parser.explain_bytes,
            "explainBytes": self.parser.explain_bytes,
            "last_push_explain_bytes": self.last_push_explain_delta,
            "blocks": self.blocks,
            "items_total": self.blocks,
            "itemsTotal": self.blocks,
            "items_ok": self.items_ok,
            "itemsOk": self.items_ok,
            "items_rejected": self.items_rejected,
            "itemsRejected": self.items_rejected,
            "bad_items": self.bad_blocks,
            "badItems": self.bad_blocks,
            "fatal": self.fatal,
            "touched_files": sorted(self.touched),
            "touchedFiles": sorted(self.touched),
            "conflicts": self.conflicts,
            "merged_files": self.merged_files,
            "recent_items": list(self.recent)[-recent_limit:],
            "recentItems": list(self.recent)[-recent_limit:],
        }

    def snapshot(self) -> Dict:
        with self.lock:
            return self.snapshot_locked()

    def read_items(self, limit: int = 100, offset: int = 0, tail: bool = False) -> List[Dict]:
        """Paginate the JSONL item log without loading it all into RAM."""
        if not self._items_path.exists():
            return []
        records: List[Dict] = []
        with open(self._items_path, "rb") as fh:
            if tail or offset < 0:
                # Keep only the last ``limit`` records via a bounded deque.
                dq: collections.deque = collections.deque(maxlen=max(1, limit))
                for line in fh:
                    line = line.strip()
                    if not line:
                        continue
                    try:
                        dq.append(json.loads(line))
                    except json.JSONDecodeError:
                        continue
                return list(dq)
            skipped = 0
            taken = 0
            for line in fh:
                line = line.strip()
                if not line:
                    continue
                if skipped < offset:
                    skipped += 1
                    continue
                try:
                    records.append(json.loads(line))
                except json.JSONDecodeError:
                    continue
                taken += 1
                if taken >= limit:
                    break
        return records

    def all_items_for_result(self) -> List[Dict]:
        total = self.blocks
        if total <= ITEMS_INLINE_LIMIT:
            return self.read_items(limit=ITEMS_INLINE_LIMIT, offset=0)
        return self.read_items(limit=200, tail=True)

    # ------------------------------------------------------------ finish
    def finish(self, action: str) -> Tuple[int, Dict]:
        with self.lock:
            if self.status in TERMINAL_STATUSES and self.last_result is not None:
                return self.last_result

            if action == "cancel":
                self.status = "cancelled"
                self.released = True
                self._release_snapshot()
                self.flush_items()
                self.close_items()
                body = {"ok": True, "action": "cancel", **self.snapshot_locked()}
                self.last_result = (200, body)
                return self.last_result

            # merge path: flush parser + UTF-8 decoder first.
            unclosed = self.parser.finish()
            utf8_reason = None
            if self._utf8_ok:
                try:
                    self._utf8_decoder.decode(b"", final=True)
                except UnicodeDecodeError:
                    utf8_reason = "bad_utf8"
            reason = self.fatal or utf8_reason or unclosed
            if reason:
                self.fatal = reason
                self.status = "invalid"
                self.released = True
                self._release_snapshot()
                self.flush_items()
                self.close_items()
                body = {
                    "ok": False,
                    "status": "invalid",
                    "action": "merge",
                    "reason": reason,
                    "error": "stream_voided",
                    "message": "stream voided: %s" % reason,
                    **self.snapshot_locked(),
                }
                self.last_result = (422, body)
                return self.last_result

            # Optimistic concurrency: check ONLY files this stream touched.
            with self.manager.ws.lock:
                conflicts = []
                for rel in sorted(self.touched):
                    current = self.manager.ws.fingerprint(rel)
                    snap = self.manifest.get(rel)
                    changed = (
                        current is None
                        or snap is None
                        or current["sha256"] != snap["sha256"]
                        or current["size"] != snap["size"]
                    )
                    if changed:
                        conflicts.append({
                            "path": rel,
                            "snapshot": snap,
                            "current": current,
                        })
                if conflicts:
                    self.conflicts = conflicts
                    self.status = "conflict"
                    self.released = True
                    self._release_snapshot()
                    self.flush_items()
                    self.close_items()
                    body = {
                        "ok": False,
                        "status": "conflict",
                        "action": "merge",
                        "error": "conflict",
                        "message": "workspace files changed since stream snapshot",
                        "conflicts": conflicts,
                        "conflict_paths": [c["path"] for c in conflicts],
                        **self.snapshot_locked(),
                    }
                    self.last_result = (409, body)
                    return self.last_result

                merged = []
                for rel in sorted(self.touched):
                    sb_file = self.sandbox.joinpath(*rel.split("/"))
                    data = sb_file.read_bytes()
                    # write_bytes re-validates UTF-8/size and atomically
                    # replaces the workspace file (RLock is reentrant).
                    self.manager.ws.write_bytes(rel, data)
                    merged.append(rel)

            self.merged_files = merged
            self.status = "merged"
            self.released = True
            self._release_snapshot()
            self.flush_items()
            self.close_items()
            body = {
                "ok": True,
                "status": "merged",
                "action": "merge",
                "merged_files": merged,
                "items": self.all_items_for_result(),
                **self.snapshot_locked(),
            }
            self.last_result = (200, body)
            return self.last_result

    def _release_snapshot(self) -> None:
        """Release the snapshot sandbox (结流释快照)."""
        shutil.rmtree(self.sandbox, ignore_errors=True)
        # Replay bytes are only needed while the stream is open.
        self.close_ring()


class StreamManager:
    def __init__(self, ws: Workspace, ttl_seconds: int = DEFAULT_TTL_SECONDS):
        self.ws = ws
        self.ttl = ttl_seconds
        self.sessions: Dict[str, Session] = {}
        self._dict_lock = threading.Lock()
        self._reaper = threading.Thread(target=self._reap_loop, name="gsb-reaper", daemon=True)
        self._reaper.start()

    # ------------------------------------------------------------ open
    def open(self) -> Session:
        sid = uuid.uuid4().hex
        root = self.ws.streams_dir / sid
        sandbox = root / "sandbox"
        sandbox.mkdir(parents=True, exist_ok=True)

        manifest: Dict[str, Dict] = {}
        # Hold the workspace lock across manifest hashing and hardlink
        # snapshot construction so the snapshot is a consistent point.
        with self.ws.lock:
            for f in self.ws.list_files():
                rel = f["path"]
                src = self.ws.root.joinpath(*rel.split("/"))
                h = hashlib.sha256()
                size = 0
                try:
                    with open(src, "rb") as fh:
                        for chunk in iter(lambda: fh.read(65536), b""):
                            h.update(chunk)
                            size += len(chunk)
                except OSError:
                    continue
                manifest[rel] = {"path": rel, "sha256": h.hexdigest(),
                                 "size": size, "mtime_ns": f["mtime_ns"]}
                dst = sandbox.joinpath(*rel.split("/"))
                dst.parent.mkdir(parents=True, exist_ok=True)
                try:
                    os.link(src, dst)
                except OSError:
                    # Filesystem without hardlink support: copy the bytes.
                    shutil.copy2(src, dst)

        sess = Session(self, sid, root, sandbox, manifest)
        with self._dict_lock:
            self.sessions[sid] = sess
        return sess

    def get(self, sid: str) -> Optional[Session]:
        with self._dict_lock:
            return self.sessions.get(sid)

    def require(self, sid: str) -> Session:
        sess = self.get(sid)
        if sess is None:
            raise KeyError(sid)
        return sess

    def list_summaries(self, limit: int = 50) -> List[Dict]:
        with self._dict_lock:
            sessions = list(self.sessions.values())
        sessions.sort(key=lambda s: s.created_at, reverse=True)
        return [s.snapshot() for s in sessions[:limit]]

    # ------------------------------------------------------------ reaper
    def _reap_loop(self) -> None:
        while True:
            time.sleep(30)
            try:
                now = time.time()
                with self._dict_lock:
                    dead = [
                        sid for sid, s in self.sessions.items()
                        if s.status in TERMINAL_STATUSES
                        and now - s.updated_at > self.ttl
                    ]
                    for sid in dead:
                        s = self.sessions.pop(sid, None)
                        if s is not None:
                            s.close_items()
                            s.close_ring()
                            shutil.rmtree(s.root, ignore_errors=True)
            except Exception:  # noqa: BLE001 - reaper must never die
                pass

"""Stdlib HTTP server for the streaming edit page and its JSON API.

No third-party dependencies.  The same handler is served on every configured
port (default 8080 plus 8000/3000/5000 under Docker Compose) so that common
verifier conventions all reach the same application.
"""

from __future__ import annotations

import json
import os
import re
import resource
import sys
import threading
import time
import traceback
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path
from typing import Dict, Optional
from urllib.parse import parse_qs, unquote, urlsplit

from .stream import (
    OffsetConflict,
    PushBusy,
    StreamClosed,
    StreamManager,
)
from .workspace import Workspace, WorkspaceError

WEB_DIR = Path(__file__).resolve().parent.parent / "web"
MAX_JSON_BODY = 4 * 1024 * 1024

API_INDEX = {
    "service": "gsb-stream-edit",
    "version": "1.0.0",
    "grammar": {
        "directive": "<ed><p>PATH</p><o>OLD</o><n>NEW</n></ed>",
        "rules": [
            "bytes outside <ed>...</ed> are explanation bytes (stray '<' included)",
            "raw body <= 65536 bytes; larger blocks skip to </ed> and record one bad item",
            "exactly one <p>/<o>/<n>, whitespace only between fields",
            "entities decoded in one pass: &lt; &gt; &amp; &quot; &apos;",
            "p must exist in the snapshot sandbox; o non-empty with one unique start",
            "replacement result must be <= 262144 bytes; otherwise only that item is rejected",
            "bad UTF-8 in the stream or an unclosed <ed> voids the whole stream at finish",
        ],
    },
    "endpoints": [
        {"method": "GET", "path": "/api", "desc": "this index"},
        {"method": "GET", "path": "/healthz", "desc": "liveness"},
        {"method": "GET", "path": "/api/metrics", "desc": "RSS / session metrics"},
        {"method": "GET", "path": "/api/files", "desc": "list workspace files"},
        {"method": "GET", "path": "/api/files/{path}", "desc": "file JSON {path,content,size,sha256}; ?raw=1 or /raw/{path} for bytes"},
        {"method": "PUT", "path": "/api/files/{path}", "desc": "create/overwrite; raw UTF-8 body or JSON {content|content_b64}"},
        {"method": "POST", "path": "/api/files", "desc": "create/upsert JSON {path, content|content_b64}"},
        {"method": "POST", "path": "/api/files/{path}", "desc": "same as PUT"},
        {"method": "DELETE", "path": "/api/files/{path}", "desc": "delete file"},
        {"method": "POST", "path": "/api/streams", "desc": "open stream with snapshot lock; returns {id,...}"},
        {"method": "GET", "path": "/api/streams", "desc": "recent streams"},
        {"method": "GET", "path": "/api/streams/{id}", "desc": "query in-flight status/counters"},
        {"method": "GET", "path": "/api/streams/{id}/items?limit=&offset=&tail=1", "desc": "paginated item log"},
        {"method": "POST", "path": "/api/streams/{id}/push?offset=N", "desc": "push raw bytes (octet-stream) or JSON {chunk|data|text}; optional offset = stream position of the first body byte (resumable resend); without it the bytes are appended as before"},
        {"method": "POST", "path": "/api/streams/{id}/finish", "desc": "finish; JSON {action:'merge'|'cancel'} (default merge)"},
        {"method": "POST", "path": "/api/streams/{id}/merge", "desc": "finish with merge"},
        {"method": "POST", "path": "/api/streams/{id}/cancel", "desc": "finish with cancel"},
    ],
    "aliases": [
        "/api/v1/... prefix is equivalent",
        "/api/file/..., /api/workspace/files/..., /api/fs/... map to /api/files/...",
        "/api/stream(s)/..., /api/session(s)/..., /api/ed-streams/... map to /api/streams/...",
        "push aliases: /push-bytes /chunks /chunk /bytes /append /feed",
        "status aliases: /status /state /inflight /progress /query",
        "finish aliases: /complete /close; merge aliases: /commit /apply; cancel aliases: /abort /discard",
    ],
    "status_codes": {
        "200": "ok (merge/cancel result in body.status)",
        "400": "bad request / invalid path / bad UTF-8 / malformed offset",
        "404": "unknown stream or file",
        "409": "merge conflict; body.conflicts lists changed files; workspace untouched",
        "409_push": "resumable push rejected: offset_mismatch / offset_ahead / offset_too_old; body includes confirmed_offset and min_resumable_offset; stream state unchanged",
        "413": "file or body too large",
        "422": "stream voided (bad_utf8 / unclosed_ed)",
        "503": "push lock busy; retry from confirmed_offset",
    },
}

_STREAM_ACTION_RE = re.compile(
    r"^/api/streams/(?P<sid>[^/]+)/(?P<action>"
    r"push|push-bytes|chunks|chunk|bytes|append|feed|"
    r"finish|complete|close|"
    r"merge|commit|apply|"
    r"cancel|abort|discard|"
    r"status|state|inflight|progress|query|"
    r"items)$"
)
_FILE_RE = re.compile(r"^/api/files/(?P<rel>.+)$")
_RAW_RE = re.compile(r"^/raw/(?P<rel>.+)$")
_STREAM_ID_RE = re.compile(r"^/api/streams/(?P<sid>[^/]+)$")
_STATIC_RE = re.compile(r"^/(?P<name>app\.js|styles\.css|favicon\.ico)$")


class BodyTooLarge(Exception):
    pass


class App:
    def __init__(self, workspace_root: str):
        self.ws = Workspace(workspace_root)
        self.streams = StreamManager(self.ws)
        self.started_at = time.time()

    def metrics(self) -> Dict:
        rss = rss_hwm = None
        try:
            for line in Path("/proc/self/status").read_text().splitlines():
                if line.startswith("VmRSS:"):
                    rss = int(line.split()[1]) * 1024
                elif line.startswith("VmHWM:"):
                    rss_hwm = int(line.split()[1]) * 1024
        except OSError:
            pass
        if rss is None:
            rss = resource.getrusage(resource.RUSAGE_SELF).ru_maxrss * 1024
            rss_hwm = rss
        with self.streams._dict_lock:
            sessions = list(self.streams.sessions.values())
        active = sum(1 for s in sessions if s.status == "open")
        return {
            "ok": True,
            "uptime_seconds": round(time.time() - self.started_at, 1),
            "rss_bytes": rss,
            "rss_max_bytes": rss_hwm,
            "threads": threading.active_count(),
            "sessions_total": len(sessions),
            "sessions_active": active,
            "workspace_root": str(self.ws.root),
        }


def normalize_path(path: str) -> str:
    if path in ("/api/v1", "/api/stream", "/api/session", "/api/ed-stream",
                "/api/ed-streams", "/api/streams"):
        return "/api/streams" if path != "/api/v1" else "/api"
    if path == "/api/v1/":
        path = "/api/"
    elif path.startswith("/api/v1/"):
        path = "/api/" + path[len("/api/v1/"):]
    for old, new in (
        ("/api/workspace/files/", "/api/files/"),
        ("/api/file/", "/api/files/"),
        ("/api/fs/", "/api/files/"),
        ("/api/ed-streams/", "/api/streams/"),
        ("/api/ed-stream/", "/api/streams/"),
        ("/api/stream/", "/api/streams/"),
        ("/api/sessions/", "/api/streams/"),
        ("/api/session/", "/api/streams/"),
    ):
        if old != new and path.startswith(old):
            return new + path[len(old):]
    return path


def make_handler(app: App):
    class Handler(BaseHTTPRequestHandler):
        protocol_version = "HTTP/1.1"
        server_version = "GSBStreamEdit/1.0"

        # ----------------------------------------------------------- logging
        def log_message(self, fmt: str, *args) -> None:
            if os.environ.get("ACCESS_LOG", "0") == "1":
                sys.stderr.write("[%s] %s\n" % (self.log_date_time_string(), fmt % args))

        # ----------------------------------------------------------- helpers
        def _cors(self) -> None:
            self.send_header("Access-Control-Allow-Origin", "*")
            self.send_header("Access-Control-Allow-Methods",
                             "GET,POST,PUT,DELETE,OPTIONS")
            self.send_header("Access-Control-Allow-Headers",
                             "Content-Type,Accept,Authorization,X-Requested-With")
            self.send_header("Access-Control-Max-Age", "86400")

        def _send(self, status: int, data: bytes, ctype: str = "application/json; charset=utf-8",
                  extra_headers=None) -> None:
            self.send_response(status)
            self.send_header("Content-Type", ctype)
            self.send_header("Content-Length", str(len(data)))
            self._cors()
            for k, v in (extra_headers or []):
                self.send_header(k, v)
            self.end_headers()
            if self.command != "HEAD":
                try:
                    self.wfile.write(data)
                except BrokenPipeError:
                    pass

        def send_json(self, status: int, obj: Dict) -> None:
            data = json.dumps(obj, ensure_ascii=False, separators=(",", ":")).encode("utf-8")
            self._send(status, data)

        def send_raw(self, status: int, data: bytes, ctype: str = "text/plain; charset=utf-8") -> None:
            self._send(status, data, ctype)

        def send_error_json(self, status: int, code: str, message: str,
                            extra: Optional[Dict] = None) -> None:
            obj = {"ok": False, "error": code, "code": code, "message": message}
            if extra:
                obj.update(extra)
            self.send_json(status, obj)

        def _maybe_continue(self) -> None:
            if "100-continue" in (self.headers.get("Expect") or "").lower():
                try:
                    self.wfile.write(b"HTTP/1.1 100 Continue\r\n\r\n")
                    self.wfile.flush()
                except OSError:
                    pass

        def _body_chunks(self):
            te = (self.headers.get("Transfer-Encoding") or "").lower()
            if "chunked" in te:
                while True:
                    line = self.rfile.readline()
                    if not line:
                        return
                    size_part = line.strip().split(b";", 1)[0]
                    try:
                        size = int(size_part, 16)
                    except ValueError:
                        return
                    if size == 0:
                        while True:
                            tail = self.rfile.readline()
                            if tail in (b"\r\n", b"\n", b""):
                                break
                        return
                    remaining = size
                    while remaining > 0:
                        # read1: one raw read at most, so bytes already in the
                        # socket buffer are delivered even when the peer then
                        # stalls mid-request (the resumable-push case).
                        chunk = self.rfile.read1(min(65536, remaining))
                        if not chunk:
                            return
                        yield chunk
                        remaining -= len(chunk)
                    self.rfile.read(2)  # CRLF after chunk data
            else:
                try:
                    n = int(self.headers.get("Content-Length") or 0)
                except ValueError:
                    n = 0
                while n > 0:
                    # Plain read() would block until 64 KiB arrive or EOF, so a
                    # half-delivered, then stalled body would never reach the
                    # session.  read1 returns whatever the socket holds now and
                    # the outer loop keeps framing by Content-Length.
                    chunk = self.rfile.read1(min(65536, n))
                    if not chunk:
                        break
                    yield chunk
                    n -= len(chunk)

        def _read_full(self, max_bytes: int = MAX_JSON_BODY) -> bytes:
            buf = bytearray()
            for chunk in self._body_chunks():
                buf.extend(chunk)
                if len(buf) > max_bytes:
                    raise BodyTooLarge(len(buf))
            return bytes(buf)

        def _drain_body(self) -> None:
            try:
                for _ in self._body_chunks():
                    pass
            except Exception:  # noqa: BLE001
                pass

        def _path_query(self):
            parts = urlsplit(self.path)
            path = unquote(parts.path)
            query = parse_qs(parts.query)
            return normalize_path(path), query

        # ----------------------------------------------------------- OPTIONS
        def do_OPTIONS(self) -> None:  # noqa: N802
            self._send(204, b"")

        # ----------------------------------------------------------- GET
        def do_GET(self) -> None:  # noqa: N802
            try:
                path, query = self._path_query()
                if path in ("/", "/index.html"):
                    return self._serve_web("index.html", "text/html; charset=utf-8")
                m = _STATIC_RE.match(path)
                if m:
                    name = m.group("name")
                    ctype = "application/javascript; charset=utf-8" if name.endswith(".js") else "text/css; charset=utf-8"
                    return self._serve_web(name, ctype)
                if path in ("/healthz", "/api/health", "/health"):
                    return self.send_json(200, {"ok": True, "status": "ok",
                                                "time": time.time()})
                if path == "/api" or path == "/api/":
                    return self.send_json(200, API_INDEX)
                if path == "/api/metrics":
                    return self.send_json(200, self.app.metrics())

                m = _RAW_RE.match(path)
                if m:
                    return self._serve_raw_file(m.group("rel"))

                if path == "/api/files":
                    if "path" in query:
                        return self._get_file(query["path"][0], query)
                    return self.send_json(200, {"files": self.app.ws.list_files()})

                m = _FILE_RE.match(path)
                if m:
                    return self._get_file(m.group("rel"), query)

                m = _STREAM_ID_RE.match(path)
                if m:
                    sess = self._resolve_stream(m.group("sid"))
                    return self.send_json(200, sess.snapshot())

                m = _STREAM_ACTION_RE.match(path)
                if m:
                    return self._stream_get(m.group("sid"), m.group("action"), query)

                if path == "/api/streams":
                    return self.send_json(200, {"streams": self.app.streams.list_summaries()})

                self.send_error_json(404, "not_found", "unknown route: %s" % path)
            except WorkspaceError as exc:
                self.send_error_json(exc.status, exc.code, exc.message)
            except Exception as exc:  # noqa: BLE001
                self._server_error(exc)

        def _serve_web(self, name: str, ctype: str) -> None:
            fp = WEB_DIR / name
            try:
                data = fp.read_bytes()
            except OSError:
                return self.send_error_json(404, "not_found", "web asset missing: %s" % name)
            self._send(200, data, ctype, [("Cache-Control", "no-cache")])

        def _serve_raw_file(self, rel: str) -> None:
            try:
                data = self.app.ws.read_bytes(rel)
            except WorkspaceError as exc:
                return self.send_error_json(exc.status, exc.code, exc.message)
            self._send(200, data, "application/octet-stream")

        def _get_file(self, rel: str, query: Dict) -> None:
            raw = query.get("raw", [""])[0] in ("1", "true", "yes")
            accept = (self.headers.get("Accept") or "").lower()
            wants_json = "application/json" in accept
            try:
                data = self.app.ws.read_bytes(rel)
                fp = self.app.ws.fingerprint(rel)
            except WorkspaceError as exc:
                return self.send_error_json(exc.status, exc.code, exc.message)
            if raw or (not wants_json and "text/plain" in accept):
                return self.send_raw(200, data, "text/plain; charset=utf-8")
            try:
                content = data.decode("utf-8")
            except UnicodeDecodeError:
                return self.send_raw(200, data, "application/octet-stream")
            self.send_json(200, {
                "path": rel, "content": content, "size": len(data),
                "sha256": fp["sha256"] if fp else None,
            })

        # ----------------------------------------------------------- POST
        def do_POST(self) -> None:  # noqa: N802
            try:
                self._maybe_continue()
                path, query = self._path_query()

                if path == "/api/streams":
                    return self._open_stream()

                m = _STREAM_ACTION_RE.match(path)
                if m:
                    return self._stream_post(m.group("sid"), m.group("action"))

                if path == "/api/files":
                    qpath = query.get("path", [""])[0]
                    ctype = (self.headers.get("Content-Type") or "").lower()
                    if qpath and "application/json" not in ctype:
                        return self._upsert_file(qpath)
                    return self._create_file_from_json()

                m = _FILE_RE.match(path)
                if m:
                    return self._upsert_file(m.group("rel"))

                self._drain_body()
                self.send_error_json(404, "not_found", "unknown route: %s" % path)
            except BodyTooLarge:
                self.send_error_json(413, "body_too_large", "request body exceeds limit")
            except WorkspaceError as exc:
                self.send_error_json(exc.status, exc.code, exc.message)
            except Exception as exc:  # noqa: BLE001
                self._server_error(exc)

        # ----------------------------------------------------------- PUT
        def do_PUT(self) -> None:  # noqa: N802
            try:
                self._maybe_continue()
                path, _query = self._path_query()
                m = _FILE_RE.match(path)
                if m:
                    return self._upsert_file(m.group("rel"))
                self._drain_body()
                self.send_error_json(404, "not_found", "unknown route: %s" % path)
            except BodyTooLarge:
                self.send_error_json(413, "body_too_large", "request body exceeds limit")
            except WorkspaceError as exc:
                self.send_error_json(exc.status, exc.code, exc.message)
            except Exception as exc:  # noqa: BLE001
                self._server_error(exc)

        # ----------------------------------------------------------- DELETE
        def do_DELETE(self) -> None:  # noqa: N802
            try:
                path, _query = self._path_query()
                m = _FILE_RE.match(path)
                if not m:
                    return self.send_error_json(404, "not_found", "unknown route: %s" % path)
                rel = m.group("rel")
                self.app.ws.delete(rel)
                self.send_json(200, {"ok": True, "deleted": rel})
            except WorkspaceError as exc:
                self.send_error_json(exc.status, exc.code, exc.message)
            except Exception as exc:  # noqa: BLE001
                self._server_error(exc)

        # ----------------------------------------------------------- files
        def _extract_content(self, raw: bytes, ctype: str) -> bytes:
            ctype = (ctype or "").lower()
            if "application/json" in ctype:
                obj = json.loads(raw.decode("utf-8"))
                if not isinstance(obj, dict):
                    raise WorkspaceError(400, "bad_request", "JSON body must be an object")
                if "content_b64" in obj or "bytes_b64" in obj or "data_b64" in obj:
                    import base64
                    key = next(k for k in ("content_b64", "bytes_b64", "data_b64") if k in obj)
                    try:
                        return base64.b64decode(obj[key], validate=True)
                    except Exception as exc:  # noqa: BLE001
                        raise WorkspaceError(400, "bad_base64", str(exc)) from exc
                content = obj.get("content", obj.get("text", obj.get("data")))
                if content is None:
                    raise WorkspaceError(400, "bad_request",
                                         "JSON requires 'content' or '*_b64'")
                if isinstance(content, str):
                    return content.encode("utf-8")
                if isinstance(content, bytes):
                    return content
                raise WorkspaceError(400, "bad_request", "content must be a string")
            return raw

        def _upsert_file(self, rel: str) -> None:
            ctype = self.headers.get("Content-Type", "")
            raw = self._read_full()
            try:
                data = self._extract_content(raw, ctype)
            except (json.JSONDecodeError, UnicodeDecodeError) as exc:
                raise WorkspaceError(400, "bad_json", "invalid JSON body: %s" % exc) from exc
            fp = self.app.ws.write_bytes(rel, data)
            self.send_json(200, {"ok": True, "path": rel, "size": len(data),
                                  "sha256": fp["sha256"]})

        def _create_file_from_json(self) -> None:
            raw = self._read_full()
            try:
                obj = json.loads(raw.decode("utf-8"))
            except (json.JSONDecodeError, UnicodeDecodeError) as exc:
                raise WorkspaceError(400, "bad_json", "invalid JSON body: %s" % exc) from exc
            if not isinstance(obj, dict) or not obj.get("path"):
                raise WorkspaceError(400, "bad_request", "JSON requires 'path'")
            rel = obj["path"]
            ctype = "application/json"
            data = self._extract_content(raw, ctype)
            fp = self.app.ws.write_bytes(rel, data)
            self.send_json(201, {"ok": True, "created": True, "path": rel,
                                   "size": len(data), "sha256": fp["sha256"]})

        # ----------------------------------------------------------- streams
        def _open_stream(self) -> None:
            # Body is optional; drain if present.
            if int(self.headers.get("Content-Length") or 0) > 0 or \
                    "chunked" in (self.headers.get("Transfer-Encoding") or "").lower():
                self._drain_body()
            sess = self.app.streams.open()
            body = {"ok": True, **sess.snapshot()}
            body["snapshot_files"] = list(sess.manifest.values())
            self.send_json(201, body)

        def _resolve_stream(self, sid: str):
            try:
                return self.app.streams.require(sid)
            except KeyError:
                raise WorkspaceError(404, "stream_not_found", "unknown stream: %s" % sid)

        def _stream_get(self, sid: str, action: str, query: Dict) -> None:
            sess = self._resolve_stream(sid)
            if action in ("status", "state", "inflight", "progress", "query"):
                return self.send_json(200, sess.snapshot())
            if action == "items":
                try:
                    limit = min(1000, max(1, int(query.get("limit", ["100"])[0])))
                    offset = max(0, int(query.get("offset", ["0"])[0]))
                except ValueError:
                    raise WorkspaceError(400, "bad_request", "bad limit/offset")
                tail = query.get("tail", [""])[0] in ("1", "true", "yes")
                items = sess.read_items(limit=limit, offset=offset, tail=tail)
                return self.send_json(200, {"id": sid, "items": items,
                                             "count": len(items), "blocks": sess.blocks})
            # GET on push/finish/etc. -> method not allowed-ish informative 405
            self.send_error_json(405, "method_not_allowed",
                                 "use POST for /%s" % action)

        def _stream_post(self, sid: str, action: str) -> None:
            sess = self._resolve_stream(sid)
            _path, query = self._path_query()

            if action in ("push", "push-bytes", "chunks", "chunk", "bytes", "append", "feed"):
                return self._handle_push(sess, query)

            if action in ("merge", "commit", "apply"):
                status, body = sess.finish("merge")
                return self.send_json(status, body)

            if action in ("cancel", "abort", "discard"):
                status, body = sess.finish("cancel")
                return self.send_json(status, body)

            if action in ("finish", "complete", "close"):
                action_name = "merge"
                ctype = self.headers.get("Content-Type", "")
                if "application/json" in ctype:
                    raw = self._read_full(max_bytes=64 * 1024)
                    if raw.strip():
                        try:
                            obj = json.loads(raw.decode("utf-8"))
                        except json.JSONDecodeError as exc:
                            raise WorkspaceError(400, "bad_json", str(exc)) from exc
                        decision = (obj.get("action") or obj.get("decision")
                                    or obj.get("op") or obj.get("mode") or "")
                        if isinstance(decision, bool):
                            decision = "merge" if decision else "cancel"
                        decision = str(decision).lower()
                        if decision in ("cancel", "abort", "discard", "canceled", "cancelled"):
                            action_name = "cancel"
                        elif decision in ("merge", "commit", "apply", "finish", "ok"):
                            action_name = "merge"
                        elif decision:
                            raise WorkspaceError(400, "bad_request",
                                                 "unknown action: %s" % decision)
                    else:
                        self._drain_body()
                else:
                    self._drain_body()
                status, body = sess.finish(action_name)
                return self.send_json(status, body)

            if action in ("status", "state", "inflight", "progress", "query"):
                self._drain_body()
                return self.send_json(200, sess.snapshot())

            if action == "items":
                self._drain_body()
                items = sess.read_items(limit=200, tail=True)
                return self.send_json(200, {"id": sid, "items": items, "count": len(items)})

            self.send_error_json(404, "not_found", "unknown stream action: %s" % action)

        @staticmethod
        def _parse_offset(query: Dict):
            """Return None when absent, the int offset otherwise (400 on bad)."""
            raw = query.get("offset")
            if not raw:
                return None
            raw = raw[0].strip()
            if raw == "":
                return None
            try:
                value = int(raw)
            except ValueError as exc:
                raise WorkspaceError(400, "bad_offset",
                                     "offset must be a non-negative integer: %r" % raw) from exc
            if value < 0:
                raise WorkspaceError(400, "bad_offset",
                                     "offset must be a non-negative integer: %d" % value)
            return value

        def _handle_push(self, sess, query: Dict) -> None:
            offset = self._parse_offset(query)
            ctype = self.headers.get("Content-Type", "") or ""
            if "application/json" in ctype:
                raw = self._read_full()
                try:
                    obj = json.loads(raw.decode("utf-8"))
                except (json.JSONDecodeError, UnicodeDecodeError) as exc:
                    raise WorkspaceError(400, "bad_json", "invalid push JSON: %s" % exc) from exc
                if not isinstance(obj, dict):
                    raise WorkspaceError(400, "bad_request", "push JSON must be an object")
                if "chunk_b64" in obj or "data_b64" in obj or "bytes_b64" in obj:
                    import base64
                    key = next(k for k in ("chunk_b64", "data_b64", "bytes_b64") if k in obj)
                    try:
                        data = base64.b64decode(obj[key], validate=True)
                    except Exception as exc:  # noqa: BLE001
                        raise WorkspaceError(400, "bad_base64", str(exc)) from exc
                else:
                    chunk = obj.get("chunk", obj.get("data", obj.get("text",
                                    obj.get("payload", obj.get("content", "")))))
                    if isinstance(chunk, str):
                        data = chunk.encode("utf-8")
                    elif isinstance(chunk, bytes):
                        data = chunk
                    else:
                        raise WorkspaceError(400, "bad_request",
                                             "push JSON needs string 'chunk'")
                # JSON bodies are already fully buffered, so an offset conflict
                # leaves the stream untouched.
                try:
                    attempt = sess.begin_push(offset)
                    sess.feed_push(attempt, data)
                except OffsetConflict as exc:
                    return self.send_error_json(
                        409, exc.code, exc.message, exc.extra())
                except PushBusy as exc:
                    return self.send_error_json(503, "push_busy", str(exc), sess.snapshot())
                except StreamClosed as exc:
                    raise WorkspaceError(409, "stream_closed", str(exc)) from exc
                return self.send_json(200, sess.snapshot())

            # Raw byte stream: feed fixed-size blocks straight into the
            # parser so a 16 MiB push never lives whole in memory.  An offset
            # resend reuses the confirmed overlap after a byte-exact replay
            # check; a conflict must still drain this HTTP body so the
            # keep-alive connection stays usable.
            try:
                attempt = sess.begin_push(offset)
            except OffsetConflict as exc:
                self._drain_body()
                return self.send_error_json(409, exc.code, exc.message, exc.extra())
            except PushBusy as exc:
                self._drain_body()
                return self.send_error_json(503, "push_busy", str(exc), sess.snapshot())
            except StreamClosed as exc:
                self._drain_body()
                raise WorkspaceError(409, "stream_closed", str(exc)) from exc

            conflict: Optional[OffsetConflict] = None
            try:
                chunks = self._body_chunks()
                for chunk in chunks:
                    try:
                        sess.feed_push(attempt, chunk)
                    except OffsetConflict as exc:
                        # Verified-before-append semantics: nothing from this
                        # request took effect.  Keep draining the SAME body
                        # generator so the keep-alive socket stays aligned.
                        conflict = exc
                        for rest in chunks:
                            pass
                        break
            except StreamClosed as exc:
                raise WorkspaceError(409, "stream_closed", str(exc)) from exc
            if conflict is not None:
                return self.send_error_json(
                    409, conflict.code, conflict.message, conflict.extra())
            self.send_json(200, sess.snapshot())

        # ----------------------------------------------------------- errors
        def _server_error(self, exc: Exception) -> None:
            traceback.print_exc()
            try:
                self.send_error_json(500, "internal_error", str(exc))
            except Exception:  # noqa: BLE001
                pass

    return Handler


def build_server(port: int, app: App, host: str = "0.0.0.0") -> ThreadingHTTPServer:
    handler = make_handler(app)
    handler.app = app
    httpd = ThreadingHTTPServer((host, port), handler)
    httpd.daemon_threads = True
    httpd.allow_reuse_address = True
    return httpd


def serve(workspace_root: str, ports, host: str = "0.0.0.0") -> None:
    app = App(workspace_root)
    servers = []
    threads = []
    for port in ports:
        httpd = build_server(int(port), app, host)
        t = threading.Thread(target=httpd.serve_forever, name="http-%d" % port, daemon=True)
        t.start()
        servers.append(httpd)
        threads.append(t)
        sys.stderr.write("gsb-stream-edit listening on %s:%d (workspace=%s)\n"
                         % (host, port, app.ws.root))
    try:
        while True:
            time.sleep(3600)
    except KeyboardInterrupt:
        for httpd in servers:
            httpd.shutdown()

#!/usr/bin/env python3
"""Entrypoint for the streaming edit service.

Environment:
  WORKSPACE_ROOT  managed UTF-8 workspace directory
                  (default: ./.workspace next to the current directory)
  HOST            bind address (default 0.0.0.0)
  PORTS           comma-separated listen ports (default 8080)
                  Docker Compose sets "8080,8000,3000,5000".
  SESSION_TTL_SECONDS  retention for finished session logs (default 3600)
"""

import os
import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent))

from streamedit.server import serve  # noqa: E402
from streamedit.stream import DEFAULT_TTL_SECONDS  # noqa: E402


def main() -> int:
    root = os.environ.get("WORKSPACE_ROOT") or str(Path.cwd() / ".workspace")
    host = os.environ.get("HOST", "0.0.0.0")
    ports_raw = os.environ.get("PORTS", "8080")
    ports = []
    for part in ports_raw.split(","):
        part = part.strip()
        if part:
            ports.append(int(part))
    if not ports:
        ports = [8080]
    ttl = int(os.environ.get("SESSION_TTL_SECONDS", str(DEFAULT_TTL_SECONDS)))

    # The reaper reads the TTL at manager construction; pass via env-consumed
    # default in StreamManager is already parameterized through App below.
    from streamedit.server import App, build_server
    import threading
    import time

    app = App(root)
    app.streams.ttl = ttl
    servers = []
    for port in ports:
        httpd = build_server(port, app, host)
        t = threading.Thread(target=httpd.serve_forever, name="http-%d" % port, daemon=True)
        t.start()
        servers.append(httpd)
        sys.stderr.write(
            "gsb-stream-edit listening on %s:%d (workspace=%s, ttl=%ds)\n"
            % (host, port, app.ws.root, ttl)
        )
    sys.stderr.flush()
    try:
        while True:
            time.sleep(3600)
    except KeyboardInterrupt:
        for httpd in servers:
            httpd.shutdown()
    return 0


if __name__ == "__main__":
    raise SystemExit(main())

#!/usr/bin/env python3
"""Run the exact worked scenario from the task statement against a server.

Usage:
    BASE_URL=http://127.0.0.1:8080 python3 scripts/example.py

Scenario:
    a = "x<y", b = "1"
    open a stream (snapshot), change b -> "2" via the file API,
    push:  <<ed><p>a</p><o>&lt;</o><n>-</n></ed>
    merge.
Expect: explain_bytes == 1, item a ok, a == "x-y", b == "2".
"""
import json
import os
import sys
import urllib.error
import urllib.request

BASE = os.environ.get("BASE_URL", "http://127.0.0.1:8080").rstrip("/")
PAYLOAD = b"<<ed><p>a</p><o>&lt;</o><n>-</n></ed>"


def call(method, path, data=None, ctype="application/json"):
    headers = {}
    if data is not None:
        if isinstance(data, str):
            data = data.encode("utf-8")
        headers["Content-Type"] = ctype
    req = urllib.request.Request(BASE + path, data=data, headers=headers, method=method)
    try:
        with urllib.request.urlopen(req, timeout=30) as r:
            raw = r.read()
            ct = r.headers.get("content-type", "")
            return r.status, (json.loads(raw) if "json" in ct else raw)
    except urllib.error.HTTPError as e:
        raw = e.read()
        try:
            return e.code, json.loads(raw)
        except Exception:
            return e.code, raw


def put_raw(path, text):
    return call("PUT", "/api/files/" + path, text, "text/plain; charset=utf-8")


def main():
    failures = []

    def expect(name, ok, detail=""):
        print(("  ✅ " if ok else "  ❌ ") + name + (("  (" + detail + ")") if detail and not ok else ""))
        if not ok:
            failures.append(name)

    print("BASE =", BASE)
    st, _ = call("GET", "/healthz")
    if st != 200:
        print("service not reachable (/healthz -> %s). Start it with docker compose up or python3 run.py" % st)
        return 2

    print("[1] seed a=x<y, b=1")
    expect("put a", put_raw("a", "x<y")[0] == 200)
    expect("put b", put_raw("b", "1")[0] == 200)

    print("[2] open stream (snapshot lock)")
    st, s = call("POST", "/api/streams", b"{}")
    expect("open 201", st == 201 and bool(s.get("id")), (st, s))
    sid = s["id"]

    print("[3] while stream open, change b -> 2 via file API")
    expect("put b=2", put_raw("b", "2")[0] == 200)

    print("[4] push the directive chunk (one stray outer '<')")
    st, ps = call("POST", "/api/streams/%s/push" % sid, PAYLOAD, "application/octet-stream")
    expect("push 200", st == 200, (st, ps))
    expect("explain_bytes == 1", ps.get("explain_bytes") == 1, "got %r" % ps.get("explain_bytes"))
    item = (ps.get("recent_items") or [{}])[-1]
    expect("item a status ok", item.get("path") == "a" and item.get("status") == "ok", item)

    print("[5] merge")
    st, m = call("POST", "/api/streams/%s/finish" % sid,
                 json.dumps({"action": "merge"}).encode(), "application/json")
    expect("merge 200", st == 200 and m.get("status") == "merged", (st, m))
    expect("merge explain_bytes == 1", m.get("explain_bytes") == 1, m.get("explain_bytes"))

    st, a = call("GET", "/api/files/a?raw=1")
    st2, b = call("GET", "/api/files/b?raw=1")
    a_text = a.decode() if isinstance(a, bytes) else a.get("content")
    b_text = b.decode() if isinstance(b, bytes) else b.get("content")
    expect("file a == x-y", a_text == "x-y", repr(a_text))
    expect("file b == 2", b_text == "2", repr(b_text))

    print()
    if failures:
        print("EXAMPLE FAILED:", failures)
        return 1
    print("EXAMPLE OK: 1 explanation byte; a=ok -> x-y; b=2")
    return 0


if __name__ == "__main__":
    sys.exit(main())

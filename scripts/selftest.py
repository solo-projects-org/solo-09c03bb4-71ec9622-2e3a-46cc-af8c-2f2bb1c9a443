#!/usr/bin/env python3
"""End-to-end contract self-test for the streaming edit service.

Can run standalone (spawns run.py on a random port with a temp workspace) or
against a running server:  BASE_URL=http://127.0.0.1:8080 python3 scripts/selftest.py
"""
import json
import os
import subprocess
import sys
import tempfile
import time
import urllib.error
import urllib.request
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent
BASE = os.environ.get("BASE_URL", "").rstrip("/")
PORT = int(os.environ.get("SELFTEST_PORT", "18080"))

PASS = 0
FAIL = 0
FAILURES = []


def check(name, cond, detail=""):
    global PASS, FAIL
    if cond:
        PASS += 1
        print("  PASS", name)
    else:
        FAIL += 1
        FAILURES.append((name, detail))
        print("  FAIL", name, "::", detail)


def request(method, path, body=None, raw=None, ctype=None, timeout=60):
    url = BASE + path
    data = None
    headers = {}
    if raw is not None:
        data = raw if isinstance(raw, bytes) else raw.encode("utf-8")
        headers["Content-Type"] = ctype or "application/octet-stream"
    elif body is not None:
        data = json.dumps(body, ensure_ascii=False).encode("utf-8")
        headers["Content-Type"] = "application/json"
    req = urllib.request.Request(url, data=data, headers=headers, method=method)
    try:
        with urllib.request.urlopen(req, timeout=timeout) as resp:
            txt = resp.read()
            return resp.status, txt
    except urllib.error.HTTPError as e:
        return e.code, e.read()


def j(method, path, **kw):
    st, txt = request(method, path, **kw)
    try:
        return st, json.loads(txt.decode("utf-8"))
    except Exception:
        return st, {"_raw": txt.decode("utf-8", "replace")}


def wait_health(timeout=30):
    deadline = time.time() + timeout
    while time.time() < deadline:
        try:
            st, _ = request("GET", "/healthz", timeout=5)
            if st == 200:
                return True
        except Exception:
            pass
        time.sleep(0.3)
    return False


def put_file(path, content, raw_bytes=None, ctype="text/plain; charset=utf-8"):
    if raw_bytes is not None:
        return request("PUT", "/api/files/" + path, raw=raw_bytes, ctype=ctype)
    return request("PUT", "/api/files/" + path, raw=content, ctype=ctype)


def get_raw(path):
    st, txt = request("GET", "/api/files/" + path + "?raw=1")
    return st, txt


def open_stream():
    st, body = j("POST", "/api/streams", body={})
    assert st == 201, (st, body)
    return body["id"]


def push(sid, data):
    if isinstance(data, str):
        data = data.encode("utf-8")
    return j("POST", "/api/streams/%s/push" % sid, raw=data)


def finish(sid, action="merge"):
    if action == "cancel":
        return j("POST", "/api/streams/%s/cancel" % sid, body={})
    return j("POST", "/api/streams/%s/finish" % sid, body={"action": "merge"})


def ed(p, o, n):
    return ("<ed><p>%s</p><o>%s</o><n>%s</n></ed>" % (p, o, n)).encode("utf-8")


def main():
    global BASE
    proc = None
    ws = None
    if not BASE:
        ws = tempfile.mkdtemp(prefix="gsb-selftest-ws-")
        env = dict(os.environ, WORKSPACE_ROOT=ws, PORTS=str(PORT), ACCESS_LOG="0",
                   PYTHONUNBUFFERED="1")
        logf = open(os.path.join(ws, "server.log"), "wb")
        proc = subprocess.Popen([sys.executable, "-u", str(ROOT / "run.py")],
                                cwd=str(ROOT), env=env, stdout=logf, stderr=subprocess.STDOUT)
        BASE = "http://127.0.0.1:%d" % PORT
        if not wait_health():
            print("server failed to start; log:")
            print(open(os.path.join(ws, "server.log"), "rb").read().decode("utf-8", "replace"))
            return 2

    try:
        test_health_and_index()
        test_file_crud_limits()
        test_worked_example()
        test_chunk_equivalence()
        test_oversize_bad_item()
        test_unclosed_and_bad_utf8()
        test_conflict_409()
        test_validation_reasons()
        test_aliases_and_concurrency()
        test_metrics()
    finally:
        if proc is not None:
            proc.terminate()
            try:
                proc.wait(timeout=10)
            except subprocess.TimeoutExpired:
                proc.kill()

    print("\n================ SELFTEST ================")
    print("PASS=%d FAIL=%d" % (PASS, FAIL))
    for n, d in FAILURES:
        print("  FAILED:", n, "->", d)
    return 1 if FAIL else 0


def test_health_and_index():
    print("\n[1] health / api index")
    st, body = j("GET", "/healthz")
    check("health 200", st == 200 and body.get("ok") is True, (st, body))
    st, body = j("GET", "/api")
    check("api index lists endpoints", st == 200 and "endpoints" in body, st)
    st, _ = request("GET", "/")
    check("ui index served", st == 200)
    st, txt = request("GET", "/app.js")
    check("app.js served", st == 200 and b"Streaming" not in txt and b"addEventListener" in txt, st)
    st, txt = request("GET", "/styles.css")
    check("styles.css served", st == 200 and b"--primary" in txt, st)
    st, body = j("OPTIONS", "/api/streams")
    check("CORS preflight", st == 204, st)


def test_file_crud_limits():
    print("\n[2] file CRUD / limits / safety")
    st, _ = put_file("a", "x<y")
    check("put a=x<y", st == 200, st)
    st, _ = put_file("b", "1")
    check("put b=1", st == 200, st)
    st, body = j("GET", "/api/files/a")
    check("json get a content", st == 200 and body.get("content") == "x<y", body)
    st, txt = get_raw("a")
    check("raw get a bytes", st == 200 and txt == b"x<y", (st, txt))
    st, body = j("GET", "/api/files")
    paths = {f["path"] for f in body.get("files", [])}
    check("list contains a,b", {"a", "b"} <= paths, paths)

    big = b"x" * (256 * 1024)
    st, body = request("PUT", "/api/files/big", raw=big)
    check("exactly 256KiB accepted", st == 200, (st, body[:200]))
    st, body = request("PUT", "/api/files/too-big", raw=b"x" * (256 * 1024 + 1))
    check("256KiB+1 rejected 413", st == 413, (st, body[:200]))
    st, body = request("PUT", "/api/files/badutf", raw=b"\xff\xfe\x00")
    check("invalid utf8 rejected 400", st == 400, (st, body[:200]))
    st, body = request("PUT", "/api/files/%2e%2e%2fescape", raw=b"x")
    check("traversal rejected", st in (400, 403), (st, body[:200]))
    st, body = request("GET", "/api/files/does-not-exist")
    check("missing file 404", st == 404, st)
    st, body = j("POST", "/api/files", body={"path": "created.json", "content": '{"k":1}'})
    check("POST /api/files create", st == 201 and body.get("path") == "created.json", (st, body))
    st, body = j("DELETE", "/api/files/created.json")
    check("delete file", st == 200 and body.get("deleted") == "created.json", (st, body))
    st, _ = request("GET", "/api/files/created.json?raw=1")
    check("deleted gone 404", st == 404, st)
    # nested path
    st, _ = put_file("src/nested/deep.txt", "nested")
    check("nested path write", st == 200, st)
    st, txt = get_raw("src/nested/deep.txt")
    check("nested path read", st == 200 and txt == b"nested", (st, txt))


def test_worked_example():
    print("\n[3] the exact spec worked example")
    put_file("a", "x<y")
    put_file("b", "1")
    sid = open_stream()
    # 开流后用文件能力把 b 改成 2（与流无关的文件改动）
    st, _ = put_file("b", "2")
    check("b changed to 2 via file API while stream open", st == 200, st)
    payload = b"<<ed><p>a</p><o>&lt;</o><n>-</n></ed>"
    st, body = push(sid, payload)
    check("push 200", st == 200, (st, body))
    check("explain_bytes == 1", body.get("explain_bytes") == 1,
          "got %r" % body.get("explain_bytes"))
    check("one block / one ok", body.get("blocks") == 1 and body.get("items_ok") == 1
          and body.get("items_rejected") == 0, body)
    check("touched is [a]", body.get("touched_files") == ["a"], body.get("touched_files"))
    item = (body.get("recent_items") or [{}])[-1]
    check("item a status ok", item.get("path") == "a" and item.get("status") == "ok", item)

    st, body = finish(sid, "merge")
    check("merge 200", st == 200, (st, body))
    check("merge status merged", body.get("status") == "merged", body.get("status"))
    check("merge explain_bytes == 1", body.get("explain_bytes") == 1, body.get("explain_bytes"))
    check("merge merged_files [a]", body.get("merged_files") == ["a"], body.get("merged_files"))
    mitems = body.get("items") or []
    check("merge items has a ok", any(i.get("path") == "a" and i.get("status") == "ok" for i in mitems),
          mitems)
    st, a = get_raw("a")
    check("file a == x-y", st == 200 and a == b"x-y", (st, a))
    st, b = get_raw("b")
    check("file b == 2 (unrelated direct edit preserved)", st == 200 and b == b"2", (st, b))
    st, body = j("GET", "/api/streams/%s" % sid)
    check("terminal stream released snapshot", st == 200 and body.get("released") is True
          and body.get("status") == "merged", body)


def test_chunk_equivalence():
    print("\n[4] arbitrary byte splitting equivalence over HTTP")
    # two identical files with unique markers (each old string occurs once)
    seed = "前缀安全区 pre <beta> post GAMMA_TOKEN tail 结尾"
    put_file("eq1", seed)
    put_file("eq2", seed)
    payload = (
        "前缀说明文字 << 散落 < 字节 "
        + ed("eq1", "&lt;beta&gt;", "[B]").decode()
        + " 中间说明 "
        + ed("eq1", "GAMMA_TOKEN", "GAMMA!").decode()
        + " 尾部 x-y"
    ).encode("utf-8")
    # same payload targeting eq2
    payload2 = payload.replace(b"eq1", b"eq2")

    s1 = open_stream()
    st, b1 = push(s1, payload)
    check("one-shot push ok", st == 200 and b1.get("items_ok") == 2, (st, b1))
    check("one-shot both edits ok", b1.get("items_ok") == 2 and b1.get("items_rejected") == 0, b1)
    st, m1 = finish(s1)
    check("one-shot merge ok", st == 200 and m1.get("status") == "merged", (st, m1))

    s2 = open_stream()
    # byte-by-byte for the first 40 bytes (may split multibyte sequences),
    # then 3-byte slices for the rest -- every byte delivered exactly once.
    first = 40
    for i in range(0, min(first, len(payload2))):
        st, bb = push(s2, payload2[i:i + 1])
        if st != 200:
            check("byte push %d" % i, False, (st, bb)); break
    for i in range(first, len(payload2), 3):
        st, bb = push(s2, payload2[i:i + 3])
        if st != 200:
            check("slice push %d" % i, False, (st, bb)); break
    st, stt = j("GET", "/api/streams/%s" % s2)
    check("split stream counters equal one-shot",
          stt.get("explain_bytes") == m1.get("explain_bytes")
          and stt.get("blocks") == m1.get("blocks")
          and stt.get("items_ok") == m1.get("items_ok")
          and stt.get("items_rejected") == m1.get("items_rejected"),
          {"split": {k: stt.get(k) for k in ("explain_bytes", "blocks", "items_ok", "items_rejected")},
           "one": {k: m1.get(k) for k in ("explain_bytes", "blocks", "items_ok", "items_rejected")}})
    st, m2 = finish(s2)
    check("split merge ok", st == 200 and m2.get("status") == "merged", (st, m2))
    st, c1 = get_raw("eq1")
    st, c2 = get_raw("eq2")
    check("split result bytes identical to one-shot", c1 == c2, (len(c1), len(c2)))
    expected = "前缀安全区 pre [B] post GAMMA! tail 结尾".encode("utf-8")
    check("entity + plain replacement exact result", c1 == expected, c1[:120])


def test_oversize_bad_item():
    print("\n[5] >64KiB body skip-to-close records exactly one bad item")
    put_file("ov-target", "MARKER-OLD-value")
    prefix = b"<p>ov-target</p><o>MARKER-OLD</o><n>MARKER-NEW</n>"
    # Build an oversized block whose body is >64KiB (padding inside o-ish text)
    big_body = b"<p>ov-bad</p><o>" + b"z" * 70000 + b"</o><n>x</n>"
    payload = b"BEFORE<ed>" + big_body + b"</ed>AFTER" + ed("ov-target", "MARKER-OLD", "MARKER-NEW")
    sid = open_stream()
    st, body = push(sid, payload)
    check("oversize push accepted", st == 200, (st, body))
    check("exactly one bad item", body.get("bad_items") == 1 and body.get("blocks") == 2,
          {k: body.get(k) for k in ("bad_items", "blocks", "items_rejected", "items_ok")})
    reasons = [i.get("reason") for i in body.get("recent_items", [])]
    check("bad reason body_too_large present", "body_too_large" in reasons, reasons)
    st, m = finish(sid)
    check("merge succeeds alongside bad item", st == 200 and m.get("status") == "merged", (st, m))
    st, txt = get_raw("ov-target")
    check("valid sibling edit applied", txt == b"MARKER-NEW-value", txt)
    # the oversized block referenced nonexistent ov-bad anyway; ensure no crash/state leak
    st, items = j("GET", "/api/streams/%s/items?limit=10" % sid)
    check("item log readable", st == 200 and items.get("count", 0) >= 2, items)


def test_unclosed_and_bad_utf8():
    print("\n[6] unclosed / bad UTF-8 void the stream at finish")
    put_file("unc", "keep-me")
    sid = open_stream()
    push(sid, b"<ed><p>unc</p><o>keep</o><n>changed</n>")  # no </ed>
    st, body = finish(sid)
    check("unclosed -> 422", st == 422 and body.get("reason") == "unclosed_ed", (st, body))
    st, txt = get_raw("unc")
    check("workspace untouched after void", txt == b"keep-me", txt)

    put_file("badu", "keep")
    sid2 = open_stream()
    push(sid2, b"outer-\xff-bytes")
    push(sid2, ed("badu", "keep", "gone"))
    st, body = finish(sid2)
    check("bad utf8 -> 422 bad_utf8", st == 422 and body.get("reason") == "bad_utf8", (st, body))
    st, txt = get_raw("badu")
    check("bad-utf8 stream did not merge", txt == b"keep", txt)


def test_conflict_409():
    print("\n[7] merge conflict detection (only touched files)")
    put_file("cf", "version-1")
    sid = open_stream()
    st, body = push(sid, ed("cf", "version-1", "version-stream"))
    check("stream edit applied to sandbox", body.get("items_ok") == 1, body)
    # external modification after snapshot
    st, _ = put_file("cf", "version-external")
    check("external write ok", st == 200, st)
    st, body = finish(sid)
    check("conflict -> 409", st == 409 and body.get("error") == "conflict", (st, body))
    paths = [c.get("path") for c in body.get("conflicts", [])]
    check("conflicts name cf", paths == ["cf"], paths)
    st, txt = get_raw("cf")
    check("conflicting file preserved original (external state)", txt == b"version-external", txt)
    st, sb = j("GET", "/api/streams/%s" % sid)
    check("conflict stream terminal + released", sb.get("status") == "conflict" and sb.get("released") is True, sb)

    # clean merge after snapshot, and unrelated file change does not conflict
    put_file("ok1", "one")
    put_file("ok2", "two")
    sid2 = open_stream()
    put_file("ok2", "two-updated-directly")  # unrelated to stream
    push(sid2, ed("ok1", "one", "one-merged"))
    st, body = finish(sid2)
    check("unrelated changed file does not 409", st == 200 and body.get("status") == "merged", (st, body))
    st, t1 = get_raw("ok1"); st, t2 = get_raw("ok2")
    check("touched file merged", t1 == b"one-merged", t1)
    check("unrelated direct edit preserved", t2 == b"two-updated-directly", t2)


def test_validation_reasons():
    print("\n[8] per-item validation reasons")
    put_file("vv", "aaa")
    put_file("grow", b"START" + b"x" * (256 * 1024 - 5))
    sid = open_stream()
    blocks = b"".join([
        ed("missing-file", "x", "y"),                 # not_found
        b"<ed><p>vv</p><o></o><n>z</n></ed>",        # empty_old
        ed("vv", "bbb", "z"),                         # old_not_found
        ed("vv", "aa", "q"),                          # old_not_unique (aaa has 2 starts)
        ed("grow", "START", "Y" * 10),                # result_too_large
        ed("vv", "aaa", "bbb"),                       # ok
    ])
    st, body = push(sid, blocks)
    check("all blocks processed", st == 200 and body.get("blocks") == 6, body)
    check("1 ok + 5 rejected", body.get("items_ok") == 1 and body.get("items_rejected") == 5, body)
    st, m = finish(sid)
    check("merge with mixed items 200", st == 200 and m.get("status") == "merged", (st, m))
    st, txt = get_raw("vv")
    check("only ok edit applied -> bbb", txt == b"bbb", txt)
    st, g = get_raw("grow")
    check("too-large result rejected, file stays 256KiB", len(g) == 256 * 1024 and g.startswith(b"STARTx"), len(g))
    st, items = j("GET", "/api/streams/%s/items?limit=50" % sid)
    reasons = {i["seq"]: i.get("reason") for i in items.get("items", [])}
    check("reason not_found", reasons.get(1) == "not_found", reasons)
    check("reason empty_old", reasons.get(2) == "empty_old", reasons)
    check("reason old_not_found", reasons.get(3) == "old_not_found", reasons)
    check("reason old_not_unique", reasons.get(4) == "old_not_unique", reasons)
    check("reason result_too_large", reasons.get(5) == "result_too_large", reasons)
    check("seq6 ok", items["items"][5]["status"] == "ok", items["items"][5])


def test_aliases_and_concurrency():
    print("\n[9] API aliases + 16-way concurrency")
    put_file("alias-f", "alias-old")  # must exist before the snapshot open
    st, body = j("POST", "/api/stream", body={})  # singular alias
    check("POST /api/stream alias opens", st == 201 and body.get("id"), (st, body))
    sid = body["id"]
    st, body = j("POST", "/api/streams/%s/chunks" % sid, raw=ed("alias-f", "alias-old", "alias-new"))
    check("/chunks push alias", st == 200 and body.get("items_ok") == 1, (st, body))
    st, body = j("GET", "/api/streams/%s/status" % sid)
    check("/status alias", st == 200 and body.get("id") == sid, st)
    st, body = j("POST", "/api/streams/%s/merge" % sid, body={})
    check("/merge shortcut", st == 200 and body.get("status") == "merged", (st, body))
    st, txt = get_raw("alias-f")
    check("alias flow file correct", txt == b"alias-new", txt)

    # 16 concurrent streams, each its own file
    for i in range(16):
        put_file("cc%02d" % i, "old-%d" % i)
    import threading
    errors = []

    def worker(i):
        try:
            s = open_stream()
            st, b = push(s, ed("cc%02d" % i, "old-%d" % i, "new-%d" % i))
            if st != 200 or b.get("items_ok") != 1:
                errors.append((i, "push", st, b))
                return
            st, m = finish(s)
            if st != 200 or m.get("status") != "merged":
                errors.append((i, "merge", st, m))
        except Exception as exc:  # noqa: BLE001
            errors.append((i, "exc", repr(exc)))

    threads = [threading.Thread(target=worker, args=(i,)) for i in range(16)]
    for t in threads: t.start()
    for t in threads: t.join(timeout=120)
    check("16 concurrent streams all merge", not errors, errors[:3])
    ok_all = True
    for i in range(16):
        st, txt = get_raw("cc%02d" % i)
        if txt != ("new-%d" % i).encode():
            ok_all = False
            check("cc%02d content" % i, False, txt)
    check("all 16 concurrent files correct", ok_all)

    # cancel path
    sid = open_stream()
    st, body = j("POST", "/api/streams/%s/cancel" % sid, body={})
    check("cancel 200", st == 200 and body.get("status") == "cancelled", (st, body))
    st, body = j("POST", "/api/streams/%s/push" % sid, raw=b"x")
    check("push after terminal rejected 409", st == 409, (st, body))
    st, body = j("GET", "/api/streams/nope")
    check("unknown stream 404", st == 404, st)
    st, body = j("GET", "/api/streams")
    check("stream list endpoint", st == 200 and "streams" in body, st)


def test_metrics():
    print("\n[10] metrics endpoint")
    st, m = j("GET", "/api/metrics")
    check("metrics ok with rss", st == 200 and isinstance(m.get("rss_bytes"), int) and m["rss_bytes"] > 0, m)
    print("     RSS=%.1f MiB HWM=%.1f MiB threads=%s" % (
        m["rss_bytes"] / 1048576, (m.get("rss_max_bytes") or 0) / 1048576, m.get("threads")))


if __name__ == "__main__":
    sys.exit(main())

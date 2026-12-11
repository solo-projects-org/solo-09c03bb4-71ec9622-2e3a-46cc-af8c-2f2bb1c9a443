#!/usr/bin/env python3
"""End-to-end contract self-test for the streaming edit service.

Can run standalone (spawns run.py on a random port with a temp workspace) or
against a running server:  BASE_URL=http://127.0.0.1:8080 python3 scripts/selftest.py
"""
import json
import os
import socket
import subprocess
import sys
import tempfile
import time
import urllib.error
import urllib.request
from pathlib import Path
from urllib.parse import urlsplit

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


def push(sid, data, offset=None):
    if isinstance(data, str):
        data = data.encode("utf-8")
    path = "/api/streams/%s/push" % sid
    if offset is not None:
        path += "?offset=%d" % offset
    return j("POST", path, raw=data)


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
        test_resumable_push_offset()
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


def test_resumable_push_offset():
    print("\n[10] resumable push (?offset=) semantics")

    # ---- (a) the exact spec worked example -------------------------------
    put_file("a", "x")
    sid = open_stream()
    full = "说明<ed><p>a</p><o>x</o><n>xx</n></ed>".encode("utf-8")
    check("spec stream byte length 40", len(full) == 40, len(full))
    # first request: offset=0, only the prefix "说明<ed>"
    st, body = push(sid, full[:4], offset=0)
    check("spec prefix push 200", st == 200, (st, body))
    check("spec confirmed_offset == 4", body.get("confirmed_offset") == 4, body.get("confirmed_offset"))
    # resend from byte 4 (inside the 3-byte UTF-8 sequence of 明) with the
    # rest of the whole stream
    st, body = push(sid, full[4:], offset=4)
    check("spec resend push 200", st == 200, (st, body))
    check("spec final confirmed_offset == 40", body.get("confirmed_offset") == 40
          and body.get("bytes_received") == 40, body)
    check("spec explain bytes == 6", body.get("explain_bytes") == 6, body.get("explain_bytes"))
    check("spec one ok block", body.get("blocks") == 1 and body.get("items_ok") == 1, body)
    check("spec no fatal across mid-character resend", body.get("fatal") is None, body.get("fatal"))
    check("spec min_resumable_offset exposed", body.get("min_resumable_offset") == 0
          and body.get("replay_window_bytes") == 1048576, body)
    st, m = finish(sid)
    check("spec merge 200", st == 200 and m.get("status") == "merged", (st, m))
    st, txt = get_raw("a")
    check("spec file a == xx", st == 200 and txt == b"xx", (st, txt))

    # ---- (b) equivalence: resend overlap vs one-shot, every boundary -----
    seed = "前缀 pre <beta> post TOKEN tail 结尾"
    put_file("r1", seed)
    put_file("r2", seed)
    payload = (
        "说明文字 << 散落 < "
        + ed("r1", "&lt;beta&gt;", "[B]").decode()
        + " 中间 "
        + ed("r1", "TOKEN", "T!").decode()
        + " 尾部"
    ).encode("utf-8")
    ref_payload = payload.replace(b"r1", b"r2")

    s_ref = open_stream()
    st, b_ref = push(s_ref, payload)
    check("ref one-shot ok", st == 200 and b_ref.get("items_ok") == 2, (st, b_ref))
    st, m_ref = finish(s_ref)
    check("ref merge ok", st == 200, m_ref)

    # try resend cut points across the whole payload (covers multibyte chars,
    # tag interiors, and the boundary between two <ed> blocks)
    cuts = list(range(0, len(ref_payload), max(1, len(ref_payload) // 24))) + [len(ref_payload) - 1]
    for cut in cuts:
        s = open_stream()
        st, _ = push(s, ref_payload[:cut])
        if st != 200:
            check("resend prefix at %d" % cut, False, st); continue
        # resend the WHOLE stream from offset=cut (overlap + remainder)
        st, b2 = push(s, ref_payload[cut:], offset=cut)
        if st != 200 or b2.get("confirmed_offset") != len(ref_payload):
            check("resend whole-from %d" % cut, False, (st, b2)); continue
        same = (b2.get("explain_bytes") == m_ref.get("explain_bytes")
                and b2.get("blocks") == m_ref.get("blocks")
                and b2.get("items_ok") == m_ref.get("items_ok")
                and b2.get("items_rejected") == m_ref.get("items_rejected")
                and b2.get("fatal") is None)
        check("resend equivalence cut=%d" % cut, same, {
            "got": {k: b2.get(k) for k in ("explain_bytes", "blocks", "items_ok", "items_rejected", "fatal")},
            "ref": {k: m_ref.get(k) for k in ("explain_bytes", "blocks", "items_ok", "items_rejected")}})
        st, mm = finish(s)
        if st != 200 or mm.get("status") != "merged":
            check("resend merge cut=%d" % cut, False, (st, mm)); continue
        st, got = get_raw("r2")
        # r2 was edited by this stream; compare against r1's merged content
        st, want = get_raw("r1")
        check("resend file identical cut=%d" % cut, got == want, (got, want))
        # restore r2 for the next iteration
        put_file("r2", seed)

    # ---- (c) 409: overlapping content mismatch, state unchanged ---------
    put_file("mm", "needle-in-haystack")
    s = open_stream()
    setup = b"prefix-bytes-" + ed("mm", "needle", "NEEDLE")
    st, _ = push(s, setup)
    check("mismatch setup push", st == 200, st)
    n_conf = len(setup)
    bad = b"prefix-BYTES-rest"  # uppercase differs at offset 7
    st, body = push(s, bad, offset=0)
    check("mismatch -> 409 offset_mismatch", st == 409 and body.get("error") == "offset_mismatch",
          (st, body))
    check("mismatch 409 carries confirmed offset",
          body.get("confirmed_offset") == n_conf and body.get("min_resumable_offset") == 0, body)
    st, stt = j("GET", "/api/streams/%s" % s)
    check("mismatch left state unchanged", stt.get("confirmed_offset") == n_conf
          and stt.get("bytes_received") == n_conf and stt.get("blocks") == 1, stt)
    # a correct resend at the confirmed offset still appends normally
    st, body = push(s, b"-more", offset=n_conf)
    check("append after rejected resend works",
          st == 200 and body.get("confirmed_offset") == n_conf + 5, (st, body))
    j("POST", "/api/streams/%s/cancel" % s, body={})

    # ---- (d) 409: offset beyond confirmed length -------------------------
    s = open_stream()
    push(s, b"twelve bytes")  # 12 confirmed
    st, body = push(s, b"x", offset=13)
    check("ahead -> 409 offset_ahead", st == 409 and body.get("error") == "offset_ahead", (st, body))
    check("ahead 409 names confirmed=12", body.get("confirmed_offset") == 12, body)
    st, body = push(s, b"!", offset=12)
    check("exact-tip append ok", st == 200 and body.get("confirmed_offset") == 13, (st, body))
    j("POST", "/api/streams/%s/cancel" % s, body={})

    # ---- (e) 409: offset older than the retained 1 MiB -------------------
    s = open_stream()
    big = b"q" * (1048576 + 256)
    st, body = push(s, big)
    check("1MiB+ push accepted", st == 200 and body.get("confirmed_offset") == len(big), (st, body))
    st, body = push(s, b"q", offset=0)
    check("too-old -> 409 offset_too_old", st == 409 and body.get("error") == "offset_too_old",
          (st, body))
    check("too-old gives resumable floor",
          body.get("min_resumable_offset") == 256 and body.get("confirmed_offset") == len(big), body)
    st, body = push(s, b"q" * 16, offset=256)
    check("resend at window floor ok", st == 200 and body.get("confirmed_offset") == len(big), (st, body))
    st, body = push(s, b"tail", offset=len(big))
    check("append beyond 1MiB ok", st == 200 and body.get("confirmed_offset") == len(big) + 4, (st, body))
    j("POST", "/api/streams/%s/cancel" % s, body={})

    # ---- (f) malformed offset -> 400 -------------------------------------
    s = open_stream()
    st, body = j("POST", "/api/streams/%s/push?offset=abc" % s, raw=b"x")
    check("non-numeric offset 400", st == 400 and body.get("error") == "bad_offset", (st, body))
    st, body = j("POST", "/api/streams/%s/push?offset=-3" % s, raw=b"x")
    check("negative offset 400", st == 400 and body.get("error") == "bad_offset", (st, body))
    j("POST", "/api/streams/%s/cancel" % s, body={})

    # ---- (g) JSON push also honors offset -------------------------------
    s = open_stream()
    st, body = j("POST", "/api/streams/%s/push" % s, body={"chunk": "abcdef"})
    check("json push ok", st == 200 and body.get("confirmed_offset") == 6, (st, body))
    st, body = j("POST", "/api/streams/%s/push?offset=3" % s, body={"chunk": "defGH"})
    check("json resend overlap skipped", st == 200 and body.get("confirmed_offset") == 8, (st, body))
    st, body = j("POST", "/api/streams/%s/push?offset=0" % s, body={"chunk": "XXX"})
    check("json mismatch 409", st == 409 and body.get("error") == "offset_mismatch", (st, body))
    st, stt = j("GET", "/api/streams/%s" % s)
    check("json mismatch leaves state unchanged", stt.get("confirmed_offset") == 8, stt)
    j("POST", "/api/streams/%s/cancel" % s, body={})

    # ---- (h) hanging original request: resend within 1s, no double effect
    test_hanging_resend()

    # ---- (i) status query exposes the confirmed offset ------------------
    s = open_stream()
    push(s, b"some bytes for the ring")
    st, stt = j("GET", "/api/streams/%s" % s)
    check("status exposes confirmed offset", st == 200 and stt.get("confirmed_offset") == 23, stt)
    j("POST", "/api/streams/%s/cancel" % s, body={})


def test_hanging_resend():
    parts = urlsplit(BASE)
    host = parts.hostname or "127.0.0.1"
    port = parts.port or 80
    put_file("hang-a", "x")  # dedicated file: o="x" is unique here
    sid = open_stream()
    payload = ("说明<ed><p>hang-a</p><o>x</o><n>xx</n></ed>").encode("utf-8")

    # 1) open the slow (original) request on a dedicated socket/thread
    slow_sock = socket.create_connection((host, port), timeout=8)
    slow_sock.settimeout(8)
    slow_sock.sendall(
        ("POST /api/streams/%s/push?offset=0 HTTP/1.1\r\nHost: %s:%d\r\n"
         "Content-Type: application/octet-stream\r\nContent-Length: %d\r\n"
         "Connection: keep-alive\r\n\r\n" % (sid, host, port, len(payload))).encode()
    )
    slow_sock.sendall(payload[:4])  # 4 confirmed bytes, then the socket stalls

    # Wait until the server has actually consumed those 4 bytes (they may sit
    # in the kernel receive queue for a moment under load).
    deadline = time.time() + 5
    while time.time() < deadline:
        st, stt = j("GET", "/api/streams/%s" % sid)
        if st == 200 and stt.get("confirmed_offset") >= 4:
            break
        time.sleep(0.02)
    st, stt = j("GET", "/api/streams/%s" % sid)
    check("hanging original confirmed its prefix", stt.get("confirmed_offset") == 4, stt)

    # 2) resend from offset 4 on another connection; must return within 1s
    t0 = time.time()
    st, txt = push(sid, payload[4:], offset=4)
    elapsed = time.time() - t0
    check("resend while original hangs returns 200", st == 200, (st, txt))
    check("resend latency <= 1s (got %.2fs)" % elapsed, elapsed <= 1.0, elapsed)
    check("resend confirmed full length once", txt and txt.get("confirmed_offset") == len(payload), txt)
    check("resend explain 6 / one ok", txt and txt.get("explain_bytes") == 6
          and txt.get("items_ok") == 1 and txt.get("fatal") is None, txt)

    # 3) the original request then delivers its remaining bytes: they must
    #    not take effect a second time (epoch was superseded).
    try:
        slow_sock.sendall(payload[4:])
    except OSError:
        pass  # server may already have abandoned this stalled request
    time.sleep(0.3)
    st, stt = j("GET", "/api/streams/%s" % sid)
    check("late bytes of stale request ignored", stt.get("confirmed_offset") == len(payload)
          and stt.get("bytes_received") == len(payload)
          and stt.get("blocks") == 1 and stt.get("items_ok") == 1, stt)
    slow_sock.close()

    # 4) another resend overlapping the confirmed window still verifies fine
    st, body = push(sid, payload[10:], offset=10)
    check("second resend overlap verified", st == 200 and body.get("confirmed_offset") == len(payload),
          (st, body))
    st, m = finish(sid)
    check("hanging-resend stream merges", st == 200 and m.get("status") == "merged", (st, m))
    st, txt = get_raw("hang-a")
    check("hanging-resend file hang-a == xx", txt == b"xx", (st, txt))


def test_metrics():
    print("\n[10] metrics endpoint")
    st, m = j("GET", "/api/metrics")
    check("metrics ok with rss", st == 200 and isinstance(m.get("rss_bytes"), int) and m["rss_bytes"] > 0, m)
    print("     RSS=%.1f MiB HWM=%.1f MiB threads=%s" % (
        m["rss_bytes"] / 1048576, (m.get("rss_max_bytes") or 0) / 1048576, m.get("threads")))


if __name__ == "__main__":
    sys.exit(main())

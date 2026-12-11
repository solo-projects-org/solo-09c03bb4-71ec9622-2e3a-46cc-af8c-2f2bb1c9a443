#!/usr/bin/env python3
"""Load + memory verification for the streaming service.

Mirrors the task's stress clause:
  * 100 UTF-8 workspace files totaling ~24 MiB (each <= 256 KiB)
  * 16 concurrent streams ("routes"), each pushing ~16 MiB
  * each push contains ~2 MiB of over-size bad items (32 blocks > 64 KiB)
  * asserts the SERVER process peak RSS (VmHWM) stays <= 64 MiB

Spawning its own server unless BASE_URL is provided.
"""
import json
import os
import subprocess
import sys
import tempfile
import threading
import time
import urllib.request
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent
PORT = int(os.environ.get("STRESS_PORT", "18081"))
MEM_LIMIT = 64 * 1024 * 1024
N_FILES = 100
FILE_SIZE = 251_658  # *100 = 25,165,800 (~24.0 MiB), each < 256 KiB
N_STREAMS = 16
TARGET_PER_STREAM = 16 * 1024 * 1024
N_BAD_BLOCKS = 32
BAD_BODY_LEN = 64 * 1024 + 1  # one byte over the cap


def http(method, url, data=None, ctype=None, timeout=120):
    headers = {}
    if data is not None:
        headers["Content-Type"] = ctype or "application/octet-stream"
    req = urllib.request.Request(url, data=data, headers=headers, method=method)
    try:
        with urllib.request.urlopen(req, timeout=timeout) as r:
            return r.status, r.read()
    except Exception as e:  # noqa: BLE001
        return 0, str(e).encode()


def wait_health(base, timeout=30):
    end = time.time() + timeout
    while time.time() < end:
        st, _ = http("GET", base + "/healthz", timeout=5)
        if st == 200:
            return True
        time.sleep(0.3)
    return False


def seed_workspace(base):
    total = 0
    for i in range(N_FILES):
        parts = [("FILE-%03d\n" % i).encode()]
        # 12 large unique regions (~19 KB each) for a few big valid edits
        for r in range(12):
            tag = ("<REGION f%03d r%02d " % (i, r)).encode()
            fill = ("f%03dr%02d-" % (i, r)).encode() * 2400  # ~19 KB
            parts.append(tag + fill)
        content = b"".join(parts)
        if len(content) < FILE_SIZE:
            content += b"P" * (FILE_SIZE - len(content))
        else:
            content = content[:FILE_SIZE]
        assert len(content) == FILE_SIZE
        st, txt = http("PUT", base + "/api/files/f%03d" % i, data=content,
                       ctype="application/octet-stream", timeout=60)
        if st != 200:
            raise RuntimeError("seed f%03d failed %s %r" % (i, st, txt[:200]))
        total += len(content)
    return total


def build_stream_payload(stream_idx):
    """Build one ~16 MiB payload: 2 MiB oversize bad blocks + many grammar
    blocks (mostly cheap rejected paths) + a handful of large valid edits."""
    out = bytearray()

    # --- 2 MiB of over-size bad items: 32 blocks each with 65537-byte body
    prefix = b"<p>f000</p><o>"
    suffix = b"</o><n>x</n>"
    middle_len = BAD_BODY_LEN - len(prefix) - len(suffix)
    bad_body = prefix + b"z" * middle_len + suffix
    assert len(bad_body) == BAD_BODY_LEN
    for _ in range(N_BAD_BLOCKS):
        out += b"<ed>" + bad_body + b"</ed>"

    # --- a handful of large VALID blocks (big unique region replacements)
    for b in range(10):
        fi = b % N_FILES
        r = b // N_FILES  # 0 for first 10
        tag = ("<REGION f%03d r%02d " % (fi, r)).encode()
        fill = ("f%03dr%02d-" % (fi, r)).encode() * 2400
        region = tag + fill
        block = b"<ed><p>f%03d</p><o>" % fi + region + b"</o><n>REPLACED-%d</n></ed>" % stream_idx
        out += block

    # --- bulk: many small well-formed blocks targeting missing paths
    k = 0
    while len(out) < TARGET_PER_STREAM:
        out += ("<ed><p>ghost-%d-%d</p><o>old-token-%d</o><n>new-%d</n></ed>"
                % (stream_idx, k, k, k)).encode()
        k += 1

    return bytes(out)


def push_in_chunks(base, sid, payload, chunk=64 * 1024, resend=False):
    """Stream the payload.  With resend=True, every other request is a
    resumable resend (?offset=) that replays an overlapping 64 KiB prefix and
    must not change the final confirmed length."""
    off = 0
    expect_confirmed = 0
    while off < len(payload):
        seg = payload[off:off + chunk]
        if resend and off > 0:
            back = min(off, 64 * 1024)
            seg = payload[off - back:off + chunk]
            url = "%s/api/streams/%s/push?offset=%d" % (base, sid, off - back)
        else:
            url = "%s/api/streams/%s/push" % (base, sid)
        st, txt = http("POST", url, data=seg, timeout=120)
        if st != 200:
            raise RuntimeError("push failed at %d: %s %r" % (off, st, txt[:300]))
        off += chunk
        expect_confirmed = min(off, len(payload))
        got = json.loads(txt).get("confirmed_offset")
        if got != expect_confirmed:
            raise RuntimeError("confirmed offset drift at %d: got %s want %d"
                               % (off, got, expect_confirmed))


def main():
    own_server = None
    ws = None
    base = os.environ.get("BASE_URL", "").rstrip("/")
    if not base:
        ws = tempfile.mkdtemp(prefix="gsb-stress-ws-")
        env = dict(os.environ, WORKSPACE_ROOT=ws, PORTS=str(PORT), ACCESS_LOG="0",
                   PYTHONUNBUFFERED="1")
        logf = open(os.path.join(ws, "stress-server.log"), "wb")
        own_server = subprocess.Popen([sys.executable, "-u", str(ROOT / "run.py")],
                                       cwd=str(ROOT), env=env, stdout=logf,
                                       stderr=subprocess.STDOUT)
        base = "http://127.0.0.1:%d" % PORT
        if not wait_health(base):
            print("server failed to start")
            print(open(os.path.join(ws, "stress-server.log"), "rb").read().decode("utf-8", "replace"))
            return 2

    peak_rss = 0
    stop_sampler = threading.Event()

    def sampler():
        nonlocal peak_rss
        pid = own_server.pid if own_server else None
        while not stop_sampler.wait(0.05):
            try:
                if pid and os.path.exists("/proc/%d/status" % pid):
                    for line in open("/proc/%d/status" % pid):
                        if line.startswith("VmRSS:"):
                            peak_rss = max(peak_rss, int(line.split()[1]) * 1024)
                            break
                else:
                    st, txt = http("GET", base + "/api/metrics", timeout=5)
                    if st == 200:
                        peak_rss = max(peak_rss, json.loads(txt).get("rss_bytes", 0))
            except Exception:
                pass

    samp = threading.Thread(target=sampler, daemon=True)
    samp.start()

    try:
        t0 = time.time()
        total_seed = seed_workspace(base)
        print("seeded 100 files = %.2f MiB in %.1fs" % (total_seed / 1048576, time.time() - t0))

        results = [None] * N_STREAMS
        errors = []
        barrier = threading.Barrier(N_STREAMS + 1)

        def worker(idx):
            try:
                st, txt = http("POST", base + "/api/streams", data=b"",
                               ctype="application/json", timeout=30)
                if st != 201:
                    errors.append((idx, "open", st, txt[:200])); return
                sid = json.loads(txt)["id"]
                barrier.wait()
                payload = build_stream_payload(idx)
                # Half the routes exercise the resumable ?offset= resend path
                # (with overlapping replays) under full concurrent load.
                push_in_chunks(base, sid, payload, resend=(idx % 2 == 0))
                st, txt = http("GET", "%s/api/streams/%s" % (base, sid), timeout=30)
                status = json.loads(txt)
                # cancel to release the snapshot (memory test is about push)
                http("POST", "%s/api/streams/%s/cancel" % (base, sid), data=b"{}",
                     ctype="application/json", timeout=30)
                results[idx] = {
                    "sid": sid, "payload_bytes": len(payload),
                    "bytes_received": status.get("bytes_received"),
                    "bad_items": status.get("bad_items"),
                    "blocks": status.get("blocks"),
                    "ok": status.get("items_ok"),
                    "rejected": status.get("items_rejected"),
                    "explain": status.get("explain_bytes"),
                    "fatal": status.get("fatal"),
                }
            except Exception as exc:  # noqa: BLE001
                errors.append((idx, "exc", repr(exc)))

        threads = [threading.Thread(target=worker, args=(i,)) for i in range(N_STREAMS)]
        t0 = time.time()
        for t in threads: t.start()
        barrier.wait()  # release all workers together
        for t in threads: t.join(timeout=600)
        elapsed = time.time() - t0

        stop_sampler.set()
        samp.join(timeout=2)

        st, txt = http("GET", base + "/api/metrics", timeout=10)
        metrics = json.loads(txt) if st == 200 else {}
        hwm = metrics.get("rss_max_bytes", 0)
        peak = max(peak_rss, hwm or 0)

        print("\n================ STRESS RESULT ================")
        print("wall time for 16 pushes: %.1fs (aggregate %.1f MiB/s)" % (
            elapsed, (N_STREAMS * TARGET_PER_STREAM / 1048576) / max(elapsed, 1e-9)))
        for r in results:
            if r:
                print("  stream %s: payload=%d recv=%s blocks=%s bad=%s ok=%s rej=%s explain=%s fatal=%s"
                      % (r["sid"][:8], r["payload_bytes"], r["bytes_received"], r["blocks"],
                         r["bad_items"], r["ok"], r["rejected"], r["explain"], r["fatal"]))
        print("server RSS peak sampled = %.1f MiB ; VmHWM/metrics = %.1f MiB ; limit 64 MiB"
              % (peak_rss / 1048576, (hwm or 0) / 1048576))
        if own_server and own_server.poll() is not None:
            print("SERVER PROCESS EXITED EARLY rc=%s" % own_server.returncode)

        ok = True
        if errors:
            ok = False
            print("ERRORS:", errors[:5])
        for r in results:
            if not r:
                ok = False; continue
            if r["bytes_received"] != r["payload_bytes"]:
                ok = False; print("byte mismatch", r)
            if r["bad_items"] != N_BAD_BLOCKS:
                ok = False; print("bad count mismatch", r["bad_items"])
            if r["fatal"]:
                ok = False; print("fatal stream", r["fatal"])
        if peak > MEM_LIMIT:
            ok = False
            print("MEMORY LIMIT EXCEEDED: %.1f MiB > 64 MiB" % (peak / 1048576))
        else:
            print("MEMORY OK: peak %.1f MiB <= 64 MiB" % (peak / 1048576))
        print("STRESS", "PASSED" if ok else "FAILED")
        return 0 if ok else 1
    finally:
        if own_server is not None:
            own_server.terminate()
            try:
                own_server.wait(timeout=10)
            except subprocess.TimeoutExpired:
                own_server.kill()


if __name__ == "__main__":
    sys.exit(main())

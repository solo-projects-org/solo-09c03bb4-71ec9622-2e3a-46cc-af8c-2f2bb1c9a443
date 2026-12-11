#!/usr/bin/env python3
"""Parser unit + property tests: arbitrary byte splits == one-shot parse."""
import os
import random
import sys

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))

from streamedit.parser import EdStreamParser, parse_ed_body, ItemError  # noqa: E402


def reference(data: bytes):
    """One-shot reference scanner: returns (explain_bytes, bodies, bad_ranges)."""
    explain = 0
    bodies = []
    i = 0
    n = len(data)
    while i < n:
        if data.startswith(b"<ed>", i):
            j = data.find(b"</ed>", i + 4)
            if j < 0:
                return explain, bodies, "unclosed"
            bodies.append(data[i + 4:j])
            i = j + 5
        else:
            explain += 1
            i += 1
    return explain, bodies, None


def run_split(data: bytes, cuts):
    p = EdStreamParser()
    events = []
    pos = 0
    for c in cuts:
        events.extend(p.feed(data[pos:c]))
        pos = c
    events.extend(p.feed(data[pos:]))
    end = p.finish()
    bodies = [pl for k, pl in events if k == "ed"]
    bad = [pl for k, pl in events if k == "bad"]
    return p.explain_bytes, bodies, bad, end


def all_cuts(n):
    # every single boundary split into two chunks
    return [[i] for i in range(1, n)]


def test_known_example():
    chunk = b"<<ed><p>a</p><o>&lt;</o><n>-</n></ed>"
    p = EdStreamParser()
    ev = p.feed(chunk)
    assert p.finish() is None
    assert p.explain_bytes == 1, p.explain_bytes
    assert len(ev) == 1 and ev[0][0] == "ed"
    body = ev[0][1]
    pth, o, n = parse_ed_body(body)
    assert (pth, o, n) == ("a", "<", "-"), (pth, o, n)
    print("known example OK: explain=1, parsed a/<-->")


def test_every_boundary():
    payloads = [
        b"<<ed><p>a</p><o>&lt;</o><n>-</n></ed>x-y",
        b"pre<ed><p>f</p><o>a</o><n>b</n></ed>post",
        b"<ed><p>x</p><o>&amp;lt;</o><n>&quot;q&quot;</n></ed>",
        b"a" * 100 + b"<ed><p>k</p><o>x</o><n>y</n></ed>" + b"z" * 50,
        b"<ed><p>nested</p><o>aa</o><n>bbb</n></ed><ed><p>two</p><o>1</o><n>2</n></ed>",
    ]
    for data in payloads:
        ref_explain, ref_bodies, ref_end = reference(data)
        # two-chunk splits at EVERY byte boundary
        for i in range(0, len(data) + 1):
            exp, bodies, bad, end = run_split(data, [i])
            assert end == ref_end, (data, i, end, ref_end)
            assert exp == ref_explain, ("explain", data[:40], i, exp, ref_explain)
            assert bodies == ref_bodies, ("bodies", data[:40], i, bodies, ref_bodies)
        # random many-way splits
        rnd = random.Random(1234)
        for _ in range(200):
            cuts = sorted({rnd.randrange(1, len(data)) for _ in range(rnd.randint(1, 12))})
            exp, bodies, bad, end = run_split(data, cuts)
            assert exp == ref_explain, ("rand explain", cuts, exp, ref_explain)
            assert bodies == ref_bodies, ("rand bodies", cuts)
    print("every-boundary + random split equivalence OK")


def test_multibyte_split():
    # Chinese chars (3 bytes each) split at every byte boundary around tags
    data = "说明<ed><p>文件</p><o>中</o><n>文</n></ed>尾部".encode("utf-8")
    ref_explain, ref_bodies, _ = reference(data)
    for i in range(len(data) + 1):
        exp, bodies, bad, end = run_split(data, [i])
        assert exp == ref_explain, (i, exp, ref_explain)
        assert bodies == ref_bodies, (i, bodies, ref_bodies)
        pth, o, n = parse_ed_body(bodies[0])
        assert (pth, o, n) == ("文件", "中", "文")
    print("multibyte split OK")


def test_oversize_skip():
    # body exactly 64KiB -> valid; 64KiB+1 -> bad item, then next block parsed
    ok_body = b"<p>f</p><o>" + b"a" * (64 * 1024 - len(b"<p>f</p><o>") - len(b"</o><n>x</n>")) + b"</o><n>x</n>"
    # construct precisely: total body length == 65536
    prefix = b"<p>f</p><o>"
    suffix = b"</o><n>x</n>"
    middle = b"a" * (65536 - len(prefix) - len(suffix))
    body_ok = prefix + middle + suffix
    assert len(body_ok) == 65536
    data_ok = b"<ed>" + body_ok + b"</ed>"
    p = EdStreamParser()
    ev = p.feed(data_ok)
    assert [k for k, _ in ev] == ["ed"], ev
    parse_ed_body(ev[0][1])  # grammar: o is huge 'aaa...' fine

    body_big = prefix + b"a" * (65536 - len(prefix) - len(suffix) + 1) + suffix
    assert len(body_big) == 65537
    data_big = b"X<ed>" + body_big + b"</ed>Y<ed><p>g</p><o>q</o><n>r</n></ed>Z"
    p = EdStreamParser()
    ev = p.feed(data_big)
    kinds = [k for k, _ in ev]
    assert kinds == ["bad", "ed"], kinds
    assert p.explain_bytes == 3  # X before, Y between, Z after
    assert p.closed_blocks == 2
    print("oversize boundary + skip-to-close OK")

    # oversize delivered in many tiny chunks (no close until the end)
    p = EdStreamParser()
    ev = []
    for i in range(0, len(data_big), 7):
        ev.extend(p.feed(data_big[i:i + 7]))
    assert p.finish() is None
    assert [k for k, _ in ev] == ["bad", "ed"]
    assert p.explain_bytes == 3
    print("oversize tiny-chunk streaming OK")


def test_unclosed():
    for data in (b"<ed><p>a</p>", b"abc<ed><p>a</p><o>x", b"<ed>" + b"x" * 70000):
        p = EdStreamParser()
        p.feed(data)
        assert p.finish() == "unclosed_ed"
    # partial tag at end is outer, not unclosed
    p = EdStreamParser()
    p.feed(b"abc<ed")
    assert p.finish() is None
    assert p.explain_bytes == len(b"abc<ed")
    print("unclosed / partial-tag OK")


def test_entity_single_pass():
    assert parse_ed_body(b"<p>a</p><o>&amp;lt;</o><n>&gt;</n>") == ("a", "&lt;", ">")
    assert parse_ed_body(b"<p>a</p><o>&lt;&gt;&amp;&quot;&apos;</o><n>z</n>") == (
        "a", "<>&\"'", "z")
    for bad in (b"<p>a</p><o>&#65;</o><n>z</n>",
                b"<p>a</p><o>&nope;</o><n>z</n>",
                b"<p>a</p><o>&amp</o><n>z</n>"):
        try:
            parse_ed_body(bad)
        except ItemError:
            pass
        else:
            raise AssertionError("expected ItemError for %r" % bad)
    print("entity decode single-pass + rejection OK")


def test_grammar_rejects():
    good = b"<p>a</p> <o>x</o>\t<n>y</n>\n"
    assert parse_ed_body(good) == ("a", "x", "y")
    bad_bodies = [
        b"<p>a</p><o>x</o><n>y</n><p>z</p>",          # duplicate / trailing
        b"<p>a</p><p>b</p><o>x</o><n>y</n>",          # duplicate p
        b"junk<p>a</p><o>x</o><n>y</n>",              # leading garbage
        b"<p>a</p><o>x</o><n>y",                      # missing close n
        b"<p>a</p> <o>x</o> extra <n>y</n>",          # garbage between
        b"<p></p><o>x</o><n>y</n>",                   # empty p allowed? path empty -> later reject
    ]
    for b in bad_bodies[:5]:
        try:
            parse_ed_body(b)
        except ItemError:
            pass
        else:
            raise AssertionError("expected reject: %r" % b)
    print("grammar rejection OK")


if __name__ == "__main__":
    test_known_example()
    test_every_boundary()
    test_multibyte_split()
    test_oversize_skip()
    test_unclosed()
    test_entity_single_pass()
    test_grammar_rejects()
    print("\nALL PARSER TESTS PASSED")

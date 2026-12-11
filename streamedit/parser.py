"""Incremental, byte-exact parser for ``<ed>...</ed>`` edit directives.

Design goals (see task spec):

* Arbitrary byte segmentation must produce exactly the same result as feeding the
  whole byte stream at once -- including splits inside multi-byte UTF-8
  sequences (handled by the caller's strict UTF-8 incremental decoder) and
  inside the ASCII tag delimiters.
* The parser never accumulates an oversized ``<ed>`` body: raw body bytes are
  capped at :data:`LIMIT_BODY` (64 KiB).  Once a body exceeds the cap the
  scanner switches to a skip state and only scans for the next ``</ed>``.
* Every closed ``<ed>`` block yields exactly one event:

  - ``("ed", body: bytes)``   -- a within-limit raw body to be decoded/validated
  - ``("bad", reason: str)``   -- an over-limit block (one recorded bad item)

* Bytes outside closed ``<ed>`` blocks are counted as ``explain_bytes``
  ("说明字节"), including stray ``<`` characters.

The scanner is a single cursor over a compacting ``bytearray`` and uses
``bytes.find`` for delimiters, so per-byte Python loops are avoided and memory
stays bounded regardless of chunk size or stream length.
"""

from __future__ import annotations

from typing import List, Tuple

LIMIT_BODY = 64 * 1024  # 体内原字节上限 (inclusive)
LIMIT_FILE = 256 * 1024  # 工作区文件上限 (inclusive)

ED_OPEN = b"<ed>"
ED_CLOSE = b"</ed>"

# The five predefined XML entities, decoded in a single pass (no re-scan of
# replacement text, so ``&amp;lt;`` stays the literal ``&lt;``).
XML_ENTITIES = {
    "lt": "<",
    "gt": ">",
    "amp": "&",
    "quot": '"',
    "apos": "'",
}

_WS = " \t\r\n"


class ItemError(ValueError):
    """The raw body is present but its directive grammar/entities are invalid."""

    def __init__(self, reason: str, detail: str = ""):
        super().__init__(reason + (": " + detail if detail else ""))
        self.reason = reason
        self.detail = detail


def _suffix_prefix_len(buf: bytearray, start: int, end: int, needle: bytes) -> int:
    """Longest k (``1 <= k < len(needle)``) such that ``buf[end-k:end]``
    equals the first ``k`` bytes of ``needle``.

    Used to retain a possible split delimiter tail across ``feed`` calls.
    """
    max_k = min(len(needle) - 1, end - start)
    for k in range(max_k, 0, -1):
        if bytes(buf[end - k:end]) == needle[:k]:
            return k
    return 0


def decode_xml_entities_once(text: str) -> str:
    """Decode the five XML entities in exactly one pass over ``text``.

    Unknown / malformed entities raise :class:`ItemError` with
    ``bad_entity``.
    """
    out: List[str] = []
    i = 0
    n = len(text)
    while i < n:
        ch = text[i]
        if ch == "&":
            semi = text.find(";", i + 1)
            name_len = semi - i - 1 if semi >= 0 else -1
            if semi < 0 or name_len <= 0 or name_len > 12:
                raise ItemError("bad_entity", "malformed entity")
            name = text[i + 1:semi]
            repl = XML_ENTITIES.get(name)
            if repl is None:
                raise ItemError("bad_entity", "unknown entity &%s;" % name)
            out.append(repl)
            i = semi + 1
        else:
            out.append(ch)
            i += 1
    return "".join(out)


def _skip_ws(text: str, i: int) -> int:
    n = len(text)
    while i < n and text[i] in _WS:
        i += 1
    return i


def _read_field(text: str, i: int, open_tag: str, close_tag: str) -> Tuple[str, int]:
    if not text.startswith(open_tag, i):
        raise ItemError("structure", "expected %s" % open_tag)
    i += len(open_tag)
    j = text.find(close_tag, i)
    if j < 0:
        raise ItemError("structure", "missing %s" % close_tag)
    raw_inner = text[i:j]
    return decode_xml_entities_once(raw_inner), j + len(close_tag)


def parse_ed_body(body: bytes) -> Tuple[str, str, str]:
    """Parse and decode a within-limit ``<ed>`` body.

    Grammar (whitespace between the three fields only):

        WS? <p>PATH</p> WS <o>OLD</o> WS <n>NEW</n> WS?

    Each of ``<p>/<o>/<n>`` and their closing tags must occur exactly once
    (no duplicate field names).  Returns ``(p, o, n)`` as decoded Unicode
    strings.  Raises :class:`ItemError` for any grammar/entity violation.
    """
    try:
        text = body.decode("utf-8")
    except UnicodeDecodeError as exc:
        # The stream-wide strict decoder normally catches this first.
        raise ItemError("bad_utf8", str(exc)) from exc

    # Explicit no-duplicate check on the literal field tokens.  Content that
    # wants a literal tag must use XML entities (e.g. ``&lt;p&gt;``).
    for token in ("<p>", "</p>", "<o>", "</o>", "<n>", "</n>"):
        if text.count(token) != 1:
            raise ItemError("duplicate_field", "token %s count=%d" % (token, text.count(token)))

    i = _skip_ws(text, 0)
    p, i = _read_field(text, i, "<p>", "</p>")
    i = _skip_ws(text, i)
    o, i = _read_field(text, i, "<o>", "</o>")
    i = _skip_ws(text, i)
    n_val, i = _read_field(text, i, "<n>", "</n>")
    i = _skip_ws(text, i)
    if i != len(text):
        raise ItemError("structure", "trailing bytes after <n>")
    return p, o, n_val


class EdStreamParser:
    """Incremental scanner.  Feed arbitrary byte chunks; collect events."""

    def __init__(self) -> None:
        self.buf = bytearray()
        self.pos = 0
        # state: "outer" | "body" | "skip"
        self.state = "outer"
        self.explain_bytes = 0
        self.closed_blocks = 0
        # Accumulated raw body for the current block (only while <= cap).
        self.body = bytearray()
        self.body_len = 0
        self._events: List[Tuple[str, object]] = []

    # ------------------------------------------------------------------ feed
    def feed(self, data: bytes) -> List[Tuple[str, object]]:
        self.buf.extend(data)
        self._events = []
        self._drive()
        # Compact everything before the cursor; the retained tail is at most
        # len(delimiter)-1 bytes (a possible split tag) in every state.
        if self.pos:
            del self.buf[: self.pos]
            self.pos = 0
        return self._events

    def finish(self) -> str | None:
        """Flush at stream end.

        Returns ``None`` when the stream is well-formed at the tag level,
        otherwise ``"unclosed_ed"`` when an ``<ed>`` was opened without a
        matching ``</ed>``.  Trailing outer bytes are counted as explanation.
        """
        if self.state == "outer":
            if self.pos < len(self.buf):
                self.explain_bytes += len(self.buf) - self.pos
                self.pos = len(self.buf)
            return None
        return "unclosed_ed"

    # ------------------------------------------------------------- state mach
    def _drive(self) -> None:
        b = self.buf
        while self.pos < len(b):
            if self.state == "outer":
                keep_going = self._drive_outer(b)
            elif self.state == "body":
                keep_going = self._drive_body(b)
            else:
                keep_going = self._drive_skip(b)
            if not keep_going:
                # Parked on a possible split-delimiter tail; wait for more
                # bytes instead of re-scanning the same retained suffix.
                return

    def _drive_outer(self, b: bytearray) -> bool:
        """Return True when a delimiter was consumed (loop may continue)."""
        i = b.find(ED_OPEN, self.pos)
        if i >= 0:
            # Bytes [pos, i) are outside any directive -> explanation.
            self.explain_bytes += i - self.pos
            self.pos = i + len(ED_OPEN)
            self.state = "body"
            self.body = bytearray()
            self.body_len = 0
            return True
        # No complete opener: all remaining bytes are outer except a possible
        # suffix that is a prefix of ``<ed>`` (split across chunks).
        k = _suffix_prefix_len(b, self.pos, len(b), ED_OPEN)
        self.explain_bytes += (len(b) - self.pos) - k
        self.pos = len(b) - k
        return False

    def _drive_body(self, b: bytearray) -> bool:
        j = b.find(ED_CLOSE, self.pos)
        if j >= 0:
            seg_len = j - self.pos
            total = self.body_len + seg_len
            self.closed_blocks += 1
            if total <= LIMIT_BODY:
                self.body.extend(b[self.pos:j])
                self.body_len = total
                self._events.append(("ed", bytes(self.body)))
                self.pos = j + len(ED_CLOSE)
                self.state = "outer"
            else:
                # Body over the cap and its closing tag is right here: skip
                # the whole block, record exactly one bad item.
                self._events.append(("bad", "body_too_large"))
                self.pos = j + len(ED_CLOSE)
                self.state = "outer"
            return True

        # No closing tag in this buffer.  Keep a possible ``</ed>`` prefix at
        # the tail unclassified so a split close is detected next feed.
        k = _suffix_prefix_len(b, self.pos, len(b), ED_CLOSE)
        cut = len(b) - k
        seg_len = cut - self.pos
        total = self.body_len + seg_len
        if total <= LIMIT_BODY:
            if seg_len:
                self.body.extend(b[self.pos:cut])
                self.body_len = total
            self.pos = cut
            return False

        # The raw body has crossed 64 KiB before any closing tag: enter the
        # skip state and emit the single bad item for this block.
        self.closed_blocks += 1
        self._events.append(("bad", "body_too_large"))
        self.body = bytearray()
        self.body_len = total
        self.state = "skip"
        self.pos = len(b) - k
        return False

    def _drive_skip(self, b: bytearray) -> bool:
        j = b.find(ED_CLOSE, self.pos)
        if j >= 0:
            self.pos = j + len(ED_CLOSE)
            self.state = "outer"
            return True
        k = _suffix_prefix_len(b, self.pos, len(b), ED_CLOSE)
        self.pos = len(b) - k
        return False

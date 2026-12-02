"""Incremental stop-word matcher for streaming text.

The gateway must never emit text that could later turn out to be the beginning
of a stop word.  The matcher therefore holds back the longest suffix of
everything received so far that is still a *proper* prefix of some stop word,
and publishes every other character immediately.  When the text ends naturally
the held-back tail is flushed; when a stop word matches, nothing from the start
of the match onwards is ever published.

Stop words are matched as literal, case-sensitive strings.  Because matching
runs on the concatenated text rather than on individual tokens, a stop word can
span any number of token (chunk) boundaries.
"""

from __future__ import annotations

from dataclasses import dataclass, field


class PrefixMismatch(Exception):
    """The retried generation no longer matches the buffered prefix."""

    def __init__(self, position: int, buffered: str, retried: str):
        self.position = position
        self.buffered = buffered
        self.retried = retried
        super().__init__(
            f"补跑正文与已发送前缀在第 {position + 1} 个字符处不一致"
            f"（缓冲为 {buffered!r}，补跑为 {retried!r}）"
        )


def _dedupe(stop_words):
    seen = set()
    ordered = []
    for word in stop_words:
        if not isinstance(word, str):
            raise TypeError("stop words must be strings")
        if word not in seen:
            seen.add(word)
            ordered.append(word)
    return ordered


@dataclass
class StopWordFilter:
    """Stateful streaming stop-word filter.

    Feed text with :meth:`feed`, which returns the text that is safe to
    publish.  Call :meth:`flush` at the natural end of the stream.  Once
    :attr:`matched` is true no further text is emitted.

    An empty stop word matches immediately, before any text is generated, and
    suppresses the whole reply.
    """

    stop_words: list[str]
    _pending: str = field(init=False, default="", repr=False)
    _matched_word: str | None = field(init=False, default=None)
    _empty_match: bool = field(init=False, default=False)

    def __post_init__(self):
        self.stop_words = _dedupe(self.stop_words)
        # Longest first so that, when several words start at the same offset,
        # the reported word is the most specific one.
        self.stop_words.sort(key=len, reverse=True)
        self._empty_match = "" in self.stop_words

    @property
    def matched(self) -> bool:
        return self._matched_word is not None or self._empty_match

    @property
    def matched_word(self) -> str | None:
        if self._empty_match and self._matched_word is None:
            return ""
        return self._matched_word

    @property
    def held_back(self) -> str:
        """Suffix withheld because it may still grow into a stop word."""
        return self._pending

    def feed(self, chunk: str) -> str:
        """Consume ``chunk`` and return the newly safe prefix to publish."""
        if not isinstance(chunk, str):
            raise TypeError("chunk must be a string")
        if not chunk or self.matched:
            return ""

        text = self._pending + chunk

        # A stop word may begin in the previously withheld text and finish in
        # this chunk, so scan the combined text.  The earliest start wins:
        # everything from that point on must be suppressed.
        best_index = -1
        best_word = None
        for word in self.stop_words:
            if not word:
                continue
            index = text.find(word)
            if index != -1 and (best_index == -1 or index < best_index):
                best_index = index
                best_word = word

        if best_word is not None:
            safe = text[:best_index]
            self._matched_word = best_word
            self._pending = ""
            return safe

        # No complete match.  Only a proper prefix of a stop word needs to be
        # withheld; every character before the longest such suffix is certain
        # never to become part of a stop word.
        hold = 0
        for word in self.stop_words:
            if not word:
                continue
            longest = min(len(word) - 1, len(text))
            for length in range(longest, hold, -1):
                if text.endswith(word[:length]):
                    hold = length
                    break

        cut = len(text) - hold
        safe = text[:cut]
        self._pending = text[cut:]
        return safe

    def flush(self) -> str:
        """Natural end of stream: release the held-back tail (no match)."""
        tail = self._pending
        self._pending = ""
        if self.matched:
            return ""
        return tail


@dataclass
class PrefixAligner:
    """Check a retried generation against the text already buffered.

    A retried generation restarts from the original request, so it re-produces
    the prefix that was already published before the failure.  This aligner
    consumes the retried text character by character and compares it with the
    buffered text: matched characters are dropped (they are already in the
    buffer), and the first character after the buffered prefix is returned as
    the new text to append.

    The comparison cursor only remembers an event index and an offset into the
    current buffered chunk, so the extra memory it needs is constant and does
    not grow with the length of the buffered reply.

    ``total`` is the number of characters already published.  ``feed`` returns
    ``(aligned, remainder)``: ``aligned`` becomes true once the whole buffered
    prefix has been matched; ``remainder`` is the part of the fed text that
    follows the prefix.  The first call that returns ``aligned=True`` may carry
    a non-empty remainder (alignment can happen mid-chunk).  If a character
    differs, :class:`PrefixMismatch` is raised.
    """

    events: list[dict]
    total: int
    _index: int = field(init=False, default=-1, repr=False)
    _text: str = field(init=False, default="", repr=False)
    _offset: int = field(init=False, default=0, repr=False)
    _position: int = field(init=False, default=0, repr=False)

    def __post_init__(self):
        if self._position < self.total:
            self._load_next()

    @property
    def aligned(self) -> bool:
        return self._position >= self.total

    @property
    def position(self) -> int:
        """How many buffered characters have been matched so far."""
        return self._position

    def _load_next(self) -> None:
        while True:
            self._index += 1
            if self._index >= len(self.events):
                # ``total`` must equal the number of buffered characters.
                raise ValueError("确认前缀长度超过了缓冲正文长度")
            event = self.events[self._index]
            if event["type"] == "chunk" and event["data"]["text"]:
                self._text = event["data"]["text"]
                self._offset = 0
                return

    def feed(self, text: str) -> tuple[bool, str]:
        """Compare ``text`` with the buffered prefix.

        Returns ``(aligned, remainder)``; raises :class:`PrefixMismatch` at the
        first differing character.  Once aligned, every call returns the whole
        ``text`` as remainder and no further comparison happens.
        """
        if self.aligned:
            return True, text
        index = 0
        while index < len(text) and self._position < self.total:
            if self._offset >= len(self._text):
                self._load_next()
            if self._text[self._offset] != text[index]:
                raise PrefixMismatch(self._position, self._text[self._offset], text[index])
            self._offset += 1
            self._position += 1
            index += 1
        if self._position >= self.total:
            return True, text[index:]
        return False, ""



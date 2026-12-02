import random

import pytest

from app.stopword import StopWordFilter


def expected_output(text, stop_words):
    """Reference semantics: cut at the earliest stop-word occurrence."""
    if "" in stop_words:
        return "", ""
    earliest = None
    word = None
    for candidate in stop_words:
        index = text.find(candidate)
        if index != -1 and (earliest is None or index < earliest):
            earliest = index
            word = candidate
    if earliest is None:
        return text, None
    return text[:earliest], word


@pytest.mark.parametrize(
    "text, stop_words",
    [
        ("hello world", ["world"]),
        ("hello world", ["xyz"]),
        ("abcabc", ["abc"]),
        ("abcabc", ["bc"]),
        ("xxABCyy", ["ABC"]),
        ("a", ["ab"]),
        ("ab", ["ab"]),
        ("ab", ["abc"]),
        ("你好，退款已经受理。", ["退款"]),
        ("你好，退款已经受理。", ["已经受理", "退款"]),
        ("prefix", ["", "x"]),
    ],
)
def test_whole_text_single_chunk(text, stop_words):
    stop_filter = StopWordFilter(stop_words)
    output = stop_filter.feed(text)
    expected, matched = expected_output(text, stop_words)
    if stop_filter.matched:
        assert output == expected
        assert stop_filter.matched_word == matched
    else:
        # A suffix that could still become a stop word is legitimately held
        # back until flush; what is published must already be final.
        assert expected.startswith(output)
        assert output + stop_filter.flush() == expected


def test_flush_only_at_natural_end():
    stop_filter = StopWordFilter(["end"])
    # "n" is safe ("n" is not a prefix of "end"), and is published at once.
    assert stop_filter.feed("fin") == "fin"
    assert stop_filter.feed("is") == "is"
    assert stop_filter.feed("e") == ""  # "e" held back: prefix of "end"
    assert stop_filter.held_back == "e"
    assert stop_filter.feed("n") == ""  # "en" held back
    assert stop_filter.held_back == "en"
    assert stop_filter.feed("d") == ""  # matched, "end" suppressed
    assert stop_filter.matched
    assert stop_filter.flush() == ""


def test_unmatched_prefix_released_at_natural_end():
    stop_filter = StopWordFilter(["end"])
    assert stop_filter.feed("xen") == "x"
    assert stop_filter.held_back == "en"
    assert stop_filter.flush() == "en"


def test_overlapping_stop_words_longest_match():
    stop_filter = StopWordFilter(["abc", "abcd"])
    assert stop_filter.feed("x") == "x"
    stop_filter.feed("abcd")
    assert stop_filter.matched_word == "abcd"


def test_earliest_match_wins():
    stop_filter = StopWordFilter(["zzz", "bc"])
    assert stop_filter.feed("abcd") == "a"
    assert stop_filter.matched_word == "bc"
    assert stop_filter.feed("zzz") == ""


def test_case_sensitive():
    stop_filter = StopWordFilter(["Stop"])
    assert stop_filter.feed("Stop") == ""
    assert stop_filter.matched

    other = StopWordFilter(["Stop"])
    assert other.feed("stop") == "stop"
    assert not other.matched


def test_whitespace_stop_word_spans_chunks():
    stop_filter = StopWordFilter(["a b"])
    output = stop_filter.feed("x a") + stop_filter.feed(" ") + stop_filter.feed("b")
    assert output == "x "
    assert stop_filter.matched


def test_random_chunking_never_leaks_stop_word():
    rng = random.Random(20261201)
    alphabet = "ab元客"
    stop_words = ["ab", "ba", "aab", "客", "元客"]
    for _ in range(300):
        length = rng.randint(0, 30)
        text = "".join(rng.choice(alphabet) for _ in range(length))
        expected, matched_word = expected_output(text, stop_words)

        stop_filter = StopWordFilter(stop_words)
        output = ""
        position = 0
        while position < len(text):
            size = rng.randint(1, 4)
            chunk = text[position : position + size]
            position += size
            output += stop_filter.feed(chunk)
            # Every published character must already be final.
            assert expected.startswith(output)
        if not stop_filter.matched:
            output += stop_filter.flush()
        assert output == expected
        assert stop_filter.matched_word == matched_word


def _chunk_events(*texts):
    return [
        {"seq": index, "type": "chunk", "data": {"index": index, "text": text}}
        for index, text in enumerate(texts)
    ]


def test_prefix_aligner_drops_buffered_prefix_across_token_boundaries():
    from app.stopword import PrefixAligner

    aligner = PrefixAligner(_chunk_events("您", "好，", "退"), 4)
    assert aligner.feed("您好，") == (False, ""  )
    assert aligner.feed("退款") == (True, "款")
    # Once aligned, everything is new text.
    assert aligner.feed("申请") == (True, "申请")
    assert aligner.position == 4


def test_prefix_aligner_alignment_mid_chunk_and_exact_end():
    from app.stopword import PrefixAligner

    aligner = PrefixAligner(_chunk_events("abcdef"), 6)
    assert aligner.feed("abc") == (False, "")
    assert aligner.feed("defxyz") == (True, "xyz")

    exact = PrefixAligner(_chunk_events("abcdef"), 6)
    assert exact.feed("abcdef") == (True, "")
    assert exact.aligned


def test_prefix_aligner_detects_mismatch():
    import pytest

    from app.stopword import PrefixAligner, PrefixMismatch

    aligner = PrefixAligner(_chunk_events("abc"), 3)
    with pytest.raises(PrefixMismatch) as excinfo:
        aligner.feed("abX")
    assert excinfo.value.position == 2


def test_prefix_aligner_memory_does_not_grow_with_buffered_text():
    import tracemalloc

    from app.stopword import PrefixAligner

    def peak_for(total):
        events = _chunk_events(*["x" * 100] * (total // 100))
        events.append({"seq": 0, "type": "chunk", "data": {"text": "x" * (total % 100)}})
        count = sum(len(event["data"]["text"]) for event in events)
        tracemalloc.start()
        aligner = PrefixAligner(events, count)
        for _ in range(10):
            aligner.feed("x" * 1000)
        peak = tracemalloc.get_traced_memory()[1]
        tracemalloc.stop()
        return peak, count, aligner.position

    small_peak, small_count, _ = peak_for(1_000)
    large_peak, large_count, _ = peak_for(200_000)
    # The aligner only keeps an index and an offset; a 200x longer buffer must
    # not need more of its own memory.
    assert large_count > 100 * small_count
    assert large_peak <= small_peak + 4096


def test_prefix_aligner_skips_non_chunk_events():
    from app.stopword import PrefixAligner

    events = [{"seq": 0, "type": "start", "data": {}}] + _chunk_events("ab") + [
        {"seq": 3, "type": "retry", "data": {}}
    ]
    aligner = PrefixAligner(events, 2)
    assert aligner.feed("ab") == (True, "")

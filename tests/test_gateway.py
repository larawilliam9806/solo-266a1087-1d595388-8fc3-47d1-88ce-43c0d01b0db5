import asyncio
import json
import os
import sys

import pytest

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))

from app.server import create_app  # noqa: E402


class ScriptedGenerator:
    """Generator whose replies are controlled by the test.

    ``scripts`` maps a prompt to its list of fragments.  If ``gate_prompt`` is
    given, the stream for that prompt blocks after its first fragment until
    ``release_gate`` is set, which lets a test freeze one job mid-generation.

    ``retry_scripts`` optionally maps a prompt to the fragments used by the
    second attempt (``stream(prompt, attempt=1)``); by default a retry replays
    the same script.  ``fail`` maps an attempt number to the (prompt, count at
    which to raise) pair, so a test can make the first or the retry attempt
    fail mid-stream.
    """

    def __init__(
        self,
        scripts,
        gate_prompt=None,
        fragment_delay=0.0,
        retry_scripts=None,
        fail=None,
    ):
        self.scripts = scripts
        self.retry_scripts = retry_scripts or {}
        self.started = []
        self.attempts = []
        self.finished = []
        self.pulled = {}
        self.fail = fail or {}
        self.gate_prompt = gate_prompt
        self.gate_hit = asyncio.Event()
        self.release_gate = asyncio.Event()
        self.fragment_delay = fragment_delay

    def reply_for(self, prompt):
        return "".join(self.scripts.get(prompt, []))

    async def stream(self, prompt, attempt=0):
        self.started.append(prompt)
        self.attempts.append((prompt, attempt))
        source = self.scripts if attempt == 0 else self.retry_scripts
        fragments = source.get(prompt, self.scripts.get(prompt, []))
        pulled = self.pulled.setdefault(prompt if attempt == 0 else (prompt, attempt), [])
        fail_at = self.fail.get(attempt)
        for fragment in fragments:
            if fail_at is not None and fail_at[0] == prompt and len(pulled) == fail_at[1]:
                raise RuntimeError("scripted generator failure")
            pulled.append(fragment)
            yield fragment
            if self.fragment_delay:
                await asyncio.sleep(self.fragment_delay)
            if prompt == self.gate_prompt and len(pulled) == 1:
                self.gate_hit.set()
                await self.release_gate.wait()
        if fail_at is not None and fail_at[0] == prompt:
            raise RuntimeError("scripted generator failure")
        self.finished.append(prompt)



class SSEReader:
    """Minimal SSE parser over an aiohttp response content stream."""

    def __init__(self, response):
        self.response = response
        self.content = response.content
        self._buffer = b""

    def close(self):
        self.response.close()

    async def next_event(self, timeout=5.0):
        async def _read():
            while True:
                separator = self._buffer.find(b"\n\n")
                if separator != -1:
                    raw = self._buffer[:separator]
                    self._buffer = self._buffer[separator + 2 :]
                    return raw
                chunk = await self.content.readany()
                if not chunk:
                    return None
                self._buffer += chunk

        while True:
            raw = await asyncio.wait_for(_read(), timeout=timeout)
            if raw is None:
                return None
            event = {"event": "message", "data": "", "id": None}
            for line in raw.split(b"\n"):
                if line.startswith(b"event: "):
                    event["event"] = line[7:].decode()
                elif line.startswith(b"data: "):
                    event["data"] += line[6:].decode()
                elif line.startswith(b"id: "):
                    event["id"] = int(line[4:])
            if event["data"]:
                event["parsed"] = json.loads(event["data"])
                return event
            # Comment / retry preamble frames carry no data.\n

    async def collect_until_done(self, timeout=10.0):
        events = []
        while True:
            event = await self.next_event(timeout=timeout)
            if event is None:
                break
            events.append(event)
            if event["event"] == "done":
                break
        return events


def chunks_of(events):
    return [event["parsed"]["text"] for event in events if event["event"] == "chunk"]


def done_of(events):
    done = [event for event in events if event["event"] == "done"]
    assert done, f"no done event in {events}"
    return done[-1]["parsed"]


@pytest.fixture
def make_client(aiohttp_client):
    async def _make(scripts, gate_prompt=None, fragment_delay=0.0, **generator_kw):
        generator = ScriptedGenerator(
            scripts,
            gate_prompt=gate_prompt,
            fragment_delay=fragment_delay,
            **generator_kw,
        )
        app = create_app(generator)
        client = await aiohttp_client(app)
        return client, generator

    return _make


async def _post_job(client, prompt, stop_words=None, demo=None):
    body = {"prompt": prompt, "stop_words": stop_words or []}
    if demo is not None:
        body["demo"] = demo
    response = await client.post("/api/jobs", json=body)
    assert response.status == 201, await response.text()
    return await response.json()


async def _status(client, job_id):
    response = await client.get(f"/api/jobs/{job_id}")
    assert response.status == 200
    return await response.json()


async def test_jobs_run_one_at_a_time(make_client):
    client, generator = await make_client(
        {"a": ["A1", "A2"], "b": ["B1"]}, gate_prompt="a"
    )

    first = await _post_job(client, "a")
    second = await _post_job(client, "b")

    await asyncio.wait_for(generator.gate_hit.wait(), timeout=5)
    # The first job is frozen mid-stream, so the second must still be queued.
    assert (await _status(client, first["job_id"]))["state"] == "running"
    status = await _status(client, second["job_id"])
    assert status["state"] == "queued"
    assert status["jobs_ahead"] == 1
    assert generator.started == ["a"]

    generator.release_gate.set()
    reader = SSEReader(await client.get(second["stream_url"]))
    events = await reader.collect_until_done()
    assert "".join(chunks_of(events)) == "B1"
    assert generator.started == ["a", "b"]


async def test_stop_word_truncates_across_fragments_and_stops_generation(make_client):
    # "BC" is spread over fragments "xA", "B", "CD", "y".
    client, generator = await make_client({"p": ["xA", "B", "CD", "y"]})
    job = await _post_job(client, "p", ["BC"])

    events = await SSEReader(await client.get(job["stream_url"])).collect_until_done()

    assert "".join(chunks_of(events)) == "xA"
    done = done_of(events)
    assert done["reason"] == "stopword"
    assert done["matched"] == "BC"
    # No token after the match was pulled, and the stream was not exhausted.
    assert generator.pulled["p"] == ["xA", "B", "CD"]
    assert generator.finished == []


async def test_prefix_held_back_and_flushed_on_natural_end(make_client):
    # "ab" is a proper prefix of "abc" but never completes, so it must be
    # released only at natural end.
    client, _generator = await make_client({"p": ["x", "ab"]})
    job = await _post_job(client, "p", ["abc"])

    events = await SSEReader(await client.get(job["stream_url"])).collect_until_done()

    chunk_events = [event for event in events if event["event"] == "chunk"]
    assert [event["parsed"]["text"] for event in chunk_events] == ["x", "ab"]
    assert [event["parsed"]["index"] for event in chunk_events] == [0, 1]
    done = done_of(events)
    assert done["reason"] == "natural"
    assert done["matched"] is None


async def test_nothing_that_could_complete_stop_word_is_published_early(make_client):
    # Stop word "hello" arrives one character at a time: no chunk may be sent
    # before the decision is known, and then it matches.
    client, _generator = await make_client({"p": ["he", "l", "l", "o", "!"]})
    job = await _post_job(client, "p", ["hello"])

    events = await SSEReader(await client.get(job["stream_url"])).collect_until_done()

    assert chunks_of(events) == []
    done = done_of(events)
    assert done["reason"] == "stopword"
    assert done["matched"] == "hello"


async def test_empty_stop_word_matches_before_generation(make_client):
    client, generator = await make_client({"p": ["text"]})
    job = await _post_job(client, "p", [""])

    events = await SSEReader(await client.get(job["stream_url"])).collect_until_done()

    assert chunks_of(events) == []
    assert generator.started == []
    assert done_of(events)["reason"] == "stopword"


async def test_stop_word_match_lets_queued_job_start_immediately(make_client):
    client, generator = await make_client(
        {"first": ["ok ", "STOP", "late"], "second": ["next"]}
    )
    job_ids = {
        "first": (await _post_job(client, "first", ["STOP"]))["job_id"],
        "second": (await _post_job(client, "second"))["job_id"],
    }
    second = {"stream_url": f"/api/jobs/{job_ids['second']}/events"}

    events = await SSEReader(await client.get(second["stream_url"])).collect_until_done()

    assert "".join(chunks_of(events)) == "next"
    assert generator.pulled["first"] == ["ok ", "STOP"]
    assert generator.started == ["first", "second"]

    first_id = job_ids["first"]
    first_status = await _status(client, first_id)
    assert first_status["state"] == "done"
    assert first_status["reason"] == "stopword"
    assert generator.finished == ["second"]


async def test_pause_keeps_generating_and_resume_replays_in_order(make_client):
    fragments = ["alpha ", "beta ", "gamma ", "delta"]
    client, _generator = await make_client({"p": fragments}, fragment_delay=0.06)
    job = await _post_job(client, "p")
    job_id = job["job_id"]

    reader = SSEReader(await client.get(job["stream_url"]))
    first = await reader.next_event()
    while first["event"] != "chunk":
        first = await reader.next_event(timeout=5)
    assert first["event"] == "chunk"

    pause = await client.post(f"/api/jobs/{job_id}/pause")
    assert pause.status == 200
    assert (await pause.json())["paused"] is True

    # Generation keeps going while delivery is paused.
    loop = asyncio.get_running_loop()
    deadline = loop.time() + 5
    while True:
        status = await _status(client, job_id)
        if status["state"] == "done":
            break
        assert loop.time() < deadline, "generation stalled by pause"
        await asyncio.sleep(0.05)
    assert status["paused"] is True
    assert status["chunk_count"] == len(fragments)

    # Delivery really is gated: nothing reaches any subscriber while paused,
    # even though the whole reply is already in the buffer.
    with pytest.raises(asyncio.TimeoutError):
        await reader.next_event(timeout=0.6)
    other = SSEReader(await client.get(job["stream_url"] + f"?after={first['id']}"))
    with pytest.raises(asyncio.TimeoutError):
        await other.next_event(timeout=0.6)

    resume = await client.post(f"/api/jobs/{job_id}/resume")
    assert resume.status == 200
    assert (await resume.json())["paused"] is False

    rest = await reader.collect_until_done()
    combined = first["parsed"]["text"] + "".join(chunks_of(rest))
    assert combined == "".join(fragments)
    indices = [first["parsed"]["index"]] + [
        event["parsed"]["index"] for event in rest if event["event"] == "chunk"
    ]
    assert indices == list(range(len(fragments)))
    assert done_of(rest)["reason"] == "natural"

    # A second subscriber that connected during the pause gets exactly the
    # fragments after its own cursor, each once.
    other_rest = await other.collect_until_done()
    other_indices = [
        event["parsed"]["index"] for event in other_rest if event["event"] == "chunk"
    ]
    assert other_indices == list(range(1, len(fragments)))
    assert "".join(chunks_of(other_rest)) == "".join(fragments)[len(first["parsed"]["text"]):]


async def test_pause_before_subscribing_holds_back_finished_job(make_client):
    """A job may finish while delivery is paused; subscribers still get every
    fragment, in order, only after resuming."""
    client, _generator = await make_client({"p": ["a", "b"]})
    job = await _post_job(client, "p")
    job_id = job["job_id"]

    await client.post(f"/api/jobs/{job_id}/pause")
    loop = asyncio.get_running_loop()
    deadline = loop.time() + 5
    while True:
        status = await _status(client, job_id)
        if status["state"] == "done":
            break
        assert loop.time() < deadline
        await asyncio.sleep(0.05)
    assert status["paused"] is True

    reader = SSEReader(await client.get(job["stream_url"]))
    with pytest.raises(asyncio.TimeoutError):
        await reader.next_event(timeout=0.6)

    await client.post(f"/api/jobs/{job_id}/resume")
    rest = await reader.collect_until_done()
    assert "".join(chunks_of(rest)) == "ab"
    assert done_of(rest)["reason"] == "natural"


async def test_reconnect_replays_only_missing_fragments_once(make_client):
    fragments = ["one ", "two ", "three ", "four"]
    client, _generator = await make_client({"p": fragments})
    job = await _post_job(client, "p")

    reader = SSEReader(await client.get(job["stream_url"]))
    seen = []
    while len(seen) < 2:
        event = await reader.next_event(timeout=5)
        assert event is not None
        if event["event"] == "chunk":
            seen.append(event)

    # Simulate a page reload: the old stream is abandoned and the page
    # reconnects with its cursor.
    reader.close()
    await asyncio.sleep(0.4)

    last_seq = seen[-1]["id"]
    resumed = SSEReader(await client.get(job["stream_url"] + f"?after={last_seq}"))
    events = await resumed.collect_until_done()
    texts = chunks_of(events)
    combined = "".join(item["parsed"]["text"] for item in seen) + "".join(texts)
    assert combined == "".join(fragments)
    indices = [item["parsed"]["index"] for item in seen] + [
        event["parsed"]["index"] for event in events if event["event"] == "chunk"
    ]
    assert indices == list(range(len(fragments)))
    assert done_of(events)["reason"] == "natural"


async def test_last_event_id_header_is_honoured(make_client):
    client, _generator = await make_client({"p": ["a", "b", "c"]})
    job = await _post_job(client, "p")
    reader = SSEReader(await client.get(job["stream_url"]))
    first = await reader.next_event()
    while first["event"] != "chunk":
        first = await reader.next_event(timeout=5)
    reader.close()

    resumed = await client.get(
        job["stream_url"], headers={"Last-Event-ID": str(first["id"])}
    )
    events = await SSEReader(resumed).collect_until_done()
    assert "".join(chunks_of(events)) == "bc"


async def test_stop_words_accept_newline_string_and_validate_input(make_client):
    client, _generator = await make_client({"p": ["abc"]})
    response = await client.post(
        "/api/jobs", json={"prompt": "p", "stop_words": "b\nc，zzz"}
    )
    assert response.status == 201
    job = await response.json()

    events = await SSEReader(await client.get(job["stream_url"])).collect_until_done()
    assert "".join(chunks_of(events)) == "a"
    assert done_of(events)["matched"] == "b"

    bad = await client.post("/api/jobs", json={"prompt": "p", "stop_words": [1]})
    assert bad.status == 400
    empty = await client.post("/api/jobs", json={"prompt": "   "})
    assert empty.status == 400
    unknown = await client.get("/api/jobs/nope")
    assert unknown.status == 404
    unknown_stream = await client.get("/api/jobs/nope/events")
    assert unknown_stream.status == 404


async def test_stop_word_and_pause_together(make_client):
    """Pausing during a run that later hits a stop word still replays only the
    safe text, in order, and marks the job as stop-word terminated."""
    client, generator = await make_client(
        {"p": ["keep ", "this ", "SEC", "RET", "tail"]}
    )
    job = await _post_job(client, "p", ["SECRET"])
    reader = SSEReader(await client.get(job["stream_url"]))
    first = await reader.next_event()
    while first["event"] != "chunk":
        first = await reader.next_event(timeout=5)

    await client.post(f"/api/jobs/{job['job_id']}/pause")
    await asyncio.sleep(0.3)
    status = await _status(client, job["job_id"])
    assert status["state"] == "done"
    assert status["reason"] == "stopword"
    await client.post(f"/api/jobs/{job['job_id']}/resume")

    rest = await reader.collect_until_done()
    combined = first["parsed"]["text"] + "".join(chunks_of(rest))
    assert combined == "keep this "
    assert done_of(rest)["matched"] == "SECRET"
    assert generator.pulled["p"] == ["keep ", "this ", "SEC", "RET"]


# ---------------------------------------------------------------------------
# Retry: generator fails mid-stream, gateway re-runs the original request,
# aligns the retried text against the buffer and continues the same cursor.
# ---------------------------------------------------------------------------


async def test_retry_aligns_prefix_and_appends_only_new_text(make_client):
    first = ["您", "好，", "退"]
    retried = ["您好，退", "款申请", "提交后", "一般会"]
    client, generator = await make_client(
        {"p": first},
        retry_scripts={"p": retried},
        fail={0: ("p", 3)},
    )
    job = await _post_job(client, "p")

    events = await SSEReader(await client.get(job["stream_url"])).collect_until_done()

    chunk_events = [event for event in events if event["event"] == "chunk"]
    texts = [event["parsed"]["text"] for event in chunk_events]
    # The first attempt published "您好，退"; the retry drops that prefix
    # (including the part that is new inside its own first token) and appends
    # only what follows.
    assert texts == ["您", "好，", "退", "款申请", "提交后", "一般会"]
    assert "".join(texts) == "".join(retried)
    assert [event["parsed"]["index"] for event in chunk_events] == list(range(len(texts)))
    # The SSE cursor is continuous: one retry marker between the two attempts.
    assert [event["event"] for event in events] == (
        ["start"] + ["chunk"] * 3 + ["retry"] + ["chunk"] * 3 + ["done"]
    )
    assert [event["id"] for event in events] == list(range(len(events)))

    retry_event = [event for event in events if event["event"] == "retry"][0]
    assert retry_event["parsed"]["attempt"] == 2
    assert retry_event["parsed"]["char_count"] == 4

    done = done_of(events)
    assert done["reason"] == "natural"
    assert done["attempts"] == 2
    assert done["retry_outcome"] == "aligned"
    assert done["interrupted"] is False
    # Same job: two attempts of the original prompt, no new job created.
    assert generator.attempts == [("p", 0), ("p", 1)]
    status = await _status(client, job["job_id"])
    assert status["state"] == "done" and status["attempts"] == 2


async def test_retry_stop_word_cut_after_aligned_prefix(make_client):
    client, generator = await make_client(
        {"p": ["alpha ", "beta ", "gam"]},
        retry_scripts={"p": ["alpha ", "beta ", "gamma ", "STOP", "late"]},
        fail={0: ("p", 3)},
    )
    job = await _post_job(client, "p", ["STOP"])

    events = await SSEReader(await client.get(job["stream_url"])).collect_until_done()

    assert "".join(chunks_of(events)) == "alpha beta gamma "
    done = done_of(events)
    assert done["reason"] == "stopword"
    assert done["matched"] == "STOP"
    assert done["attempts"] == 2
    assert done["retry_outcome"] == "aligned"
    assert done["interrupted"] is False
    # The retry stopped pulling at the stop word, exactly like a first run.
    assert generator.pulled[("p", 1)] == ["alpha ", "beta ", "gamma ", "STOP"]


async def test_retry_prefix_mismatch_keeps_buffer_and_moves_on(make_client):
    client, _generator = await make_client(
        {"p": ["您", "好，", "退"], "q": ["next"]},
        retry_scripts={"p": ["您好，申", "请"]},
        fail={0: ("p", 3)},
    )
    job = await _post_job(client, "p")
    other = await _post_job(client, "q")

    reader = SSEReader(await client.get(job["stream_url"]))
    events = await reader.collect_until_done()
    assert "".join(chunks_of(events)) == "您好，退"
    done = done_of(events)
    assert done["reason"] == "error"
    assert done["interrupted"] is True
    assert done["retry_outcome"] == "prefix_mismatch"
    status = await _status(client, job["job_id"])
    assert status["state"] == "done" and status["interrupted"] is True

    # The next queued reply is processed right after the interrupted one.
    other_events = await SSEReader(
        await client.get(other["stream_url"])
    ).collect_until_done()
    assert "".join(chunks_of(other_events)) == "next"
    assert done_of(other_events)["reason"] == "natural"


async def test_retry_ending_before_prefix_is_interrupted(make_client):
    client, _generator = await make_client(
        {"p": ["a", "b", "c"], "q": ["next"]},
        retry_scripts={"p": ["a"]},
        fail={0: ("p", 2)},
    )
    job = await _post_job(client, "p")
    other = await _post_job(client, "q")

    events = await SSEReader(await client.get(job["stream_url"])).collect_until_done()
    assert "".join(chunks_of(events)) == "ab"
    done = done_of(events)
    assert done["reason"] == "error"
    assert done["retry_outcome"] == "prefix_incomplete"
    assert done["interrupted"] is True

    other_events = await SSEReader(
        await client.get(other["stream_url"])
    ).collect_until_done()
    assert "".join(chunks_of(other_events)) == "next"


async def test_retry_failing_again_is_interrupted_once(make_client):
    client, generator = await make_client(
        {"p": ["a", "b", "c"], "q": ["next"]},
        fail={0: ("p", 2), 1: ("p", 1)},
    )
    job = await _post_job(client, "p")
    other = await _post_job(client, "q")

    events = await SSEReader(await client.get(job["stream_url"])).collect_until_done()
    assert "".join(chunks_of(events)) == "ab"
    done = done_of(events)
    assert done["reason"] == "error"
    assert done["retry_outcome"] == "failed"
    assert done["interrupted"] is True
    # Exactly two attempts of the original prompt: no endless retry loop.
    assert generator.attempts[:2] == [("p", 0), ("p", 1)]

    other_events = await SSEReader(
        await client.get(other["stream_url"])
    ).collect_until_done()
    assert "".join(chunks_of(other_events)) == "next"


async def test_retry_respects_paused_delivery_and_cursor(make_client):
    client, _generator = await make_client(
        {"p": ["one ", "two "]},
        retry_scripts={"p": ["one ", "two ", "three ", "four"]},
        fail={0: ("p", 2)},
    )
    job = await _post_job(client, "p")
    reader = SSEReader(await client.get(job["stream_url"]))
    seen = []
    while len(seen) < 2:
        event = await reader.next_event(timeout=5)
        assert event is not None
        if event["event"] == "chunk":
            seen.append(event)
    reader.close()

    # A page that reconnects with its cursor during the retry still gets
    # exactly the tail, once, from the same job.
    resumed = SSEReader(
        await client.get(job["stream_url"] + f"?after={seen[-1]['id']}")
    )
    events = await resumed.collect_until_done()
    assert [event["event"] for event in events] == ["retry", "chunk", "chunk", "done"]
    assert "".join(chunks_of(events)) == "three four"
    assert done_of(events)["retry_outcome"] == "aligned"


async def test_demo_modes_validate_and_use_local_generator(aiohttp_client):
    from app.generator import LocalGenerator

    app = create_app(LocalGenerator(0))
    client = await aiohttp_client(app)

    bad = await client.post("/api/jobs", json={"prompt": "x", "demo": "nope"})
    assert bad.status == 400

    aligned = await _post_job(client, "我想申请退款", demo="aligned")
    events = await SSEReader(
        await client.get(aligned["stream_url"])
    ).collect_until_done()
    assert done_of(events)["reason"] == "natural"
    assert done_of(events)["retry_outcome"] == "aligned"
    assert "".join(chunks_of(events)) == LocalGenerator(0).reply_for("我想申请退款")
    assert "retry" in [event["event"] for event in events]

    mismatch = await _post_job(client, "我想申请退款", demo="mismatch")
    events = await SSEReader(
        await client.get(mismatch["stream_url"])
    ).collect_until_done()
    done = done_of(events)
    assert done["reason"] == "error"
    assert done["retry_outcome"] == "prefix_mismatch"
    # The published prefix is preserved exactly as first generated.
    assert "".join(chunks_of(events)) == LocalGenerator(0).reply_for("我想申请退款")[:12]


async def test_retry_while_delivery_paused_replays_from_buffer_once(make_client):
    client, _generator = await make_client(
        {"p": ["a", "b", "c"]},
        retry_scripts={"p": ["a", "b", "c", "d", "e"]},
        fail={0: ("p", 2)},
    )
    job = await _post_job(client, "p")
    await client.post(f"/api/jobs/{job['job_id']}/pause")

    loop = asyncio.get_running_loop()
    deadline = loop.time() + 5
    while True:
        status = await _status(client, job["job_id"])
        if status["state"] == "done":
            break
        assert loop.time() < deadline
        await asyncio.sleep(0.05)
    assert status["retry_outcome"] == "aligned"
    assert status["attempts"] == 2

    # Delivery used the server buffer, not the page cursor: after resuming,
    # every fragment arrives once in order, with no text repeated from the
    # first attempt.
    await client.post(f"/api/jobs/{job['job_id']}/resume")
    events = await SSEReader(
        await client.get(job["stream_url"])
    ).collect_until_done()
    assert "".join(chunks_of(events)) == "abcde"
    done = done_of(events)
    assert done["reason"] == "natural" and done["interrupted"] is False
    assert [event["parsed"]["index"] for event in events if event["event"] == "chunk"] == [
        0, 1, 2, 3, 4
    ]


async def test_retry_stop_word_can_span_retry_token_boundaries(make_client):
    # The first attempt fails inside "SEC"; the retry uses different tokens in
    # which the stop word "SECRET" spans two fragments.
    client, generator = await make_client(
        {"p": ["keep ", "SEC"]},
        retry_scripts={"p": ["keep ", "SECR", "ET", "late"]},
        fail={0: ("p", 2)},
    )
    job = await _post_job(client, "p", ["SECRET"])

    events = await SSEReader(await client.get(job["stream_url"])).collect_until_done()
    assert "".join(chunks_of(events)) == "keep "
    done = done_of(events)
    assert done["reason"] == "stopword"
    assert done["matched"] == "SECRET"
    assert done["retry_outcome"] == "aligned"
    assert done["interrupted"] is False
    assert generator.pulled[("p", 1)] == ["keep ", "SECR", "ET"]

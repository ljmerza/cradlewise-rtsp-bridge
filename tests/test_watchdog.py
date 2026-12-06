"""Unit tests for the session watchdog in bridge.py (run with `pytest tests`).

Needs the runtime deps (aiortc, av, ...); skipped when they aren't installed.
"""

import asyncio
import os
import sys
import time
from pathlib import Path

import pytest

pytest.importorskip("aiortc")
from aiortc import MediaStreamTrack
from aiortc.contrib.media import MediaRelay
from aiortc.mediastreams import MediaStreamError

os.environ.setdefault("CRADLEWISE_EMAIL", "test@example.com")
os.environ.setdefault("CRADLEWISE_PASSWORD", "unused")
sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
import bridge

STALL = 1.0
PUBLISH = 0.3


class _Feed(MediaStreamTrack):
    """Upstream stand-in: a frame every `interval` s, then stall or end.

    `pause_after` frames in, it goes quiet for `pause` s once, then carries on.
    """

    kind = "video"

    def __init__(self, interval=0.02, frames=None, then="stall", pause_after=None, pause=0.0):
        super().__init__()
        self._interval = interval
        self._left = frames
        self._then = then
        self._pause_after = pause_after
        self._pause = pause
        self._sent = 0

    async def recv(self):
        if self._left is not None:
            if self._left == 0:
                if self._then == "end":
                    raise MediaStreamError
                await asyncio.sleep(3600)
            self._left -= 1
        if self._pause_after is not None and self._sent == self._pause_after:
            await asyncio.sleep(self._pause)
        await asyncio.sleep(self._interval)
        self._sent += 1
        return object()


async def _pull(track, count=None):
    """Recorder stand-in: pulls frames, optionally stopping after `count`."""
    n = 0
    while count is None or n < count:
        await track.recv()
        n += 1


async def _run(upstream, published, consumer, timeout=5):
    task = asyncio.ensure_future(consumer)
    try:
        return await asyncio.wait_for(
            bridge._watch(
                upstream, published, "test", stall_timeout=STALL, publish_timeout=PUBLISH
            ),
            timeout=timeout,
        )
    finally:
        task.cancel()


def test_consumed_track_passes_frames_and_counts_pulls():
    async def go():
        track = bridge._ConsumedTrack(_Feed())
        assert track.pulled == 0
        frame = await track.recv()
        await track.recv()
        assert frame is not None
        assert track.pulled == 2
        assert track.kind == "video"

    asyncio.run(go())


def test_returns_stalled_when_upstream_goes_quiet():
    async def go():
        published = bridge._ConsumedTrack(_Feed())
        return await _run(_Feed(frames=3), published, _pull(published))

    assert asyncio.run(go()) == "stalled"


def test_returns_ended_when_upstream_track_ends():
    async def go():
        published = bridge._ConsumedTrack(_Feed())
        return await _run(_Feed(frames=3, then="end"), published, _pull(published))

    assert asyncio.run(go()) == "ended"


def test_returns_publish_dead_when_recorder_stops_pulling():
    # The 2026-12-06 hang: upstream keeps flowing, but the recorder's mux task
    # has died, so nothing pulls the published track any more. Caught on the
    # short publish timeout, well before the stall timeout.
    async def go():
        published = bridge._ConsumedTrack(_Feed())
        start = time.monotonic()
        reason = await _run(_Feed(), published, _pull(published, count=3))
        return reason, time.monotonic() - start

    reason, elapsed = asyncio.run(go())
    assert reason == "publish_dead"
    assert elapsed < STALL


def test_keeps_watching_while_both_sides_are_healthy():
    async def go():
        published = bridge._ConsumedTrack(_Feed())
        with pytest.raises(asyncio.TimeoutError):
            await _run(_Feed(), published, _pull(published), timeout=1.5)

    asyncio.run(go())


def test_upstream_pause_longer_than_publish_timeout_is_not_a_dead_publish():
    # One source fanned out through a real MediaRelay, as in _stream_session.
    # The crib pauses longer than the publish timeout (but under the stall
    # timeout), and the watchdog is subscribed first so it always sees the
    # first frame after the pause before the recorder has pulled it. A healthy
    # recorder must not be reported dead.
    async def go():
        relay = MediaRelay()
        source = _Feed(pause_after=10, pause=PUBLISH * 2)
        monitor = relay.subscribe(source)
        published = bridge._ConsumedTrack(relay.subscribe(source))
        with pytest.raises(asyncio.TimeoutError):
            await _run(monitor, published, _pull(published), timeout=1.5)

    asyncio.run(go())

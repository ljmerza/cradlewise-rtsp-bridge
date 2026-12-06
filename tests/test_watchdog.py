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
from aiortc.mediastreams import MediaStreamError

os.environ.setdefault("CRADLEWISE_EMAIL", "test@example.com")
os.environ.setdefault("CRADLEWISE_PASSWORD", "unused")
sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
import bridge

TIMEOUT = 0.3


class _Feed(MediaStreamTrack):
    """Upstream stand-in: a frame every `interval` s, then stall or end."""

    kind = "video"

    def __init__(self, interval=0.02, frames=None, then="stall"):
        super().__init__()
        self._interval = interval
        self._left = frames
        self._then = then

    async def recv(self):
        if self._left is not None:
            if self._left == 0:
                if self._then == "end":
                    raise MediaStreamError
                await asyncio.sleep(3600)
            self._left -= 1
        await asyncio.sleep(self._interval)
        return object()


async def _pull(track, count=None):
    """Recorder stand-in: pulls frames, optionally stopping after `count`."""
    n = 0
    while count is None or n < count:
        await track.recv()
        n += 1


async def _run(upstream, consumed, consumer):
    task = asyncio.ensure_future(consumer)
    try:
        return await asyncio.wait_for(
            bridge._watch(upstream, consumed, "test", timeout=TIMEOUT), timeout=5
        )
    finally:
        task.cancel()


def test_consumed_track_passes_frames_and_stamps_pull_time():
    async def go():
        track = bridge._ConsumedTrack(_Feed())
        before = track.last_pulled
        await asyncio.sleep(0.05)
        frame = await track.recv()
        assert frame is not None
        assert track.last_pulled > before
        assert track.kind == "video"

    asyncio.run(go())


def test_returns_stalled_when_upstream_goes_quiet():
    async def go():
        consumed = bridge._ConsumedTrack(_Feed())
        return await _run(_Feed(frames=3), consumed, _pull(consumed))

    assert asyncio.run(go()) == "stalled"


def test_returns_ended_when_upstream_track_ends():
    async def go():
        consumed = bridge._ConsumedTrack(_Feed())
        return await _run(_Feed(frames=3, then="end"), consumed, _pull(consumed))

    assert asyncio.run(go()) == "ended"


def test_returns_publish_dead_when_recorder_stops_pulling():
    # The 2026-12-06 hang: upstream keeps flowing, but the recorder's mux task
    # has died, so nothing pulls the published track any more.
    async def go():
        consumed = bridge._ConsumedTrack(_Feed())
        start = time.monotonic()
        reason = await _run(_Feed(), consumed, _pull(consumed, count=3))
        return reason, time.monotonic() - start

    reason, elapsed = asyncio.run(go())
    assert reason == "publish_dead"
    assert elapsed < 1.0


def test_keeps_watching_while_both_sides_are_healthy():
    async def go():
        consumed = bridge._ConsumedTrack(_Feed())
        with pytest.raises(asyncio.TimeoutError):
            await asyncio.wait_for(
                _run(_Feed(), consumed, _pull(consumed)), timeout=1.0
            )

    asyncio.run(go())

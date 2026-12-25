"""Live view: idle stop, reloads off the event loop, restart after a kill, and an honest stream_ready."""

import asyncio
import os
import signal
import stat
import tempfile
import time
import unittest

from tests._support import ensure_numpy

ensure_numpy()

from streaming_agent.config import AgentConfig, CameraEntry, UpstreamConfig  # noqa: E402
from streaming_agent.mediamtx_client import MediaMTXClient  # noqa: E402
from streaming_agent.stream_manager import StreamManager  # noqa: E402
from streaming_agent.upstream_pusher import UpstreamPusher  # noqa: E402

# Stands in for ffmpeg. The mode rides in the input URL: rtsp://cam/mode=<mode>/
_FAKE_FFMPEG = r'''#!/usr/bin/env python3
import sys, time
mode = next((a.split("mode=", 1)[1].split("/")[0] for a in sys.argv if "mode=" in a), "frames")
def block(size):
    sys.stdout.write(f"frame={1 if size else 0}\ntotal_size={size}\nprogress=continue\n")
    sys.stdout.flush()
if mode == "frames":      # camera answers: output starts after a moment
    block(0); time.sleep(0.2); block(5000); time.sleep(60)
elif mode == "silent":    # connected, but no picture yet
    block(0); time.sleep(60)
elif mode == "offline":   # camera does not answer: ffmpeg gives up after its own timeout
    time.sleep(1.5); sys.stderr.write("Connection refused\n"); sys.exit(1)
elif mode == "flood":     # hours of progress reports in one go, far more than a pipe holds
    for i in range(6000):
        block(i + 1)
    time.sleep(0.5); sys.exit(0)
'''


def _fake_ffmpeg() -> str:
    path = os.path.join(tempfile.mkdtemp(), "ffmpeg")
    with open(path, "w", encoding="utf-8") as f:
        f.write(_FAKE_FFMPEG)
    os.chmod(path, os.stat(path).st_mode | stat.S_IXUSR)
    return path


class PusherTest(unittest.TestCase):
    def setUp(self):
        self.ffmpeg = _fake_ffmpeg()
        self.exits = []

    async def _on_exit(self, camera_id, code, _stderr):
        self.exits.append((camera_id, code))

    def _pusher(self, ready_timeout: float = 3.0) -> UpstreamPusher:
        pusher = UpstreamPusher(self.ffmpeg, "rtmp://ingest.invalid/live/{stream_key}", on_process_exit=self._on_exit)
        pusher.ready_timeout_sec = ready_timeout
        return pusher

    def _start(self, mode: str, ready_timeout: float = 3.0, then=None):
        async def run():
            pusher = self._pusher(ready_timeout)
            try:
                started = time.monotonic()
                ok, err, _meta = await pusher.start("7", f"rtsp://cam/mode={mode}/", "agent")
                took = time.monotonic() - started
                if then:
                    await then(pusher)
                return ok, err, took
            finally:
                await pusher.stop_all()

        return asyncio.run(run())

    async def _wait_for_exit(self, timeout: float = 5.0):
        deadline = time.monotonic() + timeout
        while not self.exits and time.monotonic() < deadline:
            await asyncio.sleep(0.02)

    def test_camera_that_does_not_answer_is_not_reported_as_started(self):
        ok, err, _took = self._start("offline")
        self.assertFalse(ok)
        self.assertIn("Connection refused", err)
        self.assertEqual(self.exits, [], "the failed start was reported a second time")

    def test_stream_is_reported_as_started_when_output_begins(self):
        ok, _err, took = self._start("frames")
        self.assertTrue(ok)
        self.assertLess(took, 0.9)

    def test_stream_with_no_picture_yet_is_still_started_after_the_wait(self):
        ok, _err, took = self._start("silent", ready_timeout=0.5)
        self.assertTrue(ok)
        self.assertGreaterEqual(took, 0.5)

    def test_progress_reports_never_fill_the_pipe(self):
        async def then(_pusher):
            await self._wait_for_exit()

        self._start("flood", then=then)
        self.assertEqual(self.exits, [("7", 0)])

    def test_ffmpeg_killed_from_outside_is_reported(self):
        async def then(pusher):
            os.kill(pusher._procs["7"].pid, signal.SIGKILL)
            await self._wait_for_exit()

        self._start("frames", then=then)
        self.assertEqual(self.exits, [("7", -signal.SIGKILL)])

    def test_death_after_a_cancelled_start_is_still_reported(self):
        async def run():
            pusher = self._pusher()
            try:
                starting = asyncio.create_task(pusher.start("7", "rtsp://cam/mode=silent/", "agent"))
                await asyncio.sleep(0.3)
                starting.cancel()  # a viewer's start_stream cancels the restart that was waiting
                await asyncio.gather(starting, return_exceptions=True)
                os.kill(pusher._procs["7"].pid, signal.SIGKILL)
                await self._wait_for_exit()
            finally:
                await pusher.stop_all()

        asyncio.run(run())
        self.assertEqual(self.exits, [("7", -signal.SIGKILL)])

    def test_stop_during_start_ends_the_start_without_cancelling_the_caller(self):
        async def run():
            pusher = self._pusher()
            try:
                starting = asyncio.create_task(pusher.start("7", "rtsp://cam/mode=silent/", "agent"))
                await asyncio.sleep(0.3)
                await pusher.stop("7")
                return await asyncio.wait_for(starting, 5)
            finally:
                await pusher.stop_all()

        ok, _err, _meta = asyncio.run(run())
        self.assertFalse(ok)
        self.assertEqual(self.exits, [])

    def test_our_own_stop_is_not_reported_as_a_failure(self):
        async def then(pusher):
            await pusher.stop("7")
            await asyncio.sleep(0.3)

        self._start("frames", then=then)
        self.assertEqual(self.exits, [])


class _FakeUpstream:
    def __init__(self):
        self.running = set()
        self.finished_stops = []

    def is_running(self, camera_id):
        return camera_id in self.running

    def active_count(self):
        return len(self.running)

    async def start(self, camera_id, _url, _agent_id, scale_filter="", *, from_relay=False):
        self.running.add(camera_id)
        return True, None, {"stream_key": "k"}

    async def stop(self, camera_id, *, reason=""):
        if camera_id not in self.running:
            return  # like the real one: nothing to wait for
        await asyncio.sleep(0.01)  # waiting for the process to end
        self.running.discard(camera_id)
        self.finished_stops.append(camera_id)

    async def stop_all(self):
        for camera_id in list(self.running):
            await self.stop(camera_id)


class _FakeMtx(MediaMTXClient):
    def __init__(self):
        self.deleted = []

    def ensure_relay_path(self, path, url, transport):
        return True, None

    def wait_path_ready(self, path, timeout):
        return True

    def delete_path(self, path):
        self.deleted.append(path)
        return True, None


class ManagerTest(unittest.TestCase):
    def _manager(self, real_ffmpeg: str = ""):
        cfg = AgentConfig(
            agent_id="agent",
            delivery="upstream_rtmp",
            idle_grace_sec=0.05,
            cameras=[CameraEntry(id="7", rtsp_url="rtsp://cam/7")],
            upstream=UpstreamConfig(
                rtmp_url_template="rtmp://ingest.invalid/live/{stream_key}",
                ffmpeg_path=real_ffmpeg or "ffmpeg",
            ),
        )
        cfg.mediamtx.rtsp_relay_enabled = True
        self.statuses = []

        async def on_status(_camera_id, data):
            self.statuses.append(data["status"])

        self.mtx = _FakeMtx()
        mgr = StreamManager(cfg, self.mtx, on_status=on_status)
        if not real_ffmpeg:
            self.upstream = _FakeUpstream()
            mgr._upstream = self.upstream
        mgr._load_camera_config = lambda: mgr.cfg  # no cameras.yaml in these tests
        return mgr

    def test_idle_stop_ends_a_running_stream(self):
        async def run():
            mgr = self._manager(real_ffmpeg=_fake_ffmpeg())
            await mgr.start_stream("7", session_id="s1")
            proc = mgr._upstream._procs["7"]
            await mgr.stop_stream("7", session_id="s1")  # last viewer left: stop after the grace time
            await asyncio.sleep(0.5)
            return mgr, proc

        mgr, proc = asyncio.run(run())
        self.assertEqual(proc.returncode, -signal.SIGTERM)
        self.assertEqual(self.statuses, ["stream_ready", "stream_stopped"])
        self.assertEqual(len(self.mtx.deleted), 1, "the relay path was left pulling the camera")
        self.assertNotIn("7", mgr._streaming_wanted)

    def test_idle_stop_finishes_when_ffmpeg_ended_while_it_waited(self):
        async def run():
            mgr = self._manager()
            await mgr.start_stream("7", session_id="s1")
            await mgr.stop_stream("7", session_id="s1")
            self.upstream.running.discard("7")  # ffmpeg ends on its own during the grace time
            await asyncio.sleep(0.4)
            return mgr

        mgr = asyncio.run(run())
        self.assertIn("stream_stopped", self.statuses)
        self.assertEqual(len(self.mtx.deleted), 1, "the relay path was left pulling the camera")
        self.assertEqual(mgr._relay_active, set())

    def test_viewer_coming_back_cancels_the_idle_stop(self):
        async def run():
            mgr = self._manager()
            mgr.cfg.idle_grace_sec = 0.2
            await mgr.start_stream("7", session_id="s1")
            await mgr.stop_stream("7", session_id="s1")
            await mgr.start_stream("7", session_id="s2")
            await asyncio.sleep(0.4)

        asyncio.run(run())
        self.assertEqual(self.upstream.finished_stops, [])
        self.assertIn("7", self.upstream.running)

    def test_reloading_cameras_does_not_freeze_the_event_loop(self):
        async def run():
            mgr = self._manager()

            def slow_load():  # the RTSP checks and ffprobe live here
                time.sleep(0.4)
                return mgr.cfg

            mgr._load_camera_config = slow_load
            gaps = []

            async def ticker():  # the heartbeat to the backend shares this loop
                last = time.monotonic()
                while True:
                    await asyncio.sleep(0.01)
                    now = time.monotonic()
                    gaps.append(now - last)
                    last = now

            task = asyncio.create_task(ticker())
            await asyncio.sleep(0.05)
            await mgr.start_stream("7", session_id="s1")
            task.cancel()
            return max(gaps)

        self.assertLess(asyncio.run(run()), 0.2)

    def test_camera_added_to_the_file_is_known_at_the_next_start(self):
        async def run():
            mgr = self._manager()
            added = AgentConfig(
                agent_id="agent",
                delivery="upstream_rtmp",
                cameras=[*mgr.cfg.cameras, CameraEntry(id="8", rtsp_url="rtsp://cam/8")],
                upstream=mgr.cfg.upstream,
            )
            mgr._load_camera_config = lambda: added
            return await mgr.start_stream("8", session_id="s1")

        self.assertTrue(asyncio.run(run())["ok"])

    def test_unreadable_camera_file_keeps_the_known_cameras(self):
        async def run():
            mgr = self._manager()
            mgr._load_camera_config = lambda: None
            return await mgr.reload_cameras(), await mgr.start_stream("7", session_id="s1")

        reloaded, started = asyncio.run(run())
        self.assertFalse(reloaded)
        self.assertTrue(started["ok"])

    def test_stream_killed_from_outside_is_restarted(self):
        async def run():
            mgr = self._manager()
            await mgr.start_stream("7", session_id="s1")
            self.upstream.running.discard("7")
            await mgr.handle_upstream_ffmpeg_exit("7", -signal.SIGKILL, "")
            restarting = "7" in mgr._restart_tasks
            mgr._cancel_restart_task("7")
            return restarting

        self.assertTrue(asyncio.run(run()), "no restart was scheduled")
        self.assertIn("stream_reconnecting", self.statuses)
        self.assertNotIn("stream_error", self.statuses)


if __name__ == "__main__":
    unittest.main()

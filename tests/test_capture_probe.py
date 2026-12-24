"""Capture must size frames and pick the decoder from what the stream really is."""

import os
import shutil
import subprocess
import tempfile
import threading
import unittest

os.environ["FFMPEG_HWACCEL"] = "off"

from tests._support import ensure_numpy  # noqa: E402

ensure_numpy()

import snapshot_capture_agent as sca  # noqa: E402

HAS_FFMPEG = bool(shutil.which("ffmpeg") and shutil.which("ffprobe"))


def _make_clip(path: str, codec: str) -> bool:
    cmd = [
        "ffmpeg", "-y", "-loglevel", "error", "-f", "lavfi",
        "-i", "testsrc=size=1280x720:rate=10", "-t", "2", "-c:v", codec, "-pix_fmt", "yuv420p", path,
    ]
    return subprocess.run(cmd, capture_output=True, check=False).returncode == 0


def _agent(source: str, **kwargs) -> "sca.SnapshotCaptureAgent":
    # width/height are the camera config defaults, deliberately not the clip's real 1280x720.
    agent = sca.SnapshotCaptureAgent(
        source=source, fps=5, width=1920, height=1080, camera_id="t", camera_type="file", **kwargs
    )
    agent._reconnect_sec = 0.05
    return agent


def _collect(agent, want: int, timeout: float):
    frames, done = [], threading.Event()

    def on_frame(frame, _ts):
        frames.append(frame)
        if len(frames) >= want:
            done.set()

    agent.start(callback=on_frame)
    done.wait(timeout)
    agent.stop()
    return frames


@unittest.skipUnless(HAS_FFMPEG, "ffmpeg/ffprobe not installed")
class CaptureProbeTest(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.dir = tempfile.mkdtemp()
        cls.h264 = os.path.join(cls.dir, "h264.mp4")
        if not _make_clip(cls.h264, "libx264"):
            raise unittest.SkipTest("ffmpeg cannot encode h264 here")

    @classmethod
    def tearDownClass(cls):
        shutil.rmtree(cls.dir, ignore_errors=True)

    def test_frames_use_probed_size_not_config_size(self):
        frames = _collect(_agent(self.h264), want=2, timeout=15)
        self.assertGreaterEqual(len(frames), 2)
        self.assertEqual(frames[0].shape, (720, 1280, 3))

    def test_no_frames_are_delivered_when_probe_fails(self):
        agent = _agent(self.h264)
        agent._probe_stream = lambda: (0, 0, "")
        frames = _collect(agent, want=1, timeout=3)
        self.assertEqual(frames, [], "frames were cut with a guessed size")
        self.assertFalse(agent._stream_healthy)
        self.assertIn("probe", agent.last_error)

    def test_probe_reports_codec(self):
        agent = _agent(self.h264)
        agent._input_for_ffmpeg = self.h264
        self.assertEqual(agent._probe_stream(), (1280, 720, "h264"))

    def test_hw_decoder_follows_codec(self):
        agent = _agent(self.h264)
        agent._vaapi_device = "/dev/dri/renderD128"
        self.assertEqual(agent._select_hw_decoder("h264", 1280, 720), "h264_qsv")
        self.assertEqual(agent._select_hw_decoder("hevc", 1280, 720), "hevc_qsv")
        self.assertIsNone(agent._select_hw_decoder("mjpeg", 1280, 720))
        self.assertIsNone(agent._select_hw_decoder("h264", 1281, 720), "NV12 needs even sizes")
        agent._vaapi_device = None
        self.assertIsNone(agent._select_hw_decoder("h264", 1280, 720))

    def test_hw_decode_without_frames_falls_back_to_software(self):
        # No usable Quick Sync on a test machine: the GPU command fails. The error text is
        # treated as unknown here, so only the generic "probe ok, no frames" rule can save it.
        agent = _agent(self.h264)
        agent._vaapi_device = "/dev/null"
        original = sca._stderr_is_hwaccel_failure
        sca._stderr_is_hwaccel_failure = lambda _tail: False
        try:
            frames = _collect(agent, want=1, timeout=30)
        finally:
            sca._stderr_is_hwaccel_failure = original
        self.assertGreaterEqual(len(frames), 1)
        self.assertEqual(frames[0].shape, (720, 1280, 3))


if __name__ == "__main__":
    unittest.main()

"""Camera reload, ROI updates and capture sync run on different threads and must not interleave."""

import os
import tempfile
import threading
import time
import unittest
from unittest import mock

from tests._support import ensure_numpy

ensure_numpy()

import camera_manager  # noqa: E402
from camera_manager import CameraInfo, CameraManager  # noqa: E402
from main_agent import MainAgent  # noqa: E402

ZONES = [[0, 0, 200, 300]]


def _backend(ids=("1", "2")) -> dict:
    return {
        "cameras": [
            {
                "camera_id": cid,
                "name": f"cam{cid}",
                "type": "rtsp",
                "ip_address": f"192.168.1.{10 + int(cid)}",
                "username": "user",
                "password": "pw",
                "rtsp_path": "/Streaming/Channels/101",
            }
            for cid in ids
        ]
    }


class ReloadIsAtomicTest(unittest.TestCase):
    def setUp(self):
        self.mgr = CameraManager(os.path.join(tempfile.mkdtemp(), "cameras.yaml"), auto_save=False)
        self.mgr.load_cameras_from_data(_backend())

    def _reload_with_hook(self, hook) -> None:
        """Reload while calling hook() from inside the reload, once per camera being rebuilt."""

        class Spy(CameraInfo):
            def __init__(self, **kwargs):
                hook()
                super().__init__(**kwargs)

        with mock.patch.object(camera_manager, "CameraInfo", Spy):
            self.mgr.load_cameras_from_data(_backend())

    def test_frame_threads_never_see_a_missing_camera_during_reload(self):
        seen = []
        self._reload_with_hook(lambda: seen.append(sorted(self.mgr.cameras)))
        self.assertEqual(seen, [["1", "2"], ["1", "2"]])

    def test_roi_update_arriving_during_reload_is_not_lost(self):
        threads = []

        def roi_update_from_another_thread():
            if threads:
                return
            t = threading.Thread(
                target=self.mgr.apply_roi_sync, args=("1",), kwargs={"exclude_zones": ZONES}
            )
            threads.append(t)
            t.start()
            t.join(timeout=0.3)  # give it every chance to run in the middle of the reload

        self._reload_with_hook(roi_update_from_another_thread)
        threads[0].join(timeout=5.0)
        self.assertEqual(self.mgr.get_camera("1").exclude_zones, ZONES)


class _FakeCapture:
    def __init__(self, source: str, counters: dict):
        self.source = source
        self.camera_type = "rtsp"
        self._counters = counters

    def start(self, callback=None):
        self._counters["started"] += 1

    def stop(self):
        time.sleep(0.15)  # a real stop joins threads and kills ffmpeg
        self._counters["stopped"] += 1


class CaptureSyncIsSerialisedTest(unittest.TestCase):
    def test_two_threads_syncing_start_one_capture_per_camera(self):
        counters = {"started": 0, "stopped": 0}
        mgr = CameraManager(os.path.join(tempfile.mkdtemp(), "cameras.yaml"), auto_save=False)
        mgr.load_cameras_from_data(_backend(ids=("1",)))

        agent = MainAgent.__new__(MainAgent)  # only the capture bookkeeping is under test
        agent.camera_manager = mgr
        agent.running = True
        agent._capture_sync_lock = threading.Lock()
        agent.capture_agents = {"1": _FakeCapture("rtsp://old", counters)}
        agent._build_capture_agent = lambda camera: _FakeCapture(camera.source, counters)

        barrier = threading.Barrier(2)

        def sync():
            barrier.wait()
            agent._sync_capture_agents()

        # Control thread (reload_cameras) and health thread (MAC recovery) both resync capture.
        threads = [threading.Thread(target=sync) for _ in range(2)]
        for t in threads:
            t.start()
        for t in threads:
            t.join(timeout=10.0)

        self.assertEqual(counters, {"started": 1, "stopped": 1})


if __name__ == "__main__":
    unittest.main()

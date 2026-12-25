"""Without the streaming profile the sender owns the backend WebSocket, so ROI changes arrive there."""

import asyncio
import json
import os
import tempfile
import unittest

from tests._support import ensure_numpy

ensure_numpy()

from agent_control import AgentControlClient, ControlCallbacks  # noqa: E402
from camera_manager import CameraManager  # noqa: E402
from main_agent import MainAgent  # noqa: E402

ZONES = [[0, 0, 200, 300]]


def _client(callbacks: ControlCallbacks) -> AgentControlClient:
    return AgentControlClient(
        backend_url="wss://backend.invalid/ws/agents",
        agent_id="agent-1",
        auth_token="token",
        env_path=os.path.join(tempfile.mkdtemp(), ".env"),
        callbacks=callbacks,
    )


def _deliver(client: AgentControlClient, message: dict) -> None:
    asyncio.run(client._handle_incoming(json.dumps(message)))


class ControlClientRoiTest(unittest.TestCase):
    def setUp(self):
        self.roi = []
        self.snapshots = []
        self.client = _client(
            ControlCallbacks(
                on_roi_updated=lambda msg: self.roi.append(msg) or True,
                on_snapshot_refresh=lambda cam_id: self.snapshots.append(cam_id) or True,
            )
        )

    def test_roi_updated_reaches_the_sender(self):
        message = {"type": "roi_updated", "smartcamera_id": 7, "exclude_zones": ZONES}
        _deliver(self.client, message)
        self.assertEqual(self.roi, [message])
        self.assertEqual(self.snapshots, [])

    def test_roi_updated_can_ask_for_a_new_snapshot(self):
        _deliver(self.client, {"type": "roi_updated", "camera_id": "7", "refresh_snapshot": True})
        self.assertEqual(self.snapshots, ["7"])
        self.assertEqual(len(self.roi), 1)

    def test_snapshot_refresh_reaches_the_sender(self):
        _deliver(self.client, {"type": "snapshot_refresh", "smartcamera_id": 7})
        self.assertEqual(self.snapshots, ["7"])
        self.assertEqual(self.roi, [])

    def test_stream_commands_stay_with_the_streaming_agent(self):
        for kind in ("start_stream", "stop_stream", "viewer_join", "viewer_leave"):
            _deliver(self.client, {"type": kind, "camera_id": "7"})
        self.assertEqual((self.roi, self.snapshots), ([], []))

    def test_failing_handler_does_not_break_the_connection(self):
        def boom(_msg):
            raise RuntimeError("disk full")

        client = _client(ControlCallbacks(on_roi_updated=boom))
        _deliver(client, {"type": "roi_updated", "smartcamera_id": "7"})  # must not raise

    def test_client_without_handlers_ignores_roi_messages(self):
        client = _client(ControlCallbacks())
        _deliver(client, {"type": "roi_updated", "smartcamera_id": "7"})
        _deliver(client, {"type": "snapshot_refresh", "smartcamera_id": "7"})


class SenderAppliesRoiFromControlTest(unittest.TestCase):
    """The sender's own callbacks: a backend message ends up in the camera and in cameras.yaml."""

    def setUp(self):
        self.path = os.path.join(tempfile.mkdtemp(), "cameras.yaml")
        mgr = CameraManager(self.path, auto_save=False)
        mgr.load_cameras_from_data(
            {
                "cameras": [
                    {
                        "camera_id": "7",
                        "name": "door",
                        "type": "rtsp",
                        "ip_address": "192.168.1.10",
                        "rtsp_path": "/Streaming/Channels/101",
                    }
                ]
            }
        )
        self.agent = MainAgent.__new__(MainAgent)
        self.agent.camera_manager = mgr
        self.agent._snapshot_sent = {"7"}
        self.agent._snapshot_last_attempt = {"7": 123.0}
        self.client = _client(self.agent._control_callbacks())

    def test_exclude_zones_from_the_backend_are_applied_and_saved(self):
        _deliver(
            self.client,
            {
                "type": "roi_updated",
                "smartcamera_id": 7,
                "exclude_zones": ZONES,
                "exclude_zones_active": True,
                "camera_line": {"line_x1": 10, "line_y1": 20, "line_x2": 600, "line_y2": 20},
            },
        )
        cam = self.agent.camera_manager.get_camera("7")
        self.assertEqual(cam.exclude_zones, ZONES)
        self.assertEqual((cam.line_x1, cam.line_x2), (10, 600))
        restarted = CameraManager(self.path, auto_save=False)
        self.assertEqual(restarted.get_camera("7").exclude_zones, ZONES)

    def test_snapshot_refresh_makes_the_sender_upload_a_new_snapshot(self):
        _deliver(self.client, {"type": "snapshot_refresh", "smartcamera_id": 7})
        self.assertNotIn("7", self.agent._snapshot_sent)
        self.assertNotIn("7", self.agent._snapshot_last_attempt)


if __name__ == "__main__":
    unittest.main()

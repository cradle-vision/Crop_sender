"""A camera reload must keep ROI state that the camera list does not carry."""

import os
import tempfile
import unittest

from tests._support import ensure_numpy

ensure_numpy()

from camera_manager import CameraManager  # noqa: E402

ZONES = [[0, 0, 200, 300]]
LINE = {"line_x1": 10, "line_y1": 20, "line_x2": 600, "line_y2": 20, "inside_x": 300, "inside_y": 200}


def _backend(**extra) -> dict:
    camera = {
        "camera_id": "1",
        "name": "door",
        "type": "rtsp",
        "ip_address": "192.168.1.10",
        "username": "user",
        "password": "pw",
        "rtsp_path": "/Streaming/Channels/101",
    }
    camera.update(extra)
    return {"cameras": [camera]}


class ReloadKeepsRoiTest(unittest.TestCase):
    def setUp(self):
        self.path = os.path.join(tempfile.mkdtemp(), "cameras.yaml")
        self.mgr = CameraManager(self.path, auto_save=False)
        self.mgr.load_cameras_from_data(_backend())
        # ROI arrives on its own channel (roi-sync), after the camera list.
        self.mgr.apply_roi_sync(
            "1",
            camera_line={**LINE, "line_active": True, "updated_at": "2026-12-01T10:00:00Z"},
            exclude_zones=ZONES,
            exclude_zones_active=True,
            persist=True,
        )

    def test_reload_keeps_exclude_zones_the_list_does_not_send(self):
        self.mgr.load_cameras_from_data(_backend(exclude_zones=None))
        cam = self.mgr.get_camera("1")
        self.assertEqual(cam.exclude_zones, ZONES)
        self.assertIs(cam.exclude_zones_active, True)

    def test_reload_keeps_tripwire_line_the_list_does_not_send(self):
        self.mgr.load_cameras_from_data(_backend())
        cam = self.mgr.get_camera("1")
        self.assertEqual({k: getattr(cam, k) for k in LINE}, LINE)
        self.assertIs(cam.line_active, True)
        self.assertEqual(cam.roi_updated_at, "2026-12-01T10:00:00Z")

    def test_restart_keeps_zones_saved_in_yaml(self):
        restarted = CameraManager(self.path, auto_save=False)
        restarted.load_cameras_from_data(_backend())
        self.assertEqual(restarted.get_camera("1").exclude_zones, ZONES)

    def test_empty_zone_list_from_backend_clears_zones(self):
        self.mgr.load_cameras_from_data(_backend(exclude_zones=[]))
        self.assertEqual(self.mgr.get_camera("1").exclude_zones, [])

    def test_zones_from_backend_replace_saved_zones(self):
        self.mgr.load_cameras_from_data(_backend(camera_roi={"exclude_zones": [[5, 5, 50, 50]]}))
        self.assertEqual(self.mgr.get_camera("1").exclude_zones, [[5, 5, 50, 50]])

    def test_new_camera_starts_without_roi(self):
        data = _backend()
        data["cameras"].append({**data["cameras"][0], "camera_id": "2", "ip_address": "192.168.1.11"})
        self.mgr.load_cameras_from_data(data)
        self.assertIsNone(self.mgr.get_camera("2").exclude_zones)
        self.assertIsNone(self.mgr.get_camera("2").line_x1)


if __name__ == "__main__":
    unittest.main()

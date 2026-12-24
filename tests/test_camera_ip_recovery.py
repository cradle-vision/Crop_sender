"""A camera IP recovered by MAC must survive reloads while the backend still reports the old IP."""

import os
import tempfile
import unittest

from tests._support import ensure_numpy

ensure_numpy()

from camera_manager import CameraManager  # noqa: E402

MAC = "aa:bb:cc:dd:ee:ff"


def _backend(ip: str, mac=None) -> dict:
    return {
        "cameras": [
            {
                "camera_id": "1",
                "name": "door",
                "type": "rtsp",
                "ip_address": ip,
                "mac_address": mac,
                "username": "user",
                "password": "pw",
                "rtsp_path": "/Streaming/Channels/101",
            }
        ]
    }


class CameraIpRecoveryTest(unittest.TestCase):
    def setUp(self):
        self.path = os.path.join(tempfile.mkdtemp(), "cameras.yaml")
        self.mgr = CameraManager(self.path, auto_save=False)
        self.mgr.load_cameras_from_data(_backend("192.168.1.10", MAC))
        self.mgr.consume_ip_changed_camera_ids()

    def _recover(self, mgr=None):
        (mgr or self.mgr).apply_discovered_ip("1", "192.168.1.55", MAC)

    def test_reload_keeps_recovered_ip_while_backend_has_old_ip(self):
        self._recover()
        self.mgr.load_cameras_from_data(_backend("192.168.1.10"))
        cam = self.mgr.get_camera("1")
        self.assertEqual(cam.ip_address, "192.168.1.55")
        self.assertIn("192.168.1.55", cam.source)
        self.assertNotIn("192.168.1.10", cam.source)
        self.assertEqual(cam.mac_address, MAC)
        self.assertEqual(self.mgr.consume_ip_changed_camera_ids(), [])
        self.assertEqual(self.mgr.consume_kept_recovered_ips(), [("1", "192.168.1.10", "192.168.1.55")])

    def test_restart_keeps_recovered_ip(self):
        self._recover()
        self.mgr.save_cameras()
        restarted = CameraManager(self.path, auto_save=False)
        restarted.load_cameras_from_data(_backend("192.168.1.10"))
        cam = restarted.get_camera("1")
        self.assertEqual(cam.ip_address, "192.168.1.55")
        self.assertEqual(cam.mac_address, MAC)

    def test_backend_accepting_the_recovered_ip_keeps_mac(self):
        self._recover()
        self.mgr.load_cameras_from_data(_backend("192.168.1.55"))
        cam = self.mgr.get_camera("1")
        self.assertEqual(cam.ip_address, "192.168.1.55")
        self.assertEqual(cam.mac_address, MAC)
        self.assertEqual(self.mgr.consume_ip_changed_camera_ids(), [])

    def test_backend_moving_camera_wins_and_clears_mac(self):
        self._recover()
        self.mgr.load_cameras_from_data(_backend("192.168.1.77"))
        cam = self.mgr.get_camera("1")
        self.assertEqual(cam.ip_address, "192.168.1.77")
        self.assertIsNone(cam.mac_address)
        self.assertEqual(self.mgr.consume_ip_changed_camera_ids(), ["1"])

    def test_plain_backend_ip_change_still_clears_mac(self):
        self.mgr.load_cameras_from_data(_backend("192.168.1.20"))
        cam = self.mgr.get_camera("1")
        self.assertEqual(cam.ip_address, "192.168.1.20")
        self.assertIsNone(cam.mac_address)
        self.assertEqual(self.mgr.consume_ip_changed_camera_ids(), ["1"])

    def test_yaml_from_older_agent_takes_backend_ip_but_keeps_mac(self):
        # Saved before backend_ip_address existed: it is unknown who changed the IP,
        # so follow the backend and keep the MAC for rediscovery if that IP is dead.
        self._recover()
        self.mgr.get_camera("1").backend_ip_address = None
        self.mgr.load_cameras_from_data(_backend("192.168.1.10"))
        cam = self.mgr.get_camera("1")
        self.assertEqual(cam.ip_address, "192.168.1.10")
        self.assertEqual(cam.mac_address, MAC)
        self.assertEqual(self.mgr.consume_ip_changed_camera_ids(), [])


if __name__ == "__main__":
    unittest.main()

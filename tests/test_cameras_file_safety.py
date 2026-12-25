"""cameras.yaml must not cost the store its cameras: neither a bad file nor a failed save."""

import errno
import os
import stat
import tempfile
import threading
import unittest
from unittest import mock

import yaml

from tests._support import ensure_numpy

ensure_numpy()

import camera_manager  # noqa: E402
from camera_manager import CameraManager  # noqa: E402


def _backend(ids=("1", "2")) -> dict:
    return {
        "cameras": [
            {
                "camera_id": cid,
                "name": f"door-{cid}",
                "type": "rtsp",
                "ip_address": f"192.168.1.{10 + i}",
                "username": "user",
                "password": "pw",
                "rtsp_path": "/Streaming/Channels/101",
            }
            for i, cid in enumerate(ids)
        ]
    }


def _write(path: str, text: str) -> None:
    with open(path, "w", encoding="utf-8") as f:
        f.write(text)


def _read(path: str) -> str:
    with open(path, encoding="utf-8") as f:
        return f.read()


class _Base(unittest.TestCase):
    def setUp(self):
        self.dir = tempfile.mkdtemp()
        self.path = os.path.join(self.dir, "cameras.yaml")
        self.mgr = CameraManager(self.path, auto_save=False)
        self.mgr.load_cameras_from_data(_backend())
        self.assertTrue(self.mgr.save_cameras())


class BadFileKeepsCamerasTest(_Base):
    """reload_cameras falls back to the file when the backend is unreachable."""

    def _assert_cameras_kept(self):
        self.assertEqual(sorted(self.mgr.cameras), ["1", "2"])
        self.assertEqual(self.mgr.get_camera("1").ip_address, "192.168.1.10")

    def test_file_cut_off_mid_write_keeps_the_running_cameras(self):
        text = _read(self.path)
        _write(self.path, text[: len(text) // 2] + '\n  name: "cut')
        result = self.mgr.reload()
        self._assert_cameras_kept()
        self.assertIs(result, False)

    def test_file_that_is_not_a_camera_list_keeps_the_running_cameras(self):
        for text in ("- just\n- a list\n", "cameras: 5\n", "cameras:\n  nested: map\n", "plain text\n"):
            with self.subTest(text=text):
                _write(self.path, text)
                result = self.mgr.reload()
                self._assert_cameras_kept()
                self.assertIs(result, False)

    def test_one_broken_entry_does_not_drop_the_other_cameras(self):
        doc = yaml.safe_load(_read(self.path))
        doc["cameras"][0] = {"camera_id": "1"}  # no source/type/name: cannot become a camera
        doc["cameras"].append("not a mapping")
        doc["cameras"][1]["ip_address"] = "192.168.1.99"
        _write(self.path, yaml.safe_dump(doc))
        self.mgr.reload()
        self.assertEqual(sorted(self.mgr.cameras), ["1", "2"])
        # The good entry is applied; the broken one keeps what was running.
        self.assertEqual(self.mgr.get_camera("2").ip_address, "192.168.1.99")
        self.assertEqual(self.mgr.get_camera("1").ip_address, "192.168.1.10")

    def test_field_from_a_newer_version_does_not_drop_the_cameras(self):
        """After an OTA rollback the file can carry fields this version does not know."""
        doc = yaml.safe_load(_read(self.path))
        for cam in doc["cameras"]:
            cam["field_from_the_future"] = 1
        _write(self.path, yaml.safe_dump(doc))
        restarted = CameraManager(self.path, auto_save=False)
        self.assertEqual(sorted(restarted.cameras), ["1", "2"])

    def test_good_file_still_loads_and_reports_success(self):
        doc = yaml.safe_load(_read(self.path))
        doc["cameras"][0]["ip_address"] = "192.168.1.50"
        _write(self.path, yaml.safe_dump(doc))
        self.assertIs(self.mgr.reload(), True)
        self.assertEqual(self.mgr.get_camera("1").ip_address, "192.168.1.50")


class SaveIsAtomicTest(_Base):
    def test_save_that_dies_mid_write_leaves_the_old_file(self):
        before = _read(self.path)
        self.mgr.get_camera("1").ip_address = "192.168.1.77"

        real_fsync = os.fsync

        def dying_fsync(fd):
            real_fsync(fd)
            raise OSError(errno.EIO, "disk error")

        with mock.patch.object(camera_manager.os, "fsync", dying_fsync):
            self.assertFalse(self.mgr.save_cameras())
        self.assertEqual(_read(self.path), before)
        self.assertEqual(os.listdir(self.dir), ["cameras.yaml"])

    def test_camera_that_cannot_be_written_leaves_the_old_file(self):
        before = _read(self.path)
        self.mgr.get_camera("1").ip_address = "192.168.1.77"
        with mock.patch.object(camera_manager.yaml, "dump", side_effect=yaml.YAMLError("boom")):
            self.assertFalse(self.mgr.save_cameras())
        self.assertEqual(_read(self.path), before)

    def test_save_keeps_the_file_mode_and_leaves_no_temp_file(self):
        os.chmod(self.path, 0o640)
        self.mgr.get_camera("1").ip_address = "192.168.1.77"
        self.assertTrue(self.mgr.save_cameras())
        self.assertEqual(stat.S_IMODE(os.stat(self.path).st_mode), 0o640)
        self.assertEqual(os.listdir(self.dir), ["cameras.yaml"])
        self.assertEqual(CameraManager(self.path, auto_save=False).get_camera("1").ip_address, "192.168.1.77")

    def test_new_file_is_readable_by_the_other_container(self):
        os.remove(self.path)
        self.assertTrue(self.mgr.save_cameras())
        self.assertEqual(stat.S_IMODE(os.stat(self.path).st_mode) & 0o444, 0o444)

    def test_file_mounted_on_its_own_is_still_saved(self):
        """A single-file bind mount cannot be renamed over (EBUSY): write it in place."""
        self.mgr.get_camera("1").ip_address = "192.168.1.77"
        with mock.patch.object(
            camera_manager.os, "replace", side_effect=OSError(errno.EBUSY, "Device or resource busy")
        ):
            self.assertTrue(self.mgr.save_cameras())
        self.assertEqual(os.listdir(self.dir), ["cameras.yaml"])
        self.assertEqual(CameraManager(self.path, auto_save=False).get_camera("1").ip_address, "192.168.1.77")

    def test_reader_never_sees_a_half_written_file(self):
        """The streaming agent reads this file from another process while the sender saves it."""
        ids = tuple(str(i) for i in range(1, 61))
        self.mgr.load_cameras_from_data(_backend(ids))
        self.assertTrue(self.mgr.save_cameras())
        stop = threading.Event()
        bad = []

        def reader():
            while not stop.is_set():
                try:
                    doc = yaml.safe_load(_read(self.path))
                    count = len(doc["cameras"])
                except Exception as e:  # a half-written file fails to parse or has no list
                    bad.append(repr(e))
                    continue
                if count != len(ids):
                    bad.append(f"{count} cameras")

        thread = threading.Thread(target=reader, daemon=True)
        thread.start()
        try:
            for _ in range(60):
                self.assertTrue(self.mgr.save_cameras())
        finally:
            stop.set()
            thread.join(5)
        self.assertEqual(bad[:3], [])


if __name__ == "__main__":
    unittest.main()

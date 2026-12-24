"""KAFKA_BUFFER_MAX_BYTES must free disk space without emptying the queue of crops still waiting."""

import json
import os
import tempfile
import time
import unittest

from tests._support import ensure_numpy

ensure_numpy()

from kafka_sender_agent import KafkaSenderAgent  # noqa: E402

JPEG_BYTES = 1000


class BufferByteLimitTest(unittest.TestCase):
    def setUp(self):
        root = tempfile.mkdtemp()
        self.buffer_dir = os.path.join(root, "kafka_buffer")
        self.spill_dir = os.path.join(root, "kafka_spill")
        self._ts = 1_700_000_000_000

    def _agent(self, max_bytes: int) -> KafkaSenderAgent:
        agent = KafkaSenderAgent(
            bootstrap_servers="",
            minio_config={"enabled": False},
            resilience_config={
                "buffer_dir": self.buffer_dir,
                "local_spill_dir": self.spill_dir,
                "buffer_max_bytes": max_bytes,
            },
        )
        agent._ensure_buffer_dir()
        return agent

    def _spill(self, age_sec: float = 0.0) -> str:
        """Write one spilled crop the way _upload_crop does and return its path."""
        self._ts += 1
        cam_dir = os.path.join(self.spill_dir, "cam1")
        os.makedirs(cam_dir, exist_ok=True)
        path = os.path.join(cam_dir, f"{self._ts}_abcd1234.jpg")
        with open(path, "wb") as f:
            f.write(b"\xff" * JPEG_BYTES)
        with open(path + ".meta.json", "w", encoding="utf-8") as f:
            json.dump({"object_key": f"crops/cam1/{os.path.basename(path)}", "bucket": "b"}, f)
        if age_sec:
            old = time.time() - age_sec
            os.utime(path, (old, old))
        return path

    def _enqueue(self, agent: KafkaSenderAgent) -> str:
        path = self._spill()
        payload = {
            "camera_id": "cam1",
            "timestamp": self._ts,
            "object_key": f"crops/cam1/{os.path.basename(path)}",
            "local_spill": True,
            "local_path": path,
        }
        self.assertTrue(agent._enqueue_buffer(payload, "cam1"))
        return path

    def _queued_paths(self, agent: KafkaSenderAgent) -> list:
        paths = []
        for name in agent._list_buffer_files():
            with open(name, encoding="utf-8") as f:
                paths.append(json.load(f)["payload"]["local_path"])
        return paths

    def _jpegs(self) -> list:
        found = []
        for root, _dirs, files in os.walk(self.spill_dir):
            found += [os.path.join(root, n) for n in files if n.endswith(".jpg")]
        return sorted(found)

    def test_limit_keeps_the_newest_crops_that_fit(self):
        agent = self._agent(max_bytes=6 * JPEG_BYTES)
        paths = [self._enqueue(agent) for _ in range(12)]
        queued = self._queued_paths(agent)
        # Roughly five crops fit under the limit; before the fix exactly one survived.
        self.assertGreaterEqual(len(queued), 4)
        self.assertEqual(queued, paths[-len(queued):])

    def test_limit_actually_bounds_disk_use(self):
        agent = self._agent(max_bytes=6 * JPEG_BYTES)
        for _ in range(12):
            self._enqueue(agent)
        self.assertLess(agent._buffer_bytes(), 7 * JPEG_BYTES)

    def test_dropped_crop_takes_its_jpeg_and_meta_with_it(self):
        agent = self._agent(max_bytes=6 * JPEG_BYTES)
        paths = [self._enqueue(agent) for _ in range(12)]
        self.assertFalse(os.path.exists(paths[0]))
        self.assertFalse(os.path.exists(paths[0] + ".meta.json"))
        self.assertEqual(self._jpegs(), sorted(self._queued_paths(agent)))

    def test_item_limit_removes_the_jpeg_of_the_dropped_crop(self):
        agent = self._agent(max_bytes=10**9)
        agent._buffer_max_items = 3
        paths = [self._enqueue(agent) for _ in range(5)]
        self.assertEqual(self._queued_paths(agent), paths[-3:])
        self.assertEqual(self._jpegs(), sorted(paths[-3:]))

    def test_leftover_jpegs_are_dropped_before_queued_crops(self):
        """Old spill files with no queue entry must not push queued crops out."""
        leftovers = [self._spill(age_sec=3600) for _ in range(30)]
        agent = self._agent(max_bytes=25 * JPEG_BYTES)
        paths = [self._enqueue(agent) for _ in range(4)]
        self.assertEqual(self._queued_paths(agent), paths)
        self.assertLess(len([p for p in leftovers if os.path.exists(p)]), 30)
        self.assertLess(agent._buffer_bytes(), 27 * JPEG_BYTES)

    def test_fresh_jpeg_of_a_crop_still_being_queued_is_not_deleted(self):
        """Another worker wrote its JPEG and is about to queue it: it must survive."""
        in_flight = [self._spill() for _ in range(30)]
        agent = self._agent(max_bytes=10 * JPEG_BYTES)
        self._enqueue(agent)
        self.assertTrue(all(os.path.exists(p) for p in in_flight))


if __name__ == "__main__":
    unittest.main()

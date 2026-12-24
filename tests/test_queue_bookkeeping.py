"""Queueing a crop must not re-list the queue: that made every crop slower as the backlog grew."""

import contextlib
import io
import json
import os
import tempfile
import unittest
from unittest import mock

from tests._support import ensure_numpy

ensure_numpy()

import kafka_sender_agent  # noqa: E402
from kafka_sender_agent import KafkaSenderAgent  # noqa: E402

JPEG_BYTES = 1000


class _FakeProducer:
    def __init__(self):
        self._callbacks = []
        self.sent = 0

    def list_topics(self, timeout=None):
        return None

    def produce(self, topic, value=None, key=None, callback=None):
        self._callbacks.append(callback)

    def poll(self, timeout):
        return 0

    def flush(self, timeout=None):
        for callback in self._callbacks:
            callback(None, None)
            self.sent += 1
        self._callbacks = []
        return 0


class _Counter:
    """Counts directory scans made through the sender module while it is active."""

    def __init__(self, agent):
        self.agent = agent
        self.listings = 0
        self.walks = 0

    def __enter__(self):
        real_list = self.agent._list_buffer_files
        real_walk = os.walk

        def listing():
            self.listings += 1
            return real_list()

        def walk(*args, **kwargs):
            self.walks += 1
            return real_walk(*args, **kwargs)

        self._stack = contextlib.ExitStack()
        self._stack.enter_context(mock.patch.object(self.agent, "_list_buffer_files", listing))
        self._stack.enter_context(mock.patch.object(kafka_sender_agent.os, "walk", walk))
        return self

    def __exit__(self, *exc):
        self._stack.close()
        return False


class QueueBookkeepingTest(unittest.TestCase):
    def setUp(self):
        root = tempfile.mkdtemp()
        self.buffer_dir = os.path.join(root, "kafka_buffer")
        self.spill_dir = os.path.join(root, "kafka_spill")
        self._ts = 1_700_000_000_000
        self._out = contextlib.redirect_stdout(io.StringIO())
        self._out.__enter__()
        self.addCleanup(self._out.__exit__, None, None, None)

    def _agent(self, **resilience) -> KafkaSenderAgent:
        agent = KafkaSenderAgent(
            bootstrap_servers="",
            minio_config={"enabled": False},
            resilience_config={
                "buffer_dir": self.buffer_dir,
                "local_spill_dir": self.spill_dir,
                **resilience,
            },
        )
        agent._ensure_buffer_dir()
        agent._init_buffer_seq()
        return agent

    def _enqueue(self, agent: KafkaSenderAgent, spill: bool = True) -> None:
        self._ts += 1
        payload = {"camera_id": "cam1", "timestamp": self._ts, "object_key": f"crops/cam1/{self._ts}.jpg"}
        if spill:
            cam_dir = os.path.join(self.spill_dir, "cam1")
            os.makedirs(cam_dir, exist_ok=True)
            path = os.path.join(cam_dir, f"{self._ts}_abcd1234.jpg")
            with open(path, "wb") as f:
                f.write(b"\xff" * JPEG_BYTES)
            with open(path + ".meta.json", "w", encoding="utf-8") as f:
                json.dump({"object_key": payload["object_key"], "bucket": "b"}, f)
            payload.update(local_spill=True, local_path=path)
        self.assertTrue(agent._enqueue_buffer(payload, "cam1"))

    def _files_on_disk(self) -> int:
        return len([n for n in os.listdir(self.buffer_dir) if n.endswith(".json")])

    def test_queueing_a_crop_does_not_list_the_queue(self):
        agent = self._agent()
        for _ in range(30):
            self._enqueue(agent)
        with _Counter(agent) as scans:
            for _ in range(50):
                self._enqueue(agent)
        self.assertEqual((scans.listings, scans.walks), (0, 0))
        self.assertEqual(agent._buffer_count(), 80)

    def test_byte_limit_below_the_limit_does_not_walk_the_spill_directory(self):
        agent = self._agent(buffer_max_bytes=10**9)
        for _ in range(30):
            self._enqueue(agent)
        with _Counter(agent) as scans:
            for _ in range(50):
                self._enqueue(agent)
        self.assertEqual((scans.listings, scans.walks), (0, 0))

    def test_running_total_matches_the_disk_after_many_crops(self):
        agent = self._agent(buffer_max_bytes=10**9)
        for _ in range(40):
            self._enqueue(agent)
        tracked = agent._disk_bytes
        self.assertEqual(tracked, agent._buffer_bytes())

    def test_files_the_running_total_never_saw_are_found_by_the_periodic_remeasure(self):
        agent = self._agent(buffer_max_bytes=10 * JPEG_BYTES)
        for _ in range(5):
            self._enqueue(agent)
        cam_dir = os.path.join(self.spill_dir, "cam1")
        for i in range(30):  # JPEGs written without a queue record, e.g. queueing failed
            path = os.path.join(cam_dir, f"{1_600_000_000_000 + i}_lost{i:04d}.jpg")
            with open(path, "wb") as f:
                f.write(b"\xff" * JPEG_BYTES)
            os.utime(path, (1_600_000_000, 1_600_000_000))
        self._enqueue(agent)
        self.assertGreater(agent._buffer_bytes(), 30 * JPEG_BYTES)  # not noticed yet: by design
        agent._disk_scanned_at -= kafka_sender_agent._DISK_RESYNC_SEC + 1  # time passes
        self._enqueue(agent)
        self.assertLess(agent._buffer_bytes(), 10 * JPEG_BYTES)
        self.assertEqual(agent._buffer_count(), 7)  # the queued crops were not the ones dropped

    def test_item_limit_does_not_list_the_queue_for_every_dropped_crop(self):
        agent = self._agent(buffer_max_items=20)
        for _ in range(25):
            self._enqueue(agent)
        with _Counter(agent) as scans:
            for _ in range(60):
                self._enqueue(agent)
        # One listing serves as many drops as the queue holds (up to 1000); it was 3 per crop.
        self.assertLessEqual(scans.listings, 4)
        self.assertEqual(agent._buffer_count(), 20)
        self.assertEqual(self._files_on_disk(), 20)

    def test_byte_limit_at_the_limit_scans_the_disk_rarely(self):
        agent = self._agent(buffer_max_bytes=8 * JPEG_BYTES)
        for _ in range(20):
            self._enqueue(agent)
        with _Counter(agent) as scans:
            for _ in range(60):
                self._enqueue(agent)
        self.assertLessEqual(scans.walks, 3)
        self.assertLess(agent._buffer_bytes(), 9 * JPEG_BYTES)
        self.assertGreaterEqual(self._files_on_disk(), 5)

    def test_count_follows_replay(self):
        agent = self._agent()
        agent._producer = _FakeProducer()
        agent._kafka_healthy = True
        for _ in range(12):
            self._enqueue(agent, spill=False)
        self.assertEqual(agent._buffer_count(), 12)
        agent._replay_buffer()
        self.assertEqual(agent._producer.sent, 12)
        self.assertEqual((agent._buffer_count(), self._files_on_disk()), (0, 0))

    def test_files_removed_behind_the_agents_back_are_noticed_on_the_next_replay(self):
        agent = self._agent()
        for _ in range(8):
            self._enqueue(agent, spill=False)
        for name in sorted(os.listdir(self.buffer_dir))[:3]:
            os.remove(os.path.join(self.buffer_dir, name))
        agent._kafka_healthy = False
        agent._replay_buffer()  # Kafka down: nothing is sent, but the count is brought up to date
        agent._producer = _FakeProducer()
        agent._kafka_healthy = True
        agent._replay_buffer()
        self.assertEqual((agent._producer.sent, agent._buffer_count()), (5, 0))


if __name__ == "__main__":
    unittest.main()

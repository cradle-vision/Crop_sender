"""Draining the disk queue waits for Kafka once per group of crops, not once per crop."""

import contextlib
import io
import json
import os
import tempfile
import unittest

from tests._support import ensure_numpy

ensure_numpy()

from kafka_sender_agent import KafkaSenderAgent  # noqa: E402


class _Producer:
    """Confirms what it is given at the next flush, except what the test tells it to refuse."""

    def __init__(self, refuse=(), never_confirm=(), full_at=None):
        self.sent = []
        self.flushes = 0
        self._refuse = set(refuse)
        self._never_confirm = set(never_confirm)
        self._full_at = full_at
        self._pending = []

    def produce(self, topic, value=None, key=None, callback=None):
        ts = json.loads(value)["timestamp"]
        if ts == self._full_at:
            raise BufferError("Local: Queue full")
        self._pending.append((ts, callback))

    def poll(self, timeout):
        return 0

    def flush(self, timeout=None):
        self.flushes += 1
        waiting = 0
        for ts, callback in self._pending:
            if ts in self._never_confirm:
                waiting += 1
            elif ts in self._refuse:
                callback("Broker: Message size too large", None)
            else:
                self.sent.append(ts)
                callback(None, None)
        self._pending = []
        return waiting


class ReplayKafkaBatchingTest(unittest.TestCase):
    def setUp(self):
        self._root = tempfile.mkdtemp()
        self.buffer_dir = os.path.join(self._root, "kafka_buffer")
        self.out = io.StringIO()
        redirect = contextlib.redirect_stdout(self.out)
        redirect.__enter__()
        self.addCleanup(redirect.__exit__, None, None, None)

    def _agent(self, producer, queued: int, **resilience) -> KafkaSenderAgent:
        agent = KafkaSenderAgent(
            bootstrap_servers="",
            minio_config={"enabled": False},
            resilience_config={
                "buffer_dir": self.buffer_dir,
                "local_spill_dir": os.path.join(self._root, "kafka_spill"),
                **resilience,
            },
        )
        agent._ensure_buffer_dir()
        agent._init_buffer_seq()
        self.addCleanup(agent.stop_auto_reconnect)
        for ts in range(1, queued + 1):
            agent._enqueue_buffer({"camera_id": "cam1", "timestamp": ts, "object_key": "k"}, "cam1")
        agent._producer = producer
        agent._kafka_healthy = True
        return agent

    def _on_disk(self):
        left = []
        for name in sorted(os.listdir(self.buffer_dir)):
            if name.endswith(".json"):
                with open(os.path.join(self.buffer_dir, name), encoding="utf-8") as f:
                    left.append(json.load(f)["payload"]["timestamp"])
        return left

    def test_backlog_is_sent_in_groups_and_in_order(self):
        producer = _Producer()
        agent = self._agent(producer, queued=45, replay_kafka_batch=20)

        agent._replay_buffer()

        self.assertEqual(producer.sent, list(range(1, 46)))
        self.assertEqual(self._on_disk(), [])
        self.assertEqual(agent._buffer_count(), 0)
        self.assertEqual(producer.flushes, 3)  # 20 + 20 + 5

    def test_group_of_one_waits_for_every_crop(self):
        producer = _Producer()
        agent = self._agent(producer, queued=5, replay_kafka_batch=1)

        agent._replay_buffer()

        self.assertEqual(producer.sent, [1, 2, 3, 4, 5])
        self.assertEqual(producer.flushes, 5)

    def test_refused_crop_stays_queued_and_confirmed_ones_do_not(self):
        producer = _Producer(refuse={3})
        agent = self._agent(producer, queued=12, replay_kafka_batch=5)

        agent._replay_buffer()

        # 1-5 went out as one group: 3 was refused, the other four were taken by the broker.
        # Keeping those four would send them a second time on the next round.
        self.assertEqual(producer.sent, [1, 2, 4, 5])
        self.assertEqual(self._on_disk(), [3, 6, 7, 8, 9, 10, 11, 12])
        self.assertEqual(agent._buffer_count(), 8)
        self.assertIn("Replay stopped at", self.out.getvalue())

    def test_crops_the_broker_never_confirmed_stay_queued(self):
        producer = _Producer(never_confirm={4, 5})
        agent = self._agent(producer, queued=8, replay_kafka_batch=5)

        agent._replay_buffer()

        self.assertEqual(self._on_disk(), [4, 5, 6, 7, 8])
        self.assertFalse(agent._kafka_healthy)
        self.assertIn("timed out", self.out.getvalue())

    def test_crop_the_producer_would_not_take_stays_queued(self):
        producer = _Producer(full_at=3)
        agent = self._agent(producer, queued=6, replay_kafka_batch=5)

        agent._replay_buffer()

        self.assertEqual(producer.sent, [1, 2])
        self.assertEqual(self._on_disk(), [3, 4, 5, 6])

    def test_live_crop_still_waits_for_its_own_confirmation(self):
        producer = _Producer()
        agent = self._agent(producer, queued=0)

        agent._send_kafka_payload({"camera_id": "cam1", "timestamp": 7}, "cam1")

        self.assertEqual(producer.sent, [7])
        self.assertEqual(producer.flushes, 1)

    def test_live_crop_the_broker_refuses_raises(self):
        agent = self._agent(_Producer(refuse={7}), queued=0)

        with self.assertRaises(Exception) as caught:
            agent._send_kafka_payload({"camera_id": "cam1", "timestamp": 7}, "cam1")
        self.assertIn("Message size too large", str(caught.exception))


if __name__ == "__main__":
    unittest.main()

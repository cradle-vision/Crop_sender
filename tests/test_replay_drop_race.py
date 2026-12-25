"""A crop the drain loop is sending must not also be dropped to make room for a new one."""

import contextlib
import io
import json
import os
import re
import tempfile
import threading
import time
import unittest

from tests._support import ensure_numpy

ensure_numpy()

from kafka_sender_agent import KafkaSenderAgent  # noqa: E402


class _GatedProducer:
    """Delivers every message; the first flush waits for the test to open the gate."""

    def __init__(self, gate_first: bool = True, delay: float = 0.0):
        self.sent = []
        self.sending = threading.Event()
        self.gate = threading.Event()
        self._gate_first = gate_first
        self._delay = delay
        self._pending = []

    def list_topics(self, timeout=None):
        return None

    def produce(self, topic, value=None, key=None, callback=None):
        self._pending.append((json.loads(value)["timestamp"], callback))

    def poll(self, timeout):
        return 0

    def flush(self, timeout=None):
        if self._gate_first:
            self._gate_first = False
            self.sending.set()
            self.gate.wait(10)
        if self._delay:
            time.sleep(self._delay)
        for ts, callback in self._pending:
            self.sent.append(ts)
            callback(None, None)
        self._pending = []
        return 0


class ReplayDropRaceTest(unittest.TestCase):
    def setUp(self):
        root = tempfile.mkdtemp()
        self.buffer_dir = os.path.join(root, "kafka_buffer")
        self.out = io.StringIO()
        redirect = contextlib.redirect_stdout(self.out)
        redirect.__enter__()
        self.addCleanup(redirect.__exit__, None, None, None)
        self._root = root

    def _agent(self, **resilience) -> KafkaSenderAgent:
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
        return agent

    @staticmethod
    def _enqueue(agent, ts: int) -> bool:
        return agent._enqueue_buffer({"camera_id": "cam1", "timestamp": ts, "object_key": "k"}, "cam1")

    def _dropped(self):
        return [int(ts) for ts in re.findall(r"dropped oldest queued crop \(visitor_ts=(\d+)\)", self.out.getvalue())]

    def _on_disk(self):
        left = []
        for name in sorted(os.listdir(self.buffer_dir)):
            if name.endswith(".json"):
                with open(os.path.join(self.buffer_dir, name), encoding="utf-8") as f:
                    left.append(json.load(f)["payload"]["timestamp"])
        return left

    def _start_replay(self, agent):
        thread = threading.Thread(target=agent._replay_buffer, daemon=True)
        thread.start()
        self.assertTrue(agent._producer.sending.wait(5), "replay did not start sending")
        return thread

    def test_crop_being_sent_is_not_the_one_dropped(self):
        agent = self._agent(buffer_max_items=3, buffer_replay_batch=1)
        agent._producer = _GatedProducer()
        agent._kafka_healthy = True
        for ts in (1, 2, 3):
            self._enqueue(agent, ts)

        replay = self._start_replay(agent)  # crop 1 is on its way to Kafka
        self._enqueue(agent, 4)  # queue is full: something has to go
        agent._producer.gate.set()
        replay.join(5)

        self.assertEqual(agent._producer.sent, [1])
        self.assertEqual(self._dropped(), [2])
        self.assertEqual(self._on_disk(), [3, 4])
        self.assertNotIn("corrupt", self.out.getvalue())
        self.assertEqual(agent._buffer_count(), 2)

    def test_full_queue_that_is_all_on_its_way_out_drops_nothing(self):
        agent = self._agent(buffer_max_items=3, buffer_replay_batch=10)
        agent._producer = _GatedProducer()
        agent._kafka_healthy = True
        for ts in (1, 2, 3):
            self._enqueue(agent, ts)

        replay = self._start_replay(agent)
        queued = []
        writer = threading.Thread(target=lambda: queued.append(self._enqueue(agent, 4)), daemon=True)
        writer.start()
        writer.join(5)
        self.assertEqual(queued, [True], "queueing a crop hung or failed")
        agent._producer.gate.set()
        replay.join(5)

        self.assertEqual(agent._producer.sent, [1, 2, 3])
        self.assertEqual(self._dropped(), [])
        self.assertEqual(self._on_disk(), [4])
        self.assertNotIn("Failed to drop", self.out.getvalue())

    def test_records_are_droppable_again_once_the_batch_is_over(self):
        agent = self._agent(buffer_max_items=2, buffer_replay_batch=1)
        agent._producer = _GatedProducer(gate_first=False)
        agent._kafka_healthy = False
        for ts in (1, 2):
            self._enqueue(agent, ts)
        agent._kafka_healthy = True
        agent._replay_buffer()  # sends 1
        agent._kafka_healthy = False
        self._enqueue(agent, 3)
        self._enqueue(agent, 4)  # full again, nothing is being sent: 2 goes
        self.assertEqual(self._dropped(), [2])
        self.assertEqual(self._on_disk(), [3, 4])

    def test_every_crop_is_sent_or_dropped_or_left_and_never_two_of_these(self):
        agent = self._agent(buffer_max_items=20, buffer_replay_batch=5, reconnect_sec=0.2, drain_poll_sec=0.05)
        agent._producer = _GatedProducer(gate_first=False, delay=0.001)
        agent._kafka_healthy = True
        agent.start_auto_reconnect()
        per_writer = 400

        def writer(base):
            for i in range(per_writer):
                self._enqueue(agent, base + i)

        writers = [threading.Thread(target=writer, args=(w * 10_000 + 1,), daemon=True) for w in range(3)]
        for t in writers:
            t.start()
        for t in writers:
            t.join(30)
        agent.stop_auto_reconnect()

        sent, dropped, left = agent._producer.sent, self._dropped(), self._on_disk()
        log = self.out.getvalue()
        self.assertEqual(sorted(set(sent) & set(dropped)), [], "sent and also reported as dropped")
        self.assertNotIn("corrupt", log)
        self.assertNotIn("Failed to drop", log)
        self.assertEqual(len(sent) + len(dropped) + len(left), 3 * per_writer)
        self.assertEqual(len(set(sent)), len(sent), "a crop was sent twice")


if __name__ == "__main__":
    unittest.main()

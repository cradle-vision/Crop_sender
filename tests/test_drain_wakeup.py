"""A queued crop must be sent as soon as Kafka can take it, not when the reconnect timer fires."""

import contextlib
import io
import os
import tempfile
import time
import unittest
from unittest import mock

from tests._support import ensure_numpy

ensure_numpy()

from kafka_sender_agent import KafkaSenderAgent  # noqa: E402


class _FakeProducer:
    def __init__(self):
        self._callbacks = []
        self.broker_checks = 0

    def list_topics(self, timeout=None):
        self.broker_checks += 1
        return None

    def produce(self, topic, value=None, key=None, callback=None):
        self._callbacks.append(callback)

    def poll(self, timeout):
        return 0

    def flush(self, timeout=None):
        for callback in self._callbacks:
            callback(None, None)
        self._callbacks = []
        return 0


class DrainWakeupTest(unittest.TestCase):
    def setUp(self):
        root = tempfile.mkdtemp()
        self._out = contextlib.redirect_stdout(io.StringIO())
        self._out.__enter__()
        self.addCleanup(self._out.__exit__, None, None, None)
        self.agent = KafkaSenderAgent(
            bootstrap_servers="",
            minio_config={"enabled": False},
            resilience_config={
                "buffer_dir": os.path.join(root, "kafka_buffer"),
                "local_spill_dir": os.path.join(root, "kafka_spill"),
            },
        )
        self.agent._ensure_buffer_dir()
        self.addCleanup(self.agent.stop_auto_reconnect)
        self._n = 0

    def _enqueue(self) -> None:
        self._n += 1
        self.agent._enqueue_buffer({"camera_id": "cam1", "timestamp": self._n, "object_key": "k"}, "cam1")

    def _wait_until_sent(self, timeout: float) -> float:
        start = time.monotonic()
        while self.agent._list_buffer_files() and time.monotonic() - start < timeout:
            time.sleep(0.01)
        return time.monotonic() - start

    def test_crop_queued_during_a_quiet_period_is_sent_at_once(self):
        self.agent._producer = _FakeProducer()
        self.agent._kafka_healthy = True
        self.agent.start_auto_reconnect()
        time.sleep(0.3)  # the loop found nothing and went to sleep for reconnect_sec (15 s)
        self._enqueue()
        waited = self._wait_until_sent(timeout=2.0)
        self.assertLess(waited, 1.0)
        self.assertEqual(self.agent._list_buffer_files(), [])

    def test_new_crops_do_not_speed_up_reconnect_attempts_while_kafka_is_down(self):
        attempts = []
        with mock.patch.object(self.agent, "_connect_kafka", lambda: attempts.append(1) or False):
            self.agent.start_auto_reconnect()
            time.sleep(0.2)
            for _ in range(5):
                self._enqueue()
                time.sleep(0.1)
            self.assertEqual(len(attempts), 1)
            self.agent.stop_auto_reconnect()

    def test_stop_does_not_wait_for_the_timer(self):
        self.agent._producer = _FakeProducer()
        self.agent._kafka_healthy = True
        self.agent.start_auto_reconnect()
        time.sleep(0.2)
        start = time.monotonic()
        self.agent.stop_auto_reconnect()
        self.assertLess(time.monotonic() - start, 1.0)

    def test_waking_for_a_crop_does_not_add_a_broker_check_per_crop(self):
        producer = _FakeProducer()
        self.agent._producer = producer
        self.agent._kafka_healthy = True
        self.agent.start_auto_reconnect()
        time.sleep(0.2)
        for _ in range(6):
            self._enqueue()
            self._wait_until_sent(timeout=2.0)
        self.agent.stop_auto_reconnect()
        self.assertEqual(self.agent._list_buffer_files(), [])
        # The whole run takes well under drain_poll_sec (2 s): one check, as before the wake-up.
        self.assertEqual(producer.broker_checks, 1)

    def test_leftover_spill_scan_does_not_run_on_every_wakeup(self):
        scans = []
        self.agent._producer = _FakeProducer()
        self.agent._kafka_healthy = True
        self.agent._use_minio = True
        self.agent._minio_connected = True
        with mock.patch.object(self.agent, "_replay_orphan_spill_batch", lambda: scans.append(1)):
            self.agent.start_auto_reconnect()
            time.sleep(0.2)
            for _ in range(5):
                self._enqueue()
                self._wait_until_sent(timeout=2.0)
            self.agent.stop_auto_reconnect()
        self.assertEqual(len(scans), 1)


if __name__ == "__main__":
    unittest.main()

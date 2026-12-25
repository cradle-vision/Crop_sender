"""The frame queue between capture and detection must be bounded by memory, not only by count."""

import contextlib
import io
import threading
import unittest

from tests._support import ensure_numpy

ensure_numpy()

import snapshot_capture_agent  # noqa: E402
from snapshot_capture_agent import SnapshotCaptureAgent  # noqa: E402

MB = 1024 * 1024
FRAME_1080P_BGR = 1920 * 1080 * 3  # 6.2 MB


class _Frame:
    """Stands in for a decoded frame: only its size matters here."""

    def __init__(self, nbytes: int, label: int = 0):
        self.nbytes = nbytes
        self.label = label


class FrameQueueMemoryTest(unittest.TestCase):
    def setUp(self):
        self._out = io.StringIO()
        redirect = contextlib.redirect_stdout(self._out)
        redirect.__enter__()
        self.addCleanup(redirect.__exit__, None, None, None)

    def _queued(self, agent):
        with agent.processing_queue.mutex:
            return [item for item in agent.processing_queue.queue]

    def _queued_bytes(self, agent) -> int:
        return sum(item[1].nbytes for item in self._queued(agent))

    def _offer(self, agent, count: int, nbytes: int = FRAME_1080P_BGR) -> None:
        for i in range(count):
            agent._offer_processing((float(i), _Frame(nbytes, i)))

    def test_stalled_detection_does_not_queue_gigabytes_by_default(self):
        agent = SnapshotCaptureAgent(camera_id="cam1")
        self._offer(agent, 500)
        self.assertLessEqual(self._queued_bytes(agent), 256 * MB)

    def test_byte_limit_is_respected_and_the_newest_frames_are_kept(self):
        agent = SnapshotCaptureAgent(camera_id="cam1", processing_queue_max_mb=64)
        self._offer(agent, 100)
        labels = [item[1].label for item in self._queued(agent)]
        self.assertEqual(labels, list(range(90, 100)))  # 10 x 6.2 MB fit in 64 MB
        self.assertLessEqual(self._queued_bytes(agent), 64 * MB)

    def test_small_frames_are_still_limited_by_count(self):
        agent = SnapshotCaptureAgent(camera_id="cam1", processing_queue_max=5, processing_queue_max_mb=64)
        self._offer(agent, 40, nbytes=1000)
        self.assertEqual([item[1].label for item in self._queued(agent)], [35, 36, 37, 38, 39])

    def test_a_frame_larger_than_the_limit_is_still_processed(self):
        agent = SnapshotCaptureAgent(camera_id="cam1", processing_queue_max_mb=1)
        self._offer(agent, 3)
        self.assertEqual([item[1].label for item in self._queued(agent)], [2])

    def test_zero_turns_the_byte_limit_off(self):
        agent = SnapshotCaptureAgent(camera_id="cam1", processing_queue_max=50, processing_queue_max_mb=0)
        self._offer(agent, 80)
        self.assertEqual(len(self._queued(agent)), 50)

    def test_frames_taken_by_a_worker_free_their_share_of_the_limit(self):
        agent = SnapshotCaptureAgent(camera_id="cam1", processing_queue_max_mb=64)
        seen = []
        agent.callback = lambda frame, ts: seen.append(frame.label)
        self._offer(agent, 10)
        worker = threading.Thread(target=agent._processing_loop, daemon=True)
        worker.start()
        agent.processing_queue.put(snapshot_capture_agent._PROCESS_SENTINEL)
        worker.join(5)
        self.assertEqual(seen, list(range(10)))
        self._offer(agent, 10)  # the limit is free again: nothing has to be dropped
        self.assertEqual(len(self._queued(agent)), 10)
        self.assertEqual(agent.frames_dropped, 0)

    def test_dropped_frames_are_counted_and_reported_without_flooding_the_log(self):
        agent = SnapshotCaptureAgent(camera_id="cam1", processing_queue_max_mb=64)
        self._offer(agent, 100)
        self.assertEqual(agent.frames_dropped, 90)
        self.assertEqual(self._out.getvalue().count("dropped"), 1)

    def test_stop_with_a_full_queue_leaves_no_bytes_accounted(self):
        agent = SnapshotCaptureAgent(camera_id="cam1", processing_queue_max_mb=64)
        agent.callback = lambda frame, ts: None
        agent.is_running = True
        worker = threading.Thread(target=agent._processing_loop, daemon=True)
        self._offer(agent, 10)
        agent.processing_threads = [worker]
        worker.start()
        agent.stop()
        self.assertFalse(worker.is_alive())
        self.assertEqual(agent._queued_bytes, 0)


if __name__ == "__main__":
    unittest.main()

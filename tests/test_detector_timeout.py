"""A detector process that stops answering must be cut off at the timeout, not waited on forever."""

import contextlib
import io
import os
import stat
import tempfile
import threading
import time
import types
import unittest
from pathlib import Path
from unittest import mock

from tests._support import ensure_numpy

ensure_numpy()

import person_crop  # noqa: E402

# Stands in for detect_main. The "model path" argument picks how it misbehaves.
_FAKE_DETECTOR = r'''#!/usr/bin/env python3
import sys, time
import os
mode = os.path.basename(sys.argv[1])
w = int(sys.argv[sys.argv.index("--width") + 1])
h = int(sys.argv[sys.argv.index("--height") + 1])
size = w * h * 3
if mode == "never_reads":
    time.sleep(3600)
while True:
    data = sys.stdin.buffer.read(size)
    if len(data) < size:
        break
    if mode == "never_answers":
        time.sleep(3600)
    if mode == "hangs_once" and not os.path.exists(sys.argv[1] + ".hung"):
        open(sys.argv[1] + ".hung", "w").close()
        time.sleep(3600)
    if mode == "slow":
        time.sleep(0.25)
    sys.stdout.write("bbox (x1,y1,x2,y2)=(1,2,30,40) score=0.9\n__DETECT_END__\n")
    sys.stdout.flush()
'''


class _Frame:
    def __init__(self, w: int, h: int):
        self.shape = (h, w, 3)
        self._raw = bytes(w * h * 3)

    def tobytes(self) -> bytes:
        return self._raw


_fake_np = types.SimpleNamespace(uint8="uint8", ascontiguousarray=lambda frame, dtype=None: frame)


class DetectorTimeoutTest(unittest.TestCase):
    W, H = 400, 300  # 360 KB a frame: more than a pipe holds, so an unread write blocks

    def setUp(self):
        root = Path(tempfile.mkdtemp())
        (root / "bin").mkdir()
        self.binary = root / "bin" / "detect_main"
        self.binary.write_text(_FAKE_DETECTOR)
        self.binary.chmod(self.binary.stat().st_mode | stat.S_IXUSR)
        self._out = io.StringIO()
        for cm in (
            contextlib.redirect_stdout(self._out),
            mock.patch.object(person_crop, "np", _fake_np),
            mock.patch.object(person_crop, "_TIMEOUT_SEC", 0.5),
        ):
            cm.__enter__()
            self.addCleanup(cm.__exit__, None, None, None)
        self._sessions = []
        self.root = root

    def tearDown(self):
        for sess in self._sessions:
            with contextlib.suppress(Exception):
                sess.proc.kill()
            with contextlib.suppress(Exception):
                sess.proc.wait(timeout=5)
            for pipe in (sess.proc.stdin, sess.proc.stdout, sess.proc.stderr):
                with contextlib.suppress(Exception):
                    pipe.close()

    def _detector(self, mode: str):
        sess = person_crop._PersistentDetector(
            self.binary, None, Path(mode), self.W, self.H, None, 0.4, 0.5
        )
        self._sessions.append(sess)
        return sess

    def _detect(self, sess, wait: float = 4.0):
        """Run detect() on another thread; returns (finished, result, seconds)."""
        box = {}
        start = time.monotonic()

        def run():
            box["result"] = sess.detect(_Frame(self.W, self.H))
            box["took"] = time.monotonic() - start

        thread = threading.Thread(target=run, daemon=True)
        thread.start()
        thread.join(wait)
        return (not thread.is_alive()), box.get("result"), box.get("took")

    def test_detector_that_reads_the_frame_and_never_answers_is_cut_off(self):
        sess = self._detector("never_answers")
        finished, result, took = self._detect(sess)
        self.assertTrue(finished, "detect() was still blocked 4 s after a 0.5 s timeout")
        self.assertIsNone(result)
        self.assertLess(took, 2.0)
        self.assertIn("timeout", self._out.getvalue())

    def test_detector_that_never_reads_the_frame_is_cut_off(self):
        sess = self._detector("never_reads")
        finished, result, took = self._detect(sess)
        self.assertTrue(finished, "detect() was still blocked 4 s after a 0.5 s timeout")
        self.assertIsNone(result)
        self.assertLess(took, 2.0)

    def test_the_stuck_process_is_gone_after_the_timeout(self):
        sess = self._detector("never_answers")
        self._detect(sess)
        deadline = time.monotonic() + 2
        while sess.proc.poll() is None and time.monotonic() < deadline:
            time.sleep(0.02)
        self.assertIsNotNone(sess.proc.poll())
        self.assertFalse(sess.alive())

    def test_healthy_detector_keeps_working_and_is_left_alone_between_frames(self):
        sess = self._detector("ok")
        for _ in range(3):
            finished, result, _took = self._detect(sess)
            self.assertTrue(finished)
            self.assertEqual(result, [(1, 2, 30, 40)])
        time.sleep(1.0)  # idle for twice the timeout: no frame is in flight, nothing to cut off
        self.assertTrue(sess.alive())
        self.assertEqual(self._detect(sess)[1], [(1, 2, 30, 40)])

    def test_answer_that_arrives_within_the_timeout_is_used(self):
        sess = self._detector("slow")
        for _ in range(3):
            finished, result, _took = self._detect(sess)
            self.assertTrue(finished)
            self.assertEqual(result, [(1, 2, 30, 40)])
        self.assertTrue(sess.alive())
        self.assertNotIn("timeout", self._out.getvalue())

    def test_frame_that_hit_a_hung_detector_is_retried_on_a_fresh_one(self):
        model = self.root / "hangs_once"
        model.write_text("")
        started = []
        real_session_for = person_crop._session_for

        def session_for(*args):
            sess = real_session_for(*args)
            if sess not in self._sessions:
                self._sessions.append(sess)
                started.append(sess)
            return sess

        self.addCleanup(setattr, person_crop._tls, "detector", None)
        with mock.patch.object(person_crop, "_resolve_detect_executable", lambda: (self.binary, None)), \
                mock.patch.object(person_crop, "_supports_stdin_bgr", lambda binary, lib: True), \
                mock.patch.object(person_crop, "_session_for", session_for):
            start = time.monotonic()
            first = person_crop.detect_persons(_Frame(self.W, self.H), model_path=str(model))
            took = time.monotonic() - start
            second = person_crop.detect_persons(_Frame(self.W, self.H), model_path=str(model))
        self.assertEqual(first, [(1, 2, 30, 40)])  # the frame was not lost
        self.assertEqual(second, [(1, 2, 30, 40)])
        self.assertLess(took, 3.0)
        self.assertEqual(len(started), 2)  # the hung process and its replacement, no more
        self.assertIsNotNone(started[0].proc.poll())


if __name__ == "__main__":
    unittest.main()

import os
import sys

sys.path.insert(0, os.path.join(os.path.dirname(__file__), "..", "sender"))

import snapshot_capture_agent as sca  # noqa: E402


class _A:
    camera_id = "7"
    _reconnect_sec = 3.0
    _next_reconnect_delay = sca.SnapshotCaptureAgent._next_reconnect_delay


def test_auth_failure_backs_off_and_resets():
    a = _A()
    delays = [a._next_reconnect_delay(False, "method DESCRIBE failed: 401 Unauthorized") for _ in range(10)]
    assert delays[0] == 6.0
    assert delays == sorted(delays)
    assert delays[-1] == 300.0
    assert a._next_reconnect_delay(True, "") == 3.0
    assert a._next_reconnect_delay(False, "401 Unauthorized") == 6.0


def test_other_failures_keep_short_delay():
    a = _A()
    for _ in range(5):
        assert a._next_reconnect_delay(False, "Connection timed out") == 3.0

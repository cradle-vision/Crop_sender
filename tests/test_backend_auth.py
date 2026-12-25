"""Backend HTTP: the address must be http(s), and the user token must not depend on the camera API."""

import os
import tempfile
import threading
import time
import unittest
from unittest import mock

from tests._support import ensure_numpy

ensure_numpy()

import main_agent  # noqa: E402
from camera_manager import CameraManager  # noqa: E402
from main_agent import MainAgent  # noqa: E402

_KEYS = (
    "BACKEND_API_BASE", "BACKEND_CAMERAS_URL", "BACKEND_CAMERAS_TOKEN", "BACKEND_CAMERAS_USERNAME",
    "BACKEND_CAMERAS_PASSWORD", "BACKEND_TOKEN_URL", "BACKEND_TOKEN_SCOPE", "BACKEND_USE_AGENT_CAMERA_API",
    "STREAMING_BACKEND_URL", "AGENT_BACKEND_URL", "STREAMING_AGENT_TOKEN", "AGENT_TOKEN",
    "BACKEND_CAMERAS_TIMEOUT",
)


def _environ(**values):
    env = {k: v for k, v in os.environ.items() if k not in _KEYS}
    env.update(values)
    return mock.patch.dict(os.environ, env, clear=True)


class _Response:
    def __init__(self, status_code, body=None):
        self.status_code = status_code
        self._body = body
        self.text = ""

    def json(self):
        return self._body


class _Requests:
    """Stands in for the requests module: answers from a script, records what was sent."""

    def __init__(self, *responses):
        self.responses = list(responses)
        self.calls = []

    def _answer(self, method, url, **kwargs):
        self.calls.append((method, url, (kwargs.get("headers") or {}).get("Authorization")))
        return self.responses.pop(0) if len(self.responses) > 1 else self.responses[0]

    def get(self, url, **kwargs):
        return self._answer("GET", url, **kwargs)

    def post(self, url, **kwargs):
        return self._answer("POST", url, **kwargs)


def _agent() -> MainAgent:
    agent = MainAgent.__new__(MainAgent)
    agent.running = True
    agent._backend_bearer_token = None
    agent._backend_token_refreshable = False
    agent._backend_token_refreshed_at = float("-inf")
    agent._backend_token_lock = threading.Lock()
    agent.backend_snapshot_base_url = "https://api.example"
    agent._roi_last_sync_at = None
    agent._roi_sync_lock = threading.Lock()
    agent._snapshot_sent = set()
    agent._snapshot_last_attempt = {}
    agent._snapshot_retry_interval = 30.0
    agent._snapshot_upload_timeout = 5.0
    mgr = CameraManager(os.path.join(tempfile.mkdtemp(), "cameras.yaml"), auto_save=False)
    mgr.load_cameras_from_data(
        {"cameras": [{"camera_id": "7", "name": "door", "type": "rtsp", "ip_address": "192.168.1.10",
                      "rtsp_path": "/Streaming/Channels/101", "company_id": "3"}]}
    )
    agent.camera_manager = mgr
    return agent


class HttpBaseTest(unittest.TestCase):
    def test_websocket_address_gives_an_https_base(self):
        with _environ(STREAMING_BACKEND_URL="wss://api.example/ws/agents"):
            self.assertEqual(_agent()._backend_api_base(), "https://api.example")

    def test_plain_websocket_address_gives_an_http_base(self):
        with _environ(AGENT_BACKEND_URL="ws://10.0.0.5:8000/ws/agents"):
            self.assertEqual(_agent()._backend_api_base(), "http://10.0.0.5:8000")

    def test_camera_list_address_with_only_the_agent_key_is_fetchable(self):
        with _environ(STREAMING_BACKEND_URL="wss://api.example/ws/agents", STREAMING_AGENT_TOKEN="agent-key"):
            url, token, is_agent = _agent()._resolve_backend_cameras_fetch(5.0)
        self.assertEqual((url, token, is_agent), ("https://api.example/api/agent/cameras", "agent-key", True))

    def test_explicit_base_and_camera_url_still_win(self):
        with _environ(BACKEND_API_BASE="https://explicit.example/", STREAMING_BACKEND_URL="wss://api.example/ws"):
            self.assertEqual(_agent()._backend_api_base(), "https://explicit.example")
        with _environ(BACKEND_CAMERAS_URL="https://cams.example/company/1/all", STREAMING_BACKEND_URL="wss://api.example/ws"):
            self.assertEqual(_agent()._backend_api_base(), "https://cams.example")


class UserTokenTest(unittest.TestCase):
    """roi-sync and the snapshot upload need the user token whichever API lists the cameras."""

    def _resolve(self, agent, **env):
        with _environ(**env), mock.patch.object(
            CameraManager, "fetch_backend_token", return_value="jwt-1"
        ) as fetch:
            result = agent._resolve_backend_cameras_fetch(5.0)
        return result, fetch

    def test_agent_camera_api_still_gets_the_user_token(self):
        agent = _agent()
        (url, token, is_agent), fetch = self._resolve(
            agent,
            BACKEND_USE_AGENT_CAMERA_API="1",
            STREAMING_AGENT_TOKEN="agent-key",
            BACKEND_CAMERAS_URL="https://api.example/company/3/camera/smartcamera/all",
            BACKEND_CAMERAS_USERNAME="store",
            BACKEND_CAMERAS_PASSWORD="secret",
        )
        self.assertEqual((url, token, is_agent), ("https://api.example/api/agent/cameras", "agent-key", True))
        self.assertEqual(agent._backend_bearer_token, "jwt-1")
        self.assertEqual(fetch.call_args.args[0], "https://api.example/token")

    def test_no_camera_url_still_gets_the_user_token(self):
        agent = _agent()
        (_url, token, is_agent), fetch = self._resolve(
            agent,
            STREAMING_BACKEND_URL="wss://api.example/ws/agents",
            STREAMING_AGENT_TOKEN="agent-key",
            BACKEND_CAMERAS_USERNAME="store",
            BACKEND_CAMERAS_PASSWORD="secret",
        )
        self.assertEqual((token, is_agent), ("agent-key", True))
        self.assertEqual(agent._backend_bearer_token, "jwt-1")
        self.assertEqual(fetch.call_args.args[0], "https://api.example/token")

    def test_static_token_is_used_without_asking_the_token_endpoint(self):
        agent = _agent()
        (_url, token, is_agent), fetch = self._resolve(
            agent,
            BACKEND_CAMERAS_URL="https://api.example/company/3/camera/smartcamera/all",
            BACKEND_CAMERAS_TOKEN="static-jwt",
        )
        self.assertEqual((token, is_agent), ("static-jwt", False))
        self.assertEqual(agent._backend_bearer_token, "static-jwt")
        fetch.assert_not_called()

    def test_only_the_agent_key_leaves_no_user_token(self):
        agent = _agent()
        _result, fetch = self._resolve(
            agent, STREAMING_BACKEND_URL="wss://api.example/ws/agents", STREAMING_AGENT_TOKEN="agent-key"
        )
        self.assertIsNone(agent._backend_bearer_token)
        fetch.assert_not_called()


_ROI_ITEM = {"smartcamera_id": 7, "updated_at": "2026-12-25T10:00:00Z", "exclude_zones": [[0, 0, 200, 300]]}
_PASSWORD_ENV = dict(
    BACKEND_CAMERAS_URL="https://api.example/company/3/camera/smartcamera/all",
    BACKEND_CAMERAS_USERNAME="store",
    BACKEND_CAMERAS_PASSWORD="secret",
)


class ExpiredTokenTest(unittest.TestCase):
    def _expired(self):
        agent = _agent()
        agent._backend_bearer_token = "jwt-old"
        agent._backend_token_refreshable = True
        return agent

    def test_roi_sync_gets_a_new_token_after_401_and_applies_the_answer(self):
        agent = self._expired()
        fake = _Requests(_Response(401), _Response(200, [_ROI_ITEM]))
        with _environ(**_PASSWORD_ENV), mock.patch.object(main_agent, "requests", fake), mock.patch.object(
            CameraManager, "fetch_backend_token", return_value="jwt-new"
        ):
            agent._poll_roi_changes()
        self.assertEqual([auth for _m, _u, auth in fake.calls], ["Bearer jwt-old", "Bearer jwt-new"])
        self.assertEqual(agent.camera_manager.get_camera("7").exclude_zones, [[0, 0, 200, 300]])

    def test_static_token_is_not_refreshed(self):
        agent = _agent()
        agent._backend_bearer_token = "static-jwt"
        fake = _Requests(_Response(401))
        with _environ(BACKEND_CAMERAS_TOKEN="static-jwt"), mock.patch.object(main_agent, "requests", fake), mock.patch.object(
            CameraManager, "fetch_backend_token"
        ) as fetch:
            agent._poll_roi_changes()
        fetch.assert_not_called()
        self.assertEqual(len(fake.calls), 1)

    def test_token_endpoint_is_not_hammered_while_the_backend_keeps_saying_401(self):
        agent = self._expired()
        fake = _Requests(_Response(401))
        with _environ(**_PASSWORD_ENV), mock.patch.object(main_agent, "requests", fake), mock.patch.object(
            CameraManager, "fetch_backend_token", side_effect=["jwt-2", "jwt-3", "jwt-4"]
        ) as fetch:
            for _ in range(3):
                agent._poll_roi_changes()
        self.assertEqual(fetch.call_count, 1)

    def test_snapshot_upload_gets_a_new_token_after_401(self):
        agent = self._expired()
        fake = _Requests(_Response(401), _Response(200, {}))
        camera = agent.camera_manager.get_camera("7")
        with _environ(**_PASSWORD_ENV), mock.patch.object(main_agent, "requests", fake), mock.patch.object(
            CameraManager, "fetch_backend_token", return_value="jwt-new"
        ), mock.patch.object(main_agent, "encode_jpeg_bgr", return_value=b"jpeg"):
            sent = agent._send_initial_snapshot(object(), 0.0, "7", camera)
        self.assertTrue(sent)
        self.assertEqual([auth for _m, _u, auth in fake.calls], ["Bearer jwt-old", "Bearer jwt-new"])


class SnapshotWithoutCredentialsTest(unittest.TestCase):
    """Nothing to log in with: a rejected upload must not be repeated every 30 seconds."""

    def test_rejected_upload_waits_a_long_time_before_the_next_try(self):
        agent = _agent()
        fake = _Requests(_Response(401))
        camera = agent.camera_manager.get_camera("7")
        with _environ(STREAMING_AGENT_TOKEN="agent-key"), mock.patch.object(main_agent, "requests", fake), mock.patch.object(
            main_agent, "encode_jpeg_bgr", return_value=b"jpeg"
        ):
            sent = agent._send_initial_snapshot(object(), 0.0, "7", camera)
        self.assertFalse(sent)
        next_try = agent._snapshot_last_attempt["7"] + agent._snapshot_retry_interval
        self.assertGreater(next_try - time.monotonic(), 600.0)

    def test_asking_for_a_snapshot_again_lifts_the_wait(self):
        agent = _agent()
        agent._snapshot_last_attempt["7"] = time.monotonic() + 3000.0
        agent.request_snapshot_refresh("7")
        self.assertNotIn("7", agent._snapshot_last_attempt)


if __name__ == "__main__":
    unittest.main()

"""Remote apply_env: the file is the source of truth for managed keys after a restart."""

import os
import sys
import tempfile
import unittest

ROOT = os.path.abspath(os.path.join(os.path.dirname(__file__), ".."))
if ROOT not in sys.path:
    sys.path.insert(0, ROOT)

from agent_control import env_file  # noqa: E402


class EnvFileTest(unittest.TestCase):
    def setUp(self):
        self.dir = tempfile.mkdtemp()
        self.path = os.path.join(self.dir, ".env")

    def _write(self, text: str) -> None:
        with open(self.path, "w", encoding="utf-8") as fh:
            fh.write(text)

    def _read_text(self) -> str:
        with open(self.path, encoding="utf-8") as fh:
            return fh.read()

    def test_unquoted_value_drops_inline_comment(self):
        self._write("DEFAULT_FPS=3 # per store\n")
        self.assertEqual(env_file.read_env_file(self.path)["DEFAULT_FPS"], "3")

    def test_hash_inside_unquoted_value_is_kept(self):
        self._write("BACKEND_CAMERAS_PASSWORD=ab#cd\n")
        self.assertEqual(env_file.read_env_file(self.path)["BACKEND_CAMERAS_PASSWORD"], "ab#cd")

    def test_password_with_backslash_and_quote_survives_repeated_apply(self):
        secret = 'p\\a"ss #1'
        env_file.merge_env_file(self.path, {"BACKEND_CAMERAS_PASSWORD": secret})
        first = self._read_text()
        for _ in range(3):
            env_file.merge_env_file(self.path, {"DEFAULT_FPS": "3"})
        self.assertEqual(env_file.read_env_file(self.path)["BACKEND_CAMERAS_PASSWORD"], secret)
        self.assertIn(first.strip(), self._read_text())

    def test_merge_leaves_untouched_lines_as_written(self):
        self._write("DEFAULT_FPS=3 # per store\nKEEP=1\n")
        env_file.merge_env_file(self.path, {"STREAMING_AGENT_ID": "c1-b2-x"})
        text = self._read_text()
        self.assertIn("DEFAULT_FPS=3 # per store\n", text)
        self.assertIn("STREAMING_AGENT_ID=c1-b2-x\n", text)

    def test_load_managed_env_overrides_stale_process_values(self):
        self._write('DEFAULT_FPS=5\nSTREAMING_AGENT_TOKEN="new token"\nCAMERAS_CONFIG_PATH=/elsewhere\n')
        environ = {
            "DEFAULT_FPS": "3",
            "STREAMING_AGENT_TOKEN": "old",
            "CAMERAS_CONFIG_PATH": "/app/config/cameras.yaml",
        }
        applied = env_file.load_managed_env(self.path, environ=environ)
        self.assertEqual(environ["DEFAULT_FPS"], "5")
        self.assertEqual(environ["STREAMING_AGENT_TOKEN"], "new token")
        # Not a remotely managed key: compose keeps deciding it.
        self.assertEqual(environ["CAMERAS_CONFIG_PATH"], "/app/config/cameras.yaml")
        self.assertEqual(set(applied), {"DEFAULT_FPS", "STREAMING_AGENT_TOKEN"})

    def test_load_managed_env_keeps_image_pin_of_running_container(self):
        self._write("AGENT_VERSION=2.0.0\nAGENT_IMAGE=ghcr.io/x/y:2.0.0\nDEFAULT_FPS=5\n")
        environ = {"AGENT_VERSION": "1.0.0", "AGENT_IMAGE": "ghcr.io/x/y:1.0.0"}
        applied = env_file.load_managed_env(self.path, environ=environ)
        self.assertEqual(environ["AGENT_VERSION"], "1.0.0")
        self.assertEqual(environ["AGENT_IMAGE"], "ghcr.io/x/y:1.0.0")
        self.assertEqual(applied, {"DEFAULT_FPS": "5"})

    def test_load_managed_env_without_file_changes_nothing(self):
        environ = {"DEFAULT_FPS": "3"}
        self.assertEqual(env_file.load_managed_env(os.path.join(self.dir, "missing"), environ=environ), {})
        self.assertEqual(environ, {"DEFAULT_FPS": "3"})


if __name__ == "__main__":
    unittest.main()

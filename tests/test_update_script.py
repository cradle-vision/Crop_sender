"""scripts/update-agent.sh must never recreate the container it is running in by itself."""

import os
import shutil
import stat
import subprocess
import tempfile
import unittest

from tests._support import ROOT

FAKE_DOCKER = r"""#!/usr/bin/env bash
echo "$*" >> "$FAKE_LOG"
case "$*" in
  *project.working_dir*) echo /srv/store ;;
  *project.config_files*) echo /srv/store/docker-compose.yml ;;
  *com.docker.compose.project\"*) echo store ;;
  *State.Running*updater*|*State.Running*crop-sender-updater) exit 1 ;;
  "inspect -f {{.Image}} {{.Config.Image}}"*) echo "sha256:old repo/app:v1" ;;
  "inspect -f {{.Image}}"*) echo sha256:old ;;
  "inspect -f {{.Id}} {{.RestartCount}} {{.State.Running}}"*) echo "new 0 ${FAKE_RUNNING:-true} false" ;;
  "inspect -f {{.Id}}"*) echo "old 0" ;;
  "ps --filter"*) printf 'sender-crop\nstreaming-agent\n' ;;
  "ps -q"*) echo cid ;;
  *"config --services") echo sender-crop ;;
  *" ps -a -q "*) echo new ;;
  *" pull "*) exit "${FAKE_PULL_EXIT:-0}" ;;
  "wait "*) echo 0 ;;
esac
"""


@unittest.skipUnless(shutil.which("bash"), "needs bash")
class UpdateScriptTest(unittest.TestCase):
    def setUp(self):
        self.root = tempfile.mkdtemp()
        bin_dir = os.path.join(self.root, "bin")
        os.makedirs(bin_dir)
        os.makedirs(os.path.join(self.root, "scripts"))
        shutil.copy(os.path.join(ROOT, "scripts", "update-agent.sh"), os.path.join(self.root, "scripts"))
        docker = os.path.join(bin_dir, "docker")
        with open(docker, "w") as f:
            f.write(FAKE_DOCKER)
        os.chmod(docker, os.stat(docker).st_mode | stat.S_IEXEC)
        self.env_file = os.path.join(self.root, ".env")
        with open(self.env_file, "w") as f:
            f.write("AGENT_VERSION=v1\nAGENT_IMAGE=repo/app:v1\n")
        self.log = os.path.join(self.root, "docker.log")
        self.env = {
            "PATH": bin_dir + os.pathsep + os.environ["PATH"],
            "FAKE_LOG": self.log,
            "AGENT_VERSION": "v2",
            "AGENT_IMAGE": "repo/app:v2",
            "AGENT_UPDATE_SETTLE_SEC": "0",
        }

    def _run(self, **env):
        done = subprocess.run(
            ["bash", os.path.join(self.root, "scripts", "update-agent.sh")],
            env={**self.env, **env}, capture_output=True, text=True, timeout=30,
        )
        calls = []
        if os.path.exists(self.log):
            with open(self.log) as f:
                calls = f.read().splitlines()
        with open(self.env_file) as f:
            return done, calls, f.read()

    def test_inside_a_container_the_recreate_runs_in_a_separate_container(self):
        done, calls, _ = self._run(AGENT_UPDATE_IN_CONTAINER="1")
        self.assertEqual(done.returncode, 0, done.stderr)
        self.assertFalse([c for c in calls if " up -d" in c], "compose up ran in the caller")
        (run,) = [c for c in calls if c.startswith("run -d")]
        self.assertIn("-v /srv/store:/srv/store", run)
        self.assertIn("/srv/store/scripts/update-agent.sh", run)
        (pull,) = [c for c in calls if " pull " in c]
        self.assertIn("streaming-agent", pull)

    def test_failed_pull_changes_nothing(self):
        done, calls, env_text = self._run(AGENT_UPDATE_IN_CONTAINER="1", FAKE_PULL_EXIT="1")
        self.assertNotEqual(done.returncode, 0)
        self.assertFalse([c for c in calls if " up -d" in c or c.startswith("run ")])
        self.assertEqual(env_text, "AGENT_VERSION=v1\nAGENT_IMAGE=repo/app:v1\n")

    def test_service_that_does_not_come_up_is_rolled_back(self):
        done, calls, env_text = self._run(AGENT_UPDATE_IN_CONTAINER="0", FAKE_RUNNING="false")
        self.assertNotEqual(done.returncode, 0)
        ups = [c for c in calls if " up -d" in c]
        self.assertEqual(len(ups), 2, calls)
        self.assertIn("streaming-agent", ups[1])
        self.assertIn("tag sha256:old repo/app:v1", calls)
        self.assertEqual(env_text, "AGENT_VERSION=v1\nAGENT_IMAGE=repo/app:v1\n")

    def test_successful_update_keeps_the_new_version(self):
        done, calls, env_text = self._run(AGENT_UPDATE_IN_CONTAINER="0")
        self.assertEqual(done.returncode, 0, done.stderr)
        self.assertEqual(len([c for c in calls if " up -d" in c]), 1)
        self.assertEqual(env_text, "AGENT_VERSION=v2\nAGENT_IMAGE=repo/app:v2\n")


if __name__ == "__main__":
    unittest.main()

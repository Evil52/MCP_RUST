"""Exercise the path policy in a disposable index with empty placeholder files."""

import os
from pathlib import Path
import subprocess
import tempfile
import unittest


ROOT = Path(__file__).resolve().parents[1]
SCRIPT = ROOT / "scripts/check-tracked-secrets.sh"


class TrackedSecretPaths(unittest.TestCase):
    def check_paths(self, paths, *, blocked):
        with tempfile.TemporaryDirectory() as tmp:
            work = Path(tmp)
            env = {"HOME": tmp, "PATH": os.environ["PATH"], "GIT_CONFIG_NOSYSTEM": "1"}
            subprocess.run(["git", "init", "--quiet"], cwd=work, env=env, check=True)
            for name in paths:
                path = work / name
                path.parent.mkdir(parents=True, exist_ok=True)
                path.touch()
            subprocess.run(["git", "add", "-f", "--", *paths], cwd=work, env=env, check=True)
            result = subprocess.run(["bash", str(SCRIPT)], cwd=work, env=env,
                                    capture_output=True, text=True, check=False)
            self.assertEqual(result.returncode, int(blocked), result.stdout + result.stderr)
            if blocked:
                self.assertIn("must never be committed", result.stderr)

    def test_each_private_path_is_rejected_independently(self):
        for name in (
            "config/commercial.json", "config/access.commercial.json",
            "tenant/ledger.sealed", "север/ключ.sealed", "top-level.sealed",
            "config/access.json", "nested/config/access.canary.json",
            ".env", "nested/.env.readonly", ".env.write", ".sonar.env",
            ".position.env", ".sonar-stack.env", "sonar.env", "deploy/customer/private/store",
        ):
            with self.subTest(path=name):
                self.check_paths([name], blocked=True)

    def test_placeholders_and_unrelated_extensions_are_allowed(self):
        self.check_paths([
            "config/commercial.example.json", "config/access.commercial.example.json",
            "config/access.example.json", ".env.example", "tests/sealed.rs",
            "docs/example.sealed.md", "deploy/customer/private.example/file",
        ], blocked=False)

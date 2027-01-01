"""Offline checks for the CI report and runtime image contracts."""

import os
import re
import shutil
import subprocess
import tempfile
import textwrap
import unittest
from pathlib import Path


ROOT = Path(__file__).resolve().parents[1]


class SemgrepReport(unittest.TestCase):
    def test_quality_gate_imports_the_digest_pinned_job_report(self):
        workflow = (ROOT / ".github/workflows/ci.yml").read_text()
        jobs = dict(re.findall(r"^  ([\w-]+):\n((?:    .*\n|\n)+)", workflow, re.M))
        self.assertNotRegex(jobs["analysis"], r"pip install .*semgrep")
        self.assertNotIn("semgrep.sarif", jobs["analysis"])
        scan = jobs["scan"]
        self.assertRegex(scan, r"container: semgrep/semgrep:[\d.]+@sha256:[a-f0-9]{64}\n")
        self.assertIn("run: sh scripts/sonar-semgrep.sh", scan)
        self.assertIn("name: sonar-semgrep", scan)
        self.assertIn("if-no-files-found: error", scan)
        self.assertIn("path: target/sonar/semgrep.sarif", scan)
        self.assertRegex(jobs["quality-gate"], r"needs: .*\bscan\b")
        self.assertIn("pattern: sonar-*", jobs["quality-gate"])

    def test_only_a_complete_successful_run_can_publish_sarif(self):
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            (root / "scripts").mkdir()
            script = "scripts/sonar-semgrep.sh"
            shutil.copyfile(ROOT / script, root / script)
            stub = root / "semgrep"
            stub.write_text("""#!/bin/sh
printf '%s\\n' "$@" > arguments
while [ "$#" -gt 0 ]; do
  if [ "$1" = --output ]; then
    printf '%s' "$REPORT" > "$2"
    exit "$STATUS"
  fi
  shift
done
exit 64
""")
            stub.chmod(0o700)
            report = root / "target/sonar/semgrep.sarif"
            for status, content in [(0, "{}"), (23, "incomplete"), (0, "")]:
                with self.subTest(status=status, content=content):
                    env = dict(os.environ, PATH=f"{root}:{os.environ['PATH']}",
                               STATUS=str(status), REPORT=content)
                    run = subprocess.run(["sh", script], cwd=root, env=env, check=False,
                                         capture_output=True, text=True, timeout=10)
                    args = (root / "arguments").read_text().splitlines()
                    self.assertIn("--sarif", args)
                    self.assertEqual([args[i + 1] for i, arg in enumerate(args) if arg == "--config"],
                                     ["p/rust", "p/python", "p/dockerfile", "p/secrets"])
                    if status == 0 and content:
                        self.assertEqual(run.returncode, 0, run.stderr)
                        self.assertEqual(report.read_text(), content)
                    else:
                        self.assertNotEqual(run.returncode, 0)
                        self.assertFalse(report.exists())
                    self.assertFalse(report.with_suffix(".sarif.tmp").exists())


class RuntimeImages(unittest.TestCase):
    def test_each_rust_runtime_requires_an_accessible_ca_bundle(self):
        action = (ROOT / ".github/actions/docker/action.yml").read_text()
        step = next(s for s in action.split("    - name: ") if "smoke_runtime()" in s)
        smoke = textwrap.dedent(step.split("run: |\n", 1)[1])
        images = {"mcp-ozon:ci", "mcp-ozon-control:ci", "mcp-ozon-position-collector:ci",
                  "mcp-ozon-report-collector:ci", "mcp-ozon-report-worker:ci",
                  "mcp-ozon-wb-automation:ci"}
        # Execute the real entrypoint checks with one image's bundle empty at a time.
        docker = r"""
docker() {
  while [[ "$1" != --entrypoint ]]; do shift; done
  local entrypoint="$2" image="$3"
  shift 3
  if [[ "$entrypoint" == /bin/sh ]]; then
    local options="$1" program="$2"
    shift 2
    echo "-----BEGIN CERTIFICATE-----" > bundle
    if [[ "$image" == "$EMPTY_IMAGE" ]]; then : > bundle; fi
    /bin/sh "$options" "$program" "$@"
  else
    "$entrypoint" "$@"
  fi
}
"""
        smoke = smoke.replace("/etc/ssl/certs/ca-certificates.crt", "bundle")
        smoke = smoke.replace("/usr/local/bin/", "./")
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            (root / "Cargo.toml").write_text('version = "1.2.3"\n')
            for name in ("mcp-ozon", "mcp-ozon-control", "ozon-campaign-guard",
                         "position-collector", "report-collector", "report-worker", "wb-automation"):
                binary = root / name
                binary.write_text('#!/bin/sh\n[ "$1" = --version ] && echo "${0##*/} 1.2.3"\n')
                binary.chmod(0o700)
            for empty in ["", *sorted(images)]:
                with self.subTest(empty=empty):
                    run = subprocess.run(
                        ["bash", "-euo", "pipefail", "-c", docker + smoke], cwd=root,
                        env=dict(os.environ, EMPTY_IMAGE=empty), timeout=10,
                        check=False, capture_output=True, text=True,
                    )
                    self.assertEqual(run.returncode == 0, not empty, run.stderr)


if __name__ == "__main__":
    unittest.main()

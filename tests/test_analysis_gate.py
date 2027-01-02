"""Feed this run's reports into the real Sonar entry point without contacting a server."""

import json
import os
from pathlib import Path
import shutil
import subprocess
import tempfile
import unittest


ROOT = Path(__file__).resolve().parents[1]


class AnalysisGate(unittest.TestCase):
    def setUp(self):
        temp = tempfile.TemporaryDirectory()
        self.addCleanup(temp.cleanup)
        self.root = Path(temp.name)
        self.reports = self.root / "target/sonar"
        self.reports.mkdir(parents=True)
        for name in ("clippy.json", "shellcheck-issues.json", "python-coverage.xml"):
            (self.reports / name).write_text("{}")
        (self.reports / "lcov.info").write_text("SF:src/lib.rs\nDA:1,1\nend_of_record\n")
        (self.reports / "test-executions.xml").write_text('<testCase name="example"/>')
        for tool in ("semgrep", "zizmor"):
            self.write_sarif(tool, [])
        scripts = self.root / "scripts"
        scripts.mkdir()
        shutil.copyfile(ROOT / "scripts/sonar-scan.sh", scripts / "sonar-scan.sh")
        stub = self.root / "curl"
        stub.write_text("#!/bin/sh\nexit 86\n")
        stub.chmod(0o700)

    def write_sarif(self, tool, findings):
        name = "Semgrep OSS" if tool == "semgrep" else tool
        run = {"tool": {"driver": {"name": name}}, "results": findings,
               "invocations": [{"executionSuccessful": True}]}
        (self.reports / f"{tool}.sarif").write_text(json.dumps({"version": "2.1.0", "runs": [run]}))

    def scan(self):
        return subprocess.run(
            ["bash", "scripts/sonar-scan.sh"], cwd=self.root, capture_output=True,
            text=True, timeout=5, check=False,
            env={"PATH": f"{self.root}:{os.environ['PATH']}",
                 "SONAR_HOST_URL": "https://sonar.invalid", "SONAR_TOKEN": "fixture"},
        )

    def test_findings_block_before_contacting_the_scanner(self):
        self.assertEqual(self.scan().returncode, 86)
        for tool in ("semgrep", "zizmor"):
            with self.subTest(tool=tool):
                self.write_sarif(tool, [{"ruleId": "example", "message": {"text": "private excerpt"}}])
                result = self.scan()
                self.assertEqual(result.returncode, 1)
                self.assertIn(f"{tool}.sarif", result.stderr)
                self.assertNotIn("private excerpt", result.stderr)
                self.write_sarif(tool, [])

    def test_incomplete_or_wrong_reports_cannot_pass_as_a_clean_run(self):
        clean = json.loads((self.reports / "semgrep.sarif").read_text())
        run = clean["runs"][0]
        failed = dict(run, invocations=[{"executionSuccessful": False}])
        error = dict(run, invocations=[{"executionSuccessful": True,
                                       "toolExecutionNotifications": [{"level": "error"}]}])
        for runs in ([], [run, failed], [error], [dict(run, invocations=[])],
                     [dict(run, tool={"driver": {"name": "zizmor"}})]):
            with self.subTest(runs=runs):
                (self.reports / "semgrep.sarif").write_text(json.dumps(dict(clean, runs=runs)))
                self.assertEqual(self.scan().returncode, 1)

"""Offline checks for the CI report and runtime image contracts."""

import json
import os
import re
import shutil
import subprocess
import sys
import tempfile
import unittest
from pathlib import Path


ROOT = Path(__file__).resolve().parents[1]


def ci_jobs():
    workflow = (ROOT / ".github/workflows/ci.yml").read_text()
    return dict(re.findall(r"^  ([\w-]+):\n((?:    .*\n|\n)+)", workflow, re.M))


class WorkflowReferences(unittest.TestCase):
    def test_build_and_dependency_checks_load_no_actions_from_the_workspace(self):
        jobs = ci_jobs()
        for job in ("container", "dependency-security"):
            with self.subTest(job=job):
                references = re.findall(r"^ +(?:- )?uses: +([^\s#]+)", jobs[job], re.M)
                self.assertTrue(references)
                for reference in references:
                    self.assertRegex(reference.strip("'\""), r"^(?:\$/|[\w.-]+/[\w./-]+@[0-9a-f]{40}$)")


class CoverageContract(unittest.TestCase):
    def test_sonar_classifies_coverage_helpers_as_test_sources(self):
        config = (ROOT / "sonar-project.properties").read_text()
        for key in ("sonar.test.inclusions", "sonar.exclusions"):
            patterns = next(line.split("=", 1)[1].split(",") for line in config.splitlines()
                            if line.startswith(key + "="))
            for helper in ("src/test_support.rs", "src/test_support/**",
                           "src/reporting/test_files.rs", "crates/**/test_support.rs"):
                with self.subTest(key=key, helper=helper):
                    self.assertIn(helper, patterns)

    def test_local_ci_uses_the_same_coverage_gate(self):
        local = (ROOT / "scripts/local-ci.sh").read_text()
        self.assertIn("./scripts/sonar-reports.sh --rust-ci", local.splitlines())
        self.assertNotIn("--fail-under-", local)

    def test_workspace_coverage_selection_and_thresholds(self):
        # Exercise the actual CLI, replacing only Cargo and the disposable DB.
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            scripts = root / "scripts"
            scripts.mkdir()
            for name in ("sonar-reports.sh", "sonar-lcov-normalize.py", "sonar-test-report.py"):
                shutil.copy(ROOT / "scripts" / name, scripts)
            packages = ["mcp-ozon", "one", "two"]
            (root / "Cargo.toml").write_text('[workspace]\nmembers = [".", "crates/one", "crates/two"]\n')
            (root / "metadata").write_text(json.dumps({
                "packages": [{"name": name, "id": name} for name in packages],
                "workspace_members": packages,
            }))
            fixture = scripts / "with-position-test-db.sh"
            fixture.write_text('#!/bin/sh\nexec "$@"\n')
            fixture.chmod(0o700)
            cargo = root / "cargo"
            cargo.write_text(r"""#!/bin/sh
set -eu
case "$1 $2" in
  'metadata '*) cat metadata ;;
  'llvm-cov --version') exit 0 ;;
  'llvm-cov report') printf '%s\n' "$@" > "report-$$" ;;
  'llvm-cov '*) printf '%s\n' "$@" > measurement
    while [ "$1" != --output-path ]; do shift; done
    for path in src crates/one/src crates/two/src; do
      printf 'SF:%s/lib.rs\nDA:1,1\nend_of_record\n' "$path"
    done > "$2"
    printf 'test fixture ... ok\ntest result: ok. 1 passed; 0 failed; 0 ignored;\n' ;;
  *) exit 64 ;;
esac
""")
            cargo.chmod(0o700)
            run = subprocess.run([scripts / "sonar-reports.sh", "--rust-ci"], cwd=root,
                                 env=dict(os.environ, PATH=f"{root}:{os.environ['PATH']}"),
                                 capture_output=True, text=True, timeout=10)
            self.assertEqual(run.returncode, 0, run.stderr)
            measurement = (root / "measurement").read_text().splitlines()
            self.assertIn("--workspace", measurement)
            reports = [file.read_text().splitlines() for file in root.glob("report-*")]
            self.assertTrue(reports)
            selections = []
            for args in reports:
                self.assertEqual(args[args.index("--fail-under-lines") + 1], "95.8")
                self.assertEqual(args[args.index("--fail-under-functions") + 1], "95.5")
                selections.append({args[i+1] for i, flag in enumerate(args) if flag == "--package"})
            self.assertIn(set(packages), selections)
            for package in packages:
                self.assertIn({package}, selections)
            for args in [measurement, *reports]:
                ignore = args[args.index("--ignore-filename-regex") + 1]
                for helper in ("src/test_support.rs", "src/test_support/http2.rs",
                               "crates/one/src/test_files.rs", "src/reporting/test_files.rs"):
                    self.assertRegex(helper, ignore)
                self.assertNotRegex("crates/one/src/test_filesystem.rs", ignore)


def analysis_report(tool, *, results=None, **invocation):
    return json.dumps({"version": "2.1.0", "runs": [{
        "tool": {"driver": {"name": tool}},
        "invocations": [{"executionSuccessful": True, **invocation}],
        "results": [] if results is None else results,
    }]})


class AnalysisGate(unittest.TestCase):
    def test_zizmor_gate_rejects_late_findings_and_failed_configuration(self):
        clean = json.loads(analysis_report("zizmor"))
        with tempfile.TemporaryDirectory() as tmp:
            path = Path(tmp) / "zizmor.sarif"
            for name, run, expected in [
                ("two clean runs", analysis_report("zizmor"), 0),
                ("finding", analysis_report("zizmor", results=[{"level": "warning"}]), 1),
                ("configuration", analysis_report("zizmor", toolConfigurationNotifications=[
                    {"level": "error", "message": {"text": "invalid configuration"}}]), 1),
                ("aborted", analysis_report("zizmor", executionSuccessful=False), 1),
            ]:
                with self.subTest(case=name):
                    data = {**clean, "runs": clean["runs"] + json.loads(run)["runs"]}
                    path.write_text(json.dumps(data))
                    result = subprocess.run(
                        [sys.executable, "-B", ROOT / "scripts/check-sarif.py", "zizmor", path],
                        capture_output=True, text=True, timeout=5)
                    self.assertEqual(result.returncode, expected, result.stderr)
        reports = (ROOT / "scripts/sonar-reports.sh").read_text()
        self.assertIn('scripts/check-sarif.py zizmor "$zizmor_report"', reports.split(
            'mv "$zizmor_report_tmp" "$zizmor_report"')[1])
        jobs = ci_jobs()
        for job, artifact in [("analysis", "sonar-analysis"), ("scan", "sonar-semgrep")]:
            with self.subTest(job=job):
                upload = jobs[job].split("actions/upload-artifact@")[0].split("- name:")[-1]
                self.assertIn("if: ${{ !cancelled() }}", upload)
                self.assertIn(f"name: {artifact}", jobs[job])
                self.assertNotIn("continue-on-error:", jobs[job])
                self.assertIn(f"- {job}\n", jobs["readiness"])


class SemgrepReport(unittest.TestCase):
    def test_quality_gate_imports_the_digest_pinned_job_report(self):
        jobs = ci_jobs()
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
            script = "scripts/sonar-semgrep.sh"
            (root / "scripts").mkdir()
            for name in (script, "scripts/check-sarif.py"):
                shutil.copyfile(ROOT / name, root / name)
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
            diagnostic = [{"level": "error", "message": {"text": "fixture"}}]
            for status, content, expected in [
                (0, analysis_report("Semgrep OSS"), 0),
                (23, "incomplete", 23),
                (0, "", 1),
                (0, analysis_report("Semgrep", results=diagnostic), 1),
                (0, analysis_report("Semgrep", toolExecutionNotifications=diagnostic), 1),
                (0, analysis_report("Semgrep", toolConfigurationNotifications=diagnostic), 1),
                (0, analysis_report("Semgrep", executionSuccessful=False), 1),
                (0, analysis_report("zizmor"), 1),
                (0, "{}", 1),
            ]:
                with self.subTest(status=status, content=content):
                    env = dict(os.environ, PATH=f"{root}:{os.environ['PATH']}",
                               STATUS=str(status), REPORT=content)
                    run = subprocess.run(["sh", script], cwd=root, env=env, check=False,
                                         capture_output=True, text=True, timeout=10)
                    args = (root / "arguments").read_text().splitlines()
                    self.assertIn("--sarif", args)
                    self.assertEqual([args[i + 1] for i, arg in enumerate(args) if arg == "--config"],
                                     ["p/rust", "p/python", "p/dockerfile", "p/secrets"])
                    self.assertEqual(run.returncode, expected, run.stderr)
                    if status == 0 and content:
                        # Keep completed reports available for diagnosis on a failed gate.
                        self.assertEqual(report.read_text(), content)
                    else:
                        self.assertFalse(report.exists())
                    self.assertFalse(report.with_suffix(".sarif.tmp").exists())


class RuntimeImages(unittest.TestCase):
    def test_all_release_images_are_verified_and_scanned_at_the_tested_revision(self):
        job = ci_jobs()["container"]
        release = (ROOT / ".github/workflows/release.yml").read_text()
        suffixes = {"server": "", "ozon-egress": "-egress"}
        expected = {
            "mcp-ozon" + suffixes.get(key, f"-{key}") + ":ci": dockerfile
            for key, dockerfile in re.findall(
                r"^          - id: ([\w-]+)\n +context: [^\n]+\n +dockerfile: (\S+)", release, re.M
            )
        }
        self.assertIn("mcp-ozon-position-db:ci", expected)
        self.assertIn("POSITION_SCHEMA_TEST_IMAGE: mcp-ozon-position-db:ci", job)
        script = "./scripts/ci-images.sh"
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            for name in ("docker", "trivy"):
                stub = root / name
                stub.write_text("""#!/bin/sh
echo "${0##*/} $*" >> "$CALLS"
if [ "$1 $2" = "image inspect" ]; then echo "$REVISION"; fi
exit "$STATUS"
""")
                stub.chmod(0o700)
            calls = root / "calls"
            revision = "3" * 40
            for mode in ("build", "revision", "scan"):
                self.assertIn(f"run: {script} {mode}\n", job)
                cases = [(0, revision), (7, revision)]
                if mode == "revision":
                    cases.append((0, "4" * 40))
                for status, actual in cases:
                    calls.write_text("")
                    env = dict(os.environ, PATH=f"{root}:{os.environ['PATH']}", CALLS=str(calls),
                               RELEASE_SHA=revision, REVISION=actual, STATUS=str(status))
                    run = subprocess.run([script, mode], cwd=ROOT, env=env, timeout=10,
                                         capture_output=True, text=True, check=False)
                    commands = calls.read_text().splitlines()
                    if status or actual != revision:
                        self.assertNotEqual(run.returncode, 0)
                        self.assertEqual(len(commands), 1)
                        continue
                    self.assertEqual(run.returncode, 0, run.stderr)
                    if mode == "build":
                        self.assertCountEqual(commands, [
                            f"docker build --pull --build-arg MCP_RELEASE_GIT_SHA={revision} "
                            f"--tag {image} --file {dockerfile} ."
                            for image, dockerfile in expected.items() if image != "mcp-ozon-position-db:ci"
                        ])
                    elif mode == "revision":
                        self.assertCountEqual(commands, [
                            'docker image inspect --format {{index .Config.Labels '
                            '"org.opencontainers.image.revision"}} ' + image for image in expected
                        ])
                    else:
                        self.assertCountEqual(commands, [
                            "trivy image --scanners vuln,secret --severity HIGH,CRITICAL "
                            "--exit-code 1 " + image for image in expected
                        ])

    def test_each_rust_runtime_requires_an_accessible_ca_bundle(self):
        job = ci_jobs()["container"]
        self.assertIn("run: ./scripts/ci-images.sh binaries", job)
        smoke = (ROOT / "scripts/ci-images.sh").read_text()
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
                        ["bash", "-euo", "pipefail", "-c", docker + smoke, "ci-images.sh", "binaries"],
                        cwd=root,
                        env=dict(os.environ, EMPTY_IMAGE=empty), timeout=10,
                        check=False, capture_output=True, text=True,
                    )
                    self.assertEqual(run.returncode == 0, not empty, run.stderr)


if __name__ == "__main__":
    unittest.main()

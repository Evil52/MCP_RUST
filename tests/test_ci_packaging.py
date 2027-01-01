"""Offline checks for the CI report and runtime image contracts."""

import hashlib
import json
import os
import re
import shutil
import subprocess
import tempfile
import unittest
from pathlib import Path


ROOT = Path(__file__).resolve().parents[1]


def ci_jobs(name="ci"):
    workflow = (ROOT / f".github/workflows/{name}.yml").read_text()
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


class ClientRelease(unittest.TestCase):
    def test_only_manual_release_cd_can_publish_the_combined_draft(self):
        workflows = ROOT / ".github/workflows"
        publishers = [path.name for path in workflows.glob("*.yml")
                      if re.search(r"gh release (create|upload|edit) ", path.read_text())]
        self.assertEqual(publishers, ["release.yml"])
        client = (workflows / "client-binaries.yml").read_text()
        self.assertNotIn("contents: write", client)
        self.assertIn("name: mcp-ozon-client-bundle-", client)
        draft = ci_jobs("release")["publish-version"]
        self.assertIn("needs: release-evidence", draft)
        self.assertIn("github.repository == 'Evil52/MCP_RUST'", draft)
        self.assertIn("github.ref == 'refs/heads/master'", draft)
        self.assertIn("github.event_name == 'workflow_dispatch'", draft)
        self.assertIn("inputs.deploy_to == 'none'", draft)
        self.assertIn("inputs.release_tag != ''", draft)
        self.assertIn("name: mcp-ozon-client-bundle-${{ github.sha }}", draft)
        self.assertIn("run-id: ${{ steps.clients.outputs.run_id }}", draft)
        self.assertIn("run: ./scripts/resolve-client-build.sh", draft)
        self.assertIn("run: ./scripts/assemble-client-release.sh", draft)
        self.assertIn("gh release create --verify-tag --generate-notes --draft", draft)
        self.assertNotIn("--clobber", draft)

    def test_release_requires_a_successful_tag_build_in_this_repository(self):
        script = ROOT / "scripts/resolve-client-build.sh"
        repo = {"full_name": "Evil52/MCP_RUST"}
        good = dict(id=221, status="completed", conclusion="success",
                    path=".github/workflows/client-binaries.yml", event="push",
                    head_branch="v1.2.3", head_sha="a" * 40, repository=repo, head_repository=repo)
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            stub = root / "gh"
            stub.write_text('#!/bin/sh\necho "$RUNS"\n')
            stub.chmod(0o700)
            output = root / "output"
            for change in (None, {}, "second page", "duplicate", {"event": "workflow_dispatch"}, {"head_sha": "b" * 40},
                           {"path": ".github/workflows/ci.yml"}, {"status": "in_progress"},
                           {"head_branch": "v1.2.4"}, {"conclusion": "skipped"},
                           {"head_repository": {"full_name": "fork/MCP_RUST"}}):
                with self.subTest(change=change):
                    output.write_text("")
                    if isinstance(change, str):
                        previous = [] if change == "second page" else [dict(good, id=219)]
                        pages = [previous, [good]]
                    else:
                        pages = [[] if change is None else [dict(good, **change)]]
                    payload = " ".join(json.dumps({"workflow_runs": page}) for page in pages)
                    result = subprocess.run(
                        [script], cwd=root,
                        env={"PATH": f"{root}:{os.environ['PATH']}", "GITHUB_SHA": good["head_sha"],
                             "GITHUB_REPOSITORY": repo["full_name"], "RELEASE_TAG": "v1.2.3",
                             "GITHUB_OUTPUT": str(output), "RUNS": payload},
                        text=True, capture_output=True, timeout=5, check=False)
                    accepted = change in ({}, "second page")
                    self.assertEqual(result.returncode == 0, accepted, result.stderr)
                    self.assertEqual(output.read_text(), "run_id=221\n" if accepted else "")

    def test_only_the_complete_verified_client_set_enters_the_signed_release(self):
        script = ROOT / "scripts/assemble-client-release.sh"
        archives = ["mcp-ozon-linux-x86_64.tar.gz", "mcp-ozon-macos-arm64.tar.gz",
                    "mcp-ozon-macos-x86_64.tar.gz", "mcp-ozon-setup-windows-x86_64.exe",
                    "mcp-ozon-windows-x86_64.zip"]
        for case in ("complete", "missing", "extra", "modified", "empty", "no-checksums"):
            with self.subTest(case=case), tempfile.TemporaryDirectory() as tmp:
                root = Path(tmp)
                clients = root / "target/clients"
                draft = root / "target/version-release"
                for folder in (clients, draft):
                    folder.mkdir(parents=True)
                for name in ("customer-release.json", "mcp-customer.zip"):
                    (draft / name).write_bytes(b"fixture")
                names = [*archives]
                if case == "missing":
                    names.pop()
                if case == "extra":
                    names.append("mcp-ozon-wrong.zip")
                rows = []
                for name in names:
                    data = b"" if case == "empty" else name.encode()
                    (clients / name).write_bytes(data)
                    rows.append(f"{hashlib.sha256(data).hexdigest()}  {name}\n")
                if case != "no-checksums":
                    (clients / "SHA256SUMS.txt").write_text("".join(rows))
                if case == "modified":
                    (clients / names[0]).write_bytes(b"modified")
                result = subprocess.run(
                    [script], cwd=root,
                    capture_output=True, text=True, timeout=5, check=False)
                self.assertEqual(result.returncode == 0, case == "complete", result.stderr)
                if case == "complete":
                    checksums = (draft / "SHA256SUMS").read_text()
                    for name in [*archives, "SHA256SUMS.txt", "customer-release.json", "mcp-customer.zip"]:
                        checksum = hashlib.sha256((draft / name).read_bytes()).hexdigest()
                        self.assertIn(f"{checksum}  {name}\n", checksums)
                else:
                    self.assertFalse((draft / "SHA256SUMS").exists())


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

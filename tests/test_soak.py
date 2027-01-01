"""Run the soak gate against local process doubles, without a Docker daemon."""

import json
import os
from pathlib import Path
import subprocess
import tempfile
import unittest


SOAK = Path(__file__).parent / "load" / "soak.sh"


class SoakTest(unittest.TestCase):
    def exercise(self, *, sample="101\n9", docker_exit=0, latency=100, seconds=1):
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            # Peak RSS and descriptor counts occur in different batches.
            docker = root / "docker"
            docker.write_text("""#!/bin/sh
set -eu
[ "$1 $2" = "exec mcp-ozon-ci" ]
if [ ! -f baseline ]; then
    touch baseline
    printf '100\\n8\\n'
elif [ ! -f first ]; then
    touch first
    printf '%s\\n' "$SAMPLE"
    exit "$DOCKER_EXIT"
elif [ ! -f second ]; then
    touch second
    printf '110\\n40\\n'
else
    printf '100\\n8\\n'
fi
""")
            docker.chmod(0o700)
            smoke = root / "python3"
            smoke.write_text("""#!/bin/sh
set -eu
[ "$*" = "scripts/mcp-session-load-smoke.py --clients 8 --mode local --calls 100" ]
printf '%s\\n' "$BATCH"
""")
            smoke.chmod(0o700)
            batch = {
                "outcomes": {"successful": 8},
                "requests": {"http_503": 0},
                "sessions": {"delete_acknowledged": 8},
                "latency_ms": {"p95": latency},
            }
            return subprocess.run(
                ["bash", str(SOAK.resolve())], cwd=root, capture_output=True,
                text=True, timeout=10, check=False,
                env={
                    "PATH": f"{tmp}{os.pathsep}{os.environ['PATH']}",
                    "MCP_SOAK_SECONDS": str(seconds),
                    "DOCKER_EXIT": str(docker_exit),
                    "SAMPLE": sample,
                    "BATCH": json.dumps(batch),
                },
            )

    def test_exact_limits_pass_and_keep_independent_peaks(self):
        result = self.exercise(sample="65636\n9", seconds=2)
        self.assertEqual(result.returncode, 0, result.stderr)
        self.assertIn("rss_start_kib=100 rss_peak_kib=65636", result.stdout)
        self.assertIn("fd_start=8 fd_peak=40", result.stdout)

    def test_growth_over_either_budget_fails(self):
        for sample in ("65637\n8", "100\n41"):
            with self.subTest(sample=sample):
                result = self.exercise(sample=sample)
                self.assertNotEqual(result.returncode, 0)
                self.assertIn("Resource budget exceeded", result.stderr)

    def test_failed_probe_cannot_pass_even_with_valid_output(self):
        result = self.exercise(docker_exit=1)
        self.assertNotEqual(result.returncode, 0)
        self.assertIn("Resource probe failed", result.stderr)

    def test_malformed_samples_fail(self):
        for sample in ("100", "100\n0", "100\n8\n9", "100\ninvalid", "9" * 24 + "\n8"):
            with self.subTest(sample=sample):
                result = self.exercise(sample=sample)
                self.assertNotEqual(result.returncode, 0)
                self.assertIn("Invalid resource sample", result.stderr)

    def test_missing_or_excessive_latency_fails(self):
        for latency in (None, -1, 101):
            with self.subTest(latency=latency):
                result = self.exercise(latency=latency)
                self.assertNotEqual(result.returncode, 0)
                self.assertIn("Local load batch failed", result.stderr)

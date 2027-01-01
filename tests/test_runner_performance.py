"""Exercise the runner policy on a fake sysfs tree, never the developer's CPU."""
import os
import select
import signal
import subprocess
import sys
import tempfile
import unittest
from pathlib import Path
from unittest.mock import patch

from scripts import runner_performance as runner


class RunnerPolicyTest(unittest.TestCase):
    def setUp(self):
        temp = tempfile.TemporaryDirectory()
        self.addCleanup(temp.cleanup)
        self.root = Path(temp.name)

    def policy(self, index, mode="powersave", available="performance powersave"):
        directory = self.root / f"policy{index}"
        directory.mkdir()
        (directory / "scaling_available_governors").write_text(available)
        control = directory / "scaling_governor"
        control.write_text(mode + "\n")
        return control

    @staticmethod
    def write(control, setting):
        control.write_text(setting + "\n")

    def test_virtual_machine_without_frequency_driver(self):
        with patch.object(runner, "set_governor") as write:
            with runner.performance(self.root):
                write.assert_not_called()
            write.assert_not_called()

    def test_change_only_dynamic_policies_and_restore_on_test_failure(self):
        active = self.policy(0)
        fixed = self.policy(1, "performance")
        with patch.object(runner, "set_governor", side_effect=self.write) as write:
            with self.assertRaisesRegex(RuntimeError, "test failed"):
                with runner.performance(self.root):
                    self.assertEqual(active.read_text().strip(), "performance")
                    self.assertEqual(fixed.read_text().strip(), "performance")
                    raise RuntimeError("test failed")
            self.assertEqual(write.call_count, 2)
        self.assertEqual(active.read_text().strip(), "powersave")

    def test_no_partial_mutation_when_a_policy_is_unsupported(self):
        self.policy(0)
        self.policy(1, available="powersave schedutil")
        with patch.object(runner, "set_governor") as write:
            with self.assertRaisesRegex(RuntimeError, "policy1"):
                with runner.performance(self.root):
                    self.fail("unsupported runner must not start the test")
            write.assert_not_called()

    def test_failed_write_restores_previous_policies(self):
        first = self.policy(0)
        second = self.policy(1)

        def limited_write(control, setting):
            if control == second:
                raise PermissionError("locked")
            self.write(control, setting)

        with patch.object(runner, "set_governor", side_effect=limited_write):
            with self.assertRaises(PermissionError):
                with runner.performance(self.root):
                    self.fail("incomplete setup")
        self.assertEqual(first.read_text().strip(), "powersave")

    def test_verify_readback(self):
        self.policy(0)
        with patch.object(runner, "set_governor"):
            with self.assertRaisesRegex(RuntimeError, "readback"):
                with runner.performance(self.root):
                    self.fail("the governor was not set")

    def test_write_that_changed_governor_before_failing_is_rolled_back(self):
        active = self.policy(0)

        def partial_write(control, setting):
            self.write(control, setting)
            if setting == "performance":
                raise OSError("write failed after applying policy")

        with patch.object(runner, "set_governor", side_effect=partial_write):
            with self.assertRaisesRegex(OSError, "write failed"):
                with runner.performance(self.root):
                    self.fail("incomplete setup")
        self.assertEqual(active.read_text().strip(), "powersave")

    def test_sigterm_stops_child_before_restoring_policy(self):
        active = self.policy(0)
        # Isolate the CLI's sysfs root and put only a local tee stub on PATH.
        sudo = self.root / "sudo"
        sudo.write_text('#!/bin/sh\n[ "$3" = "$CONTROL" ] || exit 1\n'
                        'IFS= read -r setting && echo "$setting" > "$CONTROL"\n')
        sudo.chmod(0o700)
        wrapper = """
import runpy, sys
from pathlib import Path
main = runpy.run_path(sys.argv[1])['main']
sys.exit(main(sys.argv[2:], Path.cwd()))
"""
        child = """
import os, signal, sys
from pathlib import Path
def stopped(signum, frame):
    Path('stopped').write_text(Path(os.environ['CONTROL']).read_text())
    sys.exit(0)
signal.signal(signal.SIGTERM, stopped)
print(os.getpid(), flush=True)
sys.stdin.read()
"""
        with subprocess.Popen(
            [sys.executable, "-B", "-c", wrapper, runner.__file__, sys.executable, "-c", child],
            cwd=self.root, env={"CONTROL": str(active.resolve()), "PATH": str(self.root)},
            stdin=subprocess.PIPE, stdout=subprocess.PIPE,
        ) as process:
            try:
                self.assertTrue(select.select([process.stdout], [], [], 5)[0], "child not ready")
                pid = int(process.stdout.readline())
                self.assertEqual(active.read_text().strip(), "performance")
                process.send_signal(signal.SIGTERM)
                process.wait(timeout=5)
                self.assertEqual(active.read_text().strip(), "powersave")
                self.assertEqual((self.root / "stopped").read_text().strip(), "performance")
                with self.assertRaises(ProcessLookupError):
                    os.kill(pid, 0)
                self.assertEqual(process.returncode, 128 + signal.SIGTERM)
            finally:
                process.stdin.close()
                if process.poll() is None:
                    process.kill()

"""Exercise the runner policy on a fake sysfs tree, never the developer's CPU."""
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

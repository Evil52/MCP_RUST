"""The ordinary workspace test run must include the collector harnesses."""
from pathlib import Path
import tomllib
import unittest


class CollectorTargets(unittest.TestCase):
    def test_collector_unit_suites_are_enabled(self):
        manifest = tomllib.loads((Path(__file__).resolve().parents[1] / "Cargo.toml").read_text())
        targets = {target["name"]: target for target in manifest["bin"]}
        for name in ("finance-collector", "report-collector"):
            with self.subTest(name=name):
                self.assertTrue(targets[name].get("test", True))

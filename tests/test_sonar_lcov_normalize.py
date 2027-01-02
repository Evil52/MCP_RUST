import importlib.util
from pathlib import Path
import subprocess
import sys
import tempfile
import unittest


spec = importlib.util.spec_from_file_location(
    "sonar_lcov_normalize",
    Path(__file__).resolve().parents[1] / "scripts/sonar-lcov-normalize.py",
)
lcov = importlib.util.module_from_spec(spec)
spec.loader.exec_module(lcov)


class SonarLcovNormalizeTests(unittest.TestCase):
    def test_omitted_or_undercovered_member_cannot_hide_behind_core(self):
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            (root / "Cargo.toml").write_text('[workspace]\nmembers = [".", "crates/a", "crates/b"]\n')
            report, output = root / "raw", root / "merged"
            covered = "DA:1,1\nend_of_record\n"
            base = "SF:src/lib.rs\n" + covered + "SF:crates/a/src/lib.rs\n" + covered
            for name, extra, expected in [
                ("omitted", "", 1),
                ("outside source", "SF:crates/b/tests/fixture.rs\n" + covered, 1),
                ("empty", "SF:crates/b/src/lib.rs\nend_of_record\n", 1),
                ("one uncovered line", "SF:crates/b/src/lib.rs\nDA:1,0\nend_of_record\n", 1),
                ("both covered", "SF:crates/b/src/lib.rs\n" + covered, 0),
            ]:
                with self.subTest(case=name):
                    report.write_text(base + extra)
                    result = subprocess.run([sys.executable, "-B", spec.origin, report, root, output],
                                            capture_output=True, text=True, timeout=5)
                    self.assertEqual(result.returncode, expected, result.stderr)
                    if expected:
                        self.assertIn("crates/b/src/", result.stderr)
                        self.assertFalse(output.exists())
                    else:
                        self.assertIn("SF:crates/b/src/lib.rs", output.read_text())

    def test_merges_test_path_spelling_into_the_binary_record(self):
        with tempfile.TemporaryDirectory() as root:
            root = Path(root).resolve()
            report = (
                f"SF:{root}/src/bin/tool/args.rs\nFN:1,f\nFNDA:0,f\n"
                "DA:1,0\nDA:2,0\nBRDA:2,0,0,-\nBRDA:2,0,1,0\nend_of_record\n"
                f"SF:{root}/tests/../src/bin/tool/args.rs\n"
                "DA:1,3\nDA:3,1\nBRDA:2,0,0,2\nend_of_record\n"
            )
            rendered = lcov.render(lcov.merge(report, root))
        self.assertEqual(rendered, (
            "SF:src/bin/tool/args.rs\n"
            "BRDA:2,0,0,2\nBRDA:2,0,1,0\nBRF:2\nBRH:1\n"
            "DA:1,3\nDA:2,0\nDA:3,1\nLF:3\nLH:2\n"
            "end_of_record\n"
        ))

    def test_drops_records_outside_the_project_and_build_outputs(self):
        with tempfile.TemporaryDirectory() as root:
            root = Path(root).resolve()
            report = (
                "SF:/rustc/abc/library/core/src/option.rs\nDA:1,1\nend_of_record\n"
                f"SF:{root}/target/debug/build/out.rs\nDA:1,1\nend_of_record\n"
                f"SF:{root}/../outside.rs\nDA:1,1\nend_of_record\n"
                "SF:src/lib.rs\nDA:4,1\nend_of_record\n"
            )
            merged = lcov.merge(report, root)
        self.assertEqual(list(merged), ["src/lib.rs"])

    def test_ignores_data_after_a_dropped_record(self):
        with tempfile.TemporaryDirectory() as root:
            report = "SF:/elsewhere/x.rs\nDA:1,1\nBRDA:1,0,0,1\nend_of_record\n"
            self.assertEqual(lcov.merge(report, Path(root)), {})


class WorkspaceCoverageTests(unittest.TestCase):
    def normalize(self, extra):
        with tempfile.TemporaryDirectory() as temp:
            root = Path(temp)
            (root / "Cargo.toml").write_text(
                '[workspace]\nmembers = [".", "crates/a", "crates/b"]\n')
            raw = root / "input.lcov"
            raw.write_text(
                "SF:src/lib.rs\nDA:1,1\nend_of_record\n"
                "SF:crates/a/src/lib.rs\nDA:1,1\nend_of_record\n"
                "SF:crates/b/tests/external.rs\nDA:1,1\nend_of_record\n"
                "SF:crates/b2/src/lib.rs\nDA:1,1\nend_of_record\n" + extra)
            return subprocess.run(
                [sys.executable, lcov.__file__, raw, root, root / "output.lcov"],
                capture_output=True, text=True, timeout=5, check=False)

    def test_missing_crate_blocks_even_with_tests_and_similarly_named_paths(self):
        outcome = self.normalize("")
        self.assertEqual(outcome.returncode, 1)
        self.assertIn("crates/b/src/", outcome.stderr)

    def test_each_crate_must_meet_95_8_percent_after_merging_aliases(self):
        record = ("SF:crates/b/src/lib.rs\n"
                  + "".join(f"DA:{line},{int(line <= 478)}\n" for line in range(1, 501))
                  + "end_of_record\n")
        below = self.normalize(record)
        self.assertEqual(below.returncode, 1)
        self.assertIn("478/500", below.stderr)
        exact = self.normalize(record + "SF:tests/../crates/b/src/lib.rs\nDA:479,1\nend_of_record\n")
        self.assertEqual(exact.returncode, 0, exact.stderr)
        self.assertIn("479/500", exact.stdout)


if __name__ == "__main__":
    unittest.main()

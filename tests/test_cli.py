"""Tests for synthetic demo fixtures and CLI commands (demo, validate, compare)."""

from __future__ import annotations

import io
import tempfile
import unittest
from contextlib import redirect_stderr, redirect_stdout
from pathlib import Path

from transit_monitor.cli import main
from transit_monitor.fixtures import build_demo_fixtures


class TestCliCommands(unittest.TestCase):
    def test_demo_command_runs_all_four_scenarios_cleanly(self) -> None:
        out = io.StringIO()
        err = io.StringIO()
        with redirect_stdout(out), redirect_stderr(err):
            code = main(["demo", "--as-of", "2026-12-11"])
        self.assertEqual(code, 0, msg=err.getvalue())
        text = out.getvalue()
        self.assertIn("SYNTHETIC", text.upper())
        self.assertIn("Baseline", text)
        self.assertIn("Repackaged", text)
        self.assertIn("unchanged", text.lower())
        self.assertIn("Meaningful change", text)
        self.assertIn("scheduled trips", text.lower())
        self.assertIn("Rejected", text)
        self.assertIn("preserved", text.lower())

    def test_validate_command_valid_and_invalid_zips(self) -> None:
        fixtures = build_demo_fixtures()
        with tempfile.TemporaryDirectory() as tmpdir:
            good_path = Path(tmpdir) / "good.zip"
            bad_path = Path(tmpdir) / "bad.zip"
            good_path.write_bytes(fixtures["baseline"])
            bad_path.write_bytes(fixtures["malformed"])

            out = io.StringIO()
            with redirect_stdout(out):
                code = main(["validate", str(good_path), "--as-of", "2026-12-11"])
            self.assertEqual(code, 0)
            self.assertIn("VALID", out.getvalue())

            out_warn = io.StringIO()
            with redirect_stdout(out_warn):
                code_warn = main(["validate", str(good_path), "--as-of", "2028-01-01"])
            self.assertEqual(code_warn, 0)
            self.assertIn("no upcoming service", out_warn.getvalue().lower())

            err = io.StringIO()
            with redirect_stderr(err):
                code_bad = main(["validate", str(bad_path), "--as-of", "2026-12-11"])
            self.assertNotEqual(code_bad, 0)
            self.assertIn("INVALID", err.getvalue())

    def test_compare_command_unchanged_and_changed(self) -> None:
        fixtures = build_demo_fixtures()
        with tempfile.TemporaryDirectory() as tmpdir:
            base_path = Path(tmpdir) / "base.zip"
            repack_path = Path(tmpdir) / "repack.zip"
            changed_path = Path(tmpdir) / "changed.zip"
            base_path.write_bytes(fixtures["baseline"])
            repack_path.write_bytes(fixtures["repackaged"])
            changed_path.write_bytes(fixtures["changed"])

            out_same = io.StringIO()
            with redirect_stdout(out_same):
                code_same = main(["compare", str(base_path), str(repack_path), "--as-of", "2026-12-11"])
            self.assertEqual(code_same, 0)
            self.assertIn("No meaningful changes", out_same.getvalue())

            out_diff = io.StringIO()
            with redirect_stdout(out_diff):
                code_diff = main(["compare", str(base_path), str(changed_path), "--as-of", "2026-12-11"])
            self.assertEqual(code_diff, 0)
            self.assertIn("Stops added", out_diff.getvalue())
            self.assertIn("scheduled trips", out_diff.getvalue().lower())


if __name__ == "__main__":
    unittest.main()

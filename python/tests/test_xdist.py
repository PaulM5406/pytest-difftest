"""Tests for pytest-xdist compatibility."""

from __future__ import annotations

from importlib.util import find_spec

import pytest

xdist = pytest.importorskip("xdist")


class TestXdistHelpers:
    """Tests for the _xdist helper module."""

    def test_is_xdist_worker(self, pytestconfig):
        """is_xdist_worker returns correct value based on context."""
        from pytest_difftest._xdist import is_xdist_worker

        result = is_xdist_worker(pytestconfig)
        expected = hasattr(pytestconfig, "workerinput")
        assert result is expected

    def test_is_xdist_controller(self, pytestconfig):
        """is_xdist_controller returns correct value based on context."""
        from pytest_difftest._xdist import is_xdist_controller

        result = is_xdist_controller(pytestconfig)
        # Controller has workercount but not workerinput
        expected = hasattr(pytestconfig, "workercount") and not hasattr(pytestconfig, "workerinput")
        assert result is expected


class TestXdistBaseline:
    """Tests for baseline mode with xdist."""

    def test_baseline_with_xdist_n2(self, sample_project):
        """Baseline mode should work with -n 2."""
        result = sample_project.runpytest_subprocess("--diff-baseline", "-n", "2", "-v")
        result.assert_outcomes(passed=2)

    def test_baseline_with_xdist_n4(self, sample_project):
        """Baseline mode should work with -n 4."""
        result = sample_project.runpytest_subprocess("--diff-baseline", "-n", "4", "-v")
        result.assert_outcomes(passed=2)

    def test_baseline_with_xdist_n1(self, sample_project):
        """Baseline mode should work with -n 1 (controller + 1 worker)."""
        result = sample_project.runpytest_subprocess("--diff-baseline", "-n", "1", "-v")
        result.assert_outcomes(passed=2)


class TestXdistDiff:
    """Tests for diff mode with xdist."""

    def test_diff_no_changes_with_xdist(self, baselined_project):
        """Diff mode should work with -n 2 after a baseline has been created."""
        result = baselined_project.runpytest_subprocess("--diff", "-n", "2", "-v")
        result.assert_outcomes()
        result.stderr.no_fnmatch_line("*Traceback*")

    def test_diff_detects_changes_with_xdist(self, baselined_project):
        """Keep only the affected test when its file contains other tests."""
        calc = baselined_project.path / "mylib" / "calculator.py"
        calc.write_text(calc.read_text().replace("a + b", "a + b + 0"))

        # Older supported xdist releases lack the worksteal scheduler.
        dist = "worksteal" if find_spec("xdist.scheduler.worksteal") else "load"
        result = baselined_project.runpytest_subprocess("--diff", "-n", "2", f"--dist={dist}", "-v")
        result.assert_outcomes(passed=1)
        result.stdout.fnmatch_lines(["*test_add*"])
        result.stderr.no_fnmatch_line("*Traceback*")

    def test_explicit_unrecorded_test_in_known_file(self, sample_project):
        path = "tests/test_calc.py"
        sample_project.runpytest_subprocess("--diff-baseline", f"{path}::test_add").assert_outcomes(
            passed=1
        )
        result = sample_project.runpytest_subprocess("--diff", "-n", "2", path, "-v")
        result.assert_outcomes(passed=1)
        result.stdout.fnmatch_lines(["*test_multiply*"])
        result.stderr.no_fnmatch_line("*Traceback*")


class TestXdistDbCoordination:
    """Tests for database coordination between controller and workers."""

    def test_db_created_once(self, sample_project):
        """Database should be created by controller, used by workers."""
        # Run baseline with xdist
        result = sample_project.runpytest_subprocess("--diff-baseline", "-n", "2", "-v")
        result.assert_outcomes(passed=2)

        # Check that DB exists
        db_path = sample_project.path / ".pytest_cache" / "pytest-difftest" / "pytest_difftest.db"
        assert db_path.exists()

        # Run again - should reuse same DB
        result2 = sample_project.runpytest_subprocess("--diff", "-n", "2", "-v")
        # Exit code 5 (NO_TESTS_COLLECTED) is expected when all tests deselected
        assert result2.ret in (0, 5)

    def test_incremental_baseline_with_xdist(self, baselined_project):
        """Incremental baseline should work with xdist."""
        # Modify a file
        lib_file = baselined_project.path / "lib.py"
        lib_file.write_text("def helper():\n    return 99  # incremental change\n")

        # Run incremental baseline with xdist
        result = baselined_project.runpytest_subprocess("--diff-baseline", "-n", "2", "-v")
        # Exit code 0 or 5 depending on whether affected tests exist
        assert result.ret in (0, 5)

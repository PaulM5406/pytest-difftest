"""Regression tests for the per-test coverage collector."""

import sys
from pathlib import Path
from runpy import run_path
from unittest.mock import Mock

import pytest

# Import the extension before pytester snapshots sys.modules. Reloading
# coverage.tracer inside each fixture loses its CTracer on Python 3.9.
from coverage import CoverageData

from pytest_difftest._config import relative_scope_paths
from pytest_difftest.plugin import _COLLECTOR_RESET_INTERVAL, PytestDiffPlugin


def _measure(pytester, root: Path, module: Path) -> CoverageData:
    config = pytester.parseconfig("--diff-baseline", f"--rootdir={root}")
    plugin = PytestDiffPlugin(config)
    plugin._init_coverage(config)
    plugin.cov.start()
    try:
        run_path(str(module))
    finally:
        plugin.cov.stop()
    return plugin.cov.get_data()


def test_coverage_only_measures_executed_project_files(pytester):
    executed = pytester.makepyfile(**{"package/nested/module.py": "x = 1"})
    pytester.makepyfile(unused="x = 2")

    data = _measure(pytester, pytester.path, executed)

    assert {Path(f) for f in data.measured_files()} == {executed.resolve()}


def test_coverage_matches_resolved_paths_under_an_alias(pytester, monkeypatch):
    module = pytester.makepyfile(**{"repo/pkg/nested/module.py": "x = 1"})
    alias = pytester.path / "alias"
    alias.symlink_to(pytester.path / "repo", target_is_directory=True)
    config = pytester.parseconfig("--diff-baseline", f"--rootdir={alias}")
    plugin = PytestDiffPlugin(config)
    plugin._init_coverage(config)
    monkeypatch.setitem(
        sys.modules, "sample_alias", Mock(__file__=str(alias / "pkg/nested/module.py"))
    )
    monkeypatch.setattr(plugin._cache_tracker, "start", lambda: False)
    plugin.pytest_collection_finish(pytest.Session.from_config(config))
    test = alias / "test_example.py"
    test.write_text("def test_value(): pass")
    plugin.pytest_runtest_protocol(Mock(path=test), None)
    try:
        run_path(str(module))
    finally:
        plugin.cov.stop()
    plugin._record_test("test_example.py::test_value")
    assert [fp.filename for fp in plugin.test_execution_batch[0][1]] == ["pkg/nested/module.py"]
    assert not plugin._shared_blocks
    assert relative_scope_paths([str(module.parent.resolve())], str(alias)) == ["pkg/nested"]


def test_coverage_treats_brackets_in_root_as_literal(pytester):
    executed = pytester.makepyfile(**{"project[2]/module.py": "x = 1"})
    # A glob would silently select this sibling instead of the real checkout.
    pytester.makepyfile(**{"project2/sibling.py": "x = 2"})

    data = _measure(pytester, executed.parent, executed)

    assert data.lines(str(executed.resolve())) == [1]


def test_coverage_excludes_the_local_virtual_environment(pytester, monkeypatch):
    virtual_env = pytester.path / ".venv"
    monkeypatch.setattr("sys.prefix", str(virtual_env))
    dependency = pytester.makepyfile(**{".venv/lib/site-packages/dependency.py": "x = 1"})
    executed = pytester.makepyfile(module=f"import runpy\nrunpy.run_path({str(dependency)!r})")

    data = _measure(pytester, pytester.path, executed)

    assert {Path(f) for f in data.measured_files()} == {executed.resolve()}


def test_repeated_calls_stay_isolated_across_collector_resets(pytester):
    rules = pytester.makepyfile(rules="def left(): return 1\n\ndef right(): return 2")
    pairs = _COLLECTOR_RESET_INTERVAL + 1
    pytester.makepyfile(
        test_rules=f"""
            import pytest
            from rules import left, right

            @pytest.mark.parametrize("index", range({2 * pairs}))
            def test_rule(index):
                if index % 2:
                    assert right() == 2
                else:
                    assert left() == 1
        """
    )
    pytester.runpytest_subprocess("--diff-baseline", "--diff-batch-size=1000").assert_outcomes(
        passed=2 * pairs
    )
    rules.write_text(rules.read_text().replace("return 1", "return 100"))
    # Missing a repeated call loses a failure. Leaking a previous test's
    # lines also selects a passing case from the other half of the suite.
    pytester.runpytest_subprocess("--diff").assert_outcomes(failed=pairs, deselected=pairs)


def test_reset_releases_in_memory_databases(pytester, monkeypatch):
    module = pytester.makepyfile(example="x = 1")
    config = pytester.parseconfig("--diff-baseline")
    plugin = PytestDiffPlugin(config)
    plugin._init_coverage(config)
    plugin._tests_since_reset = _COLLECTOR_RESET_INTERVAL - 1
    for batch in ("full", "partial"):
        plugin.cov.start()
        try:
            run_path(str(module))
        finally:
            plugin.cov.stop()
        data = plugin.cov.get_data()
        close = Mock(wraps=getattr(data, "close", None))
        monkeypatch.setattr(data, "close", close, raising=False)
        assert plugin._take_coverage()[str(module.resolve())] == [1]
        if batch == "partial":
            plugin._reset_coverage()
        # Recent coverage.py versions also close the database inside erase().
        close.assert_called_with(force=True)

"""Regression tests for the per-test coverage collector."""

from pathlib import Path
from runpy import run_path

# Import the extension before pytester snapshots sys.modules. Reloading
# coverage.tracer inside each fixture loses its CTracer on Python 3.9.
from coverage import CoverageData

from pytest_difftest.plugin import PytestDiffPlugin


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

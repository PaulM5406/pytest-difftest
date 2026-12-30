"""A partial or failed baseline must never turn a failure into an empty selection."""

import json
import sqlite3

import pytest

from pytest_difftest import _core


def _db(project):
    return project.path / ".pytest_cache" / "pytest-difftest" / "pytest_difftest.db"


@pytest.mark.parametrize("option", ["--setup-only", "--setup-plan"])
def test_setup_modes_cannot_record_a_passing_test(pytester, option):
    pytester.makepyfile(test_behavior="def test_wrong(): assert False")
    result = pytester.runpytest_subprocess("--diff-baseline", option)
    assert result.ret == pytest.ExitCode.USAGE_ERROR
    result.stderr.fnmatch_lines(["*--diff-baseline requires test execution*"])
    assert not _db(pytester).exists()
    pytester.runpytest_subprocess("--diff").assert_outcomes(failed=1)


@pytest.mark.parametrize("workers", [(), ("-n", "2")])
@pytest.mark.parametrize("mode", [(), ("-x",), ("-k", "test_one")])
def test_failed_or_unfinished_baseline_invalidates_old_records(pytester, workers, mode):
    module = pytester.makepyfile(service="def value(): return 10")
    pytester.makepyfile(
        test_value="""
        from service import value
        def test_one(): assert value() == 10
        def test_two(): assert value() == 10
        def test_control(): pass
    """
    )
    pytester.runpytest_subprocess("--diff-baseline", *workers).assert_outcomes(passed=3)
    module.write_text("def value(): return 100")
    baseline = pytester.runpytest_subprocess("--diff-baseline", *workers, *mode)
    # xdist may report -x as an interrupted session. Such a snapshot forces
    # a full run, including the control test.
    interrupted = baseline.ret == pytest.ExitCode.INTERRUPTED
    assert baseline.ret == 1 or (workers and mode == ("-x",) and interrupted)
    pytester.runpytest_subprocess("--diff", *workers).assert_outcomes(
        failed=2, passed=int(interrupted)
    )


@pytest.mark.parametrize("phase", ["setup", "teardown"])
def test_fixture_errors_are_not_cached_as_success(pytester, phase):
    source = pytester.makepyfile(service="def check(): pass")
    before, after = ("check()", "pass") if phase == "setup" else ("pass", "check()")
    pytester.makepyfile(
        test_fixture=f"""
        import pytest
        from service import check

        @pytest.fixture
        def resource():
            {before}
            yield
            {after}

        def test_using_fixture(resource): pass
        def test_control(): pass
    """
    )
    pytester.runpytest_subprocess("--diff-baseline").assert_outcomes(passed=2)
    source.write_text("def check(): raise RuntimeError")
    assert pytester.runpytest_subprocess("--diff-baseline").ret == 1
    result = pytester.runpytest_subprocess("--diff")
    result.assert_outcomes(errors=1, passed=int(phase == "teardown"), deselected=1)


@pytest.mark.parametrize("flags", [("--no-summary",), ("-p", "no:terminal")])
def test_persistence_does_not_depend_on_terminal_output(sample_project, flags):
    assert sample_project.runpytest_subprocess("--diff-baseline", *flags).ret == 0
    with sqlite3.connect(_db(sample_project)) as db:
        assert db.execute("SELECT COUNT(*) FROM test_execution").fetchone()[0] == 2
    sample_project.runpytest_subprocess("--diff").assert_outcomes()


def test_collect_only_does_not_advance_the_snapshot(baselined_project):
    module = baselined_project.path / "mylib/calculator.py"
    module.write_text(module.read_text().replace("a + b", "a + b + 1"))
    baselined_project.runpytest_subprocess("--diff-baseline", "--collect-only")
    baselined_project.runpytest_subprocess("--diff").assert_outcomes(failed=1, deselected=1)


def test_partial_file_baseline_does_not_hide_siblings(sample_project):
    sample_project.runpytest_subprocess(
        "--diff-baseline", "tests/test_calc.py::test_add"
    ).assert_outcomes(passed=1)
    result = sample_project.runpytest_subprocess("--diff", "tests", "-v")
    result.assert_outcomes(passed=1, deselected=1)
    result.stdout.fnmatch_lines(["*test_multiply*PASSED*"])


def test_edited_test_module_is_selected_during_incremental_baseline(baselined_project):
    path = baselined_project.path / "tests/test_calc.py"
    path.write_text(path.read_text().replace("== 3", "== 12"))
    baselined_project.runpytest_subprocess("--diff-baseline").assert_outcomes(failed=1, passed=1)


@pytest.mark.parametrize("version", ["building", "legacy"])
def test_incompatible_or_interrupted_snapshot_runs_full_suite(baselined_project, version):
    with sqlite3.connect(_db(baselined_project)) as db:
        db.execute("UPDATE metadata SET data=? WHERE dataid='baseline_format'", (version,))
    baselined_project.runpytest_subprocess("--diff").assert_outcomes(passed=2)
    baselined_project.runpytest_subprocess("--diff-baseline").assert_outcomes(passed=2)
    baselined_project.runpytest_subprocess("--diff").assert_outcomes()


def test_local_expected_commit_and_remote_without_suffix(baselined_project):
    path = _db(baselined_project)
    with sqlite3.connect(path) as db:
        db.execute("UPDATE metadata SET data='expected' WHERE dataid='baseline_commit'")
    assert baselined_project.runpytest_subprocess("--diff", "--diff-expected-commit=wrong").ret == 1
    baselined_project.runpytest_subprocess(
        "--diff", "--diff-expected-commit=expected"
    ).assert_outcomes()
    target = baselined_project.path / "snapshot"
    remote = f"--diff-remote={target.as_uri()}"
    baselined_project.runpytest_subprocess(
        "--diff-baseline", "--diff-force", "--diff-upload", remote
    ).assert_outcomes(passed=2)
    assert target.is_file()
    assert (
        baselined_project.runpytest_subprocess("--diff", remote, "--diff-expected-commit=wrong").ret
        == 1
    )
    baselined_project.runpytest_subprocess("--diff", remote).assert_outcomes()


def test_missing_remote_and_upload_failure_propagate_exit_code(sample_project):
    target = sample_project.path / "invalid"
    remote = f"--diff-remote={target.as_uri()}"
    assert sample_project.runpytest_subprocess("--diff", remote).ret == 1
    target.mkdir()
    assert sample_project.runpytest_subprocess("--diff-baseline", "--diff-upload", remote).ret == 1


def test_ini_batch_size_used_when_cli_is_omitted(sample_project):
    sample_project.makeini("[pytest]\ndiff_batch_size = 1")
    result = sample_project.runpytest_subprocess("--diff-baseline", "--diff-v")
    result.stdout.fnmatch_lines(["*Saved 1 test executions*"] * 2)


def test_root_directory_names_do_not_change_source_coverage(tmp_path):
    root = tmp_path / "tests" / ".worktree"
    root.mkdir(parents=True)
    file = root / "service.py"
    file.write_text("def f(): return 1")
    result = _core.process_coverage_data(
        {str(file): [1]}, str(root), str(root / "test_app.py"), False, [str(root)]
    )
    assert [fp.filename for fp in result] == ["service.py"]
    assert _core.save_baseline(str(root / "local.db"), str(root), False, [str(root)], True) == 1


def test_incremental_xdist_uses_same_collection_as_serial(sample_project):
    sample_project.runpytest_subprocess("--diff-baseline", "-n2", "-k", "test_add").assert_outcomes(
        passed=1
    )
    with sqlite3.connect(_db(sample_project)) as db:
        meta = dict(db.execute("SELECT dataid,data FROM metadata"))
    assert len(json.loads(meta["baseline_collected_nodeids"])) == 2
    assert json.loads(meta["baseline_failed_nodeids"]) == []
    sample_project.runpytest_subprocess("--diff", "tests/test_calc.py").assert_outcomes(
        passed=1, deselected=1
    )


@pytest.mark.parametrize("scope", ["session", "package", "module", "class", "function"])
def test_fixture_dependency_is_not_attributed_only_to_its_first_consumer(pytester, scope):
    module = pytester.makepyfile(service="def amount(): return 17")
    pytester.makeconftest(f"""
        import pytest
        from service import amount

        @pytest.fixture(scope="{scope}")
        def price():
            return amount()
    """)
    pytester.makepyfile(
        test_orders="""
        class TestOrders:
            def test_positive(self, price): assert price > 0
            def test_exact(self, price): assert price == 17
        """
    )
    pytester.runpytest_subprocess("--diff-baseline").assert_outcomes(passed=2)
    # An empty incremental update still uses the shared fixture dependencies.
    pytester.runpytest_subprocess("--diff-baseline").assert_outcomes()
    module.write_text("def amount(): return 180")
    pytester.runpytest_subprocess("--diff").assert_outcomes(failed=1, passed=1)


@pytest.mark.parametrize("workers", [(), ("-n", "2")])
def test_filtered_shards_can_upload_and_merge_without_reusing_stale_results(
    sample_project, workers
):
    from pytest_difftest.cli import merge_databases

    sample_project.runpytest_subprocess("--diff-baseline").assert_outcomes(passed=2)
    calc = sample_project.path / "mylib/calculator.py"
    calc.write_text(calc.read_text().replace("a + b", "a + b + 0"))
    shards = []
    for name in ("test_add", "test_multiply"):
        path = sample_project.path / f"{name}.db"
        result = sample_project.runpytest_subprocess(
            "--diff-baseline",
            "--diff-force",
            "-k",
            name,
            "--diff-upload",
            f"--diff-remote={path.as_uri()}",
            *workers,
        )
        assert result.ret == 0
        result.assert_outcomes(passed=1)
        with sqlite3.connect(path) as db:
            assert db.execute("SELECT test_name FROM test_execution").fetchall() == [
                (f"tests/test_calc.py::{name}",)
            ]
        shards.append(str(path))

    merged = sample_project.path / "merged.db"
    assert merge_databases(str(merged), shards) == 0
    remote = f"--diff-remote={merged.as_uri()}"
    sample_project.runpytest_subprocess("--diff", remote).assert_outcomes()
    calc.write_text(calc.read_text().replace("a + b + 0", "a + b + 123"))
    sample_project.runpytest_subprocess("--diff", remote, *workers).assert_outcomes(failed=1)


def test_different_python_version_requires_a_refresh(baselined_project):
    with sqlite3.connect(_db(baselined_project)) as db:
        db.execute("UPDATE metadata SET data='different' WHERE dataid='baseline_python'")
    baselined_project.runpytest_subprocess("--diff").assert_outcomes(passed=2)
    baselined_project.runpytest_subprocess("--diff-baseline").assert_outcomes(passed=2)
    baselined_project.runpytest_subprocess("--diff").assert_outcomes()


def test_new_module_can_change_an_existing_optional_import(pytester):
    pytester.makepyfile(
        test_feature="""
        try:
            from optional_config import limit
        except ImportError:
            limit = 17
        def test_limit(): assert limit == 17
    """
    )
    pytester.runpytest_subprocess("--diff-baseline").assert_outcomes(passed=1)
    pytester.makepyfile(optional_config="limit = 180", test_control="def test_control(): pass")
    pytester.runpytest_subprocess("--diff").assert_outcomes(failed=1, passed=1)


@pytest.mark.parametrize("filename", ["service.py", "data.txt"])
def test_inputs_changed_while_testing_cannot_be_published(pytester, filename):
    pytester.makeini("[pytest]\ndiff_watch = data.txt")
    pytester.makepyfile(service="def amount(): return 17")
    (pytester.path / "data.txt").write_text("17")
    pytester.makepyfile(
        test_feature=f"""
        from pathlib import Path
        from service import amount
        def test_amount(): assert amount() == int(Path('data.txt').read_text())
        def test_change_input():
            Path({filename!r}).write_text('def amount(): return 180' if {filename!r}.endswith('.py') else '180')
        """
    )
    remote = pytester.path / "snapshot.db"
    result = pytester.runpytest_subprocess(
        "--diff-baseline", "--diff-upload", f"--diff-remote={remote.as_uri()}"
    )
    assert result.ret == 1
    assert not remote.exists()
    pytester.runpytest_subprocess("--diff").assert_outcomes(failed=1, passed=1)

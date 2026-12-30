"""Verify early selection using real subprocesses and a conftest import sentinel."""

import json
import os
import subprocess
import sys

import pytest

from pytest_difftest import _core
from pytest_difftest.cli import merge_databases

DATABASE = ".pytest_cache/pytest-difftest/pytest_difftest.db"


def test_preflight_validates_the_exact_records_and_their_source_paths(tmp_path):
    database = tmp_path / "cache #1.db"
    root = str(tmp_path)
    test = tmp_path / "test_shop.py"
    test.write_text("def test_ok(): pass")

    def count():
        return _core.unchanged_test_count(str(database), root, {"baseline_commit": "abc"})

    with pytest.raises(RuntimeError):
        count()
    assert not database.exists()
    _core.save_baseline(str(database), root, False, [])
    db = _core.PytestDiffDatabase(str(database))
    nodeid = "test_shop.py::test_ok"
    db.set_metadata("baseline_collected_nodeids", json.dumps([nodeid]))
    db.set_metadata("baseline_commit", "abc")
    assert count() == 0
    fp = _core.calculate_fingerprint(str(test), root)
    db.save_test_execution(nodeid, [fp], 0.1, False)
    assert count() == 1
    db.set_metadata("baseline_commit", "other")
    assert count() == 0
    db.set_metadata("baseline_commit", "abc")
    other = "untracked.py::test_extra"
    db.save_test_execution(other, [fp], 0.1, False)
    assert count() == 0
    db.set_metadata("baseline_collected_nodeids", json.dumps([nodeid, other]))
    assert count() == 0
    db.close()


@pytest.fixture
def project(pytester):
    (pytester.path / "pytest.ini").write_text(
        "[pytest]\nfilterwarnings = error\ndiff_watch = values.txt\ndiff_static_options = true\n"
    )
    pytester.makeconftest("""
        from pathlib import Path
        Path("imported").touch()

        def pytest_addoption(parser):
            parser.addoption("--amount", default="3")
    """)
    pytester.makepyfile(
        costs="def total(): return 3\ndef unused(): return 7",
        test_shop="""
        from costs import total
        from pathlib import Path

        def test_amount(request):
            assert total() == int(request.config.getoption("--amount"))

        def test_config():
            assert not Path("values.txt").exists()
        """,
    )
    return pytester.path


def invoke(path, *args, status=0, skipped=False, baseline=False):
    marker = path / "imported"
    marker.unlink(missing_ok=True)
    command = ["pytest", "--diff-baseline"] if baseline else ["pytest_difftest.cli", "run"]
    result = subprocess.run(
        [sys.executable, "-m", *command, "-q", *args],
        cwd=path,
        env=dict(os.environ, PYTEST_ADDOPTS="", PYTHONDONTWRITEBYTECODE="1"),
        text=True,
        stdout=subprocess.PIPE,
        stderr=subprocess.STDOUT,
        timeout=60,
    )
    assert result.returncode == status, result.stdout
    assert ("Skipped collection." in result.stdout) == skipped, result.stdout
    if status != pytest.ExitCode.USAGE_ERROR:
        assert marker.exists() != skipped, result.stdout
    return result.stdout


@pytest.mark.parametrize("workers", [(), ("-n", "2")])
def test_repeat_stops_before_conftest_and_changed_code_runs(project, workers):
    invoke(project, *workers, "--diff-force", "test_shop.py", baseline=True)
    invoke(project, *workers, "test_shop.py", skipped=True)
    (project / "costs.py").write_text("def total(): return 3\ndef unused(): return 8")
    invoke(project, *workers, "test_shop.py", status=5)
    (project / "costs.py").write_text("def total(): return 5\ndef unused(): return 8")
    output = invoke(project, *workers, "test_shop.py", status=1)
    assert "test_amount" in output and "1 failed" in output


def test_unchanged_run_handles_strict_warnings_and_conftest_options(project, monkeypatch):
    monkeypatch.setenv("PYTHONWARNINGS", "error")
    invoke(project, "--amount=3", baseline=True)
    output = invoke(project, "--amount=3", skipped=True)
    assert "PluggyTeardownRaisedWarning" not in output
    invoke(project, "--diff-force", status=pytest.ExitCode.USAGE_ERROR)
    invoke(project, "--amount=4", status=1)


def test_without_reference_or_after_failure_runs_real_tests(project):
    invoke(project)
    (project / "test_new.py").write_text("def test_new(): assert False")
    invoke(project, baseline=True, status=1)
    assert "test_new" in invoke(project, status=1)


@pytest.mark.parametrize("change", ["new", "test", "watch", "config", "option", "shared"])
def test_new_or_changed_tests_are_discovered(project, change):
    invoke(project, baseline=True)
    args = []
    if change == "new":
        (project / "test_new.py").write_text("def test_new(): assert False")
    elif change == "test":
        (project / "test_shop.py").write_text("def test_changed(): assert False")
    elif change == "watch":
        (project / "values.txt").touch()
    elif change == "config":
        (project / "pytest.ini").write_text("[pytest]\naddopts = --amount=4\n")
    elif change == "option":
        args = ["--amount", "4"]
    else:
        with (project / "conftest.py").open("a") as conf:
            conf.write("\ndef pytest_runtest_setup(item): assert False\n")
    invoke(project, *args, status=1)


def test_different_requests_and_empty_pytest_keep_exit_status(project):
    invoke(project, baseline=True)
    invoke(project, "-k", "nonexistent", status=5)
    invoke(project, "--collect-only", status=5)
    invoke(project, "--not-a-pytest-option", status=4)
    invoke(project, "--diff-baseline", status=4)
    invoke(project, "--diff-force", status=4)
    invoke(project, "--diff-upload", status=4)
    invoke(project, skipped=True)


def test_remote_snapshot_in_a_fresh_checkout(project, tmp_path_factory):
    checkout = tmp_path_factory.mktemp("checkout")
    for file in ("pytest.ini", "costs.py", "test_shop.py", "conftest.py"):
        (checkout / file).write_bytes((project / file).read_bytes())
    remote = (checkout.parent / (checkout.name + ".db")).as_uri()
    invoke(project, "--diff-remote", remote, "--diff-upload", baseline=True)
    invoke(checkout, f"--diff-remote={remote}", skipped=True)
    invoke(checkout, "--diff-remote", remote, skipped=True)
    assert not (checkout / DATABASE).exists()
    invoke(checkout, "--diff-remote", remote, "--diff-expected-commit=wrong", status=1)
    invoke(checkout)


def test_remote_and_local_runs_can_use_separate_pytest_caches(project, tmp_path_factory):
    remote = (tmp_path_factory.mktemp("remote") / "reference.db").as_uri()
    isolated = ("-o", "cache_dir=.cache-ci")
    invoke(project, *isolated, "--diff-remote", remote, "--diff-upload", baseline=True)
    assert not (project / DATABASE).exists()
    (project / "costs.py").write_text("def total(): return 3\ndef unused(): return 9")
    invoke(project, baseline=True)
    personal = (project / DATABASE).read_bytes()
    invoke(project, *isolated, "--diff-remote", remote, status=5)
    assert (project / DATABASE).read_bytes() == personal
    assert not (project / DATABASE).with_name("remote_pytest_difftest.db").exists()
    invoke(project, skipped=True)
    (project / "costs.py").write_text("def total(): return 3\ndef unused(): return 7")
    invoke(project, *isolated, skipped=True)
    invoke(project, *isolated, "--diff-remote", remote, skipped=True)


def test_invalid_arguments_do_not_overwrite_local_snapshot(project, pytester):
    remote = (project / "remote.db").as_uri()
    invoke(project, "--diff-remote", remote, "--diff-upload", baseline=True)
    pytester.makepyfile(test_added="def test_added(): pass")
    invoke(project, baseline=True)
    invoke(project, "--diff-remote", remote, "--unknown-option", status=4)
    assert "3 recorded" in invoke(project, skipped=True)


def test_default_settings_allow_an_unchanged_project_without_custom_options(pytester):
    pytester.makeconftest("from pathlib import Path\nPath('imported').touch()")
    pytester.makepyfile(test_ok="def test_ok(): pass")
    invoke(pytester.path, baseline=True)
    invoke(pytester.path, skipped=True)
    invoke(pytester.path, baseline=True, status=5)
    invoke(pytester.path, skipped=True)


def test_dynamic_defaults_from_conftest_remain_visible(pytester, monkeypatch):
    pytester.makeconftest("""
        import os
        from pathlib import Path
        Path('imported').touch()
        def pytest_addoption(parser):
            parser.addoption('--amount', default=os.environ.get('TEST_AMOUNT', '3'))
    """)
    pytester.makepyfile(
        test_default="def test_default(request): assert request.config.getoption('--amount') == '3'"
    )
    monkeypatch.delenv("TEST_AMOUNT", raising=False)
    invoke(pytester.path, baseline=True)
    monkeypatch.setenv("TEST_AMOUNT", "4")
    invoke(pytester.path, status=1)


def test_dynamic_watch_added_in_conftest(project):
    with (project / "conftest.py").open("a") as conf:
        conf.write(
            "\ndef pytest_configure(config): config.addinivalue_line('diff_watch', 'other')\n"
        )
    (project / "test_added.py").write_text(
        "from pathlib import Path\ndef test_extra(): assert not Path('other').exists()"
    )
    invoke(project, baseline=True)
    (project / "other").touch()
    invoke(project, status=1)


@pytest.mark.parametrize("kind", ["symlink", "hidden", "text", "explicit"])
def test_discovery_outside_ordinary_python_files(project, kind, tmp_path_factory):
    args = []
    if kind == "hidden":
        with (project / "pytest.ini").open("a") as ini:
            ini.write("norecursedirs = venv\n")
    if kind == "explicit":
        (project / "other").mkdir()
        args = ["test_shop.py", "other"]
    invoke(project, *args, baseline=True)
    if kind == "symlink":
        external = tmp_path_factory.mktemp("other-tests")
        (external / "test_new.py").write_text("def test_new(): assert False")
        (project / "linked").symlink_to(external, target_is_directory=True)
    elif kind == "hidden":
        (project / ".hidden").mkdir()
        (project / ".hidden/test_extra.py").write_text("def test_extra(): assert False")
    elif kind == "text":
        (project / "test_docs.txt").write_text(">>> 1 + 1\n3\n")
    else:
        (project / "other").rmdir()
    invoke(project, *args, status=4 if kind == "explicit" else 1)


def test_an_encoding_comment_can_break_imports(project):
    invoke(project, baseline=True)
    conf = project / "conftest.py"
    conf.write_text("# coding: unknown_encoding\n" + conf.read_text())
    invoke(project, status=4)


def test_requested_junit_output_is_not_skipped(project):
    args = ["--junit-xml=report.xml"]
    invoke(project, *args, baseline=True)
    report = project / "report.xml"
    report.unlink()
    invoke(project, *args, status=5)
    assert report.is_file()


@pytest.mark.parametrize("mode", ["partial", "legacy", "merged", "interrupted", "python"])
def test_unproven_snapshots_fall_back_to_collection(project, mode):
    args = ["test_shop.py::test_amount"] if mode == "partial" else []
    invoke(project, *args, baseline=True)
    database = project / DATABASE
    if mode == "merged":
        output = project / "merged.db"
        assert merge_databases(str(output), [str(database)]) == 0
        output.replace(database)
    elif mode != "partial":
        db = _core.PytestDiffDatabase(str(database))
        key = {
            "legacy": "baseline_request",
            "interrupted": "baseline_format",
            "python": "baseline_python",
        }[mode]
        db.set_metadata(key, "")
        db.close()
    invoke(project, *args, status=0 if mode in {"interrupted", "python"} else 5)

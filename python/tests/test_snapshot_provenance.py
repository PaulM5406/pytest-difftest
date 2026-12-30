"""A precise commit pin must identify the checkout that supplied the inputs."""

import shutil
import subprocess

import pytest


@pytest.mark.skipif(shutil.which("git") is None, reason="requires Git")
@pytest.mark.parametrize("change", ["unstaged", "staged", "untracked"])
def test_dirty_project_cannot_produce_a_pinned_baseline(pytester, change):
    root = pytester.path / "example"
    root.mkdir()
    (root / ".gitignore").write_text("__pycache__/\n.pytest_cache/\n")
    (root / "pytest.ini").write_text("[pytest]\n")
    test = root / "test_value.py"
    test.write_text("def test_value(): assert True\n")

    def git(*args):
        return subprocess.check_output(
            ["git", "-c", "user.name=Tester", "-c", "user.email=test@example.com", *args],
            cwd=root,
            text=True,
        ).strip()

    git("init", "--quiet")
    git("add", ".")
    git("commit", "-q", "--no-gpg-sign", "-m", "Create sample project")
    revision = git("rev-parse", "HEAD")
    args = ("--rootdir=example", "example")
    pytester.runpytest_subprocess("--diff-baseline", *args).assert_outcomes(passed=1)
    pinned = ("--diff", f"--diff-expected-commit={revision}", *args)
    assert pytester.runpytest_subprocess(*pinned).ret == pytest.ExitCode.NO_TESTS_COLLECTED
    if change == "untracked":
        (root / "new.py").write_text("value = 1")
    else:
        test.write_text("def test_value(): assert 1\n")
        if change == "staged":
            git("add", test.name)
    pytester.runpytest_subprocess("--diff-baseline", "--diff-force", *args).assert_outcomes(
        passed=1
    )
    assert pytester.runpytest_subprocess(*pinned).ret == pytest.ExitCode.TESTS_FAILED
    assert pytester.runpytest_subprocess("--diff", *args).ret == pytest.ExitCode.NO_TESTS_COLLECTED


@pytest.mark.parametrize("workers", [(), ("-n", "2")])
def test_busy_profiler_cannot_publish_incomplete_coverage(pytester, workers):
    pytester.makeconftest("""
        import pytest
        from pytest_difftest._collection import CollectionTracker

        @pytest.fixture(scope="session")
        def amount(): return 42

        CollectionTracker.start = lambda self: False
    """)
    pytester.makepyfile(test_orders="def test_amount(amount): assert amount == 42")
    remote = pytester.path / "baseline.db"
    result = pytester.runpytest_subprocess(
        "--diff-baseline", "--diff-upload", f"--diff-remote={remote.as_uri()}", *workers
    )
    assert result.ret == pytest.ExitCode.TESTS_FAILED
    assert not remote.exists()
    pytester.runpytest_subprocess("--diff").assert_outcomes(passed=1)

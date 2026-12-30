import pytest

from pytest_difftest._watch import watch_digest


@pytest.mark.parametrize("args", [("--diff",), ("--diff", "-n", "2"), ("--diff-baseline",)])
def test_watched_inputs_force_full_scope(pytester, args):
    pytester.makeini("[pytest]\ndiff_watch =\n    data/*.txt\n    settings.py")
    data = pytester.path / "data"
    data.mkdir()
    resource = data / "value.txt"
    resource.write_text("17")
    settings = pytester.makepyfile(settings="def value(): return 17\nVALUE = value()")
    pytester.makepyfile(
        test_resource="""
        from pathlib import Path
        from settings import VALUE

        def test_value():
            assert Path('data/value.txt').read_text() == str(VALUE)
    """
    )
    pytester.runpytest_subprocess("--diff-baseline").assert_outcomes(passed=1)
    pytester.runpytest_subprocess("--diff").assert_outcomes(passed=0)
    resource.write_text("25")
    pytester.runpytest_subprocess(*args).assert_outcomes(failed=1)
    settings.write_text("def value(): return 25 + 0\nVALUE = value()")
    pytester.runpytest_subprocess("--diff-baseline", "--diff-force").assert_outcomes(passed=1)
    settings.write_text("def value(): return 18\nVALUE = value()")
    pytester.runpytest_subprocess(*args).assert_outcomes(failed=1)


def test_watch_digest_tracks_added_and_deleted_resources(tmp_path):
    patterns = ["*.txt"]
    before = watch_digest(tmp_path, patterns)
    item = tmp_path / "input.txt"
    item.write_text("")
    assert watch_digest(tmp_path, patterns) != before
    item.unlink()
    assert watch_digest(tmp_path, patterns) == before
    with pytest.raises(ValueError):
        watch_digest(tmp_path, ["../*.txt"])

"""Changes to collection must not hide previously unknown test IDs."""

import json

import pytest


@pytest.mark.parametrize("workers", [(), ("-n", "2")])
@pytest.mark.parametrize("setting", ["ini", "override", "custom"])
def test_new_collection_inputs_reveal_new_tests(pytester, setting, workers):
    pytester.makeini("[pytest]")
    pytester.makeconftest("""
        def pytest_addoption(parser):
            parser.addoption("--extra", action="store_true")

        def pytest_generate_tests(metafunc):
            if "price" in metafunc.fixturenames:
                values = [17, 180] if metafunc.config.getoption("--extra") else [17]
                metafunc.parametrize("price", values)
    """)
    pytester.makepyfile(
        test_orders="""
        def test_price(price): assert price == 17
        def check_new(): assert False
    """
    )
    pytester.runpytest_subprocess("--diff-baseline", *workers).assert_outcomes(passed=1)
    pytester.runpytest_subprocess("--diff", *workers).assert_outcomes()
    args = []
    if setting == "ini":
        pytester.makeini("[pytest]\npython_functions = test_* check_*")
    elif setting == "override":
        args = ["-o", "python_functions=test_* check_*"]
    else:
        args = ["--extra"]
    pytester.runpytest_subprocess("--diff", *args, *workers).assert_outcomes(passed=1, failed=1)


@pytest.mark.parametrize("workers", [(), ("-n", "2")])
def test_last_failed_baseline_cannot_hide_uncollected_siblings(pytester, workers):
    pytester.makepyfile(
        test_pair="""
        def test_one(): pass
        def test_two(): assert False
    """
    )
    last = pytester.path / ".pytest_cache/v/cache/lastfailed"
    last.parent.mkdir(parents=True, exist_ok=True)
    last.write_text(json.dumps({"test_pair.py::test_one": True}))
    pytester.runpytest_subprocess("--diff-baseline", "--lf", *workers).assert_outcomes(passed=1)
    pytester.makepyfile(test_control="def test_control(): pass")
    pytester.runpytest_subprocess("--diff", *workers).assert_outcomes(passed=1, failed=1)


@pytest.mark.parametrize(
    ("args", "source"),
    [
        (("-W", "error"), "import warnings\ndef test_warn(): warnings.warn('warning')"),
        (("--runxfail",), "import pytest\n@pytest.mark.xfail\ndef test_bad(): assert False"),
        (("--doctest-modules",), "'''\n>>> 1 + 1\n3\n'''\ndef test_ok(): pass"),
    ],
)
def test_changed_pytest_semantics_cannot_hide_a_failure(pytester, args, source):
    pytester.makepyfile(test_behavior=source)
    control = pytester.makepyfile(test_control="def test_control(): pass")
    assert pytester.runpytest_subprocess("--diff-baseline").ret == 0
    control.write_text("def test_control(): assert True")
    result = pytester.runpytest_subprocess("--diff", *args)
    assert result.ret == pytest.ExitCode.TESTS_FAILED
    assert result.parseoutcomes()["failed"] == 1


def test_pyargs_partial_baseline_does_not_skip_other_tests_in_module(pytester):
    pytester.makepyfile(
        **{
            "sample_ledger/__init__.py": "",
            "sample_ledger/test_items.py": "def test_a(): pass\ndef test_b(): assert False",
            "sample_ledger/test_other.py": "def test_control(): pass",
        }
    )
    pytester.runpytest_subprocess(
        "--diff-baseline", "--pyargs", "sample_ledger.test_items::test_a"
    ).assert_outcomes(passed=1)
    pytester.runpytest_subprocess("--diff", "--pyargs", "sample_ledger").assert_outcomes(
        passed=1, failed=1
    )

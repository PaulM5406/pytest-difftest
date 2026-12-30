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

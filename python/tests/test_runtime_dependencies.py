"""Imports and cached results can share one computation across many tests."""

import pytest


@pytest.mark.parametrize("workers", [(), ("-n", "2")])
def test_new_test_module_can_satisfy_an_optional_import(pytester, workers):
    pytester.makepyfile(
        **{
            "tests/__init__.py": "",
            "tests/test_existing.py": """
                try:
                    from tests.test_optional import LIMIT
                except ImportError:
                    LIMIT = 17
                def test_existing(): assert LIMIT == 17
            """,
        }
    )
    pytester.runpytest_subprocess("--diff-baseline", *workers).assert_outcomes(passed=1)
    pytester.makepyfile(**{"tests/test_optional.py": "LIMIT = 180\ndef test_new(): pass"})
    pytester.runpytest_subprocess("--diff", *workers).assert_outcomes(failed=1, passed=1)


@pytest.mark.parametrize("decorator", ["functools.cache", "lru_cache(maxsize=32)"])
def test_warm_cache_cannot_hide_a_later_consumer(pytester, decorator):
    rules = pytester.makepyfile(
        rules=f"""
        import functools
        from functools import lru_cache

        @{decorator}
        def price(): return 17
    """
    )
    pytester.makepyfile(
        test_order="""
        from rules import price
        def test_positive(): assert price() > 0
        def test_exact(): assert price() == 17
    """
    )
    pytester.runpytest_subprocess("--diff-baseline").assert_outcomes(passed=2)
    rules.write_text(rules.read_text().replace("17", "180"))
    pytester.runpytest_subprocess("--diff").assert_outcomes(passed=1, failed=1)


@pytest.mark.parametrize("mode", ["--diff", "--diff-baseline"])
def test_call_during_first_lazy_import_affects_all_consumers(pytester, mode):
    rules = pytester.makepyfile(rules="def price(): return 17")
    pytester.makepyfile(
        settings="from rules import price\nVALUE = price()",
        test_order="""
            def test_positive():
                from settings import VALUE
                assert VALUE > 0
            def test_exact():
                from settings import VALUE
                assert VALUE == 17
        """,
    )
    pytester.runpytest_subprocess("--diff-baseline").assert_outcomes(passed=2)
    rules.write_text("def price(): return 180")
    pytester.runpytest_subprocess(mode).assert_outcomes(passed=1, failed=1)

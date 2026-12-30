"""Imports and cached results can share one computation across many tests."""

import sys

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


@pytest.mark.parametrize("mode", ["--diff", "--diff-baseline"])
@pytest.mark.parametrize("decorator", ["cache", "lru_cache(maxsize=32)", "cached_property"])
def test_cache_miss_in_another_module_affects_later_consumers(pytester, mode, decorator):
    rates = pytester.makepyfile(rates="def rate(): return 17")
    if decorator == "cached_property":
        source = """
            from functools import cached_property
            from rates import rate
            class Quote:
                @cached_property
                def value(self): return rate()
            quote = Quote()
            def price(): return quote.value
        """
    else:
        source = f"""
            from functools import cache, lru_cache
            from rates import rate
            @{decorator}
            def price(): return rate()
        """
    pytester.makepyfile(
        pricing=source,
        test_price="""
        from pricing import price
        def test_positive(): assert price() > 0
        def test_exact(): assert price() == 17
    """,
    )
    pytester.runpytest_subprocess("--diff-baseline").assert_outcomes(passed=2)
    rates.write_text("def rate(): return 180")
    pytester.runpytest_subprocess(mode).assert_outcomes(passed=1, failed=1)


@pytest.mark.skipif(sys.version_info < (3, 12), reason="requires sys.monitoring")
@pytest.mark.parametrize("raises", [True, False])
def test_cached_call_stops_tracking_before_unrelated_work(pytester, raises):
    module = pytester.makepyfile(extra="def charge(): return 17")
    pytester.makepyfile(
        rules=f"""
            from functools import cache, cached_property
            @cache
            def inner():
                if {raises}: raise ValueError()
                return 42
            class Quote:
                @cached_property
                def price(self): return inner()
            quote = Quote()
        """,
        test_price="""
            from extra import charge
            from rules import quote
            def test_price():
                try: quote.price
                except ValueError: pass
                assert charge() == 17
            def test_unrelated(): pass
        """,
    )
    pytester.runpytest_subprocess("--diff-baseline").assert_outcomes(passed=2)
    module.write_text("def charge(): return 180")
    pytester.runpytest_subprocess("--diff").assert_outcomes(failed=1, deselected=1)


def test_failed_test_can_warm_a_cache_in_conftest(pytester):
    rates = pytester.makepyfile(rates="def rate(): return 17")
    pytester.makeconftest("""
        from functools import cache
        import pytest
        from rates import rate
        @cache
        def cached_rate(): return rate()
        @pytest.fixture
        def price(): return cached_rate()
    """)
    pytester.makepyfile(
        test_price="""
        def test_first(price): assert price == 180
        def test_second(price): assert price == 17
    """
    )
    pytester.runpytest_subprocess("--diff-baseline").assert_outcomes(passed=1, failed=1)
    rates.write_text("def rate(): return 180")
    pytester.runpytest_subprocess("--diff").assert_outcomes(passed=1, failed=1)

"""Regression cases for import-time dependencies and method-level selection."""

import pytest

from pytest_difftest import _core


@pytest.mark.parametrize(
    "source",
    [
        "def price():\n    return 17\nVALUE = price()",
        "def price():\n    return 17\ndef default():\n    return price()\nVALUE = default()",
        "def price():\n    return 17\nclass Order:\n    amount = price()\nVALUE = Order.amount",
        "def price():\n    return 17\ndef charge(x=price()):\n    return x\nVALUE = charge()",
        ("class Order:\n    def __init__(self):\n        self.amount = 17\nVALUE = Order().amount"),
        (
            "def set_price(amount):\n"
            "    return lambda fn: amount\n"
            "@set_price(17)\n"
            "def VALUE():\n"
            "    pass"
        ),
    ],
)
def test_module_initialization_reruns_consumer(pytester, source):
    pytester.makepyfile(
        service=source,
        test_value="from service import VALUE\n\ndef test_price(): assert VALUE == 17",
        test_control="def test_control(): pass",
    )
    pytester.runpytest_subprocess("--diff-baseline").assert_outcomes(passed=2)
    (pytester.path / "service.py").write_text(source.replace("17", "180"))
    (pytester.path / "test_control.py").write_text("def test_control(): assert True")
    pytester.runpytest_subprocess("--diff").assert_outcomes(failed=1, passed=1)


def test_identical_methods_do_not_mask_edits_or_select_siblings(pytester):
    source = (
        "class First:\n"
        "    def price(self):\n        return 17\n"
        "    def discount(self):\n        return 5\n"
        "class Second:\n"
        "    def price(self):\n        return 17\n"
    )
    pytester.makepyfile(
        service=source,
        test_price=(
            "from service import First, Second\n"
            "def test_first(): assert First().price() == 17\n"
            "def test_second(): assert Second().price() == 17\n"
            "def test_discount(): assert First().discount() == 5"
        ),
    )
    pytester.runpytest_subprocess("--diff-baseline").assert_outcomes(passed=3)
    (pytester.path / "service.py").write_text(source.replace("17", "180", 1))
    pytester.runpytest_subprocess("--diff").assert_outcomes(failed=1, deselected=2)


def test_whitespace_and_hash_signs_in_literals_are_significant():
    source = "def label():\n    return '''line 1\n# comment\nline 3'''"
    old = _core.parse_module(source)
    new = _core.parse_module(source.replace("# comment", " # comment"))
    assert new[0].checksum == old[0].checksum
    assert new[1].checksum != old[1].checksum


def test_cached_coverage_preserves_nested_blocks_and_handles_unsorted_lines(tmp_path):
    module = tmp_path / "module.py"
    module.write_text(
        "class A:\n"
        "    def first(self):\n        return 17\n"
        "    def second(self):\n        return 23\n"
    )
    cache = _core.FingerprintCache()
    name = str(module)
    root = str(tmp_path)
    full = cache.get_or_calculate(name).checksums
    assert len(full) == 4

    def covered(lines):
        [fp] = _core.process_coverage_data(
            {name: lines}, root, str(tmp_path / "test_module.py"), False, [root], cache
        )
        return fp.checksums

    assert covered([5, 3, 5]) == full
    assert covered([4, 3]) == full[:3]
    assert covered([5]) == [full[0], full[1], full[3]]
    assert cache.get_or_calculate(name).checksums == full


def test_cache_refreshes_resized_file_even_if_timestamp_is_restored(tmp_path):
    import os

    module = tmp_path / "module.py"
    module.write_text("LIMIT = 25")
    original = module.stat()
    cache = _core.FingerprintCache()
    before = cache.get_or_calculate(str(module))
    module.write_text("LIMIT = 180")
    os.utime(module, ns=(original.st_atime_ns, original.st_mtime_ns))
    after = cache.get_or_calculate(str(module))
    assert before.checksums != after.checksums


@pytest.mark.parametrize("workers", [(), ("-n", "2")])
@pytest.mark.parametrize("consumer", ["settings", "conftest"])
def test_calls_from_other_modules_before_test_execution(pytester, workers, consumer):
    rules = pytester.makepyfile(rules="def rate(): return 17")
    target = "from rules import rate\nRATE = rate()"
    if consumer == "conftest":
        pytester.makeconftest(target + "\nimport pytest\n@pytest.fixture\ndef price(): return RATE")
        assertion = "def test_price(price): assert price == 17"
    else:
        pytester.makepyfile(settings=target)
        assertion = "from settings import RATE\ndef test_price(): assert RATE == 17"
    pytester.makepyfile(
        test_price=assertion,
        test_control="from rules import rate\ndef test_positive(): assert rate() > 0",
    )
    pytester.runpytest_subprocess("--diff-baseline", *workers).assert_outcomes(passed=2)
    rules.write_text("def rate(): return 180")
    pytester.runpytest_subprocess("--diff", *workers).assert_outcomes(failed=1, passed=1)


@pytest.mark.parametrize("workers", [(), ("-n", "2")])
def test_collection_and_runtime_calls_in_one_file_are_independent(pytester, workers):
    service = pytester.makepyfile(
        service="""
        def initial(): return 10
        def price(): return 17
    """
    )
    pytester.makepyfile(
        settings="from service import initial\nDEFAULT = initial()",
        test_price="""
        from service import price
        from settings import DEFAULT
        def test_default(): assert DEFAULT == 10
        def test_price(): assert price() == 17
        """,
    )
    pytester.runpytest_subprocess("--diff-baseline", *workers).assert_outcomes(passed=2)
    service.write_text("\n\n" + service.read_text().replace("17", "180"))
    pytester.runpytest_subprocess("--diff", *workers).assert_outcomes(failed=1)
    service.write_text(service.read_text().replace("10", "110"))
    pytester.runpytest_subprocess("--diff", *workers).assert_outcomes(failed=2)


def test_shared_call_mapping_handles_decorators_generated_code_and_fallback(tmp_path):
    module = tmp_path / "module.py"
    source = (
        "class A:\n"
        "    @staticmethod\n"
        "    def value(): return 1\n"
        "class B:\n"
        "    def value(self): return 2\n"
        "    def nested(self):\n"
        "        def inner(): return 3\n"
        "        return inner()\n"
    )
    # Compare the same source bytes on Windows, where write_text translates LF to CRLF.
    module.write_bytes(source.encode())
    blocks = _core.parse_module(source)

    def match(line, name):
        return _core.shared_checksums(str(tmp_path), {"module.py": [(line, name)]})["module.py"]

    assert match(2, "value") == [blocks[2].checksum]
    assert match(5, "value") == [blocks[4].checksum]
    assert blocks[6].checksum in match(7, "inner")
    assert match(1, "__annotate__") == [blocks[0].checksum]
    assert match(5, "unknown") == []
    assert _core.shared_checksums(str(tmp_path), {"gone.py": [(2, "f")]}) == {"gone.py": []}

"""A skipped import can hide failures that occur before any test executes."""

import pytest


@pytest.mark.parametrize("kind", ["directory", "excluded", "linked", "existing_link"])
def test_dependency_no_longer_covered_by_scan(pytester, tmp_path_factory, kind):
    module = pytester.path / "lib"
    if kind == "existing_link":
        module.symlink_to(tmp_path_factory.mktemp("module"), target_is_directory=True)
    else:
        module.mkdir()
    (module / "__init__.py").touch()
    source = module / "costs.py"
    source.write_text("def price(): return 10")
    pytester.makepyfile(
        test_order="from lib.costs import price\ndef test_price(): assert price() == 10"
    )
    pytester.runpytest_subprocess("--diff-baseline").assert_outcomes(passed=1)
    if kind == "directory":
        source.unlink()
        source.mkdir()
        pytester.runpytest_subprocess("--diff").assert_outcomes(errors=1)
        return
    if kind == "linked":
        target = tmp_path_factory.mktemp("link") / "lib"
        module.rename(target)
        module.symlink_to(target, target_is_directory=True)
    elif kind == "excluded":
        (module / "pyvenv.cfg").touch()
    source.write_text("def price(): return 999")
    pytester.runpytest_subprocess("--diff").assert_outcomes(failed=1)


@pytest.mark.parametrize("kind", ["unused_body", "source_encoding", "test_encoding"])
def test_import_can_fail_without_touching_a_covered_block(pytester, kind):
    module = pytester.makepyfile(costs="def price(): return 10\ndef unused(): return 5")
    test = pytester.makepyfile(
        test_order="from costs import price\ndef test_price(): assert price() == 10"
    )
    pytester.runpytest_subprocess("--diff-baseline").assert_outcomes(passed=1)
    if kind == "unused_body":
        module.write_text("def price(): return 10\ndef unused(): break")
    else:
        path = module if kind == "source_encoding" else test
        path.write_text("# coding: unknown_encoding\n" + path.read_text())
    pytester.runpytest_subprocess("--diff").assert_outcomes(errors=1)


@pytest.mark.parametrize("stage", ["collection", "test"])
def test_executed_dependencies_in_excluded_directories_force_collection(pytester, stage):
    module = pytester.path / ".generated"
    module.mkdir()
    source = module / "costs.py"
    source.write_text("def price(): return 10")
    call = "price()" if stage == "test" else "value"
    preamble = "" if stage == "test" else "value = price()"
    pytester.makepyfile(
        test_order=f"""
        import sys
        sys.path.insert(0, {str(module)!r})
        from costs import price
        {preamble}
        def test_order(): assert {call} == 10
    """
    )
    pytester.runpytest_subprocess("--diff-baseline").assert_outcomes(passed=1)
    source.write_text("def price(): return 999")
    pytester.runpytest_subprocess("--diff").assert_outcomes(failed=1)


def test_encoding_change_affects_the_value_of_a_literal(pytester):
    source = pytester.makepyfile(costs="def currency(): return '€'")
    pytester.makepyfile(
        test_currency="from costs import currency\ndef test_currency(): assert currency() == '€'"
    )
    pytester.runpytest_subprocess("--diff-baseline").assert_outcomes(passed=1)
    source.write_bytes(b"# coding: latin-1\n" + source.read_bytes())
    pytester.runpytest_subprocess("--diff").assert_outcomes(failed=1)

"""Tests can depend on code in other test modules, even outside the CLI scope."""

import pytest


@pytest.mark.parametrize("target", ["tests", "tests/unit/test_value.py"])
@pytest.mark.parametrize(
    ("provider", "consumer"),
    [
        (
            "def amount(): return 17",
            "def test_value(): assert amount() == 17",
        ),
        (
            "import pytest\n@pytest.fixture\ndef amount(): return 17",
            "def test_value(amount): assert amount == 17",
        ),
    ],
)
def test_runtime_dependency_on_another_test_module(pytester, target, provider, consumer):
    pytester.makeini("[pytest]")
    pytester.makepyfile(
        **{
            "tests/__init__.py": "",
            "tests/test_shared.py": provider + "\n\ndef test_local(): pass",
            "tests/unit/__init__.py": "",
            "tests/unit/test_value.py": (
                f"from tests.test_shared import amount\n\n{consumer}\n\ndef test_control(): pass"
            ),
        }
    )
    local = int(target == "tests")
    pytester.runpytest_subprocess("--diff-baseline", target).assert_outcomes(passed=2 + local)
    shared = pytester.path / "tests/test_shared.py"
    shared.write_text(shared.read_text().replace("17", "180"))
    pytester.runpytest_subprocess("--diff", target).assert_outcomes(
        failed=1, passed=local, deselected=1
    )


@pytest.mark.parametrize(
    ("provider", "value"),
    [
        ("amount = 17", "amount"),
        ("def amount(): return 17", "amount()"),
    ],
)
def test_import_time_dependency_on_another_test_module(pytester, provider, value):
    pytester.makeini("[pytest]")
    pytester.makepyfile(
        **{
            "tests/__init__.py": "",
            "tests/shared_test.py": provider,
            "tests/unit/__init__.py": "",
            "tests/unit/test_value.py": (
                f"from tests.shared_test import amount\nVALUE = {value}\n"
                "def test_value(): assert VALUE == 17"
            ),
        }
    )
    pytester.runpytest_subprocess("--diff-baseline", "tests/unit").assert_outcomes(passed=1)
    (pytester.path / "tests/shared_test.py").write_text(provider.replace("17", "180"))
    pytester.runpytest_subprocess("--diff", "tests/unit").assert_outcomes(failed=1)


def test_change_to_test_body_keeps_unrelated_files_skipped(pytester):
    module = pytester.makepyfile(test_value="def test_value(): pass")
    pytester.makepyfile(test_control="def test_control(): pass")
    pytester.runpytest_subprocess("--diff-baseline").assert_outcomes(passed=2)
    module.write_text("def test_value(): assert False")
    pytester.runpytest_subprocess("--diff").assert_outcomes(failed=1)

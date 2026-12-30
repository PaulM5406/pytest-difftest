"""Cases where per-test coverage cannot describe the complete dependency graph."""

import os

import pytest

from pytest_difftest import _core


@pytest.mark.parametrize("mode", ["--diff", "--diff-baseline"])
@pytest.mark.parametrize(
    ("path", "before", "after", "consumer"),
    [
        (
            "settings.py",
            "LIMIT = 25",
            "LIMIT = 180",
            "from settings import LIMIT",
        ),
        (
            "settings.py",
            "class Config:\n    LIMIT = 25",
            "class Config:\n    LIMIT = 180",
            "from settings import Config\nLIMIT = Config.LIMIT",
        ),
        (
            "settings.py",
            "LIMIT = 25",
            None,
            "try:\n    from settings import LIMIT\nexcept ImportError:\n    LIMIT = 180",
        ),
        (
            "tests/factories.py",
            "def amount():\n    return 25",
            "def amount():\n    return 180",
            "from tests.factories import amount\nLIMIT = amount()",
        ),
    ],
)
def test_untracked_dependencies(pytester, mode, path, before, after, consumer):
    pytester.makeini("[pytest]")
    pytester.makepyfile(
        **{
            path: before,
            "tests/__init__.py": "",
            "tests/unit/__init__.py": "",
            "tests/unit/test_value.py": f"{consumer}\n\ndef test_limit(): assert LIMIT == 25",
            "tests/unit/test_control.py": "def test_control(): pass",
        }
    )
    pytester.runpytest_subprocess("--diff-baseline", "tests/unit").assert_outcomes(passed=2)
    target = pytester.path / path
    if after is None:
        target.unlink()
    else:
        target.write_text(after)
    pytester.runpytest_subprocess(mode, "tests/unit").assert_outcomes(passed=1, failed=1)


def test_parent_conftest_affects_parallel_subscope(pytester):
    pytester.makeini("[pytest]")
    pytester.makepyfile(
        **{
            "tests/conftest.py": "import pytest\n@pytest.fixture\ndef amount(): return 25",
            "tests/unit/test_value.py": "def test_limit(amount): assert amount == 25",
        }
    )
    pytester.runpytest_subprocess("--diff-baseline", "tests/unit").assert_outcomes(passed=1)
    conftest = pytester.path / "tests/conftest.py"
    conftest.write_text(conftest.read_text().replace("25", "180"))
    pytester.runpytest_subprocess("--diff", "-n", "2", "tests/unit").assert_outcomes(failed=1)


def test_refresh_drops_deleted_files_and_preserves_out_of_scope_files(tmp_path):
    module = tmp_path / "module.py"
    module.write_text("LIMIT = 25")
    (tmp_path / "test_other.py").write_text("def test_other(): pass")
    unit = tmp_path / "unit"
    unit.mkdir()
    args = (str(tmp_path / "baseline.db"), str(tmp_path))
    _core.save_baseline(*args, False, [str(tmp_path)])
    module.unlink()
    assert _core.detect_changes(*args, [str(unit)]).modified == ["module.py"]
    _core.save_baseline(*args, False, [str(unit)])
    assert not _core.detect_changes(*args, [str(tmp_path)]).has_changes()


def test_unparseable_module_can_be_baselined_and_cannot_hide_changes(tmp_path):
    module = tmp_path / "module.py"
    module.write_text("def broken(")
    args = (str(tmp_path / "baseline.db"), str(tmp_path))
    scope = [str(tmp_path)]
    _core.save_baseline(*args, False, scope)
    assert not _core.detect_changes(*args, scope).has_changes()
    module.write_text("def broken(x")
    assert _core.detect_changes(*args, scope).requires_full_run


def test_changed_content_with_preserved_mtime(tmp_path):
    module = tmp_path / "module.py"
    module.write_text("def price():\n    return 17")
    original = module.stat()
    args = (str(tmp_path / "baseline.db"), str(tmp_path))
    scope = [str(tmp_path)]
    _core.save_baseline(*args, False, scope)
    module.write_text("def price():\n    return 18")
    os.utime(module, ns=(original.st_atime_ns, original.st_mtime_ns))

    changes = _core.detect_changes(*args, scope)
    assert changes.modified == ["module.py"]
    assert changes.changed_blocks["module.py"]
    assert not changes.requires_full_run

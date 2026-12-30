"""Compare installed release builds on the same generated project."""

from __future__ import annotations

import argparse
import os
import re
import sqlite3
import subprocess
from contextlib import closing
from pathlib import Path
from statistics import median
from tempfile import TemporaryDirectory
from time import perf_counter


def make_project(root: Path, extra_files: int) -> Path:
    (root / "pytest.ini").write_text("[pytest]\ntestpaths = tests\n")
    for folder in ("pkg", "tests"):
        (root / folder).mkdir()
        (root / folder / "__init__.py").touch()
    (root / "pkg/shared.py").write_text("def apply(x): return x * 3\n")
    for i in range(100):
        module = "from .shared import apply\n\n"
        tests = f"from pkg import item_{i}\n\n"
        for k in range(10):
            module += f"def task_{k}(x):\n    return apply(x) + {k}\n\n"
            tests += f"def test_{k}():\n    assert item_{i}.task_{k}({i}) == {3 * i + k}\n\n"
        (root / f"pkg/item_{i}.py").write_text(module)
        (root / f"tests/test_item_{i}.py").write_text(tests)

    # Model a small test scope in a larger checkout.
    for i in range(extra_files):
        folder = root / "other" / f"package_{i // 10}"
        if i % 10 == 0:
            folder.mkdir(parents=True)
        (folder / f"module_{i}.py").write_text(f"def get_value(): return {i}\n")
    return root / "pkg/item_42.py"


def dependencies(cache: Path) -> list[tuple[str, str, bytes]]:
    path = cache / "pytest-difftest/pytest_difftest.db"
    with closing(sqlite3.connect(path)) as db:
        return db.execute("""
            SELECT test_name, filename, method_checksums
            FROM test_execution
            JOIN test_execution_file_fp ON test_execution_id = test_execution.id
            JOIN file_fp ON fingerprint_id = file_fp.id
            ORDER BY test_name, filename, method_checksums
        """).fetchall()


def measure(python: Path, root: Path, cache: Path, args: list[str], expected: str) -> float:
    env = dict(os.environ, PYTHONHASHSEED="0", PYTEST_ADDOPTS="")
    env.pop("PYTHONPATH", None)
    cmd = [python, "-m", *args, "-v", "-o", f"cache_dir={cache}"]
    start = perf_counter()
    result = subprocess.run(cmd, cwd=root, env=env, capture_output=True, text=True, timeout=300)
    elapsed = perf_counter() - start
    if result.returncode or not re.search(r"\b" + re.escape(expected), result.stdout):
        raise RuntimeError(f"{cmd}\n{result.stdout}\n{result.stderr}")
    if "1 passed" in expected and "tests/test_item_42.py::test_7 PASSED" not in result.stdout:
        raise RuntimeError("The selected test does not exercise the edited function")
    return elapsed


def compare(before: Path, after: Path, root: Path, extra_files: int, rounds: int) -> None:
    source = make_project(root, extra_files)
    original = source.read_text()
    edited = original.replace("apply(x) + 7", "apply(x) + 7 + 0")
    results: dict[str, tuple[list[float], list[float]]] = {
        "baseline": ([], []),
        "unchanged": ([], []),
        "run edit": ([], []),
        "diff edit": ([], []),
    }
    reference = None
    # Discard one warm-up pair and reverse the order for each subsequent pair.
    for turn in range(rounds + 1):
        for index in (0, 1) if turn % 2 else (1, 0):
            python = (before, after)[index]
            with TemporaryDirectory() as temp:
                cache = Path(temp)
                source.write_text(original)
                full = ["pytest", "--diff-baseline", "--diff-force"]
                run = ["pytest_difftest.cli", "run"]
                baseline = measure(python, root, cache, full, "1000 passed")
                links = dependencies(cache)
                if reference is None:
                    reference = links
                if links != reference or len(links) != 3000:
                    raise RuntimeError("The test-to-block mappings differ or are incomplete")
                unchanged = measure(python, root, cache, run, "1000 recorded). Skipped collection.")
                source.write_text(edited)
                changed = measure(python, root, cache, run, "1 passed, 9 deselected")
                direct = measure(
                    python, root, cache, ["pytest", "--diff"], "1 passed, 9 deselected"
                )
                if turn:
                    results["baseline"][index].append(baseline)
                    results["unchanged"][index].append(unchanged)
                    results["run edit"][index].append(changed)
                    results["diff edit"][index].append(direct)
    for name, (old, new) in results.items():
        a, b = median(old), median(new)
        print(f"{name:10}  {a:.3f}s -> {b:.3f}s  time saved {1 - b / a:+.1%}")


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("before", type=Path, help="Python executable with the reference build")
    parser.add_argument("after", type=Path, help="Python executable with the candidate build")
    parser.add_argument("--rounds", type=int, default=5)
    parser.add_argument("--extra-files", type=int, default=10_000)
    options = parser.parse_args()
    if options.rounds < 1 or options.extra_files < 0:
        parser.error("Use at least one round and a non-negative number of extra files")
    with TemporaryDirectory() as project:
        compare(
            options.before.absolute(),
            options.after.absolute(),
            Path(project),
            options.extra_files,
            options.rounds,
        )

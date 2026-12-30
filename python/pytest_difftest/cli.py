"""CLI commands for pytest-difftest."""

from __future__ import annotations

import argparse
import sys
import tempfile
from pathlib import Path
from typing import Any


def _is_remote_url(path: str) -> bool:
    """Check if a path is a remote URL (s3://, file://)."""
    return path.startswith("s3://") or path.startswith("file://")


def _resolve_inputs(inputs: list[str], temp_dir: Path, output: Path | str) -> list[str]:
    """Resolve all shards before merging. An empty prefix is a missing input."""
    from pytest_difftest._storage_ops import download_remote_databases

    local_paths: list[str] = []
    for index, value in enumerate(inputs):
        if _is_remote_url(value):
            files = download_remote_databases(value, temp_dir / str(index), exclude=output)
            print(f"Downloaded {len(files)} database(s) from {value}")
        elif Path(value).is_dir():
            files = sorted(p for p in Path(value).glob("*.db") if p.resolve() != output)
            print(f"Found {len(files)} database(s) in {value}")
        elif Path(value).is_file():
            files = [Path(value)]
        else:
            raise FileNotFoundError(f"Input not found: {value}")
        if not files:
            raise ValueError(f"No .db files found in {value}")
        local_paths.extend(str(p) for p in files)

    return local_paths


def merge_databases(output: str, inputs: list[str], *, expected_commit: str | None = None) -> int:
    """Merge a fresh snapshot and publish it only after every input succeeds."""
    from pytest_difftest._core import PytestDiffDatabase
    from pytest_difftest._storage_ops import upload_to_remote
    from pytest_difftest.storage.local import LocalStorage

    if not inputs:
        print("Error: At least one input database required", file=sys.stderr)
        return 1

    destination = None if _is_remote_url(output) else Path(output).resolve()
    try:
        # Keep the staged output on the destination filesystem for atomic replacement.
        parent = destination.parent if destination else None
        with tempfile.TemporaryDirectory(dir=parent) as temp:
            target = destination or output
            if output.startswith("file://"):
                target = LocalStorage(output).root
            local_inputs = _resolve_inputs(inputs, Path(temp), target)
            staged = Path(temp) / "merged.db"
            db = PytestDiffDatabase(str(staged))
            try:
                _check_merge_commit_consistency(db, local_inputs, expected_commit)
                total_baselines = 0
                total_tests = 0
                for input_path in local_inputs:
                    result = db.merge_baseline_from(input_path)
                    total_baselines += result.baseline_count
                    total_tests += result.test_execution_count
            finally:
                db.close()
            del db  # Release SQLite's file handle before replacing the output.
            if destination:
                staged.replace(destination)
            else:
                upload_to_remote(output, staged)
                print(f"Uploaded merged database to {output}")
            print(f"Total: {total_baselines} baselines and {total_tests} test executions")
        return 0
    except Exception as exc:
        print(f"Error: Failed to merge baselines: {exc}", file=sys.stderr)
        return 1


def _check_merge_commit_consistency(
    db: Any, inputs: list[str], expected_commit: str | None
) -> None:
    """When pinned, every input must have the expected commit, including cached shards."""
    from pytest_difftest._storage_ops import check_expected_commit

    commits: dict[str, list[str]] = {}
    for input_path in inputs:
        commit = db.get_external_metadata(input_path, "baseline_commit")
        check_expected_commit(commit, expected_commit)
        if commit:
            commits.setdefault(commit, []).append(Path(input_path).name)

    if len(commits) > 1:
        details = ", ".join(f"{sha[:8]}({len(files)} files)" for sha, files in commits.items())
        print(
            f"Warning: Merging baselines from different commits: {details}. "
            "This may cause inconsistent test selection.",
            file=sys.stderr,
        )


def inspect_database(db_path: str, test: str | None, file: str | None) -> int:
    """Inspect a pytest-difftest database for diagnostic purposes.

    Args:
        db_path: Path to the pytest-difftest database.
        test: If set, show files this test depends on.
        file: If set, show tests that depend on this file.

    Returns:
        Exit code (0 for success, 1 for failure).
    """
    from pytest_difftest._core import PytestDiffDatabase

    if not Path(db_path).exists():
        print(f"Error: Database not found: {db_path}", file=sys.stderr)
        return 1

    db = PytestDiffDatabase(db_path)

    if test:
        files = db.get_test_dependencies(test)
        print(f"Test: {test}")
        print(f"Depends on {len(files)} file(s):")
        for f in files:
            print(f"  {f}")
    elif file:
        tests = db.get_file_dependents(file)
        print(f"File: {file}")
        print(f"Depended on by {len(tests)} test(s):")
        for t in tests:
            print(f"  {t}")
    else:
        # Summary mode
        stats = db.get_stats()
        print(f"Database: {db_path}")
        print(f"  Tests:        {stats.get('test_count', 0)}")
        print(f"  Files:        {stats.get('file_count', 0)}")
        print(f"  Fingerprints: {stats.get('fingerprint_count', 0)}")
        print(f"  Baselines:    {stats.get('baseline_count', 0)}")
        commit = db.get_metadata("baseline_commit")
        if commit:
            print(f"  Commit:       {commit[:10]}")
        scope = db.get_metadata("baseline_scope")
        if scope:
            print(f"  Scope:        {scope}")

    db.close()
    return 0


def main() -> int:
    """Main entry point for pytest-difftest CLI."""
    if sys.argv[1:2] == ["run"]:
        from pytest_difftest._run import run

        return run(sys.argv[2:])

    parser = argparse.ArgumentParser(
        prog="pytest-difftest",
        description="pytest-difftest command line tools",
    )
    subparsers = parser.add_subparsers(dest="command", help="Available commands")
    subparsers.add_parser(
        "run", help="Run pytest --diff [pytest args], skipping startup for an empty selection"
    )

    # merge command
    merge_parser = subparsers.add_parser(
        "merge",
        help="Merge multiple pytest-difftest databases into one",
        description="Merge multiple pytest-difftest databases into one. "
        "Output can be a local path or a remote URL (s3://...). "
        "Inputs can be local files, local directories, or remote URLs "
        "(prefix ending with / downloads all .db files). "
        "Usage: pytest-difftest merge output.db input1.db input2.db "
        "or: pytest-difftest merge s3://bucket/baseline.db s3://bucket/run-123/",
    )
    merge_parser.add_argument(
        "output",
        help="Output destination: local path or remote URL (e.g. s3://bucket/baseline.db)",
    )
    merge_parser.add_argument(
        "inputs",
        nargs="+",
        help="Input sources: local files, local directories (collects all .db files), "
        "or remote URLs (prefix ending with / downloads all .db files)",
    )

    merge_parser.add_argument(
        "--expected-commit",
        help="Require every input baseline to have this exact Git commit SHA",
    )

    # inspect command
    inspect_parser = subparsers.add_parser(
        "inspect",
        help="Inspect baseline database contents",
        description="Inspect a pytest-difftest database. "
        "Shows summary statistics, test dependencies, or file dependents.",
    )
    inspect_parser.add_argument("db_path", help="Path to the pytest-difftest database")
    inspect_parser.add_argument("--test", help="Show files this test depends on")
    inspect_parser.add_argument("--file", help="Show tests that depend on this file")

    args = parser.parse_args()

    if args.command is None:
        parser.print_help()
        return 0

    if args.command == "merge":
        return merge_databases(args.output, args.inputs, expected_commit=args.expected_commit)

    if args.command == "inspect":
        return inspect_database(args.db_path, args.test, args.file)

    return 0


if __name__ == "__main__":
    sys.exit(main())

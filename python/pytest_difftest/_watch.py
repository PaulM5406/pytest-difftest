"""Optional whole-suite invalidation for inputs outside per-test coverage."""

from __future__ import annotations

import hashlib
import json
import sys
from pathlib import Path
from typing import TYPE_CHECKING

if TYPE_CHECKING:
    import pytest


# A change in one of these built-in options can turn a passing file into
# a failing one without a change to any of its source lines.
_EXECUTION_OPTIONS = {
    "assertmode",
    "doctest_ignore_import_errors",
    "doctestglob",
    "doctestmodules",
    "importmode",
    "noconftest",
    "pythonwarnings",
    "runxfail",
    "strict",
    "strict_config",
    "strict_markers",
}


def selection_digest(config: pytest.Config) -> str:
    """Include project collection settings, without writing option values to disk."""
    # pytest parses its own options before loading initial conftests. Projects
    # can add options at that point, e.g. to generate more parametrized cases.
    initial = vars(getattr(config, "known_args_namespace"))
    options = {
        k: v for k, v in vars(config.option).items() if k not in initial or k in _EXECUTION_OPTIONS
    }
    settings = {
        "options": options,
        "warnings": sys.warnoptions,
        "ini": hashlib.sha256(config.inipath.read_bytes()).hexdigest() if config.inipath else None,
        "overrides": config.getoption("override_ini", default=[]),
        "inputs": watch_digest(config.rootpath, config.getini("diff_watch")),
    }
    return hashlib.sha256(json.dumps(settings, sort_keys=True, default=str).encode()).hexdigest()


def watch_digest(root: Path, patterns: list[str]) -> str:
    """Hash both paths and contents to detect additions, renames and deletions."""
    if not patterns:
        return ""
    files = set()
    for pattern in patterns:
        if Path(pattern).is_absolute() or ".." in Path(pattern).parts:
            raise ValueError(f"diff_watch must be relative to the project root: {pattern}")
        for path in root.glob(pattern):
            if path.is_file():
                path.resolve().relative_to(root.resolve())
                files.add(path)
    digest = hashlib.sha256(json.dumps(sorted(patterns)).encode())
    for path in sorted(files):
        digest.update(path.relative_to(root).as_posix().encode())
        digest.update(b"\0")
        digest.update(hashlib.sha256(path.read_bytes()).digest())
    return digest.hexdigest()

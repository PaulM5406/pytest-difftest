"""Optional whole-suite invalidation for inputs outside per-test coverage."""

from __future__ import annotations

import hashlib
import json
import os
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


def _tracked_paths(config: pytest.Config, root: Path) -> bool:
    """Only approve requests for paths the Rust source scan can see."""
    if not {".*", "node_modules"}.issubset(config.getini("norecursedirs")):
        return False
    options = getattr(config, "known_args_namespace")
    for arg in options.file_or_dir or config.getini("testpaths"):
        path = config.invocation_params.dir / arg
        parts = path.resolve(strict=True).relative_to(root).parts
        if any(part.startswith(".") or part == "node_modules" for part in parts):
            return False
        if path.is_file() and path.suffix != ".py":
            return False
    return True


def static_collection(config: pytest.Config, watched: tuple[str, ...]) -> bool:
    """Exclude collection inputs that are unavailable until after conftest imports."""
    if watched != tuple(config.getini("diff_watch")):
        return False
    initial = vars(getattr(config, "known_args_namespace"))
    if vars(config.option).keys() - initial.keys() and not config.getini("diff_static_options"):
        return False
    return all(
        getattr(hook.function, "__module__", "") in {"_pytest.python", "_pytest.doctest"}
        for hook in config.pluginmanager.hook.pytest_collect_file.get_hookimpls()
    )


def request_digest(config: pytest.Config, args: list[str]) -> str:
    """Identify a repeat invocation using only inputs available before conftest imports."""
    import pytest

    options = getattr(config, "known_args_namespace")
    if any(
        getattr(options, name, False)
        for name in (
            "collectonly",
            "help",
            "version",
            "lf",
            "pyargs",
            "cacheclear",
            "cacheshow",
            "collect_in_virtualenv",
            "xmlpath",
            "log_file",
            "debug",
            "doctestmodules",
            "doctestglob",
            "stepwise",
        )
    ):
        return ""
    if os.getenv("PYTEST_PLUGINS"):
        return ""
    # Keep raw pytest arguments, including ini addopts, PYTEST_ADDOPTS and
    # options registered later by a project's conftest. Store only their hash.
    remaining = iter(args)
    invocation = []
    for arg in remaining:
        if arg in {"--diff", "--diff-baseline", "--diff-force", "--diff-upload", "--diff-v"}:
            continue
        flag, equals, _ = arg.partition("=")
        if flag in {"--diff-remote", "--diff-expected-commit"}:
            if not equals:
                next(remaining, None)
            continue
        if arg == "-p" and (module := next(remaining, "")).startswith("no:"):
            invocation.extend((arg, module))
            continue
        if arg.startswith(("@", "-p")) or arg == "--":
            return ""
        invocation.append(arg)
    try:
        root = config.rootpath.resolve()
        if config.getini("log_file") or not _tracked_paths(config, root):
            return ""
        ini = config.inipath
        request = {
            "args": invocation,
            "cwd": config.invocation_params.dir.resolve().relative_to(root).as_posix(),
            "ini": ini.resolve().relative_to(root).as_posix() if ini else None,
            "ini_hash": hashlib.sha256(ini.read_bytes()).hexdigest() if ini else None,
            "inputs": watch_digest(root, config.getini("diff_watch")),
            "warnings": sys.warnoptions,
            "pytest": pytest.__version__,
            "plugins": sorted(
                (dist.project_name, dist.version)
                for _, dist in config.pluginmanager.list_plugin_distinfo()
            ),
        }
    except (OSError, ValueError, RuntimeError):
        return ""
    return hashlib.sha256(json.dumps(request, sort_keys=True).encode()).hexdigest()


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

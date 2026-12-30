"""Opt-in early exit for a repeat selection with no affected tests."""

from __future__ import annotations

import logging

import pytest

from pytest_difftest import _core
from pytest_difftest._config import database_path, remote_location
from pytest_difftest._storage_ops import init_storage
from pytest_difftest._watch import request_digest
from pytest_difftest.plugin import BASELINE_FORMAT, PYTHON_VERSION

logger = logging.getLogger("pytest_difftest")


def _unaffected(config: pytest.Config, args: list[str]) -> int:
    options = getattr(config, "known_args_namespace")
    request = request_digest(config, args)
    if not request:
        return 0
    path = database_path(config)
    url, key = remote_location(config, options.diff_remote)
    if url:
        # Inspect the cache copy. A bad pytest argument or a broken conftest
        # must not replace the developer's local baseline before validation.
        path = path.with_name(f"remote_{path.name}")
        init_storage(None, url).download(key, path)
    if not path.is_file():
        return 0
    required = {
        "baseline_request": request,
        "baseline_format": BASELINE_FORMAT,
        "baseline_python": PYTHON_VERSION,
        "baseline_failed_nodeids": "[]",
        "baseline_partial_files": "[]",
        "baseline_untracked_files": "[]",
    }
    if options.diff_expected_commit is not None:
        if not options.diff_expected_commit:
            return 0
        required["baseline_commit"] = options.diff_expected_commit
    return _core.unchanged_test_count(str(path), str(config.rootpath), required)


class _Preflight:
    count = 0
    invalid_mode = False

    @pytest.hookimpl(tryfirst=True)
    def pytest_load_initial_conftests(self, early_config: pytest.Config, args: list[str]) -> None:
        options = getattr(early_config, "known_args_namespace")
        if not getattr(options, "diff", False):
            return
        self.invalid_mode = options.diff_baseline or options.diff_force or options.diff_upload
        if not self.invalid_mode:
            try:
                self.count = _unaffected(early_config, args)
            except Exception as exc:
                # Normal pytest selection owns diagnostics for failed downloads
                # and mismatched commit pins.
                logger.debug("Early selection unavailable: %s", exc)
                return
        if self.invalid_mode or self.count:
            # Finish parsing normally. Raising here trips pytest 7's hook wrapper.
            # Neither exit path needs to parse options defined by the conftest.
            options.noconftest = True
            args[:] = ["--noconftest"]

    @pytest.hookimpl(tryfirst=True)
    def pytest_cmdline_main(self) -> int | None:
        if self.invalid_mode:
            raise pytest.UsageError("pytest-difftest run cannot build or upload a baseline")
        if not self.count:
            return None
        print(f"pytest-difftest: No affected tests ({self.count} recorded). Skipped collection.")
        return 0


def run(args: list[str]) -> int:
    if args[:1] == ["--"]:
        args = args[1:]
    return int(pytest.main(["--diff", *args], plugins=[_Preflight()]))

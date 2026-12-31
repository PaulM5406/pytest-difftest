"""
Main pytest plugin for pytest-difftest

This module integrates with pytest to provide intelligent test selection
based on code changes.
"""

from __future__ import annotations

import json
import logging
import sys
import time
from collections.abc import Iterator
from pathlib import Path
from typing import Any

import pytest

from pytest_difftest._collection import CacheTracker, CollectionTracker
from pytest_difftest._config import (
    check_scope_mismatch,
    database_path,
    get_config_value,
    get_scope_paths,
    get_workerinput,
    relative_scope_paths,
    remote_location,
)
from pytest_difftest._git import clean_revision, get_git_commit_sha
from pytest_difftest._storage_ops import (
    check_expected_commit,
    download_and_import_baseline,
    upload_baseline,
)
from pytest_difftest._watch import request_digest, selection_digest, static_collection
from pytest_difftest._xdist import is_xdist_worker

# Rebuild snapshots created with older fingerprint and completeness rules.
BASELINE_FORMAT = "5"
_COLLECTION = pytest.StashKey[CollectionTracker]()
_REQUEST = pytest.StashKey[tuple[str, tuple[str, ...]]]()
PYTHON_VERSION = ".".join(map(str, sys.version_info[:3]))
# The collector revisits every file it has seen on each flush. Bound that
# work independently of DB batches, including when tests fail.
_COLLECTOR_RESET_INTERVAL = 32

logger = logging.getLogger("pytest_difftest")

# Coverage module will be imported when needed (not at module level)
# to avoid caching None if not installed during initial import

# Rust core will be imported when built with maturin
try:
    from pytest_difftest import _core
except ImportError:
    _core = None  # type: ignore[assignment]  # Allow import before building


class PytestDiffPlugin:
    """Main plugin class for pytest-difftest"""

    def __init__(self, config: pytest.Config) -> None:
        self.config: pytest.Config = config
        self.verbose: bool = config.getoption("--diff-v", False)

        # Configure logging before any log calls
        if not logger.handlers:
            handler = logging.StreamHandler(sys.stdout)
            handler.setFormatter(logging.Formatter("%(message)s"))
            logger.addHandler(handler)
            logger.propagate = False
        logger.setLevel(logging.DEBUG if self.verbose else logging.INFO)

        self.baseline: bool = config.getoption("--diff-baseline", False)
        self.force: bool = config.getoption("--diff-force", False)
        diff_flag: bool = config.getoption("--diff", False)
        self.enabled: bool = diff_flag or self.baseline
        if self.baseline and diff_flag:
            logger.warning(
                "Both --diff and --diff-baseline provided;"
                " --diff-baseline takes precedence (--diff will be ignored)"
            )
        self.upload: bool = config.getoption("--diff-upload", False)

        # xdist role detection (must be done early, before enabling checks)
        self.is_worker = is_xdist_worker(config)

        if not self.enabled:
            return

        if _core is None:
            raise ImportError(
                "pytest-difftest Rust core not found. Please install with: pip install pytest-difftest"
            )

        # Remote storage configuration
        self.remote_url, self.remote_key = remote_location(
            config, config.getoption("--diff-remote")
        )
        self.expected_commit = config.getoption("--diff-expected-commit")
        if self.upload and not (self.baseline and self.remote_url):
            raise pytest.UsageError("--diff-upload requires --diff-baseline and a remote URL")
        self.storage: Any = None

        # Initialize components - store database in pytest cache folder
        self.db_path = database_path(config)
        self.db_path.parent.mkdir(parents=True, exist_ok=True)
        self.db: _core.PytestDiffDatabase | None = None
        self.cov: Any = None
        self._tests_since_reset = 0
        self.fp_cache: _core.FingerprintCache | None = (
            None  # Fingerprint cache for avoiding re-parsing
        )
        self.deselected_items: list[Any] = []
        self._early_diff_data: dict[str, set[str]] | None = None
        self._collected: set[str] = set()
        self._saved: set[str] = set()
        self._failed: set[str] = set()
        self._worker_error = False
        self._tracking_incomplete = self.baseline and _COLLECTION not in config.stash
        self._shared_calls: dict[str, set[tuple[int, str]]] = {}
        self._shared_blocks: dict[str, set[int]] = {}
        self._loaded_files: set[str] = set()
        self._cache_tracker = CacheTracker(config.rootpath)
        self._tracking_fixture = False
        self._test_file = ""
        self._started = 0.0
        self._watch_digest = ""

        # Get Python version for environment tracking
        self.python_version = PYTHON_VERSION

        # Batch writing for test executions
        self.test_execution_batch: list[tuple[str, list[Any], float, bool]] = []
        self.batch_size: int = get_config_value(config, "batch-size", "batch_size", 20)

        # Cache size for fingerprints (configurable for large codebases)
        self.cache_max_size: int = get_config_value(config, "cache-size", "cache_size", 100_000)

        # pytest's test file patterns (e.g. ["test_*.py", "*_test.py"])
        self._python_files: list[str] = config.getini("python_files")

        # Get pytest invocation scope
        self.scope_paths: list[str] = get_scope_paths(config)
        if self.verbose or getattr(config.option, "verbose", 0) >= 2:
            logger.debug("Scope paths: %s", self.scope_paths)

    def _is_test_file(self, rel_path: str) -> bool:
        """Check if a relative path is a test file per pytest's ``python_files`` config.

        Uses the same glob patterns pytest uses for test discovery (default:
        ``test_*.py`` and ``*_test.py``), so custom ``python_files`` settings
        in ``pyproject.toml`` / ``pytest.ini`` are respected.
        """
        from fnmatch import fnmatch

        filename = rel_path.replace("\\", "/").rsplit("/", 1)[-1]
        return any(fnmatch(filename, pat) for pat in self._python_files)

    def _run_early_diff_analysis(self, config: pytest.Config) -> None:
        """Select once on the controller, including for incremental baselines."""
        if self.db is None or self.force or config.option.collectonly and self.baseline:
            return

        try:
            if (
                check_scope_mismatch(self.db, config, self.scope_paths, self.baseline)
                and self.baseline
            ):
                return
            if (
                self.db.get_metadata("baseline_format") != BASELINE_FORMAT
                or self.db.get_metadata("baseline_python") != self.python_version
            ):
                logger.info("pytest-difftest: No compatible, complete baseline. Running all tests.")
                self.force = True
                return
            if self.db.get_metadata("watch_digest") != self._watch_digest:
                logger.info("pytest-difftest: Watched inputs changed. Running all tests.")
                return
            if json.loads(self.db.get_metadata("baseline_untracked_files") or "[]"):
                logger.info("pytest-difftest: Dependencies outside the scan. Running all tests.")
                return

            start = time.monotonic()
            changed = _core.detect_changes(
                str(self.db_path), str(config.rootpath), self.scope_paths
            )
            if changed.requires_full_run or self._shared_code_changed(changed):
                logger.info(
                    "pytest-difftest: Cannot narrow selection for modified files. Running all tests."
                )
                return

            # An AST can contain invalid control flow (e.g. break outside a
            # loop). A syntax error in an unused function still breaks imports.
            for name in changed.modified:
                path = config.rootpath / name
                compile(path.read_bytes(), str(path), "exec", dont_inherit=True)

            recorded = set(self.db.get_recorded_tests())
            failed = set(json.loads(self.db.get_metadata("baseline_failed_nodeids") or "[]"))
            collected = set(json.loads(self.db.get_metadata("baseline_collected_nodeids") or "[]"))
            valid = (recorded & collected) - failed
            affected = (
                set(self.db.get_affected_tests(changed.changed_blocks))
                if changed.changed_blocks
                else set()
            )
            modified = set(changed.modified)
            mode = "Incremental baseline" if self.baseline else "Selection"
            if modified:
                logger.info("pytest-difftest: %s — %s modified files", mode, len(modified))
            else:
                logger.info("pytest-difftest: %s — No changes detected", mode)

            # A partial collection (e.g. file.py::test_a) cannot prove a whole
            # file is unaffected. Only skip the exact test IDs in such files.
            ignored_files: set[str] = set()
            if not self.baseline:
                ignored_files = {nid.partition("::")[0] for nid in valid}
                ignored_files.difference_update(modified)
                ignored_files.difference_update(
                    nid.partition("::")[0] for nid in (collected - valid) | affected
                )
                ignored_files.difference_update(
                    json.loads(self.db.get_metadata("baseline_partial_files") or "[]")
                )
                ignored_files.difference_update(self._explicit_paths(config))

            whole_files = ignored_files | modified
            deselected_tests = {
                nid for nid in valid - affected if nid.partition("::")[0] not in whole_files
            }
            self._early_diff_data = {
                "ignored_files": ignored_files,
                "deselected_tests": deselected_tests,
            }
            logger.debug(
                "Early diff analysis in %.3fs: %s files skipped, %s tests deselected",
                time.monotonic() - start,
                len(ignored_files),
                len(deselected_tests),
            )
        except Exception as e:
            logger.warning("pytest-difftest: Selection failed, running all tests: %s", e)
            self._early_diff_data = None
            self.force = True

    def _shared_code_changed(self, changed: _core.ChangedFiles) -> bool:
        if not changed.modified or self.db is None:
            return False
        files = set(json.loads(self.db.get_metadata("baseline_shared_files") or "[]"))
        if files.intersection(changed.modified):
            return True
        blocks = json.loads(self.db.get_metadata("baseline_shared_blocks") or "{}")
        return any(
            not set(sums).isdisjoint(blocks.get(path, ()))
            for path, sums in changed.changed_blocks.items()
        )

    @staticmethod
    def _explicit_paths(config: pytest.Config, *, partial_only: bool = False) -> set[str]:
        root = config.rootpath.resolve()
        paths = set()
        for arg in config.args:
            path, separator, _ = arg.partition("::")
            if partial_only and not separator:
                continue
            resolved = (config.invocation_params.dir / path).resolve()
            if resolved.is_relative_to(root):
                paths.add(resolved.relative_to(root).as_posix())
        return paths

    @staticmethod
    def _format_size(size_bytes: int) -> str:
        """Format a byte count as a human-readable string."""
        size: float = float(size_bytes)
        for unit in ("B", "KB", "MB", "GB"):
            if size < 1024:
                return f"{size:.1f} {unit}" if unit != "B" else f"{int(size)} B"
            size /= 1024
        return f"{size:.1f} TB"

    def _flush_test_batch(self) -> None:
        """Flush batched test executions to database"""
        if not self.test_execution_batch or self.db is None:
            return

        batch_len = len(self.test_execution_batch)
        logger.debug("pytest-difftest: Saving %s test executions to DB...", batch_len)
        flush_start = time.time()
        self.db.save_test_executions(self.test_execution_batch, self.python_version)
        self._saved.update(entry[0] for entry in self.test_execution_batch)
        elapsed = time.time() - flush_start
        logger.debug("pytest-difftest: Saved %s test executions to DB in %.3fs", batch_len, elapsed)
        self.test_execution_batch = []

    def pytest_configure(self, config: pytest.Config) -> None:
        """Initialize database and coverage collector"""
        if getattr(config.option, "verbose", 0) >= 2:
            logger.debug("PytestDiffPlugin.pytest_configure called, enabled=%s", self.enabled)

        if not self.enabled:
            return

        workerinput = get_workerinput(config)
        if self.is_worker:
            self._early_diff_data = workerinput.get("pytest_difftest_selection")
            if not self.baseline:
                return
            self.db_path = Path(workerinput.get("pytest_difftest_db_path", self.db_path))

        try:
            self.db = _core.PytestDiffDatabase(str(self.db_path))
        except Exception as exc:
            # A locked database can still be valid. Never unlink it on open errors.
            pytest.exit(f"pytest-difftest: Could not open {self.db_path}: {exc}", returncode=1)

        if not self.is_worker:
            if not self.baseline:
                try:
                    if self.remote_url:
                        self.storage = download_and_import_baseline(
                            self.storage,
                            self.remote_url,
                            self.remote_key,
                            self.db,
                            self.db_path,
                            str(config.rootpath),
                            logger,
                            expected_commit=self.expected_commit,
                        )
                    check_expected_commit(
                        self.db.get_metadata("baseline_commit"), self.expected_commit
                    )
                except Exception as exc:
                    pytest.exit(f"pytest-difftest: Cannot use baseline: {exc}", returncode=1)

            self._watch_digest = selection_digest(config)
            self._run_early_diff_analysis(config)
            if self.baseline and not config.option.collectonly:
                # A crash during batched writes must invalidate the entire snapshot.
                self.db.set_metadata("baseline_format", "building")
                self.db.set_metadata("remote_baseline_etag", "")
                # Fingerprint the inputs before testing them. A second hash pass
                # at the end prevents publishing edits made during the run.
                root = str(config.rootpath)
                self._baseline_commit = get_git_commit_sha(root)
                started = time.monotonic()
                self._baseline_count = _core.save_baseline(
                    str(self.db_path), root, self.verbose, self.scope_paths, self.force
                )
                self._snapshot_duration = time.monotonic() - started

        if self.baseline and not config.option.collectonly:
            self.fp_cache = _core.FingerprintCache(self.cache_max_size)
            self._init_coverage(config)

    def _init_coverage(self, config: pytest.Config) -> None:
        """Initialize coverage collector."""
        import coverage

        cov_start = time.time()
        # "source" makes get_data() scan the project after every test. Recent
        # coverage versions also treat literal brackets as a glob in "source".
        # For special paths use coverage's defaults and let Rust filter by root.
        root = config.rootpath.resolve()
        # coverage.py reports resolved filenames even when pytest uses a junction.
        self._coverage_root = root
        prefix = Path(sys.prefix).resolve()
        local_env = root in prefix.parents
        use_glob = not any(char in str(prefix if local_env else root) for char in "*?[]")
        self.cov = coverage.Coverage(
            data_file=None,  # Don't save coverage data
            branch=False,
            config_file=False,
            include=[str(root / "*")] if use_glob else None,
            # An explicit include overrides coverage's default exclusion of site-packages.
            omit=[str(prefix / "*")] if use_glob and local_env else None,
        )
        config.add_cleanup(self._reset_coverage)
        logger.debug("Coverage initialized in %.3fs", time.time() - cov_start)

    def pytest_ignore_collect(self, collection_path: Path, config: pytest.Config) -> bool | None:
        """Skip collecting test files that are known and unaffected by changes.

        This avoids importing and parsing test files that would be deselected
        later in pytest_collection_modifyitems, saving significant time on
        large codebases.
        """
        if self.baseline or not self._early_diff_data:
            return None

        # Only consider .py files
        if collection_path.suffix != ".py":
            return None

        # Never skip conftest.py or __init__.py
        name = collection_path.name
        if name in ("conftest.py", "__init__.py"):
            return None

        try:
            rel = collection_path.relative_to(config.rootpath).as_posix()
        except ValueError:
            return None

        if rel in self._early_diff_data["ignored_files"] and self._is_test_file(rel):
            return True

        return None

    @pytest.hookimpl(tryfirst=True)
    def pytest_collection_modifyitems(self, config: pytest.Config, items: list[Any]) -> None:
        """Remember the unfiltered collection before applying -k, -m or --diff."""
        if self.baseline and (
            not self.is_worker or get_workerinput(config).get("workerid") == "gw0"
        ):
            self._collected = {item.nodeid for item in items}
        if self._early_diff_data is None:
            return

        deselected_tests = self._early_diff_data["deselected_tests"]
        selected = []
        self.deselected_items = []
        for item in items:
            if item.nodeid in deselected_tests:
                self.deselected_items.append(item)
            else:
                selected.append(item)

        items[:] = selected
        logger.info("  Running %s affected tests", len(selected))
        logger.info("  Skipping %s unaffected tests", len(self.deselected_items))
        if self.deselected_items:
            config.hook.pytest_deselected(items=self.deselected_items)

    def pytest_collection_finish(self, session: pytest.Session) -> None:
        self._finish_tracking()
        if self.cov is not None:
            if self._cache_tracker.start():
                self.config.add_cleanup(lambda: self._cache_tracker.stop())
            self._loaded_files = {
                self._cache_tracker.resolve_filename(name)
                for module in list(sys.modules.values())
                if isinstance(name := getattr(module, "__file__", None), str)
            }

    def _finish_tracking(self) -> None:
        if _COLLECTION in self.config.stash:
            tracker = self.config.stash[_COLLECTION]
            tracker.stop()
            self._merge_calls(tracker.calls())
            del self.config.stash[_COLLECTION]

    def _merge_calls(self, observed: dict[str, set[tuple[int, str]]]) -> None:
        for path, calls in observed.items():
            self._shared_calls.setdefault(path, set()).update(calls)

    def _merge_blocks(self, observed: dict[str, set[int]]) -> None:
        for path, sums in observed.items():
            self._shared_blocks.setdefault(path, set()).update(sums)

    @pytest.hookimpl(hookwrapper=True)
    def pytest_fixture_setup(self, fixturedef: pytest.FixtureDef) -> Iterator[None]:
        """A shared fixture only executes in the first test that requests it."""
        if self.cov is None or fixturedef.scope == "function" or self._tracking_fixture:
            yield
            return
        tracker = CollectionTracker(self.config.rootpath)
        self._tracking_fixture = tracker.start()
        if not self._tracking_fixture:
            self._tracking_incomplete = True
        try:
            yield
        finally:
            self._tracking_fixture = False
            tracker.stop()
            self._merge_calls(tracker.calls())

    @pytest.hookimpl(tryfirst=True)
    def pytest_runtest_protocol(self, item: pytest.Item, nextitem: pytest.Item | None) -> None:
        """Measure setup, the test body and teardown as one execution."""
        if self.cov is not None:
            self._test_file = self._cache_tracker.resolve_filename(str(item.path))
            self._cache_tracker.observed.clear()
            self._started = time.monotonic()
            self.cov.start()

    def pytest_runtest_logreport(self, report: pytest.TestReport) -> None:
        """Use final pytest outcomes, including setup errors, xfails and strict xpasses."""
        if not self.baseline:
            return
        if report.failed:
            self._failed.add(report.nodeid)
        # An xdist controller receives reports but doesn't run the tests.
        if report.when != "teardown" or not self._test_file:
            return
        self.cov.stop()
        try:
            # Even a failed test can warm a cache used by the next test.
            self._record_test(report.nodeid)
        finally:
            self._test_file = ""

    def _take_coverage(self) -> dict[str, list[int]]:
        """Drain this test's lines while retaining the collector's file filters."""
        data = self.cov.get_data()
        files = data.measured_files()
        try:
            return {
                filename: lines
                for filename in files
                if filename.endswith(".py") and (lines := data.lines(filename))
            }
        finally:
            # Some coverage.py versions reset the file index on erase() but
            # retain its SQLite rows in memory. Drop those rows first.
            purge = getattr(data, "purge_files", None)
            if purge is not None and files:
                purge(files)
            self._tests_since_reset += 1
            if purge is None or self._tests_since_reset >= _COLLECTOR_RESET_INTERVAL:
                self._reset_coverage(data)
            else:
                data.erase()

    def _reset_coverage(self, data: Any = None) -> None:
        if not self._tests_since_reset:
            return
        if data is None:
            data = self.cov.get_data()
        self.cov.erase()
        # Some coverage.py versions keep every old data object until exit.
        # Release its in-memory SQLite connection while we still have it.
        if (close := getattr(data, "close", None)) is not None:
            close(force=True)
        self._tests_since_reset = 0

    def _record_test(self, nodeid: str) -> None:
        duration = time.monotonic() - self._started
        root = str(self._coverage_root)
        coverage_map = self._take_coverage()
        fingerprints, untracked_cache = _core.process_coverage_with_shared(
            coverage_map,
            root,
            self._test_file,
            self.verbose,
            self.fp_cache,
            self._cache_tracker.observed,
        )
        if not fingerprints and self._test_file.endswith(".py"):
            # A skip in setup may not execute any lines from the test module.
            fingerprints = [_core.calculate_fingerprint(self._test_file, root)]
        if fingerprints:
            if untracked_cache or not self._loaded_files.issuperset(coverage_map):
                # Only the first consumer executes a lazy initializer or a
                # cached body. Line coverage cannot separate its callees
                # from the other blocks executed by that test.
                self._loaded_files.update(coverage_map)
                self._merge_blocks({fp.filename: set(fp.checksums) for fp in fingerprints})
            if nodeid in self._failed:
                return
            self.test_execution_batch.append((nodeid, fingerprints, duration, False))
            if len(self.test_execution_batch) >= self.batch_size:
                self._flush_test_batch()

    @pytest.hookimpl(optionalhook=True)
    def pytest_testnodedown(self, node: Any, error: object) -> None:
        if not self.baseline:
            return
        output = getattr(node, "workeroutput", {})
        if error or "difftest_saved" not in output:
            self._worker_error = True
            return
        self._saved.update(output["difftest_saved"])
        self._collected.update(output["difftest_collected"])
        self._merge_calls(output["difftest_shared_calls"])
        self._merge_blocks(output["difftest_shared_blocks"])
        self._tracking_incomplete |= output["difftest_incomplete"]

    def _save_baseline(self, scheduled: int, exitstatus: int) -> None:
        assert self.db is not None
        start = time.monotonic()
        root = str(self.config.rootpath)
        changed = _core.detect_changes(str(self.db_path), root, self.scope_paths)
        if (
            changed.has_changes()
            or get_git_commit_sha(root) != self._baseline_commit
            or selection_digest(self.config) != self._watch_digest
        ):
            raise ValueError("Inputs changed during baseline generation. Rebuild the baseline.")
        # A previous record can outlive a failure, -x, -k, or a narrower
        # invocation. Only reuse records proven valid for this snapshot.
        reused = self._early_diff_data["deselected_tests"] if self._early_diff_data else set()
        valid = ((self._saved | reused) & self._collected) - self._failed
        # A filtered shard can share a file with other shards. Keep the full
        # collection, but never let stale records override another shard's data.
        self.db.retain_test_executions(list(valid), self.python_version)
        # Resolve source line numbers while they still correspond to this
        # snapshot. After an edit, only checksums are stable across line shifts.
        observed = _core.shared_checksums(
            root, {path: list(calls) for path, calls in self._shared_calls.items()}
        )
        files = {path for path, checksums in observed.items() if not checksums}
        self._merge_blocks({path: set(sums) for path, sums in observed.items() if sums})
        if reused & valid:
            files.update(json.loads(self.db.get_metadata("baseline_shared_files") or "[]"))
            previous = json.loads(self.db.get_metadata("baseline_shared_blocks") or "{}")
            self._merge_blocks(previous)
        partial = self._explicit_paths(self.config, partial_only=True)
        if self.config.getoption("lf", default=False) or (
            self.config.option.pyargs and any("::" in arg for arg in self.config.args)
        ):
            # --lf can prune siblings before collection. --pyargs resolves
            # dotted names to files that cannot be inferred from argv alone.
            partial.update(node.partition("::")[0] for node in self._collected)
        observed_paths = (
            files | set(self._shared_blocks) | {nid.partition("::")[0] for nid in valid}
        )
        untracked = self.db.untracked_files(observed_paths)
        if untracked:
            logger.warning(
                "pytest-difftest: %s dependencies outside the source scan (first: %s). "
                "Selection will run the full scope.",
                len(untracked),
                untracked[0],
            )
        metadata = {
            "baseline_collected_nodeids": sorted(self._collected),
            "baseline_shared_files": sorted(files),
            "baseline_shared_blocks": {k: sorted(v) for k, v in self._shared_blocks.items()},
            "baseline_failed_nodeids": sorted(self._failed),
            "baseline_partial_files": sorted(partial),
            "baseline_untracked_files": untracked,
            "baseline_scope": relative_scope_paths(self.scope_paths, root),
        }
        for key, value in metadata.items():
            self.db.set_metadata(key, json.dumps(value))
        # A partial, failed or non-Python collection still needs real collection
        # on the next run. Do not authorize an early exit for it.
        request, watched = self.config.stash.get(_REQUEST, ("", ()))
        if (
            not request
            or exitstatus == pytest.ExitCode.TESTS_FAILED
            or not valid
            or valid != self._collected
            or partial
            or untracked
            or self._failed
            or not static_collection(self.config, watched)
        ):
            request = ""
        self.db.set_metadata("baseline_request", request)
        self.db.set_metadata("watch_digest", self._watch_digest)
        revision = clean_revision(root, self._baseline_commit)
        if self._baseline_commit and not revision:
            logger.warning("pytest-difftest: Cannot verify a clean checkout. Omitting commit pin.")
        self.db.set_metadata("baseline_commit", revision)
        self.db.set_metadata("baseline_python", self.python_version)
        self.db.set_metadata("baseline_format", BASELINE_FORMAT)
        logger.info(
            "pytest-difftest: Baseline saved for %s files in %.1fs (%s)",
            self._baseline_count,
            self._snapshot_duration + time.monotonic() - start,
            self._format_size(self.db_path.stat().st_size),
        )
        if self.upload and (not valid or self._failed or len(self._saved) < scheduled):
            raise ValueError("Cannot upload incomplete baseline")

    @pytest.hookimpl(tryfirst=True)
    def pytest_sessionfinish(self, session: pytest.Session, exitstatus: int) -> None:
        """Flush independently of pytest's optional terminal summary."""
        if self.db is None:
            return
        try:
            self._finish_tracking()
            self._cache_tracker.stop()
            self._merge_calls(self._cache_tracker.calls())
            if self.is_worker:
                self._flush_test_batch()
                output = getattr(self.config, "workeroutput")
                output["difftest_saved"] = self._saved
                output["difftest_collected"] = self._collected
                output["difftest_shared_calls"] = self._shared_calls
                output["difftest_shared_blocks"] = self._shared_blocks
                output["difftest_incomplete"] = self._tracking_incomplete
                return
            save = (
                self.baseline
                and not self.config.option.collectonly
                and exitstatus
                in (
                    pytest.ExitCode.OK,
                    pytest.ExitCode.TESTS_FAILED,
                    pytest.ExitCode.NO_TESTS_COLLECTED,
                )
            )
            if save:
                if self._worker_error:
                    raise RuntimeError("An xdist worker failed to report saved tests")
                if self._tracking_incomplete:
                    raise RuntimeError(
                        "Shared calls could not be tracked. Retry without profiling."
                    )
                self._flush_test_batch()
                self._save_baseline(session.testscollected, exitstatus)
            self.db.close()
            if save and self.upload and exitstatus != pytest.ExitCode.TESTS_FAILED:
                self.storage = upload_baseline(
                    self.storage,
                    self.remote_url,
                    self.remote_key,
                    self.db_path,
                    logger,
                )
        except Exception as exc:
            logger.error("pytest-difftest: Could not finalize baseline: %s", exc)
            session.exitstatus = pytest.ExitCode.TESTS_FAILED


@pytest.hookimpl(tryfirst=True)
def pytest_load_initial_conftests(early_config: pytest.Config, args: list[str]) -> None:
    """Observe import-time calls before conftests and test modules are loaded."""
    options = getattr(early_config, "known_args_namespace")
    if getattr(options, "diff_baseline", False) and not options.collectonly:
        early_config.stash[_REQUEST] = (
            request_digest(early_config, args),
            tuple(early_config.getini("diff_watch")),
        )
        tracker = CollectionTracker(early_config.rootpath)
        if tracker.start():
            early_config.stash[_COLLECTION] = tracker
            early_config.add_cleanup(lambda: tracker.stop())
        else:
            logger.warning(
                "pytest-difftest: Cannot track collection while another profiler is active"
            )


def pytest_addoption(parser: pytest.Parser) -> None:
    """Add command-line options for pytest-difftest

    Options can also be set in pyproject.toml under [tool.pytest.ini_options]:

        [tool.pytest.ini_options]
        diff_batch_size = 50
        diff_cache_size = 200000
    """
    group = parser.getgroup("diff", "pytest-difftest test selection")

    group.addoption(
        "--diff",
        action="store_true",
        help="Enable pytest-difftest (select tests based on changes)",
    )

    group.addoption(
        "--diff-baseline",
        action="store_true",
        help="Compute baseline. Runs all tests on first use; incremental on subsequent runs. Use --diff-force to run all.",
    )

    group.addoption(
        "--diff-force",
        action="store_true",
        help="Force running all tests (use with --diff-baseline to rebuild from scratch)",
    )

    group.addoption(
        "--diff-v",
        action="store_true",
        help="Enable verbose logging for pytest-difftest (shows timing and debug info)",
    )

    group.addoption(
        "--diff-batch-size",
        type=int,
        default=None,
        help="Number of test executions to batch before DB write (default: 20, larger = faster but more memory)",
    )

    group.addoption(
        "--diff-cache-size",
        type=int,
        default=None,
        help="Maximum fingerprints to cache in memory (default: 100000, increase for very large codebases)",
    )

    group.addoption(
        "--diff-remote",
        type=str,
        default=None,
        help="Remote storage URL for a single baseline DB file (e.g. s3://bucket/baseline.db)",
    )

    group.addoption(
        "--diff-expected-commit",
        help="Require a baseline from this exact Git commit when running --diff",
    )

    group.addoption(
        "--diff-upload",
        action="store_true",
        help="Upload baseline DB to remote storage after --diff-baseline completes",
    )

    parser.addini(
        "diff_watch",
        type="linelist",
        default=[],
        help="Project-relative file globs whose changes require the full test scope",
    )

    parser.addini(
        "diff_static_options",
        type="bool",
        default=False,
        help="Allow early exit when options defined by conftest have static defaults",
    )

    # Register ini options for pyproject.toml configuration
    parser.addini(
        "diff_batch_size",
        type="string",
        default="20",
        help="Number of test executions to batch before DB write",
    )
    parser.addini(
        "diff_cache_size",
        type="string",
        default="100000",
        help="Maximum fingerprints to cache in memory",
    )
    parser.addini(
        "diff_remote_url",
        type="string",
        default="",
        help="Remote storage URL for a single baseline DB file (e.g. s3://bucket/baseline.db)",
    )
    parser.addini(
        "diff_remote_key",
        type="string",
        default="baseline.db",
        help="Remote key/filename for the baseline DB (default: baseline.db)",
    )


def pytest_configure(config: pytest.Config) -> None:
    """Register the plugin"""
    if config.getoption("--diff-baseline") and (
        config.getoption("setuponly", default=False) or config.getoption("setupplan", default=False)
    ):
        raise pytest.UsageError("--diff-baseline requires test execution, not a setup preview")
    if config.getoption("--diff-force") and not config.getoption("--diff-baseline"):
        raise pytest.UsageError("--diff-force requires --diff-baseline")
    if config.getoption("--diff-upload") and config.option.collectonly:
        raise pytest.UsageError("--diff-upload requires test execution")
    if config.getoption("--diff-upload") and not config.getoption("--diff-baseline"):
        raise pytest.UsageError("--diff-upload requires --diff-baseline")
    if config.getoption("--diff-expected-commit") is not None and (
        not config.getoption("--diff") or config.getoption("--diff-baseline")
    ):
        raise pytest.UsageError("--diff-expected-commit requires --diff")
    if config.getoption("--diff") or config.getoption("--diff-baseline"):
        plugin = PytestDiffPlugin(config)
        config.pluginmanager.register(plugin, "pytest_difftest")


@pytest.hookimpl(optionalhook=True)
def pytest_configure_node(node: Any) -> None:
    """Send only serializable selection data to xdist workers."""
    plugin = node.config.pluginmanager.get_plugin("pytest_difftest")
    if plugin is not None:
        node.workerinput["pytest_difftest_db_path"] = str(plugin.db_path)
        node.workerinput["pytest_difftest_selection"] = plugin._early_diff_data

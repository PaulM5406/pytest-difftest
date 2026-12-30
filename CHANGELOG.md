# Changelog

All notable changes to this project will be documented in this file.

The format is based on [Keep a Changelog](https://keepachangelog.com/).

## [Unreleased]

## [v0.4.1] - 2026-12-30

### Changed

- Reuse coverage collectors across short batches of tests while clearing each test's line data. Older coverage.py versions without file purging keep the previous behavior.
- Close in-memory coverage databases after each batch, including the final partial batch, where coverage.py supports explicit closure.
- Scan source directories in parallel and load the SQLite snapshot concurrently during change detection. The scan still checks file contents and requires no baseline migration.
- Verify the recorded tests and source hashes for `pytest-difftest run` in Rust. This avoids copying the file index through Python while keeping a single read-only SQLite snapshot.

## [v0.4.0] - 2026-12-30

### Added

- `pytest-difftest run` can skip conftest loading and collection for a verified unchanged request. Other requests continue with `pytest --diff`.
- `--diff-expected-commit` and `merge --expected-commit` check the exact Git revision of downloaded and merged snapshots.
- `diff_watch` tracks project files used outside Python coverage.

### Changed

- **Rebuild existing baselines with `pytest --diff-baseline --diff-force`.** Older snapshots trigger a full run. Use the same Python patch version to create and consume a snapshot.
- The xdist controller selects tests once. Workers batch coverage writes and report completion to the controller.
- Baseline uploads and merges validate inputs and publish complete snapshots atomically. Use a single object URL for a remote baseline and a trailing slash for a merge prefix.
- Coverage processing reuses parsed blocks and matches each dependency fingerprint once.
- Local baselines and remote downloads follow pytest's `cache_dir` setting. A custom cache can keep CI imports separate from a developer's own baseline.

### Fixed

- Return the correct exit code on pytest 7 when warnings are treated as errors during early selection.
- Keep failed, unrecorded and unfinished tests eligible after partial or interrupted runs. Reject setup previews during baseline generation.
- Track cross-module fixtures, collection calls, cached helpers and imports more precisely.
- Fall back to the full scope when source files disappear from the scan, imports can fail or collection settings change.
- Keep snapshot paths relative when the checkout root is a symlink and reuse identical downloads across filesystem metadata changes on macOS.

## [v0.3.0] - 2026-02-23

### Added

- `pytest-difftest inspect` CLI command: inspect database contents, query test dependencies and file dependents
- `get_test_dependencies()` and `get_file_dependents()` methods on `PytestDiffDatabase`

### Changed

- `__version__` now derived from `importlib.metadata` instead of hardcoded string
- Coverage is now treated as a required dependency (removed dead fallback code path)
- Hoisted `import json` and `import time` to module level in plugin.py

## [v0.2.0] - 2026-02-21

### Added

- Python 3.14 support (upgraded PyO3 from 0.23 to 0.25)
- Python 3.14 added to CI test matrix and release wheel builds

## [v0.1.2] - 2026-02-19

### Changed

- Reduced log verbosity: progress messages now only appear in verbose mode (`--diff-v`)
- Unified log prefix to `pytest-difftest:` in Rust output

### Fixed

- Include LICENSE file in sdist (fixes PyPI upload)
- Release workflow now verifies CI passed before publishing

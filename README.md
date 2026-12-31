# pytest-difftest

**Fast test selection for pytest** - Only run tests affected by your changes, powered by Rust.

[![CI](https://github.com/PaulM5406/pytest-difftest/workflows/CI/badge.svg)](https://github.com/PaulM5406/pytest-difftest/actions)
[![PyPI](https://img.shields.io/pypi/v/pytest-difftest.svg)](https://pypi.org/project/pytest-difftest/)
[![Python Versions](https://img.shields.io/pypi/pyversions/pytest-difftest.svg)](https://pypi.org/project/pytest-difftest/)
[![License: MIT](https://img.shields.io/badge/License-MIT-yellow.svg)](https://opensource.org/licenses/MIT)

pytest-difftest tracks which tests touch which code blocks using coverage data, then uses Rust-powered AST parsing to detect changes at function/class granularity and select only the affected tests.

**Features:** block-level change detection, incremental baselines, pytest-xdist support, S3 remote storage, portable baselines (relative paths).

```bash
pip install pytest-difftest
pytest --diff-baseline  # Build baseline (first time)
pytest --diff           # Run only affected tests
```

## Installation

```bash
pip install pytest-difftest
```

For S3 remote storage support:

```bash
pip install pytest-difftest[s3]
```

## Quick Start

```bash
# 1. Build a baseline (runs all tests, records coverage)
pytest --diff-baseline

# 2. Make code changes, then run only affected tests
pytest --diff

# 3. Update baseline incrementally (only re-runs affected tests)
pytest --diff-baseline

# 4. Force a full baseline rebuild
pytest --diff-baseline --diff-force
```

### Fast repeat runs

Use `pytest-difftest run` for local work when importing the project's conftests is expensive.
Pass the same pytest options and paths used to create the reference.

```bash
pytest --diff-baseline --diff-force -q tests/unit
pytest-difftest run -q tests/unit
```

The command starts pytest and its installed plugins. It can stop before importing
conftests, starting workers or collecting tests. It prints `Skipped collection` and
returns **0** only for a verified empty selection. Otherwise it continues with
`pytest --diff` in the same process and preserves pytest's exit status, including
**5** if pytest collects no tests. Plain `pytest --diff` keeps its usual behavior.

The shortcut requires a complete, unmerged reference from the same Python and pytest
versions, matching arguments, plugins, configuration, watched inputs and byte-identical
Python sources. Any Python edit goes through normal selection. The shortcut also
defers to pytest for custom file collectors, explicit node IDs, text doctests,
directory symlinks, JUnit output and other unsupported requests. Remote references
use the same `--diff-remote` and `--diff-expected-commit` options. The early check
reads the downloaded copy without replacing the local database.

By default, options registered by a conftest disable the shortcut. Set
`diff_static_options = true` only if their defaults are constant. If a conftest
reads environment variables, performs required checks or generates tests from
external data, run pytest directly. List extra file inputs in `diff_watch`.

## How It Works

1. **Baseline** (`--diff-baseline`) - Runs tests with coverage, builds a dependency graph mapping tests to code blocks. Stored in `.pytest_cache/pytest-difftest/pytest_difftest.db`. Subsequent runs are incremental.
2. **Change Detection** (`--diff`) - Parses modified files with Rust, computes block-level checksums, compares against stored fingerprints.
3. **Test Selection** - Skips collecting unchanged test files entirely, queries the database for tests depending on changed blocks, runs only those.

With pytest-xdist, the controller computes the file and test selection once and shares it with every local worker. Workers must share the project checkout and the SQLite database. They flush their last batch at session finish, even when the terminal summary is disabled.

Build the reference and run the selection with the same Python version. A missing, interrupted or incompatible baseline runs the requested scope in full. Regenerate references from earlier versions with `pytest --diff-baseline --diff-force`. An empty selection uses pytest's standard exit code 5.

An imported reference replaces the snapshot in the active pytest cache. To keep it separate from your own baseline, pass `-o cache_dir=.pytest_cache/ci` when building and using the CI reference. This also isolates the download cache used by `pytest-difftest run`.

## Test Selection Behavior

| Scenario | `--diff` | `--diff-baseline` |
|----------|----------|-------------------|
| No changes | Skips all tests | Skips all tests (incremental) |
| Changed function body | Runs tests depending on changed blocks | Runs affected tests, updates baseline |
| Deleted Python file, changed source module signature or constant, changed shared test helper | Runs the full requested scope | Runs the full requested scope and updates the baseline |
| Changed test body | Runs its module and tests using the changed code | Refreshes the affected tests |
| New test module | Runs the module, or the full scope if old code references its name | Refreshes coverage |
| New source module | Runs the requested scope, including consumers of optional imports | Rebuilds coverage |
| Code executed during collection or in shared fixtures | Runs the requested scope when the observed body changes | Refreshes shared dependencies |
| Failing tests | Always re-selected | Re-run until they pass |
| Skipped / xfail tests | Deselected (recorded in baseline) | Recorded, deselected on incremental |
| First run (empty DB) | Runs all tests | Runs all tests |
| `--diff-force` | N/A | Full rebuild, re-runs all tests |

### Selection limits

The plugin measures setup, call and teardown for each test. During collection and shared
fixture setup it also observes project functions with Python's monitoring API (or the
current thread's profile hook on older Python versions). A change to one of these shared
functions runs the requested scope. If the function cannot be matched to an AST block,
an edit anywhere in that file has the same effect.

Changes to module-level statements, class attributes, signatures, `conftest.py`, or shared
Python helpers under `test/` and `tests/` also run the requested scope. The plugin fingerprints
test modules outside the requested scope because they can export fixtures or helpers.
Unsupported Python syntax falls back to a file hash. Editing such a file triggers a full run.
Before narrowing selection the plugin also checks changed modules with Python's compiler.
It runs the full scope for directory links that can hide code or recorded dependencies
outside the index, such as a helper imported from a hidden project directory.
Edits to watched inputs or Python code during baseline generation invalidate the snapshot.

The first test to import a module or populate a cache can compute values that later
tests reuse. On Python 3.12+, the plugin tracks calls made by the standard library's
`cache`, `lru_cache` and `cached_property` functions, including calls to other modules.
For unmonitored cache misses and lazy imports it treats all blocks executed by that
test as shared. Editing a shared block runs the requested scope.
Changing the pytest configuration file, ini overrides or options added by initial
conftests invalidates selection. The same applies to warning filters, `--runxfail`,
doctest collection and import mode. Include extra data used to generate tests in `diff_watch`.

A filtered baseline retains only successful records and reusable tests. Later runs retry
failed, unrecorded and unfinished tests, including siblings omitted by `--lf` or an
explicit node ID (including `--pyargs`).
`--collect-only` leaves the previous reference in place.
Baseline generation rejects `--setup-only` and `--setup-plan` because both skip test bodies.

Selection is a development aid. Run the full suite before merging. Changes to SQL,
templates, environment variables, subprocesses, dynamic code or shared state can still
escape detection. If another profiler prevents collection or shared fixture tracking,
baseline generation fails and the next selection runs the requested scope in full.
Use `diff_watch` for extra project files.

## Configuration

List files that are read outside Python coverage or during imports in `diff_watch`.
Patterns are relative to the project root. Additions, deletions and edits under these
patterns invalidate selection for the entire requested scope. The default list is empty.
Avoid watching generated files, caches or the baseline itself.

```toml
[tool.pytest.ini_options]
diff_watch = ["templates/**/*.jinja2", "sql/**/*.sql", "settings.py"]
```

### Command Line Options

| Option | Description |
|--------|-------------|
| `--diff` | Run only tests affected by changes |
| `--diff-baseline` | Build/update baseline (first run: all tests; subsequent: incremental) |
| `--diff-force` | Force full baseline rebuild (with `--diff-baseline`) |
| `--diff-v` | Verbose logging |
| `--diff-batch-size N` | DB write batch size (default: 20) |
| `--diff-cache-size N` | Max fingerprints cached in memory (default: 100000) |
| `--diff-remote URL` | Remote baseline URL (e.g. `s3://bucket/baseline.db`) |
| `--diff-upload` | Upload a successful baseline or shard to the configured remote |
| `--diff-expected-commit SHA` | Require an exact baseline Git revision with `--diff`, including for cached downloads |

### pyproject.toml

```toml
[tool.pytest.ini_options]
diff_batch_size = "50"
diff_cache_size = "200000"
diff_remote_url = "s3://my-ci-bucket/baselines/baseline.db"
```

CLI options override `pyproject.toml` values.

## Remote Baseline Storage

Share baselines between CI and developers using remote storage.

| Scheme | Backend | Requirements |
|--------|---------|-------------|
| `s3://bucket/path/file.db` | Amazon S3 | `pytest-difftest[s3]` |
| `file:///path/to/file.db` | Local filesystem | None |

Use an immutable object name per commit. Build the baseline on the main branch in a
clean checkout. Local changes still allow a local baseline, but the plugin omits
the commit pin if Git reports changes or untracked files. A pinned consumer
rejects such a baseline. An upload or download error returns a nonzero exit code.

```bash
revision=$(git rev-parse HEAD)
pytest --diff-baseline --diff-force --diff-upload --diff-remote "s3://bucket/$revision/baseline.db"
```

On a developer branch, request the reference for the common ancestor. Fetch the
reference branch first if the local remote-tracking ref is out of date.

```bash
base=$(git merge-base HEAD origin/main)
pytest --diff --diff-expected-commit "$base" --diff-remote "s3://bucket/$base/baseline.db"
```

Each CI shard can upload a separate object under a run-specific prefix. Give the
merge job every expected shard explicitly so a missing shard stops publication.

```bash
pytest-difftest merge --expected-commit "$revision" "s3://bucket/$revision/baseline.db" \
  "s3://bucket/$revision/parts/unit.db" "s3://bucket/$revision/parts/integration.db"
```

### CLI: `pytest-difftest merge`

The merge combines scopes, test IDs, failures and shared dependencies. It rejects
interrupted or incompatible shards and conflicting fingerprints. Specify
`--expected-commit` to require the same revision in every input. An unsuccessful
merge leaves the existing output in place.

Without that option, the merge accepts compatible shards from different revisions
and warns when their recorded commits differ. If any revision is missing or the
revisions differ, the result has no commit. Further merges preserve that status.
A download with `--diff-expected-commit` rejects such a snapshot.

```bash
# Merge local files
pytest-difftest merge output.db input1.db input2.db

# Merge from directory (all .db files)
pytest-difftest merge output.db ./results/

# Merge from S3 prefix
pytest-difftest merge output.db s3://bucket/run-123/

# Full remote: download, merge, upload
pytest-difftest merge s3://bucket/baseline.db s3://bucket/run-123/
```

Output and inputs can be local paths, directories, or remote URLs. Directories
and remote prefixes ending with `/` collect `.db` files, excluding the previous
output. An empty input directory or prefix fails the merge.

### CLI: `pytest-difftest inspect`

Inspect a baseline database for diagnostics — useful for debugging test selection.

Source paths are stored relative to the project root with forward slashes on
all platforms. `--file` accepts both `src/models.py` and `src\models.py`. Rebuild
older Windows baselines with `pytest --diff-baseline` to refresh stored paths.

```bash
# Show database summary (test count, file count, baselines, commit)
pytest-difftest inspect .pytest_cache/pytest-difftest/pytest_difftest.db

# Show which files a specific test depends on
pytest-difftest inspect .pytest_cache/pytest-difftest/pytest_difftest.db --test tests/test_foo.py::test_bar

# Show which tests depend on a specific file
pytest-difftest inspect .pytest_cache/pytest-difftest/pytest_difftest.db --file src/models.py
```

## Development

### Prerequisites

- [mise](https://mise.jdx.dev/) (manages Python + Rust versions)
- [uv](https://github.com/astral-sh/uv) (Python package manager)

### Setup

```bash
git clone https://github.com/PaulM5406/pytest-difftest.git
cd pytest-difftest
mise install
uv sync --all-extras --dev
maturin develop
```

### Commands

```bash
maturin develop          # Rebuild Rust extension
pytest                   # Python tests
cargo test --lib         # Rust tests
cargo fmt && cargo clippy --lib -- -D warnings  # Rust lint
ruff check python/ && ruff format python/       # Python lint
ty check python/                                # Type check
```

### Comparing performance

Install the reference and candidate wheels in two clean virtual environments.
Use release builds with the same Python, pytest, coverage.py and plugin dependencies.
Give each checkout its own Cargo target directory when building the wheels.
Run the comparison from the repository root.

```bash
python benchmarks/compare.py /path/to/before/bin/python /path/to/after/bin/python --rounds 7
```

The benchmark generates 1,000 tests and 10,000 additional Python files. Use
`--extra-files 0` to measure a small checkout. Each pair builds a fresh baseline,
checks an unchanged request, then changes one function. The script compares the
recorded dependencies and verifies which test runs with both `pytest-difftest run`
and `pytest --diff`. The median elapsed times include process startup. The script
discards a warm-up pair and alternates the order of the two builds.

On machines with more than 16 available CPUs, change detection and the early
source check use up to 16 readers by default to limit file system contention.
Set `RAYON_NUM_THREADS` to choose a different level of parallelism for the Rust
core. Set it before starting pytest and use the same value for both builds.

## Credits

Inspired by [pytest-testmon](https://github.com/tarpas/pytest-testmon). Built with [RustPython's parser](https://github.com/RustPython/Parser), [PyO3](https://github.com/PyO3/pyo3), and [Maturin](https://github.com/PyO3/maturin).

## License

[MIT](LICENSE)

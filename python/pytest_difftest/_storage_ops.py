"""Remote storage operations for pytest-difftest.

Extracted from plugin.py to keep the main module focused on pytest hooks.
"""

from __future__ import annotations

import logging
import time
from pathlib import Path
from typing import Any
from urllib.parse import unquote

from pytest_difftest.storage import get_storage
from pytest_difftest.storage.base import file_version
from pytest_difftest.storage.local import LocalStorage

logger = logging.getLogger("pytest_difftest")


def parse_remote_url(url: str) -> tuple[str, str]:
    """Split a remote URL into (base_url, key).

    - ``s3://bucket/prefix/``         → ``("s3://bucket/prefix/", "")``
    - ``s3://bucket/path/file.db``    → ``("s3://bucket/path/", "file.db")``
    - ``file:///tmp/dir/``            → ``("file:///tmp/dir/", "")``
    - ``file:///tmp/dir/baseline.db`` → ``("file:///tmp/dir/", "baseline.db")``
    """
    if url.endswith("/"):
        return (url, "")
    parts = url.rsplit("/", 1)
    if len(parts) == 2:
        key = unquote(parts[1]) if url.startswith("file://") else parts[1]
        return (parts[0] + "/", key)
    return (url, "")


def download_remote_databases(
    remote_url: str, dest_dir: Path, *, exclude: Path | str | None = None
) -> list[Path]:
    """Download a single remote object or all databases under an explicit prefix."""
    base_url, key = parse_remote_url(remote_url)
    storage = init_storage(None, base_url)
    if not key:
        # Compare full keys before staging, since shards can share a filename.
        exclude_key = None
        if isinstance(storage, LocalStorage):
            if isinstance(exclude, Path) and exclude.is_relative_to(storage.root):
                exclude_key = exclude.relative_to(storage.root).as_posix()
        elif isinstance(exclude, str) and exclude.startswith(base_url):
            exclude_key = exclude.removeprefix(base_url)
        return storage.download_all(dest_dir, exclude_key=exclude_key)

    path = dest_dir / "input.db"
    storage.download(key, path)
    return [path]


def init_storage(
    storage: Any,
    remote_url: str | None,
) -> Any:
    """Lazily initialize the remote storage backend.

    Returns the storage object (possibly newly created), or None.
    """
    if not remote_url or (storage is not None and storage.url == remote_url):
        return storage
    storage = get_storage(remote_url)
    if storage is None:
        raise ValueError(f"Unsupported remote URL scheme: {remote_url}")
    return storage


def check_expected_commit(actual: str | None, expected: str | None) -> None:
    if expected is not None and (not expected or actual != expected):
        raise ValueError(f"Baseline commit {actual or '<missing>'}, expected {expected}")


def download_and_import_baseline(
    storage: Any,
    remote_url: str | None,
    remote_key: str,
    db: Any,
    db_path: Path,
    rootdir: str,
    log: Any,
    *,
    expected_commit: str | None = None,
) -> Any:
    """Download a single remote baseline DB and import via ATTACH.

    *log* is a ``logging.Logger`` instance.

    Returns the (possibly newly created) storage object.
    """
    storage = init_storage(storage, remote_url)
    if storage is None:
        return storage

    return _download_single_baseline(
        storage, remote_key, db, db_path, rootdir, log, expected_commit=expected_commit
    )


def _download_single_baseline(
    storage: Any,
    remote_key: str,
    db: Any,
    db_path: Path,
    rootdir: str,
    log: Any,
    *,
    expected_commit: str | None = None,
) -> Any:
    """Download a single baseline file and import it."""
    # Keep one local copy, even when each commit has its own remote object.
    cache_path = db_path.with_name(f"remote_{db_path.name}")
    downloaded = storage.download(remote_key, cache_path)
    if db is None:
        return storage

    if (
        not downloaded
        and db.get_metadata("remote_baseline_etag")
        and db.get_metadata("remote_baseline_version") == file_version(cache_path)
    ):
        check_expected_commit(db.get_metadata("baseline_commit"), expected_commit)
        log.debug("Remote baseline unchanged and already imported — skipping")
    else:
        if expected_commit is not None:
            commit = db.get_external_metadata(str(cache_path), "baseline_commit")
            check_expected_commit(commit, expected_commit)

        # A failed import must never mark a newer cache entry as already in use.
        db.set_metadata("remote_baseline_etag", "")
        result = db.import_baseline_from(str(cache_path))
        check_expected_commit(db.get_metadata("baseline_commit"), expected_commit)
        db.set_metadata("remote_baseline_version", file_version(cache_path))
        db.set_metadata("remote_baseline_etag", "1")
        log.info(
            "✓ pytest-difftest: Imported %s baseline fingerprints"
            " and %s test executions from remote into %s",
            result.baseline_count,
            result.test_execution_count,
            db_path,
        )

    _check_baseline_staleness(db, rootdir, log)
    return storage


def _check_baseline_staleness(db: Any, rootdir: str, log: Any) -> None:
    """Check if the baseline is stale compared to git history."""
    baseline_commit = db.get_metadata("baseline_commit")
    if baseline_commit:
        from pytest_difftest._git import check_baseline_staleness

        warning = check_baseline_staleness(baseline_commit, rootdir)
        if warning:
            logger.warning("⚠ pytest-difftest: %s", warning)
    else:
        log.debug("No baseline_commit metadata found — skipping staleness check")


def upload_baseline(
    storage: Any,
    remote_url: str | None,
    remote_key: str,
    db_path: Path,
    log: Any,
) -> Any:
    """Upload local baseline DB to remote storage.

    *log* is a ``logging.Logger`` instance.

    Returns the (possibly newly created) storage object.
    """
    storage = init_storage(storage, remote_url)
    if storage is None:
        return storage

    upload_start = time.time()
    storage.upload(db_path, remote_key)
    log.debug("Uploaded baseline in %.3fs", time.time() - upload_start)
    assert remote_url is not None
    url = remote_url.rstrip("/") + "/" + remote_key.lstrip("/")
    logger.info("✓ pytest-difftest: Uploaded baseline to %s", url)

    return storage


def upload_to_remote(remote_url: str, local_path: Path) -> None:
    """Upload a local file to a remote URL.

    *remote_url* must point to a specific file (not a prefix).
    """
    base_url, key = parse_remote_url(remote_url)
    if not key:
        raise ValueError(f"Remote URL must point to a specific file, not a prefix: {remote_url}")

    storage = get_storage(base_url)
    if storage is None:
        raise ValueError(f"Unsupported remote URL scheme: {remote_url}")

    storage.upload(local_path, key)

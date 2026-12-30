"""Abstract base class and cache helpers for remote baseline storage."""

from __future__ import annotations

import hashlib
import json
from abc import ABC, abstractmethod
from contextlib import contextmanager
from pathlib import Path
from tempfile import TemporaryDirectory
from typing import Iterator


class StorageAuthenticationError(Exception):
    """Raised when remote storage credentials are missing or invalid."""


def file_version(path: Path) -> str:
    """Track bytes across SQLite metadata changes and timestamp-preserving copies."""
    digest = hashlib.sha256()
    with path.open("rb") as stream:
        while chunk := stream.read(1024 * 1024):
            digest.update(chunk)
    return digest.hexdigest()


def cached_tag(path: Path, source: str) -> str | None:
    """A sidecar is valid only for the exact cached file and source it describes."""
    try:
        version, url, tag = json.loads(path.with_suffix(path.suffix + ".etag").read_text())
        if url == source and version == file_version(path) and isinstance(tag, str):
            return tag
    except (OSError, ValueError, TypeError):
        pass
    return None


def save_tag(path: Path, source: str, tag: str) -> None:
    path.with_suffix(path.suffix + ".etag").write_text(
        json.dumps([file_version(path), source, tag])
    )


@contextmanager
def atomic_destination(path: Path) -> Iterator[Path]:
    """Only publish a completed transfer, even if a stream fails partway through."""
    path.parent.mkdir(parents=True, exist_ok=True)
    with TemporaryDirectory(dir=path.parent) as temp:
        staged = Path(temp) / "download"
        yield staged
        staged.replace(path)


class BaselineStorage(ABC):
    """Interface for uploading/downloading baseline DB files."""

    url: str

    @abstractmethod
    def upload(self, local_path: Path, remote_key: str) -> None:
        """Upload a local file to remote storage. Raise on failure."""

    @abstractmethod
    def download(self, remote_key: str, local_path: Path) -> bool:
        """Return True on download, False on a cache hit. Raise on failure."""

    def list_baselines(self, prefix: str = "") -> list[str]:
        """List all .db files under a prefix."""
        return []

    def _relative_key(self, key: str) -> str:
        return key

    def download_all(
        self, local_dir: Path, prefix: str = "", *, exclude_key: str | None = None
    ) -> list[Path]:
        """Preserve distinct inputs with matching filenames without copying remote paths."""
        downloaded: list[Path] = []
        for index, key in enumerate(self.list_baselines(prefix)):
            relative_key = self._relative_key(key)
            if relative_key == exclude_key:
                continue
            path = local_dir / Path(key).name
            if path.exists():
                path = local_dir / str(index) / path.name
            self.download(relative_key, path)
            downloaded.append(path)
        return downloaded

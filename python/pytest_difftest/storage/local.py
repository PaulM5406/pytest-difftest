"""Local filesystem storage backend (file:// URLs)."""

from __future__ import annotations

import shutil
from pathlib import Path
from urllib.parse import unquote

from pytest_difftest.storage.base import (
    BaselineStorage,
    atomic_destination,
    cached_tag,
    file_version,
    save_tag,
)


class LocalStorage(BaselineStorage):
    """Store/retrieve baseline DB on the local filesystem."""

    def __init__(self, url: str) -> None:
        self.url = url
        path_str = url.removeprefix("file://")
        if path_str.startswith("localhost/"):
            path_str = path_str.removeprefix("localhost")
        path_str = unquote(path_str)
        # Path.as_uri() prefixes a Windows drive with a slash (file:///C:/...).
        if path_str.startswith("/") and Path(path_str[1:]).drive:
            path_str = path_str[1:]
        self.root = Path(path_str).resolve()

    def upload(self, local_path: Path, remote_key: str) -> None:
        with atomic_destination(self.root / remote_key) as staged:
            shutil.copy2(local_path, staged)

    def download(self, remote_key: str, local_path: Path) -> bool:
        src = self.root / remote_key
        version = file_version(src)
        if cached_tag(local_path, str(src)) == version:
            return False
        with atomic_destination(local_path) as staged:
            shutil.copy2(src, staged)
        save_tag(local_path, str(src), version)
        return True

    def list_baselines(self, prefix: str = "") -> list[str]:
        paths = (self.root / prefix).rglob("*.db")
        return sorted(p.relative_to(self.root).as_posix() for p in paths if p.is_file())

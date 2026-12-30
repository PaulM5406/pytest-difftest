"""Optional whole-suite invalidation for inputs outside per-test coverage."""

from __future__ import annotations

import hashlib
import json
from pathlib import Path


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

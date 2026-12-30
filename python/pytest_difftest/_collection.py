"""Track project functions called before per-test coverage starts."""

from __future__ import annotations

import os
import sys
from collections import defaultdict
from inspect import CO_OPTIMIZED
from pathlib import Path
from types import CodeType, FrameType
from typing import Any

_monitoring: Any = getattr(sys, "monitoring", None)


class CollectionTracker:
    def __init__(self, root: Path) -> None:
        self._root = os.path.join(str(root.resolve()), "")
        prefix = os.path.join(str(Path(sys.prefix).resolve()), "")
        self._venv = prefix if prefix.startswith(self._root) and prefix != self._root else None
        self._calls: dict[str, set[tuple[int, str]]] = defaultdict(set)
        self._tool_id: int | None = None
        self._tool_name = f"pytest-difftest-{id(self):x}"
        # Retain this bound method for the identity check at shutdown.
        self._profile_callback = self._profile
        self._profiling = False

    def start(self) -> bool:
        """Return False if another client owns the available instrumentation."""
        if self._tool_id is not None or self._profiling:
            return True
        self._calls.clear()
        if _monitoring is None:
            if sys.getprofile() is not None:
                return False
            sys.setprofile(self._profile_callback)
            self._profiling = True
            return True

        # Tool IDs 0, 1, 2 and 5 are reserved for other types of clients.
        for tool_id in (3, 4):
            try:
                _monitoring.use_tool_id(tool_id, self._tool_name)
            except ValueError:
                continue
            self._tool_id = tool_id
            try:
                event = _monitoring.events.PY_START
                _monitoring.register_callback(tool_id, event, self._start_code)
                _monitoring.set_events(tool_id, event)
            except BaseException:
                self.stop()
                raise
            return True
        return False

    def _record(self, code: CodeType) -> None:
        # Plain module and class bodies also emit PY_START on every import.
        if not code.co_flags & CO_OPTIMIZED:
            return
        filename = code.co_filename
        if not filename.startswith(self._root) or not filename.endswith(".py"):
            return
        if self._venv is not None and filename.startswith(self._venv):
            return
        # The first line includes decorators and distinguishes same-named methods.
        self._calls[filename].add((code.co_firstlineno, code.co_name))

    def _start_code(self, code: CodeType, offset: int) -> None:
        # DISABLE persists after free_tool_id and can silence the next client.
        self._record(code)

    def _profile(self, frame: FrameType, event: str, arg: object) -> None:
        if event == "call":
            self._record(frame.f_code)

    def stop(self) -> set[str]:
        """Release only this tracker's callbacks and return project-relative paths."""
        if self._tool_id is not None:
            tool_id, self._tool_id = self._tool_id, None
            if _monitoring.get_tool(tool_id) == self._tool_name:
                _monitoring.set_events(tool_id, 0)
                _monitoring.register_callback(tool_id, _monitoring.events.PY_START, None)
                _monitoring.free_tool_id(tool_id)
        if self._profiling:
            if sys.getprofile() is self._profile_callback:
                sys.setprofile(None)
            self._profiling = False
        return {self._relative(filename) for filename in self._calls}

    def _relative(self, filename: str) -> str:
        return filename[len(self._root) :].replace(os.sep, "/")

    def calls(self) -> dict[str, set[tuple[int, str]]]:
        """Return the observed (definition line, code name) pairs by source file."""
        return {self._relative(filename): calls.copy() for filename, calls in self._calls.items()}

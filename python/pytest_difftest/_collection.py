"""Observe shared calls during collection, fixture setup and cache misses."""

from __future__ import annotations

import functools
import os
import sys
from collections import defaultdict
from inspect import CO_OPTIMIZED
from pathlib import Path
from types import CodeType, FrameType, FunctionType, ModuleType
from typing import Any

_monitoring: Any = getattr(sys, "monitoring", None)
_LRU_WRAPPER = type(functools.cache(id))


class CollectionTracker:
    def __init__(self, root: Path) -> None:
        self._root = os.path.join(str(root.resolve()), "")
        alias = os.path.join(str(root), "")
        self._alias = alias if alias != self._root else None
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
                self._enable(tool_id)
            except BaseException:
                self.stop()
                raise
            return True
        return False

    def _enable(self, tool_id: int) -> None:
        event = _monitoring.events.PY_START
        _monitoring.register_callback(tool_id, event, self._start_code)
        _monitoring.set_events(tool_id, event)

    def _disable(self, tool_id: int) -> None:
        _monitoring.set_events(tool_id, 0)
        _monitoring.register_callback(tool_id, _monitoring.events.PY_START, None)

    def resolve_filename(self, filename: str) -> str:
        """Match imported filenames to coverage.py without resolving every call on disk."""
        if self._alias and filename.startswith(self._alias):
            return self._root + filename[len(self._alias) :]
        return filename

    def _record(self, code: CodeType) -> None:
        # Plain module and class bodies also emit PY_START on every import.
        if not code.co_flags & CO_OPTIMIZED:
            return
        filename = self.resolve_filename(code.co_filename)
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
                self._disable(tool_id)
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


class CacheTracker(CollectionTracker):
    """Track callees only while a known functools cache is being populated."""

    def __init__(self, root: Path) -> None:
        super().__init__(root)
        self.observed: dict[str, set[int]] = defaultdict(set)
        self._codes: dict[int, CodeType] = {}
        self._depth = 0

    def start(self) -> bool:
        # Leave one tool ID free for concurrent shared fixture setup.
        if _monitoring is None or any(_monitoring.get_tool(i) is not None for i in (3, 4)):
            return False
        for module in list(sys.modules.values()):
            if type(module) is not ModuleType:
                continue
            namespace = vars(module)
            path = namespace.get("__file__")
            if not isinstance(path, str):
                continue
            path = self.resolve_filename(path)
            if not path.startswith(self._root):
                continue
            if self._venv and path.startswith(self._venv):
                continue
            for value in list(namespace.values()):
                self._register(value)
                if issubclass(type(value), type):
                    members = type.__getattribute__(value, "__dict__")
                    if members.get("__module__") == namespace.get("__name__"):
                        for member in members.values():
                            self._register(member)
        return bool(self._codes) and super().start()

    def _register(self, value: Any) -> None:
        if type(value) is staticmethod or type(value) is classmethod:
            value = value.__func__
        if type(value) is _LRU_WRAPPER:
            func = value.__wrapped__
        elif type(value) is functools.cached_property:
            func = value.func
        else:
            return
        if type(func) is FunctionType and self.resolve_filename(
            func.__code__.co_filename
        ).startswith(self._root):
            self._codes[id(func.__code__)] = func.__code__

    def _enable(self, tool_id: int) -> None:
        events = _monitoring.events
        _monitoring.register_callback(tool_id, events.PY_START, self._start_code)
        _monitoring.register_callback(tool_id, events.PY_RETURN, self._finish_code)
        _monitoring.register_callback(tool_id, events.PY_UNWIND, self._finish_code)
        for code in self._codes.values():
            _monitoring.set_local_events(tool_id, code, events.PY_START | events.PY_RETURN)

    def _disable(self, tool_id: int) -> None:
        super()._disable(tool_id)
        for code in self._codes.values():
            _monitoring.set_local_events(tool_id, code, 0)
        _monitoring.register_callback(tool_id, _monitoring.events.PY_RETURN, None)
        _monitoring.register_callback(tool_id, _monitoring.events.PY_UNWIND, None)
        self._depth = 0
        self._codes.clear()

    def _start_code(self, code: CodeType, offset: int) -> None:
        if id(code) in self._codes:
            self.observed[self.resolve_filename(code.co_filename)].add(code.co_firstlineno)
            self._depth += 1
            if self._depth == 1:
                events = _monitoring.events
                _monitoring.set_events(self._tool_id, events.PY_START | events.PY_UNWIND)
        self._record(code)

    def _finish_code(self, code: CodeType, offset: int, value: object) -> None:
        if id(code) in self._codes and self._depth:
            self._depth -= 1
            if self._depth == 0:
                _monitoring.set_events(self._tool_id, 0)

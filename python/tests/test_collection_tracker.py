"""Collection tracking must leave other process-wide instrumentation alone."""

import sys
from importlib import import_module
from types import SimpleNamespace

import pytest

from pytest_difftest import _collection
from pytest_difftest._collection import CollectionTracker


@pytest.mark.parametrize("legacy", [False, True])
def test_track_import_time_calls_only(tmp_path, monkeypatch, legacy):
    if legacy:
        monkeypatch.setattr(_collection, "_monitoring", None)
    root = tmp_path / "project"
    root.mkdir()
    module = root / "rules.py"
    module.write_text("def price(): return 42")
    config = root / "config.py"
    config.write_text("from rules import price\nAMOUNT = price()")
    unrelated = root / "simple.py"
    unrelated.write_text("class Order:\n    def charge(self): return 42\n")
    monkeypatch.syspath_prepend(str(root))
    for name in ("config", "rules", "simple"):
        monkeypatch.delitem(sys.modules, name, raising=False)

    tracker = CollectionTracker(root)
    assert tracker.start()
    try:
        assert import_module("config").AMOUNT == 42
        assert import_module("simple").Order
    finally:
        paths = tracker.stop()
        for name in ("config", "rules", "simple"):
            sys.modules.pop(name, None)
    assert paths == {"rules.py"}
    assert tracker.calls() == {"rules.py": {(1, "price")}}
    assert tracker.stop() == paths


def test_repeated_collection_records_the_same_function(tmp_path):
    namespace = {}
    exec(compile("def calculate(): return 42", str(tmp_path / "calc.py"), "exec"), namespace)
    tracker = CollectionTracker(tmp_path)
    for _ in range(2):
        assert tracker.start()
        try:
            namespace["calculate"]()
        finally:
            files = tracker.stop()
        assert files == {"calc.py"}


def test_skip_nested_environment_and_sibling_project(tmp_path, monkeypatch):
    root = tmp_path / "project"
    env = root / "env"
    monkeypatch.setattr(sys, "prefix", str(env))
    tracker = CollectionTracker(root)
    assert tracker.start()
    try:
        for folder in (root / "pkg", env, tmp_path / "project2"):
            exec(compile("def run(): pass\nrun()", str(folder / "logic.py"), "exec"), {})
    finally:
        files = tracker.stop()
    assert files == {"pkg/logic.py"}
    assert tracker.calls() == {"pkg/logic.py": {(1, "run")}}


def test_does_not_replace_or_clear_another_profiler(tmp_path, monkeypatch):
    current = object()
    callbacks = [current]
    fake_sys = SimpleNamespace(
        prefix=sys.prefix, getprofile=lambda: callbacks[-1], setprofile=callbacks.append
    )
    monkeypatch.setattr(_collection, "_monitoring", None)
    monkeypatch.setattr(_collection, "sys", fake_sys)
    tracker = CollectionTracker(tmp_path)
    assert not tracker.start()
    assert tracker.stop() == set()
    assert callbacks == [current]

    callbacks.append(None)
    assert tracker.start()
    callbacks.append(current)
    tracker.stop()
    assert callbacks[-1] is current


@pytest.mark.skipif(_collection._monitoring is None, reason="requires sys.monitoring")
def test_monitoring_clients_do_not_interfere(tmp_path):
    trackers = [CollectionTracker(tmp_path) for _ in range(3)]
    try:
        assert trackers[0].start()
        assert trackers[1].start()
        assert not trackers[2].start()
        trackers[2].stop()
        trackers[0].stop()
        exec(compile("def run(): pass\nrun()", str(tmp_path / "service.py"), "exec"), {})
        assert trackers[1].stop() == {"service.py"}
    finally:
        for tracker in trackers:
            tracker.stop()


@pytest.mark.parametrize("legacy", [False, True])
def test_signatures_disambiguate_methods_and_nested_functions(tmp_path, monkeypatch, legacy):
    if legacy:
        monkeypatch.setattr(_collection, "_monitoring", None)
    source = (
        "def identity(fn): return fn\n"
        "class First:\n"
        "    @staticmethod\n"
        "    @identity\n"
        "    def price():\n"
        "        def nested(): return 42\n"
        "        return nested()\n"
        "class Second:\n"
        "    def price(self): return 12\n"
        "def unused(): return 4\n"
        "First.price()\n"
        "First.price()\n"
        "Second().price()"
    )
    tracker = CollectionTracker(tmp_path)
    assert tracker.start()
    try:
        exec(compile(source, str(tmp_path / "module.py"), "exec"), {})
    finally:
        assert tracker.stop() == {"module.py"}
    assert tracker.calls() == {
        "module.py": {(1, "identity"), (3, "price"), (6, "nested"), (9, "price")}
    }
    assert tracker.start()
    assert tracker.stop() == set()
    assert tracker.calls() == {}


@pytest.mark.skipif(sys.version_info < (3, 14), reason="deferred annotation evaluation")
def test_annotating_a_function_does_not_count_as_calling_it(tmp_path):
    source = (
        "def kind(): return int\ndef price(amount: kind()): return amount\nprice.__annotations__"
    )
    tracker = CollectionTracker(tmp_path)
    assert tracker.start()
    try:
        exec(compile(source, str(tmp_path / "module.py"), "exec", dont_inherit=True), {})
    finally:
        tracker.stop()
    assert tracker.calls() == {"module.py": {(1, "kind"), (2, "__annotate__")}}

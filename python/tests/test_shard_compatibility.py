"""Partial snapshots must not replace valid dependencies from another shard."""

import sqlite3

import pytest

from pytest_difftest import _core


def _fingerprint(root, value):
    path = root / "service.py"
    path.write_text(f"def amount(): return {value}\n")
    return _core.calculate_fingerprint(str(path), str(root))


def _shard(path, fp, version="2", watch="", commit="a" * 40):
    db = _core.PytestDiffDatabase(str(path))
    if version is not None:
        db.set_metadata("baseline_format", version)
    db.set_metadata("watch_digest", watch)
    db.set_metadata("baseline_commit", commit)
    db.save_baseline_fingerprint(fp)
    return db


def test_retain_removes_old_environments_and_preserves_shared_dependencies(tmp_path):
    path = tmp_path / "run.db"
    db = _core.PytestDiffDatabase(str(path))
    current = _fingerprint(tmp_path, 1)
    old = _fingerprint(tmp_path, 2)
    db.save_baseline_fingerprint(current)
    db.save_test_executions(
        [("keep", [current], 0.1, False), ("skip", [current], 0.1, False)], "3.14"
    )
    db.save_test_execution("keep", [old], 0.1, False, "3.12")
    stored = db.get_fingerprint(old.filename)
    assert stored is not None and stored.file_hash == old.file_hash

    db.retain_test_executions(["keep"] + [f"test_{i}" for i in range(33000)], "3.14")

    assert db.get_recorded_tests() == ["keep"]
    stored = db.get_fingerprint(current.filename)
    assert stored is not None and stored.file_hash == current.file_hash
    assert db.get_affected_tests({current.filename: current.checksums}) == ["keep"]
    with sqlite3.connect(path) as conn:
        assert conn.execute("SELECT python_version FROM environment").fetchall() == [("3.14",)]
        assert conn.execute("PRAGMA foreign_key_check").fetchall() == []

    db.retain_test_executions([], "3.14")
    assert db.get_recorded_tests() == []
    assert db.get_stats()["fingerprint_count"] == 0
    assert db.get_stats()["baseline_count"] == 1


@pytest.mark.parametrize("order", [("a", "b"), ("b", "a")])
def test_cached_execution_outside_shard_cannot_overwrite_fresh_result(tmp_path, order):
    old = _fingerprint(tmp_path, 17)
    current = _fingerprint(tmp_path, "17 + 0")
    merged = _core.PytestDiffDatabase(str(tmp_path / "merged.db"))
    for name in order:
        path = tmp_path / f"{name}.db"
        db = _shard(path, current)
        db.save_test_execution("a", [old], 0.1, False)
        db.save_test_execution(name, [current], 0.1, False)
        db.retain_test_executions([name], "3.12")
        db.close()
        merged.merge_baseline_from(str(path))

    assert merged.get_affected_tests({current.filename: current.checksums}) == ["a", "b"]


@pytest.mark.parametrize(
    ("existing", "incoming"),
    [("2", "building"), ("building", "2"), ("1", "2"), (None, "2"), ("2", None)],
)
def test_incompatible_format_preserves_previous_snapshot(tmp_path, existing, incoming):
    fp = _fingerprint(tmp_path, 1)
    db = _shard(tmp_path / "current.db", fp, existing)
    path = tmp_path / "incoming.db"
    _shard(path, fp, incoming).close()
    with pytest.raises(RuntimeError, match="building|formats"):
        db.merge_baseline_from(str(path))
    assert db.get_metadata("baseline_format") == existing


def test_interrupted_first_input_rejected_before_publication(tmp_path):
    db = _core.PytestDiffDatabase(str(tmp_path / "target.db"))
    path = tmp_path / "shard.db"
    _shard(path, _fingerprint(tmp_path, 1), "building").close()
    with pytest.raises(RuntimeError, match="building"):
        db.merge_baseline_from(str(path))
    assert db.get_metadata("baseline_format") is None
    assert db.get_stats()["baseline_count"] == 0


@pytest.mark.parametrize("version", [None, "2"])
def test_same_commit_conflicting_content_rejected_regardless_of_format(tmp_path, version):
    current = _fingerprint(tmp_path, 1)
    db = _core.PytestDiffDatabase(str(tmp_path / "target.db"))
    for name in ("one", "two"):
        path = tmp_path / f"{name}.db"
        _shard(path, current, version).close()
        db.merge_baseline_from(str(path))
    conflict = tmp_path / "conflict.db"
    _shard(conflict, _fingerprint(tmp_path, 2), version).close()
    with pytest.raises(RuntimeError, match="service.py"):
        db.merge_baseline_from(str(conflict))
    stored = db.get_baseline_fingerprint("service.py")
    assert stored is not None and stored.file_hash == current.file_hash


def test_conflicting_watched_inputs_rejected(tmp_path):
    fp = _fingerprint(tmp_path, 1)
    db = _shard(tmp_path / "current.db", fp, watch="old")
    path = tmp_path / "incoming.db"
    _shard(path, fp, watch="new").close()
    with pytest.raises(RuntimeError, match="watch_digest"):
        db.merge_baseline_from(str(path))
    assert db.get_metadata("watch_digest") == "old"


def test_shared_calls_in_different_shards_are_combined(tmp_path):
    import json

    target = _core.PytestDiffDatabase(str(tmp_path / "target.db"))
    fp = _fingerprint(tmp_path, 1)
    for i in (0, 1):
        path = tmp_path / f"part{i}.db"
        shard = _shard(path, fp)
        shard.set_metadata("baseline_shared_blocks", json.dumps({"service.py": [i, 42]}))
        shard.close()
        target.merge_baseline_from(str(path))
    assert json.loads(target.get_metadata("baseline_shared_blocks") or "{}") == {
        "service.py": [0, 1, 42]
    }


@pytest.mark.parametrize(
    ("revisions", "expected"),
    [
        (["a", "a", "a"], "a"),
        (["a", "b", "b"], ""),
        (["a", "b", "a"], ""),
        (["a", None, "a"], ""),
        ([None, "a", "a"], ""),
        (["a", "", "a"], ""),
    ],
)
def test_merge_keeps_only_a_revision_shared_by_every_shard(tmp_path, revisions, expected):
    combined = tmp_path / "combined.db"
    db = _core.PytestDiffDatabase(str(combined))
    for index, revision in enumerate(revisions):
        shard = tmp_path / f"shard-{index}.db"
        source = _core.PytestDiffDatabase(str(shard))
        if revision is not None:
            source.set_metadata("baseline_commit", revision)
        source.close()
        db.merge_baseline_from(str(shard))
    assert db.get_metadata("baseline_commit") == expected
    db.close()

    # A previous aggregate is itself a possible input to a second merge.
    for index, paths in enumerate(((combined, shard), (shard, combined))):
        nested = _core.PytestDiffDatabase(str(tmp_path / f"nested-{index}.db"))
        for path in paths:
            nested.merge_baseline_from(str(path))
        assert nested.get_metadata("baseline_commit") == expected


def test_mixed_revision_merge_cannot_satisfy_a_pinned_download(pytester):
    from pytest_difftest.cli import merge_databases

    pytester.makepyfile("def test_example(): pass")
    first = pytester.path / "one.db"
    last = pytester.path / "two.db"
    merged = pytester.path / "mixed.db"
    fp = _fingerprint(pytester.path, 1)
    _shard(first, fp, commit="a" * 40).close()
    _shard(last, fp, commit="b" * 40).close()
    assert merge_databases(str(merged), [str(first), str(last)]) == 0
    result = pytester.runpytest_subprocess(
        "--diff", f"--diff-remote={merged.as_uri()}", "--diff-expected-commit", "b" * 40
    )
    assert result.ret == 1
    assert "expected " + "b" * 40 in result.stderr.str()

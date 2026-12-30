"""Regression tests for SQLite snapshots, including older local databases."""

import json
import sqlite3

import pytest

from pytest_difftest import _core


def _fingerprint(root, value):
    path = root / "module.py"
    path.write_text(f"VALUE = {value}\n")
    return _core.calculate_fingerprint(str(path), str(root))


def test_batch_reuses_shared_dependencies_and_replaces_only_the_current_environment(tmp_path):
    db = _core.PytestDiffDatabase(str(tmp_path / "local.db"))
    first = _fingerprint(tmp_path, 1)
    second = _fingerprint(tmp_path, 2)
    db.save_test_executions([("a", [first], 0.1, False), ("b", [first], 0.1, False)], "3.12")
    assert db.get_stats()["fingerprint_count"] == 1
    stored = db.get_fingerprint(first.filename)
    assert stored is not None and stored.file_hash == first.file_hash

    db.save_test_execution("b", [first], 0.1, False, "3.13")
    db.save_test_executions([("a", [second], 0.1, False), ("b", [second], 0.1, False)], "3.12")

    assert db.get_stats()["test_count"] == 3
    stored = db.get_fingerprint(first.filename)
    assert stored is not None and stored.file_hash == second.file_hash
    assert db.get_affected_tests({first.filename: first.checksums}) == ["b"]
    assert db.get_affected_tests({second.filename: second.checksums}) == ["a", "b"]
    assert db.get_affected_tests({first.filename: first.checksums + second.checksums}) == ["a", "b"]


def test_bad_entry_rolls_back_the_whole_worker_batch(tmp_path):
    db = _core.PytestDiffDatabase(str(tmp_path / "local.db"))
    fp = _fingerprint(tmp_path, 1)
    with pytest.raises(RuntimeError):
        db.save_test_executions([("a", [fp], 0.1, False), ("b", [fp, fp], 0.1, False)])

    assert db.get_recorded_tests() == []
    assert db.get_stats()["fingerprint_count"] == 0


def test_legacy_import_removes_previous_dependencies_and_metadata(tmp_path):
    legacy = tmp_path / "legacy.db"
    with sqlite3.connect(legacy) as conn:
        conn.execute(
            "CREATE TABLE baseline_fp(filename, method_checksums, mtime, fsha, created_at)"
        )
    db = _core.PytestDiffDatabase(str(tmp_path / "local.db"))
    fp = _fingerprint(tmp_path, 1)
    db.set_metadata("baseline_commit", "previous")
    db.save_test_execution("a", [fp], 0.1, False)
    assert db.get_fingerprint(fp.filename) is not None

    db.import_baseline_from(str(legacy))

    assert db.get_metadata("baseline_commit") is None
    assert db.get_recorded_tests() == []
    assert db.get_fingerprint(fp.filename) is None


@pytest.mark.parametrize("operation", ["import_baseline_from", "merge_baseline_from"])
def test_failed_copy_preserves_previous_snapshot_and_allows_retry(tmp_path, operation):
    db = _core.PytestDiffDatabase(str(tmp_path / "local.db"))
    fp = _fingerprint(tmp_path, 1)
    db.set_metadata("baseline_commit", "previous")
    db.save_baseline_fingerprint(fp)
    db.save_test_execution("a", [fp], 0.1, False)
    source_path = tmp_path / "incoming.db"
    source = _core.PytestDiffDatabase(str(source_path))
    source.set_metadata("baseline_commit", "incoming")
    source.save_baseline_fingerprint(_fingerprint(tmp_path, 2))
    source.close()
    with sqlite3.connect(source_path) as conn:
        conn.execute("DROP TABLE test_execution_file_fp")

    copy = getattr(db, operation)
    with pytest.raises(RuntimeError):
        copy(str(source_path))

    assert db.get_metadata("baseline_commit") == "previous"
    stored = db.get_baseline_fingerprint(fp.filename)
    assert stored is not None and stored.file_hash == fp.file_hash
    assert db.get_affected_tests({fp.filename: fp.checksums}) == ["a"]
    _core.PytestDiffDatabase(str(source_path)).close()
    copy(str(source_path))
    expected = "incoming" if operation == "import_baseline_from" else ""
    assert db.get_metadata("baseline_commit") == expected


def test_merge_keeps_failed_tests_from_all_shards(tmp_path):
    db = _core.PytestDiffDatabase(str(tmp_path / "local.db"))
    for i, failed in enumerate([["a", "b"], ["b", "c"], []]):
        path = tmp_path / f"shard-{i}.db"
        source = _core.PytestDiffDatabase(str(path))
        source.set_metadata("baseline_failed_nodeids", json.dumps(failed))
        source.close()
        db.merge_baseline_from(str(path))

    failed_nodes = db.get_metadata("baseline_failed_nodeids")
    assert failed_nodes is not None and json.loads(failed_nodes) == ["a", "b", "c"]


def test_large_change_set_does_not_exceed_sqlite_parameter_limit(tmp_path):
    db = _core.PytestDiffDatabase(str(tmp_path / "local.db"))
    fp = _fingerprint(tmp_path, 1)
    db.save_test_execution("a", [fp], 0.1, False)
    changes = {f"unused-{i}.py": [i] for i in range(33000)}
    changes[fp.filename] = fp.checksums

    assert db.get_affected_tests(changes) == ["a"]


def test_baseline_sweep_retains_fingerprints_shared_with_an_unchanged_test(tmp_path):
    path = str(tmp_path / "local.db")
    db = _core.PytestDiffDatabase(path)
    first = _fingerprint(tmp_path, 1)
    second = _fingerprint(tmp_path, 2)
    third = _fingerprint(tmp_path, 3)
    db.save_test_executions([("a", [first], 0.1, False), ("b", [first], 0.1, False)])
    db.save_test_execution("a", [second], 0.1, False)
    db.save_test_execution("a", [third], 0.1, False)

    _core.save_baseline(path, str(tmp_path), False, [str(tmp_path)], True)

    assert db.get_stats()["fingerprint_count"] == 2
    assert db.get_affected_tests({first.filename: first.checksums}) == ["b"]
    assert db.get_affected_tests({third.filename: third.checksums}) == ["a"]

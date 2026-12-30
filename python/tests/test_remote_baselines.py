"""Remote snapshots must not be confused with a previous local import."""

from __future__ import annotations

import logging
import os
from pathlib import Path
from unittest.mock import MagicMock

import pytest

from pytest_difftest import _core
from pytest_difftest._storage_ops import download_and_import_baseline
from pytest_difftest.cli import merge_databases
from pytest_difftest.storage.s3 import S3Storage


def _snapshot(path: Path, name: str, commit: str | None = None) -> Path:
    path.parent.mkdir(parents=True, exist_ok=True)
    source = path.with_name(f"{name}.py")
    source.write_text("pass")
    db = _core.PytestDiffDatabase(str(path))
    db.save_baseline_fingerprint(_core.calculate_fingerprint(str(source), str(path.parent)))
    if commit:
        db.set_metadata("baseline_commit", commit)
    db.close()
    return path


def _files(path: Path) -> int:
    db = _core.PytestDiffDatabase(str(path))
    count = db.get_stats()["baseline_count"]
    db.close()
    return count


@pytest.fixture
def import_remote(tmp_path):
    path = tmp_path / "local.db"
    db = _core.PytestDiffDatabase(str(path))

    def load(remote, **kwargs):
        download_and_import_baseline(
            None,
            remote.parent.as_uri() + "/",
            remote.name,
            db,
            path,
            str(tmp_path),
            logging.getLogger("test"),
            **kwargs,
        )
        return db

    yield load
    db.close()


def test_switch_sources_with_same_name_and_older_timestamp(tmp_path, import_remote):
    first = _snapshot(tmp_path / "one" / "baseline.db", "one")
    second = _snapshot(tmp_path / "two" / "baseline.db", "two")
    os.utime(second, (1, 1))
    assert import_remote(first).get_baseline_fingerprint("one.py")
    assert import_remote(second).get_baseline_fingerprint("two.py")
    assert import_remote(first).get_baseline_fingerprint("one.py")


def test_switch_back_to_cached_key_replaces_current_import(tmp_path, import_remote):
    first = _snapshot(tmp_path / "one.db", "one")
    second = _snapshot(tmp_path / "two.db", "two")
    import_remote(first)
    import_remote(second)
    assert import_remote(first).get_baseline_fingerprint("one.py")


def test_reject_invalid_reference_instead_of_using_local_data(tmp_path, import_remote):
    path = _snapshot(tmp_path / "good.db", "good")
    import_remote(path)
    with pytest.raises(FileNotFoundError):
        import_remote(tmp_path / "missing.db")
    corrupt = tmp_path / "bad.db"
    corrupt.write_bytes(b"not sqlite")
    with pytest.raises(RuntimeError):
        import_remote(corrupt)


def test_commit_check_before_import_and_on_cache_hit(tmp_path, import_remote):
    path = _snapshot(tmp_path / "first.db", "one", "a" * 40)
    db = import_remote(path, expected_commit="a" * 40)
    with pytest.raises(ValueError, match="expected"):
        import_remote(path, expected_commit="b" * 40)
    other = _snapshot(tmp_path / "second.db", "two")
    with pytest.raises(ValueError, match="expected"):
        import_remote(other, expected_commit="b" * 40)
    assert db.get_baseline_fingerprint("one.py")


def test_merge_single_url_excludes_siblings(tmp_path):
    path = _snapshot(tmp_path / "remote" / "job", "one")
    _snapshot(path.parent / "other.db", "other")
    out = tmp_path / "out.db"
    assert merge_databases(str(out), [path.as_uri()]) == 0
    db = _core.PytestDiffDatabase(str(out))
    assert db.get_baseline_fingerprint("one.py")
    assert not db.get_baseline_fingerprint("other.py")


def test_merge_distinct_files_with_same_name(tmp_path):
    one = _snapshot(tmp_path / "one" / "job.db", "one")
    two = _snapshot(tmp_path / "two" / "job.db", "two")
    out = tmp_path / "out.db"
    assert merge_databases(str(out), [one.as_uri(), two.as_uri()]) == 0
    assert _files(out) == 2


def test_merge_nested_files_with_same_name(tmp_path):
    remote = tmp_path / "remote"
    _snapshot(remote / "one" / "job.db", "one")
    _snapshot(remote / "two" / "job.db", "two")
    out = tmp_path / "out.db"
    assert merge_databases(str(out), [remote.as_uri() + "/"]) == 0
    assert _files(out) == 2


def test_merge_validates_each_commit_and_preserves_output_on_error(tmp_path):
    one = _snapshot(tmp_path / "one.db", "one", "a" * 40)
    two = _snapshot(tmp_path / "two.db", "two", "b" * 40)
    out = _snapshot(tmp_path / "out.db", "old")
    original = out.read_bytes()
    assert merge_databases(str(out), [str(one), str(two)], expected_commit="a" * 40) == 1
    assert out.read_bytes() == original
    assert merge_databases(str(out), [str(one)], expected_commit="a" * 40) == 0
    assert _files(out) == 1


def test_failing_merge_never_publishes_partial_results(tmp_path):
    good = _snapshot(tmp_path / "one.db", "one")
    bad = tmp_path / "bad.db"
    bad.write_bytes(b"not sqlite")
    out = _snapshot(tmp_path / "output.db", "old")
    original = out.read_bytes()
    assert merge_databases(str(out), [str(good), str(bad)]) == 1
    assert out.read_bytes() == original


def test_empty_prefix_among_valid_sources_is_an_error(tmp_path):
    good = _snapshot(tmp_path / "one.db", "one")
    out = tmp_path / "output.db"
    assert merge_databases(str(out), [str(good), (tmp_path / "missing").as_uri() + "/"]) == 1
    assert not out.exists()


def test_s3_broken_stream_preserves_previous_download(tmp_path):
    def chunks(**kwargs):
        yield b"partial"
        raise OSError("interrupted transfer")

    storage = S3Storage("s3://bucket/")
    storage._client = MagicMock()
    body = MagicMock()
    body.iter_chunks.side_effect = chunks
    storage._client.get_object.return_value = {"Body": body, "ETag": "new"}
    target = tmp_path / "cached.db"
    target.write_bytes(b"previous")
    with pytest.raises(OSError):
        storage.download("job.db", target)
    assert target.read_bytes() == b"previous"
    body.close.assert_called_once()


def test_cache_hit_skips_sqlite_import_until_local_baseline_changes(tmp_path, import_remote):
    source = _snapshot(tmp_path / "source.db", "one")
    db = import_remote(source)
    db.set_metadata("remote_baseline_etag", "cache-hit")
    assert import_remote(source).get_metadata("remote_baseline_etag") == "cache-hit"
    db.clear_baseline()
    db.set_metadata("remote_baseline_etag", "")
    assert import_remote(source).get_baseline_fingerprint("one.py")


def test_metadata_only_changes_keep_the_cache_but_replaced_bytes_invalidate_it(tmp_path):
    from pytest_difftest.storage.local import LocalStorage

    storage = LocalStorage(tmp_path.as_uri())
    source = tmp_path / "source.db"
    source.write_bytes(b"first")
    cached = tmp_path / "copy.db"
    assert storage.download(source.name, cached)
    # Opening an SQLite database can update file metadata on macOS.
    os.utime(cached, (1, 1))
    assert not storage.download(source.name, cached)
    cached.write_bytes(b"other")
    os.utime(cached, (1, 1))
    assert storage.download(source.name, cached)
    assert cached.read_bytes() == b"first"
    times = source.stat()
    source.write_bytes(b"third")
    os.utime(source, ns=(times.st_atime_ns, times.st_mtime_ns))
    assert storage.download(source.name, cached)
    assert cached.read_bytes() == b"third"


def test_file_url_decodes_spaces_and_handles_relative_paths(tmp_path, monkeypatch):
    monkeypatch.chdir(tmp_path)
    src = _snapshot(tmp_path / "dir with spaces" / "job shard", "one")
    uri = "file://./dir%20with%20spaces/job%20shard"
    assert merge_databases("out.db", [uri]) == 0
    assert _files(Path("out.db")) == 1
    assert merge_databases("out.db", [src.as_uri()]) == 0
    assert _files(Path("out.db")) == 1


def test_s3_cache_validates_source_and_file_before_sending_etag(tmp_path):
    storage = S3Storage("s3://bucket/")
    storage._client = MagicMock()
    body = MagicMock()
    body.iter_chunks.return_value = [b"ok"]
    storage._client.get_object.return_value = {"Body": body, "ETag": "original"}
    target = tmp_path / "cached.db"
    storage.download("job.db", target)
    storage.download("job.db", target)
    assert storage._client.get_object.call_args.kwargs["IfNoneMatch"] == "original"

    target.write_bytes(b"truncated")
    storage.download("job.db", target)
    assert "IfNoneMatch" not in storage._client.get_object.call_args.kwargs
    storage.download("other.db", target)
    assert "IfNoneMatch" not in storage._client.get_object.call_args.kwargs


def test_s3_nested_prefix_with_repeated_file_names(tmp_path):
    moto = pytest.importorskip("moto")
    import boto3

    with moto.mock_aws():
        client = boto3.client("s3", region_name="us-east-1")
        client.create_bucket(Bucket="test-bucket")
        storage = S3Storage("s3://test-bucket/nested/")
        storage._client = client
        for key in ["one", "two"]:
            client.put_object(Bucket="test-bucket", Key=f"nested/{key}/job.db", Body=key.encode())

        files = storage.download_all(tmp_path / "cache")
        assert sorted(path.read_bytes() for path in files) == [b"one", b"two"]


def test_reused_storage_respects_new_url(tmp_path):
    from pytest_difftest._storage_ops import init_storage

    one = (tmp_path / "one").as_uri()
    two = (tmp_path / "two").as_uri()
    storage = init_storage(None, one)
    assert init_storage(storage, one) is storage
    assert init_storage(storage, two).root == tmp_path / "two"
    with pytest.raises(ValueError):
        init_storage(storage, "unsupported://host/")


@pytest.mark.parametrize("input_uri,output_uri", [(True, True), (True, False), (False, True)])
def test_merge_empty_prefix_cannot_republish_previous_output(tmp_path, input_uri, output_uri):
    folder = tmp_path / "with spaces"
    out = _snapshot(folder / "merged result.db", "old")
    original = out.read_bytes()
    source = folder.as_uri() + "/" if input_uri else str(folder)
    destination = out.as_uri() if output_uri else str(out)

    assert merge_databases(destination, [source]) == 1
    assert out.read_bytes() == original


def test_merge_file_prefix_skips_only_exact_output(tmp_path):
    folder = tmp_path / "shards"
    _snapshot(folder / "one" / "job.db", "one")
    _snapshot(folder / "two" / "job.db", "two")
    out = _snapshot(folder / "result" / "job.db", "old")

    assert merge_databases(out.as_uri(), [folder.as_uri() + "/"]) == 0
    assert _files(out) == 2


def test_merge_s3_prefix_skips_only_exact_output(tmp_path):
    moto = pytest.importorskip("moto")
    import boto3

    with moto.mock_aws():
        client = boto3.client("s3", region_name="us-east-1")
        client.create_bucket(Bucket="test-bucket")
        prefix = "s3://test-bucket/shards/"
        output = prefix + "result/job.db"
        client.put_object(Bucket="test-bucket", Key="shards/result/job.db", Body=b"old")
        for key in ["one", "two"]:
            path = _snapshot(tmp_path / f"{key}.db", key)
            client.put_object(
                Bucket="test-bucket", Key=f"shards/{key}/job.db", Body=path.read_bytes()
            )

        assert merge_databases(output, [prefix]) == 0
        out = tmp_path / "out.db"
        client.download_file("test-bucket", "shards/result/job.db", str(out))
        assert _files(out) == 2

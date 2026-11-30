import concurrent.futures
import hashlib
import io as _io
import pathlib
import tempfile
import threading
import time

import dagster as dg
import pytest
from upath import UPath

from appmana_dagster_common import storage

PARTS = dg.StaticPartitionsDefinition(["p1", "p2"])


def _tree(root: pathlib.Path, files: dict[str, bytes | str]) -> pathlib.Path:
    for rel, content in files.items():
        p = root / rel
        p.parent.mkdir(parents=True, exist_ok=True)
        if isinstance(content, bytes):
            p.write_bytes(content)
        else:
            p.write_text(content)
    return root


def _files(root) -> dict[str, str]:
    root = pathlib.Path(root)
    return {str(p.relative_to(root)): p.read_text() for p in sorted(root.rglob("*")) if p.is_file()}


class FakeS3:
    def __init__(self, *, multipart_etags: set[str] | None = None):
        self.objects: dict[str, bytes] = {}
        self.multipart_etags = set(multipart_etags or ())
        self.puts: list[str] = []
        self.uploads: list[str] = []
        self.gets: list[str] = []
        self.downloads: list[str] = []
        self.deletes: list[str] = []
        self.delete_batches: list[int] = []
        self._lock = threading.Lock()

    def get_paginator(self, op):
        assert op == "list_objects_v2"
        s3 = self

        class _Pag:
            def paginate(self, Bucket, Prefix):
                with s3._lock:
                    contents = []
                    for k, v in sorted(s3.objects.items()):
                        if not k.startswith(Prefix):
                            continue
                        etag = (
                            f'"{hashlib.md5(v).hexdigest()}-2"'
                            if k in s3.multipart_etags
                            else f'"{hashlib.md5(v).hexdigest()}"'
                        )
                        contents.append({"Key": k, "Size": len(v), "ETag": etag})
                return [{"Contents": contents}]

        return _Pag()

    def put_object(self, Bucket, Key, Body):
        with self._lock:
            self.objects[Key] = Body
            self.puts.append(Key)

    def upload_file(self, Filename, Bucket, Key):
        data = pathlib.Path(Filename).read_bytes()
        with self._lock:
            self.objects[Key] = data
            self.uploads.append(Key)

    def get_object(self, Bucket, Key):
        with self._lock:
            self.gets.append(Key)
            return {"Body": _io.BytesIO(self.objects[Key])}

    def download_file(self, Bucket, Key, Filename):
        with self._lock:
            self.downloads.append(Key)
            data = self.objects[Key]
        pathlib.Path(Filename).write_bytes(data)

    def delete_objects(self, Bucket, Delete):
        with self._lock:
            self.delete_batches.append(len(Delete["Objects"]))
            for obj in Delete["Objects"]:
                self.objects.pop(obj["Key"], None)
                self.deletes.append(obj["Key"])


@pytest.mark.parametrize("base", ["memory", "local"])
def test_roundtrip_replace_and_unpartitioned_all(tmp_path, base):
    root = f"memory://dagster-common-{tmp_path.name}/dagster" if base == "memory" else str(tmp_path / "store" / "dagster")
    io = storage.DirectoryIOManager(base=root)
    produced = {"images/x.png": "x", "images/y.txt": "y", "dataset.toml": "t"}
    seen = {}

    @dg.asset(partitions_def=PARTS)
    def tree(context):
        out = tmp_path / "out" / f"{context.partition_key}-{context.run.run_id}"
        out.mkdir(parents=True)
        return _tree(out, produced)

    @dg.asset(partitions_def=PARTS)
    def reader(context, tree):
        seen[context.partition_key] = _files(tree)
        return _tree(tmp_path / "r" / f"{context.partition_key}-{context.run.run_id}", {"n.txt": "ok"})

    @dg.asset
    def whole():
        return _tree(tmp_path / "whole", {"a/b.txt": "unpartitioned"})

    assert dg.materialize([tree, reader, whole], partition_key="p1", resources={"io_manager": io}).success
    assert seen["p1"] == produced
    stored_whole = UPath(root) / "whole" / "all"
    assert sorted(str(p.relative_to(stored_whole)) for p in stored_whole.rglob("*") if p.is_file()) == ["a/b.txt"]

    del produced["images/y.txt"]
    assert dg.materialize([tree, reader], partition_key="p1", resources={"io_manager": io}).success
    assert seen["p1"] == {"images/x.png": "x", "dataset.toml": "t"}


def test_scratch_metadata_and_cleanup_on_failure(tmp_path, monkeypatch):
    scratch = tmp_path / "tmp"
    scratch.mkdir()
    monkeypatch.setattr(tempfile, "tempdir", str(scratch))
    io = storage.DirectoryIOManager(base=str(tmp_path / "store" / "dagster"))

    @dg.asset(partitions_def=PARTS)
    def tree():
        return _tree(pathlib.Path(tempfile.mkdtemp(prefix=storage.DEFAULT_SCRATCH_PREFIX + "asset-")) / "tree",
                     {"a.txt": "alpha", "sub/b.txt": "beta"})

    res = dg.materialize([tree], partition_key="p1", resources={"io_manager": io})
    assert res.success
    [mat] = res.asset_materializations_for_node("tree")
    assert mat.metadata["files"].value == 2
    assert list(scratch.iterdir()) == []

    from fsspec.implementations.local import LocalFileSystem
    orig_put = LocalFileSystem.put
    monkeypatch.setattr(LocalFileSystem, "put", lambda self, *a, **kw: (_ for _ in ()).throw(OSError("disk full")))
    res_fail = dg.materialize([tree], partition_key="p2", resources={"io_manager": io}, raise_on_error=False)
    assert not res_fail.success
    assert list(scratch.iterdir()) == []
    monkeypatch.setattr(LocalFileSystem, "put", orig_put)


def test_s3_md5_etag_diff_sync_large_file_and_multipart_etag(tmp_path, monkeypatch):
    monkeypatch.setattr(storage, "SIMPLE_TRANSFER_MAX_BYTES", 1024)
    s3 = FakeS3(multipart_etags={"dagster/training_set/p1/mp.bin"})
    s3.objects["dagster/training_set/p1/same.txt"] = b"unchanged"
    s3.objects["dagster/training_set/p1/changed.txt"] = b"old-bytes"
    s3.objects["dagster/training_set/p1/mp.bin"] = b"x" * 16
    s3.objects["dagster/training_set/p1/stale.txt"] = b"remove-me"

    big_payload = b"Z" * 2048
    local_dir = _tree(
        tmp_path / "out",
        {
            "same.txt": b"unchanged",
            "changed.txt": b"new-bytes",
            "mp.bin": b"x" * 16,  # multipart ETag has '-' suffix -> must re-upload for safety
            "big.bin": big_payload,  # > SIMPLE_TRANSFER_MAX_BYTES -> upload_file / download_file
            "added.txt": b"hello",
        },
    )
    local_sizes = storage.local_sizes(local_dir)
    path = UPath("s3://test-bucket/dagster/training_set/p1")
    stored = storage.s3_sync_tree(local_dir, path, local_sizes, s3=s3)

    assert sorted(s3.puts) == [
        "dagster/training_set/p1/added.txt",
        "dagster/training_set/p1/changed.txt",
        "dagster/training_set/p1/mp.bin",
    ]
    assert s3.uploads == ["dagster/training_set/p1/big.bin"]
    assert s3.deletes == ["dagster/training_set/p1/stale.txt"]
    assert stored == local_sizes

    dl_dir = tmp_path / "dl"
    storage.s3_download_tree(path, dl_dir, s3=s3)
    assert s3.downloads == ["dagster/training_set/p1/big.bin"]
    assert (dl_dir / "big.bin").read_bytes() == big_payload
    assert (dl_dir / "same.txt").read_bytes() == b"unchanged"


def test_s3_stale_deletion_batches_by_1000(tmp_path):
    s3 = FakeS3()
    for i in range(1250):
        s3.objects[f"dagster/a/p1/stale_{i:04d}.txt"] = b"old"
    local_dir = _tree(tmp_path / "out", {"keep.txt": "keep"})
    path = UPath("s3://test-bucket/dagster/a/p1")
    stored = storage.s3_sync_tree(local_dir, path, storage.local_sizes(local_dir), s3=s3)
    assert s3.delete_batches == [1000, 250]
    assert stored == {"keep.txt": 4}


def test_run_bounded_enforces_max_in_flight():
    active = 0
    peak = 0
    lock = threading.Lock()
    results = []

    def work(x):
        nonlocal active, peak
        with lock:
            active += 1
            peak = max(peak, active)
        time.sleep(0.005)
        with lock:
            active -= 1
            results.append(x)

    with concurrent.futures.ThreadPoolExecutor(max_workers=16) as pool:
        storage.run_bounded(pool, work, range(40), max_in_flight=4)
    assert sorted(results) == list(range(40))
    assert peak <= 4


def test_s3_download_empty_raises_and_cleans_tempdir(tmp_path, monkeypatch):
    scratch = tmp_path / "tmp"
    scratch.mkdir()
    monkeypatch.setattr(tempfile, "tempdir", str(scratch))
    s3 = FakeS3()
    mgr = storage.DirectoryTreeIOManager(base_path=UPath("s3://test-bucket/dagster"), s3_factory=lambda: s3)
    ctx = dg.build_input_context(asset_key=dg.AssetKey("missing_asset"))
    with pytest.raises(FileNotFoundError, match="missing_asset"):
        mgr.load_from_path(ctx, UPath("s3://test-bucket/dagster/missing_asset/all"))
    assert list(scratch.iterdir()) == []


def test_instances_do_not_share_loaded_state(tmp_path):
    a = storage.DirectoryTreeIOManager(base_path=UPath(str(tmp_path / "a")))
    b = storage.DirectoryTreeIOManager(base_path=UPath(str(tmp_path / "b")))
    a._loaded["step1"] = [tmp_path / "x"]
    assert "step1" not in b._loaded


def test_retry_s3_retries_transient_and_stops_on_missing(monkeypatch):
    monkeypatch.setattr(storage.time, "sleep", lambda _: None)
    calls = []

    def flaky():
        calls.append(1)
        if len(calls) < 3:
            raise TimeoutError("transient")
        return "ok"

    assert storage.retry_s3("test", flaky) == "ok"
    assert len(calls) == 3

    class NoSuchKey(Exception):
        pass

    missing_calls = []

    def gone():
        missing_calls.append(1)
        raise NoSuchKey("nope")

    with pytest.raises(NoSuchKey):
        storage.retry_s3("missing", gone)
    assert len(missing_calls) == 1

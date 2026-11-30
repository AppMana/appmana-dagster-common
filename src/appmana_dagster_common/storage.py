"""Generic Dagster DirectoryTreeIOManager over S3 / SeaweedFS or any fsspec filesystem.

Features:
- MD5 ETag diff sync (`s3_sync_tree`): skips re-uploading files whose `(Size, ETag)` already match S3.
- Bounded in-flight futures (`max_in_flight=128`) so 100k-file trees never spike memory.
- Direct `put_object`/`get_object` for small files (`<= 8 MiB`) and `upload_file`/`download_file` for large files.
- Thread-safe cached boto3 S3 client reuse with adaptive retries.
- 1,000-key batched stale-object deletion and post-upload completeness verification.
- Instance-scoped, lock-protected scratch tracking with guaranteed `finally:` cleanup even on failures.
- Accurate pre-cleanup `files` metadata count.
"""
from __future__ import annotations

import concurrent.futures
import hashlib
import os
import pathlib
import shutil
import sys
import tempfile
import threading
import time
from typing import Callable

import dagster as dg
from upath import UPath

SIMPLE_TRANSFER_MAX_BYTES = 8 * 1024 * 1024  # 8 MiB
S3_MAX_ATTEMPTS = 20
S3_RETRY_MODE = "adaptive"
RETRY_ATTEMPTS = 5
DEFAULT_SCRATCH_PREFIX = "dagster-dir-"

_S3_CLIENT_CACHE: dict[tuple[str, str, str, str], object] = {}
_S3_CLIENT_LOCK = threading.Lock()


def _is_missing_error(exc: Exception) -> bool:
    if type(exc).__name__ in ("NoSuchKey", "NotFound"):
        return True
    code = str(((getattr(exc, "response", None) or {}).get("Error") or {}).get("Code", ""))
    return code in ("404", "NoSuchKey", "NotFound")


def retry_s3(what: str, fn: Callable, *, attempts: int = RETRY_ATTEMPTS):
    """Retry transient S3 errors with linear backoff; missing-object errors raise immediately."""
    for attempt in range(1, attempts + 1):
        try:
            return fn()
        except Exception as exc:  # noqa: BLE001
            if _is_missing_error(exc) or attempt == attempts or getattr(exc, "transient", True) is False:
                raise
            print(f"appmana-dagster-common: {what}: {exc}; attempt {attempt + 1} of {attempts}", file=sys.stderr, flush=True)
            time.sleep(attempt)


def s3_retries() -> dict[str, object]:
    return {"mode": S3_RETRY_MODE, "max_attempts": S3_MAX_ATTEMPTS}


def s3_client(
    *,
    endpoint_url: str | None = None,
    region_name: str | None = None,
    access_key_id: str | None = None,
    secret_access_key: str | None = None,
):
    """Return a cached boto3 S3 client with adaptive retries and a 64-connection pool."""
    import boto3
    from botocore.config import Config

    ep = endpoint_url or os.environ.get("AWS_ENDPOINT_URL_S3") or os.environ.get("AWS_ENDPOINT_URL") or ""
    region = region_name or os.environ.get("AWS_REGION", "us-east-1")
    ak = access_key_id if access_key_id is not None else os.environ.get("AWS_ACCESS_KEY_ID", "")
    sk = secret_access_key if secret_access_key is not None else os.environ.get("AWS_SECRET_ACCESS_KEY", "")
    cache_key = (ep, region, ak, sk)
    with _S3_CLIENT_LOCK:
        client = _S3_CLIENT_CACHE.get(cache_key)
        if client is None:
            kwargs: dict[str, object] = {
                "region_name": region,
                "config": Config(retries=s3_retries(), connect_timeout=120, read_timeout=600, max_pool_connections=64),
            }
            if ep:
                kwargs["endpoint_url"] = ep
            if ak:
                kwargs["aws_access_key_id"] = ak
            if sk:
                kwargs["aws_secret_access_key"] = sk
            client = boto3.client("s3", **kwargs)
            _S3_CLIENT_CACHE[cache_key] = client
        return client


def scratch_root(path, *, prefix: str = DEFAULT_SCRATCH_PREFIX) -> pathlib.Path | None:
    """Return the top-level temporary directory (`tempfile.gettempdir()/<prefix>...`) holding `path`, or None."""
    p = pathlib.Path(path).resolve()
    tmp = pathlib.Path(tempfile.gettempdir()).resolve()
    if tmp not in p.parents:
        return None
    top = tmp / p.relative_to(tmp).parts[0]
    return top if top.name.startswith(prefix) else None


def local_sizes(root) -> dict[str, int]:
    root = pathlib.Path(root)
    return {p.relative_to(root).as_posix(): p.stat().st_size for p in root.rglob("*") if p.is_file()}


def fsspec_stored_sizes(fs, root: str) -> dict[str, int]:
    root = root.rstrip("/")
    return {
        name[len(root) + 1 :]: info["size"]
        for name, info in fs.find(root, detail=True).items()
        if info.get("type") != "directory"
    }


def s3_bucket_prefix(path: UPath) -> tuple[str, str]:
    raw = path.path.strip("/")
    bucket, _, prefix = raw.partition("/")
    return bucket, prefix.rstrip("/")


def s3_stored_meta(s3, bucket: str, prefix: str) -> dict[str, tuple[int, str]]:
    """Return `{rel_path: (size_bytes, unquoted_etag)}` for every object under `prefix/`."""
    out: dict[str, tuple[int, str]] = {}
    pfx = f"{prefix}/" if prefix else ""
    paginator = s3.get_paginator("list_objects_v2")
    for page in paginator.paginate(Bucket=bucket, Prefix=pfx):
        for item in page.get("Contents", []):
            key = item["Key"]
            if key.startswith(pfx) and not key.endswith("/"):
                etag = str(item.get("ETag") or "").strip('"')
                out[key[len(pfx) :]] = (int(item["Size"]), etag)
    return out


def s3_stored_sizes(s3, bucket: str, prefix: str) -> dict[str, int]:
    return {rel: sz for rel, (sz, _) in s3_stored_meta(s3, bucket, prefix).items()}


def _file_md5_hex(path: pathlib.Path) -> str:
    h = hashlib.md5(usedforsecurity=False)
    with path.open("rb") as f:
        for chunk in iter(lambda: f.read(1 << 20), b""):
            h.update(chunk)
    return h.hexdigest()


def run_bounded(
    pool: concurrent.futures.ThreadPoolExecutor,
    fn: Callable,
    items,
    *,
    max_in_flight: int = 128,
) -> None:
    """Execute `fn` over `items` in `pool` keeping at most `max_in_flight` futures alive at once."""
    it = iter(items)
    pending: set[concurrent.futures.Future] = set()
    for _ in range(max_in_flight):
        try:
            pending.add(pool.submit(fn, next(it)))
        except StopIteration:
            break
    while pending:
        done, pending = concurrent.futures.wait(pending, return_when=concurrent.futures.FIRST_COMPLETED)
        for fut in done:
            fut.result()
            try:
                pending.add(pool.submit(fn, next(it)))
            except StopIteration:
                pass


def s3_sync_tree(
    obj: pathlib.Path,
    path: UPath,
    local: dict[str, int],
    *,
    s3=None,
    prior: dict[str, tuple[int, str]] | None = None,
    max_workers: int = 32,
    max_in_flight: int = 128,
) -> dict[str, int]:
    """Incrementally sync `obj` to `path` on S3, skipping unchanged MD5 ETags and deleting stale keys."""
    s3 = s3 or s3_client()
    bucket, prefix = s3_bucket_prefix(path)
    if prior is None:
        prior = retry_s3(f"list {path}", lambda: s3_stored_meta(s3, bucket, prefix))
    root = pathlib.Path(obj)

    def _upload_if_changed(rel: str) -> None:
        src = root / rel
        size = local[rel]
        prev = prior.get(rel)
        if prev is not None and prev[0] == size:
            prev_etag = prev[1]
            if prev_etag and "-" not in prev_etag and len(prev_etag) == 32:
                if _file_md5_hex(src) == prev_etag.lower():
                    return
        key = f"{prefix}/{rel}" if prefix else rel
        if size <= SIMPLE_TRANSFER_MAX_BYTES:
            data = src.read_bytes()
            retry_s3(f"put {key}", lambda: s3.put_object(Bucket=bucket, Key=key, Body=data))
        else:
            retry_s3(f"put {key}", lambda: s3.upload_file(str(src), bucket, key))

    with concurrent.futures.ThreadPoolExecutor(max_workers=max_workers) as pool:
        run_bounded(pool, _upload_if_changed, local.keys(), max_in_flight=max_in_flight)

    stale = [f"{prefix}/{rel}" if prefix else rel for rel in sorted(set(prior) - set(local))]
    for i in range(0, len(stale), 1000):
        batch = [{"Key": k} for k in stale[i : i + 1000]]
        retry_s3(
            f"delete {path} [{i}:{i + len(batch)}]",
            lambda b=batch: s3.delete_objects(Bucket=bucket, Delete={"Objects": b, "Quiet": True}),
        )

    return retry_s3(f"verify {path}", lambda: s3_stored_sizes(s3, bucket, prefix))


def s3_download_tree(
    path: UPath,
    dst: pathlib.Path,
    *,
    s3=None,
    max_workers: int = 32,
    max_in_flight: int = 128,
) -> None:
    """Download all objects under `path` on S3 into `dst` with bounded in-flight futures."""
    s3 = s3 or s3_client()
    bucket, prefix = s3_bucket_prefix(path)
    stored = retry_s3(f"list {path}", lambda: s3_stored_sizes(s3, bucket, prefix))
    if not stored:
        raise FileNotFoundError(f"{path} is empty")
    for d in {(dst / rel).parent for rel in stored}:
        d.mkdir(parents=True, exist_ok=True)

    def _download_one(rel: str) -> None:
        key = f"{prefix}/{rel}" if prefix else rel
        target = dst / rel
        if stored[rel] <= SIMPLE_TRANSFER_MAX_BYTES:
            data = retry_s3(f"get {key}", lambda: s3.get_object(Bucket=bucket, Key=key)["Body"].read())
            target.write_bytes(data)
        else:
            retry_s3(f"get {key}", lambda: s3.download_file(bucket, key, str(target)))

    with concurrent.futures.ThreadPoolExecutor(max_workers=max_workers) as pool:
        run_bounded(pool, _download_one, stored.keys(), max_in_flight=max_in_flight)


class DirectoryTreeIOManager(dg.UPathIOManager):
    """Dagster UPathIOManager storing asset directory trees under `<base>/<asset>/<partition>/`
    (or `<base>/<asset>/all/` when unpartitioned) on S3 or any fsspec filesystem."""

    extension = ""

    def __init__(
        self,
        base_path: UPath,
        *,
        scratch_prefix: str = DEFAULT_SCRATCH_PREFIX,
        s3_factory: Callable | None = None,
    ):
        super().__init__(base_path=base_path)
        self._scratch_prefix = scratch_prefix
        self._s3_factory = s3_factory or s3_client
        self._loaded: dict[str | None, list[pathlib.Path]] = {}
        self._last_file_count: dict[str | None, int] = {}
        self._lock = threading.Lock()

    def get_asset_relative_path(self, context) -> UPath:
        path = UPath(*context.asset_key.path)
        return path if context.has_asset_partitions else path / "all"

    def _cleanup_step(self, step_key: str | None, obj: pathlib.Path | None = None) -> None:
        with self._lock:
            dirs = list(self._loaded.pop(step_key, []))
        if obj is not None:
            sr = scratch_root(obj, prefix=self._scratch_prefix)
            if sr is not None:
                dirs.insert(0, sr)
        for local_dir in dirs:
            shutil.rmtree(local_dir, ignore_errors=True)

    def dump_to_path(self, context: dg.OutputContext, obj: pathlib.Path, path: UPath) -> None:
        fs = path.fs
        local = local_sizes(obj)
        with self._lock:
            self._last_file_count[context.step_key] = len(local)
        is_s3 = str(path).startswith("s3://")
        try:
            if is_s3:
                s3 = self._s3_factory()
                bucket, prefix = s3_bucket_prefix(path)
                prior = s3_stored_meta(s3, bucket, prefix)
                stored = s3_sync_tree(pathlib.Path(obj), path, local, s3=s3, prior=prior)
            else:
                if fs.exists(path.path):
                    fs.rm(path.path, recursive=True)
                fs.put(f"{pathlib.Path(obj)}/", path.path, recursive=True)
                stored = fsspec_stored_sizes(fs, path.path)
            missing = sorted(set(local) - set(stored))
            wrong = sorted(k for k, size in stored.items() if local.get(k, size) != size)
            if missing or wrong:
                raise RuntimeError(
                    f"{path}: {len(missing)} file(s) missing after the upload ({', '.join(missing[:5])}), "
                    f"{len(wrong)} of another size ({', '.join(wrong[:5])})"
                )
        finally:
            self._cleanup_step(context.step_key, obj)

    def load_from_path(self, context: dg.InputContext, path: UPath) -> pathlib.Path:
        dst = pathlib.Path(tempfile.mkdtemp(prefix=self._scratch_prefix + "input-")) / context.asset_key.path[-1]
        try:
            step_key = context.step_context.step.key
        except Exception:  # noqa: BLE001 - InputContext outside a step (e.g. load_asset_value)
            step_key = None
        if str(path).startswith("s3://"):
            try:
                s3_download_tree(path, dst, s3=self._s3_factory())
            except Exception as exc:
                shutil.rmtree(dst.parent, ignore_errors=True)
                if isinstance(exc, FileNotFoundError):
                    raise FileNotFoundError(
                        f"{path} is empty: materialise {context.asset_key.to_user_string()} first"
                    ) from exc
                raise
            with self._lock:
                self._loaded.setdefault(step_key, []).append(dst.parent)
            return dst
        fs = path.fs
        if not fs.exists(path.path):
            shutil.rmtree(dst.parent, ignore_errors=True)
            raise FileNotFoundError(f"{path} is empty: materialise {context.asset_key.to_user_string()} first")
        try:
            fs.get(f"{path.path}/", f"{dst}/", recursive=True)
        except Exception:
            shutil.rmtree(dst.parent, ignore_errors=True)
            raise
        with self._lock:
            self._loaded.setdefault(step_key, []).append(dst.parent)
        return dst

    def get_metadata(self, context: dg.OutputContext, obj: pathlib.Path) -> dict:
        with self._lock:
            cached = self._last_file_count.pop(context.step_key, None)
        if cached is not None:
            return {"files": cached}
        p = pathlib.Path(obj)
        return {"files": sum(1 for f in p.rglob("*") if f.is_file()) if p.exists() else 0}


class DirectoryIOManager(dg.ConfigurableIOManagerFactory):
    """Configurable Dagster IO manager factory wrapping `DirectoryTreeIOManager`."""

    base: str
    endpoint_url: str | None = None
    region_name: str = "us-east-1"
    access_key_id: str | None = None
    secret_access_key: str | None = None
    scratch_prefix: str = DEFAULT_SCRATCH_PREFIX

    def base_path(self) -> UPath:
        if not self.base.startswith("s3://"):
            return UPath(self.base)
        ep = self.endpoint_url or os.environ.get("AWS_ENDPOINT_URL_S3") or os.environ.get("AWS_ENDPOINT_URL")
        ak = self.access_key_id if self.access_key_id is not None else os.environ.get("AWS_ACCESS_KEY_ID")
        sk = self.secret_access_key if self.secret_access_key is not None else os.environ.get("AWS_SECRET_ACCESS_KEY")
        client_kwargs: dict[str, object] = {"region_name": os.environ.get("AWS_REGION", self.region_name)}
        if ep:
            client_kwargs["endpoint_url"] = ep
        kwargs: dict[str, object] = {"client_kwargs": client_kwargs, "config_kwargs": {"retries": s3_retries()}}
        if ak:
            kwargs["key"] = ak
        if sk:
            kwargs["secret"] = sk
        return UPath(self.base, **kwargs)

    def create_io_manager(self, context) -> DirectoryTreeIOManager:
        def _factory():
            return s3_client(
                endpoint_url=self.endpoint_url,
                region_name=self.region_name,
                access_key_id=self.access_key_id,
                secret_access_key=self.secret_access_key,
            )

        return DirectoryTreeIOManager(
            base_path=self.base_path(),
            scratch_prefix=self.scratch_prefix,
            s3_factory=_factory,
        )

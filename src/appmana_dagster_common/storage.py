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
import json
import os
import pathlib
import shutil
import sys
import tempfile
import threading
import time
from typing import Callable, Iterable

import dagster as dg
from upath import UPath

SIMPLE_TRANSFER_MAX_BYTES = 8 * 1024 * 1024  # 8 MiB
S3_MAX_ATTEMPTS = 20
S3_RETRY_MODE = "adaptive"
RETRY_ATTEMPTS = 5
DEFAULT_SCRATCH_PREFIX = "dagster-dir-"
RETAINED_MANIFEST = ".dagster_retained.json"
INCREMENTAL_STATE_FILE = ".dagster_state.json"

_S3_CLIENT_CACHE: dict[tuple[str, str, str, str], object] = {}
_S3_CLIENT_LOCK = threading.Lock()


def _is_missing_error(exc: Exception) -> bool:
    if isinstance(exc, (KeyError, FileNotFoundError)) or type(exc).__name__ in ("NoSuchKey", "NotFound"):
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


def matches_input_filter(
    rel: str,
    *,
    include_files: Iterable[str] = (),
    include_prefixes: Iterable[str] = (),
    exclude_prefixes: Iterable[str] = (),
) -> bool:
    """Return True when relative POSIX path `rel` passes the `AssetIn` selection filters."""
    inc_files = {f.strip("/") for f in include_files if f}
    inc_pfxs = tuple(p.strip("/") for p in include_prefixes if p)
    exc_pfxs = tuple(p.strip("/") for p in exclude_prefixes if p)
    if inc_files or inc_pfxs:
        in_exact = rel in inc_files
        in_pfx = any(rel == p or rel.startswith(p + "/") for p in inc_pfxs)
        if not (in_exact or in_pfx):
            return False
    if rel not in inc_files and exc_pfxs:
        if any(rel == p or rel.startswith(p + "/") for p in exc_pfxs):
            return False
    return True


def _extract_input_filters(context: dg.InputContext) -> tuple[tuple[str, ...], tuple[str, ...], tuple[str, ...]]:
    meta = getattr(context, "definition_metadata", None)
    if not meta:
        meta = context.__dict__.get("metadata") or {}
    inc_f = tuple(meta.get("include_files") or ())
    inc_p = tuple(meta.get("include_prefixes") or ())
    exc_p = tuple(meta.get("exclude_prefixes") or ())
    return inc_f, inc_p, exc_p


def write_incremental_markers(
    out_dir: pathlib.Path,
    *,
    retained: Iterable[str] = (),
    state: dict | None = None,
) -> None:
    """Record retained remote relative paths and updated incremental state inside `out_dir` for
    `DirectoryTreeIOManager.dump_to_path` to consume and strip before syncing."""
    out_dir = pathlib.Path(out_dir)
    out_dir.mkdir(parents=True, exist_ok=True)
    ret_list = sorted({r.strip("/") for r in retained if r})
    if ret_list:
        (out_dir / RETAINED_MANIFEST).write_text(json.dumps(ret_list), encoding="utf-8")
    if state is not None:
        (out_dir / INCREMENTAL_STATE_FILE).write_text(
            json.dumps(state, sort_keys=True, separators=(",", ":")),
            encoding="utf-8",
        )


def _state_upath(base_path: UPath, asset: str, partition: str | None) -> UPath:
    return base_path / "_incremental" / asset / f"{partition or 'all'}.json"


def load_incremental_state(
    base_path: UPath,
    asset: str,
    partition: str | None = None,
    *,
    s3=None,
) -> tuple[dict, dict[str, tuple[int, str]]]:
    """Return `(state_dict, live_remote_meta)` for `(asset, partition)` so incremental build phases can
    safely skip regenerating items whose inputs are unchanged AND whose files still exist remotely."""
    tree_path = base_path / asset / (partition or "all")
    state_path = _state_upath(base_path, asset, partition)
    state: dict = {}
    remote_meta: dict[str, tuple[int, str]] = {}
    if str(base_path).startswith("s3://"):
        s3 = s3 or s3_client()
        bucket, prefix = s3_bucket_prefix(tree_path)
        remote_meta = retry_s3(f"list {tree_path}", lambda: s3_stored_meta(s3, bucket, prefix))
        if not remote_meta:
            return {}, {}
        _, state_key = s3_bucket_prefix(state_path)
        try:
            raw = retry_s3(
                f"get {state_path}",
                lambda: s3.get_object(Bucket=bucket, Key=state_key)["Body"].read(),
            )
            state = json.loads(raw.decode("utf-8"))
        except Exception as exc:  # noqa: BLE001
            if not _is_missing_error(exc):
                raise
            state = {}
        return state if isinstance(state, dict) else {}, remote_meta

    fs = base_path.fs
    if not fs.exists(tree_path.path):
        return {}, {}
    remote_meta = {rel: (sz, "") for rel, sz in fsspec_stored_sizes(fs, tree_path.path).items()}
    if fs.exists(state_path.path):
        try:
            with fs.open(state_path.path, "rb") as f:
                loaded = json.loads(f.read().decode("utf-8"))
            if isinstance(loaded, dict):
                state = loaded
        except Exception:  # noqa: BLE001
            state = {}
    return state, remote_meta


def _save_incremental_state(
    base_path: UPath,
    asset: str,
    partition: str | None,
    state: dict,
    *,
    s3=None,
) -> None:
    payload = json.dumps(state, sort_keys=True, separators=(",", ":")).encode("utf-8")
    state_path = _state_upath(base_path, asset, partition)
    if str(base_path).startswith("s3://"):
        s3 = s3 or s3_client()
        bucket, state_key = s3_bucket_prefix(state_path)
        retry_s3(f"put {state_path}", lambda: s3.put_object(Bucket=bucket, Key=state_key, Body=payload))
        return
    fs = base_path.fs
    parent = str(pathlib.PurePosixPath(state_path.path).parent)
    fs.makedirs(parent, exist_ok=True)
    with fs.open(state_path.path, "wb") as f:
        f.write(payload)


def s3_sync_tree(
    obj: pathlib.Path,
    path: UPath,
    local: dict[str, int],
    *,
    s3=None,
    prior: dict[str, tuple[int, str]] | None = None,
    retained: set[str] | None = None,
    max_workers: int = 32,
    max_in_flight: int = 128,
) -> dict[str, int]:
    """Incrementally sync `obj` to `path` on S3, skipping unchanged MD5 ETags, preserving `retained`
    remote keys without re-downloading them, and deleting stale keys."""
    s3 = s3 or s3_client()
    bucket, prefix = s3_bucket_prefix(path)
    if prior is None:
        prior = retry_s3(f"list {path}", lambda: s3_stored_meta(s3, bucket, prefix))
    kept = set(retained or ())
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

    if local:
        with concurrent.futures.ThreadPoolExecutor(max_workers=max_workers) as pool:
            run_bounded(pool, _upload_if_changed, local.keys(), max_in_flight=max_in_flight)

    stale = [f"{prefix}/{rel}" if prefix else rel for rel in sorted(set(prior) - set(local) - kept)]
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
    include_files: Iterable[str] = (),
    include_prefixes: Iterable[str] = (),
    exclude_prefixes: Iterable[str] = (),
    max_workers: int = 32,
    max_in_flight: int = 128,
) -> None:
    """Download objects under `path` on S3 into `dst` (optionally filtered by `include_files` /
    `include_prefixes` / `exclude_prefixes`) with bounded in-flight futures."""
    s3 = s3 or s3_client()
    bucket, prefix = s3_bucket_prefix(path)
    inc_f = tuple(f.strip("/") for f in include_files if f)
    inc_p = tuple(p.strip("/") for p in include_prefixes if p)
    exc_p = tuple(p.strip("/") for p in exclude_prefixes if p)

    # Fast path: exact file list with no prefix wildcard -> fetch directly without 72k-key ListObjectsV2 pagination!
    if inc_f and not inc_p:
        dst.mkdir(parents=True, exist_ok=True)
        for rel in inc_f:
            key = f"{prefix}/{rel}" if prefix else rel
            target = dst / rel
            target.parent.mkdir(parents=True, exist_ok=True)
            try:
                data = retry_s3(f"get {key}", lambda k=key: s3.get_object(Bucket=bucket, Key=k)["Body"].read())
            except Exception as exc:
                if _is_missing_error(exc):
                    raise FileNotFoundError(f"{path} is missing {rel}") from exc
                raise
            target.write_bytes(data)
        return

    stored = retry_s3(f"list {path}", lambda: s3_stored_sizes(s3, bucket, prefix))
    if not stored:
        raise FileNotFoundError(f"{path} is empty")
    if inc_f or inc_p or exc_p:
        stored = {
            rel: sz
            for rel, sz in stored.items()
            if matches_input_filter(
                rel,
                include_files=inc_f,
                include_prefixes=inc_p,
                exclude_prefixes=exc_p,
            )
        }
    dst.mkdir(parents=True, exist_ok=True)
    if not stored:
        return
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
        root_obj = pathlib.Path(obj)
        retained: set[str] = set()
        next_state: dict | None = None
        ret_fp = root_obj / RETAINED_MANIFEST
        if ret_fp.is_file():
            retained = set(json.loads(ret_fp.read_text(encoding="utf-8")))
            ret_fp.unlink()
        st_fp = root_obj / INCREMENTAL_STATE_FILE
        if st_fp.is_file():
            next_state = json.loads(st_fp.read_text(encoding="utf-8"))
            st_fp.unlink()

        local = local_sizes(root_obj)
        retained -= set(local)
        is_s3 = str(path).startswith("s3://")
        try:
            if is_s3:
                s3 = self._s3_factory()
                bucket, prefix = s3_bucket_prefix(path)
                prior = s3_stored_meta(s3, bucket, prefix)
                missing_ret = sorted(retained - set(prior))
                if missing_ret:
                    raise RuntimeError(
                        f"{path}: {len(missing_ret)} retained file(s) missing remotely ({', '.join(missing_ret[:5])})"
                    )
                expected = {**{r: prior[r][0] for r in retained}, **local}
                with self._lock:
                    self._last_file_count[context.step_key] = len(expected)
                stored = s3_sync_tree(root_obj, path, local, s3=s3, prior=prior, retained=retained)
            else:
                if retained:
                    prior_fs = fsspec_stored_sizes(fs, path.path) if fs.exists(path.path) else {}
                    missing_ret = sorted(retained - set(prior_fs))
                    if missing_ret:
                        raise RuntimeError(
                            f"{path}: {len(missing_ret)} retained file(s) missing remotely ({', '.join(missing_ret[:5])})"
                        )
                    expected = {**{r: prior_fs[r] for r in retained}, **local}
                    with self._lock:
                        self._last_file_count[context.step_key] = len(expected)
                    base_r = path.path.rstrip("/")
                    for stale_rel in sorted(set(prior_fs) - set(local) - retained):
                        fs.rm(f"{base_r}/{stale_rel}")
                    if local:
                        fs.put(f"{root_obj}/", path.path, recursive=True)
                    stored = fsspec_stored_sizes(fs, path.path)
                else:
                    expected = local
                    with self._lock:
                        self._last_file_count[context.step_key] = len(expected)
                    if fs.exists(path.path):
                        fs.rm(path.path, recursive=True)
                    fs.put(f"{root_obj}/", path.path, recursive=True)
                    stored = fsspec_stored_sizes(fs, path.path)
            missing = sorted(set(expected) - set(stored))
            wrong = sorted(k for k, size in stored.items() if expected.get(k, size) != size)
            if missing or wrong:
                raise RuntimeError(
                    f"{path}: {len(missing)} file(s) missing after the upload ({', '.join(missing[:5])}), "
                    f"{len(wrong)} of another size ({', '.join(wrong[:5])})"
                )
            if next_state is not None:
                asset_name = context.asset_key.path[-1]
                part_key = context.asset_partition_key if context.has_asset_partitions else None
                _save_incremental_state(
                    self._base_path,
                    asset_name,
                    part_key,
                    next_state,
                    s3=self._s3_factory() if is_s3 else None,
                )
        finally:
            self._cleanup_step(context.step_key, obj)

    def load_from_path(self, context: dg.InputContext, path: UPath) -> pathlib.Path:
        dst = pathlib.Path(tempfile.mkdtemp(prefix=self._scratch_prefix + "input-")) / context.asset_key.path[-1]
        try:
            step_key = context.step_context.step.key
        except Exception:  # noqa: BLE001 - InputContext outside a step (e.g. load_asset_value)
            step_key = None
        inc_f, inc_p, exc_p = _extract_input_filters(context)
        if str(path).startswith("s3://"):
            try:
                s3_download_tree(
                    path,
                    dst,
                    s3=self._s3_factory(),
                    include_files=inc_f,
                    include_prefixes=inc_p,
                    exclude_prefixes=exc_p,
                )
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
            if inc_f or inc_p or exc_p:
                dst.mkdir(parents=True, exist_ok=True)
                base_r = path.path.rstrip("/")
                if inc_f and not inc_p:
                    for rel in (f.strip("/") for f in inc_f if f):
                        src_file = f"{base_r}/{rel}"
                        if not fs.exists(src_file):
                            raise FileNotFoundError(
                                f"{path} is empty: materialise {context.asset_key.to_user_string()} first"
                            )
                        target = dst / rel
                        target.parent.mkdir(parents=True, exist_ok=True)
                        fs.get_file(src_file, str(target))
                else:
                    stored = fsspec_stored_sizes(fs, path.path)
                    for rel in stored:
                        if matches_input_filter(
                            rel,
                            include_files=inc_f,
                            include_prefixes=inc_p,
                            exclude_prefixes=exc_p,
                        ):
                            target = dst / rel
                            target.parent.mkdir(parents=True, exist_ok=True)
                            fs.get_file(f"{base_r}/{rel}", str(target))
            else:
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

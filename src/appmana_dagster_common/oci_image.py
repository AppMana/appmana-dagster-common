"""Vendor-neutral OCI v1.1 Data-Only Image IO Manager for Dagster (`OciImageIOManager`).

Builds reproducible, content-addressed OCI images (`application/vnd.oci.image.manifest.v1+json` +
`application/vnd.oci.image.config.v1+json`) directly in Python without Docker/buildkit/crane, pushes
them to any OCI Distribution Spec v2 registry (Harbor, GHCR, ECR, Zot, CNCF Distribution — zero
vendor-specific APIs), and mounts them directly into Kubernetes `JobSet`s and `Job`s via native
`containerd` `ImageVolume` (`pod.spec.volumes[*].image`, GA in Kubernetes 1.35+).

Why OCI Data-Only Images give incremental caching, distribution, and node cache eviction "for free":
1. **Content-Addressed Layer Deduplication**: Every layer is addressed by `sha256:<digest>`. Before
   uploading any blob, `OciRegistryClient` issues `HEAD /v2/<repo>/blobs/sha256:<digest>` (and optional
   cross-repo `POST /v2/<repo>/blobs/uploads/?mount=...&from=...`). Unchanged layers upload 0 bytes.
2. **Three Layering Strategies** (respecting Linux kernel `overlayfs` `OVL_MAX_STACK = 500`):
   - `per_file`: 1 file = 1 deterministic tar layer (ideal for `.bin` cache shards, `.safetensors`,
     `.parquet`, `.sqlite`, or trees up to `max_layers`).
   - `sharded`: modality-separated (`control` / `images` / `text`) consistent-hash tar buckets bounded
     to `max_layers` (default 64) so caption-only edits touch only small text layers while 99.9% of
     PNG/tensor layers retain identical digests.
   - `delta`: appends a single overlay delta layer (+ OCI `.wh.<name>` whiteouts for deletions) atop
     the parent manifest's existing layer descriptors without re-downloading or re-uploading base layers,
     automatically compacting back to `sharded`/`per_file` once layer depth reaches `max_layers`.
3. **Zero-Daemon Kubelet / `containerd` Distribution & Eviction**: Nodes pull only missing layers into
   `containerd`'s content/overlayfs store, share unpacked lowerdirs read-only across all `JobSet` pods
   on the node, and automatically evict cold unreferenced layers via Kubelet `ImageGC`.
"""
from __future__ import annotations

import base64
import copy
import gzip
import hashlib
import io
import json
import os
import pathlib
import posixpath
import shutil
import tarfile
import tempfile
import threading
import urllib.error
import urllib.parse
import urllib.request
import zlib
from collections.abc import Iterable, Mapping
from dataclasses import dataclass
from typing import Any, Callable

import dagster as dg

from .k8s_resources import mount_volume_into_workload
from .storage import DEFAULT_SCRATCH_PREFIX, matches_input_filter, scratch_root

OCI_MANIFEST_MEDIA_TYPE = "application/vnd.oci.image.manifest.v1+json"
OCI_CONFIG_MEDIA_TYPE = "application/vnd.oci.image.config.v1+json"
OCI_LAYER_TAR_MEDIA_TYPE = "application/vnd.oci.image.layer.v1.tar"
OCI_LAYER_GZIP_MEDIA_TYPE = "application/vnd.oci.image.layer.v1.tar+gzip"

# Linux kernel overlayfs OVL_MAX_STACK is 500; keeping images <= 64 layers avoids mount-option page limits
# and ensures instant overlayfs mount assembly in containerd.
DEFAULT_MAX_LAYERS = 64
UPLOAD_CHUNK_BYTES = 32 * 1024 * 1024  # 32 MiB streaming upload chunks
DEFAULT_GZIP_MAX_BYTES = 64 * 1024 * 1024  # Skip slow single-threaded gzip above 64 MiB
COMPRESSIBLE_TEXT_EXTENSIONS = frozenset({".txt", ".jsonl", ".json", ".toml", ".csv", ".yaml", ".yml", ".md"})
INDEX_ANNOTATION = "io.appmana.dagster.file-index-sha256"

OCI_REF_FIELDS = ("reference", "registry", "repository", "tag", "digest", "layers", "bytes", "files")


@dataclass(frozen=True)
class LayerDescriptor:
    media_type: str
    digest: str  # sha256:<compressed_or_raw_hex>
    diff_id: str  # sha256:<uncompressed_tar_hex> (for OCI config rootfs.diff_ids)
    size: int
    local_path: pathlib.Path | None = None
    annotations: dict[str, str] | None = None

    def to_manifest_entry(self) -> dict[str, Any]:
        entry: dict[str, Any] = {
            "mediaType": self.media_type,
            "digest": self.digest,
            "size": self.size,
        }
        if self.annotations:
            entry["annotations"] = dict(self.annotations)
        return entry


class OciImageRef(Mapping[str, Any]):
    """Immutable, dict-compatible handle to a pushed OCI Data-Only Image, ready to mount into
    `JobSet`s or `Job`s via Kubernetes `ImageVolume` (`pod.spec.volumes[*].image`)."""

    def __init__(self, data: Mapping[str, Any]):
        self._data = dict(data)

    @property
    def registry(self) -> str:
        return str(self._data["registry"])

    @property
    def repository(self) -> str:
        return str(self._data["repository"])

    @property
    def tag(self) -> str:
        return str(self._data.get("tag") or "latest")

    @property
    def digest(self) -> str:
        return str(self._data["digest"])

    @property
    def reference(self) -> str:
        """Digest-pinned OCI reference (`<registry>/<repository>@sha256:...`) for reproducible K8s mounts."""
        return f"{self.registry}/{self.repository}@{self.digest}"

    @property
    def tagged_reference(self) -> str:
        return f"{self.registry}/{self.repository}:{self.tag}"

    def __getitem__(self, key: str) -> Any:
        if key == "reference" and "reference" not in self._data:
            return self.reference
        return self._data[key]

    def __iter__(self):
        return iter(self._data)

    def __len__(self) -> int:
        return len(self._data)

    def __eq__(self, other: object) -> bool:
        if isinstance(other, Mapping):
            return dict(self._data) == dict(other)
        return False

    def to_dict(self) -> dict[str, Any]:
        return {**self._data, "reference": self.reference}

    def image_volume(
        self,
        volume_name: str,
        *,
        pull_policy: str = "IfNotPresent",
    ) -> dict[str, Any]:
        """Build a Kubernetes `ImageVolume` (`pod.spec.volumes[*].image`) mounted by `containerd`."""
        return {
            "name": volume_name,
            "image": {
                "reference": self.reference,
                "pullPolicy": pull_policy,
            },
        }

    def mount_into_workload(
        self,
        workload: dict[str, Any],
        *,
        volume_name: str,
        mount_path: str,
        pull_policy: str = "IfNotPresent",
        image_pull_secret: str | None = None,
        remove_init_container: str | None = None,
        annotation_key: str | None = None,
        env_overrides: Mapping[str, str] | None = None,
    ) -> dict[str, Any]:
        """Inject this OCI data image into a `JobSet` or `Job` pod template as a read-only `ImageVolume`."""
        mounted = mount_volume_into_workload(
            workload,
            volume_name=volume_name,
            volume_spec=self.image_volume(volume_name, pull_policy=pull_policy),
            mount_path=mount_path,
            read_only=True,
            remove_init_container=remove_init_container,
            annotation_key=annotation_key,
            annotation_value=self.reference if annotation_key else None,
            env_overrides=env_overrides,
        )
        if image_pull_secret:
            kind = mounted.get("kind")
            pods = (
                [rj["template"]["spec"]["template"]["spec"] for rj in mounted["spec"]["replicatedJobs"]]
                if kind == "JobSet"
                else ([mounted["spec"]["template"]["spec"]] if kind == "Job" else [mounted])
            )
            for pod in pods:
                secrets = list(pod.get("imagePullSecrets") or [])
                if not any(s.get("name") == image_pull_secret for s in secrets):
                    secrets.append({"name": image_pull_secret})
                pod["imagePullSecrets"] = secrets
        return mounted


def _normalize_tarinfo(ti: tarfile.TarInfo, arcname: str, size: int, mode: int = 0o644, ftype=tarfile.REGTYPE) -> tarfile.TarInfo:
    ti.name = arcname.lstrip("/")
    ti.size = size
    ti.mtime = 0
    ti.uid = 0
    ti.gid = 0
    ti.uname = ""
    ti.gname = ""
    ti.mode = mode
    ti.type = ftype
    return ti


def build_deterministic_layer(
    root: pathlib.Path,
    rel_paths: Iterable[str],
    out_file: pathlib.Path,
    *,
    whiteouts: Iterable[str] = (),
    compress: bool = False,
    annotations: dict[str, str] | None = None,
) -> LayerDescriptor:
    """Write a bit-for-bit reproducible OCI tar (or tar+gzip) layer containing sorted `rel_paths` under
    `root` plus optional OCI overlayfs `.wh.<name>` whiteout entries, computing both `diff_id` and `digest`
    in a single streaming pass."""
    sorted_rels = sorted({r.strip("/") for r in rel_paths if r.strip("/")})
    sorted_wh = sorted({w.strip("/") for w in whiteouts if w.strip("/")})
    emitted_dirs: set[str] = set()

    raw_hasher = hashlib.sha256()
    outer_hasher = hashlib.sha256()
    written_bytes = 0

    class _HashingSink(io.RawIOBase):
        def __init__(self, fp):
            self._fp = fp

        def writable(self) -> bool:
            return True

        def write(self, b) -> int:
            nonlocal written_bytes
            data = bytes(b)
            outer_hasher.update(data)
            written_bytes += len(data)
            return self._fp.write(data)

    class _TeeTarSink(io.RawIOBase):
        def __init__(self, inner):
            self._inner = inner

        def writable(self) -> bool:
            return True

        def write(self, b) -> int:
            data = bytes(b)
            raw_hasher.update(data)
            return self._inner.write(data)

    out_file.parent.mkdir(parents=True, exist_ok=True)
    with out_file.open("wb") as raw_fp:
        outer_sink = _HashingSink(raw_fp)
        if compress:
            gz = gzip.GzipFile(filename="", mode="wb", fileobj=outer_sink, mtime=0, compresslevel=6)
            tar_sink = _TeeTarSink(gz)
        else:
            gz = None
            tar_sink = _TeeTarSink(outer_sink)

        with tarfile.open(mode="w|", fileobj=tar_sink, format=tarfile.PAX_FORMAT) as tf:
            def _ensure_parents(rel_posix: str) -> None:
                parts = rel_posix.split("/")[:-1]
                for idx in range(1, len(parts) + 1):
                    d_rel = "/".join(parts[:idx])
                    if d_rel not in emitted_dirs:
                        emitted_dirs.add(d_rel)
                        d_ti = _normalize_tarinfo(tarfile.TarInfo(), d_rel, 0, mode=0o755, ftype=tarfile.DIRTYPE)
                        tf.addfile(d_ti)

            for wh in sorted_wh:
                _ensure_parents(wh)
                parent, base = posixpath.split(wh)
                wh_name = f"{parent}/.wh.{base}" if parent else f".wh.{base}"
                wh_ti = _normalize_tarinfo(tarfile.TarInfo(), wh_name, 0, mode=0o644)
                tf.addfile(wh_ti, io.BytesIO(b""))

            for rel in sorted_rels:
                _ensure_parents(rel)
                src = root / rel
                st = src.stat()
                f_ti = _normalize_tarinfo(tarfile.TarInfo(), rel, st.st_size, mode=0o644)
                with src.open("rb") as src_fp:
                    tf.addfile(f_ti, src_fp)

        if gz is not None:
            gz.close()

    diff_id = f"sha256:{raw_hasher.hexdigest()}"
    digest = f"sha256:{outer_hasher.hexdigest()}"
    media = OCI_LAYER_GZIP_MEDIA_TYPE if compress else OCI_LAYER_TAR_MEDIA_TYPE
    return LayerDescriptor(
        media_type=media,
        digest=digest,
        diff_id=diff_id,
        size=written_bytes,
        local_path=out_file,
        annotations=annotations,
    )


def build_oci_config_and_manifest(
    layers: list[LayerDescriptor],
    *,
    annotations: Mapping[str, str] | None = None,
    architecture: str = "amd64",
    os_name: str = "linux",
) -> tuple[bytes, str, bytes, str]:
    """Return `(config_bytes, config_digest, manifest_bytes, manifest_digest)` for a reproducible
    data-only OCI v1 image mountable by `containerd`."""
    config_obj = {
        "created": "1970-01-01T00:00:00Z",
        "architecture": architecture,
        "os": os_name,
        "config": {},
        "rootfs": {
            "type": "layers",
            "diff_ids": [layer.diff_id for layer in layers],
        },
        "history": [
            {
                "created": "1970-01-01T00:00:00Z",
                "created_by": "appmana-dagster-common.oci_image",
                "comment": "data-only OCI image volume",
            }
        ],
    }
    config_bytes = json.dumps(config_obj, sort_keys=True, separators=(",", ":")).encode("utf-8")
    config_digest = f"sha256:{hashlib.sha256(config_bytes).hexdigest()}"

    manifest_obj: dict[str, Any] = {
        "schemaVersion": 2,
        "mediaType": OCI_MANIFEST_MEDIA_TYPE,
        "config": {
            "mediaType": OCI_CONFIG_MEDIA_TYPE,
            "digest": config_digest,
            "size": len(config_bytes),
        },
        "layers": [layer.to_manifest_entry() for layer in layers],
    }
    if annotations:
        manifest_obj["annotations"] = dict(annotations)
    manifest_bytes = json.dumps(manifest_obj, sort_keys=True, separators=(",", ":")).encode("utf-8")
    manifest_digest = f"sha256:{hashlib.sha256(manifest_bytes).hexdigest()}"
    return config_bytes, config_digest, manifest_bytes, manifest_digest


def _file_sha256(path: pathlib.Path) -> str:
    h = hashlib.sha256()
    with path.open("rb") as f:
        for chunk in iter(lambda: f.read(1 << 20), b""):
            h.update(chunk)
    return h.hexdigest()


def _should_compress_layer(
    root: pathlib.Path,
    rel_paths: Iterable[str],
    *,
    max_gzip_bytes: int | None = None,
) -> bool:
    """Return True only when every file in the layer is a known compressible text format and the
    layer's total uncompressed payload does not exceed `max_gzip_bytes`. Binary and already-compressed
    formats (`.safetensors`, `.bin`, `.pt`, `.png`, `.parquet`, `.zst`, etc.) and large files are
    emitted as raw `application/vnd.oci.image.layer.v1.tar` so push and containerd unpack skip gzip."""
    paths = [r.strip("/") for r in rel_paths if r.strip("/")]
    if not paths:
        return False
    limit = DEFAULT_GZIP_MAX_BYTES if max_gzip_bytes is None else max_gzip_bytes
    total = 0
    for rel in paths:
        if posixpath.splitext(rel)[1].lower() not in COMPRESSIBLE_TEXT_EXTENSIONS:
            return False
        total += (root / rel).stat().st_size
        if total > limit:
            return False
    return True


def _modality_bucket(rel: str, max_layers: int) -> tuple[int, bool]:
    """Partition files into modality-isolated consistent-hash buckets (`(bucket_id, compress_gzip)`):
    - Text/metadata (`.txt`, `.jsonl`, `.json`, `.toml`, `.csv`, `.yaml`): gzip-compressed buckets `0 .. T-1`
    - Control images (`control/`): uncompressed tar buckets `T .. T+C-1`
    - Primary images / binary tensors: uncompressed tar buckets `T+C .. max_layers-1`
    """
    ext = posixpath.splitext(rel)[1].lower()
    is_text = ext in COMPRESSIBLE_TEXT_EXTENSIONS
    h = zlib.crc32(rel.encode("utf-8")) & 0xFFFFFFFF
    if max_layers <= 4:
        return h % max(1, max_layers), is_text
    t_slots = max(1, max_layers // 8)
    c_slots = max(1, max_layers // 4)
    i_slots = max(1, max_layers - t_slots - c_slots)
    if is_text:
        return (h % t_slots), True
    parts = rel.split("/")
    if "control" in parts:
        return t_slots + (h % c_slots), False
    return t_slots + c_slots + (h % i_slots), False


def plan_directory_layers(
    root: pathlib.Path,
    scratch_dir: pathlib.Path,
    *,
    strategy: str = "auto",
    max_layers: int = DEFAULT_MAX_LAYERS,
    parent_manifest: dict[str, Any] | None = None,
    parent_file_index: dict[str, str] | None = None,
) -> tuple[list[LayerDescriptor], dict[str, str]]:
    """Plan and build OCI layers for directory `root`, returning `(layers, current_file_index)`.

    Strategies:
    - `per_file`: 1 file = 1 layer (when `len(files) <= max_layers`).
    - `sharded`: modality-isolated consistent-hash buckets (`<= max_layers`).
    - `delta`: reuses `parent_manifest`'s layers untouched and appends 1 delta layer (+ `.wh.` whiteouts)
      when `parent_file_index` is available and `len(parent_layers) + 1 <= max_layers`; auto-compacts otherwise.
    - `auto`: `delta` if a compact parent exists with small diff, else `per_file` if `len(files) <= max_layers`,
      else `sharded`.
    """
    root = pathlib.Path(root)
    files = sorted(p.relative_to(root).as_posix() for p in root.rglob("*") if p.is_file())
    file_index = {rel: _file_sha256(root / rel) for rel in files}

    if not files:
        empty_layer = build_deterministic_layer(root, [], scratch_dir / "layer_empty.tar")
        return [empty_layer], file_index

    can_delta = (
        strategy in ("delta", "auto")
        and parent_manifest is not None
        and parent_file_index is not None
        and 0 < len(parent_manifest.get("layers") or []) < max_layers
        and len(parent_manifest.get("diff_ids") or []) == len(parent_manifest.get("layers") or [])
    )
    if can_delta:
        changed = [rel for rel, sha in file_index.items() if parent_file_index.get(rel) != sha]
        deleted = sorted(set(parent_file_index) - set(file_index))
        if not changed and not deleted:
            reused_layers = [
                LayerDescriptor(
                    media_type=entry["mediaType"],
                    digest=entry["digest"],
                    diff_id=diff_id,
                    size=int(entry["size"]),
                    local_path=None,
                    annotations=entry.get("annotations"),
                )
                for entry, diff_id in zip(parent_manifest["layers"], parent_manifest["diff_ids"])
            ]
            return reused_layers, file_index
        # Use delta append when changes are incremental (< 50% of corpus); otherwise compact cleanly.
        if strategy == "delta" or (len(changed) + len(deleted)) * 2 < len(file_index):
            base_layers = [
                LayerDescriptor(
                    media_type=entry["mediaType"],
                    digest=entry["digest"],
                    diff_id=diff_id,
                    size=int(entry["size"]),
                    local_path=None,
                    annotations=entry.get("annotations"),
                )
                for entry, diff_id in zip(parent_manifest["layers"], parent_manifest["diff_ids"])
            ]
            delta_layer = build_deterministic_layer(
                root,
                changed,
                scratch_dir / f"layer_delta_{len(base_layers)}.tar",
                whiteouts=deleted,
                compress=_should_compress_layer(root, changed),
                annotations={"io.appmana.oci.layer-kind": "delta"},
            )
            return [*base_layers, delta_layer], file_index

    effective = "per_file" if (strategy == "per_file" or (strategy == "auto" and len(files) <= max_layers)) else "sharded"
    if effective == "per_file" and len(files) <= max_layers:
        reusable_single: dict[str, LayerDescriptor] = {}
        if (
            parent_manifest is not None
            and parent_file_index is not None
            and len(parent_manifest.get("diff_ids") or []) == len(parent_manifest.get("layers") or [])
        ):
            for entry, diff_id in zip(parent_manifest["layers"], parent_manifest["diff_ids"]):
                ann = entry.get("annotations") or {}
                title = ann.get("org.opencontainers.image.title")
                if title and ann.get("io.appmana.oci.layer-kind") != "delta":
                    reusable_single[title] = LayerDescriptor(
                        media_type=entry["mediaType"],
                        digest=entry["digest"],
                        diff_id=diff_id,
                        size=int(entry["size"]),
                        local_path=None,
                        annotations=ann,
                    )
        layers = []
        for idx, rel in enumerate(files):
            if parent_file_index is not None and parent_file_index.get(rel) == file_index[rel] and rel in reusable_single:
                layers.append(reusable_single[rel])
                continue
            layers.append(
                build_deterministic_layer(
                    root,
                    [rel],
                    scratch_dir / f"layer_{idx:03d}.tar",
                    compress=_should_compress_layer(root, [rel]),
                    annotations={"org.opencontainers.image.title": rel},
                )
            )
        return layers, file_index

    buckets: dict[int, tuple[list[str], bool]] = {}
    for rel in files:
        b_id, comp = _modality_bucket(rel, max_layers)
        rels, prev_comp = buckets.get(b_id, ([], comp))
        rels.append(rel)
        buckets[b_id] = (rels, prev_comp and comp)

    layers = []
    for b_id in sorted(buckets):
        rels, comp = buckets[b_id]
        layers.append(
            build_deterministic_layer(
                root,
                rels,
                scratch_dir / f"layer_shard_{b_id:03d}.tar",
                compress=comp and _should_compress_layer(root, rels),
                annotations={"io.appmana.oci.shard": str(b_id)},
            )
        )
    return layers, file_index


def resolve_registry_credentials(
    registry: str,
    *,
    username: str | None = None,
    password: str | None = None,
    docker_config_path: str | None = None,
) -> tuple[str | None, str | None]:
    """Resolve `(username, password)` for `registry` using explicit args, `OCI_REGISTRY_*` env vars,
    or standard Docker `.dockerconfigjson` (`$OCI_DOCKER_CONFIG_JSON`, `$DOCKER_CONFIG/config.json`,
    or `~/.docker/config.json`) — zero registry-vendor lock-in."""
    u = username or os.environ.get("OCI_REGISTRY_USERNAME")
    p = password or os.environ.get("OCI_REGISTRY_PASSWORD")
    if u and p:
        return u, p

    candidates = [
        docker_config_path,
        os.environ.get("OCI_DOCKER_CONFIG_JSON"),
        os.path.join(os.environ["DOCKER_CONFIG"], "config.json") if os.environ.get("DOCKER_CONFIG") else None,
        os.path.expanduser("~/.docker/config.json"),
    ]
    host = registry.split("://")[-1].rstrip("/")
    for cand in candidates:
        if not cand or not os.path.isfile(cand):
            continue
        try:
            cfg = json.loads(pathlib.Path(cand).read_text(encoding="utf-8"))
        except Exception:  # noqa: BLE001
            continue
        for auth_key, entry in (cfg.get("auths") or {}).items():
            norm = auth_key.split("://")[-1].split("/")[0]
            if norm == host and isinstance(entry, dict):
                if entry.get("username") and entry.get("password"):
                    return str(entry["username"]), str(entry["password"])
                if entry.get("auth"):
                    decoded = base64.b64decode(entry["auth"]).decode("utf-8")
                    if ":" in decoded:
                        au, _, ap = decoded.partition(":")
                        return au, ap
    return None, None


def _parse_www_authenticate(header: str) -> tuple[str, dict[str, str]]:
    scheme, _, rest = header.strip().partition(" ")
    params: dict[str, str] = {}
    for part in rest.split(","):
        k, sep, v = part.strip().partition("=")
        if sep:
            params[k.strip()] = v.strip().strip('"')
    return scheme.lower(), params


class OciRegistryClient:
    """Pure-Python OCI Distribution Spec v2 client supporting Basic & Bearer token auth, `HEAD` blob
    existence deduplication, cross-repository blob mounting, streaming chunked uploads, and layer reads."""

    def __init__(
        self,
        registry: str,
        *,
        scheme: str | None = None,
        username: str | None = None,
        password: str | None = None,
        docker_config_path: str | None = None,
        timeout: float = 120.0,
    ):
        raw = registry.strip().rstrip("/")
        if raw.startswith(("http://", "https://")):
            parsed = urllib.parse.urlparse(raw)
            self.scheme = parsed.scheme
            self.registry = parsed.netloc
        else:
            self.registry = raw
            self.scheme = scheme or ("http" if raw.startswith(("localhost", "127.0.0.1")) else "https")
        self._username, self._password = resolve_registry_credentials(
            self.registry,
            username=username,
            password=password,
            docker_config_path=docker_config_path,
        )
        self._timeout = timeout
        self._tokens: dict[str, str] = {}
        self._lock = threading.Lock()

    def _base_url(self) -> str:
        return f"{self.scheme}://{self.registry}"

    def _basic_header(self) -> str | None:
        if self._username is not None and self._password is not None:
            raw = f"{self._username}:{self._password}".encode("utf-8")
            return "Basic " + base64.b64encode(raw).decode("ascii")
        return None

    def _exchange_bearer(self, challenge: str) -> str:
        _, params = _parse_www_authenticate(challenge)
        realm = params.get("realm")
        if not realm:
            raise PermissionError(f"Unsupported WWW-Authenticate header: {challenge}")
        q = {k: params[k] for k in ("service", "scope") if k in params}
        url = f"{realm}?{urllib.parse.urlencode(q)}" if q else realm
        req = urllib.request.Request(url, method="GET")
        basic = self._basic_header()
        if basic:
            req.add_header("Authorization", basic)
        with urllib.request.urlopen(req, timeout=self._timeout) as resp:
            body = json.loads(resp.read().decode("utf-8"))
        tok = body.get("token") or body.get("access_token")
        if not tok:
            raise PermissionError(f"Bearer token endpoint {realm} returned no token")
        return str(tok)

    def _request(
        self,
        method: str,
        path_or_url: str,
        *,
        repo: str = "",
        data: bytes | None = None,
        headers: Mapping[str, str] | None = None,
    ) -> tuple[int, dict[str, str], bytes]:
        url = (
            path_or_url
            if path_or_url.startswith(("http://", "https://"))
            else f"{self._base_url()}{path_or_url}"
        )
        hdrs = dict(headers or {})
        with self._lock:
            cached_tok = self._tokens.get(repo)
        if cached_tok:
            hdrs.setdefault("Authorization", f"Bearer {cached_tok}")
        elif self._basic_header():
            hdrs.setdefault("Authorization", self._basic_header())  # type: ignore[arg-type]

        req = urllib.request.Request(url, data=data, headers=hdrs, method=method)
        try:
            with urllib.request.urlopen(req, timeout=self._timeout) as resp:
                return resp.status, {k.lower(): v for k, v in resp.headers.items()}, resp.read()
        except urllib.error.HTTPError as err:
            if err.code == 401 and "www-authenticate" in {k.lower() for k in err.headers}:
                www = next(v for k, v in err.headers.items() if k.lower() == "www-authenticate")
                scheme_name, _ = _parse_www_authenticate(www)
                if scheme_name == "bearer":
                    tok = self._exchange_bearer(www)
                    with self._lock:
                        self._tokens[repo] = tok
                    retry_hdrs = {**dict(headers or {}), "Authorization": f"Bearer {tok}"}
                    req2 = urllib.request.Request(url, data=data, headers=retry_hdrs, method=method)
                    with urllib.request.urlopen(req2, timeout=self._timeout) as resp2:
                        return resp2.status, {k.lower(): v for k, v in resp2.headers.items()}, resp2.read()
            raise

    def blob_exists(self, repo: str, digest: str) -> bool:
        try:
            status, _, _ = self._request("HEAD", f"/v2/{repo}/blobs/{digest}", repo=repo)
            return 200 <= status < 300
        except urllib.error.HTTPError as err:
            if err.code == 404:
                return False
            raise

    def mount_or_upload_blob(
        self,
        repo: str,
        digest: str,
        *,
        data: bytes | None = None,
        file_path: pathlib.Path | None = None,
        mount_from_repo: str | None = None,
        chunk_size: int = UPLOAD_CHUNK_BYTES,
    ) -> bool:
        """Ensure blob `digest` exists in `repo`. Returns `True` if newly uploaded, `False` if
        deduplicated via `HEAD` or server-side cross-repo `mount`."""
        if self.blob_exists(repo, digest):
            return False

        q = f"?mount={urllib.parse.quote(digest)}&from={urllib.parse.quote(mount_from_repo)}" if mount_from_repo else ""
        status, resp_headers, _ = self._request("POST", f"/v2/{repo}/blobs/uploads/{q}", repo=repo, data=b"")
        if status == 201:
            return False  # Cross-repo mounted in 0 bytes!
        loc = resp_headers.get("location")
        if not loc:
            raise RuntimeError(f"Registry upload initiation for {repo} returned no Location header")

        if data is not None:
            sep = "&" if "?" in loc else "?"
            put_url = f"{loc}{sep}digest={urllib.parse.quote(digest)}"
            self._request(
                "PUT",
                put_url,
                repo=repo,
                data=data,
                headers={"Content-Type": "application/octet-stream", "Content-Length": str(len(data))},
            )
            return True

        if file_path is None:
            raise ValueError(f"Blob {digest} missing from {repo} and neither `data` nor `file_path` was supplied")

        offset = 0
        with file_path.open("rb") as fp:
            while True:
                chunk = fp.read(chunk_size)
                if not chunk:
                    break
                end = offset + len(chunk) - 1
                _, patch_headers, _ = self._request(
                    "PATCH",
                    loc,
                    repo=repo,
                    data=chunk,
                    headers={
                        "Content-Type": "application/octet-stream",
                        "Content-Length": str(len(chunk)),
                        "Content-Range": f"{offset}-{end}",
                    },
                )
                loc = patch_headers.get("location", loc)
                offset += len(chunk)

        sep = "&" if "?" in loc else "?"
        put_url = f"{loc}{sep}digest={urllib.parse.quote(digest)}"
        self._request(
            "PUT",
            put_url,
            repo=repo,
            data=b"",
            headers={"Content-Type": "application/octet-stream", "Content-Length": "0"},
        )
        return True

    def put_manifest(self, repo: str, tag_or_digest: str, manifest_bytes: bytes) -> str:
        _, hdrs, _ = self._request(
            "PUT",
            f"/v2/{repo}/manifests/{tag_or_digest}",
            repo=repo,
            data=manifest_bytes,
            headers={"Content-Type": OCI_MANIFEST_MEDIA_TYPE, "Content-Length": str(len(manifest_bytes))},
        )
        return hdrs.get("docker-content-digest") or f"sha256:{hashlib.sha256(manifest_bytes).hexdigest()}"

    def get_manifest(self, repo: str, ref: str) -> tuple[dict[str, Any], str] | None:
        try:
            _, hdrs, raw = self._request(
                "GET",
                f"/v2/{repo}/manifests/{ref}",
                repo=repo,
                headers={"Accept": OCI_MANIFEST_MEDIA_TYPE},
            )
            dig = hdrs.get("docker-content-digest") or f"sha256:{hashlib.sha256(raw).hexdigest()}"
            return json.loads(raw.decode("utf-8")), dig
        except urllib.error.HTTPError as err:
            if err.code == 404:
                return None
            raise

    def get_blob(self, repo: str, digest: str) -> bytes:
        _, _, raw = self._request("GET", f"/v2/{repo}/blobs/{digest}", repo=repo)
        return raw


def extract_oci_layers(
    client: OciRegistryClient,
    repo: str,
    manifest: Mapping[str, Any],
    dst: pathlib.Path,
    *,
    include_files: Iterable[str] = (),
    include_prefixes: Iterable[str] = (),
    exclude_prefixes: Iterable[str] = (),
) -> None:
    """Apply an OCI image's layers in order into `dst` (honoring `.wh.<name>` overlayfs whiteouts and
    optional `AssetIn` path filters)."""
    dst.mkdir(parents=True, exist_ok=True)
    inc_f = tuple(f.strip("/") for f in include_files if f)
    inc_p = tuple(p.strip("/") for p in include_prefixes if p)
    exc_p = tuple(p.strip("/") for p in exclude_prefixes if p)
    has_filters = bool(inc_f or inc_p or exc_p)

    for entry in manifest.get("layers") or []:
        raw = client.get_blob(repo, entry["digest"])
        media = entry.get("mediaType", "")
        stream: io.BytesIO | gzip.GzipFile = (
            gzip.GzipFile(fileobj=io.BytesIO(raw), mode="rb")
            if media.endswith("+gzip")
            else io.BytesIO(raw)
        )
        with tarfile.open(mode="r|*", fileobj=stream) as tf:
            for member in tf:
                rel = member.name.strip("/")
                if not rel:
                    continue
                parent, base = posixpath.split(rel)
                if base.startswith(".wh."):
                    orig_name = base[len(".wh.") :]
                    orig_rel = f"{parent}/{orig_name}" if parent else orig_name
                    target_wh = dst / orig_rel
                    if target_wh.is_dir():
                        shutil.rmtree(target_wh, ignore_errors=True)
                    elif target_wh.exists():
                        target_wh.unlink()
                    continue
                if member.isdir():
                    continue
                if has_filters and not matches_input_filter(
                    rel,
                    include_files=inc_f,
                    include_prefixes=inc_p,
                    exclude_prefixes=exc_p,
                ):
                    continue
                if member.isfile():
                    extracted = tf.extractfile(member)
                    if extracted is not None:
                        target = dst / rel
                        target.parent.mkdir(parents=True, exist_ok=True)
                        target.write_bytes(extracted.read())


class OciImageTreeIOManager(dg.IOManager):
    """Dagster IO manager that packages directory outputs into content-addressed, data-only OCI v1.1
    images in any OCI Distribution v2 registry and yields either:
    - an `OciImageRef` (`load_mode="ref"` or `AssetIn(metadata={"oci_load_mode": "ref"})`) for zero-copy
      Kubernetes `ImageVolume` mounting into `JobSet`s / `Job`s, OR
    - an extracted local scratch directory (`load_mode="extract"`, supporting `include_files` /
      `exclude_prefixes`) for Python-based downstream steps.
    """

    def __init__(
        self,
        *,
        registry: str,
        repository_prefix: str,
        client_factory: Callable[[], OciRegistryClient] | None = None,
        strategy: str = "auto",
        max_layers: int = DEFAULT_MAX_LAYERS,
        default_load_mode: str = "ref",
        scratch_prefix: str = DEFAULT_SCRATCH_PREFIX,
    ):
        self._registry = registry.split("://")[-1].rstrip("/")
        self._repo_prefix = repository_prefix.strip("/")
        self._client_factory = client_factory or (lambda: OciRegistryClient(registry))
        self._strategy = strategy
        self._max_layers = max_layers
        self._default_load_mode = default_load_mode
        self._scratch_prefix = scratch_prefix
        self._loaded: dict[str | None, list[pathlib.Path]] = {}
        self._lock = threading.Lock()

    def _repo_and_tag(self, asset_key: dg.AssetKey, partition_key: str | None) -> tuple[str, str]:
        asset_slug = "-".join(asset_key.path).replace("_", "-").lower()
        repo = f"{self._repo_prefix}/{asset_slug}" if self._repo_prefix else asset_slug
        raw_tag = (partition_key or "all").replace("/", "-").lower()
        tag = raw_tag[:128]
        return repo, tag

    def _cleanup_step(self, step_key: str | None, obj: pathlib.Path | None = None) -> None:
        with self._lock:
            dirs = list(self._loaded.pop(step_key, []))
        if obj is not None:
            sr = scratch_root(obj, prefix=self._scratch_prefix)
            if sr is not None:
                dirs.insert(0, sr)
        for d in dirs:
            shutil.rmtree(d, ignore_errors=True)

    def handle_output(self, context: dg.OutputContext, obj: pathlib.Path | None) -> None:
        if obj is None:
            context.add_output_metadata({"reference": None})
            return
        root = pathlib.Path(obj)
        part_key = context.asset_partition_key if context.has_asset_partitions else None
        repo, tag = self._repo_and_tag(context.asset_key, part_key)
        client = self._client_factory()

        # Check parent manifest + file index for zero-download delta / blob deduplication
        parent_manifest: dict[str, Any] | None = None
        parent_index: dict[str, str] | None = None
        if self._strategy in ("auto", "delta", "per_file"):
            prev = client.get_manifest(repo, tag)
            if prev is not None:
                pm, _ = prev
                cfg_raw = client.get_blob(repo, pm["config"]["digest"])
                cfg_obj = json.loads(cfg_raw.decode("utf-8"))
                pm["diff_ids"] = (cfg_obj.get("rootfs") or {}).get("diff_ids") or []
                idx_json = (pm.get("annotations") or {}).get("io.appmana.dagster.file-index")
                if idx_json:
                    try:
                        parent_index = json.loads(idx_json)
                        parent_manifest = pm
                    except Exception:  # noqa: BLE001
                        parent_manifest = None

        build_scratch = pathlib.Path(tempfile.mkdtemp(prefix=self._scratch_prefix + "oci-build-"))
        uploaded_layers = 0
        reused_layers = 0
        try:
            layers, file_index = plan_directory_layers(
                root,
                build_scratch,
                strategy=self._strategy,
                max_layers=self._max_layers,
                parent_manifest=parent_manifest,
                parent_file_index=parent_index,
            )
            annotations: dict[str, str] = {
                "io.appmana.dagster.asset": context.asset_key.to_user_string(),
                "io.appmana.dagster.partition": part_key or "all",
            }
            idx_serialized = json.dumps(file_index, sort_keys=True, separators=(",", ":"))
            # Embed compact file index directly when <= 256 KiB so subsequent runs can compute exact deltas
            if len(idx_serialized) <= 262144:
                annotations["io.appmana.dagster.file-index"] = idx_serialized
            annotations[INDEX_ANNOTATION] = hashlib.sha256(idx_serialized.encode("utf-8")).hexdigest()

            config_bytes, config_digest, manifest_bytes, _ = build_oci_config_and_manifest(
                layers,
                annotations=annotations,
            )
            for layer in layers:
                did_upload = client.mount_or_upload_blob(
                    repo,
                    layer.digest,
                    file_path=layer.local_path,
                )
                if did_upload:
                    uploaded_layers += 1
                else:
                    reused_layers += 1

            client.mount_or_upload_blob(repo, config_digest, data=config_bytes)
            manifest_digest = client.put_manifest(repo, tag, manifest_bytes)
            total_bytes = sum(layer.size for layer in layers)
            ref_str = f"{self._registry}/{repo}@{manifest_digest}"
            context.add_output_metadata(
                {
                    "reference": ref_str,
                    "registry": self._registry,
                    "repository": repo,
                    "tag": tag,
                    "digest": manifest_digest,
                    "layers": len(layers),
                    "uploaded_layers": uploaded_layers,
                    "reused_layers": reused_layers,
                    "bytes": total_bytes,
                    "files": len(file_index),
                }
            )
        finally:
            shutil.rmtree(build_scratch, ignore_errors=True)
            self._cleanup_step(context.step_key, root)

    def load_input(self, context: dg.InputContext) -> OciImageRef | pathlib.Path | None:
        part_key = context.asset_partition_key if context.has_asset_partitions else None
        def_meta = getattr(context, "definition_metadata", None) or context.__dict__.get("metadata") or {}
        load_mode = str(def_meta.get("oci_load_mode") or self._default_load_mode)

        flt = dg.AssetRecordsFilter(
            asset_key=context.asset_key,
            asset_partitions=[part_key] if part_key is not None else None,
        )
        records = context.instance.fetch_materializations(flt, limit=1).records
        meta = records[0].event_log_entry.asset_materialization.metadata if records else {}

        ref_dict: dict[str, Any] | None = None
        if "reference" in meta and meta["reference"].value is None:
            return None
        if all(k in meta for k in ("registry", "repository", "digest")):
            ref_dict = {k: meta[k].value for k in OCI_REF_FIELDS if k in meta}
        else:
            # Fallback directly to the OCI registry by deterministic repo:tag
            repo, tag = self._repo_and_tag(context.asset_key, part_key)
            client = self._client_factory()
            found = client.get_manifest(repo, tag)
            if found is None:
                raise FileNotFoundError(
                    f"{self._registry}/{repo}:{tag} not found: materialize {context.asset_key.to_user_string()} first"
                )
            pm, dig = found
            ref_dict = {
                "registry": self._registry,
                "repository": repo,
                "tag": tag,
                "digest": dig,
                "reference": f"{self._registry}/{repo}@{dig}",
                "layers": len(pm.get("layers") or []),
                "bytes": sum(int(e.get("size", 0)) for e in pm.get("layers") or []),
            }

        oci_ref = OciImageRef(ref_dict)
        if load_mode == "ref":
            return oci_ref

        # load_mode == "extract": stream & unpack layers locally (with optional selective filters)
        client = self._client_factory()
        found = client.get_manifest(oci_ref.repository, oci_ref.digest)
        if found is None:
            raise FileNotFoundError(f"OCI manifest {oci_ref.reference} missing from registry")
        pm, _ = found
        dst = pathlib.Path(tempfile.mkdtemp(prefix=self._scratch_prefix + "oci-in-")) / context.asset_key.path[-1]
        try:
            step_key = context.step_context.step.key
        except Exception:  # noqa: BLE001
            step_key = None
        try:
            extract_oci_layers(
                client,
                oci_ref.repository,
                pm,
                dst,
                include_files=tuple(def_meta.get("include_files") or ()),
                include_prefixes=tuple(def_meta.get("include_prefixes") or ()),
                exclude_prefixes=tuple(def_meta.get("exclude_prefixes") or ()),
            )
        except Exception:
            shutil.rmtree(dst.parent, ignore_errors=True)
            raise
        with self._lock:
            self._loaded.setdefault(step_key, []).append(dst.parent)
        return dst


class OciImageIOManager(dg.ConfigurableIOManagerFactory):
    """Configurable Dagster IO Manager factory for vendor-neutral OCI v1.1 Data-Only Images."""

    registry: str
    repository_prefix: str = "datasets"
    strategy: str = "auto"
    max_layers: int = DEFAULT_MAX_LAYERS
    default_load_mode: str = "ref"
    username: str | None = None
    password: str | None = None
    docker_config_path: str | None = None
    scratch_prefix: str = DEFAULT_SCRATCH_PREFIX

    def create_io_manager(self, context) -> OciImageTreeIOManager:
        def _factory() -> OciRegistryClient:
            return OciRegistryClient(
                self.registry,
                username=self.username,
                password=self.password,
                docker_config_path=self.docker_config_path,
            )

        return OciImageTreeIOManager(
            registry=self.registry,
            repository_prefix=self.repository_prefix,
            client_factory=_factory,
            strategy=self.strategy,
            max_layers=self.max_layers,
            default_load_mode=self.default_load_mode,
            scratch_prefix=self.scratch_prefix,
        )

"""First-class Dagster models and IO managers for Kubernetes-resident named resources
(Longhorn `BackingImage` + `VolumeSnapshot`, `PersistentVolumeClaim`, etc.) consumed directly
by `JobSet`s and `Job`s in-cluster without routing bulk data through Dagster run pods.
"""
from __future__ import annotations

import copy
import hashlib
import json
from collections.abc import Iterable, Mapping
from typing import Any, Callable

import dagster as dg

LONGHORN_BACKING_IMAGE_NAME_MAX = 40
K8S_DNS_LABEL_MAX = 63


def k8s_slug(text: str) -> str:
    """Normalize an arbitrary partition or asset key into a lowercase DNS-1123 slug."""
    out = []
    for ch in text.lower():
        out.append(ch if ("a" <= ch <= "z" or "0" <= ch <= "9") else "-")
    slug = "".join(out).strip("-")
    while "--" in slug:
        slug = slug.replace("--", "-")
    return slug or "res"


def bounded_k8s_name(
    prefix: str,
    key: str,
    version: str = "",
    *,
    max_length: int = LONGHORN_BACKING_IMAGE_NAME_MAX,
) -> str:
    """Deterministic Kubernetes object name `<prefix>-<slug>[-<version>]` bounded to `max_length`
    (40 chars by default for Longhorn `BackingImage` compatibility, 63 for standard K8s resources),
    preserving uniqueness via a 6-char SHA-256 digest of `key` when truncated."""
    pfx = k8s_slug(prefix)
    slug = key.replace("_", "-").lower()
    suffix = f"-{version}" if version else ""
    whole = f"{pfx}-{slug}{suffix}"
    if len(whole) <= max_length:
        return whole
    digest = hashlib.sha256(key.encode("utf-8")).hexdigest()[:6]
    fixed_len = len(f"{pfx}--{digest}{suffix}")
    room = max(1, max_length - fixed_len)
    trimmed = slug[:room].rstrip("-")
    return f"{pfx}-{trimmed}-{digest}{suffix}"


def ephemeral_snapshot_volume(
    volume_name: str,
    snapshot_name: str,
    *,
    size_bytes: int | str,
    storage_class: str = "longhorn-dataset-local",
    labels: Mapping[str, str] | None = None,
    access_modes: tuple[str, ...] = ("ReadWriteOnce",),
) -> dict[str, Any]:
    """Build a pod-scoped Copy-on-Write CSI generic ephemeral volume restored from `VolumeSnapshot`
    `snapshot_name` (backed by a Longhorn `BackingImage`), created and garbage-collected with the pod."""
    meta_labels = {"excluded_from_alerts": "true", **(dict(labels) if labels else {})}
    return {
        "name": volume_name,
        "ephemeral": {
            "volumeClaimTemplate": {
                "metadata": {"labels": meta_labels},
                "spec": {
                    "accessModes": list(access_modes),
                    "storageClassName": storage_class,
                    "resources": {"requests": {"storage": str(size_bytes)}},
                    "dataSource": {
                        "apiGroup": "snapshot.storage.k8s.io",
                        "kind": "VolumeSnapshot",
                        "name": snapshot_name,
                    },
                },
            }
        },
    }


def pvc_volume(
    volume_name: str,
    claim_name: str,
    *,
    read_only: bool = True,
) -> dict[str, Any]:
    """Build a standard Kubernetes `persistentVolumeClaim` volume entry for `JobSet` / `Job` pods."""
    spec: dict[str, Any] = {"claimName": claim_name}
    if read_only:
        spec["readOnly"] = True
    return {"name": volume_name, "persistentVolumeClaim": spec}


def _iter_workload_pod_specs(workload: dict[str, Any]) -> Iterable[dict[str, Any]]:
    kind = workload.get("kind")
    if kind == "JobSet":
        for rj in (workload.get("spec") or {}).get("replicatedJobs") or []:
            yield rj["template"]["spec"]["template"]["spec"]
    elif kind == "Job":
        yield workload["spec"]["template"]["spec"]
    elif "containers" in workload:
        yield workload


def mount_volume_into_workload(
    workload: dict[str, Any],
    *,
    volume_name: str,
    volume_spec: dict[str, Any],
    mount_path: str,
    read_only: bool = False,
    remove_init_container: str | None = None,
    annotation_key: str | None = None,
    annotation_value: str | None = None,
    env_overrides: Mapping[str, str] | None = None,
) -> dict[str, Any]:
    """Return a copy of a `JobSet` or `Job` manifest with `volume_spec` mounted at `mount_path` across
    every pod template, optionally stripping an S3-sync init container and recording a provenance annotation."""
    out = copy.deepcopy(workload)
    if annotation_key and annotation_value is not None and "metadata" in out:
        out["metadata"].setdefault("annotations", {})[annotation_key] = annotation_value
    for pod in _iter_workload_pod_specs(out):
        if remove_init_container:
            inits = [c for c in pod.get("initContainers") or [] if c.get("name") != remove_init_container]
            if inits:
                pod["initContainers"] = inits
            else:
                pod.pop("initContainers", None)
        pod["volumes"] = [v for v in pod.get("volumes") or [] if v.get("name") != volume_name] + [
            {**copy.deepcopy(volume_spec), "name": volume_name}
        ]
        containers = pod.get("containers") or []
        readers = [c for c in containers if any(m.get("name") == volume_name for m in c.get("volumeMounts") or [])]
        for c in readers or containers[:1]:
            mounts = [m for m in c.get("volumeMounts") or [] if m.get("name") != volume_name]
            mount_entry: dict[str, Any] = {"name": volume_name, "mountPath": mount_path}
            if read_only:
                mount_entry["readOnly"] = True
            c["volumeMounts"] = mounts + [mount_entry]
            if env_overrides:
                existing_env = [e for e in c.get("env") or [] if e.get("name") not in env_overrides]
                c["env"] = existing_env + [{"name": k, "value": v} for k, v in env_overrides.items()]
    return out


def is_k8s_resource_referenced(resource_name: str, workloads: Iterable[dict[str, Any]]) -> bool:
    """Return True if any unfinished `JobSet` or `Job` in `workloads` mounts `resource_name`
    (via `VolumeSnapshot` dataSource, `persistentVolumeClaim.claimName`, or spec reference)."""
    if not resource_name:
        return False
    needle_name = f'"name": "{resource_name}"'
    needle_claim = f'"claimName": "{resource_name}"'
    for obj in workloads:
        conditions = (obj.get("status") or {}).get("conditions") or []
        if any(
            c.get("type") in ("Completed", "Complete", "Failed") and c.get("status") == "True"
            for c in conditions
        ):
            continue
        spec_json = json.dumps(obj.get("spec") or {})
        if needle_name in spec_json or needle_claim in spec_json:
            return True
    return False


class K8sNamedResourceRef(Mapping[str, Any]):
    """Lightweight, dict-compatible handle to an in-cluster Kubernetes resource (`VolumeSnapshot`,
    `PersistentVolumeClaim`, `BackingImage`) materialized by Dagster and consumed by `JobSet`s by name."""

    def __init__(self, data: Mapping[str, Any]):
        self._data = dict(data)

    @property
    def name(self) -> str:
        return str(self._data.get("name") or self._data.get("snapshot") or self._data.get("claim") or "")

    @property
    def version(self) -> str:
        return str(self._data.get("version") or "")

    @property
    def content_version(self) -> str:
        return str(self._data.get("training_version") or self._data.get("content_version") or self.version)

    def __getitem__(self, key: str) -> Any:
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
        return dict(self._data)

    def ephemeral_volume(
        self,
        volume_name: str,
        *,
        storage_class: str = "longhorn-dataset-local",
        labels: Mapping[str, str] | None = None,
    ) -> dict[str, Any]:
        return ephemeral_snapshot_volume(
            volume_name,
            self.name,
            size_bytes=self._data["bytes"],
            storage_class=storage_class,
            labels=labels,
        )

    def pvc_volume(self, volume_name: str, *, read_only: bool = True) -> dict[str, Any]:
        return pvc_volume(volume_name, self.name, read_only=read_only)


def latest_k8s_ref(
    instance: dg.DagsterInstance,
    asset_key: str | dg.AssetKey,
    partition_key: str | None = None,
    *,
    required_fields: tuple[str, ...],
    optional_fields: tuple[str, ...] = (),
    null_sentinel_field: str | None = None,
    cluster=None,
    cluster_discover_fn: Callable[[Any, str | None], dict[str, Any] | None] | None = None,
) -> dict[str, Any] | None:
    """Resolve the latest materialized Kubernetes resource reference from Dagster's event log,
    seamlessly falling back to live cluster discovery (`cluster_discover_fn`) when unrecorded."""
    ak = dg.AssetKey(asset_key) if isinstance(asset_key, str) else asset_key
    flt = dg.AssetRecordsFilter(
        asset_key=ak,
        asset_partitions=[partition_key] if partition_key is not None else None,
    )
    records = instance.fetch_materializations(flt, limit=1).records
    meta = records[0].event_log_entry.asset_materialization.metadata if records else {}
    primary = null_sentinel_field or (required_fields[0] if required_fields else "name")
    if primary in meta and meta[primary].value is not None:
        if all(k in meta for k in required_fields):
            return {
                **{k: meta[k].value for k in required_fields},
                **{k: meta[k].value for k in optional_fields if k in meta},
            }
    if primary in meta and meta[primary].value is None and cluster is None:
        return None
    if cluster_discover_fn is not None:
        return cluster_discover_fn(cluster, partition_key)
    return None


class KubernetesRefIOManager(dg.IOManager):
    """Dagster IO manager for Kubernetes-resident named resources (Longhorn `VolumeSnapshot`s,
    `BackingImage`s, `PersistentVolumeClaim`s) consumed directly by `JobSet`s in-cluster.

    Stores only lightweight reference metadata (`name`/`snapshot`, `version`, `bytes`, ...) in Dagster's
    event log on output, and resolves the reference from Dagster or live Kubernetes on input.
    """

    def __init__(
        self,
        *,
        asset_name: str,
        required_fields: tuple[str, ...],
        optional_fields: tuple[str, ...] = (),
        null_sentinel_field: str | None = None,
        cluster_resource_key: str | None = None,
        cluster_discover_fn: Callable[[Any, str | None], dict[str, Any] | None] | None = None,
        ref_loader: Callable[..., dict[str, Any] | None] | None = None,
    ):
        self._asset_name = asset_name
        self._required_fields = required_fields
        self._optional_fields = optional_fields
        self._null_field = null_sentinel_field or (required_fields[0] if required_fields else "name")
        self._cluster_resource_key = cluster_resource_key
        self._cluster_discover_fn = cluster_discover_fn
        self._ref_loader = ref_loader

    def handle_output(self, context: dg.OutputContext, obj: Mapping[str, Any] | None) -> None:
        if obj is None:
            context.add_output_metadata({self._null_field: None})
            return
        fields = (*self._required_fields, *self._optional_fields)
        context.add_output_metadata({k: obj[k] for k in fields if k in obj})

    def load_input(self, context: dg.InputContext) -> dict[str, Any] | None:
        part_key = context.asset_partition_key if context.has_asset_partitions else None
        cluster = (
            getattr(getattr(context, "resources", None), self._cluster_resource_key, None)
            if self._cluster_resource_key
            else None
        )
        if self._ref_loader is not None:
            ref = self._ref_loader(context.instance, part_key)
            if ref is not None or cluster is None:
                return ref
            try:
                return self._ref_loader(context.instance, part_key, cluster=cluster)
            except TypeError:
                return ref
        asset_name = context.asset_key.path[-1] if context.asset_key else self._asset_name
        ref = latest_k8s_ref(
            context.instance,
            asset_name,
            part_key,
            required_fields=self._required_fields,
            optional_fields=self._optional_fields,
            null_sentinel_field=self._null_field,
        )
        if ref is not None:
            return ref
        if self._cluster_discover_fn is not None:
            return self._cluster_discover_fn(cluster, part_key)
        return None

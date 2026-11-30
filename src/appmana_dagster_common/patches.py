"""dagster-io/dagster#33988 / PR #34051 patch for Dagster 1.13.24.

Ensures `DataVersionCache._get_partitions_data_version_from_keys` reads partitioned observable source
data versions from the chosen event's type (observation or materialization) instead of materialization only.
Fails loudly on Dagster version or source mismatch so upgrades never silently double-patch or drift.
"""
from __future__ import annotations

import hashlib
import inspect
from collections.abc import Sequence
from hashlib import sha256

import dagster
from dagster._core.definitions.asset_key import AssetKey
from dagster._core.execution.context import data_version_cache as dvc

PATCHED_FOR = "1.13.24"
ORIGINALS = {
    "_fetch_input_asset_version_info": "00b7cf9447b40c12420e72a9149f155542b9213e5d76a12748d316ee49cd537a",
    "_get_partitions_data_version_from_keys": "14fdca3783105bf78d691d12bdfc18e946523d30ec75c009cff01d6a31d121c7",
}
_applied = False


def check() -> None:
    if dagster.__version__ != PATCHED_FOR:
        raise RuntimeError(
            f"appmana_dagster_common.patches was written for dagster {PATCHED_FOR}, this is {dagster.__version__}: "
            "check whether it carries dagster-io/dagster#34051 and drop or update this module"
        )
    for name, digest in ORIGINALS.items():
        source = inspect.getsource(getattr(dvc.DataVersionCache, name))
        if hashlib.sha256(source.encode()).hexdigest() != digest:
            raise RuntimeError(f"DataVersionCache.{name} is not the method patches replaces")


def _fetch_input_asset_version_info(self, asset_keys: Sequence[AssetKey]) -> None:
    from dagster._check import not_none
    from dagster._core.definitions.data_version import extract_data_version_from_entry

    asset_records_by_key = self._fetch_asset_records(asset_keys)
    for key in asset_keys:
        asset_record = asset_records_by_key.get(key)
        event = self._get_input_asset_event(key, asset_record)
        if event is None:
            self.input_asset_version_info[key] = None
        else:
            storage_id = event.storage_id
            input_name = self._context.job_def.asset_layer.get_node_input_name(self._context.node_handle, key)
            if input_name and self._context.has_asset_partitions_for_input(input_name):
                subset = self._context.asset_partitions_subset_for_input(input_name, require_valid_partitions=False)
                input_keys = list(subset.get_partition_keys())
                if len(input_keys) < dvc.SKIP_PARTITION_DATA_VERSION_DEPENDENCY_THRESHOLD:
                    data_version = self._get_partitions_data_version_from_keys(
                        key, input_keys, not_none(event.event_log_entry.dagster_event).event_type
                    )
                else:
                    data_version = extract_data_version_from_entry(event.event_log_entry)
            else:
                data_version = extract_data_version_from_entry(event.event_log_entry)
            self.input_asset_version_info[key] = dvc.InputAssetVersionInfo(
                storage_id,
                not_none(event.event_log_entry.dagster_event).event_type,
                data_version,
                event.run_id,
                event.timestamp,
            )


def _get_partitions_data_version_from_keys(self, key: AssetKey, partition_keys: Sequence[str], event_type):
    from dagster._core.definitions.data_version import DataVersion

    tags_by_partition = self._context.instance._event_storage.get_latest_tags_by_partition(  # noqa: SLF001
        key, event_type, [dvc.DATA_VERSION_TAG], asset_partitions=list(partition_keys)
    )
    partition_data_versions = [
        pair[1][dvc.DATA_VERSION_TAG] for pair in sorted(tags_by_partition.items(), key=lambda x: x[0])
    ]
    hash_sig = sha256()
    hash_sig.update(bytearray("".join(partition_data_versions), "utf8"))
    return DataVersion(hash_sig.hexdigest())


def apply() -> None:
    global _applied
    if _applied:
        return
    check()
    dvc.DataVersionCache._fetch_input_asset_version_info = _fetch_input_asset_version_info
    dvc.DataVersionCache._get_partitions_data_version_from_keys = _get_partitions_data_version_from_keys
    _applied = True

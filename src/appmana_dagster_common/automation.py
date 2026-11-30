"""Reusable Dagster Declarative Automation conditions resilient to deploys and transient failures."""
from __future__ import annotations

import os

import dagster as dg


class StepRetryable(dg.AutomationCondition):
    """True for partitions (or unpartitioned assets) whose most recent run targeting this asset either:
    1. was CANCELED (e.g., interrupted by a code-location deploy/reload or pod eviction), or
    2. FAILED on an older code-location image than the currently running `DAGSTER_CURRENT_IMAGE`.

    A failure on the current image stands until inputs change, `code_version` bumps, or a new image rolls out,
    preventing infinite retry loops while ensuring fixes and interrupted runs recover automatically."""

    image_tag: str = "appmana/code_image"
    fallback_image_tags: tuple[str, ...] = ("spellsource/code_image", "dagster/image")

    @property
    def name(self) -> str:
        return "step_retryable"

    def _run_image(self, run) -> str:
        tags = run.tags or {}
        for k in (self.image_tag, *self.fallback_image_tags):
            val = str(tags.get(k) or "").strip()
            if val:
                return val
        return ""

    def _retryable_for_runs(self, runs, asset_key: dg.AssetKey, current_image: str) -> bool:
        for r in runs:
            if r.asset_selection is not None and asset_key not in r.asset_selection:
                continue
            if r.status == dg.DagsterRunStatus.CANCELED:
                return True
            if r.status == dg.DagsterRunStatus.FAILURE:
                if not current_image:
                    return False
                return self._run_image(r) != current_image
            return False
        return False

    def evaluate(self, context):
        if context.candidate_subset.is_empty:
            return dg.AutomationResult(context, context.get_empty_subset())
        instance = context.asset_graph_view.instance
        current_image = os.environ.get("DAGSTER_CURRENT_IMAGE", "").strip()
        asset_key = context.key

        if context.partitions_def is None:
            runs = instance.get_runs(limit=10)
            subset = (
                context.candidate_subset
                if self._retryable_for_runs(runs, asset_key, current_image)
                else context.get_empty_subset()
            )
            return dg.AutomationResult(context, subset)

        retryable = set()
        for k in context.candidate_subset.expensively_compute_partition_keys():
            runs = instance.get_runs(limit=10, filters=dg.RunsFilter(tags={"dagster/partition": k}))
            if self._retryable_for_runs(runs, asset_key, current_image):
                retryable.add(k)
        return dg.AutomationResult(
            context,
            context.candidate_subset.compute_intersection_with_partition_keys(retryable),
        )


def data_retry_condition(
    *,
    exclude: dg.AutomationCondition | None = None,
) -> dg.AutomationCondition:
    """Retry once on a CANCELED run or a FAILURE from an older code-location image."""
    cond = (
        StepRetryable().since(dg.AutomationCondition.newly_requested())
        & ~dg.AutomationCondition.any_deps_missing()
        & ~dg.AutomationCondition.any_deps_in_progress()
        & ~dg.AutomationCondition.in_progress()
    )
    if exclude is not None:
        cond = cond & ~exclude
    return cond.with_label("retry_canceled_or_new_image")


def eager_data_condition(
    *,
    ignore_deps: dg.AssetSelection | None = None,
    exclude: dg.AutomationCondition | None = None,
    label: str = "eager_on_changed_data",
) -> dg.AutomationCondition:
    """Rebuild on upstream `data_version_changed`, `code_version_changed`, newly-ready missing partitions,
    or deploy-canceled / old-image failed runs."""
    dep_changed = dg.AutomationCondition.any_deps_match(dg.AutomationCondition.data_version_changed())
    if ignore_deps is not None:
        dep_changed = dep_changed.ignore(ignore_deps)
    core = (
        dg.AutomationCondition.in_latest_time_window()
        & (
            dg.AutomationCondition.newly_missing()
            | (dg.AutomationCondition.missing() & ~dg.AutomationCondition.any_deps_missing()).newly_true()
            | dg.AutomationCondition.code_version_changed()
            | dep_changed
        ).since_last_handled()
        & ~dg.AutomationCondition.any_deps_missing()
        & ~dg.AutomationCondition.any_deps_in_progress()
        & ~dg.AutomationCondition.in_progress()
    )
    if exclude is not None:
        core = core & ~exclude
    return (core | data_retry_condition(exclude=exclude)).with_label(label)

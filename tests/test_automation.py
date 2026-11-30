import dagster as dg

from appmana_dagster_common import automation

PARTS = dg.StaticPartitionsDefinition(["p1", "p2"])


def test_step_retryable_partitioned_canceled_and_new_image(monkeypatch):
    @dg.asset(partitions_def=PARTS)
    def upstream():
        return 1

    @dg.asset(partitions_def=PARTS, deps=[upstream], automation_condition=automation.eager_data_condition())
    def downstream():
        return 2

    defs = dg.Definitions(assets=[upstream, downstream])
    job = defs.get_implicit_global_asset_job_def()

    with dg.DagsterInstance.ephemeral() as instance:
        assert dg.materialize([upstream, downstream], partition_key="p1", instance=instance).success
        assert dg.materialize([upstream, downstream], partition_key="p2", instance=instance).success
        monkeypatch.setenv("DAGSTER_CURRENT_IMAGE", "ghcr.io/appmana/pipeline:v1")
        t0 = dg.evaluate_automation_conditions(defs=defs, instance=instance)
        assert set(t0.get_requested_partitions(dg.AssetKey("downstream"))) == set()

        # CANCELED on p1 only -> retries only p1 once
        instance.create_run_for_job(
            job,
            asset_selection={dg.AssetKey("downstream")},
            tags={"dagster/partition": "p1", "appmana/code_image": "ghcr.io/appmana/pipeline:v1"},
            status=dg.DagsterRunStatus.CANCELED,
        )
        t1 = dg.evaluate_automation_conditions(defs=defs, instance=instance, cursor=t0.cursor)
        assert set(t1.get_requested_partitions(dg.AssetKey("downstream"))) == {"p1"}
        t2 = dg.evaluate_automation_conditions(defs=defs, instance=instance, cursor=t1.cursor)
        assert set(t2.get_requested_partitions(dg.AssetKey("downstream"))) == set()

        # FAILURE on current image v1 -> must NOT loop
        instance.create_run_for_job(
            job,
            asset_selection={dg.AssetKey("downstream")},
            tags={"dagster/partition": "p1", "dagster/image": "ghcr.io/appmana/pipeline:v1"},
            status=dg.DagsterRunStatus.FAILURE,
        )
        t3 = dg.evaluate_automation_conditions(defs=defs, instance=instance, cursor=t2.cursor)
        assert set(t3.get_requested_partitions(dg.AssetKey("downstream"))) == set()

        # Empty DAGSTER_CURRENT_IMAGE -> failure stands (no spurious retry in local dev)
        monkeypatch.delenv("DAGSTER_CURRENT_IMAGE", raising=False)
        t3b = dg.evaluate_automation_conditions(defs=defs, instance=instance, cursor=t3.cursor)
        assert set(t3b.get_requested_partitions(dg.AssetKey("downstream"))) == set()

        # Roll out v2 -> retries p1 once, then quiet
        monkeypatch.setenv("DAGSTER_CURRENT_IMAGE", "ghcr.io/appmana/pipeline:v2")
        t4 = dg.evaluate_automation_conditions(defs=defs, instance=instance, cursor=t3b.cursor)
        assert set(t4.get_requested_partitions(dg.AssetKey("downstream"))) == {"p1"}
        t5 = dg.evaluate_automation_conditions(defs=defs, instance=instance, cursor=t4.cursor)
        assert set(t5.get_requested_partitions(dg.AssetKey("downstream"))) == set()


def test_step_retryable_unpartitioned_asset(monkeypatch):
    @dg.asset(automation_condition=automation.eager_data_condition())
    def singleton():
        return 1

    defs = dg.Definitions(assets=[singleton])
    job = defs.get_implicit_global_asset_job_def()

    with dg.DagsterInstance.ephemeral() as instance:
        assert dg.materialize([singleton], instance=instance).success
        monkeypatch.setenv("DAGSTER_CURRENT_IMAGE", "ghcr.io/appmana/pipeline:v1")
        t0 = dg.evaluate_automation_conditions(defs=defs, instance=instance)
        assert t0.get_num_requested(dg.AssetKey("singleton")) == 0

        instance.create_run_for_job(
            job,
            asset_selection={dg.AssetKey("singleton")},
            tags={"appmana/code_image": "ghcr.io/appmana/pipeline:v1"},
            status=dg.DagsterRunStatus.FAILURE,
        )
        t1 = dg.evaluate_automation_conditions(defs=defs, instance=instance, cursor=t0.cursor)
        assert t1.get_num_requested(dg.AssetKey("singleton")) == 0

        monkeypatch.setenv("DAGSTER_CURRENT_IMAGE", "ghcr.io/appmana/pipeline:v2")
        t2 = dg.evaluate_automation_conditions(defs=defs, instance=instance, cursor=t1.cursor)
        assert t2.get_num_requested(dg.AssetKey("singleton")) == 1
        t3 = dg.evaluate_automation_conditions(defs=defs, instance=instance, cursor=t2.cursor)
        assert t3.get_num_requested(dg.AssetKey("singleton")) == 0

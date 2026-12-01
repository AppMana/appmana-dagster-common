import dagster as dg

from appmana_dagster_common import (
    K8sNamedResourceRef,
    KubernetesRefIOManager,
    bounded_k8s_name,
    is_k8s_resource_referenced,
    mount_volume_into_workload,
)

PARTS = dg.StaticPartitionsDefinition(["short", "held"])


def test_bounded_k8s_name_respects_longhorn_limit_and_disambiguates():
    assert bounded_k8s_name("ds", "krea2_s8", "1234567890abcdef") == "ds-krea2-s8-1234567890abcdef"
    long_a = bounded_k8s_name("ds", "qwen_image21-edit-photoreal-rgba-s8-c512-cv3-r128", "1234567890abcdef")
    long_b = bounded_k8s_name("ds", "qwen_image21-edit-photoreal-rgba-s8-c512-cv3-r256", "1234567890abcdef")
    assert len(long_a) <= 40 and len(long_b) <= 40
    assert long_a != long_b


def test_k8s_named_resource_ref_mounts_ephemeral_snapshot_and_pvc_into_jobset():
    ref = K8sNamedResourceRef(
        {
            "partition": "krea2-s8",
            "version": "v1",
            "snapshot": "ds-krea2-s8-v1",
            "bytes": 10737418240,
            "sha512": "abc",
            "training_version": "tv1",
        }
    )
    assert ref.name == "ds-krea2-s8-v1"
    assert ref.content_version == "tv1"
    assert ref["snapshot"] == "ds-krea2-s8-v1"

    jobset = {
        "apiVersion": "jobset.x-k8s.io/v1alpha2",
        "kind": "JobSet",
        "metadata": {"name": "trainer-krea2", "namespace": "spellsource"},
        "spec": {
            "replicatedJobs": [
                {
                    "name": "worker",
                    "template": {
                        "spec": {
                            "template": {
                                "spec": {
                                    "initContainers": [{"name": "sync-krea2", "image": "aws-cli"}],
                                    "containers": [{"name": "trainer", "image": "dpipe:latest"}],
                                    "volumes": [{"name": "data", "emptyDir": {}}],
                                }
                            }
                        }
                    },
                }
            ]
        },
    }
    mounted = mount_volume_into_workload(
        jobset,
        volume_name="data",
        volume_spec=ref.ephemeral_volume("data", labels={"app": "krea2"}),
        mount_path="/data/rendered/krea2",
        read_only=True,
        remove_init_container="sync-krea2",
        annotation_key="appmana.com/dataset-volume",
        annotation_value=ref.name,
        env_overrides={"DATASET_URI": "s3://bucket/krea2"},
    )
    assert mounted["metadata"]["annotations"]["appmana.com/dataset-volume"] == "ds-krea2-s8-v1"
    pod = mounted["spec"]["replicatedJobs"][0]["template"]["spec"]["template"]["spec"]
    assert "initContainers" not in pod
    assert pod["volumes"][0]["ephemeral"]["volumeClaimTemplate"]["spec"]["dataSource"]["name"] == "ds-krea2-s8-v1"
    assert pod["containers"][0]["volumeMounts"] == [
        {"name": "data", "mountPath": "/data/rendered/krea2", "readOnly": True}
    ]
    assert pod["containers"][0]["env"] == [{"name": "DATASET_URI", "value": "s3://bucket/krea2"}]

    # Reference detection protects active JobSets and ignores completed/failed ones
    assert is_k8s_resource_referenced("ds-krea2-s8-v1", [mounted])
    completed = {**mounted, "status": {"conditions": [{"type": "Completed", "status": "True"}]}}
    assert not is_k8s_resource_referenced("ds-krea2-s8-v1", [completed])

    # Direct PVC mounts (e.g. inference model cache PVCs) are also protected while active
    pvc_js = mount_volume_into_workload(
        jobset,
        volume_name="model-cache",
        volume_spec=K8sNamedResourceRef({"claim": "pixel-art-model-cache"}).pvc_volume("model-cache"),
        mount_path="/model-cache",
        read_only=True,
    )
    assert is_k8s_resource_referenced("pixel-art-model-cache", [pvc_js])


def test_kubernetes_ref_io_manager_roundtrip_null_and_cluster_fallback():
    fallback_calls = []

    def discover(cluster, part):
        fallback_calls.append((cluster, part))
        if cluster == "live-k8s" and part == "short":
            return {"snapshot": "ds-short-live", "version": "vlive", "bytes": 1024}
        return None

    @dg.io_manager(required_resource_keys={"cluster"})
    def ref_io(_):
        return KubernetesRefIOManager(
            asset_name="k8s_vol",
            required_fields=("snapshot", "version", "bytes"),
            optional_fields=("training_version",),
            null_sentinel_field="snapshot",
            cluster_resource_key="cluster",
            cluster_discover_fn=discover,
        )

    @dg.asset(partitions_def=PARTS, io_manager_key="ref_io")
    def k8s_vol(context):
        if context.partition_key == "held":
            return None
        return {"snapshot": "ds-short-v1", "version": "v1", "bytes": 4096, "training_version": "tv1"}

    seen = {}

    @dg.asset(partitions_def=PARTS, ins={"k8s_vol": dg.AssetIn("k8s_vol")})
    def consumer(context, k8s_vol):
        seen[context.partition_key] = k8s_vol

    with dg.DagsterInstance.ephemeral() as instance:
        # Fallback to live Kubernetes before any Dagster materialization exists
        assert dg.materialize(
            [k8s_vol, consumer],
            selection=["consumer"],
            partition_key="short",
            instance=instance,
            resources={"ref_io": ref_io, "cluster": dg.ResourceDefinition.hardcoded_resource("live-k8s")},
        ).success
        assert seen["short"] == {"snapshot": "ds-short-live", "version": "vlive", "bytes": 1024}

        # Materialize in Dagster -> downstream reads Dagster metadata without needing cluster fallback
        assert dg.materialize(
            [k8s_vol, consumer],
            partition_key="short",
            instance=instance,
            resources={"ref_io": ref_io, "cluster": dg.ResourceDefinition.hardcoded_resource(None)},
        ).success
        assert seen["short"] == {"snapshot": "ds-short-v1", "version": "v1", "bytes": 4096, "training_version": "tv1"}

        # Held partition records null sentinel cleanly
        assert dg.materialize(
            [k8s_vol, consumer],
            partition_key="held",
            instance=instance,
            resources={"ref_io": ref_io, "cluster": dg.ResourceDefinition.hardcoded_resource(None)},
        ).success
        assert seen["held"] is None

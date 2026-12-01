import base64
import hashlib
import http.server
import json
import pathlib
import socketserver
import threading
import urllib.parse

import dagster as dg
import pytest

from appmana_dagster_common import (
    OciImageIOManager,
    OciImageRef,
    OciImageTreeIOManager,
    OciRegistryClient,
    resolve_registry_credentials,
)

PARTS = dg.StaticPartitionsDefinition(["p1", "p2"])


class _InProcessOciRegistry:
    """Real HTTP server speaking RFC OCI Distribution Spec v2 (including Bearer token challenge,
    `HEAD` blob existence checks, streaming `POST`/`PATCH`/`PUT` uploads, cross-repo `mount=`, and
    manifest `GET`/`PUT`) — zero vendor-specific extensions."""

    def __init__(self, *, require_bearer: bool = True):
        self.require_bearer = require_bearer
        self.blobs: dict[tuple[str, str], bytes] = {}
        self.manifests: dict[tuple[str, str], tuple[bytes, str]] = {}
        self.uploads: dict[str, bytearray] = {}
        self.head_hits: list[tuple[str, str]] = []
        self.put_blob_digests: list[tuple[str, str]] = []
        self._lock = threading.Lock()
        reg = self

        class Handler(http.server.BaseHTTPRequestHandler):
            def log_message(self, format, *args):
                pass

            def _check_auth(self) -> bool:
                if not reg.require_bearer:
                    return True
                auth = self.headers.get("Authorization", "")
                if auth == "Bearer test-jwt-token":
                    return True
                host = self.headers.get("Host", "127.0.0.1")
                self.send_response(401)
                self.send_header(
                    "WWW-Authenticate",
                    f'Bearer realm="http://{host}/token",service="oci-test",scope="repository:all:pull,push"',
                )
                self.end_headers()
                return False

            def do_GET(self):
                parsed = urllib.parse.urlparse(self.path)
                if parsed.path == "/token":
                    auth = self.headers.get("Authorization", "")
                    expected = "Basic " + base64.b64encode(b"robot$test:secret123").decode()
                    if auth != expected:
                        self.send_response(401)
                        self.end_headers()
                        return
                    body = json.dumps({"token": "test-jwt-token"}).encode()
                    self.send_response(200)
                    self.send_header("Content-Type", "application/json")
                    self.send_header("Content-Length", str(len(body)))
                    self.end_headers()
                    self.wfile.write(body)
                    return

                if not self._check_auth():
                    return
                if "/manifests/" in parsed.path:
                    repo, _, ref = parsed.path[len("/v2/") :].partition("/manifests/")
                    with reg._lock:
                        entry = reg.manifests.get((repo, ref))
                    if entry is None:
                        self.send_response(404)
                        self.end_headers()
                        return
                    raw, dig = entry
                    self.send_response(200)
                    self.send_header("Content-Type", "application/vnd.oci.image.manifest.v1+json")
                    self.send_header("Docker-Content-Digest", dig)
                    self.send_header("Content-Length", str(len(raw)))
                    self.end_headers()
                    self.wfile.write(raw)
                    return

                if "/blobs/" in parsed.path:
                    repo, _, dig = parsed.path[len("/v2/") :].partition("/blobs/")
                    with reg._lock:
                        raw = reg.blobs.get((repo, dig))
                    if raw is None:
                        self.send_response(404)
                        self.end_headers()
                        return
                    self.send_response(200)
                    self.send_header("Content-Type", "application/octet-stream")
                    self.send_header("Content-Length", str(len(raw)))
                    self.end_headers()
                    self.wfile.write(raw)

            def do_HEAD(self):
                if not self._check_auth():
                    return
                parsed = urllib.parse.urlparse(self.path)
                repo, _, dig = parsed.path[len("/v2/") :].partition("/blobs/")
                with reg._lock:
                    exists = (repo, dig) in reg.blobs
                    if exists:
                        reg.head_hits.append((repo, dig))
                self.send_response(200 if exists else 404)
                self.end_headers()

            def do_POST(self):
                if not self._check_auth():
                    return
                parsed = urllib.parse.urlparse(self.path)
                repo = parsed.path[len("/v2/") : -len("/blobs/uploads/")]
                qs = urllib.parse.parse_qs(parsed.query)
                if "mount" in qs and "from" in qs:
                    dig = qs["mount"][0]
                    src_repo = qs["from"][0]
                    with reg._lock:
                        if (src_repo, dig) in reg.blobs:
                            reg.blobs[(repo, dig)] = reg.blobs[(src_repo, dig)]
                            self.send_response(201)
                            self.end_headers()
                            return
                with reg._lock:
                    uid = f"u{len(reg.uploads)}"
                    reg.uploads[uid] = bytearray()
                self.send_response(202)
                self.send_header("Location", f"/v2/{repo}/blobs/uploads/{uid}")
                self.end_headers()

            def do_PATCH(self):
                if not self._check_auth():
                    return
                parsed = urllib.parse.urlparse(self.path)
                repo, _, uid = parsed.path[len("/v2/") :].partition("/blobs/uploads/")
                length = int(self.headers.get("Content-Length", "0"))
                chunk = self.rfile.read(length) if length else b""
                with reg._lock:
                    reg.uploads[uid].extend(chunk)
                self.send_response(202)
                self.send_header("Location", f"/v2/{repo}/blobs/uploads/{uid}")
                self.end_headers()

            def do_PUT(self):
                if not self._check_auth():
                    return
                parsed = urllib.parse.urlparse(self.path)
                length = int(self.headers.get("Content-Length", "0"))
                body = self.rfile.read(length) if length else b""
                if "/manifests/" in parsed.path:
                    repo, _, ref = parsed.path[len("/v2/") :].partition("/manifests/")
                    dig = f"sha256:{hashlib.sha256(body).hexdigest()}"
                    with reg._lock:
                        reg.manifests[(repo, ref)] = (body, dig)
                        reg.manifests[(repo, dig)] = (body, dig)
                    self.send_response(201)
                    self.send_header("Docker-Content-Digest", dig)
                    self.end_headers()
                    return
                repo, _, uid = parsed.path[len("/v2/") :].partition("/blobs/uploads/")
                dig = urllib.parse.parse_qs(parsed.query)["digest"][0]
                with reg._lock:
                    buf = reg.uploads.pop(uid)
                    buf.extend(body)
                    data = bytes(buf)
                    assert f"sha256:{hashlib.sha256(data).hexdigest()}" == dig
                    reg.blobs[(repo, dig)] = data
                    reg.put_blob_digests.append((repo, dig))
                self.send_response(201)
                self.send_header("Docker-Content-Digest", dig)
                self.end_headers()

        self._server = socketserver.ThreadingTCPServer(("127.0.0.1", 0), Handler)
        self.host = f"127.0.0.1:{self._server.server_address[1]}"
        self._thread = threading.Thread(target=self._server.serve_forever, daemon=True)
        self._thread.start()

    def close(self):
        self._server.shutdown()
        self._server.server_close()


@pytest.fixture
def oci_registry(tmp_path):
    srv = _InProcessOciRegistry(require_bearer=True)
    docker_cfg = tmp_path / "docker-config.json"
    token = base64.b64encode(b"robot$test:secret123").decode()
    docker_cfg.write_text(json.dumps({"auths": {srv.host: {"auth": token}}}))
    try:
        yield srv, docker_cfg
    finally:
        srv.close()


def _write_tree(root: pathlib.Path, files: dict[str, bytes | str]) -> pathlib.Path:
    root.mkdir(parents=True, exist_ok=True)
    for rel, content in files.items():
        p = root / rel
        p.parent.mkdir(parents=True, exist_ok=True)
        if isinstance(content, bytes):
            p.write_bytes(content)
        else:
            p.write_text(content, encoding="utf-8")
    return root


def test_dockerconfigjson_credential_resolution_is_vendor_neutral(tmp_path):
    cfg = tmp_path / "config.json"
    raw_auth = base64.b64encode(b"robot$ci:tok_xyz").decode()
    cfg.write_text(json.dumps({"auths": {"https://registry.example.internal/v2/": {"auth": raw_auth}}}))
    u, p = resolve_registry_credentials("registry.example.internal", docker_config_path=str(cfg))
    assert (u, p) == ("robot$ci", "tok_xyz")


def test_oci_per_file_and_delta_layers_deduplicate_blobs_and_mount_into_jobset(tmp_path, oci_registry):
    srv, docker_cfg = oci_registry
    io_mgr = OciImageIOManager(
        registry=f"http://{srv.host}",
        repository_prefix="spellsource/datasets",
        strategy="auto",
        max_layers=16,
        default_load_mode="ref",
        docker_config_path=str(docker_cfg),
    )

    state = {
        "shard_0.bin": b"LATENT_SHARD_0_BYTES" * 64,
        "shard_1.bin": b"LATENT_SHARD_1_BYTES" * 64,
        "shard_2.bin": b"LATENT_SHARD_2_BYTES" * 64,
        "shard_3.bin": b"LATENT_SHARD_3_BYTES" * 64,
        "captions.jsonl": '{"name":"s0","text":"v1"}\n{"name":"s1","text":"v1"}\n',
        "stale.txt": "to-be-deleted",
    }
    captured_ref: dict[str, OciImageRef] = {}
    extracted_files: dict[str, dict[str, bytes]] = {}

    @dg.asset(partitions_def=PARTS)
    def cache_image(context):
        out = tmp_path / f"out-{context.run.run_id}"
        return _write_tree(out, state)

    @dg.asset(partitions_def=PARTS)
    def jobset_launcher(context, cache_image: OciImageRef):
        captured_ref[context.partition_key] = cache_image

    @dg.asset(
        partitions_def=PARTS,
        ins={"cache_image": dg.AssetIn("cache_image", metadata={"oci_load_mode": "extract"})},
    )
    def verifier(context, cache_image: pathlib.Path):
        extracted_files[context.partition_key] = {
            p.relative_to(cache_image).as_posix(): p.read_bytes()
            for p in sorted(cache_image.rglob("*"))
            if p.is_file()
        }

    with dg.DagsterInstance.ephemeral() as instance:
        # Run 1: initial push -> 4 per-file layers + 1 config uploaded via Bearer auth
        res1 = dg.materialize(
            [cache_image, jobset_launcher, verifier],
            partition_key="p1",
            instance=instance,
            resources={"io_manager": io_mgr},
        )
        assert res1.success
        [mat1] = res1.asset_materializations_for_node("cache_image")
        assert mat1.metadata["layers"].value == 6
        assert mat1.metadata["uploaded_layers"].value == 6
        assert mat1.metadata["reused_layers"].value == 0

        ref1 = captured_ref["p1"]
        assert ref1.reference.startswith(f"{srv.host}/spellsource/datasets/cache-image@sha256:")
        assert extracted_files["p1"]["shard_0.bin"] == state["shard_0.bin"]
        assert extracted_files["p1"]["stale.txt"] == b"to-be-deleted"

        # Verify Kubernetes 1.35+ containerd ImageVolume injection into a JobSet!
        jobset = {
            "apiVersion": "jobset.x-k8s.io/v1alpha2",
            "kind": "JobSet",
            "metadata": {"name": "trainer-p1", "namespace": "spellsource"},
            "spec": {
                "replicatedJobs": [
                    {
                        "name": "worker",
                        "template": {
                            "spec": {
                                "template": {
                                    "spec": {
                                        "initContainers": [{"name": "sync-s3", "image": "aws-cli"}],
                                        "containers": [{"name": "trainer", "image": "dpipe:latest"}],
                                    }
                                }
                            }
                        },
                    }
                ]
            },
        }
        mounted_js = ref1.mount_into_workload(
            jobset,
            volume_name="dataset-oci",
            mount_path="/data/spellsource-datasets/rendered/p1",
            image_pull_secret="harbor",
            remove_init_container="sync-s3",
            annotation_key="appmana.com/dataset-oci-image",
        )
        pod = mounted_js["spec"]["replicatedJobs"][0]["template"]["spec"]["template"]["spec"]
        assert "initContainers" not in pod
        assert pod["volumes"] == [
            {
                "name": "dataset-oci",
                "image": {"reference": ref1.reference, "pullPolicy": "IfNotPresent"},
            }
        ]
        assert pod["imagePullSecrets"] == [{"name": "harbor"}]
        assert pod["containers"][0]["volumeMounts"] == [
            {"name": "dataset-oci", "mountPath": "/data/spellsource-datasets/rendered/p1", "readOnly": True}
        ]

        # Run 2: edit captions.jsonl and delete stale.txt, leaving both large .bin shards untouched!
        # Delta layering reuses all 4 base layers via HEAD (0 bytes re-uploaded!) and pushes ONLY 1 tiny delta
        # layer carrying the updated captions.jsonl + `.wh.stale.txt` whiteout!
        srv.put_blob_digests.clear()
        srv.head_hits.clear()
        state["captions.jsonl"] = '{"name":"s0","text":"v2-revised"}\n{"name":"s1","text":"v1"}\n'
        del state["stale.txt"]

        res2 = dg.materialize(
            [cache_image, jobset_launcher, verifier],
            partition_key="p1",
            instance=instance,
            resources={"io_manager": io_mgr},
        )
        assert res2.success
        [mat2] = res2.asset_materializations_for_node("cache_image")
        assert mat2.metadata["layers"].value == 7  # 6 reused base layers + 1 delta layer
        assert mat2.metadata["reused_layers"].value == 6
        assert mat2.metadata["uploaded_layers"].value == 1
        assert len(srv.head_hits) >= 6

        # Extracting the merged OCI layers applies the delta + `.wh.stale.txt` whiteout cleanly!
        assert "stale.txt" not in extracted_files["p1"]
        assert extracted_files["p1"]["shard_0.bin"] == state["shard_0.bin"]
        assert extracted_files["p1"]["shard_3.bin"] == state["shard_3.bin"]
        assert extracted_files["p1"]["captions.jsonl"] == state["captions.jsonl"].encode("utf-8")


def test_oci_sharded_modality_buckets_isolate_caption_edits_from_png_layers(tmp_path, oci_registry):
    srv, docker_cfg = oci_registry
    io_mgr = OciImageIOManager(
        registry=f"http://{srv.host}",
        repository_prefix="spellsource/datasets",
        strategy="sharded",
        max_layers=8,
        default_load_mode="extract",
        docker_config_path=str(docker_cfg),
    )

    files = {f"train/images/s{i:02d}.png": f"PNG_{i}".encode() for i in range(20)}
    files.update({f"train/images/s{i:02d}.txt": f"caption {i}" for i in range(20)})
    files.update({f"train/control/s{i:02d}.png": f"CTRL_{i}".encode() for i in range(20)})

    with dg.DagsterInstance.ephemeral() as instance:
        @dg.asset(partitions_def=PARTS)
        def training_set(context):
            return _write_tree(tmp_path / f"ts-{context.run.run_id}", files)

        @dg.asset(
            partitions_def=PARTS,
            ins={"training_set": dg.AssetIn("training_set", metadata={"include_files": ["train/images/s00.txt"]})},
        )
        def selective_reader(training_set: pathlib.Path):
            assert (training_set / "train/images/s00.txt").is_file()
            assert not (training_set / "train/images/s00.png").exists()

        res1 = dg.materialize(
            [training_set, selective_reader],
            partition_key="p1",
            instance=instance,
            resources={"io_manager": io_mgr},
        )
        assert res1.success
        [mat1] = res1.asset_materializations_for_node("training_set")
        initial_layers = mat1.metadata["layers"].value
        assert initial_layers <= 8

        # Edit 1 caption (.txt) under `sharded` strategy: ALL PNG & control layer buckets stay 100% unchanged
        # and are skipped via HEAD! Only the 1 text shard layer is uploaded!
        files["train/images/s00.txt"] = "caption 00 updated"
        res2 = dg.materialize(
            [training_set, selective_reader],
            partition_key="p1",
            instance=instance,
            resources={"io_manager": io_mgr},
        )
        assert res2.success
        [mat2] = res2.asset_materializations_for_node("training_set")
        assert mat2.metadata["uploaded_layers"].value == 1
        assert mat2.metadata["reused_layers"].value == initial_layers - 1


def test_oci_skips_gzip_for_incompressible_and_large_files(tmp_path, monkeypatch):
    from appmana_dagster_common import oci_image

    monkeypatch.setattr(oci_image, "DEFAULT_GZIP_MAX_BYTES", 1024)
    src = _write_tree(
        tmp_path / "src",
        {
            "model.safetensors": b"\x00\x01\x02\x03" * 64,
            "latents.bin": b"\xff\xfe" * 64,
            "sprite.png": b"\x89PNG\r\n\x1a\n" + b"x" * 64,
            "small.json": '{"ok": true}\n',
            "huge.jsonl": '{"a": 1}\n' * 300,
        },
    )
    layers, _ = oci_image.plan_directory_layers(src, tmp_path / "scratch", strategy="per_file", max_layers=16)
    by_title = {(layer.annotations or {})["org.opencontainers.image.title"]: layer for layer in layers}

    for binary_name in ("model.safetensors", "latents.bin", "sprite.png", "huge.jsonl"):
        layer = by_title[binary_name]
        assert layer.media_type == oci_image.OCI_LAYER_TAR_MEDIA_TYPE
        assert layer.digest == layer.diff_id

    small = by_title["small.json"]
    assert small.media_type == oci_image.OCI_LAYER_GZIP_MEDIA_TYPE
    assert small.digest != small.diff_id

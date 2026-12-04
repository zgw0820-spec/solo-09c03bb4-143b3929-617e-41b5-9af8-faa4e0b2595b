#!/usr/bin/env python3
"""Fast, dependency-light logic + wiring tests (run with the project venv).

    python tests/test_unit.py

Covers:
* deterministic OCI layer construction and digest identity;
* seed fixtures sharing one base layer blob between demo-app:v1 and :v2;
* CacheStore byte accounting (committed + staging share quota), LRU eviction
  with pod pins and shared-layer reference counting, and the
  insufficient-space path;
* Pod reserve_bytes: default 0 for omitted requests and legacy records,
  persistence across Pod stop/start and a fresh PodManager (restart),
  quota gate with the pull's unwritten-plan hold, atomic rollback when
  pods.json write fails, and release on DELETE;
* the full PullManager against the embedded registry via httpx ASGI transport:
  successful pulls with layer reuse, mid-stream fault -> failed job +
  rollback (new layers/staging removed), pod guard, INSUFFICIENT_SPACE,
  a pull failing because Pod reservations already hold capacity (with
  cleanup), and a reserved Pod created mid-slow-pull that fits while the
  pull still completes.
"""

from __future__ import annotations

import asyncio
import json
import shutil
import sys
import tempfile
import unittest
from pathlib import Path

REPO_ROOT = Path(__file__).resolve().parent.parent
sys.path.insert(0, str(REPO_ROOT))

import httpx
from fastapi import FastAPI

from app.config import Settings
from app.errors import (
    ImageNotAvailable,
    InsufficientSpaceError,
    PodRecordWriteError,
    PullInProgress,
)
from app.oci import build_layer, sha256_digest
from app.pods import PodManager
from app.puller import PullManager
from app.registry import RegistrySource, make_registry_router
from app.seed import ensure_seed
from app.store import CacheStore, ImageRecord, LayerInfo

MIB = 1024 * 1024


def make_settings(data_dir: Path, quota: int) -> Settings:
    return Settings(
        data_dir=data_dir,
        quota_bytes=quota,
        host="127.0.0.1",
        port=0,
        registry_base_url="http://registry",
        enable_reset=True,
        seed_on_startup=False,
    )


async def wait_job(manager: PullManager, job_id: str, timeout: float = 40.0):
    loop = asyncio.get_running_loop()
    deadline = loop.time() + timeout
    while True:
        job = manager.get_job(job_id)
        if job is not None and job.status != "pulling":
            return job
        if loop.time() > deadline:
            raise AssertionError(f"job {job_id} did not finish within {timeout}s")
        await asyncio.sleep(0.02)


class OciLayerTests(unittest.TestCase):
    def test_layer_digest_matches_blob_and_tar_diff_id(self):
        payload = b"hello layer" * 100
        layer = build_layer([("app/file.txt", payload)])
        self.assertEqual(layer.digest, sha256_digest(layer.data))
        self.assertEqual(layer.size, len(layer.data))
        # Compressed blob must differ from the raw payload and be gzip.
        self.assertTrue(layer.data[:2] == b"\x1f\x8b")
        self.assertNotEqual(layer.digest, layer.diff_id)
        # Deterministic build for identical input.
        again = build_layer([("app/file.txt", payload)])
        self.assertEqual(again.digest, layer.digest)


class SeedSharingTests(unittest.TestCase):
    def test_v1_and_v2_share_base_blob(self):
        tmp = Path(tempfile.mkdtemp(prefix="edge-seed-"))
        try:
            root = tmp / "registry"
            index = ensure_seed(root)
            by_ref = {img["reference"]: img for img in index["images"]}
            v1 = by_ref["demo-app:v1"]["layers"]
            v2 = by_ref["demo-app:v2"]["layers"]
            self.assertEqual(len(v1), 2)
            self.assertEqual(len(v2), 2)
            self.assertEqual(v1[0]["digest"], v2[0]["digest"], "base layer shared")
            self.assertNotEqual(v1[1]["digest"], v2[1]["digest"])
            base_blob = root / "blobs" / "sha256" / v1[0]["digest"].split(":")[1]
            self.assertTrue(base_blob.is_file())
            # All unique layer blobs (8 specs, base shared) + one config per
            # image (6 distinct configs) are present exactly once.
            layer_digests = {
                layer["digest"]
                for image in index["images"]
                for layer in image["layers"]
            }
            config_digests = {image["config_digest"] for image in index["images"]}
            blob_count = len(list((root / "blobs" / "sha256").glob("*")))
            self.assertEqual(blob_count, len(layer_digests) + len(config_digests))
            self.assertEqual(len(layer_digests), 8)
        finally:
            shutil.rmtree(tmp, ignore_errors=True)


class EvictionLogicTests(unittest.TestCase):
    def _make_layer_file(self, store: CacheStore, content: bytes) -> LayerInfo:
        digest = sha256_digest(content)
        path = store.layer_path(digest)
        path.parent.mkdir(parents=True, exist_ok=True)
        path.write_bytes(content)
        return LayerInfo(digest=digest, size=len(content))

    def _record(self, store: CacheStore, key: str, layers: list[LayerInfo],
                last_used: float) -> ImageRecord:
        repo, tag = key.split(":")
        rec = ImageRecord(
            key=key, repo=repo, tag=tag, reference=key,
            manifest_digest="sha256:" + "0" * 64,
            config_digest="sha256:" + "1" * 64, config_size=10,
            layers=layers, size_bytes=sum(l.size for l in layers),
            pulled_at=last_used - 100, last_used_at=last_used,
        )
        store.save_image(rec)
        return rec

    def test_eviction_keeps_pinned_and_shared_layers(self):
        tmp = Path(tempfile.mkdtemp(prefix="edge-store-"))
        try:
            store = CacheStore(tmp / "cache", quota_bytes=1500)
            shared = self._make_layer_file(store, b"S" * 300)
            pinned_only = self._make_layer_file(store, b"P" * 100)
            old_only = self._make_layer_file(store, b"O" * 200)
            new_only = self._make_layer_file(store, b"N" * 500)
            target = LayerInfo(digest=sha256_digest(b"T" * 800), size=800)

            self._record(store, "web:v1", [shared, pinned_only], last_used=1000.0)
            self._record(store, "old:v1", [shared, old_only], last_used=1.0)
            self._record(store, "new:v1", [new_only], last_used=2.0)

            # Staging bytes count toward the same budget.
            staging_file = store.staging_job_dir("job-y") / "chunk.part"
            staging_file.write_bytes(b"Q" * 100)

            actions = store.prepare_space([target], pinned_keys={"web:v1"})
            refs = [a.reference for a in actions]
            self.assertEqual(refs, ["old:v1", "new:v1"])

            # Pinned image and its layers survive; shared base survives because
            # web:v1 still references it.
            self.assertIsNotNone(store.get_image("web:v1"))
            self.assertTrue(store.layer_path(shared.digest).exists())
            self.assertTrue(store.layer_path(pinned_only.digest).exists())
            # Victim-exclusive layers removed.
            self.assertFalse(store.layer_path(old_only.digest).exists())
            self.assertFalse(store.layer_path(new_only.digest).exists())
            self.assertIsNone(store.get_image("old:v1"))
            self.assertIsNone(store.get_image("new:v1"))
            # The incoming pull's required digest set is protected (not present
            # yet, but no eviction may touch a matching blob).
            for action in actions:
                self.assertNotIn(target.digest, action.removed_layers)
            # After eviction the projected fit is within quota.
            self.assertLessEqual(store.used_bytes() + target.size, store.quota_bytes)
        finally:
            shutil.rmtree(tmp, ignore_errors=True)

    def test_insufficient_space_raises_after_evicting_all_idle(self):
        tmp = Path(tempfile.mkdtemp(prefix="edge-store2-"))
        try:
            store = CacheStore(tmp / "cache", quota_bytes=100)
            tiny = self._make_layer_file(store, b"T" * 50)
            self._record(store, "idle:v1", [tiny], last_used=1.0)
            big = LayerInfo(digest=sha256_digest(b"B" * 200), size=200)

            with self.assertRaises(InsufficientSpaceError) as ctx:
                store.prepare_space([big], pinned_keys=set())
            err = ctx.exception
            self.assertEqual(err.code, "INSUFFICIENT_SPACE")
            self.assertGreater(err.shortfall, 0)
            self.assertEqual([e["reference"] for e in err.evicted], ["idle:v1"])
            # Evicted idle image is gone and not restored.
            self.assertIsNone(store.get_image("idle:v1"))
            self.assertFalse(store.layer_path(tiny.digest).exists())
        finally:
            shutil.rmtree(tmp, ignore_errors=True)

    def test_reset_wipes_store(self):
        tmp = Path(tempfile.mkdtemp(prefix="edge-store3-"))
        try:
            store = CacheStore(tmp / "cache", quota_bytes=1000)
            layer = self._make_layer_file(store, b"x" * 10)
            self._record(store, "a:v1", [layer], last_used=1.0)
            store.reset()
            self.assertEqual(store.list_images(), [])
            self.assertEqual(store.committed_bytes(), 0)
            self.assertEqual(store.used_bytes(), 0)
        finally:
            shutil.rmtree(tmp, ignore_errors=True)


class ReservationLogicTests(unittest.TestCase):
    """Pod reserve_bytes: defaults, persistence, quota gate, write rollback."""

    def _store_with_image(self, quota: int, *, layer_bytes: int = 100) -> tuple[CacheStore, LayerInfo]:
        tmp = Path(tempfile.mkdtemp(prefix="edge-reserve-"))
        self.addCleanup(shutil.rmtree, tmp, True)
        store = CacheStore(tmp / "cache", quota_bytes=quota)
        content = b"R" * layer_bytes
        digest = sha256_digest(content)
        path = store.layer_path(digest)
        path.parent.mkdir(parents=True, exist_ok=True)
        path.write_bytes(content)
        layer = LayerInfo(digest=digest, size=len(content))
        rec = ImageRecord(
            key="demo-app:v1", repo="demo-app", tag="v1", reference="demo-app:v1",
            manifest_digest="sha256:" + "0" * 64,
            config_digest="sha256:" + "1" * 64, config_size=10,
            layers=[layer], size_bytes=layer.size,
            pulled_at=1.0, last_used_at=2.0,
        )
        store.save_image(rec)
        return store, layer

    def test_reserve_defaults_zero_and_persists_across_reload_and_stop_start(self):
        store, _ = self._store_with_image(quota=64 * MIB)
        pods = PodManager(store)
        pod = pods.create("demo-app:v1", name="batch-1", reserve_bytes=5000)
        self.assertEqual(pod.reserve_bytes, 5000)
        # Response dict carries the canonical field and the compatibility alias.
        self.assertEqual(pod.to_dict()["reserve_bytes"], 5000)
        self.assertEqual(pod.to_dict()["reserved_bytes"], 5000)
        raw = json.loads((store.root / "pods.json").read_text())
        self.assertEqual(raw["pods"][0]["reserve_bytes"], 5000)

        # Simulate service restart: a fresh manager over the same data dir.
        reloaded = PodManager(store)
        self.assertEqual(reloaded.get("batch-1").reserve_bytes, 5000)
        self.assertEqual(reloaded.pod_reserved_bytes(), 5000)

        # Stop/start must retain the reservation.
        reloaded.stop("batch-1")
        self.assertEqual(reloaded.get("batch-1").state, "stopped")
        self.assertEqual(reloaded.get("batch-1").reserve_bytes, 5000)
        reloaded.start("batch-1")
        self.assertEqual(reloaded.get("batch-1").state, "running")
        self.assertEqual(reloaded.get("batch-1").reserve_bytes, 5000)
        self.assertEqual(PodManager(store).pod_reserved_bytes(), 5000)

        # Only deletion releases it.
        reloaded.delete("batch-1")
        self.assertEqual(reloaded.pod_reserved_bytes(), 0)
        raw_after = json.loads((store.root / "pods.json").read_text())
        self.assertEqual(raw_after["pods"], [])

    def test_legacy_pods_records_without_reserve_count_as_zero(self):
        store, _ = self._store_with_image(quota=64 * MIB)
        # Old-format record: no reserve_bytes key at all.
        store.root.joinpath("pods.json").write_text(
            json.dumps(
                {
                    "pods": [
                        {
                            "id": "legacy",
                            "name": "legacy",
                            "image": "demo-app:v1",
                            "state": "running",
                            "created_at": 1.0,
                            "updated_at": 1.0,
                        }
                    ]
                }
            )
        )
        pods = PodManager(store)
        self.assertEqual(pods.get("legacy").reserve_bytes, 0)
        self.assertEqual(pods.pod_reserved_bytes(), 0)

        # A record using the reserved_bytes alias is understood too.
        store.root.joinpath("pods.json").write_text(
            json.dumps(
                {
                    "pods": [
                        {
                            "id": "alias-old",
                            "name": "alias-old",
                            "image": "demo-app:v1",
                            "state": "stopped",
                            "created_at": 1.0,
                            "updated_at": 1.0,
                            "reserved_bytes": 4096,
                        }
                    ]
                }
            )
        )
        reloaded = PodManager(store)
        self.assertEqual(reloaded.get("alias-old").reserve_bytes, 4096)
        self.assertEqual(reloaded.pod_reserved_bytes(), 4096)

    def test_reservation_over_quota_fails_and_leaves_no_pod_or_hold(self):
        # 100 bytes of committed layer + 1000 quota.
        store, _ = self._store_with_image(quota=1000, layer_bytes=100)
        pods = PodManager(store)

        with self.assertRaises(InsufficientSpaceError) as ctx:
            pods.create("demo-app:v1", name="too-big", reserve_bytes=9999)
        err = ctx.exception
        self.assertEqual(err.code, "INSUFFICIENT_SPACE")
        self.assertEqual(err.status_code, 507)
        self.assertGreater(err.shortfall, 0)
        self.assertEqual(err.extra["requested_bytes"], 9999)
        # No new pod, no reservation occupied.
        self.assertNotIn("too-big", pods.pods)
        self.assertEqual(pods.list(), [])
        self.assertEqual(pods.pod_reserved_bytes(), 0)

        # A fitting reservation succeeds (100 disk + 800 hold = 900 <= 1000).
        pod = pods.create("demo-app:v1", name="fits", reserve_bytes=800)
        self.assertEqual(pod.reserve_bytes, 800)
        self.assertEqual(pods.pod_reserved_bytes(), 800)

        # A second hold that would cross the budget is rejected and does not
        # disturb the first pod's reservation.
        with self.assertRaises(InsufficientSpaceError):
            pods.create("demo-app:v1", name="second", reserve_bytes=200)
        self.assertNotIn("second", pods.pods)
        self.assertEqual(pods.pod_reserved_bytes(), 800)
        self.assertEqual([p.id for p in pods.list()], ["fits"])

    def test_pod_create_counts_active_pull_unwritten_reservation(self):
        store, _ = self._store_with_image(quota=1000, layer_bytes=100)
        # The pull ledger reports 500 bytes of planned-but-unwritten download.
        pods = PodManager(store, reservation_provider=lambda: 500)

        # 100 disk + 500 pull hold + 400 new reservation = 1000 exactly -> ok.
        pod = pods.create("demo-app:v1", name="with-pull", reserve_bytes=400)
        self.assertEqual(pod.reserve_bytes, 400)

        # One more byte crosses the unified budget (existing 400 hold counts).
        with self.assertRaises(InsufficientSpaceError) as ctx:
            pods.create("demo-app:v1", name="overflow", reserve_bytes=401)
        self.assertEqual(ctx.exception.code, "INSUFFICIENT_SPACE")
        self.assertNotIn("overflow", pods.pods)

        # Release the first Pod hold and drop the pull provider: now only the
        # 100 bytes of committed layers occupy the budget.
        pods.delete("with-pull")
        pods.set_reservation_provider(lambda: 0)
        pod2 = pods.create("demo-app:v1", name="no-pull", reserve_bytes=900)
        self.assertEqual(pod2.reserve_bytes, 900)
        self.assertEqual(pods.pod_reserved_bytes(), 900)

    def test_persist_failure_rolls_back_in_memory_pod(self):
        store, _ = self._store_with_image(quota=64 * MIB)
        pods = PodManager(store)

        def boom():
            raise OSError("simulated ENOSPC while writing pods.json")

        pods._persist = boom  # type: ignore[method-assign]
        with self.assertRaises(PodRecordWriteError) as ctx:
            pods.create("demo-app:v1", name="write-fail", reserve_bytes=10)
        self.assertEqual(ctx.exception.code, "POD_RECORD_WRITE_FAILED")
        self.assertEqual(ctx.exception.status_code, 500)
        # Rolled back: no pod and no reservation in the manager.
        self.assertNotIn("write-fail", pods.pods)
        self.assertEqual(pods.pod_reserved_bytes(), 0)

        # Once persistence works again the same create succeeds.
        del pods._persist  # restore the bound method
        pod = pods.create("demo-app:v1", name="write-ok", reserve_bytes=10)
        self.assertEqual(pod.id, "write-ok")
        self.assertEqual(pods.pod_reserved_bytes(), 10)

    def test_quota_snapshot_math(self):
        store, _layer = self._store_with_image(quota=1000, layer_bytes=100)
        staging = store.staging_job_dir("job-x") / "part.bin"
        staging.write_bytes(b"S" * 50)
        snap = store.quota_snapshot(pod_reserved_bytes=200, pull_reserved_bytes=300)
        self.assertEqual(snap.committed_bytes, 100)
        self.assertEqual(snap.staging_bytes, 50)
        self.assertEqual(snap.disk_used_bytes, 150)
        self.assertEqual(snap.reservation_bytes, 500)
        self.assertEqual(snap.accounted_bytes, 650)
        self.assertEqual(snap.allocatable_bytes, 350)
        self.assertEqual(snap.free_disk_bytes, 850)
        # check_reservation_fits accepts exactly the allocatable remainder.
        store.check_reservation_fits(
            350, pod_reserved_bytes=200, pull_reserved_bytes=300
        )
        with self.assertRaises(InsufficientSpaceError):
            store.check_reservation_fits(
                351, pod_reserved_bytes=200, pull_reserved_bytes=300
            )


class PullFlowTests(unittest.TestCase):
    def setUp(self):
        self.tmp = Path(tempfile.mkdtemp(prefix="edge-pull-"))
        self.data = self.tmp / "data"
        self.registry_root = self.data / "registry"
        ensure_seed(self.registry_root)
        self.reg_app = FastAPI()
        self.reg_app.include_router(
            make_registry_router(RegistrySource(self.registry_root))
        )

    def tearDown(self):
        shutil.rmtree(self.tmp, ignore_errors=True)

    def _manager(self, quota: int = 64 * MIB) -> tuple[PullManager, CacheStore, PodManager, httpx.AsyncClient]:
        settings = make_settings(self.data, quota)
        store = CacheStore(self.data / "cache", quota)
        pods = PodManager(store)
        manager = PullManager(settings, store, pods)
        client = httpx.AsyncClient(
            base_url="http://registry",
            transport=httpx.ASGITransport(app=self.reg_app),
            timeout=30.0,
        )
        manager.client = client
        return manager, store, pods, client

    def test_pull_reuse_fault_rollback_and_pod_guard(self):
        async def scenario():
            manager, store, pods, client = self._manager()
            try:
                job1 = manager.create_job(image="demo-app:v1")
                j1 = await wait_job(manager, job1.id)
                self.assertEqual(j1.status, "succeeded", j1.error)
                self.assertEqual(j1.reused_layers, [])
                self.assertIsNotNone(store.get_image("demo-app:v1"))

                job2 = manager.create_job(image="demo-app:v2")
                j2 = await wait_job(manager, job2.id)
                self.assertEqual(j2.status, "succeeded", j2.error)
                index = json.loads((self.registry_root / "seed-index.json").read_text())
                v1_layers = {l["digest"] for l in index["images"][0]["layers"]}
                v2_layers = {l["digest"] for l in index["images"][1]["layers"]}
                shared = sorted(v1_layers & v2_layers)
                self.assertEqual(len(shared), 1)
                self.assertEqual(j2.reused_layers, shared)

                # Exactly three distinct layer blobs for v1+v2 (base shared).
                blob_files = list((store.blobs_dir).glob("*"))
                self.assertEqual(len(blob_files), 3)
                distinct_size = sum(p.stat().st_size for p in blob_files)
                self.assertEqual(store.committed_bytes(), distinct_size)

                # Pod can start from the complete cached image.
                pod = pods.create(image="demo-app:v1", name="unit-web")
                self.assertEqual(pod.state, "running")
                pods.stop(pod.id)
                self.assertEqual(pods.get(pod.id).state, "stopped")

                # Concurrent pull slot is exclusive.
                slow = manager.create_job(
                    image="demo-slow:v1", throttle_bps=1024 * 1024
                )
                try:
                    with self.assertRaises(PullInProgress) as ctx:
                        manager.create_job(image="demo-app:v1")
                    self.assertEqual(ctx.exception.active_job_id, slow.id)
                finally:
                    jslow = await wait_job(manager, slow.id, timeout=30)
                    self.assertEqual(jslow.status, "succeeded", jslow.error)
                self.assertIsNone(manager.active_job_id)

                # Faulty transfer fails and rolls back all new bytes.
                before_used = store.used_bytes()
                bad = manager.create_job(
                    image="demo-broken:v1",
                    fault="abort-midstream",
                    fault_after_bytes=16384,
                )
                jbad = await wait_job(manager, bad.id, timeout=30)
                self.assertEqual(jbad.status, "failed")
                self.assertIn(
                    jbad.error["code"],
                    {"DOWNLOAD_INTERRUPTED", "DIGEST_MISMATCH", "SOURCE_ERROR"},
                    jbad.error,
                )
                # Broken image never becomes available; pod start is rejected.
                self.assertIsNone(store.get_image("demo-broken:v1"))
                with self.assertRaises(ImageNotAvailable):
                    pods.create(image="demo-broken:v1")
                # Staging is empty and no broken layer blob remains.
                self.assertEqual(list(store.staging_dir.rglob("*.part")), [])
                broken_digest = next(
                    l["digest"]
                    for img in json.loads(
                        (self.registry_root / "seed-index.json").read_text()
                    )["images"]
                    if img["reference"] == "demo-broken:v1"
                    for l in img["layers"]
                )
                self.assertFalse(store.layer_path(broken_digest).exists())
                # Reused/cached layers untouched; accounting returned to prior.
                self.assertEqual(store.used_bytes(), before_used)

                # A clean retry of the same image succeeds.
                retry = manager.create_job(image="demo-broken:v1")
                jretry = await wait_job(manager, retry.id, timeout=40)
                self.assertEqual(jretry.status, "succeeded", jretry.error)
                self.assertIsNotNone(store.get_image("demo-broken:v1"))
            finally:
                await client.aclose()

        asyncio.run(scenario())

    def test_insufficient_space_job_fails_with_code(self):
        async def scenario():
            # 1-byte quota: even evicting nothing (empty cache) cannot fit.
            manager, store, _pods, client = self._manager(quota=1)
            try:
                job = manager.create_job(image="demo-big:v1")
                j = await wait_job(manager, job.id, timeout=30)
                self.assertEqual(j.status, "failed")
                self.assertEqual(j.error["code"], "INSUFFICIENT_SPACE", j.error)
                self.assertEqual(j.evictions, [])
                self.assertEqual(list(store.blobs_dir.glob("*")), [])
                self.assertEqual(list(store.staging_dir.rglob("*.part")), [])
            finally:
                await client.aclose()

        asyncio.run(scenario())

    def test_eviction_during_pull_frees_idle_image_but_keeps_pinned(self):
        async def scenario():
            # Quota tight enough that pulling demo-big forces eviction.
            manager, store, pods, client = self._manager(quota=4 * MIB)
            try:
                j1 = await wait_job(manager, manager.create_job(image="demo-app:v1").id)
                self.assertEqual(j1.status, "succeeded", j1.error)
                pods.create(image="demo-app:v1", name="keeper")
                j2 = await wait_job(manager, manager.create_job(image="demo-app:v2").id)
                self.assertEqual(j2.status, "succeeded", j2.error)
                j3 = await wait_job(manager, manager.create_job(image="demo-extra:v1").id)
                self.assertEqual(j3.status, "succeeded", j3.error)

                big = manager.create_job(image="demo-big:v1")
                jb = await wait_job(manager, big.id, timeout=40)
                self.assertEqual(jb.status, "succeeded", jb.error)
                self.assertEqual(
                    [e["reference"] for e in jb.evictions], ["demo-app:v2"]
                )
                # v1 (pod-pinned) and demo-extra survive; v2 idle is gone.
                self.assertIsNotNone(store.get_image("demo-app:v1"))
                self.assertIsNotNone(store.get_image("demo-extra:v1"))
                self.assertIsNotNone(store.get_image("demo-big:v1"))
                self.assertIsNone(store.get_image("demo-app:v2"))
                # Shared base layer still on disk and referenced by v1 only.
                index = json.loads((self.registry_root / "seed-index.json").read_text())
                base = index["images"][0]["layers"][0]["digest"]
                self.assertTrue(store.layer_path(base).exists())
                self.assertEqual(store.layer_referenced_by(base), ["demo-app:v1"])
                self.assertLessEqual(store.used_bytes(), 4 * MIB)
                # The keeper pod is still there and its image still starts.
                self.assertEqual(pods.get("keeper").state, "running")
                with self.assertRaises(ImageNotAvailable):
                    pods.create(image="demo-app:v2")
            finally:
                await client.aclose()

        asyncio.run(scenario())

    def test_pull_cannot_spend_pod_reserved_capacity_and_still_rolls_back(self):
        async def scenario():
            # Quota between "v1 layers + pod hold" and "+ slow layer": the pull
            # must fail even though it could otherwise evict... v1 is pinned by
            # the reserving pod, so there is no evictable image at all.
            manager, store, pods, client = self._manager(quota=1_500_000)
            try:
                j1 = await wait_job(
                    manager, manager.create_job(image="demo-app:v1").id
                )
                self.assertEqual(j1.status, "succeeded", j1.error)
                v1_disk = store.committed_bytes()

                pod = pods.create(
                    image="demo-app:v1", name="reserver", reserve_bytes=100_000
                )
                self.assertEqual(pod.reserve_bytes, 100_000)
                self.assertEqual(pods.pod_reserved_bytes(), 100_000)

                slow = manager.create_job(image="demo-slow:v1")
                js = await wait_job(manager, slow.id, timeout=40)
                self.assertEqual(js.status, "failed")
                self.assertEqual(
                    js.error["code"], "INSUFFICIENT_SPACE", js.error
                )
                self.assertEqual(js.error.get("pod_reserved_bytes"), 100_000)
                # v1 is pod-pinned -> no image could be evicted.
                self.assertEqual(js.evictions, [])
                # Original failure cleanup rules still apply.
                self.assertEqual(
                    list(store.staging_dir.rglob("*.part")), []
                )
                slow_digest = next(
                    l["digest"]
                    for img in json.loads(
                        (self.registry_root / "seed-index.json").read_text()
                    )["images"]
                    if img["reference"] == "demo-slow:v1"
                    for l in img["layers"]
                )
                self.assertFalse(store.layer_path(slow_digest).exists())
                self.assertEqual(store.committed_bytes(), v1_disk)
                # The Pod and its reservation survived the failed pull.
                self.assertEqual(pods.get("reserver").reserve_bytes, 100_000)
                snap = store.quota_snapshot(
                    pod_reserved_bytes=pods.pod_reserved_bytes(),
                    pull_reserved_bytes=manager.pull_pending_reserved_bytes(),
                )
                self.assertEqual(snap.pull_reserved_bytes, 0)
                self.assertLessEqual(snap.accounted_bytes, 1_500_000)

                # Deleting the Pod releases the durable hold.
                pods.delete("reserver")
                self.assertEqual(pods.pod_reserved_bytes(), 0)
            finally:
                await client.aclose()

        asyncio.run(scenario())

    def test_reserved_pod_during_slow_pull_fits_and_pull_completes(self):
        async def scenario():
            manager, store, pods, client = self._manager(quota=4 * MIB)
            # Production wiring: Pod checks see the pull's early hold.
            pods.set_reservation_provider(
                manager.pull_pending_reserved_bytes
            )
            try:
                j1 = await wait_job(
                    manager, manager.create_job(image="demo-app:v1").id
                )
                self.assertEqual(j1.status, "succeeded", j1.error)

                slow = manager.create_job(
                    image="demo-slow:v1", throttle_bps=262144
                )
                # Wait for planning to register the pull's unwritten plan.
                loop = asyncio.get_running_loop()
                deadline = loop.time() + 10.0
                while manager.pull_pending_reserved_bytes() == 0:
                    if loop.time() > deadline:
                        raise AssertionError(
                            "pull reservation never became visible"
                        )
                    await asyncio.sleep(0.02)
                self.assertGreater(manager.pull_pending_reserved_bytes(), 0)

                # A reserved Pod on the cached image is created immediately;
                # it does not wait for the download and triggers no eviction.
                pod = pods.create(
                    image="demo-app:v1",
                    name="batch-reserve",
                    reserve_bytes=512 * 1024,
                )
                self.assertEqual(pod.reserve_bytes, 512 * 1024)
                snap = store.quota_snapshot(
                    pod_reserved_bytes=pods.pod_reserved_bytes(),
                    pull_reserved_bytes=manager.pull_pending_reserved_bytes(),
                )
                self.assertLessEqual(snap.accounted_bytes, store.quota_bytes)

                # An oversized hold during the same pull is rejected atomically.
                with self.assertRaises(InsufficientSpaceError):
                    pods.create(
                        image="demo-app:v1",
                        name="over-reserve",
                        reserve_bytes=4 * MIB,
                    )
                self.assertNotIn("over-reserve", pods.pods)
                self.assertEqual(pods.pod_reserved_bytes(), 512 * 1024)

                js = await wait_job(manager, slow.id, timeout=40)
                self.assertEqual(js.status, "succeeded", js.error)
                # Pull hold released with the terminal job; Pod hold remains.
                self.assertEqual(manager.pull_pending_reserved_bytes(), 0)
                self.assertEqual(pods.pod_reserved_bytes(), 512 * 1024)
                final_snap = store.quota_snapshot(
                    pod_reserved_bytes=pods.pod_reserved_bytes(),
                    pull_reserved_bytes=manager.pull_pending_reserved_bytes(),
                )
                self.assertLessEqual(final_snap.accounted_bytes, 4 * MIB)
                self.assertLessEqual(store.used_bytes(), 4 * MIB)

                pods.delete("batch-reserve")
                self.assertEqual(pods.pod_reserved_bytes(), 0)
            finally:
                await client.aclose()

        asyncio.run(scenario())


if __name__ == "__main__":
    unittest.main(verbosity=2)

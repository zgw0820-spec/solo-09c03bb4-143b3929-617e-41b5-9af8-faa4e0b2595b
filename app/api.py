"""HTTP API for the single-node edge image cache.

Routes (all under ``/api/v1`` except the embedded registry at ``/v2``):

* ``GET  /health``
* ``GET  /api/v1/source``             built-in local registry description
* ``GET  /api/v1/images``              currently available (complete) images
* ``GET  /api/v1/images/{reference}``  one image detail
* ``POST /api/v1/images/pull``         start a pull job (202 + job id)
* ``GET  /api/v1/pulls`` / ``/pulls/{id}``  pull jobs and progress
* ``GET  /api/v1/usage``               quota / occupancy accounting
* ``GET  /api/v1/layers``              layer files with reference counts
* ``POST /api/v1/pods`` / ``GET ...`` / ``/{id}`` / stop / start / DELETE
* ``POST /api/v1/admin/reset``        demo/test cache reset
"""

from __future__ import annotations

from typing import Any, Literal

from fastapi import APIRouter, Request
from pydantic import BaseModel, Field

from .config import Settings
from .errors import ResetDisabled
from .pods import PodManager
from .puller import PullManager
from .store import CacheStore


class PullRequest(BaseModel):
    image: str = Field(
        ...,
        min_length=1,
        max_length=256,
        description="Image reference served by the built-in source, e.g. demo-app:v1",
        examples=["demo-app:v2"],
    )
    fault: Literal["abort-midstream"] | None = Field(
        default=None,
        description="Demo fault injection: abort the layer transfer mid-stream",
    )
    fault_after_bytes: int | None = Field(
        default=None, ge=0, le=256 * 1024 * 1024,
        description="Send this many bytes before injecting the abort",
    )
    throttle_bps: int | None = Field(
        default=None, ge=1, le=256 * 1024 * 1024,
        description="Demo rate limit for layer delivery (bytes/second)",
    )


class PodCreateRequest(BaseModel):
    image: str = Field(..., min_length=1, max_length=256, examples=["demo-app:v1"])
    name: str | None = Field(default=None, max_length=128)
    reserve_bytes: int | None = Field(
        default=None,
        ge=0,
        le=1024 * 1024 * 1024 * 1024,  # 1 TiB sanity bound; real limit is the quota
        description=(
            "Bytes of temporary/ephemeral disk reserved for this batch Pod and "
            "held against CACHE_QUOTA_BYTES together with layers and staging. "
            "Omit (or send 0) for no reservation. The hold persists across "
            "stop/start and service restart and is released only on DELETE."
        ),
        examples=[524288],
    )
    #: Accepted spelling alias for ``reserve_bytes`` (older clients/scripts).
    reserved_bytes: int | None = Field(
        default=None,
        ge=0,
        le=1024 * 1024 * 1024 * 1024,
        deprecated=True,
        description="Deprecated alias for reserve_bytes.",
    )

    def effective_reserve_bytes(self) -> int:
        if self.reserve_bytes is not None:
            return self.reserve_bytes
        if self.reserved_bytes is not None:
            return self.reserved_bytes
        return 0


def image_summary(record, pods: PodManager) -> dict[str, Any]:
    return {
        "reference": record.reference,
        "repo": record.repo,
        "tag": record.tag,
        "status": "available",
        "manifest_digest": record.manifest_digest,
        "config_digest": record.config_digest,
        "size_bytes": record.size_bytes,
        "layer_count": len(record.layers),
        "layers": [layer.to_dict() for layer in record.layers],
        "pulled_at": record.pulled_at,
        "last_used_at": record.last_used_at,
        "pods": pods.pods_for_image(record.key),
    }


def make_api_router(
    settings: Settings, store: CacheStore, pods: PodManager, pulls: PullManager
) -> APIRouter:
    router = APIRouter(prefix="/api/v1", tags=["image-cache"])

    @router.get("/source")
    async def source_info(request: Request) -> dict:
        index = None
        index_path = settings.data_dir / "registry" / "seed-index.json"
        if index_path.is_file():
            import json

            index = json.loads(index_path.read_text())
        base = str(request.base_url).rstrip("/")
        return {
            "name": "built-in-local-oci-registry",
            "type": "oci-distribution-v2-readonly",
            "endpoints": {
                "catalog": f"{base}/v2/_catalog",
                "tags": f"{base}/v2/{{repo}}/tags/list",
                "manifest": f"{base}/v2/{{repo}}/manifests/{{reference}}",
                "blob": f"{base}/v2/{{repo}}/blobs/{{digest}}",
            },
            "pull_base": settings.registry_base_url,
            "seed": index,
        }

    # --------------------------------------------------------------- images

    @router.get("/images")
    async def list_images() -> dict:
        records = store.list_images()
        return {
            "count": len(records),
            "images": [image_summary(record, pods) for record in records],
        }

    @router.get("/images/{image_ref}")
    async def get_image(image_ref: str) -> dict:
        record = store.get_image(image_ref)
        if record is None:
            from .errors import ImageNotFound

            raise ImageNotFound(f"image {image_ref!r} is not cached/available")
        return image_summary(record, pods)

    @router.post("/images/pull", status_code=202)
    async def pull_image(req: PullRequest) -> dict:
        job = pulls.create_job(
            image=req.image,
            fault=req.fault,
            fault_after_bytes=req.fault_after_bytes,
            throttle_bps=req.throttle_bps,
        )
        return {"accepted": True, "job": job.to_dict()}

    @router.get("/pulls")
    async def list_pulls() -> dict:
        jobs = pulls.list_jobs()
        return {"count": len(jobs), "active_job_id": pulls.active_job_id,
                "jobs": [job.to_dict() for job in jobs]}

    @router.get("/pulls/{job_id}")
    async def get_pull(job_id: str) -> dict:
        job = pulls.get_job(job_id)
        if job is None:
            from .errors import PullJobNotFound

            raise PullJobNotFound(f"pull job {job_id!r} not found")
        return job.to_dict()

    @router.get("/usage")
    async def usage() -> dict:
        committed = store.committed_bytes()
        staging = store.staging_bytes()
        disk_used = committed + staging
        quota = settings.quota_bytes
        pod_reserved = pods.pod_reserved_bytes()
        pull_reserved = pulls.pull_pending_reserved_bytes()
        snapshot = store.quota_snapshot(
            pod_reserved_bytes=pod_reserved,
            pull_reserved_bytes=pull_reserved,
        )
        layer_files = [p for p in store.blobs_dir.iterdir() if p.is_file()] if store.blobs_dir.is_dir() else []
        active_pull_jobs = [
            job
            for job in pulls.list_jobs(limit=1000)
            if job.status == "pulling"
        ]
        return {
            "quota_bytes": quota,
            # Disk-only occupancy (committed layer files + staging parts).
            # Kept unchanged for backward compatibility with earlier clients.
            "used_bytes": disk_used,
            "committed_layer_bytes": committed,
            "staging_bytes": staging,
            # Logical holds that share the same quota budget.
            "pod_reserved_bytes": pod_reserved,
            "pull_reserved_bytes": pull_reserved,
            "reserved_bytes": snapshot.reservation_bytes,
            "accounted_bytes": snapshot.accounted_bytes,
            # Bytes a new Pod reservation / allocation may still claim.
            "allocatable_bytes": snapshot.allocatable_bytes,
            # Alias for callers preferring the "available" spelling.
            "available_bytes": snapshot.allocatable_bytes,
            # Disk-only headroom (quota - used_bytes), backward-compatible.
            "free_bytes": max(0, quota - disk_used),
            "utilization": round(disk_used / quota, 4) if quota > 0 else None,
            "accounted_utilization": (
                round(snapshot.accounted_bytes / quota, 4) if quota > 0 else None
            ),
            "layer_file_count": len(layer_files),
            "image_count": len(store.list_images()),
            "pod_count": len(pods.list()),
            "active_pull": pulls.active_job_id,
            "pod_reservations": [
                {
                    "pod_id": pod.id,
                    "name": pod.name,
                    "state": pod.state,
                    "reserve_bytes": pod.reserve_bytes,
                }
                for pod in pods.list()
                if pod.reserve_bytes > 0
            ],
            "pull_reservations": [
                {
                    "job_id": job.id,
                    "image": job.reference,
                    "phase": job.phase,
                    "planned_download_bytes": job.planned_download_bytes,
                    "bytes_downloaded": job.bytes_downloaded,
                    "reserved_bytes": max(
                        0, job.planned_download_bytes - job.bytes_downloaded
                    ),
                }
                for job in active_pull_jobs
                if job.planned_download_bytes > job.bytes_downloaded
            ],
            "accounting": (
                "CACHE_QUOTA_BYTES is shared by committed layer blobs, staging "
                "parts, durable pod reserve_bytes holds and the unwritten plan "
                "of active pulls; allocatable_bytes is quota minus all of these."
            ),
        }

    @router.get("/layers")
    async def list_layers() -> dict:
        return {"count": len(store.all_layers()), "layers": store.all_layers()}

    # ------------------------------------------------------------------ pods

    @router.post("/pods", status_code=201)
    async def create_pod(req: PodCreateRequest) -> dict:
        pod = pods.create(
            image=req.image,
            name=req.name,
            reserve_bytes=req.effective_reserve_bytes(),
        )
        return pod.to_dict()

    @router.get("/pods")
    async def list_pods() -> dict:
        pod_list = pods.list()
        return {"count": len(pod_list), "pods": [pod.to_dict() for pod in pod_list]}

    @router.get("/pods/{pod_id}")
    async def get_pod(pod_id: str) -> dict:
        return pods.get(pod_id).to_dict()

    @router.post("/pods/{pod_id}/stop")
    async def stop_pod(pod_id: str) -> dict:
        return pods.stop(pod_id).to_dict()

    @router.post("/pods/{pod_id}/start")
    async def start_pod(pod_id: str) -> dict:
        return pods.start(pod_id).to_dict()

    @router.delete("/pods/{pod_id}")
    async def delete_pod(pod_id: str) -> dict:
        pod = pods.delete(pod_id)
        return {"deleted": True, "pod": pod.to_dict()}

    # ----------------------------------------------------------------- admin

    @router.post("/admin/reset")
    async def admin_reset() -> dict:
        if not settings.enable_reset:
            raise ResetDisabled(
                "admin reset is disabled (set ENABLE_RESET=true to enable)"
            )
        if pulls.active_job_id is not None:
            from .errors import PullInProgress

            raise PullInProgress(pulls.active_job_id)
        store.reset()
        pods.clear()
        pulls.reset_jobs()
        return {"reset": True, "usage": await usage()}

    return router

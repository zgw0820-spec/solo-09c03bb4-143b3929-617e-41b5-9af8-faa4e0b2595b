"""Domain errors with stable HTTP status codes and machine-readable codes."""

from __future__ import annotations

from typing import Any


class CacheError(Exception):
    """Base class for expected cache-domain failures."""

    status_code: int = 400
    code: str = "CACHE_ERROR"

    def __init__(self, message: str = "", *, extra: dict[str, Any] | None = None):
        super().__init__(message)
        self.message = message or self.__class__.__name__
        self.extra = extra or {}


class PullInProgress(CacheError):
    """Another image pull already holds the global pull slot."""

    status_code = 409
    code = "PULL_IN_PROGRESS"

    def __init__(self, active_job_id: str):
        super().__init__(
            f"another pull is already running (job {active_job_id}); "
            "only one image may be pulled at a time",
            extra={"active_job_id": active_job_id},
        )
        self.active_job_id = active_job_id


class ImageNotAvailable(CacheError):
    """A pod requested an image that is not fully cached."""

    status_code = 409
    code = "IMAGE_NOT_AVAILABLE"


class ImageNotFound(CacheError):
    status_code = 404
    code = "IMAGE_NOT_FOUND"


class PodNotFound(CacheError):
    status_code = 404
    code = "POD_NOT_FOUND"


class PullJobNotFound(CacheError):
    status_code = 404
    code = "PULL_JOB_NOT_FOUND"


class PodConflict(CacheError):
    status_code = 409
    code = "POD_ALREADY_EXISTS"


class PodRecordWriteError(CacheError):
    """Persisting a pod record (pods.json) failed; the create is rolled back."""

    status_code = 500
    code = "POD_RECORD_WRITE_FAILED"


class ResetDisabled(CacheError):
    status_code = 403
    code = "RESET_DISABLED"


class PullError(CacheError):
    """A pull failed while resolving or downloading."""

    status_code = 502
    code = "PULL_FAILED"


class DigestMismatchError(PullError):
    code = "DIGEST_MISMATCH"


class InsufficientSpaceError(CacheError):
    """Eviction could not free enough bytes for the requested allocation."""

    status_code = 507
    code = "INSUFFICIENT_SPACE"

    def __init__(
        self,
        message: str,
        *,
        quota_bytes: int,
        used_bytes: int,
        needed_bytes: int,
        shortfall: int,
        evicted: list[dict[str, Any]] | None = None,
        pod_reserved_bytes: int = 0,
        pull_reserved_bytes: int = 0,
        requested_bytes: int | None = None,
    ):
        extra: dict[str, Any] = {
            "quota_bytes": quota_bytes,
            "used_bytes": used_bytes,
            "needed_bytes": needed_bytes,
            "shortfall_bytes": shortfall,
            "evicted": evicted or [],
        }
        # Reservation-aware accounting context (Pod temp-disk holds and the
        # not-yet-written portion of an in-flight pull).  Only include keys
        # when they are meaningful so older consumers keep their shape.
        if pod_reserved_bytes:
            extra["pod_reserved_bytes"] = pod_reserved_bytes
        if pull_reserved_bytes:
            extra["pull_reserved_bytes"] = pull_reserved_bytes
        if requested_bytes is not None:
            extra["requested_bytes"] = requested_bytes
        super().__init__(message, extra=extra)
        self.quota_bytes = quota_bytes
        self.used_bytes = used_bytes
        self.needed_bytes = needed_bytes
        self.shortfall = shortfall
        self.evicted = evicted or []
        self.pod_reserved_bytes = pod_reserved_bytes
        self.pull_reserved_bytes = pull_reserved_bytes
        self.requested_bytes = requested_bytes

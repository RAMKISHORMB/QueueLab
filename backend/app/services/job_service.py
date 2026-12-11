"""Job submission, idempotency verification, query, and statistics service."""

from __future__ import annotations

import hashlib
import json
import logging
import uuid
from typing import Optional

from sqlalchemy import func
from sqlalchemy.exc import IntegrityError
from sqlalchemy.orm import Session, joinedload

from app.core.config import get_settings
from app.db.models import Job, JobStatus
from app.queue.redis_queue import RedisJobQueue
from app.schemas.job import JobOut, JobStatsResponse, JobSubmitRequest, JobSubmitResponse

logger = logging.getLogger("queuelab.service")


class IdempotencyConflictError(ValueError):
    """Raised when an idempotency key is reused with a different task_type or payload."""


class JobNotFoundError(LookupError):
    """Raised when a requested job UUID does not exist."""


class JobStateError(ValueError):
    """Raised when a requested operation is invalid for the job's current lifecycle state."""


def compute_payload_hash(task_type: str, payload: dict) -> str:
    canonical = json.dumps({"task_type": task_type, "payload": payload}, sort_keys=True, separators=(",", ":"))
    return hashlib.sha256(canonical.encode("utf-8")).hexdigest()


def submit_job(
    db: Session,
    queue: RedisJobQueue,
    request: JobSubmitRequest,
    header_idempotency_key: Optional[str] = None,
) -> JobSubmitResponse:
    """Create and enqueue a job with idempotency protection against duplicate submissions."""
    settings = get_settings()
    idem_key = (header_idempotency_key or request.idempotency_key or "").strip() or None
    payload_hash = compute_payload_hash(request.task_type, request.payload)

    if idem_key is not None:
        existing = (
            db.query(Job)
            .options(joinedload(Job.execution_logs))
            .filter(Job.idempotency_key == idem_key)
            .first()
        )
        if existing is not None:
            if existing.payload_hash != payload_hash:
                raise IdempotencyConflictError(
                    f"Idempotency key '{idem_key}' already exists with a different payload."
                )
            logger.info(
                "Duplicate submission deduplicated",
                extra={"job_id": existing.id, "idempotency_key": idem_key, "status": existing.status},
            )
            return JobSubmitResponse(job=JobOut.model_validate(existing), deduplicated=True)

    job = Job(
        id=str(uuid.uuid4()),
        task_type=request.task_type,
        payload=request.payload,
        payload_hash=payload_hash,
        idempotency_key=idem_key,
        status=JobStatus.PENDING.value,
        attempt_count=0,
        max_retries=request.max_retries if request.max_retries is not None else settings.default_max_retries,
        retry_delay_seconds=(
            request.retry_delay_seconds
            if request.retry_delay_seconds is not None
            else settings.retry_base_delay_sec
        ),
    )

    try:
        db.add(job)
        db.commit()
    except IntegrityError as exc:
        db.rollback()
        if idem_key is not None:
            existing = (
                db.query(Job)
                .options(joinedload(Job.execution_logs))
                .filter(Job.idempotency_key == idem_key)
                .first()
            )
            if existing is not None:
                if existing.payload_hash != payload_hash:
                    raise IdempotencyConflictError(
                        f"Idempotency key '{idem_key}' already exists with a different payload."
                    ) from exc
                return JobSubmitResponse(job=JobOut.model_validate(existing), deduplicated=True)
        raise

    db.refresh(job)
    try:
        queue.enqueue(job.id)
    except Exception:
        logger.exception("Redis enqueue failed; rolling back unqueued job", extra={"job_id": job.id})
        db.delete(job)
        db.commit()
        raise
    logger.info(
        "Job enqueued",
        extra={"job_id": job.id, "task_type": job.task_type, "status": job.status, "idempotency_key": idem_key},
    )
    return JobSubmitResponse(job=JobOut.model_validate(job), deduplicated=False)


def get_job_by_id(db: Session, job_id: str) -> Job:
    job = (
        db.query(Job)
        .options(joinedload(Job.execution_logs))
        .filter(Job.id == job_id)
        .first()
    )
    if job is None:
        raise JobNotFoundError(f"Job '{job_id}' not found.")
    return job


def list_jobs(
    db: Session,
    status_filter: Optional[str] = None,
    task_type: Optional[str] = None,
    limit: int = 50,
    offset: int = 0,
) -> tuple[int, list[Job]]:
    query = db.query(Job).options(joinedload(Job.execution_logs))
    if status_filter and status_filter != "ALL":
        query = query.filter(Job.status == status_filter)
    if task_type and task_type != "ALL":
        query = query.filter(Job.task_type == task_type)
    total = query.count()
    items = (
        query.order_by(Job.created_at.desc())
        .offset(offset)
        .limit(limit)
        .all()
    )
    return total, items


def retry_failed_job(db: Session, queue: RedisJobQueue, job_id: str) -> Job:
    """Allow manual operator re-queueing of a permanently FAILED job."""
    job = get_job_by_id(db, job_id)
    if job.status != JobStatus.FAILED.value:
        raise JobStateError(f"Only FAILED jobs can be manually retried (current status: {job.status}).")
    job.status = JobStatus.PENDING.value
    job.attempt_count = 0
    job.error_message = None
    job.next_retry_at = None
    job.completed_at = None
    db.commit()
    db.refresh(job)
    try:
        queue.enqueue(job.id)
    except Exception:
        logger.exception("Redis enqueue failed during manual retry; reverting job to FAILED", extra={"job_id": job.id})
        job.status = JobStatus.FAILED.value
        db.commit()
        raise
    logger.info("Failed job manually re-queued", extra={"job_id": job.id, "status": job.status})
    return job


def get_job_stats(db: Session, queue: RedisJobQueue) -> JobStatsResponse:
    rows = db.query(Job.status, func.count(Job.id)).group_by(Job.status).all()
    counts = {status_name: int(cnt) for status_name, cnt in rows}
    total = sum(counts.values())
    depths = queue.queue_depths() if queue.ping() else {
        "pending": 0,
        "processing": 0,
        "retry_scheduled": 0,
        "dead_letter": 0,
    }
    return JobStatsResponse(
        total_jobs=total,
        pending_jobs=counts.get(JobStatus.PENDING.value, 0),
        processing_jobs=counts.get(JobStatus.PROCESSING.value, 0),
        completed_jobs=counts.get(JobStatus.COMPLETED.value, 0),
        failed_jobs=counts.get(JobStatus.FAILED.value, 0),
        queue_depths=depths,
    )

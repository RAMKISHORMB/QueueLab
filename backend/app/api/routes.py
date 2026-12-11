"""FastAPI REST endpoints for job submission, lifecycle inspection, stats, and health/readiness."""

from __future__ import annotations

import logging
import secrets
from datetime import datetime, timezone
from typing import Optional

from fastapi import APIRouter, Depends, Header, HTTPException, Query, Response, status
from sqlalchemy import text
from sqlalchemy.orm import Session

from app.core.config import get_settings
from app.db.session import get_db
from app.queue.redis_queue import RedisJobQueue
from app.schemas.job import (
    HealthResponse,
    JobListResponse,
    JobOut,
    JobStatsResponse,
    JobSubmitRequest,
    JobSubmitResponse,
    ReadinessResponse,
)
from app.services.job_service import (
    IdempotencyConflictError,
    JobNotFoundError,
    JobStateError,
    get_job_by_id,
    get_job_stats,
    list_jobs,
    retry_failed_job,
    submit_job,
)

router = APIRouter()
logger = logging.getLogger("queuelab.api.routes")

_queue_singleton: Optional[RedisJobQueue] = None


def get_queue() -> RedisJobQueue:
    global _queue_singleton
    if _queue_singleton is None:
        _queue_singleton = RedisJobQueue()
    return _queue_singleton


def set_queue_for_tests(queue: RedisJobQueue) -> None:
    global _queue_singleton
    _queue_singleton = queue


def verify_optional_api_key(
    x_api_key: Optional[str] = Header(default=None, alias="X-API-Key"),
) -> None:
    configured = get_settings().api_key
    if configured:
        if not x_api_key or not secrets.compare_digest(x_api_key, configured):
            raise HTTPException(
                status_code=status.HTTP_401_UNAUTHORIZED,
                detail="Valid X-API-Key required.",
            )


@router.get("/health", response_model=HealthResponse, tags=["Health"])
def health_check() -> HealthResponse:
    settings = get_settings()
    return HealthResponse(
        status="ok",
        service=settings.app_name,
        environment=settings.env,
        timestamp=datetime.now(timezone.utc),
    )


@router.get("/ready", response_model=ReadinessResponse, tags=["Health"])
def readiness_check(
    response: Response,
    db: Session = Depends(get_db),
    queue: RedisJobQueue = Depends(get_queue),
) -> ReadinessResponse:
    db_ok = True
    try:
        db.execute(text("SELECT 1"))
    except Exception:
        db_ok = False
    redis_ok = queue.ping()
    depths = (
        queue.queue_depths()
        if redis_ok
        else {"pending": 0, "processing": 0, "retry_scheduled": 0, "dead_letter": 0}
    )
    if not (db_ok and redis_ok):
        response.status_code = status.HTTP_503_SERVICE_UNAVAILABLE
    return ReadinessResponse(
        status="ready" if (db_ok and redis_ok) else "not_ready",
        database_ready=db_ok,
        redis_ready=redis_ok,
        queue_depths=depths,
        timestamp=datetime.now(timezone.utc),
    )


@router.post(
    "/api/v1/jobs",
    response_model=JobSubmitResponse,
    status_code=status.HTTP_201_CREATED,
    tags=["Jobs"],
)
def create_job(
    payload: JobSubmitRequest,
    response: Response,
    idempotency_key: Optional[str] = Header(default=None, alias="Idempotency-Key"),
    db: Session = Depends(get_db),
    queue: RedisJobQueue = Depends(get_queue),
    _auth: None = Depends(verify_optional_api_key),
) -> JobSubmitResponse:
    try:
        result = submit_job(db, queue, payload, header_idempotency_key=idempotency_key)
        if result.deduplicated:
            response.status_code = status.HTTP_200_OK
        return result
    except IdempotencyConflictError as exc:
        raise HTTPException(status_code=status.HTTP_409_CONFLICT, detail=str(exc)) from exc
    except Exception as exc:
        logger.exception("Failed to enqueue job: %s", exc)
        raise HTTPException(
            status_code=status.HTTP_503_SERVICE_UNAVAILABLE,
            detail="Job queue or database temporarily unavailable.",
        ) from exc


@router.get("/api/v1/jobs", response_model=JobListResponse, tags=["Jobs"])
def get_jobs(
    status_filter: Optional[str] = Query(default=None, alias="status"),
    task_type: Optional[str] = Query(default=None),
    limit: int = Query(default=50, ge=1, le=200),
    offset: int = Query(default=0, ge=0),
    db: Session = Depends(get_db),
) -> JobListResponse:
    total, items = list_jobs(db, status_filter=status_filter, task_type=task_type, limit=limit, offset=offset)
    return JobListResponse(total=total, items=[JobOut.model_validate(item) for item in items])


@router.get("/api/v1/jobs/stats", response_model=JobStatsResponse, tags=["Stats"])
def get_stats(
    db: Session = Depends(get_db),
    queue: RedisJobQueue = Depends(get_queue),
) -> JobStatsResponse:
    return get_job_stats(db, queue)


@router.get("/api/v1/jobs/{job_id}", response_model=JobOut, tags=["Jobs"])
def get_job(job_id: str, db: Session = Depends(get_db)) -> JobOut:
    try:
        job = get_job_by_id(db, job_id)
        return JobOut.model_validate(job)
    except JobNotFoundError as exc:
        raise HTTPException(status_code=status.HTTP_404_NOT_FOUND, detail=str(exc)) from exc


@router.post("/api/v1/jobs/{job_id}/retry", response_model=JobOut, tags=["Jobs"])
def manual_retry(
    job_id: str,
    db: Session = Depends(get_db),
    queue: RedisJobQueue = Depends(get_queue),
    _auth: None = Depends(verify_optional_api_key),
) -> JobOut:
    try:
        job = retry_failed_job(db, queue, job_id)
        return JobOut.model_validate(job)
    except JobNotFoundError as exc:
        raise HTTPException(status_code=status.HTTP_404_NOT_FOUND, detail=str(exc)) from exc
    except JobStateError as exc:
        raise HTTPException(status_code=status.HTTP_409_CONFLICT, detail=str(exc)) from exc

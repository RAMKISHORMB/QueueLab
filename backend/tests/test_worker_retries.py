"""Worker execution, exponential retry, DLQ failure, and graceful shutdown tests."""

from __future__ import annotations

import time

import fakeredis
import pytest

from app.db.models import Base, JobStatus
from app.db.session import SessionLocal, engine
from app.queue.redis_queue import RedisJobQueue
from app.schemas.job import JobSubmitRequest
from app.services.job_service import get_job_by_id, retry_failed_job, submit_job
from app.worker.runner import JobWorker


@pytest.fixture(autouse=True)
def _reset_db():
    Base.metadata.drop_all(bind=engine)
    Base.metadata.create_all(bind=engine)
    yield


def test_worker_retries_flaky_task_and_eventually_completes() -> None:
    queue = RedisJobQueue(client=fakeredis.FakeRedis(decode_responses=True))
    worker = JobWorker(session_factory=SessionLocal, queue=queue, poll_timeout_sec=1)

    db = SessionLocal()
    try:
        submitted = submit_job(
            db,
            queue,
            JobSubmitRequest(
                task_type="flaky_task",
                payload={"fail_attempts": 2, "delay_ms": 5},
                max_retries=3,
                retry_delay_seconds=1,
            ),
        )
        job_id = submitted.job.id
    finally:
        db.close()

    # Attempt 1 -> transient failure -> retry scheduled
    assert worker.run_once() == "RETRY_SCHEDULED"
    # Force retry due immediately for deterministic test speed
    queue.promote_due_retries(now_epoch=time.time() + 10.0)

    # Attempt 2 -> transient failure -> retry scheduled
    assert worker.run_once() == "RETRY_SCHEDULED"
    queue.promote_due_retries(now_epoch=time.time() + 20.0)

    # Attempt 3 -> succeeds!
    assert worker.run_once() == JobStatus.COMPLETED.value

    db = SessionLocal()
    try:
        job = get_job_by_id(db, job_id)
        assert job.status == JobStatus.COMPLETED.value
        assert job.attempt_count == 3
        assert job.result["recovered_on_attempt"] == 3
        assert len(job.execution_logs) == 3
        assert [log.outcome for log in job.execution_logs] == [
            "RETRY_SCHEDULED",
            "RETRY_SCHEDULED",
            "COMPLETED",
        ]
    finally:
        db.close()


def test_worker_exhausts_retries_moves_to_dlq_and_allows_manual_retry() -> None:
    queue = RedisJobQueue(client=fakeredis.FakeRedis(decode_responses=True))
    worker = JobWorker(session_factory=SessionLocal, queue=queue, poll_timeout_sec=1)

    db = SessionLocal()
    try:
        submitted = submit_job(
            db,
            queue,
            JobSubmitRequest(
                task_type="webhook_dispatch",
                payload={"target_url": "https://hooks.test/fail", "force_fail": True},
                max_retries=1,
                retry_delay_seconds=1,
            ),
        )
        job_id = submitted.job.id
    finally:
        db.close()

    # Attempt 1 -> retry scheduled
    assert worker.run_once() == "RETRY_SCHEDULED"
    queue.promote_due_retries(now_epoch=time.time() + 10.0)

    # Attempt 2 (> max_retries=1) -> FAILED + moved to DLQ
    assert worker.run_once() == JobStatus.FAILED.value
    assert queue.queue_depths()["dead_letter"] == 1

    db = SessionLocal()
    try:
        failed_job = get_job_by_id(db, job_id)
        assert failed_job.status == JobStatus.FAILED.value
        assert failed_job.attempt_count == 2

        # Manual operator retry resets attempt_count and re-enqueues
        retried = retry_failed_job(db, queue, job_id)
        assert retried.status == JobStatus.PENDING.value
        assert queue.queue_depths()["pending"] == 1
    finally:
        db.close()


def test_worker_graceful_shutdown_requeues_if_interrupted_before_execution() -> None:
    queue = RedisJobQueue(client=fakeredis.FakeRedis(decode_responses=True))
    worker = JobWorker(session_factory=SessionLocal, queue=queue, poll_timeout_sec=1)

    db = SessionLocal()
    try:
        submit_job(
            db,
            queue,
            JobSubmitRequest(task_type="data_transform", payload={"records": ["a", "b"]}),
        )
    finally:
        db.close()

    worker.request_shutdown()
    assert worker.run_once() is None
    # Job should remain safely in pending queue
    assert queue.queue_depths()["pending"] == 1
    assert queue.queue_depths()["processing"] == 0

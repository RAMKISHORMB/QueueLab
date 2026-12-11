"""Automated tests for orphaned in-flight job crash recovery and payload security bounds."""

from __future__ import annotations

from datetime import datetime, timedelta, timezone

import fakeredis
import pytest
from fastapi.testclient import TestClient

from app.api.routes import set_queue_for_tests
from app.db.models import Base, Job, JobStatus
from app.db.session import SessionLocal, engine
from app.main import app
from app.queue.redis_queue import RedisJobQueue
from app.schemas.job import JobSubmitRequest
from app.services.job_service import get_job_by_id, submit_job
from app.worker.recovery import OrphanRecoveryService
from app.worker.runner import JobWorker


@pytest.fixture(autouse=True)
def _clean_db():
    Base.metadata.drop_all(bind=engine)
    Base.metadata.create_all(bind=engine)
    yield


def _simulate_crashed_processing_job(
    queue: RedisJobQueue,
    task_type: str = "data_transform",
    payload: dict | None = None,
    attempt_count: int = 1,
    max_retries: int = 3,
    age_seconds: int = 120,
    in_redis_processing: bool = True,
    db_status: str = JobStatus.PROCESSING.value,
) -> str:
    db = SessionLocal()
    try:
        submitted = submit_job(
            db,
            queue,
            JobSubmitRequest(
                task_type=task_type,
                payload=payload or {"records": ["x", "y"]},
                max_retries=max_retries,
            ),
        )
        job_id = submitted.job.id
        if in_redis_processing:
            claimed = queue.claim(timeout_sec=1)
            assert claimed == job_id
        else:
            queue.client.lrem(queue.pending_key, 0, job_id)

        stale_ts = datetime.now(timezone.utc) - timedelta(seconds=age_seconds)
        job = db.get(Job, job_id)
        assert job is not None
        job.status = db_status
        job.attempt_count = attempt_count
        job.worker_id = "crashed-worker-99"
        job.started_at = stale_ts
        job.processing_started_at = stale_ts
        job.last_heartbeat_at = stale_ts
        db.commit()
        if in_redis_processing:
            queue.mark_processing_meta(job_id, "crashed-worker-99", timestamp=stale_ts.timestamp())
        return job_id
    finally:
        db.close()


def test_stale_orphan_recovered_and_completed_by_restarted_worker() -> None:
    queue = RedisJobQueue(client=fakeredis.FakeRedis(decode_responses=True))
    job_id = _simulate_crashed_processing_job(queue, attempt_count=1, max_retries=2, age_seconds=90)

    recovery = OrphanRecoveryService(SessionLocal, queue, stale_timeout_sec=30, worker_id="worker-rec-1")
    summary = recovery.recover_stale_jobs()
    assert summary["requeued"] == 1
    assert queue.queue_depths()["pending"] == 1
    assert queue.queue_depths()["processing"] == 0

    worker = JobWorker(SessionLocal, queue, worker_id="worker-rec-1", poll_timeout_sec=1)
    assert worker.run_once() == JobStatus.COMPLETED.value

    db = SessionLocal()
    try:
        job = get_job_by_id(db, job_id)
        assert job.status == JobStatus.COMPLETED.value
        assert job.attempt_count == 2
        assert [log.outcome for log in job.execution_logs] == ["ORPHAN_RECOVERED", "COMPLETED"]
    finally:
        db.close()


def test_active_non_stale_job_is_not_recovered() -> None:
    queue = RedisJobQueue(client=fakeredis.FakeRedis(decode_responses=True))
    job_id = _simulate_crashed_processing_job(queue, age_seconds=3)

    recovery = OrphanRecoveryService(SessionLocal, queue, stale_timeout_sec=30, worker_id="worker-rec-2")
    summary = recovery.recover_stale_jobs()
    assert summary["requeued"] == 0
    assert summary["skipped_active"] == 1
    assert queue.queue_depths()["processing"] == 1

    db = SessionLocal()
    try:
        assert get_job_by_id(db, job_id).status == JobStatus.PROCESSING.value
    finally:
        db.close()


def test_already_completed_job_in_processing_is_acked_never_requeued() -> None:
    queue = RedisJobQueue(client=fakeredis.FakeRedis(decode_responses=True))
    _simulate_crashed_processing_job(queue, db_status=JobStatus.COMPLETED.value, age_seconds=90)

    recovery = OrphanRecoveryService(SessionLocal, queue, stale_timeout_sec=30)
    summary = recovery.recover_stale_jobs()
    assert summary["cleaned_terminal"] == 1
    assert summary["requeued"] == 0
    assert queue.queue_depths()["pending"] == 0
    assert queue.queue_depths()["processing"] == 0


def test_orphan_exhausting_retries_moves_to_dlq() -> None:
    queue = RedisJobQueue(client=fakeredis.FakeRedis(decode_responses=True))
    job_id = _simulate_crashed_processing_job(queue, attempt_count=3, max_retries=2, age_seconds=90)

    recovery = OrphanRecoveryService(SessionLocal, queue, stale_timeout_sec=30)
    summary = recovery.recover_stale_jobs()
    assert summary["failed_dlq"] == 1
    assert queue.queue_depths()["dead_letter"] == 1

    db = SessionLocal()
    try:
        job = get_job_by_id(db, job_id)
        assert job.status == JobStatus.FAILED.value
        assert job.execution_logs[-1].outcome == "FAILED"
    finally:
        db.close()


def test_db_only_stale_processing_job_recovered_when_missing_from_redis() -> None:
    queue = RedisJobQueue(client=fakeredis.FakeRedis(decode_responses=True))
    job_id = _simulate_crashed_processing_job(queue, in_redis_processing=False, age_seconds=120)

    recovery = OrphanRecoveryService(SessionLocal, queue, stale_timeout_sec=30)
    summary = recovery.recover_stale_jobs()
    assert summary["requeued"] == 1
    assert queue.queue_depths()["pending"] == 1
    assert queue.list_processing_jobs() == []

    db = SessionLocal()
    try:
        assert get_job_by_id(db, job_id).status == JobStatus.PENDING.value
    finally:
        db.close()


def test_oversized_payload_rejected_and_redis_failure_sanitized() -> None:
    queue = RedisJobQueue(client=fakeredis.FakeRedis(decode_responses=True))
    set_queue_for_tests(queue)
    with TestClient(app) as client:
        huge = client.post(
            "/api/v1/jobs",
            json={"task_type": "data_transform", "payload": {"blob": "x" * 70000}},
        )
        assert huge.status_code == 422

        class BrokenQueue(RedisJobQueue):
            def enqueue(self, _job_id: str) -> None:
                raise RuntimeError("redis://secret-host:6379/0 connection refused")

        set_queue_for_tests(BrokenQueue(client=queue.client))
        err = client.post(
            "/api/v1/jobs",
            json={"task_type": "data_transform", "payload": {"records": ["ok"]}},
        )
        assert err.status_code == 503
        assert "secret-host" not in err.json()["detail"]

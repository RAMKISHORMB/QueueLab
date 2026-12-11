"""Unit tests for RedisJobQueue operations, idempotency hashing, and validation."""

from __future__ import annotations

import time

import fakeredis
import pytest
from pydantic import ValidationError

from app.db.models import Base
from app.db.session import SessionLocal, engine
from app.queue.redis_queue import RedisJobQueue
from app.schemas.job import JobSubmitRequest
from app.services.job_service import IdempotencyConflictError, submit_job


@pytest.fixture(autouse=True)
def _clean_db():
    Base.metadata.drop_all(bind=engine)
    Base.metadata.create_all(bind=engine)
    yield


def test_redis_queue_enqueue_claim_ack_and_retry_promotion() -> None:
    fake_client = fakeredis.FakeRedis(decode_responses=True)
    queue = RedisJobQueue(client=fake_client)
    assert queue.ping() is True

    queue.enqueue("job-1")
    assert queue.queue_depths()["pending"] == 1

    claimed = queue.claim(timeout_sec=1)
    assert claimed == "job-1"
    assert queue.queue_depths()["processing"] == 1

    # Schedule delayed retry slightly in the past to verify promotion
    queue.schedule_retry("job-1", run_at_epoch=time.time() - 1.0)
    assert queue.queue_depths()["retry_scheduled"] == 1
    assert queue.queue_depths()["processing"] == 0

    promoted = queue.promote_due_retries()
    assert promoted == 1
    assert queue.queue_depths()["pending"] == 1

    reclaimed = queue.claim(timeout_sec=1)
    assert reclaimed == "job-1"
    queue.ack("job-1")
    assert queue.queue_depths()["processing"] == 0


def test_idempotency_deduplication_and_payload_conflict() -> None:
    queue = RedisJobQueue(client=fakeredis.FakeRedis(decode_responses=True))
    db = SessionLocal()
    try:
        req = JobSubmitRequest(
            task_type="email_digest",
            payload={"recipient": "ops@example.com", "items": ["a"]},
            idempotency_key="idem-001",
        )
        first = submit_job(db, queue, req)
        assert first.deduplicated is False
        assert queue.queue_depths()["pending"] == 1

        duplicate = submit_job(db, queue, req)
        assert duplicate.deduplicated is True
        assert duplicate.job.id == first.job.id
        # Should NOT enqueue a second Redis item
        assert queue.queue_depths()["pending"] == 1

        conflict_req = JobSubmitRequest(
            task_type="email_digest",
            payload={"recipient": "other@example.com", "items": ["b"]},
            idempotency_key="idem-001",
        )
        with pytest.raises(IdempotencyConflictError):
            submit_job(db, queue, conflict_req)
    finally:
        db.close()


def test_invalid_task_type_rejected_by_schema() -> None:
    with pytest.raises(ValidationError, match="Unsupported task_type"):
        JobSubmitRequest(task_type="arbitrary_shell_exec", payload={})

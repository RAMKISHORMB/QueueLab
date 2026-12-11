"""API integration tests covering health, readiness, submission, idempotency, and persistence."""

from __future__ import annotations

import fakeredis
import pytest
from fastapi.testclient import TestClient

from app.api.routes import set_queue_for_tests
from app.db.models import Base
from app.db.session import engine
from app.main import app
from app.queue.redis_queue import RedisJobQueue


@pytest.fixture()
def client():
    Base.metadata.drop_all(bind=engine)
    Base.metadata.create_all(bind=engine)
    queue = RedisJobQueue(client=fakeredis.FakeRedis(decode_responses=True))
    set_queue_for_tests(queue)
    with TestClient(app) as tc:
        yield tc


def test_health_and_readiness_endpoints(client: TestClient) -> None:
    h = client.get("/health")
    assert h.status_code == 200
    assert h.json()["status"] == "ok"

    r = client.get("/ready")
    assert r.status_code == 200
    body = r.json()
    assert body["database_ready"] is True
    assert body["redis_ready"] is True


def test_submit_fetch_list_and_stats_persistence(client: TestClient) -> None:
    resp = client.post(
        "/api/v1/jobs",
        headers={"Idempotency-Key": "api-idem-100"},
        json={
            "task_type": "report_export",
            "payload": {"report_name": "weekly_summary", "rows": 120},
            "max_retries": 2,
            "retry_delay_seconds": 1,
        },
    )
    assert resp.status_code == 201
    created = resp.json()
    assert created["deduplicated"] is False
    job_id = created["job"]["id"]
    assert created["job"]["status"] == "PENDING"

    # Duplicate submission returns 200 with deduplicated=True
    dup = client.post(
        "/api/v1/jobs",
        headers={"Idempotency-Key": "api-idem-100"},
        json={
            "task_type": "report_export",
            "payload": {"report_name": "weekly_summary", "rows": 120},
            "max_retries": 2,
            "retry_delay_seconds": 1,
        },
    )
    assert dup.status_code == 200
    assert dup.json()["deduplicated"] is True
    assert dup.json()["job"]["id"] == job_id

    # Conflicting payload with same idempotency key returns 409
    conflict = client.post(
        "/api/v1/jobs",
        headers={"Idempotency-Key": "api-idem-100"},
        json={"task_type": "report_export", "payload": {"report_name": "different", "rows": 5}},
    )
    assert conflict.status_code == 409

    fetched = client.get(f"/api/v1/jobs/{job_id}")
    assert fetched.status_code == 200
    assert fetched.json()["task_type"] == "report_export"

    listing = client.get("/api/v1/jobs?status=PENDING")
    assert listing.status_code == 200
    assert listing.json()["total"] == 1

    stats = client.get("/api/v1/jobs/stats")
    assert stats.status_code == 200
    assert stats.json()["pending_jobs"] == 1
    assert stats.json()["queue_depths"]["pending"] == 1


def test_missing_job_returns_404_and_invalid_payload_returns_422(client: TestClient) -> None:
    assert client.get("/api/v1/jobs/nonexistent-id").status_code == 404
    bad = client.post("/api/v1/jobs", json={"task_type": "unknown", "payload": {}})
    assert bad.status_code == 422

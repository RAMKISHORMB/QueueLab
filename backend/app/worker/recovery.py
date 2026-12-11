"""Safe orphaned in-flight job detection and crash recovery service."""

from __future__ import annotations

import logging
from datetime import datetime, timedelta, timezone
from typing import Dict, Optional

from sqlalchemy import update
from sqlalchemy.orm import Session, sessionmaker

from app.db.models import Job, JobExecutionLog, JobStatus, utcnow
from app.queue.redis_queue import RedisJobQueue

logger = logging.getLogger("queuelab.recovery")


def _as_utc(dt: Optional[datetime]) -> Optional[datetime]:
    if dt is None:
        return None
    if dt.tzinfo is None:
        return dt.replace(tzinfo=timezone.utc)
    return dt.astimezone(timezone.utc)


class OrphanRecoveryService:
    """Recovers stale PROCESSING jobs left in Redis/PostgreSQL after ungraceful worker crashes.

    Delivery semantics:
    - Provides at-least-once recovery using a short-lived Redis lock + optimistic atomic SQL
      transitions (`WHERE status = 'PROCESSING'`).
    - Never re-enqueues jobs already marked COMPLETED or FAILED.
    """

    def __init__(
        self,
        session_factory: sessionmaker[Session],
        queue: RedisJobQueue,
        stale_timeout_sec: int = 30,
        worker_id: str = "recovery-sweeper",
    ) -> None:
        self.session_factory = session_factory
        self.queue = queue
        self.stale_timeout_sec = stale_timeout_sec
        self.worker_id = worker_id

    def recover_stale_jobs(self, now: Optional[datetime] = None) -> Dict[str, int]:
        """Scan in-flight Redis processing list and DB PROCESSING rows for stale orphans."""
        summary = {"requeued": 0, "failed_dlq": 0, "cleaned_terminal": 0, "skipped_active": 0}
        if not self.queue.acquire_recovery_lock(self.worker_id, ttl_sec=10):
            return summary

        current_time = _as_utc(now) or utcnow()
        cutoff = current_time - timedelta(seconds=self.stale_timeout_sec)
        db = self.session_factory()
        try:
            processing_ids = list(dict.fromkeys(self.queue.list_processing_jobs()))
            seen_ids = set(processing_ids)

            for job_id in processing_ids:
                self._evaluate_redis_processing_item(db, job_id, current_time, cutoff, summary)

            # Fallback DB scan for stale PROCESSING jobs absent from Redis processing list
            stale_db_jobs = (
                db.query(Job)
                .filter(Job.status == JobStatus.PROCESSING.value)
                .all()
            )
            for job in stale_db_jobs:
                if job.id in seen_ids:
                    continue
                ref_ts = _as_utc(job.last_heartbeat_at or job.processing_started_at or job.started_at or job.updated_at)
                if ref_ts and ref_ts <= cutoff:
                    if not self.queue.is_pending_or_retry_scheduled(job.id):
                        self._recover_or_fail_job(db, job, current_time, from_redis_processing=False, summary=summary)
                else:
                    summary["skipped_active"] += 1

            return summary
        finally:
            db.close()
            self.queue.release_recovery_lock(self.worker_id)

    def _evaluate_redis_processing_item(
        self,
        db: Session,
        job_id: str,
        current_time: datetime,
        cutoff: datetime,
        summary: Dict[str, int],
    ) -> None:
        job = db.get(Job, job_id)
        if job is None or job.status in (JobStatus.COMPLETED.value, JobStatus.FAILED.value):
            self.queue.ack(job_id)
            summary["cleaned_terminal"] += 1
            return

        if job.status == JobStatus.PENDING.value:
            # DB already reset to PENDING; only re-enqueue if not already pending/retry-scheduled
            if self.queue.is_pending_or_retry_scheduled(job_id):
                self.queue.ack(job_id)
                summary["cleaned_terminal"] += 1
            else:
                meta = self.queue.get_processing_meta(job_id)
                if meta is None or meta[1] <= cutoff.timestamp():
                    self.queue.requeue_from_processing(job_id)
                    summary["requeued"] += 1
                else:
                    summary["skipped_active"] += 1
            return

        # Job is PROCESSING: check DB heartbeat/start timestamp first, then Redis metadata
        ref_dt = _as_utc(job.last_heartbeat_at or job.processing_started_at or job.started_at or job.updated_at)
        meta = self.queue.get_processing_meta(job_id)
        is_stale = False
        if ref_dt is not None and ref_dt <= cutoff:
            is_stale = True
        elif ref_dt is None and (meta is None or meta[1] <= cutoff.timestamp()):
            is_stale = True

        if not is_stale:
            summary["skipped_active"] += 1
            return

        self._recover_or_fail_job(db, job, current_time, from_redis_processing=True, summary=summary)

    def _recover_or_fail_job(
        self,
        db: Session,
        job: Job,
        current_time: datetime,
        from_redis_processing: bool,
        summary: Dict[str, int],
    ) -> None:
        if job.attempt_count <= job.max_retries:
            stmt = (
                update(Job)
                .where(Job.id == job.id, Job.status == JobStatus.PROCESSING.value)
                .values(
                    status=JobStatus.PENDING.value,
                    error_message="Recovered stale PROCESSING job after worker crash/timeout.",
                    processing_started_at=None,
                    last_heartbeat_at=None,
                    next_retry_at=None,
                    updated_at=current_time,
                )
            )
            res = db.execute(stmt)
            if res.rowcount != 1:
                db.rollback()
                return
            db.add(
                JobExecutionLog(
                    job_id=job.id,
                    attempt_number=max(job.attempt_count, 1),
                    worker_id=self.worker_id,
                    outcome="ORPHAN_RECOVERED",
                    duration_ms=0.0,
                    error_message="Recovered stale in-flight job after ungraceful worker exit.",
                )
            )
            db.commit()
            if from_redis_processing:
                self.queue.requeue_from_processing(job.id)
            else:
                self.queue.enqueue(job.id)
            summary["requeued"] += 1
            logger.warning(
                "Recovered orphaned PROCESSING job",
                extra={"job_id": job.id, "attempt": job.attempt_count, "worker_id": self.worker_id},
            )
        else:
            stmt = (
                update(Job)
                .where(Job.id == job.id, Job.status == JobStatus.PROCESSING.value)
                .values(
                    status=JobStatus.FAILED.value,
                    error_message="Worker crashed on final attempt; retry budget exhausted.",
                    processing_started_at=None,
                    last_heartbeat_at=None,
                    completed_at=current_time,
                    updated_at=current_time,
                )
            )
            res = db.execute(stmt)
            if res.rowcount != 1:
                db.rollback()
                return
            db.add(
                JobExecutionLog(
                    job_id=job.id,
                    attempt_number=max(job.attempt_count, 1),
                    worker_id=self.worker_id,
                    outcome="FAILED",
                    duration_ms=0.0,
                    error_message="Orphaned job exhausted max_retries during crash recovery.",
                )
            )
            db.commit()
            self.queue.move_to_dlq(job.id)
            summary["failed_dlq"] += 1
            logger.error(
                "Orphaned job moved to DLQ after exhausting max_retries",
                extra={"job_id": job.id, "attempt": job.attempt_count, "worker_id": self.worker_id},
            )

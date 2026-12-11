"""Independent QueueLab worker process with exponential retry scheduling and graceful shutdown."""

from __future__ import annotations

import os
import signal
import socket
import threading
import time
from datetime import datetime, timedelta, timezone
from typing import Callable, Optional

from sqlalchemy.orm import Session, sessionmaker

from app.core.config import get_settings
from app.core.logging import configure_logging
from app.db.models import Base, Job, JobExecutionLog, JobStatus, utcnow
from app.db.session import SessionLocal, engine
from app.queue.redis_queue import RedisJobQueue
from app.services.handlers import execute_task_handler

logger = configure_logging("queuelab.worker")


class JobWorker:
    """Consumes queued jobs from Redis, runs handlers, persists state, and schedules retries."""

    def __init__(
        self,
        session_factory: sessionmaker[Session],
        queue: RedisJobQueue,
        worker_id: Optional[str] = None,
        poll_timeout_sec: int = 2,
        handler_fn: Callable[[str, dict, int], dict] = execute_task_handler,
    ) -> None:
        settings = get_settings()
        self.session_factory = session_factory
        self.queue = queue
        self.worker_id = worker_id or f"{settings.worker_id}-{socket.gethostname()}-{os.getpid()}"
        self.poll_timeout_sec = poll_timeout_sec
        self.handler_fn = handler_fn
        self.shutdown_event = threading.Event()
        self.active_job_id: Optional[str] = None

    def request_shutdown(self, signum: Optional[int] = None, _frame: object = None) -> None:
        logger.info(
            "Graceful shutdown requested",
            extra={"worker_id": self.worker_id, "status": f"signal_{signum}" if signum else "manual"},
        )
        self.shutdown_event.set()

    def process_job(self, job_id: str) -> str:
        """Process a single claimed job ID and return its resulting status."""
        self.active_job_id = job_id
        db = self.session_factory()
        try:
            job = db.get(Job, job_id)
            if job is None:
                logger.warning("Claimed job missing in DB; acknowledging", extra={"job_id": job_id})
                self.queue.ack(job_id)
                return "MISSING"

            job.status = JobStatus.PROCESSING.value
            job.attempt_count += 1
            job.worker_id = self.worker_id
            job.started_at = job.started_at or utcnow()
            job.next_retry_at = None
            db.commit()

            current_attempt = job.attempt_count
            logger.info(
                "Processing job attempt",
                extra={
                    "job_id": job.id,
                    "task_type": job.task_type,
                    "status": job.status,
                    "attempt": current_attempt,
                    "worker_id": self.worker_id,
                },
            )

            t0 = time.perf_counter()
            try:
                result = self.handler_fn(job.task_type, job.payload, current_attempt)
                duration_ms = round((time.perf_counter() - t0) * 1000.0, 2)

                job.status = JobStatus.COMPLETED.value
                job.result = result
                job.error_message = None
                job.completed_at = utcnow()
                db.add(
                    JobExecutionLog(
                        job_id=job.id,
                        attempt_number=current_attempt,
                        worker_id=self.worker_id,
                        outcome="COMPLETED",
                        duration_ms=duration_ms,
                    )
                )
                db.commit()
                self.queue.ack(job.id)
                logger.info(
                    "Job completed",
                    extra={
                        "job_id": job.id,
                        "status": job.status,
                        "attempt": current_attempt,
                        "worker_id": self.worker_id,
                    },
                )
                return JobStatus.COMPLETED.value

            except Exception as exc:
                duration_ms = round((time.perf_counter() - t0) * 1000.0, 2)
                err_text = str(exc)

                if current_attempt <= job.max_retries:
                    delay_sec = job.retry_delay_seconds * (2 ** (current_attempt - 1))
                    retry_at = datetime.now(timezone.utc) + timedelta(seconds=delay_sec)
                    job.status = JobStatus.PENDING.value
                    job.error_message = err_text
                    job.next_retry_at = retry_at
                    db.add(
                        JobExecutionLog(
                            job_id=job.id,
                            attempt_number=current_attempt,
                            worker_id=self.worker_id,
                            outcome="RETRY_SCHEDULED",
                            duration_ms=duration_ms,
                            error_message=err_text,
                        )
                    )
                    db.commit()
                    self.queue.schedule_retry(job.id, retry_at.timestamp())
                    logger.warning(
                        "Job failed; retry scheduled",
                        extra={
                            "job_id": job.id,
                            "status": "RETRY_SCHEDULED",
                            "attempt": current_attempt,
                            "worker_id": self.worker_id,
                        },
                    )
                    return "RETRY_SCHEDULED"

                job.status = JobStatus.FAILED.value
                job.error_message = err_text
                job.next_retry_at = None
                job.completed_at = utcnow()
                db.add(
                    JobExecutionLog(
                        job_id=job.id,
                        attempt_number=current_attempt,
                        worker_id=self.worker_id,
                        outcome="FAILED",
                        duration_ms=duration_ms,
                        error_message=err_text,
                    )
                )
                db.commit()
                self.queue.move_to_dlq(job.id)
                logger.error(
                    "Job permanently failed after max retries",
                    extra={
                        "job_id": job.id,
                        "status": job.status,
                        "attempt": current_attempt,
                        "worker_id": self.worker_id,
                    },
                )
                return JobStatus.FAILED.value
        finally:
            self.active_job_id = None
            db.close()

    def run_once(self) -> Optional[str]:
        """Promote any due retries, claim at most one job, and process it."""
        self.queue.promote_due_retries()
        job_id = self.queue.claim(timeout_sec=self.poll_timeout_sec)
        if not job_id:
            return None
        if self.shutdown_event.is_set():
            self.queue.requeue_from_processing(job_id)
            return None
        return self.process_job(job_id)

    def run_forever(self) -> None:
        logger.info("Worker loop started", extra={"worker_id": self.worker_id})
        while not self.shutdown_event.is_set():
            try:
                self.run_once()
            except Exception as exc:
                logger.exception("Worker iteration error: %s", exc, extra={"worker_id": self.worker_id})
                self.shutdown_event.wait(timeout=1.0)
        logger.info("Worker stopped cleanly", extra={"worker_id": self.worker_id})


def main() -> None:
    Base.metadata.create_all(bind=engine)
    settings = get_settings()
    queue = RedisJobQueue()
    worker = JobWorker(
        session_factory=SessionLocal,
        queue=queue,
        poll_timeout_sec=settings.worker_poll_timeout_sec,
    )
    signal.signal(signal.SIGINT, worker.request_shutdown)
    signal.signal(signal.SIGTERM, worker.request_shutdown)
    worker.run_forever()


if __name__ == "__main__":
    main()

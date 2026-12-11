"""Redis-backed reliable job queue with processing list, retry ZSET, and dead-letter queue."""

from __future__ import annotations

import time
from typing import Dict, Optional

import redis

from app.core.config import get_settings


class RedisJobQueue:
    """Reliable Redis queue using pending list, in-flight processing list, retry ZSET, and DLQ."""

    def __init__(
        self,
        client: Optional[redis.Redis] = None,
        pending_key: Optional[str] = None,
        processing_key: Optional[str] = None,
        retry_key: Optional[str] = None,
        dlq_key: Optional[str] = None,
    ) -> None:
        settings = get_settings()
        self.client: redis.Redis = client or redis.Redis.from_url(
            settings.redis_url,
            decode_responses=True,
            socket_connect_timeout=2,
            socket_timeout=5,
        )
        self.pending_key = pending_key or settings.redis_queue_name
        self.processing_key = processing_key or settings.redis_processing_queue_name
        self.retry_key = retry_key or settings.redis_retry_zset_name
        self.dlq_key = dlq_key or settings.redis_dlq_name

    def ping(self) -> bool:
        try:
            return bool(self.client.ping())
        except redis.RedisError:
            return False

    def enqueue(self, job_id: str) -> None:
        self.client.lpush(self.pending_key, job_id)

    def claim(self, timeout_sec: int = 2) -> Optional[str]:
        """Atomically pop oldest pending job and move it to the processing list."""
        job_id = self.client.brpoplpush(self.pending_key, self.processing_key, timeout=timeout_sec)
        if isinstance(job_id, bytes):
            return job_id.decode("utf-8")
        return job_id

    def ack(self, job_id: str) -> int:
        """Remove job_id from in-flight processing list after DB persistence."""
        return int(self.client.lrem(self.processing_key, 0, job_id))

    def requeue_from_processing(self, job_id: str) -> None:
        """Return an unfinished job from processing back to pending during graceful shutdown."""
        pipe = self.client.pipeline()
        pipe.lrem(self.processing_key, 0, job_id)
        pipe.rpush(self.pending_key, job_id)
        pipe.execute()

    def schedule_retry(self, job_id: str, run_at_epoch: float) -> None:
        """Remove from processing and schedule delayed retry in Redis sorted set."""
        pipe = self.client.pipeline()
        pipe.lrem(self.processing_key, 0, job_id)
        pipe.zadd(self.retry_key, {job_id: run_at_epoch})
        pipe.execute()

    def promote_due_retries(self, now_epoch: Optional[float] = None, limit: int = 50) -> int:
        """Move due retry jobs from ZSET back into the pending queue."""
        now = now_epoch if now_epoch is not None else time.time()
        due_ids = self.client.zrangebyscore(self.retry_key, "-inf", now, start=0, num=limit)
        promoted = 0
        for raw_id in due_ids:
            job_id = raw_id.decode("utf-8") if isinstance(raw_id, bytes) else str(raw_id)
            removed = self.client.zrem(self.retry_key, job_id)
            if removed:
                self.client.lpush(self.pending_key, job_id)
                promoted += 1
        return promoted

    def move_to_dlq(self, job_id: str) -> None:
        """Move permanently failed job from processing list to Dead-Letter Queue."""
        pipe = self.client.pipeline()
        pipe.lrem(self.processing_key, 0, job_id)
        pipe.lpush(self.dlq_key, job_id)
        pipe.execute()

    def queue_depths(self) -> Dict[str, int]:
        return {
            "pending": int(self.client.llen(self.pending_key)),
            "processing": int(self.client.llen(self.processing_key)),
            "retry_scheduled": int(self.client.zcard(self.retry_key)),
            "dead_letter": int(self.client.llen(self.dlq_key)),
        }

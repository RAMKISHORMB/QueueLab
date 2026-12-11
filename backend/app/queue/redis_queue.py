"""Redis-backed reliable job queue with in-flight metadata, retry ZSET, and dead-letter queue."""

from __future__ import annotations

import time
from typing import Dict, List, Optional, Tuple

import redis

from app.core.config import get_settings


class RedisJobQueue:
    """Reliable Redis queue using pending list, in-flight processing list, retry ZSET, and DLQ."""

    def __init__(
        self,
        client: Optional[redis.Redis] = None,
        pending_key: Optional[str] = None,
        processing_key: Optional[str] = None,
        processing_meta_key: Optional[str] = None,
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
        self.processing_meta_key = processing_meta_key or settings.redis_processing_meta_name
        self.retry_key = retry_key or settings.redis_retry_zset_name
        self.dlq_key = dlq_key or settings.redis_dlq_name
        self.recovery_lock_key = f"{self.processing_key}:recovery_lock"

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

    def mark_processing_meta(self, job_id: str, worker_id: str, timestamp: Optional[float] = None) -> None:
        """Record worker ownership and claim timestamp in Redis for orphan detection."""
        ts = timestamp if timestamp is not None else time.time()
        self.client.hset(self.processing_meta_key, job_id, f"{worker_id}|{ts:.6f}")

    def get_processing_meta(self, job_id: str) -> Optional[Tuple[str, float]]:
        raw = self.client.hget(self.processing_meta_key, job_id)
        if not raw:
            return None
        text = raw.decode("utf-8") if isinstance(raw, bytes) else str(raw)
        if "|" not in text:
            return None
        worker_id, ts_str = text.rsplit("|", 1)
        try:
            return worker_id, float(ts_str)
        except ValueError:
            return None

    def list_processing_jobs(self) -> List[str]:
        items = self.client.lrange(self.processing_key, 0, -1)
        return [i.decode("utf-8") if isinstance(i, bytes) else str(i) for i in items]

    def is_pending_or_retry_scheduled(self, job_id: str) -> bool:
        pending_items = [
            i.decode("utf-8") if isinstance(i, bytes) else str(i)
            for i in self.client.lrange(self.pending_key, 0, -1)
        ]
        if job_id in pending_items:
            return True
        return self.client.zscore(self.retry_key, job_id) is not None

    def acquire_recovery_lock(self, worker_id: str, ttl_sec: int = 10) -> bool:
        return bool(self.client.set(self.recovery_lock_key, worker_id, nx=True, ex=ttl_sec))

    def release_recovery_lock(self, worker_id: str) -> None:
        current = self.client.get(self.recovery_lock_key)
        val = current.decode("utf-8") if isinstance(current, bytes) else current
        if val == worker_id:
            self.client.delete(self.recovery_lock_key)

    def ack(self, job_id: str) -> int:
        """Remove job_id from in-flight processing list and metadata hash."""
        pipe = self.client.pipeline()
        pipe.lrem(self.processing_key, 0, job_id)
        pipe.hdel(self.processing_meta_key, job_id)
        results = pipe.execute()
        return int(results[0])

    def requeue_from_processing(self, job_id: str) -> None:
        """Return an unfinished or recovered job from processing back to pending."""
        pipe = self.client.pipeline()
        pipe.lrem(self.processing_key, 0, job_id)
        pipe.hdel(self.processing_meta_key, job_id)
        pipe.rpush(self.pending_key, job_id)
        pipe.execute()

    def schedule_retry(self, job_id: str, run_at_epoch: float) -> None:
        """Remove from processing and schedule delayed retry in Redis sorted set."""
        pipe = self.client.pipeline()
        pipe.lrem(self.processing_key, 0, job_id)
        pipe.hdel(self.processing_meta_key, job_id)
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
        pipe.hdel(self.processing_meta_key, job_id)
        pipe.lpush(self.dlq_key, job_id)
        pipe.execute()

    def queue_depths(self) -> Dict[str, int]:
        return {
            "pending": int(self.client.llen(self.pending_key)),
            "processing": int(self.client.llen(self.processing_key)),
            "retry_scheduled": int(self.client.zcard(self.retry_key)),
            "dead_letter": int(self.client.llen(self.dlq_key)),
        }

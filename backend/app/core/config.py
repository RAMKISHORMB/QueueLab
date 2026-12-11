"""Environment-driven settings for QueueLab API and worker services."""

from __future__ import annotations

import os
from dataclasses import dataclass, field
from functools import lru_cache
from typing import List


@dataclass(frozen=True)
class Settings:
    env: str = os.getenv("QUEUELAB_ENV", "development")
    app_name: str = os.getenv("QUEUELAB_APP_NAME", "QueueLab")
    api_host: str = os.getenv("QUEUELAB_API_HOST", "0.0.0.0")
    api_port: int = int(os.getenv("QUEUELAB_API_PORT", "8100"))

    database_url: str = os.getenv(
        "DATABASE_URL",
        "postgresql+psycopg://queuelab:queuelab_dev_pass@localhost:5439/queuelab",
    )

    redis_url: str = os.getenv("REDIS_URL", "redis://localhost:6389/0")
    redis_queue_name: str = os.getenv("REDIS_QUEUE_NAME", "queuelab:jobs:pending")
    redis_processing_queue_name: str = os.getenv(
        "REDIS_PROCESSING_QUEUE_NAME",
        "queuelab:jobs:processing",
    )
    redis_processing_meta_name: str = os.getenv(
        "REDIS_PROCESSING_META_NAME",
        "queuelab:jobs:processing_meta",
    )
    redis_retry_zset_name: str = os.getenv("REDIS_RETRY_ZSET_NAME", "queuelab:jobs:retry")
    redis_dlq_name: str = os.getenv("REDIS_DLQ_NAME", "queuelab:jobs:dlq")

    default_max_retries: int = int(os.getenv("DEFAULT_MAX_RETRIES", "3"))
    retry_base_delay_sec: int = int(os.getenv("RETRY_BASE_DELAY_SEC", "2"))
    worker_poll_timeout_sec: int = int(os.getenv("WORKER_POLL_TIMEOUT_SEC", "2"))
    worker_shutdown_grace_sec: int = int(os.getenv("WORKER_SHUTDOWN_GRACE_SEC", "10"))
    worker_id: str = os.getenv("WORKER_CONCURRENCY_ID", "worker-01")
    processing_stale_timeout_sec: int = int(os.getenv("PROCESSING_STALE_TIMEOUT_SEC", "30"))
    recovery_interval_sec: int = int(os.getenv("RECOVERY_INTERVAL_SEC", "15"))

    api_key: str = os.getenv("QUEUELAB_API_KEY", "")
    cors_origins: List[str] = field(
        default_factory=lambda: [
            origin.strip()
            for origin in os.getenv(
                "CORS_ORIGINS",
                "http://localhost:3100,http://127.0.0.1:3100,http://localhost:5175,http://127.0.0.1:5175",
            ).split(",")
            if origin.strip()
        ]
    )


@lru_cache(maxsize=1)
def get_settings() -> Settings:
    return Settings()

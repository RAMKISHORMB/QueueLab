"""Pydantic v2 request and response schemas for QueueLab."""

from __future__ import annotations

import json
from datetime import datetime
from typing import Any, Dict, List, Literal, Optional

from pydantic import BaseModel, ConfigDict, Field, field_validator

MAX_PAYLOAD_BYTES = 65536
ALLOWED_TASK_TYPES = {
    "email_digest",
    "report_export",
    "webhook_dispatch",
    "data_transform",
    "flaky_task",
}


class JobSubmitRequest(BaseModel):
    task_type: str = Field(min_length=2, max_length=64)
    payload: Dict[str, Any] = Field(default_factory=dict)
    max_retries: Optional[int] = Field(default=None, ge=0, le=10)
    retry_delay_seconds: Optional[int] = Field(default=None, ge=1, le=300)
    idempotency_key: Optional[str] = Field(default=None, min_length=1, max_length=128)

    @field_validator("task_type")
    @classmethod
    def validate_task_type(cls, value: str) -> str:
        normalized = value.strip().lower()
        if normalized not in ALLOWED_TASK_TYPES:
            raise ValueError(
                f"Unsupported task_type '{value}'. Allowed: {sorted(ALLOWED_TASK_TYPES)}"
            )
        return normalized

    @field_validator("payload")
    @classmethod
    def validate_payload_size(cls, value: Dict[str, Any]) -> Dict[str, Any]:
        encoded = json.dumps(value, separators=(",", ":"), default=str).encode("utf-8")
        if len(encoded) > MAX_PAYLOAD_BYTES:
            raise ValueError(f"Payload exceeds maximum allowed size of {MAX_PAYLOAD_BYTES} bytes.")
        return value


class JobExecutionLogOut(BaseModel):
    model_config = ConfigDict(from_attributes=True)

    id: int
    attempt_number: int
    worker_id: str
    outcome: str
    duration_ms: float
    error_message: Optional[str]
    created_at: datetime


class JobOut(BaseModel):
    model_config = ConfigDict(from_attributes=True)

    id: str
    task_type: str
    payload: Dict[str, Any]
    idempotency_key: Optional[str]
    status: Literal["PENDING", "PROCESSING", "COMPLETED", "FAILED"]
    attempt_count: int
    max_retries: int
    retry_delay_seconds: int
    next_retry_at: Optional[datetime]
    result: Optional[Dict[str, Any]]
    error_message: Optional[str]
    worker_id: Optional[str]
    created_at: datetime
    updated_at: datetime
    started_at: Optional[datetime]
    processing_started_at: Optional[datetime] = None
    last_heartbeat_at: Optional[datetime] = None
    completed_at: Optional[datetime]
    execution_logs: List[JobExecutionLogOut] = Field(default_factory=list)


class JobSubmitResponse(BaseModel):
    job: JobOut
    deduplicated: bool = False


class JobListResponse(BaseModel):
    total: int
    items: List[JobOut]


class JobStatsResponse(BaseModel):
    total_jobs: int
    pending_jobs: int
    processing_jobs: int
    completed_jobs: int
    failed_jobs: int
    queue_depths: Dict[str, int]


class HealthResponse(BaseModel):
    status: str
    service: str
    environment: str
    timestamp: datetime


class ReadinessResponse(BaseModel):
    status: str
    database_ready: bool
    redis_ready: bool
    queue_depths: Dict[str, int]
    timestamp: datetime

"""Deterministic background task handlers executed by QueueLab workers."""

from __future__ import annotations

import hashlib
import time
from typing import Any, Callable, Dict


class TaskExecutionError(RuntimeError):
    """Raised when a background job handler encounters a failure."""


def _handle_email_digest(payload: Dict[str, Any], _attempt: int) -> Dict[str, Any]:
    recipient = str(payload.get("recipient", "team@example.com"))
    items = payload.get("items", ["system_summary"])
    if payload.get("simulate_error"):
        raise TaskExecutionError("SMTP relay rejected message (simulated transient error).")
    time.sleep(min(float(payload.get("delay_ms", 40)) / 1000.0, 2.0))
    return {
        "delivered_to": recipient,
        "item_count": len(items) if isinstance(items, list) else 1,
        "digest_id": hashlib.sha256(f"{recipient}:{items}".encode("utf-8")).hexdigest()[:12],
    }


def _handle_report_export(payload: Dict[str, Any], _attempt: int) -> Dict[str, Any]:
    report_name = str(payload.get("report_name", "daily_metrics"))
    rows = int(payload.get("rows", 250))
    fmt = str(payload.get("format", "csv")).lower()
    if rows < 0:
        raise TaskExecutionError("Row count cannot be negative.")
    time.sleep(min(float(payload.get("delay_ms", 60)) / 1000.0, 2.0))
    return {
        "artifact": f"{report_name}.{fmt}",
        "rows_exported": rows,
        "checksum": hashlib.md5(f"{report_name}:{rows}:{fmt}".encode("utf-8")).hexdigest()[:10],
    }


def _handle_webhook_dispatch(payload: Dict[str, Any], _attempt: int) -> Dict[str, Any]:
    target = str(payload.get("target_url", "https://hooks.example.internal/events"))
    if payload.get("force_fail"):
        raise TaskExecutionError(f"Webhook endpoint {target} returned HTTP 503.")
    time.sleep(min(float(payload.get("delay_ms", 35)) / 1000.0, 2.0))
    return {"target_url": target, "http_status": 202, "accepted": True}


def _handle_data_transform(payload: Dict[str, Any], _attempt: int) -> Dict[str, Any]:
    records = payload.get("records", [])
    if not isinstance(records, list):
        raise TaskExecutionError("Payload 'records' must be a list.")
    normalized = [str(r).strip().upper() for r in records]
    return {"processed_count": len(normalized), "sample": normalized[:5]}


def _handle_flaky_task(payload: Dict[str, Any], attempt: int) -> Dict[str, Any]:
    """Fails for the first `fail_attempts` attempts, then succeeds (ideal for retry demos/tests)."""
    fail_attempts = int(payload.get("fail_attempts", 2))
    time.sleep(min(float(payload.get("delay_ms", 25)) / 1000.0, 1.0))
    if attempt <= fail_attempts:
        raise TaskExecutionError(
            f"Transient upstream failure on attempt {attempt} (configured fail_attempts={fail_attempts})."
        )
    return {"recovered_on_attempt": attempt, "fail_attempts": fail_attempts, "ok": True}


TASK_HANDLERS: Dict[str, Callable[[Dict[str, Any], int], Dict[str, Any]]] = {
    "email_digest": _handle_email_digest,
    "report_export": _handle_report_export,
    "webhook_dispatch": _handle_webhook_dispatch,
    "data_transform": _handle_data_transform,
    "flaky_task": _handle_flaky_task,
}


def execute_task_handler(task_type: str, payload: Dict[str, Any], attempt: int) -> Dict[str, Any]:
    handler = TASK_HANDLERS.get(task_type)
    if handler is None:
        raise TaskExecutionError(f"No handler registered for task_type '{task_type}'.")
    return handler(payload, attempt)

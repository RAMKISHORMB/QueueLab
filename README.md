# QueueLab — Distributed Asynchronous Job Processing System

![Python](https://img.shields.io/badge/Python-3.12-3776AB?logo=python&logoColor=white)
![FastAPI](https://img.shields.io/badge/FastAPI-REST_API-009688?logo=fastapi&logoColor=white)
![Redis](https://img.shields.io/badge/Redis-7_Reliable_Queue-DC382D?logo=redis&logoColor=white)
![PostgreSQL](https://img.shields.io/badge/PostgreSQL-16-4169E1?logo=postgresql&logoColor=white)
![Docker](https://img.shields.io/badge/Docker-Compose-2496ED?logo=docker&logoColor=white)
![React](https://img.shields.io/badge/React-18_TypeScript-61DAFB?logo=react&logoColor=black)
![License](https://img.shields.io/badge/License-MIT-10b981)

> **Scope Note:** QueueLab is an independently developed distributed asynchronous job-processing prototype built to demonstrate reliable queue mechanics, idempotent API design, database state persistence, retry scheduling, graceful worker shutdown, and containerized orchestration.

---

## Dashboard Preview

![QueueLab Live Dashboard](docs/screenshots/queuelab-dashboard.png)

*(Captured directly from the running Docker Compose stack serving PostgreSQL 16, Redis 7, FastAPI, an independent Python worker, and Nginx + React.)*

---

## Architecture Diagram

```mermaid
flowchart LR
    Client["Client / React UI (:3100)"] -->|HTTP /api/v1/jobs| API["FastAPI API Service (:8100)"]
    API -->|Idempotency Check & Metadata| PG[("PostgreSQL 16 (:5439)")]
    API -->|LPUSH pending| Redis[("Redis 7 (:6389)")]

    Worker["Independent Worker Service"] -->|BRPOPLPUSH pending -> processing| Redis
    Worker -->|Promote due retries (ZSET)| Redis
    Worker -->|Update Status & Attempt Logs| PG
    Worker -->|LREM processing / LPUSH dlq| Redis
```

---

## Technology Stack

| Component | Technology | Purpose |
| --- | --- | --- |
| **API Service** | Python 3.12, FastAPI, Pydantic v2 | Request validation, idempotent submission, status/stats endpoints, health/readiness |
| **Message Queue** | Redis 7 (`BRPOPLPUSH`, `ZSET`, `DLQ`) | Reliable in-flight tracking, delayed exponential retry scheduling, dead-letter queue |
| **Worker Service** | Standalone Python worker (`app.worker.runner`) | Independent job consumption, execution logging, `SIGINT`/`SIGTERM` graceful shutdown |
| **Database & Migrations** | PostgreSQL 16, SQLAlchemy 2.x, Alembic | Durable job lifecycle persistence, unique idempotency constraint, audit logs |
| **Frontend Console** | React 18, TypeScript, Vite, Tailwind CSS, Lucide | Live job counters, submission form, status filters, execution log inspection, retry button |
| **Containerization & CI** | Docker, Docker Compose, Nginx, Pytest, Ruff, ESLint, Vitest, GitHub Actions | Multi-service orchestration with health checks and automated CI verification |

### Queue & Worker Design Choice (Custom Redis Reliable Queue vs. Celery)

Rather than wrapping behavior inside Celery's opaque broker/backend abstractions, QueueLab implements an explicit **Redis reliable-queue + PostgreSQL state-machine worker**:
- **Atomic In-Flight Protection:** `BRPOPLPUSH` moves a job ID atomically from `queuelab:jobs:pending` to `queuelab:jobs:processing` so an unexpected crash never silently drops an unacknowledged job.
- **Delayed Exponential Retries:** Failed attempts with remaining budget are scheduled in a Redis sorted set (`queuelab:jobs:retry`) scored by Unix epoch timestamp and promoted cleanly when due.
- **Dead-Letter Isolation:** Jobs exceeding `max_retries` are marked `FAILED` in PostgreSQL and pushed to `queuelab:jobs:dlq` for operator inspection or manual retry (`POST /api/v1/jobs/{id}/retry`).

---

## Service Responsibilities

1. **`api` (`backend/app/api/routes.py`, `main.py`):** Validates input payloads, enforces `Idempotency-Key` uniqueness and payload-hash consistency, persists initial `PENDING` metadata to PostgreSQL, enqueues job IDs to Redis, and exposes `/health`, `/ready`, `/api/v1/jobs`, and `/api/v1/jobs/stats`.
2. **`worker` (`backend/app/worker/runner.py`):** Polls Redis for due retries and pending jobs, transitions jobs through `PROCESSING` -> `COMPLETED` / retry `PENDING` / terminal `FAILED`, appends per-attempt `JobExecutionLog` rows, and listens for `SIGINT`/`SIGTERM` to finish any active job cleanly without claiming new work.
3. **`postgres`:** Source of truth for job status, `idempotency_key` uniqueness, payloads, results, errors, and attempt audit trails (`alembic upgrade head`).
4. **`redis`:** Fast in-memory broker managing `pending`, `processing`, `retry` (`ZSET`), and `dlq` structures with AOF persistence enabled.
5. **`frontend` (`frontend/src/`):** Serves the compiled React SPA via Nginx and reverse-proxies `/api/`, `/health`, and `/ready` to the `api` container.

---

## Job Lifecycle

```mermaid
stateDiagram-v2
    [*] --> PENDING : POST /api/v1/jobs (persisted + LPUSH)
    PENDING --> PROCESSING : Worker claims via BRPOPLPUSH
    PROCESSING --> COMPLETED : Handler succeeds (LREM processing)
    PROCESSING --> PENDING : Handler fails & attempt <= max_retries (ZADD retry ZSET)
    PROCESSING --> FAILED : Attempt > max_retries (LPUSH dlq)
    FAILED --> PENDING : POST /api/v1/jobs/{id}/retry (manual operator retry)
```

---

## Retry & Idempotency Design

### Idempotency Protection
- Callers may pass `Idempotency-Key` as an HTTP header or in the JSON request body.
- QueueLab computes a canonical SHA-256 `payload_hash` over `(task_type, payload)` and stores `idempotency_key` with a **database `UNIQUE` index**.
- **Exact duplicate (`same key + same payload_hash`):** Returns `HTTP 200 OK` with `deduplicated: true` and the existing job record—never enqueueing duplicate work in Redis.
- **Conflicting reuse (`same key + different payload_hash`):** Returns `HTTP 409 Conflict` to protect against accidental key reuse.

### Retry & Backoff Policy
- Each job configures `max_retries` (`0..10`, default `3`) and `retry_delay_seconds` (`1..300`, default `2`).
- On failure with `attempt_count <= max_retries`, delay follows exponential backoff: `retry_delay_seconds * 2^(attempt_count - 1)`.
- Every attempt creates an immutable `job_execution_logs` record (`attempt_number`, `worker_id`, `outcome`, `duration_ms`, `error_message`).

---

## API Documentation

| Method | Endpoint | Description |
| --- | --- | --- |
| `GET` | `/health` | Liveness probe returning service status |
| `GET` | `/ready` | Readiness probe checking PostgreSQL (`SELECT 1`), Redis (`PING`), and queue depths |
| `POST` | `/api/v1/jobs` | Submit a background job (supports `Idempotency-Key` header) |
| `GET` | `/api/v1/jobs` | List jobs with optional `?status=` and `?task_type=` filters |
| `GET` | `/api/v1/jobs/stats` | Aggregate counts (`total`, `pending`, `processing`, `completed`, `failed`) + Redis depths |
| `GET` | `/api/v1/jobs/{job_id}` | Fetch job metadata, result/error, and attempt audit logs |
| `POST` | `/api/v1/jobs/{job_id}/retry` | Manually re-queue a `FAILED` job |

### Example Requests

```bash
# Submit job with idempotency key
curl -X POST http://127.0.0.1:8100/api/v1/jobs \
  -H "Content-Type: application/json" \
  -H "Idempotency-Key: digest-2026-001" \
  -d '{
    "task_type": "email_digest",
    "payload": {"recipient": "eng@example.com", "items": ["build_ok"]},
    "max_retries": 3,
    "retry_delay_seconds": 2
  }'

# Check readiness
curl http://127.0.0.1:8100/ready

# Inspect job & attempt logs
curl http://127.0.0.1:8100/api/v1/jobs/<job_id>
```

Allowed built-in `task_type` values: `email_digest`, `report_export`, `webhook_dispatch`, `data_transform`, `flaky_task`.

---

## Local & Docker Deployment Instructions

### Option A: Full Multi-Container Stack (Recommended)

```bash
cp .env.example .env
docker compose up --build -d
docker compose ps
```

Services exposed on host:
- **Dashboard:** `http://127.0.0.1:3100`
- **API & Swagger Docs:** `http://127.0.0.1:8100/docs`
- **PostgreSQL:** `127.0.0.1:5439`
- **Redis:** `127.0.0.1:6389`

### Option B: Local Python + Vite Development (Windows CMD)

```cmd
python -m venv .venv
.venv\Scripts\activate.bat
pip install -r backend\requirements.txt

set DATABASE_URL=postgresql+psycopg://queuelab:queuelab_dev_pass@localhost:5439/queuelab
set REDIS_URL=redis://localhost:6389/0
set PYTHONPATH=backend

cd backend
alembic upgrade head
uvicorn app.main:app --host 127.0.0.1 --port 8100

REM Separate terminal for independent worker:
python -m app.worker.runner

REM Separate terminal for React dashboard:
cd ..\frontend
npm install
npm run dev
```

---

## Testing & Verification Results

### Run Automated Suites

```bash
# Backend unit, API integration, and retry/shutdown tests
pytest backend/tests -v

# Python linter
ruff check backend/app backend/tests backend/alembic

# Frontend unit tests, ESLint, and production build
cd frontend
npm test
npm run lint
npm run build
```

### Verified Measurements (Actually Executed)

- **Backend Pytest (Windows `.venv` with `fakeredis` + SQLite, and Linux `queuelab-api` Docker container):** `9 passed` covering Redis queue `LPUSH`/`BRPOPLPUSH`/retry ZSET promotion, idempotency deduplication and `409 Conflict` mismatch detection, schema rejection (`422`), `404` lookup, `flaky_task` 3-attempt exponential retry recovery, `max_retries` exhaustion to DLQ + manual retry, and graceful worker shutdown requeueing.
- **Python Ruff:** `All checks passed` (`0` errors).
- **Frontend Vitest / ESLint / Vite Build:** `1 passed` (`App.test.tsx`), `0` ESLint warnings/errors, `tsc -b && vite build` succeeded.
- **Docker Compose Live E2E (`postgres:16-alpine`, `redis:7-alpine`, `api`, `worker`, `frontend`):**
  - All 5 containers started and passed Docker health checks.
  - `GET /ready` returned `200 OK` (`database_ready: true`, `redis_ready: true`).
  - Live `flaky_task` (`fail_attempts=2`, `max_retries=3`) executed `RETRY_SCHEDULED -> RETRY_SCHEDULED -> COMPLETED` across 3 attempts via Redis ZSET delay and persisted all 3 `JobExecutionLog` entries to PostgreSQL.
  - Live `webhook_dispatch` (`force_fail=true`, `max_retries=1`) exhausted retries to `FAILED` and routed to `queuelab:jobs:dlq` (`dead_letter: 1`).
  - `docker compose stop worker` logged `Graceful shutdown requested` (`signal_15`) followed by `Worker stopped cleanly`.

---

## Limitations & Future Improvements

- **Single-Worker Recovery Sweep:** While in-flight jobs stay on `queuelab:jobs:processing` during execution, an automatic startup orphan-reaper for jobs left in `PROCESSING` after a hard `SIGKILL` crash is not yet implemented.
- **Prototype Scale:** Designed and verified on a single-host Docker Compose setup; production scaling would add worker concurrency pools, Prometheus metrics (`/metrics`), and connection-pool tuning (e.g., PgBouncer).
- **Auth Scope:** Optional `X-API-Key` header protection (`QUEUELAB_API_KEY`) is provided for submission/retry routes rather than full multi-tenant RBAC/OAuth2.

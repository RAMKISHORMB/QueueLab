# QueueLab — Distributed Asynchronous Job Processing System

![Python](https://img.shields.io/badge/Python-3.12-3776AB?logo=python&logoColor=white)
![FastAPI](https://img.shields.io/badge/FastAPI-REST_API-009688?logo=fastapi&logoColor=white)
![Redis](https://img.shields.io/badge/Redis-7_Reliable_Queue-DC382D?logo=redis&logoColor=white)
![PostgreSQL](https://img.shields.io/badge/PostgreSQL-16-4169E1?logo=postgresql&logoColor=white)
![SQLAlchemy](https://img.shields.io/badge/SQLAlchemy-2.0-D71F00)
![Alembic](https://img.shields.io/badge/Alembic-Migrations-6BA81E)
![Docker](https://img.shields.io/badge/Docker-Compose-2496ED?logo=docker&logoColor=white)
![React](https://img.shields.io/badge/React-18_TypeScript-61DAFB?logo=react&logoColor=black)
![License](https://img.shields.io/badge/License-MIT-10b981)

---

## 1. Project Overview

**QueueLab** is an independently developed distributed asynchronous job-processing prototype built with **FastAPI**, **Redis**, **PostgreSQL**, **SQLAlchemy + Alembic**, an independent Python worker service, **Docker Compose**, and a **React + TypeScript** monitoring dashboard.

It demonstrates core backend reliability patterns: producer/consumer decoupling, idempotent job submission, exponential backoff retries, Dead-Letter Queue (DLQ) isolation, orphaned in-flight crash recovery, structured JSON logging, and graceful worker shutdown.

> **Honest Scope Note:** QueueLab is a single-host distributed systems prototype built for engineering evaluation and portfolio demonstration—it does not claim production-scale multi-region throughput or strict exactly-once execution.

---

## 2. Key Engineering Highlights

- **Atomic Queue Claiming (`BRPOPLPUSH`):** Workers claim jobs atomically from `queuelab:jobs:pending` into `queuelab:jobs:processing` rather than destructive `RPOP`.
- **Delayed Exponential Retries (`ZSET`):** Failed attempts with remaining budget schedule non-blocking delayed retries in `queuelab:jobs:retry` (`retry_delay_seconds * 2^(attempt - 1)`).
- **Orphaned In-Flight Crash Recovery:** Startup and periodic sweeper (`OrphanRecoveryService`) detects stale `PROCESSING` jobs left by crashed workers using Redis locks (`NX EX`) + optimistic atomic SQL `UPDATE ... WHERE status='PROCESSING'` transitions.
- **Idempotency & Payload Conflict Detection:** Unique DB `idempotency_key` combined with canonical SHA-256 `payload_hash` returns `200 OK (deduplicated: true)` on exact replay and `409 Conflict` on mismatched payload reuse.
- **Container & API Security:** Non-root backend Docker user (`uid 10001`), `no-new-privileges:true`, `64 KB` payload bounds, task allowlist validation, and sanitized HTTP 503 responses.

---

## 3. Architecture Diagram

```mermaid
flowchart LR
    Client["Client / React UI (:3100)"] -->|HTTP /api/v1/jobs| API["FastAPI API Service (:8100)"]
    API -->|Idempotency Check & Metadata| PG[("PostgreSQL 16 (:5439)")]
    API -->|LPUSH pending| Redis[("Redis 7 (:6389)")]

    Worker["Independent Worker Service"] -->|BRPOPLPUSH pending -> processing| Redis
    Worker -->|Promote due retries (ZSET)| Redis
    Worker -->|Recover stale orphans (Lock + Heartbeat)| Redis
    Worker -->|Atomic State & Attempt Logs| PG
    Worker -->|LREM processing / LPUSH dlq| Redis
```

---

## 4. Service Architecture & Responsibilities

| Service | Code Location | Responsibility |
| --- | --- | --- |
| **API (`api`)** | `backend/app/api/`, `services/job_service.py` | Input validation, idempotency enforcement, PostgreSQL persistence, Redis enqueueing, `/health` & `/ready` probes |
| **Worker (`worker`)** | `backend/app/worker/runner.py`, `recovery.py` | Consumes jobs via `BRPOPLPUSH`, executes handlers, logs attempts, schedules retries, runs orphan recovery, handles `SIGINT`/`SIGTERM` |
| **Broker (`redis`)** | `backend/app/queue/redis_queue.py` | Pending list, in-flight processing list + metadata hash, retry `ZSET`, recovery lock, and DLQ list |
| **Database (`postgres`)** | `backend/app/db/`, `backend/alembic/` | Authoritative job state, `idempotency_key` uniqueness, and per-attempt `job_execution_logs` |
| **Console (`frontend`)** | `frontend/src/`, `frontend/nginx.conf` | React + TypeScript live monitoring dashboard proxying `/api/`, `/health`, `/ready` via Nginx |

---

## 5. Job Lifecycle Diagram

```mermaid
stateDiagram-v2
    [*] --> PENDING : POST /api/v1/jobs (persisted + LPUSH)
    PENDING --> PROCESSING : Worker claims via BRPOPLPUSH
    PROCESSING --> COMPLETED : Handler succeeds (LREM processing)
    PROCESSING --> PENDING : Handler fails & attempt <= max_retries (ZADD retry ZSET)
    PROCESSING --> PENDING : Worker crash stale timeout (ORPHAN_RECOVERED)
    PROCESSING --> FAILED : Retry budget exhausted (LPUSH dlq)
    FAILED --> PENDING : POST /api/v1/jobs/{id}/retry (manual operator retry)
```

---

## 6. Redis Queue Design

QueueLab deliberately implements an explicit Redis data-structure pipeline instead of hiding queue state inside Celery:

| Redis Key | Data Structure | Purpose |
| --- | --- | --- |
| `queuelab:jobs:pending` | List | FIFO waiting queue (`LPUSH` producer, `BRPOPLPUSH` consumer) |
| `queuelab:jobs:processing` | List | In-flight jobs currently claimed by workers |
| `queuelab:jobs:processing_meta` | Hash | Maps `job_id -> "<worker_id>|<epoch_ts>"` for stale detection |
| `queuelab:jobs:retry` | Sorted Set (`ZSET`) | Delayed retries scored by Unix epoch `next_retry_at` |
| `queuelab:jobs:dlq` | List | Dead-letter queue for jobs exceeding `max_retries` |
| `queuelab:jobs:processing:recovery_lock` | String (`NX EX 10`) | Coordinates orphan sweeps across concurrent workers |

---

## 7. Retry & Dead-Letter Strategy

- Each job configures `max_retries` (`0..10`, default `3`) and `retry_delay_seconds` (`1..300`, default `2`).
- On handler exception with `attempt_count <= max_retries`, backoff delay is computed as `retry_delay_seconds * 2^(attempt_count - 1)`.
- When `attempt_count > max_retries`, the job transitions to terminal `FAILED`, moves from `processing` to `queuelab:jobs:dlq`, and records `outcome="FAILED"` in `job_execution_logs`. Operators can re-queue terminal jobs via `POST /api/v1/jobs/{id}/retry`.

---

## 8. Idempotency Design

- Callers may provide `Idempotency-Key` via HTTP header or JSON body.
- QueueLab hashes `(task_type, payload)` canonically with SHA-256 (`payload_hash`) and enforces a `UNIQUE` database index on `idempotency_key`.
- **Exact replay (`same key + same payload_hash`):** Returns `HTTP 200 OK` with `deduplicated: true` and the existing record without enqueueing duplicate Redis work.
- **Conflicting reuse (`same key + different payload_hash`):** Returns `HTTP 409 Conflict`.
- **Rollback on Enqueue Error:** If Redis `enqueue()` fails immediately after DB insert, the newly created un-queued `Job` row is rolled back so a subsequent retry with the same `Idempotency-Key` succeeds cleanly.

---

## 9. Crash Recovery Strategy & Delivery Guarantees

Implemented in [backend/app/worker/recovery.py](file:///C:/Users/mbram/OneDrive/Desktop/QueueLab/backend/app/worker/recovery.py):

1. **Detection:** On worker startup and every `RECOVERY_INTERVAL_SEC` (`15s`), a worker acquires `queuelab:jobs:processing:recovery_lock` and inspects `queuelab:jobs:processing` plus any PostgreSQL `PROCESSING` rows older than `PROCESSING_STALE_TIMEOUT_SEC` (`30s`).
2. **Terminal Safety:** Jobs already `COMPLETED` or `FAILED` in PostgreSQL are **never** re-enqueued; their stale Redis entry is cleanly acknowledged (`LREM`).
3. **Active Safety:** Live jobs whose `last_heartbeat_at` / `processing_started_at` is newer than `stale_timeout_sec` are left untouched.
4. **Atomic Recovery:** Eligible stale jobs use `UPDATE jobs SET status='PENDING' ... WHERE id=:id AND status='PROCESSING'`, log `ORPHAN_RECOVERED` in `job_execution_logs`, and move back to `pending` (or `FAILED` + `dlq` if `attempt_count > max_retries`).

> **Delivery Semantics:** QueueLab provides **at-least-once delivery** with submission idempotency and optimistic duplicate-recovery prevention. It does **not** guarantee strict exactly-once execution: if a worker crashes *after* executing an external side effect (such as sending an email) but *before* committing `COMPLETED` to PostgreSQL, recovery will re-execute that handler. Downstream handlers should therefore be idempotent where possible.

---

## 10. Database Schema

Managed via Alembic migrations in [backend/alembic/versions/](backend/alembic/versions/):

- **`jobs`:** `id` (UUID PK), `task_type`, `payload` (JSON), `payload_hash`, `idempotency_key` (unique), `status`, `attempt_count`, `max_retries`, `retry_delay_seconds`, `next_retry_at`, `result`, `error_message`, `worker_id`, `created_at`, `updated_at`, `started_at`, `processing_started_at`, `last_heartbeat_at`, `completed_at`.
- **`job_execution_logs`:** `id` (PK), `job_id` (FK -> `jobs.id` `ON DELETE CASCADE`), `attempt_number`, `worker_id`, `outcome` (`COMPLETED` | `RETRY_SCHEDULED` | `ORPHAN_RECOVERED` | `FAILED`), `duration_ms`, `error_message`, `created_at`.

---

## 11. API Endpoints

| Method | Endpoint | Description |
| --- | --- | --- |
| `GET` | `/health` | Liveness check returning service metadata |
| `GET` | `/ready` | Readiness check verifying PostgreSQL (`SELECT 1`), Redis (`PING`), and queue depths |
| `POST` | `/api/v1/jobs` | Enqueue job (`201` created, `200` deduplicated, `409` idempotency conflict, `422` invalid input) |
| `GET` | `/api/v1/jobs` | List jobs with optional `?status=` and `?task_type=` filters |
| `GET` | `/api/v1/jobs/stats` | Aggregate job status counts and Redis queue depths |
| `GET` | `/api/v1/jobs/{job_id}` | Fetch job metadata, result/error, and attempt audit logs |
| `POST` | `/api/v1/jobs/{job_id}/retry` | Manually re-queue a `FAILED` job (`409` if not `FAILED`) |

Allowed built-in `task_type` values: `email_digest`, `report_export`, `webhook_dispatch`, `data_transform`, `flaky_task`.

---

## 12. Technology Stack

- **Backend:** Python 3.12, FastAPI, Pydantic v2, SQLAlchemy 2.0, Alembic, Psycopg 3
- **Queue & Persistence:** Redis 7 (`redis-py`), PostgreSQL 16
- **Frontend:** React 18, TypeScript, Vite, Tailwind CSS, Lucide Icons
- **Testing & Quality:** Pytest, `fakeredis`, Ruff, Vitest, Testing Library, ESLint
- **Infrastructure:** Docker, Docker Compose, Nginx, GitHub Actions

---

## 13. Dashboard Preview

![QueueLab Live Dashboard](docs/screenshots/queuelab-dashboard.png)

---

## 14. Local Setup Instructions

```bash
cp .env.example .env
python -m venv .venv
# Windows CMD: .venv\Scripts\activate.bat
# Linux/macOS: source .venv/bin/activate
pip install -r backend/requirements.txt

cd frontend && npm install && cd ..
```

Start PostgreSQL and Redis (or `docker compose up -d postgres redis`), then run:

```bash
cd backend
alembic upgrade head
uvicorn app.main:app --host 127.0.0.1 --port 8100

# Separate terminal — Independent Worker:
python -m app.worker.runner

# Separate terminal — Frontend Dev Server:
cd ../frontend && npm run dev
```

---

## 15. Docker Deployment Instructions

```bash
cp .env.example .env
docker compose up --build -d
docker compose ps
```

Exposed host endpoints:
- **React Dashboard:** `http://127.0.0.1:3100`
- **FastAPI OpenAPI Docs:** `http://127.0.0.1:8100/docs`
- **PostgreSQL:** `127.0.0.1:5439`
- **Redis:** `127.0.0.1:6389`

---

## 16. Environment Variables

See [.env.example](.env.example):

| Variable | Default | Purpose |
| --- | --- | --- |
| `DATABASE_URL` | `postgresql+psycopg://queuelab:queuelab_dev_pass@localhost:5439/queuelab` | SQLAlchemy DB connection string |
| `REDIS_URL` | `redis://localhost:6389/0` | Redis broker connection URL |
| `DEFAULT_MAX_RETRIES` | `3` | Default retry budget when omitted |
| `RETRY_BASE_DELAY_SEC` | `2` | Base delay (seconds) for exponential backoff |
| `PROCESSING_STALE_TIMEOUT_SEC` | `30` | Age threshold before `PROCESSING` jobs are flagged orphaned |
| `RECOVERY_INTERVAL_SEC` | `15` | Interval between periodic orphan recovery scans |
| `QUEUELAB_API_KEY` | *(empty)* | Optional `X-API-Key` secret for submission and retry endpoints |

---

## 17. Test Commands & Actual Results

```bash
pytest backend/tests -v
ruff check backend/app backend/tests backend/alembic
cd frontend && npm test && npm run lint && npm run build
docker compose config -q
```

Verified measurements:
- **Backend Pytest:** `15 passed` (both locally with SQLite + `fakeredis` and inside the Linux `queuelab-api` Docker container) covering API integration, Redis queue operations, idempotency, retries/DLQ, graceful shutdown, payload limits, sanitized 503 responses, and orphaned job recovery.
- **Python Ruff:** `All checks passed` (`0` errors).
- **Frontend Vitest / ESLint / Vite Build:** `1 passed` (`App.test.tsx`), `0` ESLint errors/warnings, `tsc -b && vite build` passed.
- **Docker Compose Live Stack:** All 5 containers (`postgres`, `redis`, `api`, `worker`, `frontend`) passed health checks; Alembic `0001` + `0002` migrations applied cleanly; live `flaky_task` retry recovery, DLQ routing, and `SIGTERM` graceful worker shutdown verified against real PostgreSQL 16 and Redis 7.

---

## 18. Known Limitations & Future Improvements

- **At-Least-Once Execution:** External side effects in non-idempotent handlers can repeat if a worker crashes after handler execution but before DB commit.
- **Single-Host Prototype:** Verified on single-node Docker Compose without horizontal worker autoscaling or connection pooling (e.g., PgBouncer).
- **Future Improvements:** Add Prometheus `/metrics` endpoint, periodic active-job heartbeat extension for long-running tasks (`> 30s`), and multi-worker load benchmarking.

---

## License & Contributing

Released under the [MIT License](LICENSE). Contributions welcome via [CONTRIBUTING.md](CONTRIBUTING.md); see [SECURITY.md](SECURITY.md) for security controls.

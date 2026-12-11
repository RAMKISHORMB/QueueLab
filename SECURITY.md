# Security Policy

## Reporting a Vulnerability

Please do **not** open public GitHub issues for security vulnerabilities. Report issues privately via GitHub Security Advisories with steps to reproduce and affected components.

## Implemented Security Controls

- **Secret Management:** `.env` is excluded via `.gitignore` and `.dockerignore`; `.env.example` contains non-production placeholder values only.
- **Input & Payload Validation:** Strict Pydantic v2 validation caps serialized job payloads at `64 KB` and restricts `task_type` to a registered handler allowlist (`ALLOWED_TASK_TYPES`).
- **Safe Error Handling:** Server-side exceptions are logged internally while HTTP 503 responses return sanitized error details without exposing connection strings or credentials.
- **SQL Injection Prevention:** All PostgreSQL/SQLite operations use parameterized SQLAlchemy ORM queries.
- **Optional API Key Protection:** Setting `QUEUELAB_API_KEY` enforces constant-time `X-API-Key` validation on job submission and manual retry endpoints.
- **Container Hardening:** Backend API and worker Dockerfiles run as non-root user `queuelab` (`uid 10001`), and Compose services enable `no-new-privileges:true`.

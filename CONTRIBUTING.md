# Contributing to QueueLab

Thank you for contributing to **QueueLab**!

## Local Setup

```bash
cp .env.example .env
python -m venv .venv
# Windows CMD: .venv\Scripts\activate.bat
# Linux/macOS: source .venv/bin/activate
pip install -r backend/requirements.txt
cd frontend && npm install
```

## Engineering Guidelines

- Keep API, Redis queue, worker, and PostgreSQL persistence concerns cleanly separated.
- Any schema change must include an Alembic migration under `backend/alembic/versions/`.
- Never commit `.env` files, credentials, tokens, local SQLite databases, or `node_modules/`.
- Document delivery and retry guarantees accurately without overclaiming production scale.

## Verification Checklist

```bash
pytest backend/tests -v
ruff check backend/app backend/tests backend/alembic
cd frontend && npm test && npm run lint && npm run build
docker compose config -q
```

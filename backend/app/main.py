"""FastAPI entrypoint for QueueLab."""

from __future__ import annotations

from contextlib import asynccontextmanager

from fastapi import FastAPI, Request
from fastapi.middleware.cors import CORSMiddleware
from fastapi.responses import JSONResponse

from app.api.routes import router
from app.core.config import get_settings
from app.core.logging import configure_logging
from app.db.models import Base
from app.db.session import engine

logger = configure_logging("queuelab.api")


@asynccontextmanager
async def lifespan(_app: FastAPI):
    if get_settings().database_url.startswith("sqlite"):
        Base.metadata.create_all(bind=engine)
    logger.info("QueueLab API started")
    yield
    logger.info("QueueLab API shutting down")


def create_app() -> FastAPI:
    settings = get_settings()
    app = FastAPI(
        title="QueueLab Distributed Job Processing API",
        description="Asynchronous background job API backed by Redis and PostgreSQL.",
        version="0.1.0",
        lifespan=lifespan,
    )

    app.add_middleware(
        CORSMiddleware,
        allow_origins=settings.cors_origins,
        allow_credentials=True,
        allow_methods=["*"],
        allow_headers=["*"],
    )

    @app.exception_handler(Exception)
    async def unhandled_exception_handler(_request: Request, exc: Exception) -> JSONResponse:
        logger.exception("Unhandled API exception: %s", exc)
        return JSONResponse(status_code=500, content={"detail": "Internal server error."})

    app.include_router(router)
    return app


app = create_app()

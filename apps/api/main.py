"""ComplaintIQ FastAPI entrypoint."""

from __future__ import annotations

from fastapi import FastAPI
from sqlalchemy import text

from apps.api.routers.documents import router as documents_router
from packages.core.db import get_session_factory

app = FastAPI(title="ComplaintIQ API", version="0.1.0")
app.include_router(documents_router)


@app.get("/healthz")
async def healthz() -> dict[str, str]:
    return {"status": "ok"}


@app.get("/readyz")
async def readyz() -> dict[str, str]:
    factory = get_session_factory()
    async with factory() as session:
        await session.execute(text("SELECT 1"))
    return {"status": "ready"}

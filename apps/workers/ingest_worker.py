"""Ingest worker: chunk → embed → atomic version swap for `documents.upsert` events."""

from __future__ import annotations

import asyncio
import json
from typing import Any

import structlog
from sqlalchemy import text
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker

from apps.workers.common import Event, PermanentError, run_consumer
from packages.core.config import get_settings
from packages.core.db import get_session_factory
from packages.retrieval.chunking import chunk_document
from packages.retrieval.embeddings import Embedder, TEIEmbedder

log = structlog.get_logger()

CONSUMER = "ingest"

IS_PROCESSED_SQL = text("SELECT 1 FROM processed_events WHERE event_id = :e")
MARK_PROCESSED_SQL = text(
    """
    INSERT INTO processed_events (event_id, consumer) VALUES (:e, :c)
    ON CONFLICT (event_id) DO NOTHING
    RETURNING event_id
    """
)
LOAD_DOC_SQL = text(
    """
    SELECT doc_id, version, source, title, content, status, product, state, metadata
    FROM documents WHERE doc_id = :d AND version = :v
    """
)
LOCK_DOC_STATUS_SQL = text(
    "SELECT status FROM documents WHERE doc_id = :d AND version = :v FOR UPDATE"
)
LOCK_ACTIVE_SQL = text(
    "SELECT version FROM documents WHERE doc_id = :d AND status = 'active' FOR UPDATE"
)
INSERT_CHUNK_SQL = text(
    """
    INSERT INTO chunks (doc_id, version, chunk_index, text, embedding, source, product, state, metadata)
    VALUES (:doc_id, :version, :chunk_index, :text, CAST(CAST(:embedding AS text) AS vector),
            :source, :product, :state, CAST(:metadata AS jsonb))
    ON CONFLICT (doc_id, version, chunk_index) DO NOTHING
    """
)
SUPERSEDE_SQL = text(
    "UPDATE documents SET status = 'superseded' WHERE doc_id = :d AND status = 'active'"
)
ACTIVATE_SQL = text(
    "UPDATE documents SET status = 'active' WHERE doc_id = :d AND version = :v"
)
MARK_STALE_SQL = text(
    "UPDATE documents SET status = 'superseded' WHERE doc_id = :d AND version = :v"
)
MARK_FAILED_SQL = text(
    "UPDATE documents SET status = 'failed' WHERE doc_id = :d AND version = :v AND status = 'pending'"
)


def _target(event: Event) -> tuple[str, int]:
    try:
        return str(event.payload["doc_id"]), int(event.payload["version"])
    except (KeyError, TypeError, ValueError) as exc:
        raise PermanentError(
            f"Invalid documents.upsert payload: {event.payload}"
        ) from exc


def _as_dict(value: Any) -> dict[str, Any]:
    if isinstance(value, str):
        loaded: dict[str, Any] = json.loads(value)
        return loaded
    return dict(value or {})


def _vector_literal(vec: list[float]) -> str:
    return "[" + ",".join(f"{x:.8g}" for x in vec) + "]"


class IngestProcessor:
    def __init__(
        self, factory: async_sessionmaker[AsyncSession], embedder: Embedder
    ) -> None:
        self._factory = factory
        self._embedder = embedder

    async def _mark_processed_only(self, event: Event) -> None:
        async with self._factory() as session, session.begin():
            await session.execute(
                MARK_PROCESSED_SQL, {"e": event.event_id, "c": CONSUMER}
            )

    async def handle(self, event: Event) -> str:
        doc_id, version = _target(event)

        async with self._factory() as session:
            if (await session.execute(IS_PROCESSED_SQL, {"e": event.event_id})).first():
                return "duplicate"
            doc = (
                (await session.execute(LOAD_DOC_SQL, {"d": doc_id, "v": version}))
                .mappings()
                .first()
            )

        if doc is None:
            raise PermanentError(f"Document {doc_id} v{version} not found")
        if doc["status"] != "pending":
            await self._mark_processed_only(event)
            return "stale"

        chunks = chunk_document(doc["source"], doc["title"], doc["content"])
        if not chunks:
            raise PermanentError(f"Document {doc_id} v{version} produced no chunks")
        vectors = await self._embedder.embed([c.text for c in chunks])

        base_meta = _as_dict(doc["metadata"])
        state = doc["state"].strip() if doc["state"] else None

        async with self._factory() as session, session.begin():
            claimed = await session.execute(
                MARK_PROCESSED_SQL, {"e": event.event_id, "c": CONSUMER}
            )
            if claimed.first() is None:
                return "duplicate"

            status = (
                await session.execute(LOCK_DOC_STATUS_SQL, {"d": doc_id, "v": version})
            ).scalar_one_or_none()
            if status != "pending":
                return "stale"

            active_version = (
                await session.execute(LOCK_ACTIVE_SQL, {"d": doc_id})
            ).scalar_one_or_none()
            if active_version is not None and active_version > version:
                await session.execute(MARK_STALE_SQL, {"d": doc_id, "v": version})
                return "stale"

            await session.execute(
                INSERT_CHUNK_SQL,
                [
                    {
                        "doc_id": doc_id,
                        "version": version,
                        "chunk_index": chunk.index,
                        "text": chunk.text,
                        "embedding": _vector_literal(vec),
                        "source": doc["source"],
                        "product": doc["product"],
                        "state": state,
                        "metadata": json.dumps(
                            {**base_meta, **chunk.metadata}, default=str
                        ),
                    }
                    for chunk, vec in zip(chunks, vectors, strict=True)
                ],
            )
            await session.execute(SUPERSEDE_SQL, {"d": doc_id})
            await session.execute(ACTIVATE_SQL, {"d": doc_id, "v": version})

        log.info("ingest.activated", doc_id=doc_id, version=version, chunks=len(chunks))
        return "activated"

    async def on_permanent_failure(self, event: Event, error: Exception) -> None:
        try:
            doc_id, version = _target(event)
        except PermanentError:
            return
        async with self._factory() as session, session.begin():
            await session.execute(MARK_FAILED_SQL, {"d": doc_id, "v": version})
        log.error("ingest.failed", doc_id=doc_id, version=version, error=repr(error))


async def main() -> None:
    settings = get_settings()
    embedder = TEIEmbedder(settings.tei_embed_url, expected_dim=settings.embed_dim)
    processor = IngestProcessor(get_session_factory(), embedder)
    try:
        await run_consumer(
            topic="documents.upsert",
            group_id=CONSUMER,
            handler=processor.handle,
            on_permanent_failure=processor.on_permanent_failure,
        )
    finally:
        await embedder.aclose()


if __name__ == "__main__":
    asyncio.run(main())

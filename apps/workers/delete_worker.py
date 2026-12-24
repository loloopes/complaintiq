"""Delete worker: removes chunks of soft-deleted documents (`documents.delete` events)."""

from __future__ import annotations

import asyncio

import structlog
from sqlalchemy import text
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker

from apps.workers.common import Event, PermanentError, run_consumer
from packages.core.db import get_session_factory

log = structlog.get_logger()

CONSUMER = "delete"

MARK_PROCESSED_SQL = text(
    """
    INSERT INTO processed_events (event_id, consumer) VALUES (:e, :c)
    ON CONFLICT (event_id) DO NOTHING
    RETURNING event_id
    """
)
DELETE_CHUNKS_SQL = text("DELETE FROM chunks WHERE doc_id = :d AND version <= :v")


class DeleteProcessor:
    def __init__(self, factory: async_sessionmaker[AsyncSession]) -> None:
        self._factory = factory

    async def handle(self, event: Event) -> str:
        try:
            doc_id = str(event.payload["doc_id"])
            version = int(event.payload["version"])
        except (KeyError, TypeError, ValueError) as exc:
            raise PermanentError(
                f"Invalid documents.delete payload: {event.payload}"
            ) from exc

        async with self._factory() as session, session.begin():
            claimed = await session.execute(
                MARK_PROCESSED_SQL, {"e": event.event_id, "c": CONSUMER}
            )
            if claimed.first() is None:
                return "duplicate"
            result = await session.execute(
                DELETE_CHUNKS_SQL, {"d": doc_id, "v": version}
            )

        deleted: int = result.rowcount  # type: ignore[attr-defined]
        log.info(
            "delete.chunks_removed", doc_id=doc_id, version=version, chunks=deleted
        )
        return "deleted"


async def main() -> None:
    processor = DeleteProcessor(get_session_factory())
    await run_consumer(
        topic="documents.delete", group_id=CONSUMER, handler=processor.handle
    )


if __name__ == "__main__":
    asyncio.run(main())

"""Outbox relay: publishes unpublished outbox rows to Redpanda (at-least-once)."""

from __future__ import annotations

import asyncio
import json
import time
from typing import Any

import structlog
from aiokafka import AIOKafkaProducer
from sqlalchemy import text
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker

from apps.workers.common import make_producer
from packages.core.db import get_session_factory

log = structlog.get_logger()

BATCH_SIZE = 200
POLL_INTERVAL_S = 0.2
CLEANUP_INTERVAL_S = 3600

SELECT_SQL = text(
    """
    SELECT event_id, topic, partition_key, payload, headers
    FROM outbox
    WHERE published_at IS NULL
    ORDER BY created_at
    LIMIT :limit
    FOR UPDATE SKIP LOCKED
    """
)
MARK_SQL = text("UPDATE outbox SET published_at = now() WHERE event_id = ANY(:ids)")
CLEANUP_SQL = text(
    "DELETE FROM outbox WHERE published_at IS NOT NULL AND published_at < now() - interval '7 days'"
)


def _as_dict(value: Any) -> dict[str, Any]:
    if isinstance(value, str):
        loaded: dict[str, Any] = json.loads(value)
        return loaded
    return dict(value or {})


async def relay_once(
    factory: async_sessionmaker[AsyncSession], producer: AIOKafkaProducer
) -> int:
    async with factory() as session, session.begin():
        rows = (
            (await session.execute(SELECT_SQL, {"limit": BATCH_SIZE})).mappings().all()
        )
        if not rows:
            return 0
        pending = []
        for row in rows:
            headers = [("event_id", str(row["event_id"]).encode())]
            headers += [
                (k, str(v).encode()) for k, v in _as_dict(row["headers"]).items()
            ]
            pending.append(
                await producer.send(
                    row["topic"],
                    value=json.dumps(_as_dict(row["payload"]), sort_keys=True).encode(),
                    key=row["partition_key"].encode(),
                    headers=headers,
                )
            )
        await asyncio.gather(*pending)
        await session.execute(MARK_SQL, {"ids": [row["event_id"] for row in rows]})
    return len(rows)


async def cleanup(factory: async_sessionmaker[AsyncSession]) -> int:
    async with factory() as session, session.begin():
        result = await session.execute(CLEANUP_SQL)
    deleted: int = result.rowcount  # type: ignore[attr-defined]
    return deleted


async def main() -> None:
    factory = get_session_factory()
    producer = make_producer()
    await producer.start()
    log.info("outbox_relay.started")
    last_cleanup = 0.0
    try:
        while True:
            published = await relay_once(factory, producer)
            if published:
                log.info("outbox_relay.published", count=published)
            if time.monotonic() - last_cleanup > CLEANUP_INTERVAL_S:
                deleted = await cleanup(factory)
                last_cleanup = time.monotonic()
                if deleted:
                    log.info("outbox_relay.cleanup", deleted=deleted)
            if published < BATCH_SIZE:
                await asyncio.sleep(POLL_INTERVAL_S)
    finally:
        await producer.stop()
        log.info("outbox_relay.stopped")


if __name__ == "__main__":
    asyncio.run(main())

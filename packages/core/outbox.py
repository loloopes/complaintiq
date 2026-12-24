"""Transactional outbox repository."""

from __future__ import annotations

import json
from typing import Any
from uuid import UUID

from sqlalchemy import text
from sqlalchemy.ext.asyncio import AsyncSession


def current_trace_headers() -> dict[str, str]:
    """Return W3C trace headers when OpenTelemetry is configured (Phase 6)."""
    return {}


class OutboxRepository:
    """Inserts events into the transactional outbox table."""

    async def add(
        self,
        session: AsyncSession,
        *,
        topic: str,
        key: str,
        payload: dict[str, Any],
        headers: dict[str, str] | None = None,
    ) -> UUID:
        stmt = text(
            """
            INSERT INTO outbox (topic, partition_key, payload, headers)
            VALUES (:topic, :partition_key, CAST(:payload AS jsonb), CAST(:headers AS jsonb))
            RETURNING event_id
            """
        )
        result = await session.execute(
            stmt,
            {
                "topic": topic,
                "partition_key": key,
                "payload": json.dumps(payload, sort_keys=True),
                "headers": json.dumps(headers or {}, sort_keys=True),
            },
        )
        event_id: UUID = result.scalar_one()
        return event_id

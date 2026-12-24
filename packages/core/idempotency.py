"""Idempotency key enforcement backed by Postgres."""

from __future__ import annotations

import hashlib
import json
from collections.abc import Awaitable, Callable
from dataclasses import dataclass
from typing import Any

from sqlalchemy import text
from sqlalchemy.ext.asyncio import AsyncSession


class IdempotencyError(Exception):
    """Base error for idempotency violations."""


class IdempotencyInProgressError(IdempotencyError):
    """Raised when a request with the same key is still in progress (409)."""


class IdempotencyPayloadMismatchError(IdempotencyError):
    """Raised when an idempotency key is reused with a different payload (422)."""


@dataclass(frozen=True)
class IdempotentResult:
    status_code: int
    body: dict[str, Any]
    replayed: bool = False


def canonical_json(body: Any) -> str:
    return json.dumps(body, sort_keys=True, separators=(",", ":"), default=str)


def compute_request_hash(method: str, path: str, body: Any) -> str:
    raw = f"{method.upper()}:{path}:{canonical_json(body)}".encode()
    return hashlib.sha256(raw).hexdigest()


class IdempotencyStore:
    """Executes a write operation once per Idempotency-Key within a DB transaction."""

    async def execute(
        self,
        session: AsyncSession,
        *,
        key: str,
        scope: str,
        request_hash: str,
        handler: Callable[[], Awaitable[tuple[int, dict[str, Any]]]],
    ) -> IdempotentResult:
        insert_stmt = text(
            """
            INSERT INTO idempotency_keys (key, scope, request_hash, status)
            VALUES (:key, :scope, :request_hash, 'in_progress')
            ON CONFLICT (key) DO NOTHING
            RETURNING key
            """
        )
        inserted = (
            await session.execute(
                insert_stmt,
                {"key": key, "scope": scope, "request_hash": request_hash},
            )
        ).scalar_one_or_none()

        if inserted is None:
            existing_stmt = text(
                """
                SELECT request_hash, status, response
                FROM idempotency_keys
                WHERE key = :key
                """
            )
            row = (await session.execute(existing_stmt, {"key": key})).mappings().one()
            if row["request_hash"] != request_hash:
                raise IdempotencyPayloadMismatchError(
                    "Idempotency-Key reused with a different request payload."
                )
            if row["status"] == "completed" and row["response"] is not None:
                stored = row["response"]
                return IdempotentResult(
                    status_code=int(stored["status_code"]),
                    body=dict(stored["body"]),
                    replayed=True,
                )
            raise IdempotencyInProgressError(
                "A request with this Idempotency-Key is currently in progress."
            )

        status_code, body = await handler()

        complete_stmt = text(
            """
            UPDATE idempotency_keys
            SET status = 'completed',
                response = CAST(:response AS jsonb)
            WHERE key = :key
            """
        )
        await session.execute(
            complete_stmt,
            {
                "key": key,
                "response": json.dumps(
                    {"status_code": status_code, "body": body}, default=str
                ),
            },
        )
        return IdempotentResult(status_code=status_code, body=body, replayed=False)

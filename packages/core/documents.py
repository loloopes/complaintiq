"""Document repository and content hashing utilities."""

from __future__ import annotations

import hashlib
import json
from dataclasses import dataclass
from datetime import datetime
from typing import Any

from sqlalchemy import text
from sqlalchemy.ext.asyncio import AsyncSession


def normalize_text(value: str) -> str:
    return " ".join(value.split())


def compute_content_hash(value: str) -> str:
    return hashlib.sha256(normalize_text(value).encode("utf-8")).hexdigest()


@dataclass(frozen=True)
class DocumentRecord:
    doc_id: str
    version: int
    source: str
    title: str | None
    content: str
    content_hash: str
    status: str
    product: str | None
    state: str | None
    metadata: dict[str, Any]
    created_by: str
    created_at: datetime


class DocumentRepository:
    """Async repository for versioned documents in Postgres."""

    @staticmethod
    def _from_row(row: Any) -> DocumentRecord:
        return DocumentRecord(
            doc_id=str(row["doc_id"]),
            version=int(row["version"]),
            source=str(row["source"]),
            title=row["title"],
            content=str(row["content"]),
            content_hash=str(row["content_hash"]),
            status=str(row["status"]),
            product=row["product"],
            state=row["state"].strip() if row["state"] is not None else None,
            metadata=dict(row["metadata"]) if row["metadata"] is not None else {},
            created_by=str(row["created_by"]),
            created_at=row["created_at"],
        )

    async def get_active(
        self,
        session: AsyncSession,
        doc_id: str,
        *,
        for_update: bool = False,
    ) -> DocumentRecord | None:
        lock = " FOR UPDATE" if for_update else ""
        stmt = text(
            f"""
            SELECT doc_id, version, source, title, content, content_hash,
                   status, product, state, metadata, created_by, created_at
            FROM documents
            WHERE doc_id = :doc_id AND status = 'active'
            {lock}
            """
        )
        row = (await session.execute(stmt, {"doc_id": doc_id})).mappings().first()
        return self._from_row(row) if row is not None else None

    async def next_version(self, session: AsyncSession, doc_id: str) -> int:
        stmt = text(
            """
            SELECT COALESCE(MAX(version), 0) + 1
            FROM documents
            WHERE doc_id = :doc_id
            """
        )
        val: int = (await session.execute(stmt, {"doc_id": doc_id})).scalar_one()
        return val

    async def insert_document(
        self,
        session: AsyncSession,
        *,
        doc_id: str,
        version: int,
        source: str,
        title: str | None,
        content: str,
        content_hash: str,
        status: str,
        product: str | None,
        state: str | None,
        metadata: dict[str, Any],
        created_by: str,
    ) -> DocumentRecord:
        stmt = text(
            """
            INSERT INTO documents (
                doc_id, version, source, title, content, content_hash,
                status, product, state, metadata, created_by
            )
            VALUES (
                :doc_id, :version, :source, :title, :content, :content_hash,
                :status, :product, :state, CAST(:metadata AS jsonb), :created_by
            )
            RETURNING doc_id, version, source, title, content, content_hash,
                      status, product, state, metadata, created_by, created_at
            """
        )
        row = (
            (
                await session.execute(
                    stmt,
                    {
                        "doc_id": doc_id,
                        "version": version,
                        "source": source,
                        "title": title,
                        "content": content,
                        "content_hash": content_hash,
                        "status": status,
                        "product": product,
                        "state": state,
                        "metadata": json.dumps(metadata, default=str),
                        "created_by": created_by,
                    },
                )
            )
            .mappings()
            .one()
        )
        return self._from_row(row)

    async def soft_delete_active(
        self,
        session: AsyncSession,
        doc_id: str,
    ) -> DocumentRecord | None:
        stmt = text(
            """
            UPDATE documents
            SET status = 'deleted'
            WHERE doc_id = :doc_id AND status = 'active'
            RETURNING doc_id, version, source, title, content, content_hash,
                      status, product, state, metadata, created_by, created_at
            """
        )
        row = (await session.execute(stmt, {"doc_id": doc_id})).mappings().first()
        return self._from_row(row) if row is not None else None

    async def list_versions(
        self,
        session: AsyncSession,
        doc_id: str,
    ) -> list[DocumentRecord]:
        stmt = text(
            """
            SELECT doc_id, version, source, title, content, content_hash,
                   status, product, state, metadata, created_by, created_at
            FROM documents
            WHERE doc_id = :doc_id
            ORDER BY version ASC
            """
        )
        rows = (await session.execute(stmt, {"doc_id": doc_id})).mappings().all()
        return [self._from_row(r) for r in rows]

    async def list_documents(
        self,
        session: AsyncSession,
        *,
        source: str | None = None,
        status: str | None = None,
        limit: int = 50,
        offset: int = 0,
    ) -> list[DocumentRecord]:
        clauses: list[str] = []
        params: dict[str, Any] = {"limit": limit, "offset": offset}
        if source is not None:
            clauses.append("source = :source")
            params["source"] = source
        if status is not None:
            clauses.append("status = :status")
            params["status"] = status
        where = f"WHERE {' AND '.join(clauses)}" if clauses else ""
        stmt = text(
            f"""
            SELECT doc_id, version, source, title, content, content_hash,
                   status, product, state, metadata, created_by, created_at
            FROM documents
            {where}
            ORDER BY created_at DESC, doc_id ASC, version DESC
            LIMIT :limit OFFSET :offset
            """
        )
        rows = (await session.execute(stmt, params)).mappings().all()
        return [self._from_row(r) for r in rows]

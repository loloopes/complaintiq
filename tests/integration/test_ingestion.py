"""Integration acceptance tests for Phase 1 ingestion (Step 8).

Covers all 6 acceptance criteria from PROJECT_GUIDE.md:
1. Counts (documents + chunks + non-null embeddings)
2. Idempotency (POST x3 with same key + event replayed x3)
3. Replacement (3 amended eCFR sections -> v1 superseded, v2 active)
4. Deletion (soft delete -> chunks removed, version history preserved)
5. Poison message (non-existent doc -> DLQ, worker keeps consuming)
6. Crash safety (crash after embedding before commit -> activated once on restart)
"""

from __future__ import annotations

import hashlib
import json
import uuid
from collections.abc import AsyncIterator
from dataclasses import dataclass

import httpx
import pytest
import pytest_asyncio
from sqlalchemy import text
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker
from testcontainers.postgres import PostgresContainer

from apps.api.main import app
from apps.workers.common import Event, _process_record
from apps.workers.delete_worker import DeleteProcessor
from apps.workers.ingest_worker import IngestProcessor
from packages.core.db import create_engine_and_sessionmaker, get_db_session

SCHEMA_SQL = [
    "CREATE EXTENSION IF NOT EXISTS vector",
    "CREATE EXTENSION IF NOT EXISTS pgcrypto",
    """
    CREATE TABLE documents (
      doc_id        text NOT NULL,
      version       int  NOT NULL,
      source        text NOT NULL CHECK (source IN ('cfpb_narrative','ecfr','sop')),
      title         text,
      content       text NOT NULL,
      content_hash  text NOT NULL,
      status        text NOT NULL CHECK (status IN ('pending','active','superseded','deleted','failed')),
      product       text,
      state         char(2),
      metadata      jsonb NOT NULL DEFAULT '{}',
      created_by    text NOT NULL,
      created_at    timestamptz NOT NULL DEFAULT now(),
      PRIMARY KEY (doc_id, version)
    )
    """,
    "CREATE UNIQUE INDEX documents_one_active ON documents (doc_id) WHERE status = 'active'",
    """
    CREATE TABLE chunks (
      chunk_id     uuid PRIMARY KEY DEFAULT gen_random_uuid(),
      doc_id       text NOT NULL,
      version      int  NOT NULL,
      chunk_index  int  NOT NULL,
      text         text NOT NULL,
      embedding    vector(1024) NOT NULL,
      tsv          tsvector GENERATED ALWAYS AS (to_tsvector('english', text)) STORED,
      source       text NOT NULL,
      product      text,
      state        char(2),
      metadata     jsonb NOT NULL DEFAULT '{}',
      FOREIGN KEY (doc_id, version) REFERENCES documents (doc_id, version) ON DELETE CASCADE,
      UNIQUE (doc_id, version, chunk_index)
    )
    """,
    """
    CREATE TABLE outbox (
      event_id      uuid PRIMARY KEY DEFAULT gen_random_uuid(),
      topic         text NOT NULL,
      partition_key text NOT NULL,
      payload       jsonb NOT NULL,
      headers       jsonb NOT NULL DEFAULT '{}',
      created_at    timestamptz NOT NULL DEFAULT now(),
      published_at  timestamptz
    )
    """,
    """
    CREATE TABLE processed_events (
      event_id     uuid PRIMARY KEY,
      consumer     text NOT NULL,
      processed_at timestamptz NOT NULL DEFAULT now()
    )
    """,
    """
    CREATE TABLE idempotency_keys (
      key           text PRIMARY KEY,
      scope         text NOT NULL,
      request_hash  text NOT NULL,
      status        text NOT NULL CHECK (status IN ('in_progress','completed','failed')),
      response      jsonb,
      created_at    timestamptz NOT NULL DEFAULT now(),
      expires_at    timestamptz NOT NULL DEFAULT now() + interval '7 days'
    )
    """,
]


class FakeEmbedder:
    """Deterministic 1024-dim embedder for fast, offline integration tests."""

    def __init__(self, dim: int = 1024) -> None:
        self.dim = dim
        self.calls = 0

    async def embed(self, texts: list[str]) -> list[list[float]]:
        self.calls += 1
        out: list[list[float]] = []
        for t in texts:
            h = hashlib.sha256(t.encode("utf-8")).digest()
            vec = [((h[i % len(h)] / 255.0) - 0.5) for i in range(self.dim)]
            out.append(vec)
        return out


@dataclass
class FakeKafkaRecord:
    topic: str
    partition: int
    offset: int
    key: bytes
    value: bytes
    headers: list[tuple[str, bytes]]


class FakeProducer:
    def __init__(self) -> None:
        self.sent: list[tuple[str, bytes, bytes, list[tuple[str, bytes]]]] = []

    async def send_and_wait(
        self,
        topic: str,
        *,
        value: bytes,
        key: bytes,
        headers: list[tuple[str, bytes]],
    ) -> None:
        self.sent.append((topic, value, key, headers))


@pytest_asyncio.fixture(scope="module")
async def pg_factory() -> AsyncIterator[async_sessionmaker[AsyncSession]]:
    with PostgresContainer("pgvector/pgvector:0.8.0-pg17") as pg:
        url = pg.get_connection_url().replace(
            "postgresql+psycopg2://", "postgresql+asyncpg://"
        )
        engine, factory = create_engine_and_sessionmaker(url)
        async with engine.begin() as conn:
            for stmt in SCHEMA_SQL:
                await conn.execute(text(stmt))
        try:
            yield factory
        finally:
            await engine.dispose()


@pytest_asyncio.fixture()
async def api_client(
    pg_factory: async_sessionmaker[AsyncSession],
) -> AsyncIterator[httpx.AsyncClient]:
    async def _override_session() -> AsyncIterator[AsyncSession]:
        async with pg_factory() as session:
            yield session

    app.dependency_overrides[get_db_session] = _override_session
    async with httpx.AsyncClient(
        transport=httpx.ASGITransport(app=app), base_url="http://test"
    ) as client:
        yield client
    app.dependency_overrides.clear()


async def drain_outbox(
    factory: async_sessionmaker[AsyncSession],
    ingest: IngestProcessor,
    deleter: DeleteProcessor,
) -> list[Event]:
    """Drain unpublished outbox rows directly through the workers."""
    events: list[Event] = []
    async with factory() as s, s.begin():
        rows = (
            (
                await s.execute(
                    text(
                        "SELECT event_id, topic, partition_key, payload "
                        "FROM outbox WHERE published_at IS NULL ORDER BY created_at"
                    )
                )
            )
            .mappings()
            .all()
        )
        for r in rows:
            payload = (
                json.loads(r["payload"])
                if isinstance(r["payload"], str)
                else dict(r["payload"])
            )
            ev = Event(event_id=r["event_id"], key=r["partition_key"], payload=payload)
            events.append(ev)
            if r["topic"] == "documents.upsert":
                await ingest.handle(ev)
            elif r["topic"] == "documents.delete":
                await deleter.handle(ev)
        if rows:
            await s.execute(
                text(
                    "UPDATE outbox SET published_at = now() WHERE event_id = ANY(:ids)"
                ),
                {"ids": [r["event_id"] for r in rows]},
            )
    return events


@pytest.mark.asyncio
async def test_ingestion_acceptance_suite(
    pg_factory: async_sessionmaker[AsyncSession],
    api_client: httpx.AsyncClient,
) -> None:
    embedder = FakeEmbedder()
    ingest = IngestProcessor(pg_factory, embedder)
    deleter = DeleteProcessor(pg_factory)

    # 1. Counts + 3. Replacement: seed 2 SOPs, 3 historical eCFR, then 3 current eCFR + 2 narratives
    sops = [
        {
            "doc_id": "sop-escalation-policy",
            "source": "sop",
            "title": "Escalation Policy",
            "content": "## Scope\nEscalate P1 complaints within 24 hours.",
        },
        {
            "doc_id": "sop-billing-dispute",
            "source": "sop",
            "title": "Billing Dispute",
            "content": "## Scope\nAcknowledge billing disputes within 30 days.",
        },
    ]
    r = await api_client.post(
        "/v1/documents:batch",
        json={"documents": sops},
        headers={"Idempotency-Key": "seed-sops-1"},
    )
    assert r.status_code == 202
    await drain_outbox(pg_factory, ingest, deleter)

    historical_ecfr = [
        {
            "doc_id": f"ecfr-12-1005.{sec}",
            "source": "ecfr",
            "title": f"Section 1005.{sec}",
            "content": f"Historical text for section 1005.{sec} from 2020.",
        }
        for sec in ("10", "33", "36")
    ]
    r = await api_client.post(
        "/v1/documents:batch",
        json={"documents": historical_ecfr},
        headers={"Idempotency-Key": "seed-ecfr-hist"},
    )
    assert r.status_code == 202
    await drain_outbox(pg_factory, ingest, deleter)

    current_ecfr = [
        {
            "doc_id": f"ecfr-12-1005.{sec}",
            "source": "ecfr",
            "title": f"Section 1005.{sec}",
            "content": f"Amended 2026 text for section 1005.{sec} with new disclosures.",
        }
        for sec in ("10", "33", "36")
    ]
    r = await api_client.post(
        "/v1/documents:batch",
        json={"documents": current_ecfr},
        headers={"Idempotency-Key": "seed-ecfr-curr"},
    )
    assert r.status_code == 202
    await drain_outbox(pg_factory, ingest, deleter)

    narratives = [
        {
            "doc_id": f"cfpb-{i}",
            "source": "cfpb_narrative",
            "title": "Credit card — Example Bank",
            "content": f"Consumer narrative number {i} describing a billing error on statement.",
            "product": "Credit card",
            "state": "CA",
        }
        for i in (1001, 1002)
    ]
    r = await api_client.post(
        "/v1/documents:batch",
        json={"documents": narratives},
        headers={"Idempotency-Key": "seed-narratives"},
    )
    assert r.status_code == 202
    await drain_outbox(pg_factory, ingest, deleter)

    # Verify (1) Counts & no null embeddings
    async with pg_factory() as s:
        counts = {
            (row[0], row[1]): row[2]
            for row in (
                await s.execute(
                    text("SELECT source, status, count(*) FROM documents GROUP BY 1, 2")
                )
            ).all()
        }
        assert counts == {
            ("sop", "active"): 2,
            ("ecfr", "superseded"): 3,
            ("ecfr", "active"): 3,
            ("cfpb_narrative", "active"): 2,
        }
        null_embs = (
            await s.execute(text("SELECT count(*) FROM chunks WHERE embedding IS NULL"))
        ).scalar_one()
        assert null_embs == 0

        # Verify (3) Replacement: active search returns only v2 chunks for the 3 amended eCFR docs
        active_ecfr_versions = {
            row[0]
            for row in (
                await s.execute(
                    text(
                        "SELECT DISTINCT c.version FROM chunks c "
                        "JOIN documents d ON d.doc_id = c.doc_id AND d.version = c.version "
                        "WHERE d.source = 'ecfr' AND d.status = 'active'"
                    )
                )
            ).all()
        }
        assert active_ecfr_versions == {2}

    # Verify (2) Idempotency: same POST x3 -> 1 version; same event replayed x3 -> no duplicate chunks
    idem_payload = {
        "doc_id": "sop-idempotency-check",
        "source": "sop",
        "title": "Idempotency Check",
        "content": "## Scope\nTesting idempotent POST and consumer replay.",
    }
    for _ in range(3):
        r = await api_client.post(
            "/v1/documents",
            json=idem_payload,
            headers={"Idempotency-Key": "idem-post-x3"},
        )
        assert r.status_code == 202
        assert r.json()["version"] == 1

    events = await drain_outbox(pg_factory, ingest, deleter)
    assert len(events) == 1
    # Replay the exact same event 3 more times
    for _ in range(3):
        assert await ingest.handle(events[0]) == "duplicate"

    async with pg_factory() as s:
        chunk_count = (
            await s.execute(
                text(
                    "SELECT count(*) FROM chunks WHERE doc_id = 'sop-idempotency-check'"
                )
            )
        ).scalar_one()
        assert chunk_count == 1

    # Verify (4) Deletion: DELETE /v1/documents/sop-escalation-policy
    r = await api_client.delete(
        "/v1/documents/sop-escalation-policy",
        headers={"Idempotency-Key": "del-sop-1"},
    )
    assert r.status_code == 202
    await drain_outbox(pg_factory, ingest, deleter)

    async with pg_factory() as s:
        rem_chunks = (
            await s.execute(
                text(
                    "SELECT count(*) FROM chunks WHERE doc_id = 'sop-escalation-policy'"
                )
            )
        ).scalar_one()
        assert rem_chunks == 0

    rv = await api_client.get("/v1/documents/sop-escalation-policy/versions")
    assert rv.status_code == 200
    assert rv.json()[0]["status"] == "deleted"

    # Verify (5) Poison message: non-existent doc -> DLQ, worker keeps consuming
    fake_producer = FakeProducer()
    poison_record = FakeKafkaRecord(
        topic="documents.upsert",
        partition=0,
        offset=0,
        key=b"does-not-exist",
        value=json.dumps({"doc_id": "does-not-exist", "version": 1}).encode(),
        headers=[("event_id", str(uuid.uuid4()).encode())],
    )
    await _process_record(
        poison_record,  # type: ignore[arg-type]
        ingest.handle,
        fake_producer,  # type: ignore[arg-type]
        ingest.on_permanent_failure,
    )
    assert len(fake_producer.sent) == 1
    assert fake_producer.sent[0][0] == "documents.upsert.dlq"

    # Verify worker still processes a subsequent valid document
    r = await api_client.post(
        "/v1/documents",
        json={
            "doc_id": "sop-after-poison",
            "source": "sop",
            "title": "After Poison",
            "content": "## Scope\nStill consuming cleanly.",
        },
        headers={"Idempotency-Key": "after-poison-1"},
    )
    assert r.status_code == 202
    await drain_outbox(pg_factory, ingest, deleter)
    rv = await api_client.get("/v1/documents/sop-after-poison/versions")
    assert rv.json()[0]["status"] == "active"

    # Verify (6) Crash safety: crash after embedding before DB commit -> re-delivery activates once
    class CrashOnceEmbedder(FakeEmbedder):
        def __init__(self) -> None:
            super().__init__()
            self.crashed = False

        async def embed(self, texts: list[str]) -> list[list[float]]:
            vecs = await super().embed(texts)
            if not self.crashed:
                self.crashed = True
                raise RuntimeError("Simulated worker crash after embedding")
            return vecs

    r = await api_client.post(
        "/v1/documents",
        json={
            "doc_id": "sop-crash-safety",
            "source": "sop",
            "title": "Crash Safety",
            "content": "## Scope\nSurvives crash between embed and DB commit.",
        },
        headers={"Idempotency-Key": "crash-safety-1"},
    )
    assert r.status_code == 202

    async with pg_factory() as s:
        row = (
            (
                await s.execute(
                    text(
                        "SELECT event_id, partition_key, payload "
                        "FROM outbox WHERE partition_key = 'sop-crash-safety'"
                    )
                )
            )
            .mappings()
            .one()
        )
    crash_event = Event(
        event_id=row["event_id"],
        key=row["partition_key"],
        payload=dict(row["payload"]),
    )
    crash_ingest = IngestProcessor(pg_factory, CrashOnceEmbedder())
    with pytest.raises(RuntimeError, match="Simulated worker crash"):
        await crash_ingest.handle(crash_event)

    # Re-deliver after restart -> activates cleanly, exactly once
    assert await crash_ingest.handle(crash_event) == "activated"
    assert await crash_ingest.handle(crash_event) == "duplicate"

    async with pg_factory() as s:
        status_val = (
            await s.execute(
                text("SELECT status FROM documents WHERE doc_id = 'sop-crash-safety'")
            )
        ).scalar_one()
        chunk_val = (
            await s.execute(
                text("SELECT count(*) FROM chunks WHERE doc_id = 'sop-crash-safety'")
            )
        ).scalar_one()
        assert status_val == "active"
        assert chunk_val == 1

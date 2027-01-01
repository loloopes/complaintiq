"""Phase 1 ingestion acceptance tests against the running stack (Step 8 / Step 9).

Unlike tests/integration, nothing is faked: requests go through the real API, outbox relay,
Redpanda, ingest/delete workers, TEI and Postgres. Run with `make accept-real` after starting
the data stack, API, relay and both workers. Skipped unless REAL_STACK=1.

Env: API_URL (default http://localhost:8000), plus DATABASE_URL / KAFKA_BOOTSTRAP_SERVERS
from .env. E2E_TIMEOUT_S (default 90) bounds each wait; E2E_KEEP=1 keeps the test rows;
E2E_MAX_START_LAG (default 50) fails fast if the ingest worker has a backlog.
"""

from __future__ import annotations

import asyncio
import json
import os
import time
import uuid
from collections.abc import AsyncIterator, Awaitable, Callable
from typing import Any

import httpx
import pytest
import pytest_asyncio
from aiokafka import AIOKafkaConsumer, AIOKafkaProducer, TopicPartition
from aiokafka.admin import AIOKafkaAdminClient
from sqlalchemy import text
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker

from apps.workers.ingest_worker import CONSUMER as INGEST_GROUP
from packages.core.config import get_settings
from packages.core.db import create_engine_and_sessionmaker

pytestmark = [
    pytest.mark.skipif(
        os.getenv("REAL_STACK") != "1",
        reason="set REAL_STACK=1 to run against the real stack",
    ),
    pytest.mark.asyncio,
]

API_URL = os.getenv("API_URL", "http://localhost:8000")
TIMEOUT_S = float(os.getenv("E2E_TIMEOUT_S", "90"))
MAX_START_LAG = int(os.getenv("E2E_MAX_START_LAG", "50"))
RUN = f"e2e-{uuid.uuid4().hex[:8]}"


async def wait_for(
    check: Callable[[], Awaitable[bool]], what: str, timeout: float = TIMEOUT_S
) -> None:
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        if await check():
            return
        await asyncio.sleep(0.5)
    raise AssertionError(f"Timed out after {timeout:.0f}s waiting for: {what}")


@pytest_asyncio.fixture(scope="module")
async def db() -> AsyncIterator[async_sessionmaker[AsyncSession]]:
    engine, factory = create_engine_and_sessionmaker()
    try:
        yield factory
    finally:
        if os.getenv("E2E_KEEP") != "1":
            async with factory() as s, s.begin():
                await s.execute(
                    text("DELETE FROM outbox WHERE partition_key LIKE :p"),
                    {"p": f"{RUN}-%"},
                )
                await s.execute(
                    text("DELETE FROM idempotency_keys WHERE key LIKE :p"),
                    {"p": f"{RUN}-%"},
                )
                await s.execute(
                    text("DELETE FROM documents WHERE doc_id LIKE :p"),
                    {"p": f"{RUN}-%"},
                )
        await engine.dispose()


@pytest_asyncio.fixture(scope="module")
async def api() -> AsyncIterator[httpx.AsyncClient]:
    async with httpx.AsyncClient(base_url=API_URL, timeout=30) as client:
        try:
            await client.get("/v1/documents", params={"limit": 1})
        except httpx.TransportError as exc:
            pytest.fail(f"API not reachable at {API_URL}: {exc}")
        yield client


@pytest_asyncio.fixture(scope="module")
async def producer() -> AsyncIterator[AIOKafkaProducer]:
    p = AIOKafkaProducer(bootstrap_servers=get_settings().kafka_bootstrap_servers)
    await p.start()
    try:
        yield p
    finally:
        await p.stop()


async def topic_partitions(topic: str) -> list[TopicPartition]:
    admin = AIOKafkaAdminClient(
        bootstrap_servers=get_settings().kafka_bootstrap_servers
    )
    await admin.start()
    try:
        (meta,) = await admin.describe_topics([topic])
    finally:
        await admin.close()
    return [TopicPartition(topic, p["partition"]) for p in meta["partitions"]]


async def ingest_lag(ends: dict[TopicPartition, int] | None = None) -> int:
    """Events in documents.upsert not yet committed by the ingest group (vs `ends` if given)."""
    bootstrap = get_settings().kafka_bootstrap_servers
    admin = AIOKafkaAdminClient(bootstrap_servers=bootstrap)
    await admin.start()
    try:
        if ends is None:
            ends = await upsert_end_offsets()
        committed = await admin.list_consumer_group_offsets(INGEST_GROUP)
    finally:
        await admin.close()
    return sum(
        max(0, end - (committed[tp].offset if tp in committed else 0))
        for tp, end in ends.items()
    )


async def upsert_end_offsets() -> dict[TopicPartition, int]:
    tps = await topic_partitions("documents.upsert")
    consumer = AIOKafkaConsumer(
        bootstrap_servers=get_settings().kafka_bootstrap_servers,
        enable_auto_commit=False,
    )
    await consumer.start()
    try:
        ends: dict[TopicPartition, int] = await consumer.end_offsets(tps)
    finally:
        await consumer.stop()
    return ends


async def wait_ingest_caught_up() -> None:
    """Wait until the ingest group has committed past everything currently in documents.upsert."""
    ends = await upsert_end_offsets()

    async def caught_up() -> bool:
        return await ingest_lag(ends) == 0

    await wait_for(caught_up, f"consumer group '{INGEST_GROUP}' to process all events")


@pytest_asyncio.fixture(scope="module", autouse=True)
async def no_ingest_backlog() -> None:
    lag = await ingest_lag()
    if lag > MAX_START_LAG:
        pytest.fail(
            f"ingest backlog is {lag} events (max {MAX_START_LAG}); test docs would queue "
            "behind it. Wait for it to drain (`rpk group describe ingest`) and re-run."
        )


def sop(doc_id: str, content: str) -> dict[str, Any]:
    return {"doc_id": doc_id, "source": "sop", "title": doc_id, "content": content}


async def statuses(db: async_sessionmaker[AsyncSession], doc_id: str) -> dict[int, str]:
    async with db() as s:
        rows = await s.execute(
            text("SELECT version, status FROM documents WHERE doc_id = :d"),
            {"d": doc_id},
        )
        return {r[0]: r[1] for r in rows.all()}


async def chunk_count(db: async_sessionmaker[AsyncSession], doc_id: str) -> int:
    async with db() as s:
        n: int = (
            await s.execute(
                text("SELECT count(*) FROM chunks WHERE doc_id = :d"), {"d": doc_id}
            )
        ).scalar_one()
        return n


async def wait_status(
    db: async_sessionmaker[AsyncSession], doc_id: str, version: int, status: str
) -> None:
    async def check() -> bool:
        current = (await statuses(db, doc_id)).get(version)
        if current == "failed" and status != "failed":
            raise AssertionError(
                f"{doc_id} v{version} failed (check the ingest worker / DLQ)"
            )
        return current == status

    await wait_for(check, f"{doc_id} v{version} -> {status}")


async def create(
    api: httpx.AsyncClient, doc: dict[str, Any], key: str
) -> dict[str, Any]:
    r = await api.post("/v1/documents", json=doc, headers={"Idempotency-Key": key})
    assert r.status_code == 202, r.text
    body: dict[str, Any] = r.json()
    return body


async def upsert_event(
    db: async_sessionmaker[AsyncSession], doc_id: str
) -> tuple[str, bytes]:
    async with db() as s:
        row = (
            (
                await s.execute(
                    text(
                        "SELECT event_id, payload FROM outbox "
                        "WHERE partition_key = :d AND topic = 'documents.upsert' "
                        "ORDER BY created_at LIMIT 1"
                    ),
                    {"d": doc_id},
                )
            )
            .mappings()
            .one()
        )
    payload = (
        row["payload"]
        if isinstance(row["payload"], dict)
        else json.loads(row["payload"])
    )
    return str(row["event_id"]), json.dumps(payload, sort_keys=True).encode()


async def redeliver(
    producer: AIOKafkaProducer, doc_id: str, event_id: str, value: bytes, times: int
) -> None:
    for _ in range(times):
        await producer.send_and_wait(
            "documents.upsert",
            value=value,
            key=doc_id.encode(),
            headers=[("event_id", event_id.encode())],
        )


async def test_1_counts(
    api: httpx.AsyncClient, db: async_sessionmaker[AsyncSession]
) -> None:
    docs = [
        sop(f"{RUN}-count-{i}", f"## Scope\nCount check document {i}.")
        for i in range(3)
    ]
    r = await api.post(
        "/v1/documents:batch",
        json={"documents": docs},
        headers={"Idempotency-Key": f"{RUN}-batch"},
    )
    assert r.status_code == 202, r.text
    assert r.json()["count"] == 3
    for d in docs:
        await wait_status(db, d["doc_id"], 1, "active")
        assert await chunk_count(db, d["doc_id"]) >= 1

    async with db() as s:
        null_embs = (
            await s.execute(text("SELECT count(*) FROM chunks WHERE embedding IS NULL"))
        ).scalar_one()
        stuck = (
            await s.execute(
                text(
                    "SELECT count(*) FROM documents "
                    "WHERE status = 'pending' AND created_at < now() - interval '10 minutes'"
                )
            )
        ).scalar_one()
    assert null_embs == 0
    assert stuck == 0, (
        "documents stuck in 'pending' for >10 min (worker down or lagging?)"
    )


async def test_2_idempotency(
    api: httpx.AsyncClient,
    db: async_sessionmaker[AsyncSession],
    producer: AIOKafkaProducer,
) -> None:
    doc_id = f"{RUN}-idem"
    for _ in range(3):
        body = await create(
            api, sop(doc_id, "## Scope\nIdempotent POST."), f"{RUN}-idem-key"
        )
        assert body["version"] == 1
    await wait_status(db, doc_id, 1, "active")
    assert await statuses(db, doc_id) == {1: "active"}
    chunks_before = await chunk_count(db, doc_id)

    event_id, value = await upsert_event(db, doc_id)
    await redeliver(producer, doc_id, event_id, value, times=3)
    await wait_ingest_caught_up()

    assert await chunk_count(db, doc_id) == chunks_before
    assert await statuses(db, doc_id) == {1: "active"}


async def test_3_replacement(
    api: httpx.AsyncClient, db: async_sessionmaker[AsyncSession]
) -> None:
    ids = [f"{RUN}-ecfr-1005.{sec}" for sec in ("10", "33", "36")]
    for doc_id in ids:
        doc = {
            "doc_id": doc_id,
            "source": "ecfr",
            "title": doc_id,
            "content": "Historical text.",
        }
        await create(api, doc, f"{RUN}-v1-{doc_id}")
    for doc_id in ids:
        await wait_status(db, doc_id, 1, "active")

    for doc_id in ids:
        r = await api.put(
            f"/v1/documents/{doc_id}",
            json={
                "source": "ecfr",
                "title": doc_id,
                "content": "Amended text with new disclosures.",
            },
            headers={"Idempotency-Key": f"{RUN}-v2-{doc_id}"},
        )
        assert r.status_code == 202, r.text
        assert r.json()["version"] == 2
    for doc_id in ids:
        await wait_status(db, doc_id, 2, "active")
        assert await statuses(db, doc_id) == {1: "superseded", 2: "active"}

    async with db() as s:
        versions = {
            r[0]
            for r in (
                await s.execute(
                    text(
                        "SELECT DISTINCT c.version FROM chunks c "
                        "JOIN documents d USING (doc_id, version) "
                        "WHERE d.status = 'active' AND c.doc_id = ANY(:ids)"
                    ),
                    {"ids": ids},
                )
            ).all()
        }
    assert versions == {2}


async def test_4_deletion(
    api: httpx.AsyncClient, db: async_sessionmaker[AsyncSession]
) -> None:
    doc_id = f"{RUN}-delete"
    await create(api, sop(doc_id, "## Scope\nTo be deleted."), f"{RUN}-del-create")
    await wait_status(db, doc_id, 1, "active")
    assert await chunk_count(db, doc_id) >= 1

    r = await api.delete(
        f"/v1/documents/{doc_id}", headers={"Idempotency-Key": f"{RUN}-del"}
    )
    assert r.status_code == 202, r.text

    async def chunks_gone() -> bool:
        return await chunk_count(db, doc_id) == 0

    await wait_for(chunks_gone, f"chunks of {doc_id} removed by delete worker")
    rv = await api.get(f"/v1/documents/{doc_id}/versions")
    assert rv.status_code == 200
    assert [v["status"] for v in rv.json()] == ["deleted"]


async def test_5_poison_message(
    api: httpx.AsyncClient,
    db: async_sessionmaker[AsyncSession],
    producer: AIOKafkaProducer,
) -> None:
    dlq = AIOKafkaConsumer(
        bootstrap_servers=get_settings().kafka_bootstrap_servers,
        enable_auto_commit=False,
    )
    await dlq.start()
    try:
        partitions = await topic_partitions("documents.upsert.dlq")
        dlq.assign(partitions)
        await dlq.seek_to_end(*partitions)
        for tp in partitions:
            await dlq.position(tp)

        poison_id = str(uuid.uuid4())
        missing = f"{RUN}-does-not-exist"
        await producer.send_and_wait(
            "documents.upsert",
            value=json.dumps({"doc_id": missing, "version": 1}).encode(),
            key=missing.encode(),
            headers=[("event_id", poison_id.encode())],
        )

        found = False
        deadline = time.monotonic() + TIMEOUT_S
        while not found and time.monotonic() < deadline:
            batches = await dlq.getmany(timeout_ms=1000)
            for records in batches.values():
                for rec in records:
                    headers = {k: v.decode() for k, v in (rec.headers or ())}
                    if headers.get("event_id") == poison_id:
                        found = True
        assert found, "poison message did not reach documents.upsert.dlq"
    finally:
        await dlq.stop()

    doc_id = f"{RUN}-after-poison"
    await create(api, sop(doc_id, "## Scope\nStill consuming."), f"{RUN}-after-poison")
    await wait_status(db, doc_id, 1, "active")


async def test_6_crash_safety_redelivery(
    api: httpx.AsyncClient,
    db: async_sessionmaker[AsyncSession],
    producer: AIOKafkaProducer,
) -> None:
    """A worker crash before the offset commit means Kafka re-delivers the event.

    Simulates that re-delivery (including racing copies) and checks the document is activated
    exactly once. The hard-kill drill (`kill -9` the worker mid-batch) stays manual; the global
    invariants below also catch damage from such a drill if run just before this suite.
    """
    doc_id = f"{RUN}-crash"
    await create(api, sop(doc_id, "## Scope\nSurvives re-delivery."), f"{RUN}-crash")
    event_id, value = await upsert_event(db, doc_id)
    await redeliver(producer, doc_id, event_id, value, times=3)
    await wait_status(db, doc_id, 1, "active")
    await wait_ingest_caught_up()

    chunks = await chunk_count(db, doc_id)
    assert await statuses(db, doc_id) == {1: "active"}
    async with db() as s:
        expected = (
            await s.execute(
                text(
                    "SELECT count(DISTINCT chunk_index) FROM chunks WHERE doc_id = :d"
                ),
                {"d": doc_id},
            )
        ).scalar_one()
        dup_chunks = (
            await s.execute(
                text(
                    "SELECT count(*) FROM (SELECT 1 FROM chunks "
                    "GROUP BY doc_id, version, chunk_index HAVING count(*) > 1) x"
                )
            )
        ).scalar_one()
        multi_active = (
            await s.execute(
                text(
                    "SELECT count(*) FROM (SELECT 1 FROM documents WHERE status = 'active' "
                    "GROUP BY doc_id HAVING count(*) > 1) x"
                )
            )
        ).scalar_one()
    assert chunks == expected
    assert dup_chunks == 0
    assert multi_active == 0

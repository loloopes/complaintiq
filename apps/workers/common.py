"""Shared Kafka consumer loop: dedupe-friendly processing, retries, DLQ, manual commits."""

from __future__ import annotations

import asyncio
import json
from collections.abc import Awaitable, Callable
from dataclasses import dataclass
from typing import Any
from uuid import UUID

import structlog
from aiokafka import AIOKafkaConsumer, AIOKafkaProducer, ConsumerRecord, TopicPartition

from packages.core.config import get_settings

log = structlog.get_logger()

MAX_ATTEMPTS = 3


@dataclass(frozen=True)
class Event:
    event_id: UUID
    key: str
    payload: dict[str, Any]


class PermanentError(Exception):
    """Errors that retrying won't fix (malformed messages); sent straight to the DLQ."""


Handler = Callable[[Event], Awaitable[str]]
FailureHook = Callable[[Event, Exception], Awaitable[None]]


def headers_dict(record: ConsumerRecord[bytes, bytes]) -> dict[str, str]:
    return {k: v.decode() for k, v in (record.headers or ())}


def parse_event(record: ConsumerRecord[bytes, bytes]) -> Event:
    headers = headers_dict(record)
    try:
        event_id = UUID(headers["event_id"])
        payload = json.loads(record.value or b"{}")
    except (KeyError, ValueError) as exc:
        raise PermanentError(f"Malformed message: {exc}") from exc
    if not isinstance(payload, dict):
        raise PermanentError("Message payload is not a JSON object")
    return Event(event_id=event_id, key=(record.key or b"").decode(), payload=payload)


def make_producer() -> AIOKafkaProducer:
    return AIOKafkaProducer(
        bootstrap_servers=get_settings().kafka_bootstrap_servers,
        enable_idempotence=True,
        acks="all",
    )


async def send_to_dlq(
    producer: AIOKafkaProducer,
    record: ConsumerRecord[bytes, bytes],
    error: Exception,
) -> None:
    headers = [
        (k, v) for k, v in (record.headers or ()) if k not in {"error", "source_topic"}
    ]
    headers += [
        ("error", f"{type(error).__name__}: {error}"[:2000].encode()),
        ("source_topic", record.topic.encode()),
    ]
    await producer.send_and_wait(
        f"{record.topic}.dlq", value=record.value, key=record.key, headers=headers
    )


async def run_consumer(
    *,
    topic: str,
    group_id: str,
    handler: Handler,
    on_permanent_failure: FailureHook | None = None,
) -> None:
    """Consume `topic`, retry the handler up to 3 times, DLQ on failure, commit after processing."""
    settings = get_settings()
    consumer = AIOKafkaConsumer(
        topic,
        bootstrap_servers=settings.kafka_bootstrap_servers,
        group_id=group_id,
        enable_auto_commit=False,
        auto_offset_reset="earliest",
    )
    producer = make_producer()
    await consumer.start()
    await producer.start()
    log.info("worker.started", topic=topic, group_id=group_id)
    try:
        async for record in consumer:
            await _process_record(record, handler, producer, on_permanent_failure)
            tp = TopicPartition(record.topic, record.partition)
            await consumer.commit({tp: record.offset + 1})
    finally:
        await consumer.stop()
        await producer.stop()
        log.info("worker.stopped", topic=topic, group_id=group_id)


async def _process_record(
    record: ConsumerRecord[bytes, bytes],
    handler: Handler,
    producer: AIOKafkaProducer,
    on_permanent_failure: FailureHook | None,
) -> None:
    ctx = {
        "topic": record.topic,
        "partition": record.partition,
        "offset": record.offset,
    }
    try:
        event = parse_event(record)
    except PermanentError as exc:
        log.error("worker.malformed", error=str(exc), **ctx)
        await send_to_dlq(producer, record, exc)
        return

    last_error: Exception | None = None
    for attempt in range(1, MAX_ATTEMPTS + 1):
        try:
            outcome = await handler(event)
            log.info(
                "worker.processed", event_id=str(event.event_id), outcome=outcome, **ctx
            )
            return
        except PermanentError as exc:
            last_error = exc
            log.error(
                "worker.permanent_error",
                event_id=str(event.event_id),
                error=repr(exc),
                **ctx,
            )
            break
        except Exception as exc:  # noqa: BLE001 - any failure is retried, then DLQ'd
            last_error = exc
            log.warning(
                "worker.attempt_failed",
                event_id=str(event.event_id),
                attempt=attempt,
                error=repr(exc),
                **ctx,
            )
            if attempt < MAX_ATTEMPTS:
                await asyncio.sleep(2**attempt)

    assert last_error is not None
    if on_permanent_failure is not None:
        await on_permanent_failure(event, last_error)
    await send_to_dlq(producer, record, last_error)
    log.error("worker.dead_lettered", event_id=str(event.event_id), **ctx)

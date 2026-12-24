"""Re-publish dead-lettered messages to their source topic after a fix (`make dlq-replay`)."""

from __future__ import annotations

import argparse
import asyncio
import json

import structlog
from aiokafka import AIOKafkaConsumer
from sqlalchemy import text

from apps.workers.common import make_producer
from packages.core.config import get_settings
from packages.core.db import get_session_factory

log = structlog.get_logger()

RESET_FAILED_SQL = text(
    "UPDATE documents SET status = 'pending' WHERE doc_id = :d AND version = :v AND status = 'failed'"
)


async def replay(topic: str, idle_timeout_ms: int) -> int:
    factory = get_session_factory()
    consumer = AIOKafkaConsumer(
        f"{topic}.dlq",
        bootstrap_servers=get_settings().kafka_bootstrap_servers,
        group_id="dlq-replay",
        enable_auto_commit=False,
        auto_offset_reset="earliest",
    )
    producer = make_producer()
    await consumer.start()
    await producer.start()
    replayed = 0
    try:
        while True:
            batches = await consumer.getmany(timeout_ms=idle_timeout_ms)
            if not batches:
                break
            for records in batches.values():
                for record in records:
                    if topic == "documents.upsert":
                        payload = json.loads(record.value or b"{}")
                        if "doc_id" in payload and "version" in payload:
                            async with factory() as session, session.begin():
                                await session.execute(
                                    RESET_FAILED_SQL,
                                    {
                                        "d": payload["doc_id"],
                                        "v": int(payload["version"]),
                                    },
                                )
                    headers = [
                        (k, v)
                        for k, v in (record.headers or ())
                        if k not in {"error", "source_topic"}
                    ]
                    await producer.send_and_wait(
                        topic, value=record.value, key=record.key, headers=headers
                    )
                    replayed += 1
            await consumer.commit()
    finally:
        await consumer.stop()
        await producer.stop()
    log.info("dlq_replay.complete", topic=topic, replayed=replayed)
    return replayed


def main() -> None:
    parser = argparse.ArgumentParser(
        description="Replay DLQ messages to their source topic."
    )
    parser.add_argument(
        "--topic", default="documents.upsert", help="Source topic (without .dlq)"
    )
    parser.add_argument("--idle-timeout-ms", type=int, default=3000)
    args = parser.parse_args()
    asyncio.run(replay(args.topic, args.idle_timeout_ms))


if __name__ == "__main__":
    main()

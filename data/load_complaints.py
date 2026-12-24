"""Bulk-load structured CFPB complaints from Parquet into Postgres with outbox events."""

from __future__ import annotations

import argparse
import json
from pathlib import Path
from typing import Any

import polars as pl
import psycopg
import structlog
from pydantic_settings import BaseSettings, SettingsConfigDict

log = structlog.get_logger()

DATA_COLUMNS = [
    "date_received",
    "product",
    "sub_product",
    "issue",
    "sub_issue",
    "company",
    "state",
    "zip_code",
    "tags",
    "submitted_via",
    "date_sent",
    "company_response",
    "company_public_response",
    "timely_response",
    "consumer_disputed",
    "narrative",
    "split",
]
ALL_COLUMNS = ["complaint_id", *DATA_COLUMNS]


class LoaderSettings(BaseSettings):
    model_config = SettingsConfigDict(env_file=".env", extra="ignore")

    database_url: str


def to_psycopg_dsn(url: str) -> str:
    """Convert SQLAlchemy asyncpg URL to a standard libpq/psycopg DSN."""
    return url.replace("postgresql+asyncpg://", "postgresql://", 1)


def build_upsert_sql() -> str:
    cols = ", ".join(ALL_COLUMNS)
    placeholders = ", ".join(["%s"] * len(ALL_COLUMNS))
    set_clause = ", ".join(f"{c} = EXCLUDED.{c}" for c in DATA_COLUMNS)
    lhs = ", ".join(f"complaints.{c}" for c in DATA_COLUMNS)
    rhs = ", ".join(f"EXCLUDED.{c}" for c in DATA_COLUMNS)
    return (
        f"INSERT INTO complaints ({cols}) VALUES ({placeholders}) "
        f"ON CONFLICT (complaint_id) DO UPDATE SET {set_clause}, ingested_at = now() "
        f"WHERE ({lhs}) IS DISTINCT FROM ({rhs})"
    )


UPSERT_SQL = build_upsert_sql()
OUTBOX_SQL = (
    "INSERT INTO outbox (topic, partition_key, payload, headers) "
    "VALUES (%s, %s, %s::jsonb, %s::jsonb)"
)


def load_parquet(
    parquet_path: Path,
    dsn: str,
    batch_size: int = 1000,
) -> tuple[int, int, int]:
    """Load parquet in batches; returns (total_rows, upserted_rows, outbox_events)."""
    df = pl.read_parquet(parquet_path).select(ALL_COLUMNS)
    total_rows = len(df)
    total_upserted = 0
    total_events = 0

    with psycopg.connect(dsn) as conn:
        for batch_idx, offset in enumerate(range(0, total_rows, batch_size)):
            batch_df = df.slice(offset, batch_size)
            rows = list(batch_df.iter_rows())
            if not rows:
                continue

            with conn.transaction():
                upserted_in_batch = 0
                with conn.cursor() as cur:
                    for row in rows:
                        cur.execute(UPSERT_SQL, row)
                        upserted_in_batch += cur.rowcount

                    if upserted_in_batch > 0:
                        ids = [r[0] for r in rows]
                        payload: dict[str, Any] = {
                            "batch_index": batch_idx,
                            "parquet": parquet_path.name,
                            "rows_in_batch": len(rows),
                            "rows_upserted": upserted_in_batch,
                            "complaint_id_min": min(ids),
                            "complaint_id_max": max(ids),
                        }
                        cur.execute(
                            OUTBOX_SQL,
                            (
                                "complaints.ingested",
                                f"{parquet_path.stem}:{batch_idx}",
                                json.dumps(payload),
                                json.dumps({}),
                            ),
                        )
                        total_events += 1

            total_upserted += upserted_in_batch
            log.info(
                "complaints.batch.loaded",
                batch_index=batch_idx,
                rows_in_batch=len(rows),
                rows_upserted=upserted_in_batch,
            )

    return total_rows, total_upserted, total_events


def parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser(
        description="Bulk-load structured CFPB complaints into Postgres."
    )
    parser.add_argument(
        "--parquet",
        type=Path,
        default=Path("data/processed/cfpb_5k.parquet"),
        help="Path to processed CFPB parquet file",
    )
    parser.add_argument(
        "--batch-size",
        type=int,
        default=1000,
        help="Number of rows per transaction batch",
    )
    return parser.parse_args()


def main() -> None:
    args = parse_args()
    settings = LoaderSettings()  # type: ignore[call-arg]
    dsn = to_psycopg_dsn(settings.database_url)

    log.info(
        "complaints.load.start",
        parquet=str(args.parquet),
        batch_size=args.batch_size,
    )
    total, upserted, events = load_parquet(
        args.parquet, dsn=dsn, batch_size=args.batch_size
    )
    log.info(
        "complaints.load.complete",
        total_rows=total,
        rows_upserted=upserted,
        outbox_events=events,
    )


if __name__ == "__main__":
    main()

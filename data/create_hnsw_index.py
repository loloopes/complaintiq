"""Create the pgvector HNSW index after the first bulk load."""

from __future__ import annotations

import os

import psycopg
import structlog
from pydantic_settings import BaseSettings, SettingsConfigDict

log = structlog.get_logger()

INDEX_SQL = """
CREATE INDEX CONCURRENTLY IF NOT EXISTS chunks_emb_hnsw
ON chunks USING hnsw (embedding vector_cosine_ops)
WITH (m = 16, ef_construction = 64)
"""


class IndexSettings(BaseSettings):
    model_config = SettingsConfigDict(env_file=".env", extra="ignore")

    database_url_migrations: str = (
        "postgresql://app_owner:devowner@localhost:5432/complaintiq"
    )


def _sync_dsn(url: str) -> str:
    return url.replace("postgresql+asyncpg://", "postgresql://", 1)


def main() -> None:
    settings = IndexSettings()
    dsn = _sync_dsn(
        os.getenv("DATABASE_URL_MIGRATIONS", settings.database_url_migrations)
    )
    with psycopg.connect(dsn, autocommit=True) as conn:
        conn.execute(INDEX_SQL)
        row = conn.execute(
            "SELECT indexname FROM pg_indexes WHERE indexname = 'chunks_emb_hnsw'"
        ).fetchone()
    if row is None:
        raise SystemExit("HNSW index chunks_emb_hnsw was not created")
    log.info("hnsw.ready", index=row[0])


if __name__ == "__main__":
    main()

"""initial schema

Revision ID: 256760a1ae74
Revises:
Create Date: 2026-12-24 13:45:47.349509

"""

from typing import Sequence, Union

from alembic import op


# revision identifiers, used by Alembic.
revision: str = "256760a1ae74"
down_revision: Union[str, Sequence[str], None] = None
branch_labels: Union[str, Sequence[str], None] = None
depends_on: Union[str, Sequence[str], None] = None


def upgrade() -> None:
    """Upgrade schema."""
    # roles: owner runs migrations; app_rw = API/workers; app_ro = Text-to-SQL tool only
    # (roles are created in infra/postgres/bootstrap.sql; extensions need superuser, so they live there too)
    op.execute("CREATE EXTENSION IF NOT EXISTS vector")
    op.execute("CREATE EXTENSION IF NOT EXISTS pgcrypto")

    op.execute("""
        CREATE TABLE complaints (
          complaint_id      bigint PRIMARY KEY,
          date_received     date NOT NULL,
          product           text NOT NULL,
          sub_product       text,
          issue             text,
          sub_issue         text,
          company           text NOT NULL,
          state             char(2),
          zip_code          text,
          tags              text,
          submitted_via     text,
          date_sent         date,
          company_response  text,
          company_public_response text,
          timely_response   boolean,
          consumer_disputed text,
          narrative         text NOT NULL,
          split             text NOT NULL CHECK (split IN ('corpus','dev','test')),
          ingested_at       timestamptz NOT NULL DEFAULT now()
        )
    """)
    op.execute("CREATE INDEX ON complaints (product, state, date_received)")
    op.execute("CREATE INDEX ON complaints (company)")

    op.execute("""
        CREATE TABLE documents (
          doc_id        text NOT NULL,
          version       int  NOT NULL,
          source        text NOT NULL CHECK (source IN ('cfpb_narrative','ecfr','sop')),
          title         text,
          content       text NOT NULL,
          content_hash  text NOT NULL,
          status        text NOT NULL CHECK (status IN ('pending','active','superseded','deleted','failed')),
          product       text,             -- denormalized for RLS/filters (narratives only)
          state         char(2),
          metadata      jsonb NOT NULL DEFAULT '{}',
          created_by    text NOT NULL,
          created_at    timestamptz NOT NULL DEFAULT now(),
          PRIMARY KEY (doc_id, version)
        )
    """)
    op.execute(
        "CREATE UNIQUE INDEX documents_one_active ON documents (doc_id) WHERE status = 'active'"
    )

    op.execute("""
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
    """)
    op.execute("CREATE INDEX chunks_tsv_gin ON chunks USING gin (tsv)")
    # create the HNSW index AFTER the first bulk load (much faster):
    # CREATE INDEX chunks_emb_hnsw ON chunks USING hnsw (embedding vector_cosine_ops) WITH (m = 16, ef_construction = 64);

    op.execute("""
        CREATE TABLE outbox (
          event_id      uuid PRIMARY KEY DEFAULT gen_random_uuid(),
          topic         text NOT NULL,
          partition_key text NOT NULL,
          payload       jsonb NOT NULL,
          headers       jsonb NOT NULL DEFAULT '{}',   -- carries W3C traceparent (Phase 6)
          created_at    timestamptz NOT NULL DEFAULT now(),
          published_at  timestamptz
        )
    """)
    op.execute(
        "CREATE INDEX outbox_unpublished ON outbox (created_at) WHERE published_at IS NULL"
    )

    op.execute("""
        CREATE TABLE processed_events (
          event_id     uuid PRIMARY KEY,
          consumer     text NOT NULL,
          processed_at timestamptz NOT NULL DEFAULT now()
        )
    """)

    op.execute("""
        CREATE TABLE idempotency_keys (
          key           text PRIMARY KEY,
          scope         text NOT NULL,                 -- e.g. 'POST /documents', 'tool:update_case_status'
          request_hash  text NOT NULL,
          status        text NOT NULL CHECK (status IN ('in_progress','completed','failed')),
          response      jsonb,
          created_at    timestamptz NOT NULL DEFAULT now(),
          expires_at    timestamptz NOT NULL DEFAULT now() + interval '7 days'
        )
    """)

    # app_rw gets DML on all tables; app_ro gets SELECT only on views (Phase 3)
    op.execute(
        "GRANT SELECT, INSERT, UPDATE, DELETE ON ALL TABLES IN SCHEMA public TO app_rw"
    )
    op.execute(
        "ALTER DEFAULT PRIVILEGES IN SCHEMA public GRANT SELECT, INSERT, UPDATE, DELETE ON TABLES TO app_rw"
    )


def downgrade() -> None:
    """Downgrade schema."""
    op.execute(
        "ALTER DEFAULT PRIVILEGES IN SCHEMA public REVOKE SELECT, INSERT, UPDATE, DELETE ON TABLES FROM app_rw"
    )
    op.execute("DROP TABLE IF EXISTS idempotency_keys")
    op.execute("DROP TABLE IF EXISTS processed_events")
    op.execute("DROP TABLE IF EXISTS outbox")
    op.execute("DROP TABLE IF EXISTS chunks")
    op.execute("DROP TABLE IF EXISTS documents")
    op.execute("DROP TABLE IF EXISTS complaints")

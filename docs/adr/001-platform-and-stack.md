# 001. Platform and stack

Date: 2027-01-01 · Status: Accepted

## Context

ComplaintIQ is a two-node lab platform: `ops-node` (laptop) for development, load tests, and later observability/identity; `gpu-node` (desktop, 16 GB NVIDIA) for model serving and the data plane after Phase 1 Step 9. Until the desktop arrived, Phase 0 and Phase 1 ran on the laptop with a temporary Compose data stack.

Forces:

- One store is needed for complaints, document versions, 1024-dim embeddings, outbox rows, and idempotency keys.
- Secrets must not land in git. `.env` is local-only.
- Docker-published ports bypass `ufw`, so binding to `0.0.0.0` exposes Postgres/Redis/Kafka on the LAN.
- The laptop has no NVIDIA GPU, so embeddings during Phase 1 use the TEI CPU image with the same HTTP API as the GPU image.

## Options

1. **Dedicated vector DB (Qdrant / Weaviate / Milvus) + Postgres.** Stronger vector scale later; two systems to operate, backup, and authorize.
2. **Postgres 17 + pgvector, Redis 8, Redpanda, TEI, FastAPI.** One transactional store, native SQL for Text-to-SQL later, Compose now and k3s in Phase 9.
3. **Hosted embeddings + hosted LLM only.** Less ops; recurring cost, data leaves the lab, weaker Phase 2 quantization study.

## Decision

Adopt option 2:

- Python 3.12 + `uv`, FastAPI, SQLAlchemy 2 async, Alembic.
- Postgres 17 + pgvector `0.8.0-pg17` as the system of record.
- Redis 8 for cache/streams/idempotency fast-path (pinned `8.12.2` at laptop wrap-up).
- Redpanda as the Kafka API for the outbox.
- `BAAI/bge-m3` on TEI (`cpu-1.6` on the laptop).
- `sops` + `age` for secrets in git; age private key stays on the operator machine and is backed up offline.
- Laptop data-stack ports bind to `${BIND_IP:-127.0.0.1}`. On `gpu-node`, `BIND_IP` becomes the Tailscale IP.

## Consequences

- Vector scale is weaker than a dedicated DB at tens of millions of chunks; acceptable for the 5k laptop set and the planned 50k–200k corpus.
- Redis 7 was used during the first laptop bring-up and is replaced with Redis 8 before leaving Phase 1.
- The HNSW index is created after the bulk load, not in the initial migration.
- `gpu-node` Phase 0 items (NVIDIA runtime, Tailscale ping) are already in place; the 50k load belongs on that node in Step 9, not on the laptop.
- Follow-up: copy the age identity to `gpu-node` before rendering secrets there; never commit `.env` or the age private key.

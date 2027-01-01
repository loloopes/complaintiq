# Pinned versions

Recorded 2027-01-01 while closing the laptop Phase 0/1 wrap-up. Image tags live in `.env`; this file is the human-readable pin log.

## Data stack (laptop, temporary until Phase 1 Step 9)

| Component | Pin | Notes |
|---|---|---|
| Postgres + pgvector | `pgvector/pgvector:0.8.0-pg17` | Laptop working set is 5,000 complaints |
| Redis | `redis:8.12.2` | Guide requires Redis 8 (vector index / streams later) |
| Redpanda | `docker.redpanda.com/redpandadata/redpanda:v24.3.1` | Single broker, RF=1 lab limitation |
| Redpanda Console | `docker.redpanda.com/redpandadata/console:v2.8.5` | |
| TEI CPU | `ghcr.io/huggingface/text-embeddings-inference:cpu-1.6` | `BAAI/bge-m3`, 1024-dim |

## Secrets tooling

| Tool | Pin |
|---|---|
| sops | 3.13.3 |
| age | 1.4.0 |

## Deferred to gpu-node / later phases

TEI GPU, vLLM, model Hugging Face revisions, Keycloak, and the observability images are pinned when those phases start.

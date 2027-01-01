# 002. Event-driven ingestion with outbox and idempotency

Date: 2027-01-01 · Status: Accepted

## Context

Document writes (SOPs, eCFR sections, CFPB narratives) must support add / replace / delete, version history, and crash-safe embedding. Dual-writing Postgres and Kafka from the API would drop or duplicate events under retries. Ingest is slower than the write path, especially on laptop CPU TEI.

Lab constraint: one Redpanda broker, replication factor 1. Production would use ≥ 3 brokers.

## Options

1. **Synchronous embed in the API request.** Simple; request latency includes chunk+embed, and a TEI blip fails the write.
2. **API writes Kafka directly, then Postgres (or the reverse).** Dual-write races; a crash between the two stores leaves the corpus inconsistent.
3. **Transactional outbox + relay + idempotent consumers.** Extra moving parts; the document row and outbox row commit together, then at-least-once delivery with consumer dedupe.

## Decision

Adopt option 3.

- Write APIs require `Idempotency-Key`. The key row, business write, and outbox insert share one DB transaction.
- Replace is content-hash aware: identical content is a no-op; otherwise a new `pending` version is inserted and `documents.upsert` is enqueued.
- Delete marks the document `deleted` immediately and enqueues `documents.delete` so search drops it before chunk cleanup finishes.
- The outbox relay publishes with `acks=all` and an idempotent producer, then marks `published_at`. A crash between publish and commit can redeliver; consumers key off `event_id` in `processed_events`.
- The ingest worker chunks, embeds via TEI, then in one transaction inserts chunks, supersedes the previous active version, activates the new version, and records the event. Stale/out-of-order versions are skipped. After 3 failures the document is `failed` and the message goes to `documents.upsert.dlq`.
- Seed jobs use deterministic keys `seed:{doc_id}:{content_hash}` so re-runs are no-ops.

## Consequences

- Delivery is at-least-once; processing is effectively-once because of `processed_events` and unique `(doc_id, version, chunk_index)`.
- RF=1 means a disk loss on the broker can drop unpublished lag; acceptable in the lab and recorded here.
- The HNSW index is built after the bulk seed (`CREATE INDEX CONCURRENTLY`), not during row-by-row ingest.
- Laptop Phase 1 proved this path on 5,000 complaints, 12 SOPs, and eCFR current + 3 historical replacements. The 50,000-row reload is Phase 1 Step 9 on `gpu-node` with GPU TEI.
- Follow-up: Phase 6 puts W3C `traceparent` in outbox headers; Phase 3 adds hybrid search over the active chunks this pipeline writes.

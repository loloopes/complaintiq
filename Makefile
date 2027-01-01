.PHONY: up-data down-data migrate lint test accept-real data-dev index-hnsw secrets-encrypt secrets-decrypt api relay ingest-worker delete-worker dlq-replay

up-data:   ; docker compose -f infra/compose/docker-compose.data.yml --env-file .env up -d
down-data: ; docker compose -f infra/compose/docker-compose.data.yml down
migrate:   ; uv run alembic upgrade head
lint:      ; uv run ruff check . && uv run ruff format --check . && uv run mypy packages
test:      ; uv run pytest -q --cov=packages
accept-real: ; REAL_STACK=1 uv run pytest tests/e2e/test_ingestion_real_stack.py -v
data-dev:  ; uv run python -m data.download_cfpb --sample 5000
index-hnsw: ; uv run python -m data.create_hnsw_index
secrets-encrypt: ; sops --encrypt --in-place secrets/dev.yaml
secrets-decrypt: ; uv run python scripts/render_env.py --force

api:           ; uv run uvicorn apps.api.main:app --reload --host 0.0.0.0 --port 8000
relay:         ; uv run python -m apps.workers.outbox_relay
ingest-worker: ; uv run python -m apps.workers.ingest_worker
delete-worker: ; uv run python -m apps.workers.delete_worker
dlq-replay:    ; uv run python -m apps.workers.dlq_replay --topic documents.upsert

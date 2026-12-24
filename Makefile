.PHONY: up-data down-data migrate lint test data-dev

up-data:   ; docker compose -f infra/compose/docker-compose.data.yml --env-file .env up -d
down-data: ; docker compose -f infra/compose/docker-compose.data.yml down
migrate:   ; uv run alembic upgrade head
lint:      ; uv run ruff check . && uv run ruff format --check . && uv run mypy packages
test:      ; uv run pytest -q --cov=packages
data-dev:  ; uv run python -m data.download_cfpb --sample 5000

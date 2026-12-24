"""Application configuration loaded from environment variables."""

from __future__ import annotations

from functools import lru_cache

from pydantic_settings import BaseSettings, SettingsConfigDict


class Settings(BaseSettings):
    model_config = SettingsConfigDict(env_file=".env", extra="ignore")

    deploy_env: str = "dev"
    database_url: str = "postgresql+asyncpg://app_rw:dev@localhost:5432/complaintiq"
    redis_url: str = "redis://localhost:6379/0"
    kafka_bootstrap_servers: str = "localhost:19092"
    tei_embed_url: str = "http://localhost:8003"
    embed_tokenizer: str = "BAAI/bge-m3"
    embed_dim: int = 1024


@lru_cache(maxsize=1)
def get_settings() -> Settings:
    return Settings()

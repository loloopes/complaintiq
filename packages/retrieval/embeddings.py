"""Embedding clients (Hugging Face TEI) with batching and retries."""

from __future__ import annotations

from typing import Protocol

import httpx
from tenacity import (
    retry,
    retry_if_exception_type,
    stop_after_attempt,
    wait_exponential,
)

EMBED_BATCH_SIZE = 32


class Embedder(Protocol):
    async def embed(self, texts: list[str]) -> list[list[float]]: ...


class TEIEmbedder:
    """Calls TEI `/embed` in fixed-size batches."""

    def __init__(
        self,
        base_url: str,
        *,
        expected_dim: int,
        batch_size: int = EMBED_BATCH_SIZE,
        timeout: float = 120.0,
    ) -> None:
        self._client = httpx.AsyncClient(base_url=base_url, timeout=timeout)
        self._expected_dim = expected_dim
        self._batch_size = batch_size

    async def aclose(self) -> None:
        await self._client.aclose()

    @retry(
        retry=retry_if_exception_type(httpx.HTTPError),
        wait=wait_exponential(multiplier=1, min=1, max=8),
        stop=stop_after_attempt(3),
        reraise=True,
    )
    async def _embed_batch(self, batch: list[str]) -> list[list[float]]:
        resp = await self._client.post(
            "/embed", json={"inputs": batch, "truncate": True}
        )
        resp.raise_for_status()
        vectors: list[list[float]] = resp.json()
        if len(vectors) != len(batch):
            raise ValueError(
                f"TEI returned {len(vectors)} vectors for {len(batch)} inputs"
            )
        for vec in vectors:
            if len(vec) != self._expected_dim:
                raise ValueError(
                    f"Expected {self._expected_dim}-dim embedding, got {len(vec)}"
                )
        return vectors

    async def embed(self, texts: list[str]) -> list[list[float]]:
        out: list[list[float]] = []
        for start in range(0, len(texts), self._batch_size):
            out.extend(await self._embed_batch(texts[start : start + self._batch_size]))
        return out

"""Token-aware chunking for regulations, SOPs, and complaint narratives."""

from __future__ import annotations

import re
from dataclasses import dataclass
from functools import lru_cache
from typing import Any

from langchain_text_splitters import RecursiveCharacterTextSplitter
from tokenizers import CompiledTokenizer, Tokenizer

from packages.core.config import get_settings

CHUNK_TOKENS = 512
CHUNK_OVERLAP = 64
MIN_BODY_TOKENS = 128

_HEADING_RE = re.compile(r"^#{1,6}\s+(.+?)\s*$")


@dataclass(frozen=True)
class Chunk:
    index: int
    text: str
    metadata: dict[str, Any]


@lru_cache(maxsize=1)
def _tokenizer() -> CompiledTokenizer:
    return Tokenizer.from_pretrained(get_settings().embed_tokenizer).compile()


def count_tokens(text: str) -> int:
    return len(_tokenizer().encode(text, add_special_tokens=False).ids)


def _split(text: str, budget: int) -> list[str]:
    splitter = RecursiveCharacterTextSplitter(
        chunk_size=max(budget, MIN_BODY_TOKENS),
        chunk_overlap=CHUNK_OVERLAP,
        length_function=count_tokens,
    )
    return [piece.strip() for piece in splitter.split_text(text) if piece.strip()]


def _split_with_prefix(prefix: str, body: str) -> list[str]:
    budget = CHUNK_TOKENS - count_tokens(prefix) - 2
    return [f"{prefix}\n\n{piece}" for piece in _split(body, budget)]


def _markdown_sections(content: str) -> list[tuple[str | None, str]]:
    sections: list[tuple[str | None, str]] = []
    heading: str | None = None
    lines: list[str] = []
    for line in content.splitlines():
        match = _HEADING_RE.match(line)
        if match:
            if "\n".join(lines).strip():
                sections.append((heading, "\n".join(lines).strip()))
            heading, lines = match.group(1), []
        else:
            lines.append(line)
    if "\n".join(lines).strip():
        sections.append((heading, "\n".join(lines).strip()))
    return sections


def chunk_document(source: str, title: str | None, content: str) -> list[Chunk]:
    """Split a document into token-bounded chunks, prefixed with their section title."""
    pieces: list[tuple[str, str | None]] = []

    if source == "sop":
        for heading, body in _markdown_sections(content):
            prefix = " — ".join(p for p in (title, heading) if p)
            texts = (
                _split_with_prefix(prefix, body)
                if prefix
                else _split(body, CHUNK_TOKENS)
            )
            pieces.extend((t, heading) for t in texts)
    elif source == "ecfr":
        texts = (
            _split_with_prefix(title, content)
            if title
            else _split(content, CHUNK_TOKENS)
        )
        pieces.extend((t, None) for t in texts)
    else:
        pieces.extend((t, None) for t in _split(content, CHUNK_TOKENS))

    return [
        Chunk(
            index=i, text=text, metadata={"section_heading": heading} if heading else {}
        )
        for i, (text, heading) in enumerate(pieces)
    ]

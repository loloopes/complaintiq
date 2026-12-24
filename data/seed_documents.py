"""Seed SOPs, eCFR regulations, and CFPB narratives via POST /v1/documents:batch."""

from __future__ import annotations

import argparse
import hashlib
import json
from pathlib import Path
from typing import Any

import httpx
import polars as pl
import structlog

from packages.core.documents import compute_content_hash

log = structlog.get_logger()


def parse_sop_markdown(path: Path) -> dict[str, Any]:
    """Parse a Markdown SOP file with simple YAML front matter."""
    raw = path.read_text(encoding="utf-8")
    if not raw.startswith("---"):
        raise ValueError(f"SOP file missing YAML front matter: {path}")

    parts = raw.split("---", 2)
    if len(parts) < 3:
        raise ValueError(f"Malformed YAML front matter in: {path}")

    meta: dict[str, str] = {}
    for line in parts[1].splitlines():
        line = line.strip()
        if not line or line.startswith("#") or ":" not in line:
            continue
        k, v = line.split(":", 1)
        meta[k.strip()] = v.strip().strip('"').strip("'")

    doc_id = meta.pop("doc_id", path.stem)
    title = meta.pop("title", path.stem)
    content = parts[2].strip()
    if not content:
        raise ValueError(f"Empty SOP body in: {path}")

    return {
        "doc_id": doc_id,
        "source": "sop",
        "title": title,
        "content": content,
        "metadata": meta,
        "created_by": "seed",
    }


def load_sops(path: Path) -> list[dict[str, Any]]:
    files = sorted(path.glob("*.md"))
    return [parse_sop_markdown(f) for f in files]


def load_ecfr(path: Path) -> list[dict[str, Any]]:
    docs: list[dict[str, Any]] = []
    for jsonl in sorted(path.glob("*.jsonl")):
        with jsonl.open("r", encoding="utf-8") as f:
            for line in f:
                line = line.strip()
                if not line:
                    continue
                item = json.loads(line)
                docs.append(
                    {
                        "doc_id": item["doc_id"],
                        "source": "ecfr",
                        "title": item.get("title"),
                        "content": item["content"],
                        "metadata": item.get("metadata", {}),
                        "created_by": "seed",
                    }
                )
    return docs


def load_cfpb_narratives(
    parquet_path: Path, split: str | None = None
) -> list[dict[str, Any]]:
    df = pl.read_parquet(parquet_path)
    if split:
        df = df.filter(pl.col("split") == split)

    docs: list[dict[str, Any]] = []
    for row in df.iter_rows(named=True):
        cid = int(row["complaint_id"])
        state = row.get("state")
        if isinstance(state, str):
            state = state.strip() or None
            if state and len(state) != 2:
                state = None
        docs.append(
            {
                "doc_id": f"cfpb-{cid}",
                "source": "cfpb_narrative",
                "title": f"{row['product']} — {row['company']}",
                "content": str(row["narrative"]),
                "product": row.get("product"),
                "state": state,
                "metadata": {
                    "complaint_id": cid,
                    "date_received": str(row.get("date_received")),
                    "issue": row.get("issue"),
                    "company": row.get("company"),
                    "split": row.get("split"),
                },
                "created_by": "seed",
            }
        )
    return docs


def batch_idempotency_key(batch: list[dict[str, Any]]) -> str:
    """Deterministic idempotency key for a batch of documents."""
    if len(batch) == 1:
        doc = batch[0]
        return f"seed:{doc['doc_id']}:{compute_content_hash(doc['content'])}"
    parts = [f"seed:{d['doc_id']}:{compute_content_hash(d['content'])}" for d in batch]
    digest = hashlib.sha256("|".join(parts).encode("utf-8")).hexdigest()
    return f"seed:batch:{digest}"


def seed_via_api(
    docs: list[dict[str, Any]],
    *,
    api_url: str,
    batch_size: int = 100,
    timeout: float = 120.0,
) -> dict[str, int]:
    counts = {"created": 0, "replaced": 0, "noop": 0}
    with httpx.Client(base_url=api_url.rstrip("/"), timeout=timeout) as client:
        for start in range(0, len(docs), batch_size):
            batch = docs[start : start + batch_size]
            key = batch_idempotency_key(batch)
            resp = client.post(
                "/v1/documents:batch",
                json={"documents": batch},
                headers={"Idempotency-Key": key},
            )
            resp.raise_for_status()
            data = resp.json()
            for item in data.get("results", []):
                action = item.get("action", "noop")
                counts[action] = counts.get(action, 0) + 1
            log.info(
                "seed.batch.sent",
                offset=start,
                batch_size=len(batch),
                status_code=resp.status_code,
            )
    return counts


def parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser(
        description="Seed documents into ComplaintIQ via POST /v1/documents:batch."
    )
    parser.add_argument(
        "--source",
        required=True,
        choices=["sop", "ecfr", "cfpb_narrative"],
    )
    parser.add_argument("--path", type=Path, help="Directory for sop or ecfr files")
    parser.add_argument("--parquet", type=Path, help="Parquet file for cfpb_narrative")
    parser.add_argument("--split", default=None, help="Split filter for cfpb_narrative")
    parser.add_argument(
        "--api-url", default="http://localhost:8000", help="Document API base URL"
    )
    parser.add_argument("--batch-size", type=int, default=100)
    return parser.parse_args()


def main() -> None:
    args = parse_args()
    if args.source == "sop":
        if not args.path:
            raise SystemExit("--path is required for --source sop")
        docs = load_sops(args.path)
    elif args.source == "ecfr":
        if not args.path:
            raise SystemExit("--path is required for --source ecfr")
        docs = load_ecfr(args.path)
    else:
        if not args.parquet:
            raise SystemExit("--parquet is required for --source cfpb_narrative")
        docs = load_cfpb_narratives(args.parquet, split=args.split)

    log.info("seed.start", source=args.source, total_docs=len(docs))
    counts = seed_via_api(docs, api_url=args.api_url, batch_size=args.batch_size)
    log.info("seed.complete", source=args.source, **counts)


if __name__ == "__main__":
    main()

"""Download and parse Title 12 eCFR regulations (current + historical demo versions)."""

from __future__ import annotations

import argparse
import hashlib
import json
from collections import defaultdict
from datetime import UTC, datetime
from pathlib import Path
from typing import Any

import httpx
import structlog
from lxml import etree
from tenacity import (
    retry,
    retry_if_exception_type,
    stop_after_attempt,
    wait_exponential,
)

log = structlog.get_logger()

ECFR_BASE = "https://www.ecfr.gov/api/versioner/v1"
DEFAULT_PARTS = [1005, 1026, 1022, 1006]
HISTORICAL_PART = 1005
HISTORICAL_COUNT = 3


@retry(
    retry=retry_if_exception_type((httpx.HTTPStatusError, httpx.TransportError)),
    wait=wait_exponential(multiplier=1, min=1, max=16),
    stop=stop_after_attempt(5),
    reraise=True,
)
def get_with_retry(
    client: httpx.Client, url: str, params: dict[str, str] | None = None
) -> httpx.Response:
    resp = client.get(url, params=params)
    resp.raise_for_status()
    return resp


def sha256_bytes(data: bytes) -> str:
    return hashlib.sha256(data).hexdigest()


def clean_text(text: str) -> str:
    return " ".join(text.split())


def get_title_12_issue_date(client: httpx.Client) -> str:
    """Fetch Title 12 latest_issue_date from eCFR titles.json."""
    resp = get_with_retry(client, f"{ECFR_BASE}/titles.json")
    data = resp.json()
    for title in data.get("titles", []):
        if title.get("number") == 12:
            issue_date = title.get("latest_issue_date") or title.get("up_to_date_as_of")
            if not issue_date:
                raise ValueError("Title 12 entry missing latest_issue_date")
            return str(issue_date)
    raise ValueError("Title 12 not found in eCFR titles.json")


def parse_ecfr_xml(
    xml_bytes: bytes,
    part: int,
    issue_date: str,
    only_section: str | None = None,
) -> list[dict[str, Any]]:
    """Parse DIV8[@TYPE='SECTION'] elements from an eCFR XML document."""
    root = etree.fromstring(xml_bytes)
    docs: list[dict[str, Any]] = []

    for div in root.xpath('descendant-or-self::DIV8[@TYPE="SECTION"]'):
        section = (div.get("N") or "").strip()
        if not section:
            continue
        if only_section and section != only_section:
            continue

        head_el = div.find("HEAD")
        title = (
            clean_text("".join(head_el.itertext()))
            if head_el is not None
            else f"Section {section}"
        )

        paragraphs: list[str] = []
        for p in div.xpath(".//P | .//FP"):
            txt = clean_text("".join(p.itertext()))
            if txt:
                paragraphs.append(txt)

        content = "\n\n".join(paragraphs)
        if not content:
            continue

        docs.append(
            {
                "doc_id": f"ecfr-12-{section}",
                "source": "ecfr",
                "title": title,
                "content": content,
                "metadata": {
                    "part": part,
                    "section": section,
                    "issue_date": issue_date,
                },
            }
        )

    return docs


def write_jsonl(docs: list[dict[str, Any]], path: Path) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    with path.open("w", encoding="utf-8") as f:
        for doc in docs:
            f.write(json.dumps(doc, ensure_ascii=False) + "\n")


def download_current_parts(
    client: httpx.Client,
    issue_date: str,
    parts: list[int],
    current_dir: Path,
) -> dict[str, Any]:
    current_dir.mkdir(parents=True, exist_ok=True)
    summary: dict[str, Any] = {}

    for part in parts:
        xml_path = current_dir / f"title-12-part-{part}.xml"
        if xml_path.exists():
            log.info("ecfr.part.cached", part=part, xml_path=str(xml_path))
            xml_bytes = xml_path.read_bytes()
        else:
            url = f"{ECFR_BASE}/full/{issue_date}/title-12.xml"
            log.info("ecfr.download.part", part=part, issue_date=issue_date)
            resp = get_with_retry(client, url, params={"part": str(part)})
            xml_bytes = resp.content
            xml_path.write_bytes(xml_bytes)

        docs = parse_ecfr_xml(xml_bytes, part=part, issue_date=issue_date)
        jsonl_path = current_dir / f"title-12-part-{part}.jsonl"
        write_jsonl(docs, jsonl_path)

        log.info(
            "ecfr.part.parsed",
            part=part,
            sections=len(docs),
            xml_path=str(xml_path),
        )
        summary[str(part)] = {
            "xml_file": xml_path.name,
            "jsonl_file": jsonl_path.name,
            "sha256": sha256_bytes(xml_bytes),
            "sections": len(docs),
        }

    return summary


def pick_historical_sections(
    client: httpx.Client,
    part: int,
    current_issue_date: str,
    count: int = HISTORICAL_COUNT,
) -> list[tuple[str, str]]:
    """Return up to `count` (section, older_date) pairs for recently amended sections."""
    url = f"{ECFR_BASE}/versions/title-12.json"
    resp = get_with_retry(client, url, params={"part": str(part)})
    payload = resp.json()

    dates_by_section: dict[str, set[str]] = defaultdict(set)
    for item in payload.get("content_versions", []):
        if item.get("type") != "section":
            continue
        sec = (item.get("identifier") or "").strip()
        d = (item.get("date") or item.get("amendment_date") or "").strip()
        if sec and d:
            dates_by_section[sec].add(d)

    # Keep sections with >= 2 distinct dates and sort by most recent amendment descending
    candidates: list[tuple[str, str, str]] = []
    for sec, dates in dates_by_section.items():
        sorted_dates = sorted(dates)
        older_dates = [d for d in sorted_dates if d < current_issue_date]
        if len(sorted_dates) >= 2 and older_dates:
            latest = sorted_dates[-1]
            # Pick the date right before the latest amendment so content differs from current
            prev_candidates = [d for d in older_dates if d < latest]
            older = prev_candidates[-1] if prev_candidates else older_dates[0]
            candidates.append((latest, sec, older))

    candidates.sort(reverse=True)
    return [(sec, older) for _, sec, older in candidates[:count]]


def download_historical_sections(
    client: httpx.Client,
    part: int,
    current_issue_date: str,
    historical_dir: Path,
    count: int = HISTORICAL_COUNT,
) -> list[dict[str, Any]]:
    historical_dir.mkdir(parents=True, exist_ok=True)
    picked = pick_historical_sections(client, part, current_issue_date, count=count)
    records: list[dict[str, Any]] = []

    for section, older_date in picked:
        xml_path = historical_dir / f"title-12-sec-{section}-{older_date}.xml"
        if xml_path.exists():
            log.info("ecfr.historical.cached", section=section, older_date=older_date)
            xml_bytes = xml_path.read_bytes()
        else:
            url = f"{ECFR_BASE}/full/{older_date}/title-12.xml"
            log.info(
                "ecfr.download.historical",
                part=part,
                section=section,
                older_date=older_date,
            )
            resp = get_with_retry(
                client, url, params={"part": str(part), "section": section}
            )
            xml_bytes = resp.content
            xml_path.write_bytes(xml_bytes)

        docs = parse_ecfr_xml(
            xml_bytes, part=part, issue_date=older_date, only_section=section
        )
        jsonl_path = historical_dir / f"title-12-sec-{section}-{older_date}.jsonl"
        write_jsonl(docs, jsonl_path)

        log.info(
            "ecfr.historical.parsed",
            section=section,
            older_date=older_date,
            docs=len(docs),
        )
        records.append(
            {
                "part": part,
                "section": section,
                "doc_id": f"ecfr-12-{section}",
                "historical_date": older_date,
                "xml_file": xml_path.name,
                "jsonl_file": jsonl_path.name,
                "sha256": sha256_bytes(xml_bytes),
            }
        )

    return records


def parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser(
        description="Download and parse Title 12 eCFR regulations."
    )
    parser.add_argument(
        "--out-dir",
        type=Path,
        default=Path("data/raw/ecfr"),
        help="Output directory for eCFR XML/JSONL files",
    )
    parser.add_argument(
        "--parts",
        type=int,
        nargs="+",
        default=DEFAULT_PARTS,
        help="Title 12 parts to download",
    )
    parser.add_argument(
        "--historical-count",
        type=int,
        default=HISTORICAL_COUNT,
        help="Number of historical Part 1005 sections to download for replacement demo",
    )
    return parser.parse_args()


def main() -> None:
    args = parse_args()
    current_dir = args.out_dir / "current"
    historical_dir = args.out_dir / "historical"

    with httpx.Client(
        timeout=httpx.Timeout(120.0, connect=30.0),
        follow_redirects=True,
        headers={"User-Agent": "complaintiq/0.1.0 (eCFR downloader)"},
    ) as client:
        issue_date = get_title_12_issue_date(client)
        log.info("ecfr.title12.issue_date", issue_date=issue_date)

        current_summary = download_current_parts(
            client, issue_date=issue_date, parts=args.parts, current_dir=current_dir
        )
        historical_records = download_historical_sections(
            client,
            part=HISTORICAL_PART,
            current_issue_date=issue_date,
            historical_dir=historical_dir,
            count=args.historical_count,
        )

    manifest = {
        "downloaded_at": datetime.now(UTC).isoformat(),
        "title": 12,
        "latest_issue_date": issue_date,
        "current": current_summary,
        "historical": historical_records,
    }
    manifest_path = args.out_dir / "MANIFEST.json"
    manifest_path.write_text(json.dumps(manifest, indent=2) + "\n", encoding="utf-8")
    log.info("ecfr.manifest.written", path=str(manifest_path))


if __name__ == "__main__":
    main()

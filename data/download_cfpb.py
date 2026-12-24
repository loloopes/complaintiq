"""Download, clean, split, validate, and profile the CFPB Consumer Complaint Database."""

from __future__ import annotations

import argparse
import hashlib
import json
import shutil
import zipfile
from datetime import UTC, date, datetime
from pathlib import Path

import httpx
import pandera.polars as pa
import polars as pl
import structlog

log = structlog.get_logger()

# Note: CFPB's official bulk complaints.csv.zip removed the "Consumer complaint narrative"
# column. We default to the public Hugging Face mirror that preserves full narratives,
# while still supporting CFPB CSV/ZIP files if provided via --url.
DEFAULT_URL = "https://huggingface.co/datasets/sovai/cfpb_complaints/resolve/main/cfpb_complaints.parquet"
CHUNK_SIZE = 1024 * 1024  # 1 MiB

COLUMN_ALIASES: dict[str, list[str]] = {
    "complaint_id": ["Complaint ID", "complaint_id"],
    "date_received": ["Date received", "date_received", "date"],
    "product": ["Product", "product"],
    "sub_product": ["Sub-product", "sub_product"],
    "issue": ["Issue", "issue"],
    "sub_issue": ["Sub-issue", "sub_issue"],
    "company": ["Company", "company"],
    "state": ["State", "state"],
    "zip_code": ["ZIP code", "zip_code"],
    "tags": ["Tags", "tags"],
    "submitted_via": ["Submitted via", "submitted_via"],
    "date_sent": ["Date sent to company", "date_sent_to_company", "date_sent"],
    "company_response": [
        "Company response to consumer",
        "company_response_to_consumer",
        "company_response",
    ],
    "company_public_response": ["Company public response", "company_public_response"],
    "timely_response": ["Timely response?", "timely_response"],
    "consumer_disputed": ["Consumer disputed?", "consumer_disputed"],
    "narrative": [
        "Consumer complaint narrative",
        "consumer_complaint_narrative",
        "narrative",
    ],
}

OUTPUT_COLUMNS: list[str] = [
    "complaint_id",
    "date_received",
    "product",
    "sub_product",
    "issue",
    "sub_issue",
    "company",
    "state",
    "zip_code",
    "tags",
    "submitted_via",
    "date_sent",
    "company_response",
    "company_public_response",
    "timely_response",
    "consumer_disputed",
    "narrative",
    "split",
]

CFPB_SCHEMA = pa.DataFrameSchema(
    {
        "complaint_id": pa.Column(pl.Int64, unique=True),
        "date_received": pa.Column(pl.Date),
        "product": pa.Column(pl.String, pa.Check.str_length(min_value=1)),
        "company": pa.Column(pl.String, pa.Check.str_length(min_value=1)),
        "state": pa.Column(
            pl.String, pa.Check.str_matches(r"^[A-Z]{2}$"), nullable=True
        ),
        "narrative": pa.Column(pl.String, pa.Check.str_length(min_value=20)),
        "split": pa.Column(pl.String, pa.Check.isin(["corpus", "dev", "test"])),
    }
)


def compute_sha256(path: Path) -> str:
    h = hashlib.sha256()
    with path.open("rb") as f:
        while chunk := f.read(CHUNK_SIZE):
            h.update(chunk)
    return h.hexdigest()


def download_with_resume(url: str, dest: Path, manifest_path: Path) -> Path:
    """Stream-download url to dest with HTTP Range resume support and MANIFEST.json lineage."""
    dest.parent.mkdir(parents=True, exist_ok=True)

    if dest.exists() and manifest_path.exists():
        try:
            manifest = json.loads(manifest_path.read_text())
            if (
                manifest.get("source_url") == url
                and manifest.get("filename") == dest.name
                and manifest.get("size_bytes") == dest.stat().st_size
                and manifest.get("sha256")
            ):
                log.info(
                    "cfpb.download.cached",
                    path=str(dest),
                    size_bytes=dest.stat().st_size,
                )
                return dest
        except (json.JSONDecodeError, OSError):
            pass

    existing_size = dest.stat().st_size if dest.exists() else 0
    headers = {"Range": f"bytes={existing_size}-"} if existing_size > 0 else {}

    log.info("cfpb.download.start", url=url, existing_size=existing_size)
    with (
        httpx.Client(
            follow_redirects=True, timeout=httpx.Timeout(30.0, read=120.0)
        ) as client,
        client.stream("GET", url, headers=headers) as resp,
    ):
        if resp.status_code == 416:
            log.info("cfpb.download.already_complete", path=str(dest))
        elif resp.status_code == 206:
            total = existing_size + int(resp.headers.get("Content-Length", 0))
            log.info(
                "cfpb.download.resuming", existing_size=existing_size, total_bytes=total
            )
            _stream_to_file(
                resp, dest, mode="ab", initial_bytes=existing_size, total_bytes=total
            )
        elif resp.status_code == 200:
            total = int(resp.headers.get("Content-Length", 0))
            _stream_to_file(resp, dest, mode="wb", initial_bytes=0, total_bytes=total)
        else:
            resp.raise_for_status()

    sha256 = compute_sha256(dest)
    manifest = {
        "source_url": url,
        "filename": dest.name,
        "downloaded_at": datetime.now(UTC).isoformat(),
        "size_bytes": dest.stat().st_size,
        "sha256": sha256,
    }
    manifest_path.write_text(json.dumps(manifest, indent=2) + "\n")
    log.info(
        "cfpb.download.complete",
        path=str(dest),
        sha256=sha256,
        size_bytes=dest.stat().st_size,
    )
    return dest


def _stream_to_file(
    resp: httpx.Response,
    dest: Path,
    mode: str,
    initial_bytes: int,
    total_bytes: int,
) -> None:
    written = initial_bytes
    last_logged_mb = written // (100 * 1024 * 1024)
    with dest.open(mode) as f:
        for chunk in resp.iter_bytes(chunk_size=CHUNK_SIZE):
            f.write(chunk)
            written += len(chunk)
            current_mb = written // (100 * 1024 * 1024)
            if current_mb > last_logged_mb:
                last_logged_mb = current_mb
                pct = round(100.0 * written / total_bytes, 1) if total_bytes else None
                log.info(
                    "cfpb.download.progress",
                    written_mb=round(written / 1e6, 1),
                    pct=pct,
                )


def extract_csv(zip_path: Path, raw_dir: Path) -> Path:
    """Extract complaints.csv from a zip archive without loading into memory."""
    csv_path = raw_dir / "complaints.csv"
    if csv_path.exists() and csv_path.stat().st_mtime >= zip_path.stat().st_mtime:
        log.info("cfpb.extract.cached", path=str(csv_path))
        return csv_path

    log.info("cfpb.extract.start", zip_path=str(zip_path))
    with zipfile.ZipFile(zip_path, "r") as zf:
        csv_names = [n for n in zf.namelist() if n.lower().endswith(".csv")]
        if not csv_names:
            raise ValueError(f"No CSV file found inside {zip_path}")
        with zf.open(csv_names[0]) as src, csv_path.open("wb") as dst:
            shutil.copyfileobj(src, dst, length=CHUNK_SIZE)
    log.info(
        "cfpb.extract.complete", path=str(csv_path), size_bytes=csv_path.stat().st_size
    )
    return csv_path


def _parse_date_expr(col_name: str, dtype: pl.DataType) -> pl.Expr:
    if dtype == pl.Date:
        return pl.col(col_name)
    if isinstance(dtype, pl.Datetime):
        return pl.col(col_name).dt.date()
    return (
        pl.col(col_name)
        .cast(pl.String)
        .str.strip_chars()
        .str.slice(0, 10)
        .str.to_date("%Y-%m-%d", strict=False)
    )


def _parse_bool_expr(col_name: str, dtype: pl.DataType) -> pl.Expr:
    if dtype == pl.Boolean:
        return pl.col(col_name)
    lowered = pl.col(col_name).cast(pl.String).str.strip_chars().str.to_lowercase()
    return (
        pl.when(lowered.is_in(["yes", "true", "1"]))
        .then(True)
        .when(lowered.is_in(["no", "false", "0"]))
        .then(False)
        .otherwise(None)
        .alias(col_name)
    )


def build_clean_lazyframe(source_path: Path, min_date: date) -> pl.LazyFrame:
    """Build a Polars LazyFrame that filters, cleans, deduplicates, and splits CFPB data."""
    if source_path.suffix.lower() == ".parquet":
        lf = pl.scan_parquet(source_path)
    else:
        lf = pl.scan_csv(
            source_path,
            infer_schema_length=10000,
            ignore_errors=False,
            null_values=["", "None", "N/A"],
        )

    schema = lf.collect_schema()
    available = set(schema.names())

    # Resolve canonical columns from aliases
    select_exprs: list[pl.Expr] = []
    resolved_types: dict[str, pl.DataType] = {}
    has_complaint_id = False

    for canonical, aliases in COLUMN_ALIASES.items():
        match = next((a for a in aliases if a in available), None)
        if match is not None:
            select_exprs.append(pl.col(match).alias(canonical))
            resolved_types[canonical] = schema[match]
            if canonical == "complaint_id":
                has_complaint_id = True
        elif canonical != "complaint_id":
            select_exprs.append(pl.lit(None, dtype=pl.String).alias(canonical))
            resolved_types[canonical] = pl.String

    if "narrative" not in resolved_types or resolved_types["narrative"] == pl.Null:
        raise ValueError(f"Source {source_path} does not contain a narrative column.")

    lf = lf.select(select_exprs)

    # Normalize string columns, dates, booleans, and state
    str_cols = [
        c
        for c in COLUMN_ALIASES
        if c not in ("complaint_id", "date_received", "date_sent", "timely_response")
    ]
    transform_exprs: list[pl.Expr] = [
        pl.col(c).cast(pl.String).str.strip_chars().replace("", None).alias(c)
        for c in str_cols
    ]
    transform_exprs.extend(
        [
            _parse_date_expr("date_received", resolved_types["date_received"]).alias(
                "date_received"
            ),
            _parse_date_expr("date_sent", resolved_types["date_sent"]).alias(
                "date_sent"
            ),
            _parse_bool_expr(
                "timely_response", resolved_types["timely_response"]
            ).alias("timely_response"),
        ]
    )
    lf = lf.with_columns(transform_exprs)

    # Normalize state to 2-letter uppercase or null
    lf = lf.with_columns(
        pl.when(pl.col("state").str.to_uppercase().str.contains(r"^[A-Z]{2}$"))
        .then(pl.col("state").str.to_uppercase())
        .otherwise(None)
        .alias("state")
    )

    # Filter: non-empty narrative (>= 20 chars), date_received >= min_date, required fields present
    lf = lf.filter(
        pl.col("date_received").is_not_null()
        & (pl.col("date_received") >= pl.lit(min_date))
        & pl.col("narrative").is_not_null()
        & (pl.col("narrative").str.len_chars() >= 20)
        & pl.col("product").is_not_null()
        & (pl.col("product").str.len_chars() >= 1)
        & pl.col("company").is_not_null()
        & (pl.col("company").str.len_chars() >= 1)
    )

    # Ensure positive Int64 complaint_id (derive deterministically if absent)
    if has_complaint_id:
        lf = lf.with_columns(pl.col("complaint_id").cast(pl.Int64)).filter(
            pl.col("complaint_id").is_not_null()
        )
    else:
        lf = lf.with_columns(
            (
                pl.struct(["date_received", "company", "product", "narrative"]).hash(
                    seed=0
                )
                % (2**62)
            )
            .cast(pl.Int64)
            .alias("complaint_id")
        )

    # Deduplicate on complaint_id
    lf = lf.unique(subset=["complaint_id"], keep="first")

    # Deterministic split by hash of complaint_id: 0-7 corpus, 8 dev, 9 test
    bucket = pl.col("complaint_id").hash(seed=0) % 10
    lf = lf.with_columns(
        pl.when(bucket <= 7)
        .then(pl.lit("corpus"))
        .when(bucket == 8)
        .then(pl.lit("dev"))
        .otherwise(pl.lit("test"))
        .alias("split")
    )

    return lf.select(OUTPUT_COLUMNS)


def stratified_sample(df: pl.DataFrame, target_n: int, seed: int = 42) -> pl.DataFrame:
    """Stratified sample by product with equal quotas, capped at availability and redistributed."""
    if len(df) <= target_n:
        return df

    counts_df = df.group_by("product").len().sort("product")
    avail: dict[str, int] = dict(
        zip(counts_df["product"].to_list(), counts_df["len"].to_list())
    )

    alloc: dict[str, int] = {p: 0 for p in avail}
    remaining = target_n

    while remaining > 0:
        eligible = [p for p, cnt in avail.items() if alloc[p] < cnt]
        if not eligible:
            break
        share = max(1, remaining // len(eligible))
        progressed = False
        for p in eligible:
            if remaining <= 0:
                break
            take = min(share, avail[p] - alloc[p], remaining)
            if take > 0:
                alloc[p] += take
                remaining -= take
                progressed = True
        if not progressed:
            break

    parts: list[pl.DataFrame] = []
    for p, n in alloc.items():
        if n <= 0:
            continue
        sub = df.filter(pl.col("product") == p).sort("complaint_id")
        parts.append(sub.sample(n=n, seed=seed, shuffle=True))

    return pl.concat(parts).sort("complaint_id")


def validate_dataframe(df: pl.DataFrame) -> pl.DataFrame:
    """Validate DataFrame against the Pandera schema (raises on any violation)."""
    return CFPB_SCHEMA.validate(df)


def format_sample_filename(sample_n: int) -> str:
    if sample_n % 1000 == 0:
        return f"cfpb_{sample_n // 1000}k.parquet"
    return f"cfpb_{sample_n}.parquet"


def write_data_profile(df: pl.DataFrame, profile_path: Path, dataset_name: str) -> None:
    """Write a concise markdown data profile to docs/data-profile.md."""
    profile_path.parent.mkdir(parents=True, exist_ok=True)

    total_rows = len(df)
    by_product = df.group_by("product").len().sort("len", descending=True)
    by_year = (
        df.with_columns(pl.col("date_received").dt.year().alias("year"))
        .group_by("year")
        .len()
        .sort("year")
    )
    by_split = df.group_by("split").len().sort("split")

    lengths = df.select(pl.col("narrative").str.len_chars().alias("len"))["len"]
    percentiles = [0.10, 0.25, 0.50, 0.75, 0.90, 0.95, 0.99]

    lines: list[str] = [
        "# CFPB Dataset Profile",
        "",
        f"- **Dataset:** `{dataset_name}`",
        f"- **Generated (UTC):** {datetime.now(UTC).strftime('%Y-%m-%d %H:%M:%S')}",
        f"- **Total rows:** {total_rows:,}",
        "",
        "## Split distribution",
        "",
        "| Split | Rows | Share |",
        "|---|---:|---:|",
    ]
    for row in by_split.iter_rows(named=True):
        pct = 100.0 * row["len"] / total_rows if total_rows else 0.0
        lines.append(f"| {row['split']} | {row['len']:,} | {pct:.1f}% |")

    lines.extend(
        [
            "",
            "## Rows per year",
            "",
            "| Year | Rows |",
            "|---|---:|",
        ]
    )
    for row in by_year.iter_rows(named=True):
        lines.append(f"| {row['year']} | {row['len']:,} |")

    lines.extend(
        [
            "",
            "## Rows per product",
            "",
            "| Product | Rows |",
            "|---|---:|",
        ]
    )
    for row in by_product.iter_rows(named=True):
        lines.append(f"| {row['product']} | {row['len']:,} |")

    lines.extend(
        [
            "",
            "## Narrative length (characters)",
            "",
            "| Stat | Chars |",
            "|---|---:|",
            f"| min | {int(lengths.min()):,} |",
        ]
    )
    for p in percentiles:
        val = lengths.quantile(p)
        lines.append(f"| p{int(p * 100)} | {int(val):,} |")
    lines.append(f"| max | {int(lengths.max()):,} |")
    lines.append("")

    profile_path.write_text("\n".join(lines))
    log.info("cfpb.profile.written", path=str(profile_path), total_rows=total_rows)


def parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser(
        description="Download, clean, split, and validate CFPB data."
    )
    parser.add_argument("--url", default=DEFAULT_URL, help="CFPB complaints source URL")
    parser.add_argument("--raw-dir", type=Path, default=Path("data/raw"))
    parser.add_argument("--processed-dir", type=Path, default=Path("data/processed"))
    parser.add_argument(
        "--profile-path", type=Path, default=Path("docs/data-profile.md")
    )
    parser.add_argument("--min-date", type=date.fromisoformat, default=date(2022, 1, 1))
    parser.add_argument(
        "--sample",
        type=int,
        nargs="+",
        default=[5000, 50000],
        help="Target sample size(s), e.g. --sample 5000 or --sample 5000 50000",
    )
    parser.add_argument("--seed", type=int, default=42)
    parser.add_argument("--skip-download", action="store_true")
    return parser.parse_args()


def main() -> None:
    args = parse_args()
    filename = Path(args.url.split("?")[0]).name or "cfpb_complaints.parquet"
    raw_path = args.raw_dir / filename
    manifest_path = args.raw_dir / "MANIFEST.json"

    if not args.skip_download:
        download_with_resume(args.url, raw_path, manifest_path)

    source_path = (
        extract_csv(raw_path, args.raw_dir) if raw_path.suffix == ".zip" else raw_path
    )

    log.info(
        "cfpb.clean.start",
        source_path=str(source_path),
        min_date=args.min_date.isoformat(),
    )
    clean_df = build_clean_lazyframe(source_path, args.min_date).collect(
        engine="streaming"
    )
    log.info("cfpb.clean.complete", rows=len(clean_df))

    args.processed_dir.mkdir(parents=True, exist_ok=True)

    last_df: pl.DataFrame | None = None
    last_name = ""
    for sample_n in args.sample:
        sampled = stratified_sample(clean_df, target_n=sample_n, seed=args.seed)
        validated = validate_dataframe(sampled)
        out_name = format_sample_filename(sample_n)
        out_path = args.processed_dir / out_name
        validated.write_parquet(out_path)
        log.info("cfpb.parquet.written", path=str(out_path), rows=len(validated))
        last_df = validated
        last_name = out_name

    if last_df is not None:
        write_data_profile(last_df, args.profile_path, dataset_name=last_name)


if __name__ == "__main__":
    main()

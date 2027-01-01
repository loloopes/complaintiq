"""Render a local .env from sops-encrypted secrets plus non-secret defaults."""

from __future__ import annotations

import argparse
import json
import subprocess
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
SECRETS_FILE = ROOT / "secrets" / "dev.yaml"
ENV_FILE = ROOT / ".env"
EXAMPLE_FILE = ROOT / ".env.example"

SECRET_KEYS = (
    "PG_SUPERPASS",
    "REDIS_PASSWORD",
    "DATABASE_URL",
    "DATABASE_URL_RO",
    "DATABASE_URL_MIGRATIONS",
    "HF_TOKEN",
    "OPENAI_API_KEY",
)


def _parse_env(path: Path) -> dict[str, str]:
    values: dict[str, str] = {}
    if not path.exists():
        return values
    for raw in path.read_text(encoding="utf-8").splitlines():
        line = raw.strip()
        if not line or line.startswith("#") or "=" not in line:
            continue
        key, value = line.split("=", 1)
        values[key] = value
    return values


def _decrypt_secrets() -> dict[str, str]:
    result = subprocess.run(
        ["sops", "--decrypt", "--output-type", "json", str(SECRETS_FILE)],
        check=True,
        capture_output=True,
        text=True,
    )
    loaded = json.loads(result.stdout)
    if not isinstance(loaded, dict):
        raise SystemExit("secrets/dev.yaml must decrypt to a mapping")
    return {str(k): "" if v is None else str(v) for k, v in loaded.items()}


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument(
        "--force",
        action="store_true",
        help="overwrite an existing .env (default: refuse)",
    )
    args = parser.parse_args()

    if ENV_FILE.exists() and not args.force:
        raise SystemExit(f"{ENV_FILE} already exists; pass --force to overwrite")

    merged = _parse_env(EXAMPLE_FILE)
    merged.update(_parse_env(ENV_FILE))
    secrets = _decrypt_secrets()
    for key in SECRET_KEYS:
        if key in secrets and secrets[key] != "":
            merged[key] = secrets[key]

    lines = [f"{key}={value}" for key, value in merged.items()]
    ENV_FILE.write_text("\n".join(lines) + "\n", encoding="utf-8")
    ENV_FILE.chmod(0o600)
    print(f"wrote {ENV_FILE} ({len(merged)} keys)")


if __name__ == "__main__":
    main()

"""Download the published 2024–2026 Yellow Taxi monthly Parquet files.

The catalog is intentionally pinned to the months verified on NYC TLC on
2026-11-28. New publications require an explicit catalog update and review.
"""
from __future__ import annotations

import argparse
from concurrent.futures import ThreadPoolExecutor, as_completed
import hashlib
import json
from pathlib import Path
import time
import urllib.request

import duckdb

ROOT = Path(__file__).resolve().parents[1]
PERIODS = tuple(f"{year}-{month:02d}" for year, last in ((2024, 12), (2025, 12), (2026, 9)) for month in range(1, last + 1))
BASE = "https://d37ci6vzurychx.cloudfront.net/trip-data"


def inspect_file(path: Path) -> tuple[str, int]:
    digest = hashlib.sha256()
    with path.open("rb") as source:
        if source.read(4) != b"PAR1":
            raise ValueError(f"Not Parquet: {path}")
        source.seek(-4, 2)
        if source.read(4) != b"PAR1":
            raise ValueError(f"Incomplete Parquet: {path}")
        source.seek(0)
        while chunk := source.read(4 * 1024 * 1024):
            digest.update(chunk)
    with duckdb.connect() as con:
        rows = con.execute("SELECT count(*) FROM read_parquet(?)", [str(path)]).fetchone()[0]
    return digest.hexdigest(), rows


def fetch(period: str, directory: Path) -> dict:
    name = f"yellow_tripdata_{period}.parquet"
    url = f"{BASE}/{name}"
    target = directory / name
    if not target.exists():
        partial = target.with_suffix(".parquet.partial")
        for attempt in range(4):
            try:
                with urllib.request.urlopen(url, timeout=120) as response, partial.open("wb") as out:
                    while chunk := response.read(1024 * 1024):
                        out.write(chunk)
                inspect_file(partial)
                partial.replace(target)
                break
            except Exception:
                partial.unlink(missing_ok=True)
                if attempt == 3:
                    raise
                time.sleep(2 ** attempt)
    sha256, rows = inspect_file(target)
    return {"period": period, "file": name, "url": url, "bytes": target.stat().st_size, "sha256": sha256, "rows": rows}


def download(directory: Path, periods: tuple[str, ...] = PERIODS, workers: int = 4) -> list[dict]:
    if not set(periods).issubset(PERIODS):
        raise ValueError("Requested month is outside the verified NYC TLC catalog")
    directory.mkdir(parents=True, exist_ok=True)
    manifest_path = directory / "manifest-multi.json"
    records = {}
    if manifest_path.exists():
        records = {row["period"]: row for row in json.loads(manifest_path.read_text(encoding="utf-8"))}
    with ThreadPoolExecutor(max_workers=workers) as pool:
        futures = {pool.submit(fetch, period, directory): period for period in periods}
        for future in as_completed(futures):
            result = future.result()
            records[result["period"]] = result
            ordered = [records[p] for p in PERIODS if p in records]
            temp = manifest_path.with_suffix(".json.partial")
            temp.write_text(json.dumps(ordered, ensure_ascii=False, indent=2), encoding="utf-8")
            temp.replace(manifest_path)
            print(f"{result['period']}: {result['rows']:,} rows, {result['bytes']:,} bytes, SHA256 {result['sha256']} ({len(ordered)}/{len(PERIODS)})", flush=True)
    missing = set(periods) - set(records)
    if missing:
        raise ValueError(f"Missing months: {sorted(missing)}")
    return [records[p] for p in PERIODS if p in records]


if __name__ == "__main__":
    parser = argparse.ArgumentParser()
    parser.add_argument("--directory", type=Path, default=ROOT / "data/raw")
    parser.add_argument("--period", action="append", choices=PERIODS, help="Repeat to download selected months; default is all 33")
    parser.add_argument("--workers", type=int, default=4)
    args = parser.parse_args()
    download(args.directory, tuple(args.period) if args.period else PERIODS, args.workers)

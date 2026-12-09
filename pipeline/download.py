"""Download original TLC files atomically; no generated trip records."""
import argparse
import hashlib
import json
from pathlib import Path
import urllib.request
import time

ROOT = Path(__file__).resolve().parents[1]
FILES = {
    "yellow_tripdata_2024-01.parquet": "https://d37ci6vzurychx.cloudfront.net/trip-data/yellow_tripdata_2024-01.parquet",
    "taxi_zone_lookup.csv": "https://d37ci6vzurychx.cloudfront.net/misc/taxi_zone_lookup.csv",
}

def download(directory: Path):
    directory.mkdir(parents=True, exist_ok=True)
    records = []
    for name, url in FILES.items():
        target = directory / name
        if not target.exists():
            temp = target.with_suffix(target.suffix + ".partial")
            print(f"Downloading {url}", flush=True)
            for attempt in range(3):
                try:
                    with urllib.request.urlopen(url, timeout=120) as response, temp.open("wb") as out:
                        while chunk := response.read(1024 * 1024):
                            out.write(chunk)
                    if name.endswith("parquet"):
                        with temp.open("rb") as file:
                            if file.read(4) != b"PAR1":
                                raise ValueError("Response is not a Parquet file")
                    temp.replace(target)
                    break
                except Exception:
                    if attempt == 2:
                        raise
                    time.sleep(2 ** attempt)
        digest = hashlib.sha256(target.read_bytes()).hexdigest()
        records.append({"file": name, "url": url, "bytes": target.stat().st_size, "sha256": digest})
        print(f"{name}: {target.stat().st_size:,} bytes | SHA256 {digest}", flush=True)
    (directory / "manifest.json").write_text(json.dumps(records, indent=2), encoding="utf-8")
    return records

if __name__ == "__main__":
    parser = argparse.ArgumentParser()
    parser.add_argument("--directory", type=Path, default=ROOT / "data/raw")
    download(parser.parse_args().directory)

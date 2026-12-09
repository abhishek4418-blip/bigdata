"""Persist evidence from a real YARN run; fails if cluster and mart disagree."""
import argparse
from datetime import datetime, timezone
import hashlib
import json
from pathlib import Path

import duckdb

ROOT = Path(__file__).resolve().parents[1]

def audit(application_id: str, evidence: Path, data_dir: Path):
    if not evidence.exists() or evidence.stat().st_size == 0:
        raise ValueError("Missing YARN/HDFS execution log")
    transcript = evidence.read_text(encoding="utf-8", errors="replace")
    if application_id not in transcript or "SUCCEEDED" not in transcript:
        raise ValueError("YARN success evidence is missing")
    manifest = json.loads((data_dir / "raw/manifest.json").read_text(encoding="utf-8"))
    for source in manifest:
        path = data_dir / "raw" / source["file"]
        if not path.exists() or path.stat().st_size != source["bytes"]:
            raise ValueError(f"Source size mismatch: {path}")
        if hashlib.sha256(path.read_bytes()).hexdigest() != source["sha256"]:
            raise ValueError(f"Source checksum mismatch: {path}")
    raw_path = data_dir / "raw/yellow_tripdata_2024-01.parquet"
    with duckdb.connect() as con:
        raw_count = con.execute("SELECT count(*) FROM read_parquet(?)", [str(raw_path)]).fetchone()[0]
    with duckdb.connect(str(data_dir / "taxi.duckdb"), read_only=True) as con:
        metadata = json.loads(con.execute("SELECT payload FROM metadata").fetchone()[0])
        clean_count, gross = con.execute("SELECT count(*), sum(total_amount) FROM trips").fetchone()
        rollup_count, rollup_gross = con.execute("SELECT sum(trips), sum(total_amount) FROM hourly").fetchone()
        quality = dict(con.execute("SELECT reason, records FROM quality").fetchall())
    if metadata["engine"] != "spark-yarn":
        raise ValueError("Mart was not created from Spark output")
    if raw_count != metadata["raw_rows"] or raw_count != sum(quality.values()):
        raise ValueError("Raw row count and quality counts disagree")
    if clean_count != rollup_count or clean_count != quality.get("accepted"):
        raise ValueError("Clean count, rollup and quality counts disagree")
    if abs(gross - rollup_gross) > 0.01:
        raise ValueError("Gross USD differs between trips and hourly rollup")
    baseline = data_dir / "spark_verification.json"
    if baseline.exists():
        local = json.loads(baseline.read_text(encoding="utf-8"))
        if local["quality"] != quality:
            raise ValueError("Cluster quality counts differ from Spark local verification")
        if abs(local["summary"]["gross_usd"] - gross) > 0.01:
            raise ValueError("Cluster gross USD differs from Spark local verification")
    result = {
        "status": "passed", "application_id": application_id,
        "raw_rows": raw_count, "clean_rows": clean_count,
        "gross_usd": round(gross, 2), "quality": quality,
        "evidence_log": str(evidence), "checked_at": datetime.now(timezone.utc).isoformat(),
    }
    target = data_dir / "cluster_audit.json"
    target.write_text(json.dumps(result, ensure_ascii=False, indent=2), encoding="utf-8")
    print(json.dumps(result, ensure_ascii=False, indent=2))
    return result

if __name__ == "__main__":
    parser = argparse.ArgumentParser()
    parser.add_argument("--application-id", required=True)
    parser.add_argument("--evidence", type=Path, required=True)
    parser.add_argument("--data-dir", type=Path, default=ROOT / "data")
    arguments = parser.parse_args()
    audit(arguments.application_id, arguments.evidence, arguments.data_dir)

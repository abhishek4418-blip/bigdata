"""Verify provenance and arithmetic for the multi-year YARN/HDFS run."""
from __future__ import annotations

import argparse
import hashlib
import json
from pathlib import Path
from datetime import datetime, timezone

import duckdb

from pipeline.download_multi import ROOT, PERIODS


def sha256_file(path: Path) -> str:
    digest = hashlib.sha256()
    with path.open("rb") as source:
        while chunk := source.read(4 * 1024 * 1024):
            digest.update(chunk)
    return digest.hexdigest()


def audit(application_id: str, evidence: Path, data_dir: Path = ROOT / "data") -> dict:
    transcript = evidence.read_text(encoding="utf-8", errors="replace")
    if application_id not in transcript or "Final-State : SUCCEEDED" not in transcript:
        raise ValueError("YARN success evidence is missing")
    manifest = json.loads((data_dir / "raw/manifest-multi.json").read_text(encoding="utf-8"))
    if tuple(row["period"] for row in manifest) != PERIODS:
        raise ValueError("The verified 33-month catalog is incomplete")
    for source in manifest:
        file = data_dir / "raw" / source["file"]
        if file.stat().st_size != source["bytes"] or sha256_file(file) != source["sha256"]:
            raise ValueError(f"Source checksum mismatch: {file}")
    with duckdb.connect(str(data_dir / "taxi_multi.duckdb"), read_only=True) as con:
        metadata = json.loads(con.execute("SELECT payload FROM metadata").fetchone()[0])
        quality = dict(con.execute("SELECT reason, sum(records) FROM quality GROUP BY 1").fetchall())
        monthly = con.execute("SELECT count(*), sum(trips), sum(gross_usd) FROM monthly").fetchone()
        hourly = con.execute("SELECT sum(trips), sum(total_amount) FROM hourly").fetchone()
        first_month = con.execute("SELECT trips, gross_usd FROM monthly WHERE period='2024-01'").fetchone()
    raw_rows = sum(row["rows"] for row in manifest)
    if metadata["engine"] != "spark-yarn-multi" or metadata["months"] != 33:
        raise ValueError("Mart is not the complete multi-year Spark result")
    if monthly[0] != 33 or raw_rows != metadata["raw_rows"] or raw_rows != sum(quality.values()):
        raise ValueError("Month count or raw/quality totals disagree")
    if hourly[0] != monthly[1] or hourly[0] != quality.get("accepted") or hourly[0] != metadata["accepted_rows"]:
        raise ValueError("Clean, monthly and hourly row totals disagree")
    if abs(hourly[1] - monthly[2]) > 0.01 or abs(hourly[1] - metadata["gross_usd"]) > 0.01:
        raise ValueError("Gross USD differs across Spark and serving mart")
    baseline_path = data_dir / "build_report.json"
    if baseline_path.exists():
        baseline = json.loads(baseline_path.read_text(encoding="utf-8"))
        if first_month[0] != baseline["accepted_rows"]:
            raise ValueError("January 2024 clean count differs from the original validated run")
    result = {"status": "passed", "application_id": application_id, "months": 33,
              "raw_rows": raw_rows, "clean_rows": hourly[0], "gross_usd": round(hourly[1], 2),
              "quality": quality, "evidence_log": str(evidence),
              "checked_at": datetime.now(timezone.utc).isoformat()}
    (data_dir / "cluster_audit_multi.json").write_text(json.dumps(result, ensure_ascii=False, indent=2), encoding="utf-8")
    print(json.dumps(result, ensure_ascii=False, indent=2))
    return result


if __name__ == "__main__":
    parser = argparse.ArgumentParser()
    parser.add_argument("--application-id", required=True)
    parser.add_argument("--evidence", type=Path, required=True)
    parser.add_argument("--data-dir", type=Path, default=ROOT / "data")
    args = parser.parse_args()
    audit(args.application_id, args.evidence, args.data_dir)

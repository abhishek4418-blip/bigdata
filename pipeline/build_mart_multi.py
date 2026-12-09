"""Build a compact multi-year DuckDB serving mart from Spark's HDFS output."""
from __future__ import annotations

import argparse
from collections import Counter
from datetime import datetime, timezone
import json
from pathlib import Path
import time

import duckdb

from pipeline.download_multi import PERIODS, ROOT


def sql_literal(value: str) -> str:
    return "'" + value.replace("'", "''") + "'"


def build(data_dir: Path, processed: Path, periods: tuple[str, ...] = PERIODS) -> dict:
    began = time.perf_counter()
    manifest_path = data_dir / "raw/manifest-multi.json"
    manifest = json.loads(manifest_path.read_text(encoding="utf-8"))
    by_period = {item["period"]: item for item in manifest}
    if not periods or not set(periods).issubset(by_period):
        raise ValueError("Manifest lacks requested months")
    quality_rows = []
    metric_rows = []
    with duckdb.connect() as check:
        for period in periods:
            folder = processed / period
            clean_files = list((folder / "clean").rglob("*.parquet"))
            quality_files = list((folder / "quality").glob("*.parquet"))
            metric_files = list((folder / "metrics").glob("*.parquet"))
            if not clean_files or not quality_files or not metric_files:
                raise ValueError(f"Incomplete Spark output for {period}")
            q = check.execute("SELECT quality_reason, sum(count)::BIGINT FROM read_parquet(?) GROUP BY 1",
                              [str(folder / "quality/*.parquet")]).fetchall()
            metrics = check.execute("SELECT period, trips, gross_usd, distance_mi, duration_min FROM read_parquet(?)",
                                    [str(folder / "metrics/*.parquet")]).fetchall()
            if len(metrics) != 1 or metrics[0][0] != period:
                raise ValueError(f"Invalid Spark metrics for {period}")
            counted = check.execute("SELECT count(*) FROM read_parquet(?)",
                                    [str(folder / "clean/**/*.parquet")]).fetchone()[0]
            counts = dict(q)
            if sum(counts.values()) != by_period[period]["rows"] or counted != counts.get("accepted") or counted != metrics[0][1]:
                raise ValueError(f"Source, quality, clean and metrics disagree for {period}")
            quality_rows.extend((period, reason, count) for reason, count in q)
            metric_rows.append(metrics[0])
            print(f"Verified {period}: {counted:,} clean / {by_period[period]['rows']:,} raw", flush=True)

    database = data_dir / "taxi_multi.duckdb"
    temp = data_dir / "taxi_multi.build.duckdb"
    temp.unlink(missing_ok=True)
    con = duckdb.connect(str(temp))
    try:
        con.execute("SET threads=4")
        con.execute("SET memory_limit='2GB'")
        con.execute(f"SET temp_directory={sql_literal(str(data_dir / 'duckdb_spill'))}")
        con.execute("CREATE TABLE quality(period VARCHAR, reason VARCHAR, records BIGINT)")
        con.executemany("INSERT INTO quality VALUES (?,?,?)", quality_rows)
        con.execute("CREATE TABLE monthly(period VARCHAR, trips BIGINT, gross_usd DOUBLE, distance_mi DOUBLE, duration_min DOUBLE)")
        con.executemany("INSERT INTO monthly VALUES (?,?,?,?,?)", metric_rows)
        try:
            portable_processed = processed.resolve().relative_to(ROOT.resolve())
        except ValueError as exc:
            raise ValueError("Processed Parquet must be inside the project for a portable mart") from exc
        pattern = (portable_processed / "*" / "clean" / "**" / "*.parquet").as_posix()
        con.execute(f"CREATE VIEW trips AS SELECT * REPLACE (CAST(trip_date AS DATE) AS trip_date) FROM read_parquet({sql_literal(pattern)}, hive_partitioning=true)")
        con.execute("""CREATE TABLE hourly AS SELECT trip_date, pickup_hour, weekday, borough,
            pu_id, pickup_zone, payment_type, count(*) AS trips,
            sum(total_amount) AS total_amount, sum(distance_mi) AS distance_mi,
            sum(duration_min) AS duration_min, sum(coalesce(tip_amount,0)) AS tip_amount
            FROM trips GROUP BY ALL""")
        con.execute("CREATE INDEX hourly_date_idx ON hourly(trip_date)")
        totals = con.execute("SELECT sum(trips), sum(total_amount) FROM hourly").fetchone()
        metric_totals = con.execute("SELECT sum(trips), sum(gross_usd) FROM monthly").fetchone()
        if totals[0] != metric_totals[0] or abs(totals[1] - metric_totals[1]) > 0.01:
            raise ValueError("Hourly mart does not match Spark monthly metrics")
        quality = dict(Counter({reason: sum(row[2] for row in quality_rows if row[1] == reason)
                                for _, reason, _ in quality_rows}))
        metadata = {
            "dataset": "NYC TLC Yellow Taxi · 2024–09/2026",
            "engine": "spark-yarn-multi",
            "period_start": f"{periods[0]}-01",
            "period_end": "2026-09-30" if periods[-1] == "2026-09" else str(con.execute("SELECT max(trip_date) FROM hourly").fetchone()[0]),
            "periods": list(periods), "months": len(periods),
            "processed_dir": portable_processed.as_posix(),
            "raw_rows": sum(by_period[p]["rows"] for p in periods),
            "accepted_rows": totals[0], "rejected_rows": sum(by_period[p]["rows"] for p in periods) - totals[0],
            "gross_usd": round(totals[1], 2), "quality": quality,
            "sources": [by_period[p] for p in periods],
            "built_at": datetime.now(timezone.utc).isoformat(),
            "build_seconds": round(time.perf_counter() - began, 2),
            "rules_version": "v1-per-month",
            "note": "Dates are NYC wall time. 2025 adds cbd_congestion_fee; 2026-06 adds request_source. Both remain in raw, while the common trip fields feed the mart. Gross USD is not profit."
        }
        con.execute("CREATE TABLE metadata AS SELECT ?::VARCHAR AS payload", [json.dumps(metadata, ensure_ascii=False)])
        con.execute("CHECKPOINT")
    finally:
        con.close()
    temp.replace(database)
    (data_dir / "build_report_multi.json").write_text(json.dumps(metadata, ensure_ascii=False, indent=2), encoding="utf-8")
    print(json.dumps({"database": str(database), "raw_rows": metadata["raw_rows"],
                      "accepted_rows": totals[0], "gross_usd": metadata["gross_usd"],
                      "build_seconds": metadata["build_seconds"]}, ensure_ascii=False), flush=True)
    return metadata


if __name__ == "__main__":
    parser = argparse.ArgumentParser()
    parser.add_argument("--data-dir", type=Path, default=ROOT / "data")
    parser.add_argument("--processed", type=Path, default=ROOT / "data/processed_multi")
    parser.add_argument("--periods", default=",".join(PERIODS))
    args = parser.parse_args()
    build(args.data_dir, args.processed, tuple(args.periods.split(",")))

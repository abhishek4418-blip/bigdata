"""Identical cleaning contract to spark_etl.py; quick path runs in DuckDB.

The Spark path imports the clean Parquet produced on HDFS instead. The API
always serves a persisted mart and never launches a Spark job per request.
"""
import argparse
from datetime import datetime, timezone
import json
from pathlib import Path
import time
import duckdb

ROOT = Path(__file__).resolve().parents[1]

def literal(value):
    return "'" + str(value).replace("'", "''") + "'"

def build_mart(data_dir: Path, processed: Path | None = None):
    started = time.perf_counter()
    raw = data_dir / "raw/yellow_tripdata_2024-01.parquet"
    zones = data_dir / "raw/taxi_zone_lookup.csv"
    database = data_dir / "taxi.duckdb"
    temp = data_dir / "taxi.build.duckdb"
    if temp.exists():
        temp.unlink()
    con = duckdb.connect(str(temp))
    con.execute("SET threads=4")
    con.execute("SET memory_limit='2GB'")
    con.execute(f"CREATE TABLE zones AS SELECT * FROM read_csv_auto({literal(zones)})")
    if processed is None:
        con.execute(f"""CREATE TEMP VIEW raw AS SELECT * FROM read_parquet({literal(raw)})""")
        con.execute("""CREATE TEMP TABLE classified AS
            SELECT *, CASE
              WHEN tpep_pickup_datetime IS NULL OR tpep_pickup_datetime < TIMESTAMP '2024-01-01'
                OR tpep_pickup_datetime >= TIMESTAMP '2024-02-01' THEN 'outside_period'
              WHEN tpep_dropoff_datetime IS NULL OR tpep_dropoff_datetime <= tpep_pickup_datetime
                OR epoch(tpep_dropoff_datetime-tpep_pickup_datetime) > 86400 THEN 'invalid_duration'
              WHEN trip_distance IS NULL OR NOT isfinite(trip_distance)
                OR trip_distance <= 0 OR trip_distance > 200 THEN 'invalid_distance'
              WHEN total_amount IS NULL OR NOT isfinite(total_amount)
                OR total_amount <= 0 OR total_amount > 2000 THEN 'invalid_total'
              WHEN PULocationID IS NULL OR DOLocationID IS NULL
                OR PULocationID NOT BETWEEN 1 AND 265 OR DOLocationID NOT BETWEEN 1 AND 265 THEN 'invalid_zone'
              ELSE 'accepted' END AS quality_reason FROM raw""")
        quality = dict(con.execute("SELECT quality_reason, count(*) FROM classified GROUP BY 1").fetchall())
        con.execute("""CREATE TABLE trips AS SELECT
            CAST(VendorID AS INTEGER) AS vendor_id,
            tpep_pickup_datetime AS pickup_at, tpep_dropoff_datetime AS dropoff_at,
            CAST(tpep_pickup_datetime AS DATE) AS trip_date,
            CAST(hour(tpep_pickup_datetime) AS INTEGER) AS pickup_hour,
            CAST(isodow(tpep_pickup_datetime) AS INTEGER) AS weekday,
            CAST(passenger_count AS INTEGER) AS passenger_count,
            trip_distance AS distance_mi,
            epoch(tpep_dropoff_datetime-tpep_pickup_datetime)/60.0 AS duration_min,
            CAST(PULocationID AS INTEGER) AS pu_id, CAST(DOLocationID AS INTEGER) AS do_id,
            CAST(payment_type AS INTEGER) AS payment_type,
            fare_amount, tip_amount, total_amount,
            coalesce(z.Borough,'Unknown') AS borough, coalesce(z.Zone,'Unknown') AS pickup_zone
            FROM classified r LEFT JOIN zones z ON r.PULocationID=z.LocationID
            WHERE quality_reason='accepted'""")
        engine = "duckdb-local"
    else:
        con.execute(f"CREATE TABLE trips AS SELECT * FROM read_parquet({literal(processed / 'clean/**/*.parquet')}, hive_partitioning=true)")
        q = con.execute(f"SELECT quality_reason, count FROM read_parquet({literal(processed / 'quality/*.parquet')})").fetchall()
        quality = {str(k): int(v) for k, v in q}
        imported = con.execute("SELECT count(*) FROM trips").fetchone()[0]
        if imported != quality.get("accepted", 0) or sum(quality.values()) == 0:
            raise ValueError(f"Spark output incomplete: {imported} clean rows, {quality.get('accepted', 0)} accepted in quality counts")
        engine = "spark-yarn"
    # Hourly zone/payment grain is additive; preserve numerator and denominator.
    con.execute("""CREATE TABLE hourly AS SELECT trip_date, pickup_hour, weekday, borough,
        pu_id, pickup_zone, payment_type, count(*) AS trips,
        sum(total_amount) AS total_amount, sum(distance_mi) AS distance_mi,
        sum(duration_min) AS duration_min, sum(coalesce(tip_amount,0)) AS tip_amount
        FROM trips GROUP BY ALL""")
    con.execute("CREATE INDEX trip_date_idx ON trips(trip_date)")
    con.execute("CREATE TABLE quality AS SELECT ''::VARCHAR AS reason, 0::BIGINT AS records WHERE false")
    con.executemany("INSERT INTO quality VALUES (?,?)", list(quality.items()))
    manifest_path = data_dir / "raw/manifest.json"
    manifest = json.loads(manifest_path.read_text(encoding="utf-8")) if manifest_path.exists() else []
    metadata = {
        "dataset": "NYC TLC Yellow Taxi · January 2024", "engine": engine,
        "period_start": "2024-01-01", "period_end": "2024-01-31",
        "raw_rows": sum(quality.values()), "accepted_rows": quality.get("accepted", 0),
        "rejected_rows": sum(v for k,v in quality.items() if k != "accepted"),
        "quality": quality, "sources": manifest,
        "built_at": datetime.now(timezone.utc).isoformat(),
        "build_seconds": round(time.perf_counter() - started, 3),
        "rules_version": "v1",
        "note": "Pickup timestamps are NYC local wall time; monetary totals are recorded gross USD, not profit."
    }
    con.execute("CREATE TABLE metadata AS SELECT ?::VARCHAR AS payload", [json.dumps(metadata)])
    con.execute("CHECKPOINT")
    con.close()
    # Replace only after a successful complete build. Stop API before rebuilding on Windows.
    temp.replace(database)
    (data_dir / "build_report.json").write_text(json.dumps(metadata, indent=2, ensure_ascii=False), encoding="utf-8")
    print(json.dumps(metadata, indent=2, ensure_ascii=False))
    return metadata

if __name__ == "__main__":
    parser = argparse.ArgumentParser()
    parser.add_argument("--data-dir", type=Path, default=ROOT / "data")
    parser.add_argument("--processed", type=Path)
    args = parser.parse_args()
    build_mart(args.data_dir, args.processed)

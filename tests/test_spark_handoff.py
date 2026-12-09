"""Validate the filesystem handoff that Docker uses after HDFS download."""
import json

import duckdb

from pipeline.build_mart import build_mart


def test_partitioned_spark_output_import(tmp_path):
    data = tmp_path / "data"
    raw = data / "raw"
    clean = data / "processed/clean/trip_date=2024-01-01"
    quality = data / "processed/quality"
    raw.mkdir(parents=True)
    clean.mkdir(parents=True)
    quality.mkdir(parents=True)
    (raw / "taxi_zone_lookup.csv").write_text(
        "LocationID,Borough,Zone,service_zone\n1,Manhattan,Test Zone,Yellow\n",
        encoding="utf-8",
    )
    with duckdb.connect() as con:
        con.execute(f"""COPY (SELECT 1::INTEGER AS vendor_id,
            TIMESTAMP '2024-01-01 10:00:00' AS pickup_at,
            TIMESTAMP '2024-01-01 10:10:00' AS dropoff_at,
            10::INTEGER AS pickup_hour, 1::INTEGER AS weekday,
            1::INTEGER AS passenger_count, 2.0::DOUBLE AS distance_mi,
            10.0::DOUBLE AS duration_min, 1::INTEGER AS pu_id,
            1::INTEGER AS do_id, 1::INTEGER AS payment_type,
            10.0::DOUBLE AS fare_amount, 2.0::DOUBLE AS tip_amount,
            15.0::DOUBLE AS total_amount, 'Manhattan' AS borough,
            'Test Zone' AS pickup_zone)
            TO '{(clean / 'part-000.parquet').as_posix()}' (FORMAT PARQUET)""")
        con.execute(f"""COPY (SELECT 'accepted' AS quality_reason, 1::BIGINT AS count)
            TO '{(quality / 'part-000.parquet').as_posix()}' (FORMAT PARQUET)""")
    result = build_mart(data, data / "processed")
    assert result["engine"] == "spark-yarn"
    assert result["accepted_rows"] == 1
    with duckdb.connect(str(data / "taxi.duckdb"), read_only=True) as con:
        assert con.execute("SELECT trip_date, trips FROM hourly").fetchone() == ("2024-01-01", 1) or con.execute("SELECT CAST(trip_date AS VARCHAR), trips FROM hourly").fetchone() == ("2024-01-01", 1)


def test_reject_incomplete_spark_output(tmp_path):
    data = tmp_path / "data"
    raw = data / "raw"
    clean = data / "processed/clean/trip_date=2024-01-01"
    quality = data / "processed/quality"
    raw.mkdir(parents=True)
    clean.mkdir(parents=True)
    quality.mkdir(parents=True)
    (raw / "taxi_zone_lookup.csv").write_text(
        "LocationID,Borough,Zone,service_zone\n1,Manhattan,Test Zone,Yellow\n",
        encoding="utf-8",
    )
    with duckdb.connect() as con:
        con.execute(f"""COPY (SELECT 1::INTEGER AS vendor_id,
            TIMESTAMP '2024-01-01 10:00:00' AS pickup_at,
            TIMESTAMP '2024-01-01 10:10:00' AS dropoff_at,
            10::INTEGER AS pickup_hour, 1::INTEGER AS weekday,
            1::INTEGER AS passenger_count, 2.0::DOUBLE AS distance_mi,
            10.0::DOUBLE AS duration_min, 1::INTEGER AS pu_id,
            1::INTEGER AS do_id, 1::INTEGER AS payment_type,
            10.0::DOUBLE AS fare_amount, 2.0::DOUBLE AS tip_amount,
            15.0::DOUBLE AS total_amount, 'Manhattan' AS borough,
            'Test Zone' AS pickup_zone)
            TO '{(clean / 'part-000.parquet').as_posix()}' (FORMAT PARQUET)""")
        con.execute(f"""COPY (SELECT 'accepted' AS quality_reason, 2::BIGINT AS count)
            TO '{(quality / 'part-000.parquet').as_posix()}' (FORMAT PARQUET)""")
    import pytest
    with pytest.raises(ValueError, match="Spark output incomplete"):
        build_mart(data, data / "processed")
    assert not (data / "taxi.duckdb").exists()

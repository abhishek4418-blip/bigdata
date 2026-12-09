"""Check the user-facing date contract when the mart spans several years."""
import json

import duckdb
from fastapi.testclient import TestClient

from backend import main


def test_multiyear_defaults_and_year_rollup(tmp_path, monkeypatch):
    database = tmp_path / "multi.duckdb"
    with duckdb.connect(str(database)) as con:
        con.execute("""CREATE TABLE trips AS SELECT * FROM (VALUES
            (DATE '2024-01-10', TIMESTAMP '2024-01-10 10:00:00', TIMESTAMP '2024-01-10 10:10:00', 'A', 'Manhattan', 2.0, 10.0, 1, 20.0, 1, 2),
            (DATE '2025-01-11', TIMESTAMP '2025-01-11 10:00:00', TIMESTAMP '2025-01-11 10:10:00', 'B', 'Queens', 3.0, 10.0, 1, 30.0, 2, 1),
            (DATE '2026-09-12', TIMESTAMP '2026-09-12 10:00:00', TIMESTAMP '2026-09-12 10:10:00', 'C', 'Brooklyn', 4.0, 10.0, 2, 40.0, 3, 1)
        ) AS t(trip_date,pickup_at,dropoff_at,pickup_zone,borough,distance_mi,duration_min,payment_type,total_amount,pu_id,do_id)""")
        con.execute("""CREATE TABLE hourly AS SELECT trip_date, hour(pickup_at)::INTEGER AS pickup_hour,
            isodow(pickup_at)::INTEGER AS weekday, borough, pu_id, pickup_zone, payment_type,
            count(*)::BIGINT AS trips, sum(total_amount) AS total_amount,
            sum(distance_mi) AS distance_mi, sum(duration_min) AS duration_min,
            0.0::DOUBLE AS tip_amount FROM trips GROUP BY ALL""")
        metadata = {"engine":"spark-yarn-multi", "dataset":"fixture", "period_start":"2024-01-01",
                    "period_end":"2026-09-30", "periods":["2024-01","2025-01","2026-09"]}
        con.execute("CREATE TABLE metadata AS SELECT ?::VARCHAR AS payload", [json.dumps(metadata)])
    monkeypatch.setattr(main, "DATABASE", database)
    with TestClient(main.app) as client:
        latest = client.get("/api/dashboard").json()
        assert latest["summary"]["trips"] == 1
        assert latest["filters"]["start"] == "2026-09-01"
        all_years = client.get("/api/dashboard?start=2024-01-01&end=2026-09-30").json()
        assert all_years["summary"]["trips"] == 3
        assert all_years["grain"] == "month"
        assert [row["year"] for row in all_years["annual"]] == [2024, 2025, 2026]
        assert client.get("/api/trips?start=2024-01-01&end=2026-09-30").json()["total"] == 3
        assert client.get("/api/dashboard?start=2024-01-01&end=2026-10-01").status_code == 422

"""Read-only analytics API and locally served dashboard."""
from contextlib import contextmanager
from datetime import date
import csv
import io
import json
import os
from pathlib import Path
import time

import duckdb
from fastapi import FastAPI, HTTPException, Query
from fastapi.responses import FileResponse, Response
from fastapi.staticfiles import StaticFiles

ROOT = Path(__file__).resolve().parents[1]
DATABASE = Path(os.environ.get("TAXI_DB", ROOT / ("data/taxi_multi.duckdb" if (ROOT / "data/taxi_multi.duckdb").exists() else "data/taxi.duckdb")))
app = FastAPI(title="NYC Taxi Analytics", version="2.0.0", description="Spark on YARN / DuckDB serving · NYC Yellow Taxi")
app.mount("/static", StaticFiles(directory=ROOT / "frontend"), name="static")

@contextmanager
def connection():
    if not DATABASE.exists():
        raise HTTPException(503, "Chưa có dữ liệu. Chạy python -m pipeline.download và python -m pipeline.build_mart")
    con = duckdb.connect(str(DATABASE), read_only=True)
    try:
        yield con
    finally:
        con.close()

def rows(con, sql, params=()):
    cursor = con.execute(sql, params)
    names = [c[0] for c in cursor.description]
    return [dict(zip(names, row)) for row in cursor.fetchall()]

def filters(start: date | None, end: date | None, borough: str | None, payment: int | None):
    with connection() as con:
        meta = json.loads(con.execute("SELECT payload FROM metadata").fetchone()[0])
    first = date.fromisoformat(meta["period_start"])
    last = date.fromisoformat(meta["period_end"])
    default_start = date.fromisoformat(meta["periods"][-1] + "-01") if meta.get("periods") else first
    start = start or default_start
    end = end or last
    if start > end:
        raise HTTPException(422, "Ngày bắt đầu phải trước hoặc bằng ngày kết thúc")
    if start < first or end > last:
        raise HTTPException(422, f"Dữ liệu hiện có từ {first} đến {last}")
    where = "trip_date BETWEEN ? AND ?"
    params: list = [start, end]
    if borough:
        if borough not in {"Manhattan", "Queens", "Brooklyn", "Bronx", "Staten Island", "EWR", "Unknown", "N/A"}:
            raise HTTPException(422, "Borough không hợp lệ")
        where += " AND borough = ?"
        params.append(borough)
    if payment is not None:
        where += " AND payment_type = ?"
        params.append(payment)
    return where, params, start, end

@app.get("/", include_in_schema=False)
def index():
    return FileResponse(ROOT / "frontend/index.html")

@app.get("/api/health")
def health():
    with connection() as con:
        meta = json.loads(con.execute("SELECT payload FROM metadata").fetchone()[0])
        return {"status":"ok", "engine":meta["engine"], "dataset":meta["dataset"]}

@app.get("/api/metadata")
def metadata():
    with connection() as con:
        return json.loads(con.execute("SELECT payload FROM metadata").fetchone()[0])

@app.get("/api/dashboard")
def dashboard(start: date | None = None, end: date | None = None,
              borough: str | None = None, payment: int | None = Query(None, ge=0, le=6)):
    began = time.perf_counter()
    where, params, start, end = filters(start, end, borough, payment)
    grain = "month" if (end - start).days > 92 else "day"
    with connection() as con:
        base = f"FROM hourly WHERE {where}"
        summary = rows(con, f"""SELECT coalesce(sum(trips),0)::BIGINT AS trips,
            coalesce(sum(total_amount),0) AS gross_usd,
            sum(total_amount)/nullif(sum(trips),0) AS avg_total_usd,
            sum(distance_mi)/nullif(sum(trips),0) AS avg_distance_mi,
            sum(duration_min)/nullif(sum(trips),0) AS avg_duration_min {base}""", params)[0]
        series_date = "CAST(date_trunc('month', trip_date) AS DATE)" if grain == "month" else "trip_date"
        daily = rows(con, f"SELECT {series_date} AS date, sum(trips)::BIGINT AS trips, sum(total_amount) AS gross_usd {base} GROUP BY 1 ORDER BY 1", params)
        annual = rows(con, f"SELECT CAST(year(trip_date) AS INTEGER) AS year, sum(trips)::BIGINT AS trips, sum(total_amount) AS gross_usd {base} GROUP BY 1 ORDER BY 1", params)
        hourly = rows(con, f"SELECT pickup_hour AS hour, sum(trips)::BIGINT AS trips {base} GROUP BY 1 ORDER BY 1", params)
        zones = rows(con, f"SELECT pu_id, pickup_zone AS zone, borough, sum(trips)::BIGINT AS trips, sum(total_amount) AS gross_usd {base} GROUP BY 1,2,3 ORDER BY trips DESC, pu_id LIMIT 10", params)
        payments = rows(con, f"SELECT payment_type, sum(trips)::BIGINT AS trips {base} GROUP BY 1 ORDER BY trips DESC", params)
        heatmap = rows(con, f"SELECT weekday, pickup_hour AS hour, sum(trips)::BIGINT AS trips {base} GROUP BY 1,2 ORDER BY 1,2", params)
    return {"summary":summary, "daily":daily, "grain":grain, "annual":annual, "hourly":hourly, "zones":zones,
            "payments":payments, "heatmap":heatmap, "query_ms":round((time.perf_counter()-began)*1000,2),
            "filters":{"start":start,"end":end,"borough":borough,"payment":payment}}

@app.get("/api/trips")
def trips(start: date | None = None, end: date | None = None, borough: str | None = None,
          payment: int | None = Query(None,ge=0,le=6), page: int = Query(1,ge=1), page_size: int = Query(15,ge=1,le=100)):
    where, params, start, end = filters(start,end,borough,payment)
    with connection() as con:
        count = con.execute(f"SELECT coalesce(sum(trips),0) FROM hourly WHERE {where}",params).fetchone()[0]
        records = rows(con,f"""SELECT pickup_at, dropoff_at, pickup_zone, borough,
            distance_mi, duration_min, payment_type, total_amount FROM trips
            WHERE {where} ORDER BY pickup_at, dropoff_at, pu_id, do_id, total_amount, distance_mi
            LIMIT ? OFFSET ?""",[*params,page_size,(page-1)*page_size])
    return {"total":count,"page":page,"page_size":page_size,"records":records}

@app.get("/api/export")
def export(start: date | None = None, end: date | None = None, borough: str | None = None,
           payment: int | None = Query(None,ge=0,le=6)):
    where, params, start, end = filters(start,end,borough,payment)
    with connection() as con:
        records = rows(con,f"""SELECT trip_date, sum(trips)::BIGINT AS trips,
            sum(total_amount) AS gross_usd, sum(distance_mi)/sum(trips) AS avg_distance_mi
            FROM hourly WHERE {where} GROUP BY 1 ORDER BY 1""",params)
    output = io.StringIO(newline="")
    writer = csv.DictWriter(output,fieldnames=["trip_date","trips","gross_usd","avg_distance_mi"])
    writer.writeheader()
    writer.writerows(records)
    return Response("\ufeff"+output.getvalue(),media_type="text/csv; charset=utf-8",
                    headers={"Content-Disposition":'attachment; filename="taxi-daily.csv"'})

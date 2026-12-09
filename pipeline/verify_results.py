"""Independent whole-dataset parity check after executing Spark."""
import json
import math
from pathlib import Path
import duckdb

def verify(data_dir=Path('data')):
    spark=json.loads((data_dir/'spark_verification.json').read_text(encoding='utf-8'))
    mart=json.loads((data_dir/'build_report.json').read_text(encoding='utf-8'))
    assert spark['quality']==mart['quality'], (spark['quality'], mart['quality'])
    with duckdb.connect(str(data_dir/'taxi.duckdb'),read_only=True) as con:
        count,gross,distance,duration=con.execute('SELECT count(*),sum(total_amount),avg(distance_mi),avg(duration_min) FROM trips').fetchone()
    for name,expected in [('trips',count),('gross_usd',gross),('avg_distance_mi',distance),('avg_duration_min',duration)]:
        actual=spark['summary'][name]
        assert math.isclose(actual,expected,rel_tol=1e-9,abs_tol=0.001),(name,actual,expected)
    print('PASS: Spark and DuckDB match for all quality counts, clean count, gross USD, average distance and duration.')

if __name__=='__main__':
    verify()

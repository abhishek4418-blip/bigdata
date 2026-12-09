from datetime import date
import math
from pathlib import Path
import duckdb
from fastapi.testclient import TestClient
import pytest
from backend import main
from pipeline.build_mart import build_mart

@pytest.fixture(scope='module')
def client(tmp_path_factory):
    data=tmp_path_factory.mktemp('taxi-fixture')
    (data/'raw').mkdir()
    (data/'raw/taxi_zone_lookup.csv').write_text('LocationID,Borough,Zone,service_zone\n1,Manhattan,Test A,Yellow\n2,Queens,Test B,Yellow\n',encoding='utf-8')
    # Independent fixture: 2 accepted; 5 first-failure categories; one overlap.
    with duckdb.connect() as c:
        c.execute('''CREATE TABLE fixture AS SELECT 1::BIGINT AS VendorID,
            TIMESTAMP '2024-01-01 10:00:00' AS tpep_pickup_datetime,
            TIMESTAMP '2024-01-01 10:20:00' AS tpep_dropoff_datetime,
            1::BIGINT AS passenger_count, 2.0::DOUBLE AS trip_distance,
            1::BIGINT AS PULocationID, 2::BIGINT AS DOLocationID,
            1::BIGINT AS payment_type, 10.0::DOUBLE AS fare_amount,
            2.0::DOUBLE AS tip_amount, 20.0::DOUBLE AS total_amount''')
        c.execute("INSERT INTO fixture SELECT * REPLACE (2 AS PULocationID,2 AS payment_type,40.0 AS total_amount,4.0 AS trip_distance) FROM fixture LIMIT 1")
        for replacement in ["TIMESTAMP '2023-12-31 10:00:00' AS tpep_pickup_datetime, -1.0 AS trip_distance", "TIMESTAMP '2024-01-01 09:00:00' AS tpep_dropoff_datetime", "0.0 AS trip_distance", "-20.0 AS total_amount", "999 AS PULocationID"]:
            c.execute(f'INSERT INTO fixture SELECT * REPLACE ({replacement}) FROM fixture LIMIT 1')
        c.execute(f"COPY fixture TO '{(data/'raw/yellow_tripdata_2024-01.parquet').as_posix()}' (FORMAT PARQUET)")
    meta=build_mart(data)
    assert meta['raw_rows']==7
    assert meta['accepted_rows']==2
    assert meta['rejected_rows']==5
    previous=main.DATABASE
    main.DATABASE=data/'taxi.duckdb'
    with TestClient(main.app) as test_client:
        yield test_client
    main.DATABASE=previous

def test_whole_dataset_and_additive_rollups(client):
    d=client.get('/api/dashboard').json()
    assert d['summary']['trips']==2
    assert d['summary']['gross_usd']==60
    assert d['summary']['avg_total_usd']==30
    assert d['summary']['avg_distance_mi']==3
    assert sum(x['trips'] for x in d['daily'])==sum(x['trips'] for x in d['zones'])==sum(x['trips'] for x in d['heatmap'])==2
    assert d['heatmap'][0]['weekday']==1  # Monday, 2024-01-01

def test_filters_and_empty_results(client):
    d=client.get('/api/dashboard?borough=Queens&payment=2').json()
    assert d['summary']['trips']==1
    assert d['summary']['gross_usd']==40
    empty=client.get('/api/dashboard?start=2024-01-02&end=2024-01-02').json()
    assert empty['summary']['trips']==0
    assert empty['summary']['avg_total_usd'] is None
    assert empty['daily']==[]

@pytest.mark.parametrize('query',['start=2024-01-31&end=2024-01-01','start=2023-01-01','borough=Queens%27%20OR%201=1--','payment=99','start=bad'])
def test_invalid_filters(client,query):
    assert client.get('/api/dashboard?'+query).status_code==422

def test_paging_and_export(client):
    a=client.get('/api/trips?page_size=1').json()
    b=client.get('/api/trips?page_size=1&page=2').json()
    assert a['total']==2 and len(a['records'])==len(b['records'])==1
    assert a['records']!=b['records']
    assert client.get('/api/trips?page=0').status_code==422
    assert client.get('/api/trips?page_size=10000').status_code==422
    result=client.get('/api/export?borough=Queens')
    assert result.status_code==200
    assert '2024-01-01,1,40.0,4.0' in result.text

def test_quality_partition_and_health(client):
    meta=client.get('/api/metadata').json()
    assert sum(meta['quality'].values())==meta['raw_rows']
    assert set(meta['quality'])=={'accepted','outside_period','invalid_duration','invalid_distance','invalid_total','invalid_zone'}
    assert client.get('/api/health').json()['status']=='ok'
    assert client.get('/').status_code==200

def test_missing_database(client,monkeypatch,tmp_path):
    monkeypatch.setattr(main,'DATABASE',tmp_path/'missing.duckdb')
    assert client.get('/api/dashboard').status_code==503

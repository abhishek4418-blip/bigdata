"""Spark ETL for HDFS/YARN, also supports read-only verification on Windows.

No Python UDF: filters, joins and aggregations run inside Spark SQL/JVM.
"""
import argparse
from datetime import datetime, timezone
import json
from pathlib import Path
import time

def transform(spark, input_path, zones_path, period="2024-01"):
    from pyspark.sql import functions as F
    year, month = map(int, period.split("-"))
    if not (2024 <= year <= 2026 and 1 <= month <= 12):
        raise ValueError(f"Invalid period: {period}")
    period_start = f"{year:04d}-{month:02d}-01"
    next_year, next_month = (year + 1, 1) if month == 12 else (year, month + 1)
    period_end = f"{next_year:04d}-{next_month:02d}-01"
    columns = ("VendorID", "tpep_pickup_datetime", "tpep_dropoff_datetime",
               "passenger_count", "trip_distance", "PULocationID", "DOLocationID",
               "payment_type", "fare_amount", "tip_amount", "total_amount")
    raw = spark.read.parquet(input_path).select(*columns)
    pickup = F.col("tpep_pickup_datetime")
    dropoff = F.col("tpep_dropoff_datetime")
    seconds = (F.unix_micros(dropoff.cast("timestamp")) - F.unix_micros(pickup.cast("timestamp"))) / 1_000_000.0
    distance = F.col("trip_distance")
    total = F.col("total_amount")
    # The first failing condition wins, matching pipeline/build_mart.py.
    reason = (F.when(pickup.isNull() | (pickup < F.lit(period_start).cast("timestamp")) |
                     (pickup >= F.lit(period_end).cast("timestamp")), "outside_period")
              .when(dropoff.isNull() | (seconds <= 0) | (seconds > 86400), "invalid_duration")
              .when(distance.isNull() | F.isnan(distance) | (distance <= 0) | (distance > 200), "invalid_distance")
              .when(total.isNull() | F.isnan(total) | (total <= 0) | (total > 2000), "invalid_total")
              .when(F.col("PULocationID").isNull() | F.col("DOLocationID").isNull() |
                    ~F.col("PULocationID").between(1,265) | ~F.col("DOLocationID").between(1,265), "invalid_zone")
              .otherwise("accepted"))
    classified = raw.withColumn("quality_reason", reason).cache()
    quality = classified.groupBy("quality_reason").count()
    zones = spark.read.option("header", True).option("inferSchema", True).csv(zones_path)
    clean = (classified.filter(F.col("quality_reason") == "accepted")
        .join(F.broadcast(zones), F.col("PULocationID") == F.col("LocationID"), "left")
        .select(F.col("VendorID").cast("int").alias("vendor_id"), pickup.alias("pickup_at"),
            dropoff.alias("dropoff_at"), F.to_date(pickup).alias("trip_date"), F.hour(pickup).alias("pickup_hour"),
            # Spark dayofweek: Sunday=1; API contract: Monday=1, Sunday=7.
            (F.pmod(F.dayofweek(pickup) + 5, F.lit(7)) + 1).cast("int").alias("weekday"),
            F.col("passenger_count").cast("int"), distance.alias("distance_mi"),
            (seconds/60.0).alias("duration_min"), F.col("PULocationID").cast("int").alias("pu_id"),
            F.col("DOLocationID").cast("int").alias("do_id"), F.col("payment_type").cast("int"),
            "fare_amount", "tip_amount", "total_amount",
            F.coalesce(F.col("Borough"), F.lit("Unknown")).alias("borough"),
            F.coalesce(F.col("Zone"),F.lit("Unknown")).alias("pickup_zone")))
    return clean, quality, classified

def run(args):
    from pyspark.sql import SparkSession, functions as F
    began = time.perf_counter()
    spark = (SparkSession.builder.appName("NYC-Taxi-2024-01")
        .config("spark.sql.session.timeZone","UTC")
        .config("spark.sql.shuffle.partitions","8")
        .config("spark.sql.adaptive.enabled","true")
        .getOrCreate())
    # Source timestamps are local wall clock values without a timezone. Using
    # a fixed UTC session preserves those values, without interpreting as UTC events.
    spark.sparkContext.setLogLevel("WARN")
    try:
        clean, quality, classified = transform(spark, args.input, args.zones)
        counts = {r.quality_reason:r['count'] for r in quality.collect()}
        totals = clean.agg(F.count("*").alias("trips"),F.sum("total_amount").alias("gross_usd"),
                           F.avg("distance_mi").alias("avg_distance_mi"), F.avg("duration_min").alias("avg_duration_min")).first().asDict()
        if not args.verify_only:
            clean.repartition(8, "trip_date").write.mode("overwrite").partitionBy("trip_date").parquet(args.output + "/clean")
            quality.coalesce(1).write.mode("overwrite").parquet(args.output + "/quality")
        report = {"engine":"apache-spark", "spark_version":spark.version,
            "master":spark.sparkContext.master, "application_id":spark.sparkContext.applicationId,
            "quality":counts,"summary":totals,"elapsed_seconds":round(time.perf_counter()-began,3),
            "write_verified":not args.verify_only,"built_at":datetime.now(timezone.utc).isoformat()}
        print(json.dumps(report,ensure_ascii=False,indent=2))
        if args.report:
            Path(args.report).write_text(json.dumps(report,ensure_ascii=False,indent=2),encoding="utf-8")
        classified.unpersist()
        return report
    finally:
        spark.stop()

if __name__ == "__main__":
    parser=argparse.ArgumentParser()
    parser.add_argument("--input",default="hdfs://namenode:9000/taxi/raw/yellow_tripdata_2024-01.parquet")
    parser.add_argument("--zones",default="hdfs://namenode:9000/taxi/raw/taxi_zone_lookup.csv")
    parser.add_argument("--output",default="hdfs://namenode:9000/taxi/silver/2024-01")
    parser.add_argument("--verify-only",action="store_true",help="Read, clean and aggregate without writing Hadoop files")
    parser.add_argument("--report")
    run(parser.parse_args())

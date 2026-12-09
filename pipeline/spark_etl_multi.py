"""Process each published month in one YARN application with bounded memory."""
from __future__ import annotations

import argparse
import json
import time

from pipeline.download_multi import PERIODS
from pipeline.spark_etl import transform


def run(periods: tuple[str, ...], raw_root: str, silver_root: str):
    from pyspark.sql import SparkSession, functions as F

    if not periods or not set(periods).issubset(PERIODS):
        raise ValueError("Period list must match the verified TLC catalog")
    spark = (SparkSession.builder.appName("NYC-Yellow-Taxi-2024-2026")
             .config("spark.sql.session.timeZone", "UTC")
             .config("spark.sql.shuffle.partitions", "8")
             .config("spark.sql.adaptive.enabled", "true")
             .getOrCreate())
    spark.sparkContext.setLogLevel("WARN")
    try:
        for index, period in enumerate(periods, 1):
            began = time.perf_counter()
            input_path = f"{raw_root}/yellow_tripdata_{period}.parquet"
            clean, quality, classified = transform(spark, input_path, f"{raw_root}/taxi_zone_lookup.csv", period)
            output = f"{silver_root}/{period}"
            try:
                quality.coalesce(1).write.mode("overwrite").parquet(f"{output}/quality")
                clean.repartition(8, "trip_date").write.mode("overwrite").partitionBy("trip_date").parquet(f"{output}/clean")
                metrics = (clean.agg(F.count("*").alias("trips"),
                                     F.sum("total_amount").alias("gross_usd"),
                                     F.sum("distance_mi").alias("distance_mi"),
                                     F.sum("duration_min").alias("duration_min"))
                           .withColumn("period", F.lit(period)))
                metrics.coalesce(1).write.mode("overwrite").parquet(f"{output}/metrics")
                summary = metrics.first().asDict()
                print(json.dumps({"period": period, "progress": f"{index}/{len(periods)}",
                                  "summary": summary, "elapsed_seconds": round(time.perf_counter() - began, 2)}), flush=True)
            finally:
                classified.unpersist()
    finally:
        spark.stop()


if __name__ == "__main__":
    parser = argparse.ArgumentParser()
    parser.add_argument("--periods", default=",".join(PERIODS))
    parser.add_argument("--raw-root", default="hdfs://namenode:9000/taxi/raw")
    parser.add_argument("--silver-root", default="hdfs://namenode:9000/taxi/silver-multi")
    args = parser.parse_args()
    run(tuple(args.periods.split(",")), args.raw_root, args.silver_root)

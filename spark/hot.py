import os

import psycopg2
from psycopg2.extras import execute_values
from pyspark.sql import SparkSession
from pyspark.sql import functions as F

spark = (
    SparkSession.builder.appName("hot")
    .config("spark.hadoop.fs.s3a.endpoint", os.environ["S3_ENDPOINT"])
    .config("spark.hadoop.fs.s3a.access.key", os.environ["AWS_ACCESS_KEY_ID"])
    .config("spark.hadoop.fs.s3a.secret.key", os.environ["AWS_SECRET_ACCESS_KEY"])
    .config("spark.hadoop.fs.s3a.path.style.access", "true")
    .config("spark.hadoop.fs.s3a.connection.ssl.enabled", "false")
    .config("spark.sql.shuffle.partitions", "4")
    .config("spark.sql.session.timeZone", "UTC")
    .getOrCreate()
)
spark.sparkContext.setLogLevel("WARN")

SCHEMA = "payload STRUCT<`$type`: STRING, time: STRING, collection: STRING>"

UPSERT = """
INSERT INTO metrics_per_minute (minute, collection, events, avg_lag_seconds)
VALUES %s
ON CONFLICT (minute, collection)
DO UPDATE SET events = EXCLUDED.events, avg_lag_seconds = EXCLUDED.avg_lag_seconds
"""

events = (
    spark.readStream.format("kafka")
    .option("kafka.bootstrap.servers", "kafka:19092")
    .option("subscribe", "raw_events")
    .option("startingOffsets", "latest")
    .load()
    .select(F.from_json(F.col("value").cast("string"), SCHEMA).alias("e"))
    .select(
        F.to_timestamp("e.payload.time").alias("event_time"),
        F.coalesce(
            "e.payload.collection", F.split(F.col("e.payload.`$type`"), "#")[1]
        ).alias("collection"),
    )
    .where(F.col("event_time").isNotNull() & F.col("collection").isNotNull())
    .withColumn("lag", F.current_timestamp().cast("double") - F.col("event_time").cast("double"))
)

counts = (
    events.withWatermark("event_time", "10 minutes")
    .groupBy(F.window("event_time", "1 minute"), "collection")
    .agg(F.count("*").alias("events"), F.avg("lag").alias("lag"))
)


def save(batch, batch_id):
    rows = [(r["window"]["start"], r["collection"], r["events"], r["lag"]) for r in batch.collect()]
    if not rows:
        return
    conn = psycopg2.connect(os.environ["POSTGRES_DSN"])
    with conn, conn.cursor() as cur:
        execute_values(cur, UPSERT, rows)
    conn.close()
    print(f"batch {batch_id}: saved {len(rows)} rows", flush=True)


(
    counts.writeStream.outputMode("update")
    .foreachBatch(save)
    .option("checkpointLocation", "s3a://lakehouse/checkpoints/hot_metrics")
    .trigger(processingTime="10 seconds")
    .start()
    .awaitTermination()
)
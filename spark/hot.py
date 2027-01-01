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

SCHEMA = """
payload STRUCT<`$type`: STRING, time: STRING, collection: STRING,
    operation: STRING, did: STRING, record: STRING>
"""
RECORD = "facets ARRAY<STRUCT<features: ARRAY<STRUCT<`$type`: STRING, tag: STRING>>>>"

METRICS_SQL = """
INSERT INTO metrics_per_minute (minute, collection, events, avg_lag_seconds)
VALUES %s
ON CONFLICT (minute, collection)
DO UPDATE SET events = EXCLUDED.events, avg_lag_seconds = EXCLUDED.avg_lag_seconds
"""

HASHTAG_SQL = """
INSERT INTO hashtags_per_minute (minute, hashtag, uses, accounts)
VALUES %s
ON CONFLICT (minute, hashtag)
DO UPDATE SET uses = EXCLUDED.uses, accounts = EXCLUDED.accounts
"""

REPLAY = os.getenv("REPLAY")  # a name for a replay run, empty for live
if REPLAY:  # old events would give a meaningless lag, so keep the saved one
    METRICS_SQL = METRICS_SQL.replace(", avg_lag_seconds = EXCLUDED.avg_lag_seconds", "")

events = (
    spark.readStream.format("kafka")
    .option("kafka.bootstrap.servers", "kafka:19092")
    .option("subscribe", "raw_events")
    .option("startingOffsets", "earliest" if REPLAY else "latest")
    .load()
    .select(F.from_json(F.col("value").cast("string"), SCHEMA).alias("e"))
    .select("e.payload.*")
    .withColumn("event_time", F.to_timestamp("time"))
    .withColumn("kind", F.split(F.col("`$type`"), "#")[1])
    .where(F.col("event_time").isNotNull())
)

counts = (
    events.withColumn("name", F.coalesce("collection", "kind"))
    .where(F.col("name").isNotNull())
    .withColumn("lag", F.current_timestamp().cast("double") - F.col("event_time").cast("double"))
    .withWatermark("event_time", "10 minutes")
    .groupBy(F.window("event_time", "1 minute"), "name")
    .agg(F.count("*").alias("events"), F.avg("lag").alias("lag"))
)

tags = F.filter(
    F.flatten("r.facets.features"),
    lambda f: f.getField("$type") == "app.bsky.richtext.facet#tag",
)

hashtags = (
    events.where((F.col("collection") == "app.bsky.feed.post") & (F.col("operation") == "create"))
    .withColumn("r", F.from_json("record", RECORD))
    .withColumn("hashtag", F.explode(F.array_distinct(F.transform(tags, lambda f: F.lower(f["tag"])))))
    .where(F.col("hashtag").isNotNull())
    .withWatermark("event_time", "10 minutes")
    .groupBy(F.window("event_time", "1 minute"), "hashtag")
    .agg(F.count("*").alias("uses"), F.approx_count_distinct("did").alias("accounts"))
)


def start(frame, sql, columns, checkpoint):
    def save(batch, batch_id):
        rows = [(r["window"]["start"], *(r[c] for c in columns)) for r in batch.collect()]
        if not rows:
            return
        conn = psycopg2.connect(os.environ["POSTGRES_DSN"])
        with conn, conn.cursor() as cur:
            execute_values(cur, sql, rows)
        conn.close()
        print(f"{checkpoint} batch {batch_id}: saved {len(rows)} rows", flush=True)

    folder = f"replay/{REPLAY}/{checkpoint}" if REPLAY else checkpoint
    writer = (
        frame.writeStream.outputMode("update")
        .foreachBatch(save)
        .option("checkpointLocation", f"s3a://lakehouse/checkpoints/{folder}")
    )
    if REPLAY:
        return writer.trigger(availableNow=True).start()
    return writer.trigger(processingTime="10 seconds").start()


queries = [
    start(counts, METRICS_SQL, ["name", "events", "lag"], "hot_metrics"),
    start(hashtags, HASHTAG_SQL, ["hashtag", "uses", "accounts"], "hot_hashtags"),
]
if REPLAY:
    for query in queries:
        query.awaitTermination()
else:
    spark.streams.awaitAnyTermination()
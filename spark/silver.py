import os

from pyspark.sql import SparkSession
from pyspark.sql import functions as F

spark = (
    SparkSession.builder.appName("silver")
    .config("spark.hadoop.fs.s3a.endpoint", os.environ["S3_ENDPOINT"])
    .config("spark.hadoop.fs.s3a.access.key", os.environ["AWS_ACCESS_KEY_ID"])
    .config("spark.hadoop.fs.s3a.secret.key", os.environ["AWS_SECRET_ACCESS_KEY"])
    .config("spark.hadoop.fs.s3a.path.style.access", "true")
    .config("spark.hadoop.fs.s3a.connection.ssl.enabled", "false")
    .config("spark.sql.shuffle.partitions", "4")
    .getOrCreate()
)
spark.sparkContext.setLogLevel("WARN")

SCHEMA = """
payload STRUCT<
    `$type`: STRING, did: STRING, seq: BIGINT, time: STRING,
    operation: STRING, collection: STRING, rkey: STRING, record: STRING
>
"""

raw = (
    spark.readStream.format("kafka")
    .option("kafka.bootstrap.servers", "kafka:19092")
    .option("subscribe", "raw_events")
    .option("startingOffsets", "earliest")
    .option("maxOffsetsPerTrigger", 50000)
    .load()
    .select(F.col("value").cast("string").alias("raw"))
)

parsed = (
    raw.select("raw", F.from_json("raw", SCHEMA).alias("e"))
    .select("raw", "e.payload.*")
    .withColumn("kind", F.split(F.col("`$type`"), "#")[1])
)

reason = (
    F.when(F.col("did").isNull() | F.col("seq").isNull(), "bad JSON or missing did/seq")
    .when(F.col("kind").isNull(), "missing event type")
    .when(
        (F.col("kind") == "commit")
        & (F.col("operation").isNull() | F.col("collection").isNull()),
        "commit missing operation or collection",
    )
)
checked = parsed.withColumn("reason", reason)

events = (
    checked.where(F.col("reason").isNull())
    .select(
        "kind", "operation", "collection", "did", "rkey", "seq", "record",
        F.to_timestamp("time").alias("event_time"),
    )
    .withWatermark("event_time", "10 minutes")
    .dropDuplicatesWithinWatermark(["seq"])
    .withColumn("date", F.to_date("event_time"))
    .withColumn("hour", F.hour("event_time"))
)

bad = checked.where(F.col("reason").isNotNull()).select(
    F.to_json(F.struct("reason", "raw")).alias("value")
)

(
    bad.writeStream.format("kafka")
    .option("kafka.bootstrap.servers", "kafka:19092")
    .option("topic", "dead_letter")
    .option("checkpointLocation", "s3a://lakehouse/checkpoints/dead_letter")
    .trigger(processingTime="10 seconds")
    .start()
)

events_query = (
    events.writeStream.format("parquet")
    .option("path", "s3a://lakehouse/silver/events")
    .option("checkpointLocation", "s3a://lakehouse/checkpoints/silver_events")
    .partitionBy("date", "hour")
    .trigger(processingTime="30 seconds")
    .start()
)

while not spark.streams.awaitAnyTermination(30):
    p = events_query.lastProgress
    if p:
        print(f"batch {p['batchId']}: {p['numInputRows']} rows", flush=True)
import os

from pyspark.sql import SparkSession
from pyspark.sql import functions as F

spark = (
    SparkSession.builder.appName("bronze")
    .config("spark.hadoop.fs.s3a.endpoint", os.environ["S3_ENDPOINT"])
    .config("spark.hadoop.fs.s3a.access.key", os.environ["AWS_ACCESS_KEY_ID"])
    .config("spark.hadoop.fs.s3a.secret.key", os.environ["AWS_SECRET_ACCESS_KEY"])
    .config("spark.hadoop.fs.s3a.path.style.access", "true")
    .config("spark.hadoop.fs.s3a.connection.ssl.enabled", "false")
    .getOrCreate()
)
spark.sparkContext.setLogLevel("WARN")

events = (
    spark.readStream.format("kafka")
    .option("kafka.bootstrap.servers", "kafka:19092")
    .option("subscribe", "raw_events")
    .option("startingOffsets", "earliest")
    .option("maxOffsetsPerTrigger", 50000)
    .load()
)

bronze = events.select(
    "partition",
    "offset",
    F.col("timestamp").alias("kafka_time"),
    F.current_timestamp().alias("ingested_at"),
    F.col("value").cast("string").alias("raw"),
    F.to_date("timestamp").alias("date"),
    F.hour("timestamp").alias("hour"),
)

query = (
    bronze.writeStream.format("parquet")
    .option("path", "s3a://lakehouse/bronze/raw_events")
    .option("checkpointLocation", "s3a://lakehouse/checkpoints/bronze")
    .partitionBy("date", "hour")
    .trigger(processingTime="30 seconds")
    .start()
)

while query.isActive:
    query.awaitTermination(30)
    p = query.lastProgress
    if p:
        print(f"batch {p['batchId']}: {p['numInputRows']} rows", flush=True)
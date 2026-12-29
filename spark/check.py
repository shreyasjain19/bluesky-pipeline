import os

from pyspark.sql import SparkSession
from pyspark.sql import functions as F

spark = (
    SparkSession.builder.appName("check")
    .config("spark.hadoop.fs.s3a.endpoint", os.environ["S3_ENDPOINT"])
    .config("spark.hadoop.fs.s3a.access.key", os.environ["AWS_ACCESS_KEY_ID"])
    .config("spark.hadoop.fs.s3a.secret.key", os.environ["AWS_SECRET_ACCESS_KEY"])
    .config("spark.hadoop.fs.s3a.path.style.access", "true")
    .config("spark.hadoop.fs.s3a.connection.ssl.enabled", "false")
    .getOrCreate()
)
spark.sparkContext.setLogLevel("WARN")

df = spark.read.parquet("s3a://lakehouse/bronze/raw_events")
total = df.count()
unique = df.select("partition", "offset").distinct().count()
print(f"rows: {total}, duplicates: {total - unique}")

df.groupBy("partition").agg(
    F.min("offset").alias("first"),
    F.max("offset").alias("last"),
    F.count("*").alias("rows"),
).withColumn("missing", F.col("last") - F.col("first") + 1 - F.col("rows")).show()
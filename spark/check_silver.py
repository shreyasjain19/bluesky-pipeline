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

silver = spark.read.parquet("s3a://lakehouse/silver/events")
total = silver.count()
unique = silver.select("seq").distinct().count()
print(f"silver rows: {total}, duplicates: {total - unique}")

bronze = (
    spark.read.parquet("s3a://lakehouse/bronze/raw_events")
    .select(F.get_json_object("raw", "$.payload.seq").alias("seq"))
    .where(F.col("seq").isNotNull())
)
print(f"bronze rows: {bronze.count()}, unique events: {bronze.distinct().count()}")
import os

from pyspark.sql import SparkSession
from pyspark.sql import functions as F

spark = (
    SparkSession.builder.appName("posts")
    .config("spark.hadoop.fs.s3a.endpoint", os.environ["S3_ENDPOINT"])
    .config("spark.hadoop.fs.s3a.access.key", os.environ["AWS_ACCESS_KEY_ID"])
    .config("spark.hadoop.fs.s3a.secret.key", os.environ["AWS_SECRET_ACCESS_KEY"])
    .config("spark.hadoop.fs.s3a.path.style.access", "true")
    .config("spark.hadoop.fs.s3a.connection.ssl.enabled", "false")
    .getOrCreate()
)
spark.sparkContext.setLogLevel("WARN")

EVENTS = "s3a://lakehouse/silver/events"
POSTS = "s3a://lakehouse/silver/posts"

RECORD = """
text STRING, langs ARRAY<STRING>, reply STRING,
facets ARRAY<STRUCT<features: ARRAY<STRUCT<`$type`: STRING, tag: STRING, did: STRING, uri: STRING>>>>
"""


def of_type(name):
    return F.filter("features", lambda f: f.getField("$type") == f"app.bsky.richtext.facet#{name}")


events = spark.readStream.schema(spark.read.parquet(EVENTS).schema).parquet(EVENTS)

posts = (
    events.where((F.col("collection") == "app.bsky.feed.post") & (F.col("operation") == "create"))
    .withColumn("r", F.from_json("record", RECORD))
    .withColumn("features", F.coalesce(F.flatten("r.facets.features"), F.expr("array()")))
    .select(
        "did", "rkey", "seq", "event_time",
        F.col("r.text").alias("text"),
        F.col("r.langs").alias("langs"),
        F.transform(of_type("tag"), lambda f: F.lower(f["tag"])).alias("hashtags"),
        F.transform(of_type("mention"), lambda f: f["did"]).alias("mentions"),
        F.size(of_type("link")).alias("link_count"),
        F.col("r.reply").isNotNull().alias("is_reply"),
        "date", "hour",
    )
)

(
    posts.writeStream.format("parquet")
    .option("path", POSTS)
    .option("checkpointLocation", "s3a://lakehouse/checkpoints/silver_posts")
    .partitionBy("date", "hour")
    .trigger(availableNow=True)
    .start()
    .awaitTermination()
)

result = spark.read.parquet(POSTS)
print(f"posts: {result.count()}")
result.where(F.size("hashtags") > 0).select("langs", "hashtags", "link_count", "is_reply").show(5, False)
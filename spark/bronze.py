from pyspark.sql import SparkSession

spark = SparkSession.builder.appName("bronze").getOrCreate()
spark.sparkContext.setLogLevel("WARN")

events = (
    spark.readStream.format("kafka")
    .option("kafka.bootstrap.servers", "kafka:19092")
    .option("subscribe", "raw_events")
    .option("startingOffsets", "earliest")
    .option("maxOffsetsPerTrigger", 5000)
    .load()
)

query = (
    events.selectExpr("partition", "offset", "substring(CAST(value AS STRING), 1, 80) AS raw")
    .writeStream.format("console")
    .option("numRows", 5)
    .option("truncate", False)
    .trigger(processingTime="10 seconds")
    .start()
)

query.awaitTermination()
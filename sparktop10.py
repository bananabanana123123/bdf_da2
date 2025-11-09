from pyspark.sql import SparkSession
from pyspark.sql.functions import col, from_json, window, to_timestamp, from_unixtime, desc
from pyspark.sql.types import StructType, StructField, StringType, DoubleType

KAFKA_SERVER = "localhost:9092"
TOPIC = "reddit-comments"
SNAPSHOT_PATH = "snapshots/top10"
WINDOW_SIZE = "10 minutes"

schema = StructType([
    StructField("id", StringType()),
    StructField("subreddit", StringType()),
    StructField("author", StringType()),
    StructField("created_utc", DoubleType()),
    StructField("body_len", DoubleType()),
    StructField("ts_ingest", StringType()),
])

spark = SparkSession.builder \
    .appName("top10-subreddits-stream") \
    .getOrCreate()

spark.sparkContext.setLogLevel("WARN")

raw = spark.readStream.format("kafka") \
    .option("kafka.bootstrap.servers", KAFKA_SERVER) \
    .option("subscribe", TOPIC) \
    .option("startingOffsets", "latest") \
    .load()

parsed = raw.selectExpr("CAST(value AS STRING) AS json_str") \
    .select(from_json(col("json_str"), schema).alias("data")) \
    .select(
        col("data.subreddit"),
        to_timestamp(from_unixtime(col("data.created_utc"))).alias("event_time")
    ) \
    .filter(col("subreddit").isNotNull() & col("event_time").isNotNull())

counts = parsed \
    .withWatermark("event_time", WINDOW_SIZE) \
    .groupBy(window(col("event_time"), WINDOW_SIZE, "30 seconds"), col("subreddit")) \
    .count()

def write_top10(df, _):
    if df.rdd.isEmpty():
        return
    latest_end = df.agg({"window.end": "max"}).collect()[0][0]
    latest = df.where(col("window.end") == latest_end)
    top10 = latest.orderBy(desc("count")).limit(10)

    top10.show(truncate=False)
    top10.coalesce(1).write.mode("overwrite").option("header", True).csv(SNAPSHOT_PATH)

query = counts.writeStream \
    .outputMode("update") \
    .trigger(processingTime="30 seconds") \
    .foreachBatch(write_top10) \
    .start()

query.awaitTermination()

from pyspark.sql import SparkSession
from pyspark.sql.functions import (
    from_json, col, window, avg, min, max, count,
    from_unixtime, to_timestamp, to_json, struct, date_format
)
from pyspark.sql.types import StructType, StructField, StringType, DoubleType, LongType

# ============================================================
# 1. Spark Session
# ============================================================
spark = SparkSession.builder \
    .appName("CryptoStreamingFull") \
    .getOrCreate()

spark.sparkContext.setLogLevel("WARN")

# ============================================================
# 2. Schema
# ============================================================
schema = StructType([
    StructField("trade_id", LongType(), True),
    StructField("symbol", StringType(), True),
    StructField("price", DoubleType(), True),
    StructField("timestamp", DoubleType(), True)
])

print("Connecting to Kafka and processing...")

# ============================================================
# 3. Read from Kafka
# ============================================================
df = spark.readStream \
    .format("kafka") \
    .option("kafka.bootstrap.servers", "kafka:9092") \
    .option("subscribe", "crypto-trades") \
    .option("startingOffsets", "earliest") \
    .load()

# ============================================================
# 4. Parse JSON (keep raw_value for DLQ)
# ============================================================
parsed_df = df.selectExpr("CAST(value AS STRING) AS raw_value") \
    .select(
        col("raw_value"),
        from_json(col("raw_value"), schema).alias("data")
    )

# ============================================================
# 5. Split valid vs invalid
# ============================================================
valid_df = parsed_df.filter(col("data.trade_id").isNotNull()) \
    .select(
        col("data.trade_id").alias("trade_id"),
        col("data.symbol").alias("symbol"),
        col("data.price").alias("price"),
        from_unixtime(col("data.timestamp")).alias("readable_time"),
        to_timestamp(from_unixtime(col("data.timestamp"))).alias("event_time")
    )

invalid_df = parsed_df.filter(col("data.trade_id").isNull()) \
    .select(col("raw_value").alias("value"))

# ============================================================
# 6. Write invalid records to DLQ
# ============================================================
def write_to_dlq(batch_df, batch_id):
    n = batch_df.count()
    if n > 0:
        batch_df.write \
            .format("kafka") \
            .option("kafka.bootstrap.servers", "kafka:9092") \
            .option("topic", "crypto-dlq") \
            .save()
        print(f"DLQ batch {batch_id}: wrote {n} invalid messages")

dlq_query = invalid_df.writeStream \
    .foreachBatch(write_to_dlq) \
    .option("checkpointLocation", "/tmp/checkpoints/dlq") \
    .start()

# ============================================================
# 7. Deduplicate (with event_time to avoid cross-run duplicates)
# ============================================================
dedup_df = valid_df \
    .withWatermark("event_time", "30 seconds") \
    .dropDuplicates(["symbol", "trade_id", "event_time"])

# ============================================================
# 8. Aggregations (1-minute tumbling window)
# ============================================================
aggregated_df = dedup_df \
    .groupBy(
        window(col("event_time"), "1 minute"),
        col("symbol")
    ) \
    .agg(
        count("trade_id").alias("trade_count"),
        avg("price").alias("avg_price"),
        min("price").alias("min_price"),
        max("price").alias("max_price")
    )

# ============================================================
# 9. Write aggregations to crypto-1m (append mode with watermark)
# ============================================================
def write_to_kafka(batch_df, batch_id):
    n = batch_df.count()
    if n > 0:
        output_df = batch_df.select(
            to_json(struct(
                col("window.start").alias("window_start"),
                col("window.end").alias("window_end"),
                col("symbol"),
                col("trade_count"),
                col("avg_price"),
                col("min_price"),
                col("max_price")
            )).alias("value")
        )
        output_df.write \
            .format("kafka") \
            .option("kafka.bootstrap.servers", "kafka:9092") \
            .option("topic", "crypto-1m") \
            .save()
        print(f"Agg batch {batch_id}: wrote {n} aggregated rows")

agg_kafka_query = aggregated_df.writeStream \
    .outputMode("append") \
    .foreachBatch(write_to_kafka) \
    .option("checkpointLocation", "/tmp/checkpoints/agg_kafka") \
    .start()

# ============================================================
# 10. Print aggregations to console (for debugging)
# ============================================================
agg_console_query = aggregated_df.writeStream \
    .outputMode("append") \
    .format("console") \
    .option("truncate", "false") \
    .option("checkpointLocation", "/tmp/checkpoints/agg_console") \
    .start()

# ============================================================
# 11. Write raw valid records to HDFS (Parquet, partitioned)
# ============================================================
hdfs_df = valid_df \
    .filter(col("event_time").isNotNull()) \
    .withColumn("dt", date_format(col("event_time"), "yyyy-MM-dd"))

hdfs_query = hdfs_df.writeStream \
    .format("parquet") \
    .option("path", "hdfs://namenode:9000/crypto/raw") \
    .option("checkpointLocation", "hdfs://namenode:9000/crypto/checkpoints/hdfs") \
    .partitionBy("dt", "symbol") \
    .outputMode("append") \
    .start()

# ============================================================
# 12. Wait for any streaming query
# ============================================================
spark.streams.awaitAnyTermination()
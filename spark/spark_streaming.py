from pyspark.sql import SparkSession
from pyspark.sql.functions import (
    from_json, col, window, avg, min, max, count,
    from_unixtime, to_timestamp
)
from pyspark.sql.types import StructType, StructField, StringType, DoubleType, LongType

# 1. Create a Spark session
spark = SparkSession.builder \
    .appName("CryptoStreamingAggregations") \
    .getOrCreate()

spark.sparkContext.setLogLevel("WARN")

# 2. Define schema for incoming trade messages
schema = StructType([
    StructField("trade_id", LongType(), True),
    StructField("symbol", StringType(), True),
    StructField("price", DoubleType(), True),
    StructField("timestamp", DoubleType(), True)
])

print("Connecting to Kafka and calculating 1-minute aggregations... ⏳")

# 3. Read streaming data from Kafka
df = spark.readStream \
    .format("kafka") \
    .option("kafka.bootstrap.servers", "kafka:9092") \
    .option("subscribe", "crypto-trades") \
    .option("startingOffsets", "earliest") \
    .load()

# 4. Parse JSON payload and convert timestamp columns
parsed_df = df.selectExpr("CAST(value AS STRING)") \
    .select(from_json(col("value"), schema).alias("data")) \
    .select(
        col("data.trade_id").alias("trade_id"),
        col("data.symbol").alias("symbol"),
        col("data.price").alias("price"),
        from_unixtime(col("data.timestamp")).alias("readable_time"),
        to_timestamp(from_unixtime(col("data.timestamp"))).alias("event_time")
    )

# 5. Compute 1-minute window aggregations with watermark
aggregated_df = parsed_df \
    .withWatermark("event_time", "30 seconds") \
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

# 6. Write aggregated stream to the console
query = aggregated_df.writeStream \
    .outputMode("complete") \
    .format("console") \
    .option("truncate", "false") \
    .start()

query.awaitTermination()
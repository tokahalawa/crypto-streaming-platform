from pyspark.sql import SparkSession
from pyspark.sql.functions import from_json, col
from pyspark.sql.types import StructType, StructField, StringType, DoubleType, LongType

# 1. Create a Spark session
spark = SparkSession.builder \
    .appName("CryptoStreamingApp") \
    .getOrCreate()

# 2. Reduce log verbosity to keep console output clean (optional)
spark.sparkContext.setLogLevel("WARN")

# 3. Define the schema of incoming data
schema = StructType([
    StructField("trade_id", LongType(), True),
    StructField("symbol", StringType(), True),
    StructField("price", DoubleType(), True),
    StructField("timestamp", DoubleType(), True)
])

print("Connecting to Kafka and reading stream... ⏳")

# 4. Read streaming data from Kafka
df = spark.readStream \
    .format("kafka") \
    .option("kafka.bootstrap.servers", "kafka:9092") \
    .option("subscribe", "crypto-trades") \
    .option("startingOffsets", "earliest") \
    .load()

# 5. Cast bytes to string, parse JSON, and flatten fields into columns
parsed_df = df.selectExpr("CAST(value AS STRING)") \
    .select(from_json(col("value"), schema).alias("data")) \
    .select("data.*")

# 6. Write stream output to the console sink
query = parsed_df.writeStream \
    .outputMode("append") \
    .format("console") \
    .start()

query.awaitTermination()
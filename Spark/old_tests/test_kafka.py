
from pyspark.sql import SparkSession
from pyspark.sql.functions import col

from data_processing import (
    read_from_kafka,
    parse_kafka_messages
)

from schemas import event_schema


# ==========================================
# 1. Create Spark Session
# ==========================================

spark = (
    SparkSession.builder
    .appName("Kafka Events Parsing Test")
    .config(
        "spark.jars.packages",
        "org.apache.spark:spark-sql-kafka-0-10_2.13:4.2.1"
    )
    .getOrCreate()
)

spark.sparkContext.setLogLevel("ERROR")


# ==========================================
# 2. Read Messages from Kafka
# ==========================================

kafka_df = read_from_kafka(spark)


# ==========================================
# 3. Parse JSON Messages
# ==========================================

events_df = parse_kafka_messages(
    kafka_df,
    event_schema
)


# ==========================================
# 4. Convert IDs to Integer
# ==========================================

events_df = (
    events_df
    .withColumn("team_id", col("team_id").cast("double").cast("int"))
    .withColumn("player_id", col("player_id").cast("double").cast("int"))
    .withColumn("assist_id", col("assist_id").cast("double").cast("int"))
)


# ==========================================
# 5. Display Events DataFrame
# ==========================================

query = (
    events_df.writeStream
    .format("console")
    .outputMode("append")
    .option("truncate", False)
    .option("checkpointLocation", "checkpoints/test_events_v3")
    .start()
)


# ==========================================
# 6. Keep Streaming Query Running
# ==========================================

query.awaitTermination()

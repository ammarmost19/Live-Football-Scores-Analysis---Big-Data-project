
from pyspark.sql import SparkSession
from pyspark.sql.functions import col

from data_processing import (
    read_from_kafka,
    parse_kafka_messages
)

from schemas import event_schema


# ==========================================
# Create Spark Session
# ==========================================

spark = (
    SparkSession.builder
    .appName("Kafka Events Test")
    .config(
        "spark.jars.packages",
        "org.apache.spark:spark-sql-kafka-0-10_2.13:4.2.1"
    )
    .getOrCreate()
)

spark.sparkContext.setLogLevel("ERROR")


# ==========================================
# Read Messages From Kafka
# ==========================================

kafka_df = read_from_kafka(spark)


# ==========================================
# Parse Event Messages
# ==========================================

events_df = parse_kafka_messages(
    kafka_df,
    event_schema
)


# ==========================================
# Keep Only Event Records
# ==========================================

events_df = events_df.filter(
    col("event_type").isNotNull()
)


# ==========================================
# Convert Numeric IDs
# ==========================================

events_df = (
    events_df
    .withColumn("team_id", col("team_id").cast("double").cast("int"))
    .withColumn("player_id", col("player_id").cast("double").cast("int"))
    .withColumn("assist_id", col("assist_id").cast("double").cast("int"))
)


# ==========================================
# Display Event Records
# ==========================================

query = (
    events_df.writeStream
    .format("console")
    .outputMode("append")
    .option("truncate", False)
    .option(
        "checkpointLocation",
        "checkpoints/test_events_v4"
    )
    .start()
)


query.awaitTermination()

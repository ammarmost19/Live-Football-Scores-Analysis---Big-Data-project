
from pyspark.sql import SparkSession
from pyspark.sql.functions import col

from data_processing import (
    read_from_kafka,
    parse_kafka_messages
)

from schemas import team_schema


# ==========================================
# Create Spark Session
# ==========================================

spark = (
    SparkSession.builder
    .appName("Kafka Teams Test")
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
# Parse Team Messages
# ==========================================

teams_df = parse_kafka_messages(
    kafka_df,
    team_schema
)


# ==========================================
# Keep Only Team Records
# ==========================================

teams_df = teams_df.filter(
    col("field").isNotNull()
)


# ==========================================
# Display Team Records
# ==========================================

query = (
    teams_df.writeStream
    .format("console")
    .outputMode("append")
    .option("truncate", False)
    .option(
        "checkpointLocation",
        "checkpoints/test_teams_v1"
    )
    .start()
)


query.awaitTermination()

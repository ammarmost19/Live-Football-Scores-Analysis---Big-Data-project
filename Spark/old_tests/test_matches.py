
from pyspark.sql import SparkSession
from pyspark.sql.functions import col

from data_processing import (
    read_from_kafka,
    parse_kafka_messages
)

from schemas import match_schema


# Create Spark Session
spark = (
    SparkSession.builder
    .appName("Kafka Matches Test")
    .config(
        "spark.jars.packages",
        "org.apache.spark:spark-sql-kafka-0-10_2.13:4.2.1"
    )
    .getOrCreate()
)

spark.sparkContext.setLogLevel("ERROR")


# Read messages from Kafka
kafka_df = read_from_kafka(spark)


# Parse messages using match schema
matches_df = parse_kafka_messages(
    kafka_df,
    match_schema
)


# Keep only match records
matches_df = matches_df.filter(
    col("home").isNotNull()
)


# Display match records in console
query = (
    matches_df.writeStream
    .format("console")
    .outputMode("append")
    .option("truncate", False)
    .option(
        "checkpointLocation",
        "checkpoints/test_matches_v4"
    )
    .start()
)


query.awaitTermination()

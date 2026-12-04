
from pyspark.sql import SparkSession

from data_processing import read_from_kafka


spark = (
    SparkSession.builder
    .appName("Raw Kafka Messages Test")
    .config(
        "spark.jars.packages",
        "org.apache.spark:spark-sql-kafka-0-10_2.13:4.2.1"
    )
    .getOrCreate()
)

spark.sparkContext.setLogLevel("ERROR")

kafka_df = read_from_kafka(spark)

raw_df = kafka_df.selectExpr(
    "CAST(value AS STRING) AS message",
    "topic",
    "partition",
    "offset"
)

query = (
    raw_df.writeStream
    .format("console")
    .outputMode("append")
    .option("truncate", False)
    .option("numRows", 10)
    .option("checkpointLocation", "checkpoints/test_raw_v1")
    .start()
)

query.awaitTermination()

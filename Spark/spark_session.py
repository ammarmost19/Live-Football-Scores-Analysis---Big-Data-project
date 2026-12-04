
from pyspark.sql import SparkSession

from config import (
    APP_NAME,
    SPARK_LOG_LEVEL
)


def create_spark_session():
    """
    Create and configure the Spark Session
    for the Live Football Scores Analysis project.
    """

    spark = (
        SparkSession.builder
        .appName(APP_NAME)
        .config(
            "spark.jars.packages",
            "org.apache.spark:spark-sql-kafka-0-10_2.13:4.2.1"
        )
        .getOrCreate()
    )

    # Set Spark logging level
    spark.sparkContext.setLogLevel(SPARK_LOG_LEVEL)

    return spark

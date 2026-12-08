
from pyspark.sql import SparkSession

from config import APP_NAME, SPARK_LOG_LEVEL


def create_spark_session():
    spark = (
        SparkSession.builder
        .appName(APP_NAME)

        # Hadoop native library path
        .config(
            "spark.driver.extraJavaOptions",
            "-Djava.library.path=C:/Hadoop/bin;C:/Spark/jars"
        )

        # SQL Server JDBC driver
        .config(
            "spark.jars",
            "file:///C:/Spark/jars/mssql-jdbc-13.6.0.jre11.jar"
        )

        # Kafka connector
        .config(
            "spark.jars.packages",
            "org.apache.spark:spark-sql-kafka-0-10_2.13:4.2.1"
        )

        .getOrCreate()
    )

    spark.sparkContext.setLogLevel(SPARK_LOG_LEVEL)

    return spark

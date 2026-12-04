
from spark_session import create_spark_session

from data_processing import (
    read_from_kafka,
    get_dataframes
)


# Create Spark Session
spark = create_spark_session()

# Read data from Kafka
kafka_df = read_from_kafka(spark)

# Prepare Matches, Teams, and Events DataFrames
matches_df, teams_df, events_df = get_dataframes(kafka_df)


# Matches Stream
matches_query = (
    matches_df.writeStream
    .format("console")
    .outputMode("append")
    .option("truncate", "false")
    .option(
        "checkpointLocation",
        "checkpoints/test_all_matches_v1"
    )
    .start()
)


# Teams Stream
teams_query = (
    teams_df.writeStream
    .format("console")
    .outputMode("append")
    .option("truncate", "false")
    .option(
        "checkpointLocation",
        "checkpoints/test_all_teams_v1"
    )
    .start()
)


# Events Stream
events_query = (
    events_df.writeStream
    .format("console")
    .outputMode("append")
    .option("truncate", "false")
    .option(
        "checkpointLocation",
        "checkpoints/test_all_events_v1"
    )
    .start()
)


print("All Three Streaming Queries Started Successfully")

# Keep the streaming application running
spark.streams.awaitAnyTermination()

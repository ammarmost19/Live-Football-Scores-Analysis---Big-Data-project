
from pyspark.sql.functions import (
    col,
    from_json,
    explode
)

from config import (
    KAFKA_BOOTSTRAP_SERVERS,
    KAFKA_TOPIC,
    KAFKA_STARTING_OFFSETS
)

from schemas import (
    match_schema,
    team_schema,
    event_schema
)


# ==========================================
# Read Data From Kafka
# ==========================================

def read_from_kafka(spark):
    """
    Read incoming messages from Kafka
    using Spark Structured Streaming.
    """

    kafka_df = (
        spark.readStream
        .format("kafka")
        .option("kafka.bootstrap.servers", KAFKA_BOOTSTRAP_SERVERS)
        .option("subscribe", KAFKA_TOPIC)
        .option("startingOffsets", KAFKA_STARTING_OFFSETS)
        .load()
    )

    return kafka_df


# ==========================================
# Parse Kafka JSON Messages
# ==========================================

def parse_kafka_messages(kafka_df, schema):
    """
    Convert Kafka JSON messages into a structured DataFrame
    using the provided schema.
    """

    # Convert Kafka binary value into a string
    json_df = kafka_df.select(
        col("value").cast("string").alias("message")
    )

    # Parse the JSON array using the provided schema
    parsed_df = json_df.select(
        explode(
            from_json(
                col("message"),
                f"array<{schema.simpleString()}>"
            )
        ).alias("record")
    )

    # Expand record fields into separate columns
    result_df = parsed_df.select("record.*")

    return result_df


# ==========================================
# Prepare All DataFrames
# ==========================================

def get_dataframes(kafka_df):
    """
    Parse Kafka messages into three separate DataFrames:
    Matches, Teams, and Events.
    """

    # Parse Match records
    matches_df = parse_kafka_messages(
        kafka_df,
        match_schema
    )

    matches_df = matches_df.filter(
        col("home").isNotNull()
    )

    # Parse Team records
    teams_df = parse_kafka_messages(
        kafka_df,
        team_schema
    )

    teams_df = teams_df.filter(
        col("field").isNotNull()
    )

    # Parse Event records
    events_df = parse_kafka_messages(
        kafka_df,
        event_schema
    )

    events_df = events_df.filter(
        col("event_type").isNotNull()
    )

    # Convert Event IDs into integers
    events_df = (
        events_df
        .withColumn(
            "team_id",
            col("team_id").cast("double").cast("int")
        )
        .withColumn(
            "player_id",
            col("player_id").cast("double").cast("int")
        )
        .withColumn(
            "assist_id",
            col("assist_id").cast("double").cast("int")
        )
    )

    return matches_df, teams_df, events_df

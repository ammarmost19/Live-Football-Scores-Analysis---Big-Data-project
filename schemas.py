
from pyspark.sql.types import (
    StructType,
    StructField,
    IntegerType,
    StringType
)


# Match Schema
match_schema = StructType([
    StructField("match_id", IntegerType(), True),
    StructField("season", StringType(), True),
    StructField("game_week", IntegerType(), True),
    StructField("kickoff", StringType(), True),
    StructField("home", StringType(), True),
    StructField("home_id", IntegerType(), True),
    StructField("home_score", IntegerType(), True),
    StructField("home_ht_score", IntegerType(), True),
    StructField("away", StringType(), True),
    StructField("away_id", IntegerType(), True),
    StructField("away_score", IntegerType(), True),
    StructField("away_ht_score", IntegerType(), True)
])


# Team Schema
team_schema = StructType([
    StructField("match_id", IntegerType(), True),
    StructField("team_id", IntegerType(), True),
    StructField("field", StringType(), True),
    StructField("type", StringType(), True),
    StructField("player_id", IntegerType(), True),
    StructField("player_name", StringType(), True),
    StructField("position", StringType(), True)
])


# Event Schema
event_schema = StructType([
    StructField("match_id", IntegerType(), True),
    StructField("half", IntegerType(), True),
    StructField("event_type", StringType(), True),
    StructField("event_desc", StringType(), True),
    StructField("team_id", StringType(), True),
    StructField("player_id", StringType(), True),
    StructField("player_name", StringType(), True),
    StructField("assist_id", StringType(), True),
    StructField("assist_name", StringType(), True),
    StructField("minute", StringType(), True),
    StructField("seconds", IntegerType(), True),
    StructField("event_id", StringType(), True)
])

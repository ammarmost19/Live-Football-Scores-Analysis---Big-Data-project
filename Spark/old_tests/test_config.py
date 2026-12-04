from config import *

print("Kafka:", KAFKA_BOOTSTRAP_SERVERS)
print("Topic:", KAFKA_TOPIC)
print("Starting Offsets:", KAFKA_STARTING_OFFSETS)

print("Spark App:", APP_NAME)
print("Log Level:", SPARK_LOG_LEVEL)

print("Matches Path:", MATCHES_PATH)
print("Teams Path:", TEAMS_PATH)
print("Events Path:", EVENTS_PATH)

print("Checkpoint:", CHECKPOINT_PATH)

print("Match Analysis:", MATCH_ANALYSIS_PATH)
print("League Analysis:", LEAGUE_ANALYSIS_PATH)
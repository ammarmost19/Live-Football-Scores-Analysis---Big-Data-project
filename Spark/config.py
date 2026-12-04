
# ==========================================
# Kafka Configuration
# ==========================================

# Kafka broker address
KAFKA_BOOTSTRAP_SERVERS = "localhost:9092"

# Topic that Spark will consume data from
KAFKA_TOPIC = "matches"

# Read available messages from the beginning
# This applies when Spark has no previous checkpoint
KAFKA_STARTING_OFFSETS = "earliest"


# ==========================================
# Spark Configuration
# ==========================================

# Spark application name
APP_NAME = "Live Football Scores Analysis"

# Reduce unnecessary Spark log messages
SPARK_LOG_LEVEL = "ERROR"


# ==========================================
# Storage Configuration
# ==========================================

# Main directory for storing incoming data
BASE_STORAGE_PATH = "Source data"

# Separate paths for each data type
MATCHES_PATH = f"{BASE_STORAGE_PATH}/matches"
TEAMS_PATH = f"{BASE_STORAGE_PATH}/teams"
EVENTS_PATH = f"{BASE_STORAGE_PATH}/events"


# ==========================================
# Checkpoint Configuration
# ==========================================

# Store Spark Structured Streaming progress
CHECKPOINT_PATH = "checkpoints/kafka_checkpoint"


# ==========================================
# Output Configuration
# ==========================================

# Main directory for analysis results
OUTPUT_PATH = "outputs"

# Results for individual matches
MATCH_ANALYSIS_PATH = f"{OUTPUT_PATH}/match_analysis"

# Cumulative league statistics
LEAGUE_ANALYSIS_PATH = f"{OUTPUT_PATH}/league_analysis"


from sql_database import (
    save_raw_data,
    save_analysis_results
)

from pathlib import Path

from pyspark.sql.functions import col, count

from spark_session import create_spark_session

from data_processing import (
    read_from_kafka,
    get_dataframes
)

from data_cleaning import (
    clean_matches,
    clean_events
)

from match_analysis import analyze_matches


# =========================================
# Persistent Storage Paths
# =========================================

STATE_PATH = Path("state/match_analysis_v1")

MATCHES_PATH = STATE_PATH / "matches"
EVENTS_PATH = STATE_PATH / "events"
TEAMS_PATH = STATE_PATH / "teams"


# =========================================
# Process Each Micro-Batch
# =========================================

def process_batch(batch_df, batch_id):

    spark = batch_df.sparkSession

    print(f"\n========== Batch {batch_id} ==========\n")

    # =====================================
    # 1. Parse Kafka Messages
    # =====================================

    matches_df, teams_df, events_df = get_dataframes(batch_df)

    # =====================================
    # 2. Apply Data Cleaning
    # =====================================

    matches_df = clean_matches(matches_df)
    events_df = clean_events(events_df)

    # =====================================
    # 3. Save New Matches
    # =====================================

    if matches_df.count() > 0:

        matches_df.write \
            .mode("append") \
            .parquet(str(MATCHES_PATH.resolve()))

    # =====================================
    # 4. Save New Events
    # =====================================

    if events_df.count() > 0:

        events_df.write \
            .mode("append") \
            .parquet(str(EVENTS_PATH.resolve()))

    # =====================================
    # 5. Save Teams
    # =====================================

    if teams_df.count() > 0:

        teams_df.write \
            .mode("append") \
            .parquet(str(TEAMS_PATH.resolve()))

    # =====================================
    # Save Raw Data to SQL Server
    # =====================================

    save_raw_data(
        spark,
        matches_df,
        teams_df,
        events_df
    )

    # =====================================
    # 6. Check Stored Data
    # =====================================

    if (
        not MATCHES_PATH.exists()
        or not EVENTS_PATH.exists()
        or not TEAMS_PATH.exists()
    ):

        print("Waiting for Matches, Events and Teams data...")
        return

    # =====================================
    # 7. Read All Stored Data
    # =====================================

    all_matches_df = spark.read.parquet(
        str(MATCHES_PATH.resolve())
    )

    all_events_df = spark.read.parquet(
        str(EVENTS_PATH.resolve())
    )

    all_teams_df = spark.read.parquet(
        str(TEAMS_PATH.resolve())
    )

    # =====================================
    # 8. Remove Duplicate Records
    # =====================================

    all_matches_df = all_matches_df.dropDuplicates(
        ["match_id"]
    )

    dedup_columns = [
        "match_id",
        "half",
        "event_type",
        "event_desc",
        "team_id",
        "player_id",
        "player_name",
        "assist_id",
        "assist_name",
        "minute",
        "seconds"
    ]

    all_events_df = all_events_df.dropDuplicates(
        dedup_columns
    )

    all_teams_df = all_teams_df.dropDuplicates(
        ["team_id"]
    )

    # =====================================
    # 9. Display Event Types
    # =====================================

    print("\n========== EVENT TYPES ANALYSIS ==========")

    all_events_df.groupBy("event_type") \
        .agg(count("*").alias("total")) \
        .orderBy("event_type") \
        .show(100, truncate=False)

    # =====================================
    # 10. Run Cumulative Analysis
    # =====================================

    (
        match_analysis_df,
        top_scorers_df,
        top_assists_df,
        team_stats_df,
        team_results_df,
        top_yellow_cards_df,
        most_red_cards_df,
        team_cards_df,
        home_away_cards_df,
        team_home_away_goals_df
    ) = analyze_matches(
        all_matches_df,
        all_events_df,
        all_teams_df
    )

    # =====================================
    # Save Analysis Results to SQL Server
    # =====================================

    save_analysis_results(
        spark,
        match_analysis_df,
        top_scorers_df,
        top_assists_df,
        team_stats_df,
        team_results_df,
        top_yellow_cards_df,
        most_red_cards_df,
        team_cards_df,
        home_away_cards_df,
        team_home_away_goals_df
    )

    # =====================================
    # 11. Display Cumulative Data Counts
    # =====================================

    print("\n========== CUMULATIVE DATA COUNTS ==========")

    print("Stored Matches:", all_matches_df.count())
    print("Stored Events:", all_events_df.count())
    print("Stored Teams:", all_teams_df.count())

    # =====================================
    # 12. Display Match Analysis
    # =====================================

    print("\n========== CUMULATIVE MATCH ANALYSIS ==========")

    match_analysis_df.orderBy(
        "season",
        "match_id"
    ).show(
        20,
        truncate=False
    )

    # =====================================
    # 13. Display Top Scorers
    # =====================================

    print("\n========== TOP SCORERS ==========")

    top_scorers_df.select(
        "season",
        "player_name",
        "total_goals"
    ).show(20, truncate=False)

    # =====================================
    # 14. Display Top Assists
    # =====================================

    print("\n========== TOP ASSISTS ==========")

    top_assists_df.select(
        "season",
        "assist_name",
        "total_assists"
    ).show(20, truncate=False)

    # =====================================
    # 15. Display Top Scoring Teams
    # =====================================

    print("\n========== TOP SCORING TEAMS ==========")

    team_stats_df.orderBy(
        "season",
        col("goals_scored").desc()
    ).select(
        "season",
        "team_name",
        "goals_scored"
    ).show(20, truncate=False)

    # =====================================
    # 16. Display Most Conceded Teams
    # =====================================

    print("\n========== MOST CONCEDED TEAMS ==========")

    team_stats_df.orderBy(
        "season",
        col("goals_conceded").desc()
    ).select(
        "season",
        "team_name",
        "goals_conceded"
    ).show(20, truncate=False)

    # =====================================
    # 17. Display Team Win / Draw / Loss
    # =====================================

    print("\n========== TEAM WIN / DRAW / LOSS ==========")

    team_results_df.select(
        "season",
        "team_name",
        "matches_played",
        "points",
        "wins",
        "draws",
        "losses",
        "goals_scored",
        "goals_conceded",
        "goal_difference"
    ).show(20, truncate=False)

    # =====================================
    # 18. Display Most Yellow Cards Players
    # =====================================

    print("\n========== MOST YELLOW CARDS PLAYERS ==========")

    top_yellow_cards_df.select(
        "season",
        "player_name",
        "total_yellow_cards"
    ).show(20, truncate=False)

    # =====================================
    # 19. Display Most Red Cards Players
    # =====================================

    print("\n========== MOST RED CARDS PLAYERS ==========")

    most_red_cards_df.select(
        "season",
        "player_name",
        "total_red_cards"
    ).show(20, truncate=False)

    # =====================================
    # 20. Display Teams By Cards
    # =====================================

    print("\n========== TEAMS BY CARDS ==========")

    team_cards_df.select(
        "season",
        "team_name",
        "total_yellow_cards",
        "total_red_cards",
        "total_cards"
    ).show(20, truncate=False)

    # =====================================
    # 21. Display Home vs Away Cards
    # =====================================

    print("\n========== HOME VS AWAY CARDS ==========")

    home_away_cards_df.select(
        "season",
        "team_name",
        "home_yellow_cards",
        "away_yellow_cards",
        "home_red_cards",
        "away_red_cards"
    ).show(20, truncate=False)

    # =====================================
    # 22. Display Team Home vs Away Goals
    # =====================================

    print("\n========== TEAM HOME VS AWAY GOALS ==========")

    team_home_away_goals_df.select(
        "season",
        "team_name",
        "home_goals",
        "away_goals"
    ).show(20, truncate=False)


# =========================================
# Main Streaming Function
# =========================================


def run_spark_streaming(stop_event):

    print("Starting Spark Streaming...")

    spark = create_spark_session()
    query = None

    try:

        kafka_df = read_from_kafka(spark)

        checkpoint_path = (
            Path(__file__).resolve().parent
            / "checkpoints"
            / "match_analysis_stream_v1"
        )

        query = (
            kafka_df.writeStream
            .foreachBatch(process_batch)
            .option(
                "checkpointLocation",
                str(checkpoint_path)
            )
            .start()
        )

        print("Spark Streaming started successfully.")

        # Wait until main.py requests shutdown
        while query.isActive and not stop_event.is_set():

            query.awaitTermination(1)

        print("Stopping Spark Streaming...")

    finally:

        if query is not None and query.isActive:
            query.stop()

        spark.stop()

        print("Spark Streaming stopped.")



# =========================================
# Entry Point
# =========================================

if __name__ == "__main__":
    import threading
    run_spark_streaming(threading.Event())
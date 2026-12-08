
from pyspark.sql.functions import lit, col

# =========================================
# SQL Server Connection
# =========================================

JDBC_URL = (
    "jdbc:sqlserver://MOSTAFA:1433;"
    "databaseName=FootballAnalysis;"
    "encrypt=true;"
    "trustServerCertificate=true;"
    "integratedSecurity=true"
)

JDBC_PROPERTIES = {
    "driver": "com.microsoft.sqlserver.jdbc.SQLServerDriver"
}


# =========================================
# SQL Execution
# =========================================

def execute_sql(spark, sql):
    connection = spark._jvm.java.sql.DriverManager.getConnection(
        JDBC_URL
    )

    try:
        statement = connection.createStatement()
        statement.executeUpdate(sql)
        statement.close()
    finally:
        connection.close()


# =========================================
# Write DataFrame to SQL Stage Table
# =========================================

def write_stage(df, table_name):
    (
        df.write
        .format("jdbc")
        .option("url", JDBC_URL)
        .option("dbtable", f"dbo.{table_name}")
        .options(**JDBC_PROPERTIES)
        .mode("overwrite")
        .save()
    )

## Table Stage

def save_analysis_table(spark, df, table_name, columns, keys):

    if df.limit(1).count() == 0:
        print(f"No data to save for {table_name}")
        return

    df = df.select(*columns)

    # Remove rows with NULL merge keys
    for key in keys:
        df = df.filter(col(key).isNotNull())

    df = df.dropDuplicates(keys)

    stage_table = f"{table_name}_Stage"

    # Write temporary data
    write_stage(df, stage_table)

    # Create final table if it does not exist
    execute_sql(spark, f"""
        IF OBJECT_ID('dbo.{table_name}', 'U') IS NULL
        BEGIN
            SELECT TOP (0) *
            INTO dbo.{table_name}
            FROM dbo.{stage_table};
        END
    """)

    # Build MERGE conditions
    match_condition = " AND ".join(
        [f"target.[{key}] = source.[{key}]" for key in keys]
    )

    update_columns = [c for c in columns if c not in keys]

    update_sql = ""

    if update_columns:
        update_set = ", ".join(
            [f"target.[{c}] = source.[{c}]" for c in update_columns]
        )

        difference_check = ", ".join(
            [f"target.[{c}]" for c in update_columns]
        )

        source_check = ", ".join(
            [f"source.[{c}]" for c in update_columns]
        )

        update_sql = f"""
            WHEN MATCHED AND EXISTS (
                SELECT {difference_check}
                EXCEPT
                SELECT {source_check}
            )
            THEN UPDATE SET {update_set}
        """

    insert_columns = ", ".join([f"[{c}]" for c in columns])
    source_columns = ", ".join([f"source.[{c}]" for c in columns])

    merge_sql = f"""
        MERGE dbo.{table_name} AS target
        USING dbo.{stage_table} AS source
        ON {match_condition}

        {update_sql}

        WHEN NOT MATCHED THEN
            INSERT ({insert_columns})
            VALUES ({source_columns});
    """

    execute_sql(spark, merge_sql)

    print(f"{table_name} saved successfully.")


def save_analysis_results(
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
):

    print("Saving analysis results to SQL Server...")

    save_analysis_table(
        spark, match_analysis_df,
        "MatchAnalysis",
        [
            "match_id", "season",
            "first_half_goals", "second_half_goals",
            "first_15_minutes_goals", "last_15_minutes_goals",
            "home_goals", "away_goals"
        ],
        ["match_id"]
    )

    save_analysis_table(
        spark, top_scorers_df,
        "TopScorers",
        ["season", "player_id", "player_name", "total_goals"],
        ["season", "player_id"]
    )

    save_analysis_table(
        spark, top_assists_df,
        "TopAssists",
        ["season", "assist_id", "assist_name", "total_assists"],
        ["season", "assist_id"]
    )

    save_analysis_table(
        spark, team_stats_df,
        "TeamGoalStatistics",
        [
            "season", "team_id", "team_name",
            "goals_scored", "goals_conceded"
        ],
        ["season", "team_id"]
    )

    save_analysis_table(
        spark, team_results_df,
        "TeamResults",
        [
            "season", "team_id", "team_name",
            "wins", "draws", "losses", "matches_played",
            "goals_scored", "goals_conceded",
            "goal_difference", "points"
        ],
        ["season", "team_id"]
    )

    save_analysis_table(
        spark, top_yellow_cards_df,
        "TopYellowCards",
        [
            "season", "player_id",
            "player_name", "total_yellow_cards"
        ],
        ["season", "player_id"]
    )

    save_analysis_table(
        spark, most_red_cards_df,
        "MostRedCards",
        [
            "season", "player_id",
            "player_name", "total_red_cards"
        ],
        ["season", "player_id"]
    )

    save_analysis_table(
        spark, team_cards_df,
        "TeamCards",
        [
            "season", "team_id", "team_name",
            "total_yellow_cards", "total_red_cards",
            "total_cards"
        ],
        ["season", "team_id"]
    )

    save_analysis_table(
        spark, home_away_cards_df,
        "HomeAwayCards",
        [
            "season", "team_id", "team_name",
            "home_yellow_cards", "away_yellow_cards",
            "home_red_cards", "away_red_cards"
        ],
        ["season", "team_id"]
    )

    save_analysis_table(
        spark, team_home_away_goals_df,
        "TeamHomeAwayGoals",
        [
            "season", "team_id", "team_name",
            "home_goals", "away_goals"
        ],
        ["season", "team_id"]
    )

    print("All analysis results saved successfully.")

# =========================================
# Save Matches
# =========================================

def save_matches(spark, df):

    # Add SQL columns not available in the incoming schema
    df = (
        df
        .withColumn("ground_id", lit(None).cast("int"))
        .withColumn("ground_name", lit(None).cast("string"))
        .withColumn("ground_city", lit(None).cast("string"))
        .withColumn("referee_id", lit(None).cast("int"))
        .withColumn("referee_name", lit(None).cast("string"))
        .withColumn(
            "behind_closed_doors",
            lit(None).cast("boolean")
        )
    )

    columns = [
        "match_id",
        "season",
        "game_week",
        "kickoff",
        "home",
        "home_id",
        "home_score",
        "home_ht_score",
        "away",
        "away_id",
        "away_score",
        "away_ht_score",
        "ground_id",
        "ground_name",
        "ground_city",
        "referee_id",
        "referee_name",
        "behind_closed_doors"
    ]

    df = (
        df
        .select(*columns)
        .filter(col("match_id").isNotNull())
        .dropDuplicates(["match_id"])
    )

    write_stage(df, "Matches_Stage")

    execute_sql(spark, """
        MERGE dbo.Matches AS target
        USING dbo.Matches_Stage AS source
        ON target.match_id = source.match_id

        WHEN MATCHED THEN UPDATE SET
            target.season = source.season,
            target.game_week = source.game_week,
            target.kickoff = source.kickoff,
            target.home = source.home,
            target.home_id = source.home_id,
            target.home_score = source.home_score,
            target.home_ht_score = source.home_ht_score,
            target.away = source.away,
            target.away_id = source.away_id,
            target.away_score = source.away_score,
            target.away_ht_score = source.away_ht_score

        WHEN NOT MATCHED THEN INSERT (
            match_id,
            season,
            game_week,
            kickoff,
            home,
            home_id,
            home_score,
            home_ht_score,
            away,
            away_id,
            away_score,
            away_ht_score,
            ground_id,
            ground_name,
            ground_city,
            referee_id,
            referee_name,
            behind_closed_doors
        )
        VALUES (
            source.match_id,
            source.season,
            source.game_week,
            source.kickoff,
            source.home,
            source.home_id,
            source.home_score,
            source.home_ht_score,
            source.away,
            source.away_id,
            source.away_score,
            source.away_ht_score,
            source.ground_id,
            source.ground_name,
            source.ground_city,
            source.referee_id,
            source.referee_name,
            source.behind_closed_doors
        );
    """)

    print("Matches saved successfully.")


# =========================================
# Save Teams
# =========================================

def save_teams(spark, df):

    columns = [
        "match_id",
        "team_id",
        "field",
        "type",
        "player_id",
        "player_name",
        "position"
    ]

    df = (
        df
        .select(*columns)
        .filter(
            col("match_id").isNotNull()
            & col("team_id").isNotNull()
        )
        .dropDuplicates(columns)
    )

    write_stage(df, "Teams_Stage")

    execute_sql(spark, """
        MERGE dbo.Teams AS target
        USING dbo.Teams_Stage AS source

        ON target.match_id = source.match_id
        AND target.team_id = source.team_id
        AND (
            target.field = source.field
            OR (target.field IS NULL AND source.field IS NULL)
        )
        AND (
            target.type = source.type
            OR (target.type IS NULL AND source.type IS NULL)
        )
        AND (
            target.player_id = source.player_id
            OR (target.player_id IS NULL AND source.player_id IS NULL)
        )
        AND (
            target.position = source.position
            OR (target.position IS NULL AND source.position IS NULL)
        )
        AND (
            target.player_name = source.player_name
            OR (target.player_name IS NULL AND source.player_name IS NULL)
        )

        WHEN NOT MATCHED THEN INSERT (
            match_id,
            team_id,
            field,
            type,
            player_id,
            player_name,
            position
        )
        VALUES (
            source.match_id,
            source.team_id,
            source.field,
            source.type,
            source.player_id,
            source.player_name,
            source.position
        );
    """)

    print("Teams saved successfully.")


# =========================================
# Save Events
# =========================================

def save_events(spark, df):

    columns = [
        "event_id",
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

    df = (
        df
        .select(*columns)
        .filter(
            col("event_id").isNotNull()
            & (col("event_id") != "Unknown")
            & col("match_id").isNotNull()
        )
        .dropDuplicates(["event_id"])
    )

    write_stage(df, "Events_Stage")

    execute_sql(spark, """
        MERGE dbo.Events AS target
        USING dbo.Events_Stage AS source
        ON target.event_id = source.event_id

        WHEN NOT MATCHED THEN INSERT (
            event_id,
            match_id,
            half,
            event_type,
            event_desc,
            team_id,
            player_id,
            player_name,
            assist_id,
            assist_name,
            minute,
            seconds
        )
        VALUES (
            source.event_id,
            source.match_id,
            source.half,
            source.event_type,
            source.event_desc,
            source.team_id,
            source.player_id,
            source.player_name,
            source.assist_id,
            source.assist_name,
            source.minute,
            source.seconds
        );
    """)

    print("Events saved successfully.")


# =========================================
# Save All Raw Data
# =========================================

def save_raw_data(spark, matches_df, teams_df, events_df):

    print("Starting SQL Server data insertion...")

    # Parent table first because of Foreign Keys
    if matches_df.limit(1).count() > 0:
        save_matches(spark, matches_df)

    # Child tables after Matches
    if teams_df.limit(1).count() > 0:
        save_teams(spark, teams_df)

    if events_df.limit(1).count() > 0:
        save_events(spark, events_df)

    print("Raw data processing to SQL Server completed.")

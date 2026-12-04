from pyspark.sql.functions import (
    col,
    when,
    sum as spark_sum,
    count as spark_count,
    desc
)


# =========================================
# Helper: Get Season-Scoped Team Names
# =========================================

def get_team_names(matches_df):

    home_teams_df = matches_df.select(
        col("season"),
        col("home_id").alias("team_id"),
        col("home").alias("team_name")
    )

    away_teams_df = matches_df.select(
        col("season"),
        col("away_id").alias("team_id"),
        col("away").alias("team_name")
    )

    return home_teams_df.unionByName(
        away_teams_df
    ).dropDuplicates(
        ["season", "team_id"]
    )


# =========================================
# 1. Extract Goal Events
# =========================================

def get_goal_events(events_df):

    return events_df.filter(
        col("event_type").isin(
            "Goal",
            "Penalty Scored",
            "Own-Goal"
        )
    )


# =========================================
# 2. Calculate Match Goals
# =========================================

def calculate_match_goals(matches_df, goal_events_df):

    goal_events_df = goal_events_df.withColumn(
        "seconds",
        col("seconds").cast("int")
    )

    match_events_df = goal_events_df.join(
        matches_df.select(
            "match_id",
            "season",
            "home_id",
            "away_id"
        ).dropDuplicates(["match_id", "season"]),
        on="match_id",
        how="inner"
    )

    # Own-Goal is credited to the opponent
    match_events_df = match_events_df.withColumn(
        "scoring_team_id",
        when(
            col("event_type") == "Own-Goal",
            when(
                col("team_id") == col("home_id"),
                col("away_id")
            ).when(
                col("team_id") == col("away_id"),
                col("home_id")
            )
        ).otherwise(col("team_id"))
    )

    # Calculate match goals by season
    match_goals_df = match_events_df.groupBy(
        "match_id",
        "season"
    ).agg(

        spark_sum(
            when(col("half") == 1, 1).otherwise(0)
        ).alias("first_half_goals"),

        spark_sum(
            when(col("half") == 2, 1).otherwise(0)
        ).alias("second_half_goals"),

        spark_sum(
            when(col("seconds") <= 900, 1).otherwise(0)
        ).alias("first_15_minutes_goals"),

        spark_sum(
            when(col("seconds") >= 4500, 1).otherwise(0)
        ).alias("last_15_minutes_goals"),

        spark_sum(
            when(
                col("scoring_team_id") == col("home_id"),
                1
            ).otherwise(0)
        ).alias("home_goals"),

        spark_sum(
            when(
                col("scoring_team_id") == col("away_id"),
                1
            ).otherwise(0)
        ).alias("away_goals")
    )

    # Include matches without goals
    all_matches_df = matches_df.select(
        "match_id",
        "season"
    ).dropDuplicates(
        ["match_id", "season"]
    )

    match_analysis_df = all_matches_df.join(
        match_goals_df,
        on=["match_id", "season"],
        how="left"
    )

    return match_analysis_df.fillna(
        0,
        subset=[
            "first_half_goals",
            "second_half_goals",
            "first_15_minutes_goals",
            "last_15_minutes_goals",
            "home_goals",
            "away_goals"
        ]
    )


# =========================================
# 3. Calculate Top Scorers
# =========================================

def calculate_top_scorers(events_df, matches_df):

    scorer_events_df = events_df.filter(
        col("event_type").isin(
            "Goal",
            "Penalty Scored"
        )
        & col("player_id").isNotNull()
        & col("player_name").isNotNull()
    )

    # Add season information
    scorer_events_df = scorer_events_df.join(
        matches_df.select(
            "match_id",
            "season"
        ).dropDuplicates(["match_id", "season"]),
        on="match_id",
        how="inner"
    )

    top_scorers_df = scorer_events_df.groupBy(
        "season",
        "player_id",
        "player_name"
    ).agg(
        spark_count("*").alias("total_goals")
    ).orderBy(
        "season",
        desc("total_goals"),
        "player_name"
    )

    return top_scorers_df


# =========================================
# 4. Calculate Top Assists
# =========================================

def calculate_top_assists(events_df, matches_df):

    assists_df = events_df.filter(
        (col("event_type") == "Goal") &
        col("assist_id").isNotNull() &
        (col("assist_id") != -1) &
        col("assist_name").isNotNull() &
        (col("assist_name") != "No Assist")
    )

    # Add season information
    assists_df = assists_df.join(
        matches_df.select(
            "match_id",
            "season"
        ).dropDuplicates(["match_id", "season"]),
        on="match_id",
        how="inner"
    )

    top_assists_df = assists_df.groupBy(
        "season",
        "assist_id",
        "assist_name"
    ).agg(
        spark_count("*").alias("total_assists")
    ).orderBy(
        "season",
        desc("total_assists"),
        "assist_name"
    )

    return top_assists_df


# =========================================
# 5. Calculate Team Goal Statistics
# =========================================

def calculate_team_goal_statistics(matches_df, events_df, teams_df):

    goal_events_df = get_goal_events(events_df)

    # Join goal events with match information
    match_events_df = goal_events_df.join(
        matches_df.select(
            "match_id",
            "season",
            "home_id",
            "away_id"
        ).dropDuplicates(["match_id", "season"]),
        on="match_id",
        how="inner"
    )

    # Identify the actual scoring team
    match_events_df = match_events_df.withColumn(
        "scoring_team_id",
        when(
            col("event_type") == "Own-Goal",
            when(
                col("team_id") == col("home_id"),
                col("away_id")
            ).when(
                col("team_id") == col("away_id"),
                col("home_id")
            )
        ).otherwise(col("team_id"))
    )

    # Identify the team that conceded the goal
    match_events_df = match_events_df.withColumn(
        "conceding_team_id",
        when(
            col("scoring_team_id") == col("home_id"),
            col("away_id")
        ).when(
            col("scoring_team_id") == col("away_id"),
            col("home_id")
        )
    )

    # Calculate goals scored
    goals_scored_df = match_events_df.groupBy(
        "season",
        col("scoring_team_id").alias("team_id")
    ).agg(
        spark_count("*").alias("goals_scored")
    )

    # Calculate goals conceded
    goals_conceded_df = match_events_df.groupBy(
        "season",
        col("conceding_team_id").alias("team_id")
    ).agg(
        spark_count("*").alias("goals_conceded")
    )

    # Build season-scoped team ID and name mapping
    team_names_df = get_team_names(matches_df)

    # Join team names with statistics
    team_stats_df = team_names_df.join(
        goals_scored_df,
        on=["season", "team_id"],
        how="left"
    ).join(
        goals_conceded_df,
        on=["season", "team_id"],
        how="left"
    )

    # Replace null statistics with zero
    team_stats_df = team_stats_df.fillna(
        0,
        subset=[
            "goals_scored",
            "goals_conceded"
        ]
    )

    return team_stats_df.orderBy(
        "season",
        desc("goals_scored")
    )


# =========================================
# 6. Calculate Team Results
# =========================================

def calculate_team_results(matches_df, match_analysis_df):

    # Join match results with team information
    results_df = match_analysis_df.join(
        matches_df.select(
            "match_id",
            "home",
            "home_id",
            "away",
            "away_id"
        ),
        on="match_id",
        how="inner"
    )

    # Home team results
    home_results_df = results_df.select(
        col("season"),
        col("home_id").alias("team_id"),
        col("home").alias("team_name"),

        col("home_goals").alias("goals_scored"),
        col("away_goals").alias("goals_conceded"),

        when(col("home_goals") > col("away_goals"), 1)
        .otherwise(0).alias("wins"),

        when(col("home_goals") == col("away_goals"), 1)
        .otherwise(0).alias("draws"),

        when(col("home_goals") < col("away_goals"), 1)
        .otherwise(0).alias("losses")
    )

    # Away team results
    away_results_df = results_df.select(
        col("season"),
        col("away_id").alias("team_id"),
        col("away").alias("team_name"),

        col("away_goals").alias("goals_scored"),
        col("home_goals").alias("goals_conceded"),

        when(col("away_goals") > col("home_goals"), 1)
        .otherwise(0).alias("wins"),

        when(col("away_goals") == col("home_goals"), 1)
        .otherwise(0).alias("draws"),

        when(col("away_goals") < col("home_goals"), 1)
        .otherwise(0).alias("losses")
    )

    # Combine home and away results
    all_results_df = home_results_df.unionByName(
        away_results_df
    )

    # Aggregate results by season and team
    team_results_df = all_results_df.groupBy(
        "season",
        "team_id",
        "team_name"
    ).agg(
        spark_sum("wins").alias("wins"),
        spark_sum("draws").alias("draws"),
        spark_sum("losses").alias("losses"),
        spark_count("*").alias("matches_played"),
        spark_sum("goals_scored").alias("goals_scored"),
        spark_sum("goals_conceded").alias("goals_conceded")
    )

    # Calculate goal difference
    team_results_df = team_results_df.withColumn(
        "goal_difference",
        col("goals_scored") - col("goals_conceded")
    )

    # Calculate points
    team_results_df = team_results_df.withColumn(
        "points",
        (col("wins") * 3) + col("draws")
    )

    # Sort by season and league ranking
    return team_results_df.orderBy(
        "season",
        desc("points"),
        desc("goal_difference"),
        desc("goals_scored")
    )


# =========================================
# 7. Calculate Most Yellow Cards Players
# =========================================

def calculate_yellow_cards_players(events_df, matches_df):

    yellow_cards_df = events_df.filter(
        (col("event_type") == "Booking") &
        (col("event_desc") == "Yellow Card") &
        col("player_id").isNotNull() &
        col("player_name").isNotNull()
    )

    # Add season information
    yellow_cards_df = yellow_cards_df.join(
        matches_df.select(
            "match_id",
            "season"
        ).dropDuplicates(["match_id", "season"]),
        on="match_id",
        how="inner"
    )

    top_yellow_cards_df = yellow_cards_df.groupBy(
        "season",
        "player_id",
        "player_name"
    ).agg(
        spark_count("*").alias("total_yellow_cards")
    ).orderBy(
        "season",
        desc("total_yellow_cards"),
        "player_name"
    )

    return top_yellow_cards_df


# =========================================
# 8. Calculate Most Red Cards Players
# =========================================

def calculate_most_red_cards(events_df, matches_df):

    red_cards_df = events_df.filter(
        (col("event_type") == "Booking") &
        (col("event_desc") == "Red Card") &
        col("player_id").isNotNull() &
        col("player_name").isNotNull()
    )

    # Add season information
    red_cards_df = red_cards_df.join(
        matches_df.select(
            "match_id",
            "season"
        ).dropDuplicates(["match_id", "season"]),
        on="match_id",
        how="inner"
    )

    most_red_cards_df = red_cards_df.groupBy(
        "season",
        "player_id",
        "player_name"
    ).agg(
        spark_count("*").alias("total_red_cards")
    ).orderBy(
        "season",
        desc("total_red_cards"),
        "player_name"
    )

    return most_red_cards_df


# =========================================
# 9. Calculate Team Cards Statistics
# =========================================

def calculate_team_cards(events_df, matches_df):

    # Extract yellow and red card events
    cards_df = events_df.filter(
        (col("event_type") == "Booking") &
        col("event_desc").isin(
            "Yellow Card",
            "Red Card"
        ) &
        col("team_id").isNotNull()
    )

    # Add season information
    cards_df = cards_df.join(
        matches_df.select(
            "match_id",
            "season"
        ).dropDuplicates(["match_id", "season"]),
        on="match_id",
        how="inner"
    )

    # Count cards for each team and season
    team_cards_df = cards_df.groupBy(
        "season",
        "team_id"
    ).agg(
        spark_sum(
            when(col("event_desc") == "Yellow Card", 1).otherwise(0)
        ).alias("total_yellow_cards"),

        spark_sum(
            when(col("event_desc") == "Red Card", 1).otherwise(0)
        ).alias("total_red_cards")
    )

    # Build season-scoped team names
    team_names_df = get_team_names(matches_df)

    # Join team names with card statistics
    team_cards_df = team_names_df.join(
        team_cards_df,
        on=["season", "team_id"],
        how="left"
    ).fillna(
        0,
        subset=[
            "total_yellow_cards",
            "total_red_cards"
        ]
    )

    # Calculate total cards
    team_cards_df = team_cards_df.withColumn(
        "total_cards",
        col("total_yellow_cards") + col("total_red_cards")
    )

    return team_cards_df.orderBy(
        "season",
        desc("total_cards")
    )


# =========================================
# 10. Calculate Home and Away Cards
# =========================================

def calculate_home_away_cards(events_df, matches_df):

    # Select yellow and red card events
    cards_df = events_df.filter(
        (col("event_type") == "Booking") &
        col("event_desc").isin(
            "Yellow Card",
            "Red Card"
        ) &
        col("team_id").isNotNull()
    )

    # Join cards with matches to identify home and away teams
    cards_df = cards_df.join(
        matches_df.select(
            "match_id",
            "season",
            "home_id",
            "away_id"
        ).dropDuplicates(["match_id", "season"]),
        on="match_id",
        how="inner"
    )

    # Determine whether the card belongs to the home or away team
    cards_df = cards_df.withColumn(
        "match_location",
        when(col("team_id") == col("home_id"), "Home")
        .when(col("team_id") == col("away_id"), "Away")
    ).filter(
        col("match_location").isNotNull()
    )

    # Aggregate cards by season, team and match location
    home_away_cards_df = cards_df.groupBy(
        "season",
        "team_id"
    ).agg(

        spark_sum(
            when(
                (col("match_location") == "Home") &
                (col("event_desc") == "Yellow Card"),
                1
            ).otherwise(0)
        ).alias("home_yellow_cards"),

        spark_sum(
            when(
                (col("match_location") == "Away") &
                (col("event_desc") == "Yellow Card"),
                1
            ).otherwise(0)
        ).alias("away_yellow_cards"),

        spark_sum(
            when(
                (col("match_location") == "Home") &
                (col("event_desc") == "Red Card"),
                1
            ).otherwise(0)
        ).alias("home_red_cards"),

        spark_sum(
            when(
                (col("match_location") == "Away") &
                (col("event_desc") == "Red Card"),
                1
            ).otherwise(0)
        ).alias("away_red_cards")
    )

    # Get season-scoped team names
    team_names_df = get_team_names(matches_df)

    # Add team names and include teams with no cards
    home_away_cards_df = team_names_df.join(
        home_away_cards_df,
        on=["season", "team_id"],
        how="left"
    ).fillna(
        0,
        subset=[
            "home_yellow_cards",
            "away_yellow_cards",
            "home_red_cards",
            "away_red_cards"
        ]
    )

    return home_away_cards_df.select(
        "season",
        "team_id",
        "team_name",
        "home_yellow_cards",
        "away_yellow_cards",
        "home_red_cards",
        "away_red_cards"
    ).orderBy(
        "season",
        desc("home_yellow_cards"),
        desc("away_yellow_cards")
    )


# =========================================
# 11. Calculate Team Home and Away Goals
# =========================================

def calculate_team_home_away_goals(matches_df, match_analysis_df):

    # Get home team goals
    home_goals_df = match_analysis_df.join(
        matches_df.select(
            "match_id",
            "season",
            "home_id",
            "home"
        ),
        on=["match_id", "season"],
        how="inner"
    ).groupBy(
        "season",
        col("home_id").alias("team_id"),
        col("home").alias("team_name")
    ).agg(
        spark_sum("home_goals").alias("home_goals")
    )

    # Get away team goals
    away_goals_df = match_analysis_df.join(
        matches_df.select(
            "match_id",
            "season",
            "away_id",
            "away"
        ),
        on=["match_id", "season"],
        how="inner"
    ).groupBy(
        "season",
        col("away_id").alias("team_id"),
        col("away").alias("team_name")
    ).agg(
        spark_sum("away_goals").alias("away_goals")
    )

    # Combine home and away goals
    team_goals_df = home_goals_df.join(
        away_goals_df,
        on=[
            "season",
            "team_id",
            "team_name"
        ],
        how="full"
    ).fillna(
        0,
        subset=[
            "home_goals",
            "away_goals"
        ]
    )

    return team_goals_df.select(
        "season",
        "team_id",
        "team_name",
        "home_goals",
        "away_goals"
    ).orderBy(
        "season",
        desc("home_goals")
    )


# =========================================
# 12. Run All Match Analyses
# =========================================

def analyze_matches(matches_df, events_df, teams_df):

    goal_events_df = get_goal_events(events_df)

    # 1. Match Goals
    match_analysis_df = calculate_match_goals(
        matches_df,
        goal_events_df
    )

    # 2. Top Scorers
    top_scorers_df = calculate_top_scorers(
        events_df,
        matches_df
    )

    # 3. Top Assists
    top_assists_df = calculate_top_assists(
        events_df,
        matches_df
    )

    # 4. Team Goal Statistics
    team_stats_df = calculate_team_goal_statistics(
        matches_df,
        events_df,
        teams_df
    )

    # 5. Team Results
    team_results_df = calculate_team_results(
        matches_df,
        match_analysis_df
    )

    # 6. Top Yellow Cards Players
    top_yellow_cards_df = calculate_yellow_cards_players(
        events_df,
        matches_df
    )

    # 7. Most Red Cards Players
    most_red_cards_df = calculate_most_red_cards(
        events_df,
        matches_df
    )

    # 8. Team Cards
    team_cards_df = calculate_team_cards(
        events_df,
        matches_df
    )

    # 9. Home and Away Cards
    home_away_cards_df = calculate_home_away_cards(
        events_df,
        matches_df
    )

    # 10. Team Home and Away Goals
    team_home_away_goals_df = calculate_team_home_away_goals(
        matches_df,
        match_analysis_df
    )

    return (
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
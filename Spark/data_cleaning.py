
from pyspark.sql.functions import col


# ==========================================
# Clean Matches DataFrame
# ==========================================

def clean_matches(matches_df):
    """
    Remove any match record containing at least one NULL value.
    """

    cleaned_df = matches_df.dropna(
        how="any"
    )

    return cleaned_df


# ==========================================
# Clean Teams DataFrame
# ==========================================

def clean_teams(teams_df):
    """
    Remove records with NULL match_id.
    Replace remaining numeric NULL values with 0.
    Replace remaining string NULL values with 'Unknown'.
    """

    # Remove records without match_id
    cleaned_df = teams_df.filter(
        col("match_id").isNotNull()
    )

    # Replace numeric NULL values
    cleaned_df = cleaned_df.fillna({
        "team_id": 0,
        "player_id": 0
    })

    # Replace string NULL values
    cleaned_df = cleaned_df.fillna({
        "field": "Unknown",
        "type": "Unknown",
        "player_name": "Unknown",
        "position": "Unknown"
    })

    return cleaned_df


# ==========================================
# Clean Events DataFrame
# ==========================================

def clean_events(events_df):
    """
    Remove records with NULL match_id.
    Replace remaining NULL values according to their meaning.
    """

    # Remove records without match_id
    cleaned_df = events_df.filter(
        col("match_id").isNotNull()
    )

    # Replace numeric NULL values
    cleaned_df = cleaned_df.fillna({
        "half": 0,
        "team_id": 0,
        "player_id": 0,
        "seconds": 0
    })

    # Replace string NULL values
    cleaned_df = cleaned_df.fillna({
        "event_type": "Unknown",
        "event_desc": "Unknown",
        "player_name": "Unknown",
        "minute": "Unknown",
        "event_id": "Unknown"
    })

    # Handle missing assist information separately
    cleaned_df = cleaned_df.fillna({
        "assist_id": -1,
        "assist_name": "No Assist"
    })

    return cleaned_df

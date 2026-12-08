
import streamlit as st
import plotly.express as px

from streamlit_autorefresh import st_autorefresh
from GUI.database import (
    get_dashboard_counts,
    get_seasons,
    read_sql
)


st.set_page_config(
    page_title="Football Analysis Dashboard",
    page_icon="⚽",
    layout="wide"
)

# Auto-refresh every 10 seconds
refresh_count = st_autorefresh(
    interval=10000,
    key="dashboard_refresh"
)

st.title("⚽ Football Analysis Dashboard")
st.caption("Football Data Monitoring Dashboard")

st.caption(
    f"🔄 Auto-refresh: Every 10 seconds | "
    f"Refresh number: {refresh_count}"
)


@st.cache_data(ttl=10)
def load_matches(query, params):
    return read_sql(query, params)


@st.cache_data(ttl=10)
def load_events(query, params):
    return read_sql(query, params)


# Sidebar filters
st.sidebar.header("Filters")

try:
    seasons = get_seasons()

    selected_season = st.sidebar.selectbox(
        "Select Season",
        ["All Seasons"] + seasons
    )

    season_filter = (
        "" if selected_season == "All Seasons"
        else selected_season
    )

    counts = get_dashboard_counts(season_filter)

except Exception as error:
    st.error(f"Database connection failed: {error}")
    st.stop()


# KPI Cards
st.subheader("📈 Overview")

col1, col2, col3, col4 = st.columns(4)

col1.metric("Total Matches", f"{counts['matches']:,}")
col2.metric("Total Teams", f"{counts['teams']:,}")
col3.metric("Total Events", f"{counts['events']:,}")
col4.metric("Total Goals", f"{counts['goals']:,}")

st.divider()


# Recent Matches
st.subheader("🏟️ Recent Matches")

matches_query = """
    SELECT TOP 20
        match_id,
        season,
        home,
        home_score,
        away_score,
        away
    FROM dbo.Matches
    WHERE (? = '' OR season = ?)
    ORDER BY match_id DESC
"""

try:
    matches_df = load_matches(
        matches_query,
        (season_filter, season_filter)
    )

    if not matches_df.empty:
        matches_df["Result"] = matches_df.apply(
            lambda row: (
                f"{int(row['home_score']) if row['home_score'] is not None else '-'}"
                f" - "
                f"{int(row['away_score']) if row['away_score'] is not None else '-'}"
            ),
            axis=1
        )

        st.dataframe(
            matches_df[
                ["match_id", "season", "home", "Result", "away"]
            ],
            use_container_width=True,
            hide_index=True
        )
    else:
        st.info("No matches found for this season.")

except Exception as error:
    st.error(f"Unable to load recent matches: {error}")


st.divider()


# Events Overview
st.subheader("📊 Events Overview")

events_query = """
    SELECT
        event_type,
        COUNT(*) AS total
    FROM dbo.Events e
    INNER JOIN dbo.Matches m
        ON e.match_id = m.match_id
    WHERE (? = '' OR m.season = ?)
    GROUP BY event_type
    ORDER BY total DESC
"""

try:
    events_df = load_events(
        events_query,
        (season_filter, season_filter)
    )

    if not events_df.empty:
        fig = px.bar(
            events_df,
            x="event_type",
            y="total",
            title="Events by Type",
            text="total",
            labels={
                "event_type": "Event Type",
                "total": "Total Events"
            }
        )

        st.plotly_chart(
            fig,
            use_container_width=True
        )
    else:
        st.info("No events available.")

except Exception as error:
    st.error(f"Unable to load events overview: {error}")


st.divider()

st.caption(
    "Dashboard data is retrieved from SQL Server and refreshed automatically."
)


import streamlit as st
import pandas as pd

from streamlit_autorefresh import st_autorefresh
from GUI.database import get_seasons, read_sql


st.set_page_config(
    page_title="Matches",
    page_icon="⚽",
    layout="wide"
)

st_autorefresh(interval=5000, key="matches_page_refresh")

st.title("⚽ Matches")
st.caption("Match data refreshes automatically every 5 seconds.")

try:
    # Filters
    seasons = get_seasons()
    season_options = ["All Seasons"] + seasons

    season = st.selectbox("Season", season_options)
    season_filter = "" if season == "All Seasons" else season

    team = st.text_input("Search by team name").strip()

    # Query
    query = """
    SELECT
        match_id,
        season,
        kickoff,
        home,
        home_score,
        away_score,
        away,
        home_ht_score,
        away_ht_score
    FROM dbo.Matches
    WHERE (? = '' OR season = ?)
      AND (
            ? = ''
            OR home LIKE '%' + ? + '%'
            OR away LIKE '%' + ? + '%'
      )
    ORDER BY match_id DESC
    """

    df = read_sql(
        query,
        (season_filter, season_filter, team, team, team)
    )

    # Summary
    total_matches = len(df)

    total_goals = (
        int(df["home_score"].fillna(0).sum())
        + int(df["away_score"].fillna(0).sum())
    ) if not df.empty else 0

    col1, col2 = st.columns(2)

    col1.metric("Matches Found", total_matches)
    col2.metric("Total Goals", total_goals)

    st.divider()

    if not df.empty:
        st.subheader("Match Results")

        # Format kickoff date
        df["kickoff"] = pd.to_datetime(
            df["kickoff"],
            errors="coerce"
        ).dt.strftime("%Y-%m-%d %H:%M")

        # Create readable full-time result
        df["Full Time"] = (
            df["home_score"].fillna("-").astype(str)
            + " - "
            + df["away_score"].fillna("-").astype(str)
        )

        # Create readable half-time result
        df["Half Time"] = (
            df["home_ht_score"].fillna("-").astype(str)
            + " - "
            + df["away_ht_score"].fillna("-").astype(str)
        )

        display_df = df[
            [
                "match_id",
                "season",
                "kickoff",
                "home",
                "Full Time",
                "away",
                "Half Time"
            ]
        ].rename(
            columns={
                "match_id": "Match ID",
                "season": "Season",
                "kickoff": "Kickoff",
                "home": "Home Team",
                "away": "Away Team"
            }
        )

        st.dataframe(
            display_df,
            use_container_width=True,
            hide_index=True
        )

    else:
        st.info("No matches found.")

except Exception as error:
    st.error("Unable to load matches from SQL Server.")
    st.exception(error)

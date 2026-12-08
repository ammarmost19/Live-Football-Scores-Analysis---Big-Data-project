
import streamlit as st

from streamlit_autorefresh import st_autorefresh
from GUI.database import get_seasons, read_sql


st.set_page_config(
    page_title="League Table",
    page_icon="🏆",
    layout="wide"
)

# Auto-refresh every 5 seconds
st_autorefresh(interval=5000, key="league_table_refresh")

st.title("🏆 League Table")
st.caption("League standings refresh automatically every 5 seconds.")

try:
    seasons = get_seasons()
    season = st.selectbox("Select Season", ["All Seasons"] + seasons)
    season_filter = "" if season == "All Seasons" else season

    query = """
    WITH TeamTable AS (
        SELECT
            season,
            team_id,
            team_name,
            matches_played,
            wins,
            draws,
            losses,
            goals_scored,
            goals_conceded,
            goal_difference,
            points
        FROM dbo.TeamResults
        WHERE (? = '' OR season = ?)
    )
    SELECT
        ROW_NUMBER() OVER (
            ORDER BY
                points DESC,
                goal_difference DESC,
                goals_scored DESC,
                team_name ASC
        ) AS position,
        team_name AS Team,
        matches_played AS P,
        wins AS W,
        draws AS D,
        losses AS L,
        goals_scored AS GF,
        goals_conceded AS GA,
        goal_difference AS GD,
        points AS Pts
    FROM TeamTable
    ORDER BY
        points DESC,
        goal_difference DESC,
        goals_scored DESC,
        team_name ASC
    """

    df = read_sql(
        query,
        (season_filter, season_filter)
    )

    if not df.empty:
        st.metric("Total Teams", len(df))

        st.dataframe(
            df,
            use_container_width=True,
            hide_index=True,
            column_config={
                "position": st.column_config.NumberColumn("Pos"),
                "Team": st.column_config.TextColumn("Team"),
                "P": st.column_config.NumberColumn("P"),
                "W": st.column_config.NumberColumn("W"),
                "D": st.column_config.NumberColumn("D"),
                "L": st.column_config.NumberColumn("L"),
                "GF": st.column_config.NumberColumn("GF"),
                "GA": st.column_config.NumberColumn("GA"),
                "GD": st.column_config.NumberColumn("GD"),
                "Pts": st.column_config.NumberColumn("Pts"),
            }
        )
    else:
        st.info("No league table data available for this season.")

except Exception as error:
    st.error("Unable to load league table from SQL Server.")
    st.exception(error)


import streamlit as st
import plotly.express as px

from streamlit_autorefresh import st_autorefresh
from GUI.database import get_seasons, read_sql


st.set_page_config(
    page_title="Players",
    page_icon="⚽",
    layout="wide"
)

# Auto-refresh every 5 seconds
st_autorefresh(interval=5000, key="players_page_refresh")

st.title("⚽ Players Statistics")
st.caption("Player statistics refresh automatically every 5 seconds.")


def load_player_statistics(table_name, id_column, name_column, value_column, season_filter):
    query = f"""
    SELECT
        {id_column} AS player_id,
        {name_column} AS player_name,
        SUM({value_column}) AS total
    FROM dbo.{table_name}
    WHERE (? = '' OR season = ?)
    GROUP BY {id_column}, {name_column}
    ORDER BY total DESC, {name_column} ASC
    """

    return read_sql(query, (season_filter, season_filter))


try:
    seasons = get_seasons()
    season = st.selectbox("Select Season", ["All Seasons"] + seasons)
    season_filter = "" if season == "All Seasons" else season

    # Load statistics from analysis tables
    scorers_df = load_player_statistics(
        "TopScorers",
        "player_id",
        "player_name",
        "total_goals",
        season_filter
    )

    assists_df = load_player_statistics(
        "TopAssists",
        "assist_id",
        "assist_name",
        "total_assists",
        season_filter
    )

    yellow_df = load_player_statistics(
        "TopYellowCards",
        "player_id",
        "player_name",
        "total_yellow_cards",
        season_filter
    )

    red_df = load_player_statistics(
        "MostRedCards",
        "player_id",
        "player_name",
        "total_red_cards",
        season_filter
    )

    # Overview
    col1, col2, col3, col4 = st.columns(4)

    with col1:
        st.metric(
            "Players Scored",
            len(scorers_df)
        )

    with col2:
        st.metric(
            "Total Goals",
            int(scorers_df["total"].sum()) if not scorers_df.empty else 0
        )

    with col3:
        st.metric(
            "Total Assists",
            int(assists_df["total"].sum()) if not assists_df.empty else 0
        )

    with col4:
        st.metric(
            "Total Cards",
            (
                int(yellow_df["total"].sum())
                + int(red_df["total"].sum())
            )
            if not yellow_df.empty or not red_df.empty
            else 0
        )

    st.divider()

    # Top Scorers
    st.subheader("⚽ Top Scorers")

    if not scorers_df.empty:
        scorers_display = scorers_df.rename(
            columns={
                "player_name": "Player",
                "total": "Goals"
            }
        )

        st.dataframe(
            scorers_display,
            use_container_width=True,
            hide_index=True
        )

        fig = px.bar(
            scorers_df.head(15),
            x="player_name",
            y="total",
            title="Top 15 Goal Scorers",
            text="total",
            labels={
                "player_name": "Player",
                "total": "Goals"
            }
        )

        fig.update_layout(
            xaxis_title="Player",
            yaxis_title="Goals",
            xaxis_tickangle=-35
        )

        st.plotly_chart(fig, use_container_width=True)
    else:
        st.info("No player goal data available.")

    st.divider()

    # Top Assists
    st.subheader("🎯 Top Assists")

    if not assists_df.empty:
        st.dataframe(
            assists_df.rename(
                columns={
                    "player_name": "Player",
                    "total": "Assists"
                }
            ),
            use_container_width=True,
            hide_index=True
        )
    else:
        st.info("No assist data available.")

    st.divider()

    # Yellow Cards
    st.subheader("🟨 Top Yellow Cards")

    if not yellow_df.empty:
        st.dataframe(
            yellow_df.rename(
                columns={
                    "player_name": "Player",
                    "total": "Yellow Cards"
                }
            ),
            use_container_width=True,
            hide_index=True
        )
    else:
        st.info("No yellow card data available.")

    st.divider()

    # Red Cards
    st.subheader("🟥 Most Red Cards")

    if not red_df.empty:
        st.dataframe(
            red_df.rename(
                columns={
                    "player_name": "Player",
                    "total": "Red Cards"
                }
            ),
            use_container_width=True,
            hide_index=True
        )
    else:
        st.info("No red card data available.")

except Exception as error:
    st.error("Unable to load player statistics from SQL Server.")
    st.exception(error)

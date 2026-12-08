
import streamlit as st
import plotly.express as px

from streamlit_autorefresh import st_autorefresh
from GUI.database import get_seasons, read_sql


st.set_page_config(
    page_title="Analytics",
    page_icon="📊",
    layout="wide"
)

st_autorefresh(interval=10000, key="analytics_page_refresh")

st.title("📊 Football Analytics")
st.caption("Analytics refresh automatically every 10 seconds.")


@st.cache_data(ttl=10)
def load_analytics(query, params):
    return read_sql(query, params)


@st.cache_data(ttl=60)
def load_seasons():
    return get_seasons()


try:
    seasons = load_seasons()

    season = st.selectbox(
        "Select Season",
        ["All Seasons"] + seasons
    )

    season_filter = "" if season == "All Seasons" else season

    # =====================================
    # 1. Goals by Season - MatchAnalysis
    # =====================================

    goals_query = """
    SELECT
        m.season,
        SUM(
            COALESCE(a.first_half_goals, 0)
            + COALESCE(a.second_half_goals, 0)
        ) AS total_goals
    FROM dbo.MatchAnalysis a
    INNER JOIN dbo.Matches m
        ON a.match_id = m.match_id
    WHERE (? = '' OR m.season = ?)
    GROUP BY m.season
    ORDER BY m.season
    """

    goals_df = load_analytics(
        goals_query,
        (season_filter, season_filter)
    )

    if not goals_df.empty:
        st.subheader("⚽ Goals by Season")

        fig = px.bar(
            goals_df,
            x="season",
            y="total_goals",
            text="total_goals",
            title="Total Goals per Season"
        )

        st.plotly_chart(fig, use_container_width=True)

    st.divider()

    # =====================================
    # 2. Home vs Away Goals
    # =====================================

    home_away_query = """
    SELECT
        SUM(home_goals) AS home_goals,
        SUM(away_goals) AS away_goals
    FROM dbo.TeamHomeAwayGoals
    WHERE (? = '' OR season = ?)
    """

    home_away_df = load_analytics(
        home_away_query,
        (season_filter, season_filter)
    )

    if not home_away_df.empty:
        home_goals = int(home_away_df.iloc[0]["home_goals"] or 0)
        away_goals = int(home_away_df.iloc[0]["away_goals"] or 0)

        st.subheader("🏠 Home vs Away Goals")

        col1, col2 = st.columns(2)

        col1.metric("Home Goals", home_goals)
        col2.metric("Away Goals", away_goals)

        chart_df = {
            "Venue": ["Home", "Away"],
            "Goals": [home_goals, away_goals]
        }

        fig = px.pie(
            chart_df,
            names="Venue",
            values="Goals",
            title="Home vs Away Goals"
        )

        st.plotly_chart(fig, use_container_width=True)

    st.divider()

    # =====================================
    # 3. Events Distribution
    # =====================================

    events_query = """
    SELECT
        e.event_type,
        COUNT(*) AS total
    FROM dbo.Events e
    INNER JOIN dbo.Matches m
        ON e.match_id = m.match_id
    WHERE (? = '' OR m.season = ?)
    GROUP BY e.event_type
    ORDER BY total DESC
    """

    events_df = load_analytics(
        events_query,
        (season_filter, season_filter)
    )

    if not events_df.empty:
        st.subheader("📋 Events Distribution")

        fig = px.pie(
            events_df,
            names="event_type",
            values="total",
            title="Events by Type"
        )

        st.plotly_chart(fig, use_container_width=True)

    st.divider()

    # =====================================
    # 4. Biggest Winning Margins
    # =====================================

    biggest_wins_query = """
    SELECT TOP 10
        match_id,
        season,
        home,
        home_score,
        away_score,
        away,
        ABS(home_score - away_score) AS goal_difference
    FROM dbo.Matches
    WHERE home_score IS NOT NULL
      AND away_score IS NOT NULL
      AND (? = '' OR season = ?)
    ORDER BY goal_difference DESC, match_id DESC
    """

    biggest_wins_df = load_analytics(
        biggest_wins_query,
        (season_filter, season_filter)
    )

    if not biggest_wins_df.empty:
        st.subheader("🏆 Biggest Winning Margins")

        st.dataframe(
            biggest_wins_df,
            use_container_width=True,
            hide_index=True
        )

    st.divider()

    # =====================================
    # 5. Team Cards - TeamCards
    # =====================================

    team_cards_query = """
    SELECT
        team_name,
        total_yellow_cards,
        total_red_cards,
        total_cards
    FROM dbo.TeamCards
    WHERE (? = '' OR season = ?)
    ORDER BY total_cards DESC, team_name ASC
    """

    team_cards_df = load_analytics(
        team_cards_query,
        (season_filter, season_filter)
    )

    if not team_cards_df.empty:
        st.subheader("🟨 Team Cards Statistics")

        col1, col2, col3 = st.columns(3)

        col1.metric(
            "Total Yellow Cards",
            int(team_cards_df["total_yellow_cards"].sum())
        )

        col2.metric(
            "Total Red Cards",
            int(team_cards_df["total_red_cards"].sum())
        )

        col3.metric(
            "Total Cards",
            int(team_cards_df["total_cards"].sum())
        )

        fig = px.bar(
            team_cards_df,
            x="team_name",
            y=["total_yellow_cards", "total_red_cards"],
            barmode="group",
            title="Yellow and Red Cards by Team",
            labels={
                "team_name": "Team",
                "value": "Cards",
                "variable": "Card Type"
            }
        )

        st.plotly_chart(fig, use_container_width=True)

        st.dataframe(
            team_cards_df,
            use_container_width=True,
            hide_index=True
        )

    st.divider()

    # =====================================
    # 6. Home Away Cards - HomeAwayCards
    # =====================================

    home_away_cards_query = """
    SELECT
        team_name,
        home_yellow_cards,
        away_yellow_cards,
        home_red_cards,
        away_red_cards
    FROM dbo.HomeAwayCards
    WHERE (? = '' OR season = ?)
    ORDER BY team_name ASC
    """

    home_away_cards_df = load_analytics(
        home_away_cards_query,
        (season_filter, season_filter)
    )

    if not home_away_cards_df.empty:
        st.subheader("🏠 Home vs Away Cards")

        col1, col2 = st.columns(2)

        home_yellow = int(
            home_away_cards_df["home_yellow_cards"].sum()
        )

        away_yellow = int(
            home_away_cards_df["away_yellow_cards"].sum()
        )

        home_red = int(
            home_away_cards_df["home_red_cards"].sum()
        )

        away_red = int(
            home_away_cards_df["away_red_cards"].sum()
        )

        col1.metric("Home Yellow Cards", home_yellow)
        col2.metric("Away Yellow Cards", away_yellow)

        col3, col4 = st.columns(2)

        col3.metric("Home Red Cards", home_red)
        col4.metric("Away Red Cards", away_red)

        comparison_df = {
            "Venue": ["Home", "Away"],
            "Yellow Cards": [home_yellow, away_yellow],
            "Red Cards": [home_red, away_red]
        }

        fig = px.bar(
            comparison_df,
            x="Venue",
            y=["Yellow Cards", "Red Cards"],
            barmode="group",
            title="Home vs Away Cards Comparison"
        )

        st.plotly_chart(fig, use_container_width=True)

        st.subheader("Cards by Team")

        st.dataframe(
            home_away_cards_df,
            use_container_width=True,
            hide_index=True
        )


except Exception as error:
    st.error("Unable to load football analytics from SQL Server.")
    st.exception(error)

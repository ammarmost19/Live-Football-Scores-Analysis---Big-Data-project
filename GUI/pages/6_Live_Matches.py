
import streamlit as st
import pandas as pd

from streamlit_autorefresh import st_autorefresh
from GUI.database import get_seasons, read_sql


st.set_page_config(
    page_title="Latest Match Updates",
    page_icon="⚽",
    layout="wide"
)

st_autorefresh(interval=5000, key="latest_matches_refresh")

st.title("⚽ Latest Match Updates")
st.caption(
    "Displaying the latest 10 matches and recorded events in the database. "
    "Auto-refresh every 5 seconds."
)

try:
    # Filters
    seasons = get_seasons()

    col1, col2 = st.columns(2)

    with col1:
        season = st.selectbox(
            "Select Season",
            ["All Seasons"] + seasons
        )

    with col2:
        search_team = st.text_input("Search Team").strip()

    season_filter = "" if season == "All Seasons" else season

    # Latest 10 matches
    query = """
    WITH EventSummary AS (
        SELECT
            match_id,
            COUNT(*) AS event_count
        FROM dbo.Events
        GROUP BY match_id
    )
    SELECT TOP 10
        m.match_id,
        m.season,
        m.game_week,
        m.kickoff,
        m.home,
        m.home_score,
        m.away,
        m.away_score,
        m.ground_name,
        ISNULL(es.event_count, 0) AS event_count,
        latest_event.event_type AS latest_event_type,
        latest_event.event_desc AS latest_event_desc,
        latest_event.minute AS latest_event_minute,
        latest_event.seconds AS latest_event_seconds,
        latest_event.player_name AS latest_player
    FROM dbo.Matches m
    LEFT JOIN EventSummary es
        ON es.match_id = m.match_id
    OUTER APPLY (
        SELECT TOP 1
            e.event_type,
            e.event_desc,
            e.minute,
            e.seconds,
            e.player_name
        FROM dbo.Events e
        WHERE e.match_id = m.match_id
        ORDER BY
            e.minute DESC,
            e.seconds DESC,
            e.event_id DESC
    ) latest_event
    WHERE (? = '' OR m.season = ?)
      AND (
          ? = ''
          OR m.home LIKE '%' + ? + '%'
          OR m.away LIKE '%' + ? + '%'
      )
    ORDER BY m.match_id DESC;
    """

    df = read_sql(
        query,
        (
            season_filter, season_filter,
            search_team, search_team, search_team
        )
    )

    if df.empty:
        st.info("No matches found for the selected filters.")

    else:
        # Summary
        col1, col2, col3 = st.columns(3)

        with col1:
            st.metric("Matches Loaded", len(df))

        with col2:
            st.metric(
                "Matches With Events",
                int((df["event_count"] > 0).sum())
            )

        with col3:
            st.metric(
                "Total Events",
                int(df["event_count"].sum())
            )

        st.divider()
        st.subheader("Latest 10 Match Records")

        for _, match in df.iterrows():

            home_score = (
                match["home_score"]
                if pd.notna(match["home_score"])
                else "-"
            )

            away_score = (
                match["away_score"]
                if pd.notna(match["away_score"])
                else "-"
            )

            home = (
                match["home"]
                if pd.notna(match["home"])
                else "Home"
            )

            away = (
                match["away"]
                if pd.notna(match["away"])
                else "Away"
            )

            with st.container(border=True):

                left, center, right = st.columns([3, 2, 3])

                with left:
                    st.markdown(f"**{home}**")

                with center:
                    st.markdown(
                        f"<h3 style='text-align:center'>"
                        f"{home_score} - {away_score}"
                        f"</h3>",
                        unsafe_allow_html=True
                    )

                with right:
                    st.markdown(f"**{away}**")

                details = []

                if pd.notna(match["season"]):
                    details.append(f"Season: {match['season']}")

                if pd.notna(match["game_week"]):
                    details.append(f"Week: {match['game_week']}")

                if pd.notna(match["kickoff"]):
                    details.append(f"Kickoff: {match['kickoff']}")

                if pd.notna(match["ground_name"]):
                    details.append(f"Venue: {match['ground_name']}")

                st.caption(" | ".join(details))

                st.caption(
                    f"Match ID: {match['match_id']} "
                    f"| Events: {match['event_count']}"
                )

                if pd.notna(match["latest_event_type"]):

                    event_text = (
                        f"**Latest Recorded Event:** "
                        f"{match['latest_event_type']}"
                    )

                    if pd.notna(match["latest_event_minute"]):
                        event_text += (
                            f" — Minute {match['latest_event_minute']}"
                        )

                    if pd.notna(match["latest_event_seconds"]):
                        event_text += (
                            f":{int(match['latest_event_seconds']):02d}"
                        )

                    if pd.notna(match["latest_player"]):
                        event_text += f" — {match['latest_player']}"

                    st.markdown(event_text)

                    if pd.notna(match["latest_event_desc"]):
                        st.caption(str(match["latest_event_desc"]))

                else:
                    st.caption("No events recorded for this match yet.")

        st.caption(
            "Note: A match appearing here does not necessarily mean it is live. "
            "The available data does not contain a reliable live match status."
        )

except Exception as error:
    st.error("An error occurred while loading matches from SQL Server.")
    st.exception(error)

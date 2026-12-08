
import streamlit as st

from streamlit_autorefresh import st_autorefresh
from GUI.database import get_seasons, read_sql


st.set_page_config(
    page_title="Match Events",
    page_icon="📋",
    layout="wide"
)

st_autorefresh(interval=10000, key="events_page_refresh")

st.title("📋 Match Events")
st.caption("Showing the latest 300 recorded events. Auto-refresh: 10 seconds.")


@st.cache_data(ttl=60)
def load_seasons():
    return get_seasons()


@st.cache_data(ttl=60)
def load_event_types():
    query = """
    SELECT DISTINCT event_type
    FROM dbo.Events
    WHERE event_type IS NOT NULL
    ORDER BY event_type
    """
    df = read_sql(query)
    return df["event_type"].tolist()


try:
    seasons = load_seasons()
    season = st.selectbox("Season", ["All Seasons"] + seasons)
    season_filter = "" if season == "All Seasons" else season

    event_types = ["All Events"] + load_event_types()

    col1, col2, col3 = st.columns(3)

    with col1:
        selected_event = st.selectbox("Event Type", event_types)

    with col2:
        search_player = st.text_input("Search Player").strip()

    with col3:
        search_team = st.text_input("Search Team").strip()

    event_filter = "" if selected_event == "All Events" else selected_event

    query = """
    SELECT TOP (300)
        e.event_id,
        e.match_id,
        m.season,
        m.home,
        m.away,
        e.minute,
        e.seconds,
        e.event_type,
        e.event_desc,
        e.player_name,
        e.assist_name
    FROM dbo.Events e
    INNER JOIN dbo.Matches m
        ON e.match_id = m.match_id
    WHERE (? = '' OR m.season = ?)
      AND (? = '' OR e.event_type = ?)
      AND (
          ? = ''
          OR e.player_name LIKE '%' + ? + '%'
          OR e.assist_name LIKE '%' + ? + '%'
      )
      AND (
          ? = ''
          OR m.home LIKE '%' + ? + '%'
          OR m.away LIKE '%' + ? + '%'
      )
    ORDER BY e.match_id DESC, e.minute DESC, e.seconds DESC, e.event_id DESC
    """

    df = read_sql(
        query,
        (
            season_filter, season_filter,
            event_filter, event_filter,
            search_player, search_player, search_player,
            search_team, search_team, search_team
        )
    )

    col1, col2 = st.columns(2)

    with col1:
        st.metric("Events Displayed", len(df))

    with col2:
        st.metric(
            "Event Types",
            df["event_type"].nunique() if not df.empty else 0
        )

    st.divider()

    if not df.empty:
        st.subheader("📊 Events Summary")

        summary_df = (
            df.groupby("event_type")
            .size()
            .reset_index(name="Total")
            .sort_values("Total", ascending=False)
        )

        st.bar_chart(
            summary_df,
            x="event_type",
            y="Total"
        )

        st.divider()
        st.subheader("📋 Recorded Events")

        st.dataframe(
            df,
            use_container_width=True,
            hide_index=True,
            height=550
        )
    else:
        st.info("No events found with the selected filters.")

except Exception as error:
    st.error("Unable to load match events from SQL Server.")
    st.exception(error)

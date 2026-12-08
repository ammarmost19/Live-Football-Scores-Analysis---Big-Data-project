
import os
import pandas as pd
import pyodbc


def get_connection():
    server = os.getenv("FOOTBALL_SQL_SERVER", "MOSTAFA,1433")
    database = os.getenv("FOOTBALL_SQL_DATABASE", "FootballAnalysis")

    drivers = pyodbc.drivers()

    driver = next(
        (
            d for d in [
                "ODBC Driver 18 for SQL Server",
                "ODBC Driver 17 for SQL Server"
            ]
            if d in drivers
        ),
        None
    )

    if driver is None:
        raise RuntimeError(
            "Microsoft ODBC Driver 17 or 18 is not installed."
        )

    connection_string = (
        f"DRIVER={{{driver}}};"
        f"SERVER={server};"
        f"DATABASE={database};"
        "Trusted_Connection=yes;"
        "TrustServerCertificate=yes;"
    )

    return pyodbc.connect(connection_string, timeout=10)


def read_sql(query, params=None):
    connection = get_connection()
    try:
        return pd.read_sql_query(query, connection, params=params)
    finally:
        connection.close()


def get_seasons():
    query = """
        SELECT DISTINCT season
        FROM dbo.Matches
        WHERE season IS NOT NULL
        ORDER BY season DESC
    """
    df = read_sql(query)
    return df["season"].tolist()


def get_dashboard_counts(season=""):
    queries = {
        "matches": """
            SELECT COUNT(*) AS total
            FROM dbo.Matches
            WHERE (? = '' OR season = ?)
        """,
        "events": """
            SELECT COUNT(*) AS total
            FROM dbo.Events e
            INNER JOIN dbo.Matches m ON e.match_id = m.match_id
            WHERE (? = '' OR m.season = ?)
        """,
        "teams": """
            SELECT COUNT(DISTINCT t.team_id) AS total
            FROM dbo.Teams t
            INNER JOIN dbo.Matches m ON t.match_id = m.match_id
            WHERE (? = '' OR m.season = ?)
        """,
        "goals": """
            SELECT COUNT(*) AS total
            FROM dbo.Events e
            INNER JOIN dbo.Matches m ON e.match_id = m.match_id
            WHERE e.event_type IN ('Goal', 'Penalty Scored')
              AND (? = '' OR m.season = ?)
        """
    }

    result = {}

    for key, query in queries.items():
        df = read_sql(query, (season, season))
        result[key] = int(df.iloc[0]["total"])

    return result

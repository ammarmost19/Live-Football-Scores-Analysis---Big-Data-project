
-- =========================================================
-- FootballAnalysis Database
-- SQL Server - Schema Only
-- Creates tables, columns, defaults and keys.
-- Does not copy existing data.
-- =========================================================

IF DB_ID(N'FootballAnalysis') IS NULL
    CREATE DATABASE FootballAnalysis;
GO

USE FootballAnalysis;
GO

-- =========================================================
-- 1. Matches
-- =========================================================

CREATE TABLE dbo.Matches (
    match_id INT NOT NULL,
    season NVARCHAR(50) NULL,
    game_week INT NULL,
    kickoff NVARCHAR(100) NULL,
    home NVARCHAR(100) NULL,
    home_id INT NULL,
    home_score INT NULL,
    home_ht_score INT NULL,
    away NVARCHAR(100) NULL,
    away_id INT NULL,
    away_score INT NULL,
    away_ht_score INT NULL,
    ground_id INT NULL,
    ground_name NVARCHAR(150) NULL,
    ground_city NVARCHAR(100) NULL,
    referee_id INT NULL,
    referee_name NVARCHAR(150) NULL,
    behind_closed_doors BIT NULL,

    CONSTRAINT PK_Matches
        PRIMARY KEY (match_id)
);
GO

-- =========================================================
-- 2. Teams
-- =========================================================

CREATE TABLE dbo.Teams (
    match_id INT NOT NULL,
    team_id INT NOT NULL,
    field NVARCHAR(50) NULL,
    [type] NVARCHAR(50) NULL,
    player_id INT NULL,
    player_name NVARCHAR(150) NULL,
    position NVARCHAR(50) NULL,
    team_record_id BIGINT NOT NULL,

    CONSTRAINT PK_Teams
        PRIMARY KEY (team_record_id),

    CONSTRAINT FK_Teams_Matches
        FOREIGN KEY (match_id)
        REFERENCES dbo.Matches(match_id)
);
GO

-- =========================================================
-- 3. Events
-- =========================================================

CREATE TABLE dbo.Events (
    event_id NVARCHAR(100) NOT NULL,
    match_id INT NOT NULL,
    half INT NULL,
    event_type NVARCHAR(50) NULL,
    event_desc NVARCHAR(500) NULL,
    team_id NVARCHAR(50) NULL,
    player_id NVARCHAR(50) NULL,
    player_name NVARCHAR(150) NULL,
    assist_id NVARCHAR(50) NULL,
    assist_name NVARCHAR(150) NULL,
    minute NVARCHAR(50) NULL,
    seconds INT NULL,

    CONSTRAINT PK_Events
        PRIMARY KEY (event_id),

    CONSTRAINT FK_Events_Matches
        FOREIGN KEY (match_id)
        REFERENCES dbo.Matches(match_id)
);
GO

-- =========================================================
-- 7. Matches_Stage
-- =========================================================

CREATE TABLE dbo.Matches_Stage (
    match_id INT NULL,
    season NVARCHAR(MAX) NULL,
    game_week INT NULL,
    kickoff NVARCHAR(MAX) NULL,
    home NVARCHAR(MAX) NULL,
    home_id INT NULL,
    home_score INT NULL,
    home_ht_score INT NULL,
    away NVARCHAR(MAX) NULL,
    away_id INT NULL,
    away_score INT NULL,
    away_ht_score INT NULL,
    ground_id INT NULL,
    ground_name NVARCHAR(MAX) NULL,
    ground_city NVARCHAR(MAX) NULL,
    referee_id INT NULL,
    referee_name NVARCHAR(MAX) NULL,
    behind_closed_doors BIT NULL
);
GO

-- =========================================================
-- 8. Teams_Stage
-- =========================================================

CREATE TABLE dbo.Teams_Stage (
    match_id INT NULL,
    team_id INT NULL,
    field NVARCHAR(MAX) NULL,
    [type] NVARCHAR(MAX) NULL,
    player_id INT NULL,
    player_name NVARCHAR(MAX) NULL,
    position NVARCHAR(MAX) NULL
);
GO

-- =========================================================
-- 9. Events_Stage
-- =========================================================

CREATE TABLE dbo.Events_Stage (
    event_id NVARCHAR(MAX) NULL,
    match_id INT NULL,
    half INT NOT NULL,
    event_type NVARCHAR(MAX) NOT NULL,
    event_desc NVARCHAR(MAX) NOT NULL,
    team_id INT NOT NULL,
    player_id INT NOT NULL,
    player_name NVARCHAR(MAX) NOT NULL,
    assist_id INT NOT NULL,
    assist_name NVARCHAR(MAX) NOT NULL,
    minute NVARCHAR(MAX) NOT NULL,
    seconds INT NOT NULL
);
GO

-- =========================================================
-- End of Schema
-- =========================================================

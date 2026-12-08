
USE FootballAnalysis;

SELECT TOP 5
    match_id, season, home, home_score,
    away, away_score
FROM dbo.Matches
ORDER BY match_id DESC;

SELECT TOP 10
    event_type, player_name, assist_name,
    team_id, minute
FROM dbo.Events
ORDER BY event_id;

USE FootballAnalysis;
GO



--BEGIN TRANSACTION;

-- راجع العلاقات أولاً.
-- لا تفعل أوامر DELETE قبل تحديد الترتيب الصحيح.

 --DELETE FROM dbo.Events;
 --DELETE FROM dbo.Teams;

 --DELETE FROM dbo.PlayerStatistics;
 --DELETE FROM dbo.TeamStatistics;
 --DELETE FROM dbo.LeagueStandings;

 --DELETE FROM dbo.Matches;

-- جداول Stage لا تُمس إلا بعد موافقة مسؤول الـ pipeline.
 --DELETE FROM dbo.Events_Stage;
 --DELETE FROM dbo.Teams_Stage;
 --DELETE FROM dbo.Matches_Stage;

-- راجع النتائج قبل تأكيد أي حذف.
SELECT COUNT(*) AS MatchesCount FROM dbo.Matches;
SELECT COUNT(*) AS EventsCount FROM dbo.Events;
SELECT COUNT(*) AS TeamsCount FROM dbo.Teams;

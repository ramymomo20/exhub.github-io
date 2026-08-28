-- hub_tournament_teams.league_key and hub_tournament_fixtures.league_key were
-- both VARCHAR(8), sized for simple round-robin labels like 'A'/'B'. Knockout
-- stage keys from core.tournament_phases.phase_key ('semifinal', 'third_place')
-- don't fit and fail the sync with StringDataRightTruncationError.

-- v_hub_tournament_standings_enriched reads hub_tournament_teams.league_key,
-- so it has to be dropped before that column can be widened and recreated
-- identically afterward.
DROP VIEW IF EXISTS __HUB_SCHEMA__.v_hub_tournament_standings_enriched;

ALTER TABLE __HUB_SCHEMA__.hub_tournament_teams
    ALTER COLUMN league_key TYPE VARCHAR(32);

ALTER TABLE __HUB_SCHEMA__.hub_tournament_fixtures
    ALTER COLUMN league_key TYPE VARCHAR(32);

CREATE VIEW __HUB_SCHEMA__.v_hub_tournament_standings_enriched AS
 SELECT s.tournament_id,
    s.guild_id,
    COALESCE(tt.team_name, t.name) AS team_name,
    COALESCE(tt.team_icon, t.crest_url) AS team_icon,
    tt.league_key,
    t.short_name,
    t.average_rating,
    s.wins,
    s.draws,
    s.losses,
    s.goals_for,
    s.goals_against,
    s.goal_diff,
    s.points,
    s.matches_played,
    s.source_updated_at,
    s.synced_at
   FROM __HUB_SCHEMA__.hub_tournament_standings s
     LEFT JOIN __HUB_SCHEMA__.hub_tournament_teams tt ON tt.tournament_id = s.tournament_id AND NOT tt.guild_id::text IS DISTINCT FROM s.guild_id::text
     LEFT JOIN __HUB_SCHEMA__.hub_teams t ON t.guild_id::text = s.guild_id::text;

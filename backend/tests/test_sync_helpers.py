"""
Covers app/sync.py's pure data-transform helpers -- the exact class of bug
found and fixed live this session: _naive_utc (asyncpg refuses to encode a
tz-aware datetime into hub_*'s naive TIMESTAMP columns, which crashed every
one of the rewritten sync functions until this was added) and
_dedupe_rows_for_table (missed a second UNIQUE constraint on
hub_match_player_stats, which crashed sync_match_player_stats on every full
sync). Both bugs shipped and ran in this exact shape before being caught by
hand against live data -- these tests exist so the next regression doesn't
need another live-database debugging session to find.
"""
from datetime import datetime, timezone

from app.sync import _dedupe_rows_for_table, _naive_utc


def test_naive_utc_strips_tzinfo_and_converts_to_utc():
    aware = datetime(2026, 1, 1, 12, 0, 0, tzinfo=timezone.utc)
    result = _naive_utc(aware)
    assert result.tzinfo is None
    assert result == datetime(2026, 1, 1, 12, 0, 0)


def test_naive_utc_converts_non_utc_timezone_correctly():
    from datetime import timedelta, timezone as tz

    est = tz(timedelta(hours=-5))
    aware = datetime(2026, 1, 1, 7, 0, 0, tzinfo=est)  # 07:00 EST == 12:00 UTC
    result = _naive_utc(aware)
    assert result.tzinfo is None
    assert result == datetime(2026, 1, 1, 12, 0, 0)


def test_naive_utc_leaves_already_naive_datetime_unchanged():
    naive = datetime(2026, 1, 1, 12, 0, 0)
    assert _naive_utc(naive) == naive


def test_naive_utc_passes_through_non_datetime_values_unchanged():
    assert _naive_utc("a string") == "a string"
    assert _naive_utc(42) == 42
    assert _naive_utc(None) is None


def test_dedupe_rows_by_primary_conflict_target():
    rows = [
        {"steam_id": "A", "guild_id": "1", "v": "first"},
        {"steam_id": "A", "guild_id": "1", "v": "second"},  # last one wins
        {"steam_id": "B", "guild_id": "1", "v": "third"},
    ]
    result = _dedupe_rows_for_table("hub_players", rows)
    by_steam_id = {r["steam_id"]: r["v"] for r in result}
    assert by_steam_id == {"A": "second", "B": "third"}


def test_dedupe_rows_also_collapses_hub_match_player_stats_secondary_unique():
    """The real bug: two legacy entries for the same player in the same match
    (different source_player_match_data_id, same match_stats_id+steam_id)
    passed the primary dedup untouched and crashed the INSERT on
    hub_match_player_stats' own UNIQUE(match_stats_id, steam_id) constraint."""
    rows = [
        {"source_player_match_data_id": 1, "match_stats_id": 100, "steam_id": "A", "v": "first"},
        {"source_player_match_data_id": 2, "match_stats_id": 100, "steam_id": "A", "v": "second"},
        {"source_player_match_data_id": 3, "match_stats_id": 100, "steam_id": "B", "v": "third"},
    ]
    result = _dedupe_rows_for_table("hub_match_player_stats", rows)
    assert len(result) == 2
    by_steam_id = {r["steam_id"]: r["v"] for r in result}
    assert by_steam_id == {"A": "second", "B": "third"}


def test_dedupe_rows_unknown_table_returns_rows_unchanged():
    rows = [{"x": 1}, {"x": 1}]
    assert _dedupe_rows_for_table("not_a_real_table", rows) == rows


def test_dedupe_rows_empty_list_returns_empty_list():
    assert _dedupe_rows_for_table("hub_players", []) == []

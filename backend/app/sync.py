from __future__ import annotations

import re
from dataclasses import dataclass
from datetime import datetime, timezone
from typing import Any, Iterable

import asyncpg

from . import config


@dataclass(frozen=True)
class SyncResult:
    table: str
    rows: int
    max_source_updated_at: datetime | None = None

def _short_name(name: str | None) -> str | None:
    cleaned = " ".join(str(name or "").replace("-", " ").split())
    if not cleaned:
        return None
    parts = [part[0] for part in cleaned.split() if part]
    return "".join(parts[:3]).upper() or cleaned[:3].upper()


def _rows_as_dicts(rows: Iterable[Any]) -> list[dict[str, Any]]:
    return [dict(row) for row in rows]


def _stringify_identifier(value: Any) -> str | None:
    if value is None:
        return None
    text = str(value).strip()
    return text or None


DISCORD_MENTION_RE = re.compile(r"^<@!?(\d+)>$")

UPSERT_CONFLICT_TARGETS: dict[str, list[str]] = {
    "hub_players": ["steam_id"],
    "hub_teams": ["guild_id"],
    "hub_matches": ["match_stats_id"],
    "hub_match_lineups": ["match_stats_id", "side", "steam_id"],
    "hub_match_player_stats": ["source_player_match_data_id"],
    "hub_match_events": ["source_event_id"],
    "hub_player_rating_history": ["source_rating_history_id"],
    "hub_tournaments": ["tournament_id"],
    "hub_tournament_teams": ["source_id"],
    "hub_tournament_standings": ["tournament_id", "guild_id"],
    "hub_tournament_fixtures": ["fixture_id"],
}

# A handful of tables carry a SECOND unique constraint beyond their primary
# upsert conflict target above. hub_match_player_stats specifically has both
# a PK on source_player_match_data_id AND `UNIQUE (match_stats_id, steam_id)`
# -- two legacy entries for the same player in the same match (different
# source ids, same match+player) pass the first dedup pass untouched and then
# crash executemany() on the second constraint. Collapse those too before
# insert (last one in the batch wins, consistent with the primary dedup pass).
UPSERT_SECONDARY_UNIQUE_TARGETS: dict[str, list[str]] = {
    "hub_match_player_stats": ["match_stats_id", "steam_id"],
}


def _dedupe_rows_for_table(table: str, rows: list[dict[str, Any]]) -> list[dict[str, Any]]:
    conflict_columns = UPSERT_CONFLICT_TARGETS.get(table)
    if not conflict_columns or not rows:
        return rows

    deduped: dict[tuple[Any, ...], dict[str, Any]] = {}
    for row in rows:
        key = tuple(row.get(column) for column in conflict_columns)
        deduped[key] = row
    rows = list(deduped.values())

    secondary_columns = UPSERT_SECONDARY_UNIQUE_TARGETS.get(table)
    if secondary_columns:
        deduped_secondary: dict[tuple[Any, ...], dict[str, Any]] = {}
        for row in rows:
            key = tuple(row.get(column) for column in secondary_columns)
            deduped_secondary[key] = row
        rows = list(deduped_secondary.values())

    return rows


def _hub_relation(name: str) -> str:
    return f'"{config.HUB_POSTGRES_SCHEMA}".{name}'


def _normalized_stage_sql(column_ref: str) -> str:
    return f"""
        CASE
            WHEN {column_ref} IS NULL OR NULLIF(BTRIM({column_ref}), '') IS NULL THEN 'league'
            WHEN regexp_replace(lower({column_ref}), '[^a-z0-9]+', '', 'g') = 'playin' THEN 'play_in'
            WHEN regexp_replace(lower({column_ref}), '[^a-z0-9]+', '', 'g') IN ('quarterfinal', 'quarterfinals') THEN 'quarterfinal'
            WHEN regexp_replace(lower({column_ref}), '[^a-z0-9]+', '', 'g') IN ('semifinal', 'semifinals') THEN 'semifinal'
            WHEN regexp_replace(lower({column_ref}), '[^a-z0-9]+', '', 'g') IN ('thirdplace', 'thirdplacegame') THEN 'third_place'
            WHEN regexp_replace(lower({column_ref}), '[^a-z0-9]+', '', 'g') IN ('final', 'finals') THEN 'final'
            WHEN regexp_replace(lower({column_ref}), '[^a-z0-9]+', '', 'g') = 'consolation' THEN 'consolation'
            ELSE COALESCE(NULLIF(lower(trim({column_ref})), ''), 'league')
        END
    """


def _normalize_discord_identifier(value: Any) -> str | None:
    text = _stringify_identifier(value)
    if text is None:
        return None

    lowered = text.lower()
    if lowered in {"none", "null", "nan", "n/a", "unknown"}:
        return None
    if lowered.startswith("unregistered:"):
        return None

    mention_match = DISCORD_MENTION_RE.fullmatch(text)
    if mention_match:
        return mention_match.group(1)

    return text if text.isdigit() else None


def _normalize_identifier_fields(rows: list[dict[str, Any]], *field_names: str) -> list[dict[str, Any]]:
    for row in rows:
        for field_name in field_names:
            if field_name in row:
                row[field_name] = _stringify_identifier(row.get(field_name))
    return rows


def _normalize_discord_identifier_fields(rows: list[dict[str, Any]], *field_names: str) -> list[dict[str, Any]]:
    for row in rows:
        for field_name in field_names:
            if field_name in row:
                row[field_name] = _normalize_discord_identifier(row.get(field_name))
    return rows


def _max_source_updated_at(rows: list[dict[str, Any]], field_name: str = "source_updated_at") -> datetime | None:
    values = [
        row.get(field_name)
        for row in rows
        if isinstance(row.get(field_name), datetime)
    ]
    return max(values) if values else None


async def _get_sync_watermark(hub_pool: asyncpg.Pool, key: str) -> datetime | None:
    row = await hub_pool.fetchrow(
        f"SELECT last_source_updated_at FROM {_hub_relation('hub_sync_state')} WHERE sync_key = $1",
        key,
    )
    if not row:
        return None
    value = dict(row).get("last_source_updated_at")
    return value if isinstance(value, datetime) else None


async def _resolve_watermark(
    hub_pool: asyncpg.Pool,
    key: str,
    *,
    force_full: bool = False,
) -> datetime | None:
    if force_full:
        return None
    return await _get_sync_watermark(hub_pool, key)


def _naive_utc(value: Any) -> Any:
    """asyncpg refuses to encode a tz-aware datetime into a `timestamp without
    time zone` column (raises TypeError: can't subtract offset-naive and
    offset-aware datetimes) -- and every timestamp column in the mirrored hub_*
    schema is `TIMESTAMP` (naive), while core.* is `TIMESTAMPTZ` throughout.
    Applied uniformly at the point rows are turned into executemany() values,
    so no individual sync query needs to remember to do this itself.
    """
    if isinstance(value, datetime) and value.tzinfo is not None:
        return value.astimezone(timezone.utc).replace(tzinfo=None)
    return value


async def _upsert_rows(
    hub_pool: asyncpg.Pool,
    table: str,
    rows: list[dict[str, Any]],
    columns: list[str],
    update_columns: list[str] | None = None,
) -> int:
    if not rows:
        return 0

    rows = _dedupe_rows_for_table(table, rows)

    update_columns = update_columns or columns[1:]
    conflict_columns = UPSERT_CONFLICT_TARGETS.get(table)
    if not conflict_columns:
        raise RuntimeError(f"No upsert conflict target configured for {table}")

    col_sql = ", ".join(f'"{col}"' for col in columns)
    placeholders = ", ".join(f"${index}" for index in range(1, len(columns) + 1))
    conflict_sql = ", ".join(f'"{col}"' for col in conflict_columns)
    update_sql = ", ".join(f'"{col}" = EXCLUDED."{col}"' for col in update_columns)
    update_sql = f"{update_sql}, \"synced_at\" = NOW()"
    sql = f"""
        INSERT INTO {_hub_relation(table)} ({col_sql})
        VALUES ({placeholders})
        ON CONFLICT ({conflict_sql})
        DO UPDATE SET {update_sql}
    """
    values = [tuple(_naive_utc(row.get(col)) for col in columns) for row in rows]

    async with hub_pool.acquire() as conn:
        async with conn.transaction():
            await conn.executemany(sql, values)

    return len(rows)


async def _replace_scoped_rows(
    hub_pool: asyncpg.Pool,
    table: str,
    scope_column: str,
    scope_values: list[Any],
    rows: list[dict[str, Any]],
    columns: list[str],
) -> int:
    rows = _dedupe_rows_for_table(table, rows)
    async with hub_pool.acquire() as conn:
        async with conn.transaction():
            if scope_values:
                placeholders = ", ".join(f"${index}" for index in range(1, len(scope_values) + 1))
                await conn.execute(
                    f'DELETE FROM {_hub_relation(table)} WHERE "{scope_column}" IN ({placeholders})',
                    *scope_values,
                )
            if rows:
                col_sql = ", ".join(f'"{col}"' for col in columns)
                placeholders = ", ".join(f"${index}" for index in range(1, len(columns) + 1))
                await conn.executemany(
                    f"INSERT INTO {_hub_relation(table)} ({col_sql}) VALUES ({placeholders})",
                    [tuple(_naive_utc(row.get(col)) for col in columns) for row in rows],
                )
    return len(rows)


async def _replace_all_rows(
    hub_pool: asyncpg.Pool,
    table: str,
    rows: list[dict[str, Any]],
    columns: list[str],
) -> int:
    """Replace the entire contents of `table` with `rows`.

    Only safe for tables whose sync query always fetches the FULL current
    source state on every call (no incremental watermark filtering) -- e.g.
    sync_tournaments's queries have no WHERE-updated_at clause, so `rows` here
    already represents 100% of what should exist. This is what makes a
    deletion at the source (a whole tournament, a team dropped from one, a
    fixture removed) actually disappear from the mirrored hub schema, instead
    of lingering there forever the way a plain upsert would.
    """
    rows = _dedupe_rows_for_table(table, rows)
    async with hub_pool.acquire() as conn:
        async with conn.transaction():
            await conn.execute(f"DELETE FROM {_hub_relation(table)}")
            if rows:
                col_sql = ", ".join(f'"{col}"' for col in columns)
                placeholders = ", ".join(f"${index}" for index in range(1, len(columns) + 1))
                await conn.executemany(
                    f"INSERT INTO {_hub_relation(table)} ({col_sql}) VALUES ({placeholders})",
                    [tuple(_naive_utc(row.get(col)) for col in columns) for row in rows],
                )
    return len(rows)


def _rows_affected(status: str) -> int:
    try:
        return int(str(status).split()[-1])
    except Exception:
        return 0


async def _delete_renumbered_match_conflicts(hub_pool: asyncpg.Pool, rows: list[dict[str, Any]]) -> int:
    """hub_matches was mirrored, then frozen stale for a while (see
    sync_matches), and in that window core.matches' internal match_stats_id
    for some matches was renumbered by a reimport while the human-readable
    match_id stayed the same. _upsert_rows only matches conflicts on
    match_stats_id (the primary key), so re-inserting those matches under
    their new id collides with the old row on match_id's UNIQUE constraint
    instead. core.matches.external_match_id is itself UNIQUE, so within one
    fetch `rows` can't contain two entries sharing a match_id -- meaning any
    existing mirrored row whose match_id is in this batch but whose
    match_stats_id isn't the one true incoming id for that match_id is
    definitely the stale duplicate, safe to remove before upserting.
    """
    match_ids = [row["match_id"] for row in rows if row.get("match_id") is not None]
    match_stats_ids = [row["match_stats_id"] for row in rows if row.get("match_stats_id") is not None]
    if not match_ids or not match_stats_ids:
        return 0
    async with hub_pool.acquire() as conn:
        status = await conn.execute(
            f"""
            DELETE FROM {_hub_relation("hub_matches")}
            WHERE match_id = ANY($1::text[])
              AND match_stats_id <> ALL($2::int[])
            """,
            match_ids,
            match_stats_ids,
        )
    return _rows_affected(status)


async def _delete_stale_event_conflicts(hub_pool: asyncpg.Pool, rows: list[dict[str, Any]]) -> int:
    """Same problem as _delete_renumbered_match_conflicts, for hub_match_events:
    delete any existing row whose source_event_id (the PRIMARY KEY) is about
    to be re-inserted, regardless of which match_stats_id it's currently
    sitting under. Safe/idempotent -- a no-op when no such stale row exists.
    """
    source_event_ids = [row["source_event_id"] for row in rows if row.get("source_event_id") is not None]
    if not source_event_ids:
        return 0
    async with hub_pool.acquire() as conn:
        status = await conn.execute(
            f"""
            DELETE FROM {_hub_relation("hub_match_events")}
            WHERE source_event_id = ANY($1::text[])
            """,
            source_event_ids,
        )
    return _rows_affected(status)


async def _prune_missing_rows(
    hub_pool: asyncpg.Pool,
    table: str,
    key_column: str,
    current_keys: list[Any],
) -> int:
    """Delete rows from `table` whose `key_column` is not present in
    `current_keys`. Only call this with the FULL current set of source keys
    (i.e. during a force_full sync) -- during an incremental sync, `rows` is
    only the recently-changed subset, and using that as the "keep" set would
    wrongly delete every row outside the incremental window.
    """
    if not current_keys:
        # An apparently-empty full fetch is far more likely a fetch problem
        # than every row genuinely having been deleted -- refusing to prune
        # is the safer default here.
        return 0
    async with hub_pool.acquire() as conn:
        placeholders = ", ".join(f"${index}" for index in range(1, len(current_keys) + 1))
        status = await conn.execute(
            f'DELETE FROM {_hub_relation(table)} WHERE "{key_column}" NOT IN ({placeholders})',
            *current_keys,
        )
    return _rows_affected(status)


async def _mark_sync_state(
    hub_pool: asyncpg.Pool,
    key: str,
    status: str,
    rows: int,
    error: str | None = None,
    source_updated_at: datetime | None = None,
) -> None:
    await hub_pool.execute(
        f"""
        INSERT INTO {_hub_relation('hub_sync_state')} (
            sync_key,
            last_synced_at,
            last_source_updated_at,
            rows_synced,
            status,
            error_message,
            updated_at
        )
        VALUES ($1, NOW(), $2, $3, $4, $5, NOW())
        ON CONFLICT (sync_key)
        DO UPDATE SET
            last_synced_at = EXCLUDED.last_synced_at,
            last_source_updated_at = COALESCE(EXCLUDED.last_source_updated_at, {_hub_relation('hub_sync_state')}.last_source_updated_at),
            rows_synced = EXCLUDED.rows_synced,
            status = EXCLUDED.status,
            error_message = EXCLUDED.error_message,
            updated_at = NOW()
        """,
        key,
        _naive_utc(source_updated_at),
        rows,
        status,
        error,
    )


async def _get_hub_table_columns(hub_pool: asyncpg.Pool, table: str) -> set[str]:
    rows = await hub_pool.fetch(
        """
        SELECT column_name
        FROM information_schema.columns
        WHERE table_schema = $1
          AND table_name = $2
        """,
        config.HUB_POSTGRES_SCHEMA,
        table,
    )
    return {str(row["column_name"]) for row in rows}


async def _has_table(pg_pool: asyncpg.Pool, schema_name: str, table_name: str) -> bool:
    row = await pg_pool.fetchrow(
        """
        SELECT 1
        FROM information_schema.tables
        WHERE table_schema = $1
          AND table_name = $2
        LIMIT 1
        """,
        schema_name,
        table_name,
    )
    return bool(row)


async def _fetch_changed_match_scope_from_match_stats(
    pg_pool: asyncpg.Pool,
    watermark: datetime | None,
) -> tuple[list[int], datetime | None]:
    if watermark is None:
        return [], None

    rows = _rows_as_dicts(await pg_pool.fetch(
        """
        SELECT
            m.match_id AS match_stats_id,
            COALESCE(m.updated_at, m.source_updated_at, m.played_at) AS changed_at
        FROM core.matches m
        WHERE COALESCE(m.updated_at, m.source_updated_at, m.played_at) > $1
        """,
        watermark,
    ))
    scope_ids = sorted({int(row["match_stats_id"]) for row in rows if row.get("match_stats_id") is not None})
    return scope_ids, _max_source_updated_at(rows, "changed_at")


async def _fetch_changed_match_scope_for_player_stats(
    pg_pool: asyncpg.Pool,
    watermark: datetime | None,
) -> tuple[list[int], datetime | None]:
    if watermark is None:
        return [], None

    rows = _rows_as_dicts(await pg_pool.fetch(
        """
        SELECT
            changed.match_stats_id,
            MAX(changed.changed_at) AS changed_at
        FROM (
            SELECT
                m.match_id AS match_stats_id,
                COALESCE(m.updated_at, m.source_updated_at, m.played_at) AS changed_at
            FROM core.matches m
            WHERE COALESCE(m.updated_at, m.source_updated_at, m.played_at) > $1

            UNION ALL

            SELECT
                mpe.match_id AS match_stats_id,
                COALESCE(mpe.updated_at, m.updated_at, m.source_updated_at, m.played_at) AS changed_at
            FROM core.match_player_entries mpe
            JOIN core.matches m ON m.match_id = mpe.match_id
            WHERE COALESCE(mpe.updated_at, m.updated_at, m.source_updated_at, m.played_at) > $1
        ) changed
        GROUP BY changed.match_stats_id
        """,
        watermark,
    ))
    scope_ids = sorted({int(row["match_stats_id"]) for row in rows if row.get("match_stats_id") is not None})
    return scope_ids, _max_source_updated_at(rows, "changed_at")


async def _fetch_repair_scope_for_player_stats(hub_pool: asyncpg.Pool) -> list[int]:
    rows = _rows_as_dicts(await hub_pool.fetch(
        f"""
        SELECT m.match_id AS match_stats_id
        FROM core.matches m
        LEFT JOIN {_hub_relation("hub_match_player_stats")} h
          ON h.match_stats_id = m.match_id
        WHERE LOWER(BTRIM(COALESCE(m.home_team_name_snapshot, ''))) = LOWER(BTRIM(COALESCE(m.away_team_name_snapshot, '')))
        GROUP BY m.match_id
        HAVING COUNT(DISTINCT CASE WHEN h.team_side IN ('home', 'away') THEN h.team_side END) < 2
        """
    ))
    return sorted({int(row["match_stats_id"]) for row in rows if row.get("match_stats_id") is not None})


async def _fetch_changed_match_scope_for_events(
    pg_pool: asyncpg.Pool,
    watermark: datetime | None,
) -> tuple[list[int], datetime | None]:
    if watermark is None:
        return [], None

    rows = _rows_as_dicts(await pg_pool.fetch(
        """
        SELECT
            changed.match_stats_id,
            MAX(changed.changed_at) AS changed_at
        FROM (
            SELECT
                m.match_id AS match_stats_id,
                COALESCE(m.updated_at, m.source_updated_at, m.played_at) AS changed_at
            FROM core.matches m
            WHERE COALESCE(m.updated_at, m.source_updated_at, m.played_at) > $1

            UNION ALL

            SELECT
                me.match_id AS match_stats_id,
                COALESCE(me.created_at, m.updated_at, m.source_updated_at, m.played_at) AS changed_at
            FROM core.match_events me
            JOIN core.matches m ON m.match_id = me.match_id
            WHERE COALESCE(me.created_at, m.updated_at, m.source_updated_at, m.played_at) > $1
        ) changed
        GROUP BY changed.match_stats_id
        """,
        watermark,
    ))
    scope_ids = sorted({int(row["match_stats_id"]) for row in rows if row.get("match_stats_id") is not None})
    return scope_ids, _max_source_updated_at(rows, "changed_at")


async def sync_players(pg_pool: asyncpg.Pool, hub_pool: asyncpg.Pool, *, force_full: bool = False) -> SyncResult:
    # hub.player_summaries (the table this used to read from) is schema-only --
    # nothing in the bot or database populates it, so it's permanently empty.
    # Read core.accounts + core.player_ratings_current directly instead, the
    # same way sync_tournaments and sync_match_lineups already do.
    watermark = await _resolve_watermark(hub_pool, "hub_players", force_full=force_full)
    params: list[Any] = []
    where_sql = ""
    if watermark is not None:
        where_sql = "WHERE (a.updated_at > $1 OR prc.updated_at > $1)"
        params.append(watermark)
    rows = _rows_as_dicts(await pg_pool.fetch(
        f"""
        SELECT
            COALESCE(asi.steam_id_legacy, a.account_id::text) AS steam_id,
            di.discord_user_id::text AS discord_id,
            COALESCE(a.display_name, di.global_name, di.username, asi.steam_profile_name, asi.steam_id_legacy, a.account_id::text) AS display_name,
            primary_pos.position_code AS primary_position,
            prc.rating,
            prc.atk_rating,
            prc.mid_rating,
            prc.def_rating,
            prc.gk_rating,
            prc.total_appearances AS appearances,
            prc.total_minutes,
            prc.last_match_at,
            a.created_at AS registered_at,
            GREATEST(a.updated_at, prc.updated_at) AS source_updated_at
        FROM core.accounts a
        JOIN core.player_ratings_current prc ON prc.account_id = a.account_id
        LEFT JOIN LATERAL (
            SELECT steam_id_legacy, steam_profile_name
            FROM core.account_steam_identities
            WHERE account_id = a.account_id
              AND is_active = TRUE
            ORDER BY is_primary DESC, linked_at ASC, steam_identity_id ASC
            LIMIT 1
        ) asi ON TRUE
        LEFT JOIN LATERAL (
            SELECT discord_user_id, global_name, username
            FROM core.account_discord_identities
            WHERE account_id = a.account_id
            ORDER BY is_primary DESC, linked_at ASC, discord_identity_id ASC
            LIMIT 1
        ) di ON TRUE
        LEFT JOIN LATERAL (
            SELECT position_code
            FROM core.match_player_entries
            WHERE account_id = a.account_id
              AND position_code IS NOT NULL
            GROUP BY position_code
            ORDER BY COUNT(*) DESC
            LIMIT 1
        ) primary_pos ON TRUE
        {where_sql}
        """,
        *params,
    ))
    _normalize_identifier_fields(rows, "steam_id")
    _normalize_discord_identifier_fields(rows, "discord_id")
    max_source_updated_at = _max_source_updated_at(rows)

    synced = await _upsert_rows(
        hub_pool,
        "hub_players",
        rows,
        [
            "steam_id", "discord_id", "display_name", "primary_position", "rating",
            "atk_rating", "mid_rating", "def_rating", "gk_rating", "appearances",
            "total_minutes", "last_match_at", "registered_at", "source_updated_at",
        ],
    )
    if watermark is None:
        # `rows` is the FULL current source set (no incremental filter was
        # applied), so anything not in it was deleted/renamed at the source --
        # prune it here instead of leaving it mirrored forever.
        await _prune_missing_rows(
            hub_pool, "hub_players", "steam_id",
            [row["steam_id"] for row in rows if row.get("steam_id")],
        )

    return SyncResult("hub_players", synced, max_source_updated_at)


async def sync_teams(pg_pool: asyncpg.Pool, hub_pool: asyncpg.Pool, *, force_full: bool = False) -> SyncResult:
    # hub.team_summaries is schema-only (same situation as hub.player_summaries
    # in sync_players) -- read core.teams directly instead. average_rating has
    # no equivalent either: core.team_ratings_current is never populated by
    # anything, so it's computed here from active roster members' current
    # ratings, the same thing the bot's own (now-removed) weekly average-rating
    # job used to do, just as part of this query instead of a separate job.
    watermark = await _resolve_watermark(hub_pool, "hub_teams", force_full=force_full)
    params: list[Any] = []
    where_sql = "WHERE t.discord_guild_id IS NOT NULL"
    if watermark is not None:
        where_sql += " AND (t.updated_at > $1 OR team_avg.max_rating_updated_at > $1)"
        params.append(watermark)
    rows = _rows_as_dicts(await pg_pool.fetch(
        f"""
        SELECT
            t.discord_guild_id::text AS guild_id,
            t.name,
            t.short_name,
            t.crest_url,
            cap_di.discord_user_id::text AS captain_discord_id,
            COALESCE(cap_a.display_name, cap_di.global_name, cap_di.username) AS captain_name,
            team_avg.average_rating,
            (t.team_type = 'national') AS is_national_team,
            (t.team_type = 'mix') AS is_mix_team,
            t.created_at,
            GREATEST(t.updated_at, COALESCE(team_avg.max_rating_updated_at, t.updated_at)) AS source_updated_at
        FROM core.teams t
        LEFT JOIN LATERAL (
            SELECT tm.account_id
            FROM core.team_memberships tm
            WHERE tm.team_id = t.team_id
              AND tm.membership_role = 'captain'
              AND tm.left_at IS NULL
            ORDER BY tm.joined_at ASC
            LIMIT 1
        ) cap ON TRUE
        LEFT JOIN core.accounts cap_a ON cap_a.account_id = cap.account_id
        LEFT JOIN LATERAL (
            SELECT discord_user_id, global_name, username
            FROM core.account_discord_identities
            WHERE account_id = cap.account_id
            ORDER BY is_primary DESC, linked_at ASC, discord_identity_id ASC
            LIMIT 1
        ) cap_di ON TRUE
        LEFT JOIN LATERAL (
            SELECT
                ROUND(AVG(prc.rating)::numeric, 2) AS average_rating,
                MAX(prc.updated_at) AS max_rating_updated_at
            FROM core.team_memberships tm
            JOIN core.player_ratings_current prc ON prc.account_id = tm.account_id
            WHERE tm.team_id = t.team_id
              AND tm.left_at IS NULL
              AND prc.rating IS NOT NULL
        ) team_avg ON TRUE
        {where_sql}
        """,
        *params,
    ))
    _normalize_identifier_fields(rows, "guild_id")
    _normalize_discord_identifier_fields(rows, "captain_discord_id")
    for row in rows:
        if not row.get("short_name"):
            row["short_name"] = _short_name(row.get("name"))
    max_source_updated_at = _max_source_updated_at(rows)

    synced = await _upsert_rows(
        hub_pool,
        "hub_teams",
        rows,
        [
            "guild_id", "name", "short_name", "crest_url", "captain_discord_id",
            "captain_name", "average_rating", "is_national_team", "is_mix_team",
            "created_at", "source_updated_at",
        ],
    )
    if watermark is None:
        # See sync_players -- `rows` is the full current source set here too.
        await _prune_missing_rows(
            hub_pool, "hub_teams", "guild_id",
            [row["guild_id"] for row in rows if row.get("guild_id")],
        )

    return SyncResult("hub_teams", synced, max_source_updated_at)


async def sync_matches(pg_pool: asyncpg.Pool, hub_pool: asyncpg.Pool, *, force_full: bool = False) -> SyncResult:
    # hub.match_summaries is schema-only, same situation as the two functions
    # above -- read core.matches directly (sync_match_lineups already does
    # this for the same match data, this just brings the match-overview row
    # itself in line with that). MVP is resolved from match_player_entries'
    # own is_match_mvp flag instead of a precomputed mvp_* column set.
    watermark = await _resolve_watermark(hub_pool, "hub_matches", force_full=force_full)
    params: list[Any] = []
    where_sql = ""
    if watermark is not None:
        where_sql = "WHERE m.updated_at > $1"
        params.append(watermark)
    rows = _rows_as_dicts(await pg_pool.fetch(
        f"""
        SELECT
            m.match_id AS match_stats_id,
            m.external_match_id AS match_id,
            m.played_at AS match_datetime,
            ht.discord_guild_id::text AS home_guild_id,
            at.discord_guild_id::text AS away_guild_id,
            m.home_team_name_snapshot AS home_team_name,
            m.away_team_name_snapshot AS away_team_name,
            m.home_score,
            m.away_score,
            m.game_format AS game_type,
            COALESCE(m.went_extra_time, false) AS extratime,
            COALESCE(m.went_penalties, false) AS penalties,
            COALESCE(m.comeback_flag, false) AS comeback_flag,
            m.source_filename,
            mvp.steam_id AS mvp_steam_id,
            mvp.player_name AS mvp_player_name,
            mvp.match_rating AS mvp_match_rating,
            m.updated_at AS source_updated_at
        FROM core.matches m
        LEFT JOIN core.teams ht ON ht.team_id = m.home_team_id
        LEFT JOIN core.teams at ON at.team_id = m.away_team_id
        LEFT JOIN LATERAL (
            SELECT
                COALESCE(asi.steam_id_legacy, mpe.steam_id_legacy_snapshot, mpe.account_id::text) AS steam_id,
                COALESCE(a.display_name, mpe.player_name_snapshot, asi.steam_profile_name, asi.steam_id_legacy, mpe.account_id::text) AS player_name,
                mpe.match_rating
            FROM core.match_player_entries mpe
            LEFT JOIN core.accounts a ON a.account_id = mpe.account_id
            LEFT JOIN LATERAL (
                SELECT steam_id_legacy, steam_profile_name
                FROM core.account_steam_identities
                WHERE account_id = mpe.account_id
                  AND is_active = TRUE
                ORDER BY is_primary DESC, linked_at ASC, steam_identity_id ASC
                LIMIT 1
            ) asi ON TRUE
            WHERE mpe.match_id = m.match_id
              AND mpe.is_match_mvp = TRUE
            LIMIT 1
        ) mvp ON TRUE
        {where_sql}
        """,
        *params,
    ))
    _normalize_identifier_fields(rows, "match_id", "home_guild_id", "away_guild_id", "mvp_steam_id")
    max_source_updated_at = _max_source_updated_at(rows)

    await _delete_renumbered_match_conflicts(hub_pool, rows)

    return SyncResult(
        "hub_matches",
        await _upsert_rows(
            hub_pool,
            "hub_matches",
            rows,
            [
                "match_stats_id", "match_id", "match_datetime", "home_guild_id",
                "away_guild_id", "home_team_name", "away_team_name", "home_score",
                "away_score", "game_type", "extratime", "penalties", "comeback_flag",
                "source_filename", "mvp_steam_id", "mvp_player_name", "mvp_match_rating",
                "source_updated_at",
            ],
        ),
        max_source_updated_at,
    )


async def sync_match_lineups(pg_pool: asyncpg.Pool, hub_pool: asyncpg.Pool, *, force_full: bool = False) -> SyncResult:
    watermark = await _resolve_watermark(hub_pool, "hub_match_lineups", force_full=force_full)
    scope_ids, max_scope_updated_at = await _fetch_changed_match_scope_from_match_stats(pg_pool, watermark)

    if watermark is not None and not scope_ids:
        return SyncResult("hub_match_lineups", 0, None)

    params: list[Any] = []
    where_sql = ""
    if scope_ids:
        # This is spliced in after the CTE's own `WHERE mpe.team_side IN (...)`
        # (see below), so it must be an AND onto that clause, not a second
        # WHERE -- and `m`/`match_id` are this query's real aliases (there is
        # no `ms` table here at all). Both were wrong, which meant this
        # crashed with a SQL syntax error on every incremental run where at
        # least one match had changed -- i.e. effectively always.
        where_sql = "AND m.match_id = ANY($1::int[])"
        params.append(scope_ids)

    rows = _rows_as_dicts(await pg_pool.fetch(
        f"""
        WITH lineup_rows AS (
            SELECT
                m.match_id AS match_stats_id,
                mpe.team_side AS side,
                COALESCE(asi.steam_id_legacy, mpe.steam_id_legacy_snapshot, mpe.account_id::text) AS steam_id,
                t.discord_guild_id::text AS team_guild_id,
                COALESCE(a.display_name, mpe.player_name_snapshot, asi.steam_profile_name, asi.steam_id_legacy, mpe.account_id::text, 'Unknown') AS player_name,
                mpe.position_code,
                COALESCE(mpe.started_on_field, mpe.participation_status = 'started') AS started,
                ROW_NUMBER() OVER (
                    PARTITION BY m.match_id, mpe.team_side
                    ORDER BY
                        CASE COALESCE(mpe.position_code, '')
                            WHEN 'GK' THEN 1
                            WHEN 'LB' THEN 2
                            WHEN 'CB' THEN 3
                            WHEN 'RB' THEN 4
                            WHEN 'LM' THEN 5
                            WHEN 'CM' THEN 6
                            WHEN 'RM' THEN 7
                            WHEN 'LW' THEN 8
                            WHEN 'CF' THEN 9
                            WHEN 'RW' THEN 10
                            ELSE 99
                        END,
                        COALESCE(mpe.started_on_field, FALSE) DESC,
                        COALESCE(mpe.is_match_mvp, FALSE) DESC,
                        COALESCE(a.display_name, mpe.player_name_snapshot, asi.steam_profile_name, asi.steam_id_legacy, mpe.account_id::text, 'Unknown') ASC,
                        mpe.match_player_entry_id ASC
                )::int AS slot_order,
                GREATEST(
                    COALESCE(mpe.updated_at, m.updated_at, m.source_updated_at, m.played_at),
                    COALESCE(m.updated_at, m.source_updated_at, m.played_at)
                ) AS source_updated_at
            FROM core.match_player_entries mpe
            JOIN core.matches m ON m.match_id = mpe.match_id
            LEFT JOIN core.teams t
              ON t.team_id = COALESCE(
                    mpe.team_id,
                    CASE
                        WHEN mpe.team_side = 'home' THEN m.home_team_id
                        WHEN mpe.team_side = 'away' THEN m.away_team_id
                        ELSE NULL
                    END
                )
            LEFT JOIN core.accounts a ON a.account_id = mpe.account_id
            LEFT JOIN LATERAL (
                SELECT steam_id_legacy, steam_profile_name
                FROM core.account_steam_identities
                WHERE account_id = mpe.account_id
                  AND is_active = TRUE
                ORDER BY is_primary DESC, linked_at ASC, steam_identity_id ASC
                LIMIT 1
            ) asi ON TRUE
            WHERE mpe.team_side IN ('home', 'away')
            {where_sql}
        )
        SELECT
            match_stats_id,
            side,
            steam_id,
            team_guild_id,
            player_name,
            position_code,
            started,
            slot_order,
            source_updated_at
        FROM lineup_rows
        WHERE steam_id IS NOT NULL
        """,
        *params,
    ))
    _normalize_identifier_fields(rows, "steam_id", "team_guild_id")

    if watermark is None:
        scope_ids = sorted({int(row["match_stats_id"]) for row in rows if row.get("match_stats_id") is not None})
        max_scope_updated_at = _max_source_updated_at(rows)

    return SyncResult(
        "hub_match_lineups",
        await _replace_scoped_rows(
            hub_pool,
            "hub_match_lineups",
            "match_stats_id",
            scope_ids,
            rows,
            [
                "match_stats_id", "side", "steam_id", "team_guild_id", "player_name",
                "position_code", "started", "slot_order",
            ],
        ),
        max_scope_updated_at,
    )


async def sync_match_player_stats(pg_pool: asyncpg.Pool, hub_pool: asyncpg.Pool, *, force_full: bool = False) -> SyncResult:
    watermark = await _resolve_watermark(hub_pool, "hub_match_player_stats", force_full=force_full)
    scope_ids, max_scope_updated_at = await _fetch_changed_match_scope_for_player_stats(pg_pool, watermark)
    if watermark is not None:
        repair_scope_ids = await _fetch_repair_scope_for_player_stats(hub_pool)
        if repair_scope_ids:
            scope_ids = sorted({*scope_ids, *repair_scope_ids})

    if watermark is not None and not scope_ids:
        return SyncResult("hub_match_player_stats", 0, None)

    params: list[Any] = []
    where_sql = ""
    if scope_ids:
        where_sql = "WHERE m.match_id = ANY($1::int[])"
        params.append(scope_ids)

    rows = _rows_as_dicts(await pg_pool.fetch(
        f"""
        SELECT
            mpe.match_player_entry_id AS source_player_match_data_id,
            m.match_id AS match_stats_id,
            m.external_match_id AS match_id,
            COALESCE(asi.steam_id_legacy, mpe.steam_id_legacy_snapshot, mpe.account_id::text) AS steam_id,
            mpe.team_side,
            t.discord_guild_id::text AS team_guild_id,
            COALESCE(t.name, CASE WHEN mpe.team_side = 'home' THEN m.home_team_name_snapshot ELSE m.away_team_name_snapshot END) AS guild_team_name,
            COALESCE(a.display_name, mpe.player_name_snapshot, asi.steam_profile_name, asi.steam_id_legacy, mpe.account_id::text, 'Unknown') AS player_name,
            mpe.position_code,
            mpe.participation_status AS status,
            mpe.match_rating,
            COALESCE(mpe.is_match_mvp, false) AS is_match_mvp,
            COALESCE(mpe.goals, 0) AS goals,
            COALESCE(mpe.assists, 0) AS assists,
            COALESCE(mpe.second_assists, 0) AS second_assists,
            COALESCE(mpe.shots, 0) AS shots,
            COALESCE(mpe.shots_on_target, 0) AS shots_on_goal,
            COALESCE(mpe.passes_completed, 0) AS passes_completed,
            COALESCE(mpe.passes_attempted, 0) AS passes_attempted,
            COALESCE(mpe.pass_accuracy_pct, 0) AS pass_accuracy,
            COALESCE(mpe.chances_created, 0) AS chances_created,
            COALESCE(mpe.key_passes, 0) AS key_passes,
            COALESCE(mpe.interceptions, 0) AS interceptions,
            COALESCE(mpe.tackles, 0) AS tackles,
            COALESCE(mpe.tackles_completed, 0) AS sliding_tackles_completed,
            COALESCE(mpe.fouls_committed, 0) AS fouls,
            COALESCE(mpe.fouls_suffered, 0) AS fouls_suffered,
            COALESCE(mpe.yellow_cards, 0) AS yellow_cards,
            (COALESCE(mpe.red_cards, 0) + COALESCE(mpe.second_yellow_reds, 0)) AS red_cards,
            COALESCE(mpe.own_goals, 0) AS own_goals,
            COALESCE(mpe.saves, 0) AS keeper_saves,
            COALESCE(mpe.saves_caught, 0) AS keeper_saves_caught,
            COALESCE(mpe.goals_conceded, 0) AS goals_conceded,
            COALESCE(mpe.free_kicks, 0) AS free_kicks,
            COALESCE(mpe.penalties_taken, 0) AS penalties,
            COALESCE(mpe.corners, 0) AS corners,
            COALESCE(mpe.throw_ins, 0) AS throw_ins,
            COALESCE(mpe.goal_kicks, 0) AS goal_kicks,
            COALESCE(mpe.offsides, 0) AS offsides,
            COALESCE(mpe.possession_pct, 0) AS possession,
            COALESCE(mpe.seconds_played, 0) AS time_played,
            COALESCE(mpe.distance_meters, 0) AS distance_covered,
            GREATEST(
                COALESCE(mpe.updated_at, m.updated_at, m.source_updated_at, m.played_at),
                COALESCE(m.updated_at, m.source_updated_at, m.played_at)
            ) AS source_updated_at
        FROM core.match_player_entries mpe
        JOIN core.matches m ON m.match_id = mpe.match_id
        LEFT JOIN core.teams t
          ON t.team_id = COALESCE(
                mpe.team_id,
                CASE
                    WHEN mpe.team_side = 'home' THEN m.home_team_id
                    WHEN mpe.team_side = 'away' THEN m.away_team_id
                    ELSE NULL
                END
            )
        LEFT JOIN core.accounts a ON a.account_id = mpe.account_id
        LEFT JOIN LATERAL (
            SELECT steam_id_legacy, steam_profile_name
            FROM core.account_steam_identities
            WHERE account_id = mpe.account_id
              AND is_active = TRUE
            ORDER BY is_primary DESC, linked_at ASC, steam_identity_id ASC
            LIMIT 1
        ) asi ON TRUE
        {where_sql}
        """,
        *params,
    ))
    _normalize_identifier_fields(rows, "match_id", "steam_id", "team_guild_id")

    if watermark is None:
        scope_ids = sorted({int(row["match_stats_id"]) for row in rows if row.get("match_stats_id") is not None})
        max_scope_updated_at = _max_source_updated_at(rows)

    available_columns = await _get_hub_table_columns(hub_pool, "hub_match_player_stats")
    desired_columns = [
        "source_player_match_data_id", "match_stats_id", "match_id", "steam_id",
        "team_guild_id", "team_side", "guild_team_name", "player_name",
        "position_code", "status", "match_rating", "is_match_mvp", "goals",
        "assists", "second_assists", "shots", "shots_on_goal", "passes_completed",
        "passes_attempted", "pass_accuracy", "chances_created", "key_passes",
        "interceptions", "tackles", "sliding_tackles_completed", "fouls",
        "fouls_suffered", "yellow_cards", "red_cards", "own_goals",
        "keeper_saves", "keeper_saves_caught", "goals_conceded", "free_kicks",
        "penalties", "corners", "throw_ins", "goal_kicks", "offsides",
        "possession", "time_played", "distance_covered", "source_updated_at",
    ]
    insert_columns = [column for column in desired_columns if column in available_columns]

    return SyncResult(
        "hub_match_player_stats",
        await _replace_scoped_rows(
            hub_pool,
            "hub_match_player_stats",
            "match_stats_id",
            scope_ids,
            rows,
            insert_columns,
        ),
        max_scope_updated_at,
    )


async def sync_match_events(pg_pool: asyncpg.Pool, hub_pool: asyncpg.Pool, *, force_full: bool = False) -> SyncResult:
    watermark = await _resolve_watermark(hub_pool, "hub_match_events", force_full=force_full)
    scope_ids, max_scope_updated_at = await _fetch_changed_match_scope_for_events(pg_pool, watermark)

    if watermark is not None and not scope_ids:
        return SyncResult("hub_match_events", 0, None)

    params: list[Any] = []
    where_sql = ""
    if scope_ids:
        where_sql = "WHERE me.match_id = ANY($1::int[])"
        params.append(scope_ids)

    rows = _rows_as_dicts(await pg_pool.fetch(
        f"""
        SELECT
            me.match_event_id AS source_event_id,
            me.match_id AS match_stats_id,
            m.external_match_id AS match_id,
            me.event_index,
            me.event_type,
            COALESCE(me.raw_event_type, me.event_type) AS raw_event,
            me.team_side,
            CASE
                WHEN t.discord_guild_id IS NOT NULL THEN t.discord_guild_id::text
                WHEN me.team_side = 'home' AND ht.discord_guild_id IS NOT NULL THEN ht.discord_guild_id::text
                WHEN me.team_side = 'away' AND at.discord_guild_id IS NOT NULL THEN at.discord_guild_id::text
                ELSE NULL
            END AS team_guild_id,
            me.period_label AS period,
            me.raw_second,
            me.match_second,
            me.minute_mark AS minute,
            me.clock_label AS clock,
            COALESCE(actor_asi.steam_id_legacy, me.actor_steam_id_legacy_snapshot, me.actor_account_id::text) AS player1_steam_id,
            COALESCE(secondary_asi.steam_id_legacy, me.secondary_steam_id_legacy_snapshot, me.secondary_account_id::text) AS player2_steam_id,
            COALESCE(tertiary_asi.steam_id_legacy, me.tertiary_steam_id_legacy_snapshot, me.tertiary_account_id::text) AS player3_steam_id,
            me.body_part,
            me.x_raw AS x,
            me.y_raw AS y,
            me.x_norm AS norm_x,
            me.y_norm AS norm_y,
            me.payload AS raw_event_payload,
            COALESCE(me.created_at, m.updated_at, m.source_updated_at, m.played_at) AS source_updated_at
        FROM core.match_events me
        JOIN core.matches m ON m.match_id = me.match_id
        LEFT JOIN core.teams t ON t.team_id = me.team_id
        LEFT JOIN core.teams ht ON ht.team_id = m.home_team_id
        LEFT JOIN core.teams at ON at.team_id = m.away_team_id
        LEFT JOIN LATERAL (
            SELECT steam_id_legacy
            FROM core.account_steam_identities
            WHERE account_id = me.actor_account_id
              AND is_active = TRUE
            ORDER BY is_primary DESC, linked_at ASC, steam_identity_id ASC
            LIMIT 1
        ) actor_asi ON TRUE
        LEFT JOIN LATERAL (
            SELECT steam_id_legacy
            FROM core.account_steam_identities
            WHERE account_id = me.secondary_account_id
              AND is_active = TRUE
            ORDER BY is_primary DESC, linked_at ASC, steam_identity_id ASC
            LIMIT 1
        ) secondary_asi ON TRUE
        LEFT JOIN LATERAL (
            SELECT steam_id_legacy
            FROM core.account_steam_identities
            WHERE account_id = me.tertiary_account_id
              AND is_active = TRUE
            ORDER BY is_primary DESC, linked_at ASC, steam_identity_id ASC
            LIMIT 1
        ) tertiary_asi ON TRUE
        {where_sql}
        """,
        *params,
    ))
    _normalize_identifier_fields(
        rows,
        "source_event_id",
        "match_id",
        "team_guild_id",
        "player1_steam_id",
        "player2_steam_id",
        "player3_steam_id",
    )

    if watermark is None:
        scope_ids = sorted({int(row["match_stats_id"]) for row in rows if row.get("match_stats_id") is not None})
        max_scope_updated_at = _max_source_updated_at(rows)

    # Same class of bug as hub_matches (see _delete_renumbered_match_conflicts):
    # core.match_events.match_event_id can end up reassigned to a different
    # match by a reimport. _replace_scoped_rows' DELETE is scoped to the
    # CURRENT match_stats_id, so a stale row still sitting under its old
    # match_stats_id never gets cleared, and the plain INSERT below then
    # collides with it on source_event_id's own PRIMARY KEY.
    await _delete_stale_event_conflicts(hub_pool, rows)

    return SyncResult(
        "hub_match_events",
        await _replace_scoped_rows(
            hub_pool,
            "hub_match_events",
            "match_stats_id",
            scope_ids,
            rows,
            [
                "source_event_id", "match_stats_id", "match_id", "event_index",
                "event_type", "raw_event", "team_side", "team_guild_id", "period",
                "raw_second", "match_second", "minute", "clock", "player1_steam_id",
                "player2_steam_id", "player3_steam_id", "body_part", "x", "y",
                "norm_x", "norm_y", "raw_event_payload",
            ],
        ),
        max_scope_updated_at,
    )


async def sync_rating_history(pg_pool: asyncpg.Pool, hub_pool: asyncpg.Pool, *, force_full: bool = False) -> SyncResult:
    watermark = await _resolve_watermark(hub_pool, "hub_player_rating_history", force_full=force_full)
    if await _has_table(pg_pool, "core", "player_rating_snapshots"):
        params: list[Any] = []
        where_sql = ""
        if watermark is not None:
            where_sql = "WHERE prs.captured_at > $1"
            params.append(watermark)
        rows = _rows_as_dicts(await pg_pool.fetch(
            f"""
            SELECT
                prs.player_rating_snapshot_id AS source_rating_history_id,
                COALESCE(asi.steam_id_legacy, prs.account_id::text) AS steam_id,
                COALESCE(a.display_name, adi.global_name, adi.username, asi.steam_profile_name, asi.steam_id_legacy, prs.account_id::text) AS player_name,
                prs.rating,
                prs.atk_rating,
                prs.mid_rating,
                prs.def_rating,
                prs.gk_rating,
                prs.main_role,
                prs.main_role_rating,
                prs.display_main_role_rating,
                prs.total_appearances,
                prs.total_minutes,
                prs.last_match_at,
                COALESCE(rr.formula_version, prs.snapshot_kind) AS formula_version,
                COALESCE(rr.source, 'snapshot') AS source,
                prs.captured_at AS rating_run_at,
                prs.captured_at AS source_updated_at
            FROM core.player_rating_snapshots prs
            LEFT JOIN core.rating_runs rr ON rr.rating_run_id = prs.rating_run_id
            LEFT JOIN core.accounts a ON a.account_id = prs.account_id
            LEFT JOIN LATERAL (
                SELECT username, global_name
                FROM core.account_discord_identities
                WHERE account_id = prs.account_id
                ORDER BY is_primary DESC, linked_at ASC, discord_identity_id ASC
                LIMIT 1
            ) adi ON TRUE
            LEFT JOIN LATERAL (
                SELECT steam_id_legacy, steam_profile_name
                FROM core.account_steam_identities
                WHERE account_id = prs.account_id
                  AND is_active = TRUE
                ORDER BY is_primary DESC, linked_at ASC, steam_identity_id ASC
                LIMIT 1
            ) asi ON TRUE
            {where_sql}
            """,
            *params,
        ))
    else:
        params = []
        where_sql = ""
        if watermark is not None:
            where_sql = "WHERE rating_run_at > $1"
            params.append(watermark)
        rows = _rows_as_dicts(await pg_pool.fetch(
            f"""
            SELECT
                id AS source_rating_history_id,
                steam_id,
                player_name,
                rating,
                atk_rating,
                mid_rating,
                def_rating,
                gk_rating,
                main_role,
                main_role_rating,
                display_main_role_rating,
                total_appearances,
                total_minutes,
                last_match_at,
                formula_version,
                source,
                rating_run_at,
                rating_run_at AS source_updated_at
            FROM player_rating_history
            {where_sql}
            """,
            *params,
        ))
    _normalize_identifier_fields(rows, "steam_id")
    max_source_updated_at = _max_source_updated_at(rows)

    return SyncResult(
        "hub_player_rating_history",
        await _upsert_rows(
            hub_pool,
            "hub_player_rating_history",
            rows,
            [
                "source_rating_history_id", "steam_id", "player_name", "rating",
                "atk_rating", "mid_rating", "def_rating", "gk_rating", "main_role",
                "main_role_rating", "display_main_role_rating", "total_appearances",
                "total_minutes", "last_match_at", "formula_version", "source",
                "rating_run_at",
            ],
        ),
        max_source_updated_at,
    )


async def sync_tournaments(pg_pool: asyncpg.Pool, hub_pool: asyncpg.Pool, *, force_full: bool = False) -> list[SyncResult]:
    tournaments = _rows_as_dicts(await pg_pool.fetch(
        """
        SELECT
            t.tournament_id,
            name,
            format_kind AS format,
            status,
            COALESCE(entry_counts.num_teams, 0) AS num_teams,
            league_count,
            points_win,
            points_draw,
            points_loss,
            created_at,
            COALESCE(updated_at, created_at) AS source_updated_at
        FROM core.tournaments t
        LEFT JOIN LATERAL (
            SELECT COUNT(*)::int AS num_teams
            FROM core.tournament_entries te
            WHERE te.tournament_id = t.tournament_id
        ) entry_counts ON TRUE
        """
    ))
    teams = _rows_as_dicts(await pg_pool.fetch(
        """
        SELECT
            te.tournament_entry_id AS source_id,
            te.tournament_id,
            tm.discord_guild_id::text AS guild_id,
            tm.name AS team_name,
            tm.crest_url AS team_icon,
            COALESCE(primary_phase.phase_key, 'A') AS league_key,
            te.seed
        FROM core.tournament_entries te
        JOIN core.teams tm ON tm.team_id = te.team_id
        LEFT JOIN LATERAL (
            SELECT tp.phase_key
            FROM core.tournament_standings_current tsc
            JOIN core.tournament_phases tp ON tp.tournament_phase_id = tsc.tournament_phase_id
            WHERE tp.tournament_id = te.tournament_id
              AND tsc.team_id = te.team_id
            ORDER BY tp.phase_order ASC, tp.tournament_phase_id ASC
            LIMIT 1
        ) primary_phase ON TRUE
        WHERE tm.discord_guild_id IS NOT NULL
        """
    ))
    standings = _rows_as_dicts(await pg_pool.fetch(
        """
        SELECT
            tp.tournament_id,
            tm.discord_guild_id::text AS guild_id,
            SUM(tsc.wins)::int AS wins,
            SUM(tsc.draws)::int AS draws,
            SUM(tsc.losses)::int AS losses,
            SUM(tsc.goals_for)::int AS goals_for,
            SUM(tsc.goals_against)::int AS goals_against,
            SUM(tsc.goal_difference)::int AS goal_diff,
            SUM(tsc.points)::int AS points,
            SUM(tsc.matches_played)::int AS matches_played,
            MAX(tsc.updated_at) AS source_updated_at
        FROM core.tournament_standings_current tsc
        JOIN core.tournament_phases tp ON tp.tournament_phase_id = tsc.tournament_phase_id
        JOIN core.teams tm ON tm.team_id = tsc.team_id
        WHERE tp.standings_enabled = TRUE
          AND tm.discord_guild_id IS NOT NULL
        GROUP BY tp.tournament_id, tm.discord_guild_id
        ORDER BY tp.tournament_id ASC, points DESC, goal_diff DESC, goals_for DESC, tm.discord_guild_id ASC
        """
    ))
    fixtures = _rows_as_dicts(await pg_pool.fetch(
        """
        SELECT
            tf.tournament_fixture_id AS fixture_id,
            tf.tournament_id,
            tp.phase_key AS league_key,
            tf.matchday_number AS week_number,
            COALESCE(tf.metadata->>'week_label', CASE WHEN tf.matchday_number IS NOT NULL THEN 'Matchday ' || tf.matchday_number::text ELSE NULL END) AS week_label,
            CASE
                WHEN tp.phase_type = 'group' THEN 'league'
                ELSE tp.phase_type
            END AS stage_type,
            tf.round_number,
            NULLIF(tf.bracket_slot, '')::int AS bracket_slot,
            home_team.discord_guild_id::text AS home_guild_id,
            away_team.discord_guild_id::text AS away_guild_id,
            home_team.name AS home_name,
            away_team.name AS away_name,
            tf.metadata->>'home_source' AS home_source,
            tf.metadata->>'away_source' AS away_source,
            CASE
                WHEN m.winning_team_id = home_team.team_id THEN home_team.discord_guild_id::text
                WHEN m.winning_team_id = away_team.team_id THEN away_team.discord_guild_id::text
                WHEN tf.result_type = 'home_forfeit' THEN home_team.discord_guild_id::text
                WHEN tf.result_type = 'away_forfeit' THEN away_team.discord_guild_id::text
                WHEN tf.score_home IS NOT NULL AND tf.score_away IS NOT NULL AND tf.score_home > tf.score_away THEN home_team.discord_guild_id::text
                WHEN tf.score_home IS NOT NULL AND tf.score_away IS NOT NULL AND tf.score_away > tf.score_home THEN away_team.discord_guild_id::text
                ELSE NULL
            END AS winner_guild_id,
            CASE
                WHEN COALESCE(tf.metadata->>'winner_to_fixture_id', '') ~ '^[0-9]+$'
                    THEN (tf.metadata->>'winner_to_fixture_id')::int
                ELSE NULL
            END AS winner_to_fixture_id,
            CASE
                WHEN COALESCE(tf.metadata->>'loser_to_fixture_id', '') ~ '^[0-9]+$'
                    THEN (tf.metadata->>'loser_to_fixture_id')::int
                ELSE NULL
            END AS loser_to_fixture_id,
            (tf.fixture_status = 'active') AS is_active,
            (tf.fixture_status = 'played' OR tf.played_match_id IS NOT NULL) AS is_played,
            (tf.result_type = 'draw') AS is_draw_home,
            (tf.result_type = 'draw') AS is_draw_away,
            (tf.result_type = 'home_forfeit') AS is_forfeit_home,
            (tf.result_type = 'away_forfeit') AS is_forfeit_away,
            CASE
                WHEN COALESCE(tf.metadata->>'forfeit_score', '') ~ '^[0-9]+$'
                    THEN (tf.metadata->>'forfeit_score')::int
                ELSE 10
            END AS forfeit_score,
            tf.played_match_id AS played_match_stats_id,
            m.played_at,
            tf.created_at
        FROM core.tournament_fixtures tf
        JOIN core.tournament_phases tp ON tp.tournament_phase_id = tf.tournament_phase_id
        LEFT JOIN core.tournament_entries home_entry ON home_entry.tournament_entry_id = tf.home_entry_id
        LEFT JOIN core.tournament_entries away_entry ON away_entry.tournament_entry_id = tf.away_entry_id
        LEFT JOIN core.teams home_team ON home_team.team_id = home_entry.team_id
        LEFT JOIN core.teams away_team ON away_team.team_id = away_entry.team_id
        LEFT JOIN core.matches m ON m.match_id = tf.played_match_id
        """
    ))
    _normalize_identifier_fields(teams, "guild_id")
    _normalize_identifier_fields(standings, "guild_id")
    _normalize_identifier_fields(fixtures, "home_guild_id", "away_guild_id", "winner_guild_id")
    teams = [row for row in teams if row.get("guild_id")]
    standings = [row for row in standings if row.get("guild_id")]

    tournament_max = _max_source_updated_at(tournaments)
    standings_max = _max_source_updated_at(standings)

    hub_fixture_columns = await _get_hub_table_columns(hub_pool, "hub_tournament_fixtures")
    fixture_columns = [
        "fixture_id", "tournament_id", "league_key", "week_number", "week_label",
        "stage_type", "round_number", "bracket_slot", "home_guild_id", "away_guild_id",
        "home_name", "away_name", "home_source", "away_source", "is_active",
        "is_played", "is_draw_home", "is_draw_away", "is_forfeit_home",
        "is_forfeit_away", "forfeit_score", "winner_guild_id", "winner_to_fixture_id",
        "loser_to_fixture_id", "played_match_stats_id", "played_at", "created_at",
    ]
    fixture_columns = [column for column in fixture_columns if column in hub_fixture_columns]

    # All four of these queries above fetch the FULL current source state on
    # every call (no incremental watermark filtering), so a plain upsert would
    # never reflect a deletion at the source -- a removed tournament, a team
    # dropped from one, or a deleted fixture would mirror here forever.
    # _replace_all_rows makes each table exactly match what was just fetched.
    return [
        SyncResult(
            "hub_tournaments",
            await _replace_all_rows(
                hub_pool,
                "hub_tournaments",
                tournaments,
                [
                    "tournament_id", "name", "format", "status", "num_teams",
                    "league_count", "points_win", "points_draw", "points_loss",
                    "created_at", "source_updated_at",
                ],
            ),
            tournament_max,
        ),
        SyncResult(
            "hub_tournament_teams",
            await _replace_all_rows(
                hub_pool,
                "hub_tournament_teams",
                teams,
                ["source_id", "tournament_id", "guild_id", "team_name", "team_icon", "league_key", "seed"],
            ),
            None,
        ),
        SyncResult(
            "hub_tournament_standings",
            await _replace_all_rows(
                hub_pool,
                "hub_tournament_standings",
                standings,
                [
                    "tournament_id", "guild_id", "wins", "draws", "losses", "goals_for",
                    "goals_against", "goal_diff", "points", "matches_played", "source_updated_at",
                ],
            ),
            standings_max,
        ),
        SyncResult(
            "hub_tournament_fixtures",
            await _replace_all_rows(
                hub_pool,
                "hub_tournament_fixtures",
                fixtures,
                fixture_columns,
            ),
            None,
        ),
    ]


async def sync_all(pg_pool: asyncpg.Pool, hub_pool: asyncpg.Pool, *, force_full: bool = False) -> list[SyncResult]:
    results: list[SyncResult] = []
    try:
        for syncer in (
            sync_players,
            sync_teams,
            sync_matches,
            sync_match_lineups,
            sync_match_player_stats,
            sync_match_events,
            sync_rating_history,
        ):
            result = await syncer(pg_pool, hub_pool, force_full=force_full)
            results.append(result)
            await _mark_sync_state(
                hub_pool,
                result.table,
                "ok",
                result.rows,
                source_updated_at=result.max_source_updated_at,
            )

        for result in await sync_tournaments(pg_pool, hub_pool, force_full=force_full):
            results.append(result)
            await _mark_sync_state(
                hub_pool,
                result.table,
                "ok",
                result.rows,
                source_updated_at=result.max_source_updated_at,
            )

        await _mark_sync_state(
            hub_pool,
            "full_sync",
            "ok",
            sum(r.rows for r in results),
            source_updated_at=max(
                (r.max_source_updated_at for r in results if r.max_source_updated_at is not None),
                default=None,
            ),
        )
        return results
    except Exception as exc:
        await _mark_sync_state(hub_pool, "full_sync", "error", sum(r.rows for r in results), str(exc))
        raise

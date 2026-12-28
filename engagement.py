"""Discord engagement points — ledger, caps, and award paths.

Design notes
------------
This module owns the *engagement points* economy (kept separate from $V3 and
from the Alpha/Meme caller score in `alpha_ping.py`).

Two things are deliberate:

1. **Append-only ledger first.** Every award writes a row to `engagement_events`
   BEFORE the running total moves, and each row carries a deterministic
   `event_id`. That makes awards idempotent (a retry re-derives the same id and
   is rejected by the PK), auditable, and replayable to the website. The audit
   of the existing points code found totals with no event history, which made
   awards impossible to reconcile — this avoids repeating that.

2. **The ledger remains authoritative.** A background worker mirrors absolute
   engagement and Alpha totals to the staking website. Failed requests never
   lose awards because a later sync recomputes totals from local SQLite.

Only the X-engage claim path is wired up so far; `award()` is generic so the
remaining earning paths (messages, alpha calls, votes) drop in without rework.
"""
from __future__ import annotations

import logging
import os
import sqlite3
import uuid
from collections import deque
from contextlib import closing
from datetime import datetime, timezone
from typing import Optional, Tuple

from app_paths import DATA_DIR, ensure_dirs

logger = logging.getLogger(__name__)

ensure_dirs()
DB_PATH = str(DATA_DIR / "engagement.db")

# Stable namespace for deterministic event ids. Must never change: it is what
# makes a retried award resolve to the same id instead of double-paying.
_EVENT_NS = uuid.UUID("6f9619ff-8b86-d011-b42d-00c04fc964ff")

def _env_int(name: str, default: int) -> int:
    try:
        return int(os.getenv(name, str(default)) or default)
    except ValueError:
        return default


def _env_float(name: str, default: float) -> float:
    try:
        return float(os.getenv(name, str(default)) or default)
    except ValueError:
        return default


# --- Earning rules ---------------------------------------------------------
# Honour-system X engagement: the member confirms they engaged. Kept low-value
# and hard-capped precisely because it is self-reported.
X_ENGAGE_POINTS = _env_int("ENGAGE_X_POINTS", 10)
X_ENGAGE_DAILY_CAP = _env_int("ENGAGE_X_DAILY_CAP", 3)

# Quality chat messages are stored as counts, not $V3. The staking database
# converts completed batches of 10 into rewards (1 $V3 standard / 5 $V3 in
# priority channels), which keeps retries idempotent and the payout auditable.
MSG_DAILY_CAP = _env_int("ENGAGE_MSG_DAILY_CAP", 40)
# Distinct messages can count back-to-back. Duplicate hashes, quality checks,
# account age, exclusions and the daily cap still provide spam protection.
MSG_COOLDOWN_SEC = 0
MSG_MIN_CHARS = _env_int("ENGAGE_MSG_MIN_CHARS", 24)
MSG_MIN_WORDS = _env_int("ENGAGE_MSG_MIN_WORDS", 4)

# Alpha / meme calls and community curation.
CALL_POINTS = _env_int("ENGAGE_CALL_POINTS", 25)
CALL_DAILY_CAP = _env_int("ENGAGE_CALL_DAILY_CAP", 75)
COOK_RECEIVED_POINTS = _env_int("ENGAGE_COOK_RECEIVED_POINTS", 5)
SKIP_RECEIVED_POINTS = _env_int("ENGAGE_SKIP_RECEIVED_POINTS", -3)
COOK_RECEIVED_DAILY_CAP = _env_int("ENGAGE_COOK_RECEIVED_DAILY_CAP", 50)
VOTE_CAST_POINTS = _env_int("ENGAGE_VOTE_POINTS", 3)
VOTE_CAST_DAILY_CAP = _env_int("ENGAGE_VOTE_DAILY_CAP", 30)

# Anti-abuse: brand-new accounts / members earn nothing.
MIN_ACCOUNT_AGE_DAYS = _env_int("ENGAGE_MIN_ACCOUNT_AGE_DAYS", 30)
MIN_MEMBER_AGE_HOURS = _env_int("ENGAGE_MIN_MEMBER_AGE_HOURS", 24)

# Verified holders earn a bonus on every path — ties Discord activity to the
# staking product.
HOLDER_MULTIPLIER = _env_float("ENGAGE_HOLDER_MULTIPLIER", 1.25)

# Absolute ceiling across every earning path, so no future path can be farmed
# into the ground before its own cap is tuned.
GLOBAL_DAILY_CAP = _env_int("ENGAGE_GLOBAL_DAILY_CAP", 250)


def _points_channel_ids() -> set:
    """Channels where chat earns points. Opt-in allowlist by design: an
    opt-out list would silently pay out in every new/bot-output channel."""
    raw = (os.getenv("ENGAGE_POINTS_CHANNEL_IDS", "") or "").strip()
    out = set()
    for part in raw.replace(";", ",").split(","):
        part = part.strip()
        if part.isdigit():
            out.add(int(part))
    return out


def _priority_channel_ids() -> set:
    """Channels that earn the boosted quality-message reward."""
    raw = ",".join(filter(None, (
        (os.getenv("ENGAGE_PRIORITY_CHANNEL_IDS", "") or "").strip(),
        (os.getenv("ENGAGE_ALPHA_CHANNEL_IDS", "") or "").strip(),
    )))
    out = set()
    for part in raw.replace(";", ",").split(","):
        part = part.strip()
        if part.isdigit():
            out.add(int(part))
    return out


def _excluded_channel_ids() -> set:
    """Bot/output channels where messages must never count."""
    raw = (os.getenv("ENGAGE_EXCLUDED_CHANNEL_IDS", "") or "").strip()
    out = set()
    for part in raw.replace(";", ",").split(","):
        part = part.strip()
        if part.isdigit():
            out.add(int(part))
    return out


def _priority_channel_names() -> set:
    raw = os.getenv(
        "ENGAGE_PRIORITY_CHANNEL_NAMES",
        "trading-chat,trading,shitcoin,shitcoing,alpha-discussion,alpha-discussions",
    ) or ""
    return {part.strip().lower().replace("_", "-").replace(" ", "-")
            for part in raw.replace(";", ",").split(",") if part.strip()}


# --- Audit log buffer ------------------------------------------------------
# Every award is mirrored to a Discord log channel, but NEVER one message per
# award: message-activity alone can fire many awards a minute and Discord
# allows only ~5 sends per 5s per channel. Awards are appended to a bounded
# in-memory buffer and a background task flushes them in batches, so the log
# can never rate-limit the bot or spam the channel.
#
# deque(maxlen) also gives free overflow protection: if the flusher ever
# stalls, the oldest entries are dropped instead of growing memory without
# bound. Dropped entries are counted and surfaced in the next flush.
LOG_CHANNEL_ID = _env_int("ENGAGE_LOG_CHANNEL_ID", 1529887810943975545)
LOG_FLUSH_SECONDS = _env_int("ENGAGE_LOG_FLUSH_SECONDS", 30)
LOG_MAX_PER_FLUSH = _env_int("ENGAGE_LOG_MAX_PER_FLUSH", 20)
LOG_BUFFER_MAX = _env_int("ENGAGE_LOG_BUFFER_MAX", 500)
LOG_ENABLED = (os.getenv("ENGAGE_LOG_ENABLED", "1") or "1").strip().lower() in (
    "1", "true", "yes", "on",
)

# deque.append/popleft are atomic under the GIL, so this is safe to touch from
# both the event loop and the worker thread the message path runs on.
_LOG_BUFFER: deque = deque(maxlen=LOG_BUFFER_MAX)
_LOG_DROPPED = 0


def queue_log_entry(discord_user_id: int, event_type: str, points: int,
                    description: str = "") -> None:
    """Buffer one award for the next batched flush. Never blocks, never raises."""
    global _LOG_DROPPED
    if not LOG_ENABLED:
        return
    try:
        if len(_LOG_BUFFER) >= LOG_BUFFER_MAX:
            _LOG_DROPPED += 1
        _LOG_BUFFER.append(
            {
                "user_id": int(discord_user_id),
                "event_type": str(event_type),
                "points": int(points),
                "description": str(description or "")[:120],
                "ts": datetime.now(timezone.utc),
            }
        )
    except Exception:
        pass


def drain_log_entries(max_n: int = 0) -> Tuple[list, int]:
    """Pop up to max_n buffered entries. Returns (entries, dropped_since_last)."""
    global _LOG_DROPPED
    limit = int(max_n or LOG_MAX_PER_FLUSH)
    out = []
    while _LOG_BUFFER and len(out) < limit:
        try:
            out.append(_LOG_BUFFER.popleft())
        except IndexError:
            break
    dropped, _LOG_DROPPED = _LOG_DROPPED, 0
    return out, dropped


def log_backlog_size() -> int:
    return len(_LOG_BUFFER)


def _conn() -> sqlite3.Connection:
    conn = sqlite3.connect(DB_PATH, timeout=15)
    conn.row_factory = sqlite3.Row
    # WAL + immediate transactions: the bot writes from async handlers while the
    # in-process FastAPI thread may read concurrently.
    try:
        conn.execute("PRAGMA journal_mode=WAL")
    except Exception:
        pass
    return conn


def init_db() -> None:
    with closing(_conn()) as conn, conn:
        conn.execute(
            """
            CREATE TABLE IF NOT EXISTS engagement_events (
                event_id TEXT PRIMARY KEY,
                discord_user_id INTEGER NOT NULL,
                event_type TEXT NOT NULL,
                points_delta INTEGER NOT NULL DEFAULT 0,
                description TEXT,
                occurred_at TEXT NOT NULL,
                synced_at TEXT
            )
            """
        )
        # Cap lookups are per-user-per-day-per-type; this index keeps them O(log n).
        conn.execute(
            "CREATE INDEX IF NOT EXISTS idx_engagement_user_day "
            "ON engagement_events (discord_user_id, occurred_at)"
        )
        # Unsynced-sweep index for the future website push.
        conn.execute(
            "CREATE INDEX IF NOT EXISTS idx_engagement_unsynced "
            "ON engagement_events (synced_at) WHERE synced_at IS NULL"
        )
        # Maps a posted Discord message back to the tweet it advertises, so the
        # claim button can resolve its tweet from interaction.message.id. Mirrors
        # the proven get_post_by_message() pattern in alpha_ping.py, which keeps
        # the button's custom_id static and therefore restart-safe.
        conn.execute(
            """
            CREATE TABLE IF NOT EXISTS tweet_engage_posts (
                message_id INTEGER PRIMARY KEY,
                tweet_id TEXT NOT NULL,
                handle TEXT,
                posted_at TEXT NOT NULL
            )
            """
        )
        # Older installs predate the tweet_url column.
        cols = {r[1] for r in conn.execute("PRAGMA table_info(tweet_engage_posts)")}
        if "tweet_url" not in cols:
            conn.execute("ALTER TABLE tweet_engage_posts ADD COLUMN tweet_url TEXT")
        # The dedup guard: one claim per member per tweet, enforced by the PK.
        conn.execute(
            """
            CREATE TABLE IF NOT EXISTS tweet_engage_claims (
                discord_user_id INTEGER NOT NULL,
                tweet_id TEXT NOT NULL,
                claimed_at TEXT NOT NULL,
                PRIMARY KEY (discord_user_id, tweet_id)
            )
            """
        )
        # Records when a member clicked "Engage on X" for a tweet, so the
        # claim button can require (a) that they actually started, and
        # (b) that enough time has passed to have plausibly engaged — without
        # this, "I Engaged" could be clicked with zero interaction at all,
        # since Discord never tells the bot when a link-style button is
        # clicked (it's handled entirely client-side).
        conn.execute(
            """
            CREATE TABLE IF NOT EXISTS tweet_engage_starts (
                discord_user_id INTEGER NOT NULL,
                tweet_id TEXT NOT NULL,
                started_at REAL NOT NULL,
                PRIMARY KEY (discord_user_id, tweet_id)
            )
            """
        )
        # Chat anti-spam state: last paid message time (cooldown) and a short
        # hash trail of recent content (repeat/copy-paste detection).
        conn.execute(
            """
            CREATE TABLE IF NOT EXISTS message_state (
                discord_user_id INTEGER PRIMARY KEY,
                last_award_ts REAL NOT NULL DEFAULT 0,
                recent_hashes TEXT NOT NULL DEFAULT ''
            )
            """
        )


def _utc_now_iso() -> str:
    return datetime.now(timezone.utc).isoformat()


def _utc_today() -> str:
    return datetime.now(timezone.utc).date().isoformat()


def make_event_id(*parts: object) -> str:
    """Deterministic id from a natural key, so retries can't double-award."""
    return str(uuid.uuid5(_EVENT_NS, ":".join(str(p) for p in parts)))


def points_today(discord_user_id: int, event_type: Optional[str] = None) -> int:
    """Points already earned today (UTC), optionally for one event type."""
    day = _utc_today()
    sql = (
        "SELECT COALESCE(SUM(points_delta), 0) AS total FROM engagement_events "
        "WHERE discord_user_id = ? AND substr(occurred_at, 1, 10) = ? AND points_delta > 0"
    )
    args: list = [int(discord_user_id), day]
    if event_type:
        sql += " AND event_type = ?"
        args.append(event_type)
    with closing(_conn()) as conn:
        row = conn.execute(sql, args).fetchone()
    return int(row["total"] or 0) if row else 0


def get_total_points(discord_user_id: int) -> int:
    """Lifetime engagement points from the ledger (source of truth for audit)."""
    with closing(_conn()) as conn:
        row = conn.execute(
            "SELECT COALESCE(SUM(points_delta), 0) AS total FROM engagement_events "
            "WHERE discord_user_id = ?",
            (int(discord_user_id),),
        ).fetchone()
    return int(row["total"] or 0) if row else 0


def get_staking_point_totals(discord_user_id: int) -> Tuple[int, int, int]:
    """Return (combined, Discord activity, X raids) lifetime totals.

    `x_engage` is the claim path for completing an X raid. Every other ledger
    event is native Discord activity. The combined value remains available for
    bot accounting, while the website displays the two channels separately.
    """
    with closing(_conn()) as conn:
        row = conn.execute(
            "SELECT "
            "COALESCE(SUM(points_delta), 0) AS total, "
            "COALESCE(SUM(CASE WHEN event_type = 'x_engage' THEN points_delta ELSE 0 END), 0) AS x_points, "
            "COALESCE(SUM(CASE WHEN event_type <> 'x_engage' THEN points_delta ELSE 0 END), 0) AS discord_points "
            "FROM engagement_events WHERE discord_user_id = ?",
            (int(discord_user_id),),
        ).fetchone()
    if not row:
        return 0, 0, 0
    return int(row["total"] or 0), int(row["discord_points"] or 0), int(row["x_points"] or 0)


def get_quality_message_counts(discord_user_id: int) -> Tuple[int, int]:
    """Return absolute accepted-message counts as (standard, priority)."""
    with closing(_conn()) as conn:
        row = conn.execute(
            "SELECT "
            "COALESCE(SUM(CASE WHEN event_type = 'quality_message_standard' THEN 1 ELSE 0 END), 0) AS standard_count, "
            "COALESCE(SUM(CASE WHEN event_type = 'quality_message_priority' THEN 1 ELSE 0 END), 0) AS priority_count "
            "FROM engagement_events WHERE discord_user_id = ?",
            (int(discord_user_id),),
        ).fetchone()
    if not row:
        return 0, 0
    return int(row["standard_count"] or 0), int(row["priority_count"] or 0)


def _alpha_score_snapshot(discord_user_id: int, guild_id: int = 0) -> int:
    try:
        import alpha_ping

        gid = int(guild_id or 0)
        if gid > 0:
            score, _posts = alpha_ping.get_poster_score(gid, int(discord_user_id), "alpha")
        else:
            score, _posts = alpha_ping.get_total_poster_score(int(discord_user_id), "alpha")
        return int(score or 0)
    except Exception as error:
        logger.warning("[StakingSync] alpha score lookup failed for %s: %s", discord_user_id, error)
        return 0


def _alpha_week_snapshot(discord_user_id: int, guild_id: int = 0) -> Tuple[int, int, str]:
    try:
        import alpha_ping

        return alpha_ping.get_weekly_poster_score(
            int(guild_id or 0), int(discord_user_id), "alpha"
        )
    except Exception as error:
        logger.warning("[StakingSync] weekly alpha lookup failed for %s: %s", discord_user_id, error)
        return 0, 0, ""


def queue_staking_score_sync(discord_user_id: int, guild_id: int = 0) -> bool:
    """Queue an absolute score snapshot without blocking a Discord handler."""
    try:
        from staking_sync import queue_score_sync

        uid = int(discord_user_id)
        total, discord_points, x_raid_points = get_staking_point_totals(uid)
        quality_count, priority_quality_count = get_quality_message_counts(uid)
        weekly_score, weekly_calls, week_start = _alpha_week_snapshot(uid, guild_id)
        return queue_score_sync(
            uid, total, discord_points, x_raid_points,
            _alpha_score_snapshot(uid, guild_id),
            weekly_score, weekly_calls, week_start,
            quality_count, priority_quality_count,
        )
    except Exception as error:
        logger.warning("[StakingSync] unable to queue user %s: %s", discord_user_id, error)
        return False


def queue_all_staking_scores() -> int:
    """Backfill every known engagement/Alpha user after a bot restart."""
    user_ids = set()
    try:
        with closing(_conn()) as conn:
            rows = conn.execute("SELECT DISTINCT discord_user_id FROM engagement_events").fetchall()
        user_ids.update(int(row[0]) for row in rows)
    except Exception as error:
        logger.warning("[StakingSync] engagement backfill lookup failed: %s", error)

    try:
        import alpha_ping

        gid = _primary_guild_id()
        if gid > 0:
            user_ids.update(alpha_ping.get_scored_user_ids(gid, "alpha"))
    except Exception as error:
        logger.warning("[StakingSync] alpha backfill lookup failed: %s", error)

    return sum(1 for uid in user_ids if queue_staking_score_sync(uid))


# --- Reporting queries -----------------------------------------------------
# All reporting reads the ledger rather than users.points, so the numbers are
# explainable: every total can be broken down into the events that produced it.

def _since_iso(days: int) -> str:
    from datetime import timedelta

    return (datetime.now(timezone.utc) - timedelta(days=int(days))).isoformat()


def get_points_leaderboard(limit: int = 10, days: Optional[int] = None) -> list:
    """Top earners. days=None for all-time, or a rolling window (e.g. 7)."""
    # Aliased to user_id so every reporting helper exposes the same key.
    sql = (
        "SELECT discord_user_id AS user_id, COALESCE(SUM(points_delta), 0) AS points, "
        "COUNT(*) AS events FROM engagement_events "
    )
    args: list = []
    if days:
        sql += "WHERE occurred_at >= ? "
        args.append(_since_iso(days))
    sql += (
        "GROUP BY discord_user_id HAVING points != 0 "
        "ORDER BY points DESC, events DESC LIMIT ?"
    )
    args.append(int(limit))
    with closing(_conn()) as conn:
        rows = conn.execute(sql, args).fetchall()
    return [dict(r) for r in rows]


def get_user_rank(discord_user_id: int) -> Optional[int]:
    """1-based all-time rank, or None if the member has never earned."""
    total = get_total_points(discord_user_id)
    with closing(_conn()) as conn:
        seen = conn.execute(
            "SELECT 1 FROM engagement_events WHERE discord_user_id = ? LIMIT 1",
            (int(discord_user_id),),
        ).fetchone()
        if not seen:
            return None
        row = conn.execute(
            "SELECT COUNT(*) AS ahead FROM ("
            "  SELECT discord_user_id, SUM(points_delta) AS p FROM engagement_events "
            "  GROUP BY discord_user_id HAVING p > ?"
            ")",
            (int(total),),
        ).fetchone()
    return int(row["ahead"] or 0) + 1


def get_alpha_breakdown(guild_id: int, discord_user_id: int) -> dict:
    """Actual Alpha awards and current caller reputation for one server."""
    import alpha_ping

    uid = int(discord_user_id)
    stats = alpha_ping.get_caller_stats(guild_id, uid, "alpha")
    weekly_score, weekly_calls, monday = alpha_ping.get_weekly_poster_score(guild_id, uid, "alpha")
    # Both call types use the same ledger categories. Rebuild the natural
    # award keys from Alpha posts only, including historical awards. Never
    # infer points from today's rates: caps, bonuses and vote edits matter.
    with closing(_conn()) as conn:
        conn.execute("ATTACH DATABASE ? AS calls", (str(alpha_ping.DB_PATH),))
        ids = set()
        for row in conn.execute(
            "SELECT message_id FROM calls.alpha_posts "
            "WHERE guild_id=? AND kind='alpha' AND poster_id=?", (guild_id, uid)
        ):
            ids.add(make_event_id("call", uid, row["message_id"]))
        for row in conn.execute(
            "SELECT p.id, p.poster_id, v.voter_id FROM calls.alpha_posts p "
            "JOIN calls.alpha_votes v ON v.post_id=p.id "
            "WHERE p.guild_id=? AND p.kind='alpha' AND (p.poster_id=? OR v.voter_id=?)",
            (guild_id, uid, uid),
        ):
            if row["poster_id"] == uid:
                ids.add(make_event_id("vote_recv", uid, row["id"], row["voter_id"]))
            if row["voter_id"] == uid:
                ids.add(make_event_id("vote", uid, row["id"]))

        points = {"alpha_call": 0, "vote_cast": 0, "call_vote_received": 0}
        weekly_points = 0
        for row in conn.execute(
            "SELECT event_id, event_type, points_delta, occurred_at FROM engagement_events "
            "WHERE discord_user_id=? AND event_type IN ('alpha_call','vote_cast','call_vote_received')",
            (uid,),
        ):
            if row["event_id"] not in ids:
                continue
            points[row["event_type"]] += row["points_delta"]
            if row["occurred_at"][:10] >= monday:
                weekly_points += row["points_delta"]
    return {
        **stats, "points": points, "total": sum(points.values()),
        "weekly_points": weekly_points, "weekly_score": weekly_score, "weekly_calls": weekly_calls,
    }


def get_user_breakdown(discord_user_id: int) -> dict:
    """Per-member activity: totals, today, 7d, and a split by event type."""
    uid = int(discord_user_id)
    with closing(_conn()) as conn:
        by_type = conn.execute(
            "SELECT event_type, COALESCE(SUM(points_delta), 0) AS points, "
            "COUNT(*) AS events FROM engagement_events WHERE discord_user_id = ? "
            "GROUP BY event_type ORDER BY points DESC",
            (uid,),
        ).fetchall()
        week = conn.execute(
            "SELECT COALESCE(SUM(points_delta), 0) AS p FROM engagement_events "
            "WHERE discord_user_id = ? AND occurred_at >= ?",
            (uid, _since_iso(7)),
        ).fetchone()
        first_last = conn.execute(
            "SELECT MIN(occurred_at) AS first_at, MAX(occurred_at) AS last_at, "
            "COUNT(*) AS events FROM engagement_events WHERE discord_user_id = ?",
            (uid,),
        ).fetchone()
    return {
        "user_id": uid,
        "total": get_total_points(uid),
        "today": points_today(uid),
        "week": int(week["p"] or 0) if week else 0,
        "rank": get_user_rank(uid),
        "events": int(first_last["events"] or 0) if first_last else 0,
        "first_at": str(first_last["first_at"] or "") if first_last else "",
        "last_at": str(first_last["last_at"] or "") if first_last else "",
        "by_type": [dict(r) for r in by_type],
    }


def get_activity_summary(days: int = 7) -> dict:
    """Server-wide activity for the last N days."""
    since = _since_iso(days)
    with closing(_conn()) as conn:
        totals = conn.execute(
            "SELECT COALESCE(SUM(points_delta), 0) AS points, COUNT(*) AS events, "
            "COUNT(DISTINCT discord_user_id) AS members FROM engagement_events "
            "WHERE occurred_at >= ?",
            (since,),
        ).fetchone()
        by_type = conn.execute(
            "SELECT event_type, COALESCE(SUM(points_delta), 0) AS points, "
            "COUNT(*) AS events, COUNT(DISTINCT discord_user_id) AS members "
            "FROM engagement_events WHERE occurred_at >= ? "
            "GROUP BY event_type ORDER BY events DESC",
            (since,),
        ).fetchall()
        today = conn.execute(
            "SELECT COALESCE(SUM(points_delta), 0) AS points, COUNT(*) AS events, "
            "COUNT(DISTINCT discord_user_id) AS members FROM engagement_events "
            "WHERE substr(occurred_at, 1, 10) = ?",
            (_utc_today(),),
        ).fetchone()
        alltime = conn.execute(
            "SELECT COALESCE(SUM(points_delta), 0) AS points, COUNT(*) AS events, "
            "COUNT(DISTINCT discord_user_id) AS members FROM engagement_events"
        ).fetchone()
    return {
        "days": int(days),
        "window": dict(totals) if totals else {},
        "today": dict(today) if today else {},
        "alltime": dict(alltime) if alltime else {},
        "by_type": [dict(r) for r in by_type],
    }


# NOTE: The bot no longer writes points into Supabase / the in-process
# website. The append-only ledger (engagement_events) is the source of truth,
# and totals are mirrored to the staking website purely through
# staking_sync (HMAC-signed HTTP push). The old _apply_points_to_account() path
# and its Supabase circuit breaker were removed when nerdsalpha.xyz was
# decoupled from the bot.


def award(
    discord_user_id: int,
    event_type: str,
    points: int,
    *,
    event_id: str,
    description: str = "",
    daily_cap: Optional[int] = None,
) -> Tuple[bool, str, int]:
    """Record an engagement award. Returns (ok, reason, points_awarded).

    Ledger row first, then the account total — so a crash between the two
    leaves a replayable record rather than silently vanished points.
    """
    uid = int(discord_user_id)
    pts = int(points)
    if uid <= 0 or pts == 0:
        return False, "invalid", 0

    # Per-type cap, then the global ceiling.
    if daily_cap is not None and pts > 0:
        if points_today(uid, event_type) + pts > int(daily_cap):
            return False, "daily_cap", 0
    if pts > 0 and points_today(uid) + pts > GLOBAL_DAILY_CAP:
        return False, "global_cap", 0

    try:
        with closing(_conn()) as conn, conn:
            conn.execute(
                "INSERT INTO engagement_events "
                "(event_id, discord_user_id, event_type, points_delta, description, occurred_at) "
                "VALUES (?, ?, ?, ?, ?, ?)",
                (event_id, uid, str(event_type), pts, str(description or "")[:300], _utc_now_iso()),
            )
    except sqlite3.IntegrityError:
        # Same event_id already recorded — a retry, not a new award.
        return False, "duplicate", 0

    # Mirror the ledger total to the staking website (HMAC push on a daemon
    # thread — never blocks the caller). The ledger row above is already the
    # source of truth, so this is best-effort.
    queue_staking_score_sync(uid)
    queue_log_entry(uid, event_type, pts, description)
    return True, "ok", pts


# --- X engage claim path ---------------------------------------------------

def register_tweet_post(message_id: int, tweet_id: str, handle: str = "",
                        tweet_url: str = "") -> None:
    """Remember which tweet a posted alert message advertises."""
    if not message_id or not tweet_id:
        return
    try:
        with closing(_conn()) as conn, conn:
            conn.execute(
                "INSERT OR REPLACE INTO tweet_engage_posts "
                "(message_id, tweet_id, handle, posted_at, tweet_url) VALUES (?, ?, ?, ?, ?)",
                (int(message_id), str(tweet_id), str(handle or ""), _utc_now_iso(),
                 str(tweet_url or "")),
            )
    except Exception as e:
        logger.warning("[Engagement] register_tweet_post failed: %s", e)


def get_tweet_for_message(message_id: int) -> Optional[dict]:
    with closing(_conn()) as conn:
        row = conn.execute(
            "SELECT message_id, tweet_id, handle, tweet_url FROM tweet_engage_posts "
            "WHERE message_id = ?",
            (int(message_id),),
        ).fetchone()
    if not row:
        return None
    out = dict(row)
    if not out.get("tweet_url"):
        # Older rows / pre-migration fallback. X resolves any handle for a
        # valid status id, so "i" as a placeholder handle still works.
        out["tweet_url"] = f"https://x.com/i/status/{out.get('tweet_id', '')}"
    return out


# --- X engage "did they actually click through" gate -----------------------
# Discord never tells the bot when a link-style button is clicked (handled
# entirely client-side), so "Engage on X" is a REGULAR tracked button that
# records a start time and hands the member the real link in an ephemeral
# follow-up. The claim button then requires a recorded start AND a minimum
# elapsed time before it will pay out — without this, "I Engaged" could be
# clicked with zero interaction at all.
MIN_ENGAGE_DELAY_SEC = _env_int("ENGAGE_MIN_DELAY_SEC", 20)


def record_engage_start(discord_user_id: int, tweet_id: str) -> bool:
    """Record that a member clicked 'Engage on X'. Returns whether it was
    actually saved — the caller MUST check this before telling the member
    they're good to go, otherwise a silent DB failure here looks to the
    member exactly like "I clicked Engage but the bot says I didn't"."""
    uid = int(discord_user_id or 0)
    tid = str(tweet_id or "").strip()
    if uid <= 0 or not tid:
        return False
    try:
        import time as _time

        with closing(_conn()) as conn, conn:
            conn.execute(
                "INSERT INTO tweet_engage_starts (discord_user_id, tweet_id, started_at) "
                "VALUES (?, ?, ?) ON CONFLICT(discord_user_id, tweet_id) "
                "DO UPDATE SET started_at = excluded.started_at",
                (uid, tid, _time.time()),
            )
        # Read back rather than trust the write blindly — belt-and-suspenders
        # against a commit that silently no-ops (e.g. a stale connection).
        return get_engage_start_elapsed(uid, tid) is not None
    except Exception as e:
        logger.warning("[Engagement] record_engage_start failed for user=%s tweet=%s: %s", uid, tid, e)
        return False


def get_engage_start_elapsed(discord_user_id: int, tweet_id: str) -> Optional[float]:
    """Seconds since the member clicked 'Engage on X' for this tweet, or None
    if they never clicked it."""
    uid = int(discord_user_id or 0)
    tid = str(tweet_id or "").strip()
    if uid <= 0 or not tid:
        return None
    try:
        import time as _time

        with closing(_conn()) as conn:
            row = conn.execute(
                "SELECT started_at FROM tweet_engage_starts "
                "WHERE discord_user_id = ? AND tweet_id = ?",
                (uid, tid),
            ).fetchone()
        if not row:
            return None
        return max(0.0, _time.time() - float(row["started_at"] or 0.0))
    except Exception:
        return None


def get_engage_claim_count(tweet_id: str) -> int:
    """How many members claimed this tweet (drives the button's counter)."""
    with closing(_conn()) as conn:
        row = conn.execute(
            "SELECT COUNT(*) AS n FROM tweet_engage_claims WHERE tweet_id = ?",
            (str(tweet_id),),
        ).fetchone()
    return int(row["n"] or 0) if row else 0


def claim_tweet_engagement(discord_user_id: int, tweet_id: str) -> Tuple[bool, str, int]:
    """Honour-system claim for engaging with a watched tweet.

    Returns (ok, reason, points). Reasons: ok | not_started | too_fast |
    already_claimed | daily_cap | global_cap | duplicate | invalid | error.
    """
    uid = int(discord_user_id)
    tid = str(tweet_id or "").strip()
    if uid <= 0 or not tid:
        return False, "invalid", 0

    elapsed = get_engage_start_elapsed(uid, tid)
    if elapsed is None:
        return False, "not_started", 0
    if elapsed < MIN_ENGAGE_DELAY_SEC:
        return False, "too_fast", 0

    # Reserve the (user, tweet) pair first. The PK is the real dedup guard and
    # makes concurrent double-clicks safe: the second INSERT loses the race.
    try:
        with closing(_conn()) as conn, conn:
            conn.execute(
                "INSERT INTO tweet_engage_claims (discord_user_id, tweet_id, claimed_at) "
                "VALUES (?, ?, ?)",
                (uid, tid, _utc_now_iso()),
            )
    except sqlite3.IntegrityError:
        return False, "already_claimed", 0
    except Exception as e:
        logger.warning("[Engagement] claim insert failed: %s", e)
        return False, "error", 0

    ok, reason, pts = award(
        uid,
        "x_engage",
        X_ENGAGE_POINTS,
        event_id=make_event_id("x_engage", uid, tid),
        description=f"Confirmed engagement with tweet {tid}",
        daily_cap=X_ENGAGE_DAILY_CAP * X_ENGAGE_POINTS,
    )
    if not ok:
        # Cap hit / duplicate: release the reservation so the member can claim
        # this same tweet tomorrow instead of it being permanently consumed.
        try:
            with closing(_conn()) as conn, conn:
                conn.execute(
                    "DELETE FROM tweet_engage_claims WHERE discord_user_id = ? AND tweet_id = ?",
                    (uid, tid),
                )
        except Exception:
            pass
    return ok, reason, pts


# --- Eligibility & multipliers ---------------------------------------------

def member_is_eligible(member) -> bool:
    """Brand-new Discord accounts and brand-new members earn nothing.

    This is the cheapest defence against throwaway alts farming the economy.
    Fails OPEN on unexpected shapes so a metadata quirk can't silently stop
    paying the whole server.
    """
    try:
        now = datetime.now(timezone.utc)
        created = getattr(getattr(member, "_user", member), "created_at", None)
        if created is not None and MIN_ACCOUNT_AGE_DAYS > 0:
            if (now - created).total_seconds() < MIN_ACCOUNT_AGE_DAYS * 86400:
                return False
        joined = getattr(member, "joined_at", None)
        if joined is not None and MIN_MEMBER_AGE_HOURS > 0:
            if (now - joined).total_seconds() < MIN_MEMBER_AGE_HOURS * 3600:
                return False
    except Exception:
        return True
    return True


def holder_multiplier(member) -> float:
    """1.25x for verified holders, 1.0x otherwise."""
    try:
        import config

        role_id = int(getattr(config, "HOLDER_VERIFIED_ROLE_ID", 0) or 0)
        if role_id and any(int(r.id) == role_id for r in getattr(member, "roles", []) or []):
            return HOLDER_MULTIPLIER
    except Exception:
        pass
    return 1.0


# --- Chat messages ---------------------------------------------------------

def _message_state(uid: int) -> Tuple[float, list]:
    with closing(_conn()) as conn:
        row = conn.execute(
            "SELECT last_award_ts, recent_hashes FROM message_state WHERE discord_user_id = ?",
            (int(uid),),
        ).fetchone()
    if not row:
        return 0.0, []
    hashes = [h for h in str(row["recent_hashes"] or "").split(",") if h]
    return float(row["last_award_ts"] or 0.0), hashes


def _save_message_state(uid: int, ts: float, hashes: list) -> None:
    with closing(_conn()) as conn, conn:
        conn.execute(
            "INSERT INTO message_state (discord_user_id, last_award_ts, recent_hashes) "
            "VALUES (?, ?, ?) ON CONFLICT(discord_user_id) DO UPDATE SET "
            "last_award_ts = excluded.last_award_ts, recent_hashes = excluded.recent_hashes",
            (int(uid), float(ts), ",".join(hashes[-3:])),
        )


def _content_hash(text: str) -> str:
    import hashlib

    normalised = " ".join((text or "").lower().split())
    return hashlib.sha256(normalised.encode("utf-8")).hexdigest()[:12]


def _meaningful_length(text: str) -> int:
    """Length ignoring mentions, links and custom emoji, so a wall of pings or
    a bare link doesn't clear the minimum-effort bar."""
    import re

    s = str(text or "")
    s = re.sub(r"<@[!&]?\d+>|<#\d+>|<a?:\w+:\d+>", "", s)   # mentions + custom emoji
    s = re.sub(r"https?://\S+", "", s)                       # links
    return len(s.strip())


def _quality_message_text(text: str) -> str:
    """Return normalized human text after removing links, pings and emoji."""
    import re

    value = str(text or "")
    value = re.sub(r"<@[!&]?\d+>|<#\d+>|<a?:\w+:\d+>", " ", value)
    value = re.sub(r"https?://\S+", " ", value)
    value = re.sub(r"[^a-zA-Z0-9'\s]", " ", value)
    return " ".join(value.lower().split())


def is_quality_message(text: str) -> bool:
    """Conservative rule for real conversation; rejects greetings and spam."""
    import re

    raw = str(text or "").strip()
    if not raw or raw.startswith(("!", "/", ".")):
        return False
    normalized = _quality_message_text(raw)
    low_effort = {
        "gm", "gn", "hi", "hey", "hello", "bye", "goodbye", "lfg", "lol",
        "thanks", "thank you", "thx", "welcome", "good morning", "good night",
        "wen", "moon", "nice", "wow", "ok", "okay", "yes", "no",
    }
    if not normalized or normalized in low_effort or len(normalized) < MSG_MIN_CHARS:
        return False
    words = re.findall(r"[a-zA-Z0-9']+", normalized)
    if len(words) < MSG_MIN_WORDS or len(set(words)) < 3:
        return False
    if re.search(r"(.)\1{5,}", normalized):
        return False
    return True


def _is_priority_channel(channel) -> bool:
    channel_id = int(getattr(channel, "id", 0) or 0)
    if channel_id in _priority_channel_ids():
        return True
    names = _priority_channel_names()
    for candidate in (channel, getattr(channel, "parent", None)):
        name = str(getattr(candidate, "name", "") or "").lower()
        name = name.replace("_", "-").replace(" ", "-")
        if name in names:
            return True
    return False


def award_message(message) -> Tuple[bool, str, int]:
    """Record one accepted quality message. Returns (ok, reason, count).

    Called from on_message, so every rejection path must be cheap and must
    never raise into the event handler.
    """
    try:
        author = getattr(message, "author", None)
        if author is None or getattr(author, "bot", False):
            return False, "bot", 0
        uid = int(getattr(author, "id", 0) or 0)
        if uid <= 0:
            return False, "invalid", 0

        if getattr(message, "guild", None) is None:
            return False, "not_guild_message", 0
        channel = getattr(message, "channel", None)
        ch_id = int(getattr(channel, "id", 0) or 0)
        parent_id = int(getattr(getattr(channel, "parent", None), "id", 0) or 0)
        priority = _is_priority_channel(channel)
        if ch_id in _excluded_channel_ids() or parent_id in _excluded_channel_ids():
            return False, "channel_excluded", 0

        if not member_is_eligible(author):
            return False, "account_too_new", 0

        content = getattr(message, "content", "") or ""
        if not is_quality_message(content):
            return False, "not_quality", 0

        import time as _time

        now_ts = _time.time()
        _last_ts, hashes = _message_state(uid)

        chash = _content_hash(content)
        if chash in hashes:
            return False, "repeat_content", 0

        event_type = "quality_message_priority" if priority else "quality_message_standard"

        ok, reason, awarded = award(
            uid,
            event_type,
            1,
            event_id=make_event_id("message", uid, getattr(message, "id", 0)),
            description=f"Quality chat in #{getattr(channel, 'name', '?')}",
            daily_cap=MSG_DAILY_CAP,
        )
        if ok:
            # Only advance the hash trail on a real award.
            _save_message_state(uid, now_ts, hashes + [chash])
        return ok, reason, awarded
    except Exception as e:
        logger.warning("[Engagement] award_message failed: %s", e)
        return False, "error", 0


# --- Alpha / meme calls and curation ---------------------------------------

def award_call_posted(discord_user_id: int, kind: str, message_id: int,
                      member=None) -> Tuple[bool, str, int]:
    """Points for posting an /alpha or /meme call."""
    pts = CALL_POINTS
    if member is not None:
        pts = max(1, int(round(pts * holder_multiplier(member))))
    if member is not None and not member_is_eligible(member):
        return False, "account_too_new", 0
    return award(
        discord_user_id,
        "alpha_call",
        pts,
        event_id=make_event_id("call", discord_user_id, message_id),
        description=f"Posted {kind} call",
        daily_cap=CALL_DAILY_CAP,
    )


def award_vote_cast(voter_id: int, post_id: int, vote: str) -> Tuple[bool, str, int]:
    """Points for curating — voting on someone else's call."""
    return award(
        voter_id,
        "vote_cast",
        VOTE_CAST_POINTS,
        event_id=make_event_id("vote", voter_id, post_id),
        description=f"Voted {vote} on a call",
        daily_cap=VOTE_CAST_DAILY_CAP,
    )


def award_vote_received(poster_id: int, post_id: int, voter_id: int,
                        vote: str) -> Tuple[bool, str, int]:
    """Points to the CALLER when their call is voted on.

    Cook pays, Skip deducts — this is what makes low-effort calls net-negative
    and stops call-spam being a viable farm. The event id keys on the voter so
    each voter can move the caller's score exactly once per post; a vote change
    is intentionally not re-paid.
    """
    if vote in ("cook", "good"):
        pts, cap = COOK_RECEIVED_POINTS, COOK_RECEIVED_DAILY_CAP
    else:
        pts, cap = SKIP_RECEIVED_POINTS, None      # penalties are never capped
    if pts == 0:
        return False, "no_points", 0
    return award(
        poster_id,
        "call_vote_received",
        pts,
        event_id=make_event_id("vote_recv", poster_id, post_id, voter_id),
        description=f"Received {vote} vote on a call",
        daily_cap=cap,
    )


# --- Staking-site sync: Alpha Score ---------------------------------------
# Alpha scores live in user_stats.db (alpha_scores), keyed (guild_id, user_id,
# kind). The staking profile is global, so the member's aggregate "alpha" score
# is mirrored to the staking website through staking_sync's signed HTTP push —
# no direct Supabase / in-process-website dependency.
ALPHA_SYNC_ENABLED = (os.getenv("ENGAGE_SYNC_ALPHA_SCORE", "1") or "1").strip().lower() in (
    "1", "true", "yes", "on",
)


def _primary_guild_id() -> int:
    try:
        import config

        return int(getattr(config, "DISCORD_GUILD_ID", 0) or 0)
    except Exception:
        return 0


def sync_alpha_score(discord_user_id: int, guild_id: int = 0, kind: str = "alpha") -> bool:
    """Queue a member's Alpha Score for the signed staking-site mirror.

    Best-effort and never raises: a sync failure must not break voting or
    posting. Returns True when the snapshot was accepted by the local queue.
    """
    if not ALPHA_SYNC_ENABLED:
        return False
    uid = int(discord_user_id or 0)
    if uid <= 0:
        return False
    try:
        import alpha_ping

        # The website mirrors the member's Alpha reputation across every guild
        # served by this bot. A guild-specific sync must never overwrite that
        # aggregate (and meme votes must not replace Alpha Score).
        score, _posts = alpha_ping.get_total_poster_score(uid, "alpha")
    except Exception as e:
        logger.warning("[Engagement] alpha score lookup failed for %s: %s", uid, e)
        return False

    try:
        from staking_sync import queue_score_sync

        total, discord_points, x_raid_points = get_staking_point_totals(uid)
        quality_count, priority_quality_count = get_quality_message_counts(uid)
        weekly_score, weekly_calls, week_start = _alpha_week_snapshot(uid, 0)
        return queue_score_sync(
            uid, total, discord_points, x_raid_points, int(score),
            weekly_score, weekly_calls, week_start,
            quality_count, priority_quality_count,
        )
    except Exception as e:
        logger.warning("[Engagement] alpha_score sync failed for %s: %s", uid, e)
        return False

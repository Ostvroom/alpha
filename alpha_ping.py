# Explicit alpha + meme-coin alerts, community voting, and caller score tracking.
from __future__ import annotations

import asyncio
import logging
import os
import re
import sqlite3
from contextlib import closing
from datetime import datetime, timedelta, timezone
from typing import Optional, Sequence, Tuple
from uuid import uuid4

import aiohttp
import discord
from discord.ext import commands

from app_paths import DATA_DIR
from community_slash import community_command
from brand_assets import brand_logo_embed_icon
from trackers.daily_mints_client import twitter_handle_from_url

logger = logging.getLogger(__name__)
_BRAND = "VELCOR3"
_URL_RE = re.compile(r"^https?://[^\s]+$", re.IGNORECASE)
_EVM_CA_RE = re.compile(r"0x[a-fA-F0-9]{40}")
_SOLANA_CA_RE = re.compile(r"^[1-9A-HJ-NP-Za-km-z]{32,44}$")


def _env_channel_ids(multi_name: str, single_name: str, default: str) -> tuple[int, ...]:
    raw = os.getenv(multi_name) or os.getenv(single_name) or default
    ids: list[int] = []
    for part in re.split(r"[\s,]+", raw.strip()):
        if not part:
            continue
        try:
            channel_id = int(part)
        except ValueError:
            logger.warning("[AlphaPing] Ignoring invalid channel id %r in %s", part, multi_name)
            continue
        if channel_id > 0 and channel_id not in ids:
            ids.append(channel_id)
    return tuple(ids)


ALPHA_CHANNEL_IDS = _env_channel_ids(
    "ALPHA_CHANNEL_IDS", "ALPHA_CHANNEL_ID", "1506376120252239872"
)
ALPHA_CHANNEL_ID = ALPHA_CHANNEL_IDS[0] if ALPHA_CHANNEL_IDS else 0
ALPHA_TARGET_ROLE_ID = int(os.getenv("ALPHA_TARGET_ROLE_ID", "1505260948707999774"))
MEME_CHANNEL_IDS = _env_channel_ids(
    "MEME_CHANNEL_IDS", "MEME_CHANNEL_ID", "1248943502084018186"
)
MEME_CHANNEL_ID = MEME_CHANNEL_IDS[0] if MEME_CHANNEL_IDS else 0
# Optional — leave unset (0) to post meme calls without pinging a role.
MEME_TARGET_ROLE_ID = int(os.getenv("MEME_TARGET_ROLE_ID", "0"))
SCORE_COOK = int(os.getenv("ALPHA_SCORE_COOK", os.getenv("ALPHA_SCORE_GOOD", "1")))
SCORE_SKIP = int(os.getenv("ALPHA_SCORE_SKIP", os.getenv("ALPHA_SCORE_NOT", "-1")))
DB_PATH = DATA_DIR / "user_stats.db"

# Per-alert-type presentation. Both kinds share one voting/scoring engine
# (same DB tables, `kind` column) but keep separate leaderboards/scores.
KIND_META = {
    "alpha": {
        "label": "Alpha Call",
        "verb": "Alpha",
        "color": 0x00C4FF,
        "emoji": "🧠",
        "profile_title": "Alpha Profile",
    },
    "meme": {
        "label": "Meme Call",
        "verb": "Meme",
        "color": 0xF5A623,
        "emoji": "🚀",
        "profile_title": "Meme Profile",
    },
}


def _db() -> sqlite3.Connection:
    conn = sqlite3.connect(str(DB_PATH))
    conn.row_factory = sqlite3.Row
    return conn


def _column_names(conn: sqlite3.Connection, table: str) -> set:
    return {row[1] for row in conn.execute(f"PRAGMA table_info({table})")}


def _migrate_alpha_posts_kind(conn: sqlite3.Connection) -> None:
    cols = _column_names(conn, "alpha_posts")
    if cols and "kind" not in cols:
        conn.execute("ALTER TABLE alpha_posts ADD COLUMN kind TEXT NOT NULL DEFAULT 'alpha'")


def _migrate_alpha_scores_kind(conn: sqlite3.Connection) -> None:
    # alpha_scores' PRIMARY KEY must grow to (guild_id, user_id, kind) so alpha
    # and meme reputations are tracked separately. SQLite can't ALTER a PK, so
    # older installs get rebuilt: rename -> recreate -> copy (kind='alpha') -> drop.
    cols = _column_names(conn, "alpha_scores")
    if not cols or "kind" in cols:
        return
    conn.execute("ALTER TABLE alpha_scores RENAME TO alpha_scores_legacy")
    conn.execute(
        "CREATE TABLE alpha_scores (guild_id INTEGER NOT NULL, "
        "user_id INTEGER NOT NULL, kind TEXT NOT NULL DEFAULT 'alpha', "
        "score INTEGER DEFAULT 0, posts INTEGER DEFAULT 0, "
        "PRIMARY KEY (guild_id, user_id, kind))"
    )
    conn.execute(
        "INSERT INTO alpha_scores (guild_id, user_id, kind, score, posts) "
        "SELECT guild_id, user_id, 'alpha', score, posts FROM alpha_scores_legacy"
    )
    conn.execute("DROP TABLE alpha_scores_legacy")


def init_alpha_tables() -> None:
    with closing(_db()) as conn, conn:
        conn.execute(
            "CREATE TABLE IF NOT EXISTS alpha_posts (id INTEGER PRIMARY KEY AUTOINCREMENT, "
            "guild_id INTEGER NOT NULL, channel_id INTEGER NOT NULL, "
            "message_id INTEGER NOT NULL UNIQUE, poster_id INTEGER NOT NULL, "
            "content TEXT NOT NULL, handle TEXT, kind TEXT NOT NULL DEFAULT 'alpha', "
            "posted_at TEXT NOT NULL, reward_verified INTEGER NOT NULL DEFAULT 0, "
            "reward_verified_at TEXT, posting_award_done INTEGER NOT NULL DEFAULT 0)"
        )
        conn.execute(
            "CREATE TABLE IF NOT EXISTS alpha_votes (post_id INTEGER NOT NULL, "
            "voter_id INTEGER NOT NULL, vote TEXT NOT NULL, voted_at TEXT NOT NULL, "
            "PRIMARY KEY (post_id, voter_id))"
        )
        conn.execute(
            "CREATE TABLE IF NOT EXISTS alpha_scores (guild_id INTEGER NOT NULL, "
            "user_id INTEGER NOT NULL, kind TEXT NOT NULL DEFAULT 'alpha', "
            "score INTEGER DEFAULT 0, posts INTEGER DEFAULT 0, "
            "PRIMARY KEY (guild_id, user_id, kind))"
        )
        conn.execute(
            "CREATE TABLE IF NOT EXISTS alpha_score_events ("
            "event_key TEXT PRIMARY KEY, guild_id INTEGER NOT NULL, "
            "user_id INTEGER NOT NULL, kind TEXT NOT NULL DEFAULT 'alpha', "
            "post_id INTEGER NOT NULL, voter_id INTEGER NOT NULL, "
            "score_delta INTEGER NOT NULL, occurred_at TEXT NOT NULL)"
        )
        conn.execute(
            "CREATE INDEX IF NOT EXISTS idx_alpha_score_events_week "
            "ON alpha_score_events (guild_id, kind, occurred_at, user_id)"
        )
        try:
            _migrate_alpha_posts_kind(conn)
            _migrate_alpha_scores_kind(conn)
        except Exception:
            logger.exception("[AlphaPing] Schema migration for kind column failed")
        # Existing calls have already been counted by the website and paid
        # under the previous rule. Defaults preserve that baseline exactly.
        post_columns = _column_names(conn, "alpha_posts")
        if "reward_verified" not in post_columns:
            conn.execute("ALTER TABLE alpha_posts ADD COLUMN reward_verified INTEGER NOT NULL DEFAULT 1")
        if "reward_verified_at" not in post_columns:
            conn.execute("ALTER TABLE alpha_posts ADD COLUMN reward_verified_at TEXT")
        if "posting_award_done" not in post_columns:
            conn.execute("ALTER TABLE alpha_posts ADD COLUMN posting_award_done INTEGER NOT NULL DEFAULT 1")
        # Seed one recoverable event for existing votes. Future vote changes
        # append their net delta, so weekly seasons never reset lifetime score.
        conn.execute(
            "INSERT OR IGNORE INTO alpha_score_events "
            "(event_key, guild_id, user_id, kind, post_id, voter_id, score_delta, occurred_at) "
            "SELECT 'legacy:' || v.post_id || ':' || v.voter_id, "
            "p.guild_id, p.poster_id, p.kind, v.post_id, v.voter_id, "
            "CASE WHEN v.vote IN ('cook', 'good') THEN ? ELSE ? END, v.voted_at "
            "FROM alpha_votes v JOIN alpha_posts p ON p.id = v.post_id "
            "WHERE NOT EXISTS (SELECT 1 FROM alpha_score_events e "
            "WHERE e.post_id = v.post_id AND e.voter_id = v.voter_id)",
            (SCORE_COOK, SCORE_SKIP),
        )


def save_alpha_post(guild_id: int, channel_id: int, message_id: int,
                    poster_id: int, content: str, kind: str = "alpha") -> None:
    with closing(_db()) as conn, conn:
        posted_at = datetime.now(timezone.utc).isoformat()
        verified = int(kind != "alpha")
        cursor = conn.execute(
            "INSERT OR IGNORE INTO alpha_posts "
            "(guild_id, channel_id, message_id, poster_id, content, handle, kind, posted_at, "
            "reward_verified, reward_verified_at, posting_award_done) "
            "VALUES (?, ?, ?, ?, ?, NULL, ?, ?, ?, ?, ?)",
            (guild_id, channel_id, message_id, poster_id, content[:4000], kind,
             posted_at, verified, posted_at if verified else None, verified),
        )
        if cursor.rowcount:
            conn.execute(
                "INSERT INTO alpha_scores (guild_id, user_id, kind, score, posts) "
                "VALUES (?, ?, ?, 0, 1) ON CONFLICT(guild_id, user_id, kind) "
                "DO UPDATE SET posts = posts + 1",
                (guild_id, poster_id, kind),
            )


def get_post_by_message(message_id: int) -> Optional[sqlite3.Row]:
    with closing(_db()) as conn, conn:
        return conn.execute(
            "SELECT * FROM alpha_posts WHERE message_id = ?", (message_id,)
        ).fetchone()


def pending_verified_post_awards(limit: int = 100) -> list[sqlite3.Row]:
    """New qualified Alpha posts whose idempotent Ping Bot award needs a retry."""
    with closing(_db()) as conn:
        return conn.execute(
            "SELECT * FROM alpha_posts WHERE kind='alpha' AND reward_verified=1 "
            "AND posting_award_done=0 ORDER BY reward_verified_at, id LIMIT ?",
            (max(1, min(int(limit), 100)),),
        ).fetchall()


def finish_posting_award(post_id: int) -> None:
    with closing(_db()) as conn, conn:
        conn.execute(
            "UPDATE alpha_posts SET posting_award_done=1 WHERE id=? AND reward_verified=1",
            (int(post_id),),
        )


def get_poster_score(guild_id: int, user_id: int, kind: str = "alpha") -> Tuple[int, int]:
    with closing(_db()) as conn, conn:
        row = conn.execute(
            "SELECT score, posts FROM alpha_scores WHERE guild_id = ? AND user_id = ? AND kind = ?",
            (guild_id, user_id, kind),
        ).fetchone()
    return (row["score"], row["posts"]) if row else (0, 0)


def get_total_poster_score(user_id: int, kind: str = "alpha") -> Tuple[int, int]:
    """Aggregate a caller across every guild known to this bot instance."""
    with closing(_db()) as conn:
        row = conn.execute(
            "SELECT COALESCE(SUM(score), 0) AS score, COALESCE(SUM(posts), 0) AS posts "
            "FROM alpha_scores WHERE user_id = ? AND kind = ?",
            (int(user_id), str(kind)),
        ).fetchone()
    return int(row["score"] or 0), int(row["posts"] or 0)


def get_scored_user_ids(guild_id: int, kind: str = "alpha") -> list[int]:
    """Member IDs with an Alpha Score row, used for staking-site backfill."""
    with closing(_db()) as conn:
        rows = conn.execute(
            "SELECT user_id FROM alpha_scores WHERE guild_id = ? AND kind = ?",
            (int(guild_id), str(kind)),
        ).fetchall()
    return [int(row["user_id"]) for row in rows]


def get_weekly_poster_score(
    guild_id: int,
    user_id: int,
    kind: str = "alpha",
    now: Optional[datetime] = None,
) -> Tuple[int, int, str]:
    """Return (weekly score, weekly calls, Monday UTC date)."""
    current = (now or datetime.now(timezone.utc)).astimezone(timezone.utc)
    monday = (current - timedelta(days=current.weekday())).date()
    week_start = f"{monday.isoformat()}T00:00:00+00:00"
    guild_clause = "guild_id = ? AND " if int(guild_id or 0) > 0 else ""
    score_params = ((int(guild_id),) if guild_clause else ()) + (int(user_id), str(kind), week_start)
    call_params = ((int(guild_id),) if guild_clause else ()) + (int(user_id), str(kind), week_start)
    with closing(_db()) as conn:
        score_row = conn.execute(
            "SELECT COALESCE(SUM(score_delta), 0) AS score FROM alpha_score_events WHERE "
            + guild_clause + "user_id = ? AND kind = ? AND occurred_at >= ?",
            score_params,
        ).fetchone()
        calls_row = conn.execute(
            "SELECT COUNT(*) AS calls FROM alpha_posts WHERE "
            + guild_clause + "poster_id = ? AND kind = ? AND reward_verified=1 "
            "AND COALESCE(reward_verified_at, posted_at) >= ?",
            call_params,
        ).fetchone()
    return int(score_row["score"] or 0), int(calls_row["calls"] or 0), monday.isoformat()


def _vote_delta(vote: str) -> int:
    # Keep votes from the previous Good/Not Alpha template compatible.
    return SCORE_COOK if vote in {"cook", "good"} else SCORE_SKIP


def cast_vote(post_id: int, voter_id: int, vote: str,
              poster_id: int, guild_id: int, kind: str = "alpha") -> str:
    if int(voter_id) == int(poster_id):
        return "self_vote"
    with closing(_db()) as conn, conn:
        voted_at = datetime.now(timezone.utc).isoformat()
        existing = conn.execute(
            "SELECT vote FROM alpha_votes WHERE post_id = ? AND voter_id = ?",
            (post_id, voter_id),
        ).fetchone()
        if existing and existing["vote"] == vote:
            return "already_same"
        if existing:
            net = _vote_delta(vote) - _vote_delta(existing["vote"])
            conn.execute(
                "UPDATE alpha_votes SET vote = ?, voted_at = ? "
                "WHERE post_id = ? AND voter_id = ?",
                (vote, voted_at, post_id, voter_id),
            )
            result = "changed"
        else:
            net = _vote_delta(vote)
            conn.execute(
                "INSERT INTO alpha_votes (post_id, voter_id, vote, voted_at) "
                "VALUES (?, ?, ?, ?)",
                (post_id, voter_id, vote, voted_at),
            )
            result = "new"
        conn.execute(
            "INSERT INTO alpha_scores (guild_id, user_id, kind, score, posts) "
            "VALUES (?, ?, ?, ?, 0) ON CONFLICT(guild_id, user_id, kind) "
            "DO UPDATE SET score = score + ?",
            (guild_id, poster_id, kind, net, net),
        )
        conn.execute(
            "INSERT INTO alpha_score_events "
            "(event_key, guild_id, user_id, kind, post_id, voter_id, score_delta, occurred_at) "
            "VALUES (?, ?, ?, ?, ?, ?, ?, ?)",
            (f"vote:{post_id}:{voter_id}:{uuid4().hex}", guild_id, poster_id,
             kind, post_id, voter_id, net, voted_at),
        )
        if kind == "alpha":
            # The vote table's (post_id, voter_id) key makes these two
            # positive votes come from distinct members. Once qualified, a
            # later vote edit never retracts an already awarded balance.
            conn.execute(
                "UPDATE alpha_posts SET reward_verified=1, reward_verified_at=? "
                "WHERE id=? AND kind='alpha' AND reward_verified=0 AND "
                "(SELECT COUNT(*) FROM alpha_votes WHERE post_id=? "
                "AND vote IN ('cook','good')) >= 2",
                (voted_at, int(post_id), int(post_id)),
            )
        return result


def get_vote_counts(post_id: int) -> Tuple[int, int]:
    with closing(_db()) as conn, conn:
        rows = conn.execute(
            "SELECT vote, COUNT(*) AS n FROM alpha_votes "
            "WHERE post_id = ? GROUP BY vote", (post_id,)
        ).fetchall()
    counts = {row["vote"]: row["n"] for row in rows}
    return (
        counts.get("cook", 0) + counts.get("good", 0),
        counts.get("skip", 0) + counts.get("not", 0),
    )


def get_caller_stats(guild_id: int, user_id: int, kind: str = "alpha") -> dict:
    score, calls = get_poster_score(guild_id, user_id, kind)
    with closing(_db()) as conn, conn:
        totals = conn.execute(
            "SELECT "
            "SUM(CASE WHEN v.vote IN ('cook', 'good') THEN 1 ELSE 0 END) AS cook, "
            "SUM(CASE WHEN v.vote IN ('skip', 'not') THEN 1 ELSE 0 END) AS skip "
            "FROM alpha_posts p LEFT JOIN alpha_votes v ON v.post_id = p.id "
            "WHERE p.guild_id = ? AND p.poster_id = ? AND p.kind = ?",
            (guild_id, user_id, kind),
        ).fetchone()
        best = conn.execute(
            "SELECT p.channel_id, p.message_id, p.content, "
            "SUM(CASE WHEN v.vote IN ('cook', 'good') THEN ? "
            "WHEN v.vote IN ('skip', 'not') THEN ? ELSE 0 END) AS call_score, "
            "SUM(CASE WHEN v.vote IN ('cook', 'good') THEN 1 ELSE 0 END) AS cook, "
            "SUM(CASE WHEN v.vote IN ('skip', 'not') THEN 1 ELSE 0 END) AS skip "
            "FROM alpha_posts p LEFT JOIN alpha_votes v ON v.post_id = p.id "
            "WHERE p.guild_id = ? AND p.poster_id = ? AND p.kind = ? GROUP BY p.id "
            "ORDER BY call_score DESC, cook DESC, p.posted_at DESC LIMIT 1",
            (SCORE_COOK, SCORE_SKIP, guild_id, user_id, kind),
        ).fetchone()
        rank = conn.execute(
            "SELECT 1 + COUNT(*) AS rank FROM alpha_scores "
            "WHERE guild_id = ? AND kind = ? AND (score > ? OR (score = ? AND posts > ?))",
            (guild_id, kind, score, score, calls),
        ).fetchone()["rank"]

    cook = int(totals["cook"] or 0)
    skip = int(totals["skip"] or 0)
    total_votes = cook + skip
    return {
        "score": score,
        "calls": calls,
        "rank": rank if calls else None,
        "cook": cook,
        "skip": skip,
        "total_votes": total_votes,
        "approval": round(cook * 100 / total_votes) if total_votes else None,
        "average": score / calls if calls else 0.0,
        "best": dict(best) if best else None,
    }


def get_leaderboard(guild_id: int, kind: str = "alpha", limit: int = 10) -> list:
    with closing(_db()) as conn, conn:
        rows = conn.execute(
            "SELECT user_id, score, posts FROM alpha_scores "
            "WHERE guild_id = ? AND kind = ? AND posts > 0 "
            "ORDER BY score DESC, posts DESC LIMIT ?",
            (guild_id, kind, limit),
        ).fetchall()
    return [dict(r) for r in rows]


def _caller_tier(score: int) -> str:
    if score >= 50:
        return "🏆 Alpha Legend"
    if score >= 20:
        return "💎 Elite Caller"
    if score >= 10:
        return "🔥 Trusted Caller"
    if score >= 3:
        return "📈 Rising Caller"
    if score >= 0:
        return "🌱 New Caller"
    return "⚠️ Unproven Caller"


async def resolve_project_pfp(link: str) -> Optional[str]:
    """Best-effort project avatar for the shared link (X/Twitter profiles only).

    Uses unavatar.io — a public, unauthenticated avatar proxy — so this NEVER
    touches the Twikit session pool / residential proxies reserved for the
    brain scan and TweetWatcher. Returns None (caller falls back to their own
    Discord avatar) if the link isn't an X profile or has no resolvable pfp.
    """
    handle = twitter_handle_from_url(link)
    if not handle:
        return None
    url = f"https://unavatar.io/twitter/{handle}"
    check_url = f"{url}?fallback=false"
    try:
        timeout = aiohttp.ClientTimeout(total=6)
        async with aiohttp.ClientSession(timeout=timeout) as http:
            async with http.head(check_url, allow_redirects=True) as resp:
                if resp.status == 200:
                    return url
    except Exception:
        pass
    return None


def _vote_bar(pct: int) -> str:
    filled = max(0, min(10, round(pct / 10)))
    return "█" * filled + "░" * (10 - filled)


def _sentiment_field(cook_votes: int, skip_votes: int) -> str:
    total = cook_votes + skip_votes
    cook_pct = round(cook_votes * 100 / total) if total else 0
    skip_pct = round(skip_votes * 100 / total) if total else 0
    return (
        f"🍳 **Cook**  `{cook_votes}`  ({cook_pct}%)\n`{_vote_bar(cook_pct)}`\n\n"
        f"⏭️ **Skip**  `{skip_votes}`  ({skip_pct}%)\n`{_vote_bar(skip_pct)}`"
    )


def _plain_description(text: str, limit: int = 1500) -> str:
    """Normal-size embed description text — no code fence (which blocked
    auto-linking) and no blockquote (which Discord renders small/indented).
    Plain text reads at full embed-description size and still lets Discord
    auto-link any URL inside it."""
    body = (text or "").strip()[:limit]
    return body or "*Live community voting panel*"


def build_alert_embed(kind: str, caller: discord.Member, link: str, text: str,
                      score: int, cook_votes: int = 0, skip_votes: int = 0,
                      thumbnail_url: Optional[str] = None,
                      image_url: Optional[str] = None,
                      contract_address: Optional[str] = None) -> discord.Embed:
    meta = KIND_META.get(kind, KIND_META["alpha"])
    if kind == "meme":
        title = None
        description = _plain_description(text)
    else:
        title = f"{meta['emoji']} {meta['label']}"
        body = text.strip()[:1500]
        description = (
            (f"{body}\n\n" if body else "")
            + "```\nLive community voting panel\n```\n"
            "━━━━━━━━━━━━━━━━━━"
        )
    embed = discord.Embed(
        title=title,
        description=description[:4000],
        color=meta["color"],
        timestamp=datetime.now(timezone.utc),
    )
    icon = brand_logo_embed_icon()
    author_name = f"{_BRAND} MEME COIN CALL" if kind == "meme" else f"{_BRAND} {meta['verb'].upper()} CALL"
    if icon:
        embed.set_author(name=author_name, icon_url=icon)
    else:
        embed.set_author(name=author_name)
    if kind == "meme":
        embed.add_field(
            name="Caller",
            value=f"{caller.mention}  ·  Score `{score:+d}`  ·  {_caller_tier(score)}",
            inline=False,
        )
        if contract_address:
            embed.add_field(name="📋 Contract Address", value=f"`{contract_address}`", inline=False)
        if link:
            # Its own field (not masked behind link text) so it's fully
            # visible AND clickable — Discord auto-links a bare URL value.
            embed.add_field(name="🔗 Link", value=link, inline=False)
    else:
        if link:
            # Link is shown as a plain, fully-visible URL (not masked behind text).
            embed.add_field(name="🔗 Project", value=link, inline=True)
        embed.add_field(name="👤 Caller", value=caller.mention, inline=True)
        embed.add_field(
            name="📊 Score",
            value=f"`{score:+d}`\n{_caller_tier(score)}",
            inline=True,
        )
    embed.add_field(
        name="🗳️ Community Sentiment",
        value=_sentiment_field(cook_votes, skip_votes),
        inline=False,
    )
    if kind != "meme":
        embed.add_field(
            name="📌 Status",
            value="`LIVE VOTING` • `POST REWARD PENDING: 0/2 GOOD CALLS`",
            inline=False,
        )
    embed.set_thumbnail(url=thumbnail_url or caller.display_avatar.url)
    if image_url:
        embed.set_image(url=image_url)
    embed.set_footer(text=f"{_BRAND} • Cook {SCORE_COOK:+d} · Skip {SCORE_SKIP:+d} · Vote below")
    return embed


async def award_qualified_post(bot: commands.Bot, post: sqlite3.Row) -> bool:
    """Pay a qualified call once; a restart can retry a crash between DB writes."""
    if post["kind"] != "alpha" or not post["reward_verified"] or post["posting_award_done"]:
        return False
    guild = bot.get_guild(int(post["guild_id"]))
    if guild is None:
        return False
    member = guild.get_member(int(post["poster_id"]))
    if member is None:
        try:
            member = await asyncio.wait_for(guild.fetch_member(int(post["poster_id"])), timeout=5)
        except (discord.HTTPException, asyncio.TimeoutError):
            return False
    try:
        import engagement

        await asyncio.to_thread(
            engagement.award_call_posted, int(post["poster_id"]), "alpha",
            int(post["message_id"]), member,
        )
        await asyncio.to_thread(finish_posting_award, int(post["id"]))
        return True
    except Exception as error:
        logger.warning("[AlphaPing] qualified post award retry needed: %s", type(error).__name__)
        return False


class AlertVoteView(discord.ui.View):
    """Single persistent view shared by alpha + meme calls. The alert `kind`
    is looked up from the post row (by message id) rather than encoded in the
    custom_id, so one registered view instance routes clicks for both alert
    types. cook_votes/skip_votes/link only shape THIS message's rendered
    button labels + Link button at send time — Discord preserves each sent
    message's components independently of the bot process, so a fresh
    zero-state view registered at boot (see MarketAlertsCog.__init__) is all
    that's needed for interaction routing to keep working across restarts.
    """

    def __init__(self, cook_votes: int = 0, skip_votes: int = 0,
                link: Optional[str] = None) -> None:
        super().__init__(timeout=None)
        self.cook_button = discord.ui.Button(
            label=f"Cook {cook_votes}", emoji="🍳",
            style=discord.ButtonStyle.success, custom_id="alpha_vote_cook",
        )
        self.cook_button.callback = self._on_cook
        self.skip_button = discord.ui.Button(
            label=f"Skip {skip_votes}", emoji="⏭️",
            style=discord.ButtonStyle.secondary, custom_id="alpha_vote_skip",
        )
        self.skip_button.callback = self._on_skip
        self.add_item(self.cook_button)
        self.add_item(self.skip_button)
        if link:
            # Link-style buttons open the URL client-side; Discord never
            # routes them through the bot, so no custom_id/persistence needed.
            self.add_item(discord.ui.Button(
                label="Project", emoji="🔗",
                style=discord.ButtonStyle.link, url=link,
            ))

    async def _on_cook(self, interaction: discord.Interaction) -> None:
        await self._handle(interaction, "cook")

    async def _on_skip(self, interaction: discord.Interaction) -> None:
        await self._handle(interaction, "skip")

    async def _handle(self, interaction: discord.Interaction, vote: str) -> None:
        post = get_post_by_message(interaction.message.id)
        if not post:
            await interaction.response.send_message(
                "This call is no longer active.", ephemeral=True
            )
            return
        if interaction.user.id == post["poster_id"]:
            await interaction.response.send_message(
                "You cannot vote on your own call.", ephemeral=True
            )
            return

        kind = post["kind"] if "kind" in post.keys() else "alpha"
        result = cast_vote(
            post["id"], interaction.user.id, vote,
            post["poster_id"], post["guild_id"], kind,
        )
        label = "Cook" if vote == "cook" else "Skip"
        if result in {"already_same", "self_vote"}:
            await interaction.response.send_message(
                f"You already voted **{label}**." if result == "already_same" else "You cannot vote on your own call.",
                ephemeral=True,
            )
            return

        await interaction.response.defer(ephemeral=True)

        # Engagement points: pay the voter for curating, and move the caller's
        # points by the vote (Cook pays, Skip deducts). Both are idempotent —
        # a changed vote will not re-award. Never allowed to break voting.
        try:
            import engagement

            engagement.award_vote_cast(interaction.user.id, post["id"], vote)
            engagement.award_vote_received(
                post["poster_id"], post["id"], interaction.user.id, vote
            )
            qualified_post = get_post_by_message(interaction.message.id)
            if kind == "alpha" and qualified_post and qualified_post["reward_verified"]:
                await award_qualified_post(interaction.client, qualified_post)
            # Queue the caller's updated Alpha Score for the staking mirror.
            # Keep even the local lookup off the interaction event loop.
            asyncio.create_task(
                asyncio.to_thread(
                    engagement.sync_alpha_score, post["poster_id"], post["guild_id"], kind
                )
            )
        except Exception as e:
            logger.warning("[AlphaPing] engagement award failed: %s", e)

        cook_votes, skip_votes = get_vote_counts(post["id"])
        score, _ = get_poster_score(post["guild_id"], post["poster_id"], kind)
        qualified_post = get_post_by_message(interaction.message.id)
        self.cook_button.label = f"Cook {cook_votes}"
        self.skip_button.label = f"Skip {skip_votes}"
        if interaction.message.embeds:
            embed = interaction.message.embeds[0].copy()
            for index, field in enumerate(embed.fields):
                if field.name == "📊 Score":
                    embed.set_field_at(
                        index, name="📊 Score",
                        value=f"`{score:+d}`\n{_caller_tier(score)}", inline=True,
                    )
                elif field.name == "Caller":
                    embed.set_field_at(
                        index, name="Caller",
                        value=f"<@{post['poster_id']}>  ·  Score `{score:+d}`  ·  {_caller_tier(score)}",
                        inline=False,
                    )
                elif field.name == "🗳️ Community Sentiment":
                    embed.set_field_at(
                        index, name="🗳️ Community Sentiment",
                        value=_sentiment_field(cook_votes, skip_votes),
                        inline=False,
                    )
                elif field.name == "📌 Status" and kind == "alpha":
                    status = ("`LIVE VOTING` • `POST REWARD QUALIFIED`" if qualified_post and qualified_post["reward_verified"]
                              else f"`LIVE VOTING` • `POST REWARD PENDING: {cook_votes}/2 GOOD CALLS`")
                    embed.set_field_at(index, name="📌 Status", value=status, inline=False)
            await interaction.message.edit(embed=embed, view=self)

        action = "changed to" if result == "changed" else "recorded as"
        await interaction.followup.send(
            f"Your vote was {action} **{label}**.", ephemeral=True
        )


class MarketAlertsCog(commands.Cog, name="MarketAlerts"):
    def __init__(self, bot: commands.Bot) -> None:
        self.bot = bot
        self._award_reconcile_lock = asyncio.Lock()
        init_alpha_tables()
        bot.add_view(AlertVoteView())

    @commands.Cog.listener()
    async def on_ready(self) -> None:
        if self._award_reconcile_lock.locked():
            return
        async with self._award_reconcile_lock:
            for _ in range(20):
                posts = await asyncio.to_thread(pending_verified_post_awards, 30)
                if not posts:
                    break
                completed = 0
                for post in posts:
                    completed += int(await award_qualified_post(self.bot, post))
                if completed == 0:
                    break

    async def _post_alert(self, ctx: commands.Context, kind: str,
                          channel_ids: Sequence[int], role_id: int,
                          link: str, text: str, image: Optional[discord.Attachment],
                          contract_address: Optional[str] = None) -> None:
        if not ctx.guild:
            return
        allowed_channel_ids = {int(cid) for cid in channel_ids if int(cid) > 0}
        if ctx.channel.id not in allowed_channel_ids:
            await ctx.send(f"Use this command in a configured {kind} channel.", ephemeral=True)
            return

        link = link.strip().strip("<>")
        if link and (not _URL_RE.fullmatch(link) or len(link) > 512):
            await ctx.send("Please enter a valid http or https link.", ephemeral=True)
            return
        if image and not (image.content_type or "").startswith("image/"):
            await ctx.send("Please attach an image.", ephemeral=True)
            return
        if kind == "meme":
            contract_address = (contract_address or "").strip()
            if not (_EVM_CA_RE.fullmatch(contract_address) or _SOLANA_CA_RE.fullmatch(contract_address)):
                await ctx.send("Enter an Ethereum or Solana contract address.", ephemeral=True)
                return
        elif not (link or text.strip() or image):
            await ctx.send("Include a link, description, or image for the alert.", ephemeral=True)
            return

        target_role = ctx.guild.get_role(role_id) if role_id else None
        if role_id and target_role is None:
            await ctx.send("The alert role is not configured.", ephemeral=True)
            return

        await ctx.defer()
        score, _ = get_poster_score(ctx.guild.id, ctx.author.id, kind)
        thumbnail_url = None if kind == "meme" else await resolve_project_pfp(link)
        image_url = image.url if image else None
        embed = build_alert_embed(
            kind, ctx.author, link, text, score,
            thumbnail_url=thumbnail_url, image_url=image_url,
            contract_address=contract_address,
        )

        # Slash options are private to Discord and the bot: include the address
        # in the actual alert for readers and contract-aware integrations.
        message_content = "\n".join(filter(None, (
            target_role.mention if target_role else None, contract_address
        ))) or None
        try:
            posted = await ctx.send(
                message_content,
                embed=embed,
                view=AlertVoteView(cook_votes=0, skip_votes=0, link=link or None),
                allowed_mentions=discord.AllowedMentions(
                    everyone=False, users=False, roles=[target_role] if target_role else False, replied_user=False
                ),
            )
            save_alpha_post(
                ctx.guild.id, ctx.channel.id, posted.id, ctx.author.id,
                f"{contract_address or link}\n{text}", kind,
            )
        except Exception:
            logger.exception(f"[AlphaPing] Failed to create {kind} alert")
            await ctx.send("Could not create the alert.", delete_after=8)
            return

        # Meme calls keep their existing award. New Alpha calls wait for two
        # distinct Good Calls; the vote handler pays their posting award once.
        if kind != "alpha":
            try:
                import engagement

                engagement.award_call_posted(ctx.author.id, kind, posted.id, member=ctx.author)
            except Exception as e:
                logger.warning("[AlphaPing] engagement call award failed: %s", e)

    @community_command(name="alpha", description="Post an alpha call with a link, description or image")
    async def alpha(self, ctx: commands.Context, link: str = "", description: str = "",
                    image: Optional[discord.Attachment] = None) -> None:
        await self._post_alert(ctx, "alpha", ALPHA_CHANNEL_IDS, ALPHA_TARGET_ROLE_ID,
                               link, description, image)

    @community_command(name="meme", description="Post a meme call with a contract address and optional details")
    async def meme(self, ctx: commands.Context, contract: str, link: str = "",
                   description: str = "", image: Optional[discord.Attachment] = None) -> None:
        await self._post_alert(ctx, "meme", MEME_CHANNEL_IDS, MEME_TARGET_ROLE_ID,
                               link, description, image, contract)

    async def _send_caller_profile(self, ctx: commands.Context, kind: str,
                                   member: Optional[discord.Member]) -> None:
        if not ctx.guild:
            return
        meta = KIND_META.get(kind, KIND_META["alpha"])
        target = member or ctx.author
        stats = get_caller_stats(ctx.guild.id, target.id, kind)
        score = stats["score"]
        color = 0x57F287 if score >= 10 else (0xED4245 if score < 0 else meta["color"])
        embed = discord.Embed(
            title=f"{target.display_name}'s {meta['profile_title']}",
            description=f"{target.mention}\n**{_caller_tier(score)}**",
            color=color,
            timestamp=datetime.now(timezone.utc),
        )
        icon = brand_logo_embed_icon()
        if icon:
            embed.set_author(name=f"{_BRAND} · Caller Analytics", icon_url=icon)
        embed.set_thumbnail(url=target.display_avatar.url)

        rank = f"#{stats['rank']}" if stats["rank"] else "Unranked"
        approval = (
            f"{stats['approval']}%" if stats["approval"] is not None else "No votes"
        )
        embed.add_field(name="Reputation", value=f"**{score:+d} pts**", inline=True)
        embed.add_field(name=f"{meta['verb']} Calls", value=f"**{stats['calls']}**", inline=True)
        embed.add_field(name="Server Rank", value=f"**{rank}**", inline=True)
        embed.add_field(name="🍳 Cook", value=f"**{stats['cook']}**", inline=True)
        embed.add_field(name="⏭️ Skip", value=f"**{stats['skip']}**", inline=True)
        embed.add_field(name="Approval", value=f"**{approval}**", inline=True)
        embed.add_field(
            name="Performance",
            value=(
                f"Average per call: **{stats['average']:+.1f} pts**\n"
                f"Community votes: **{stats['total_votes']}**"
            ),
            inline=False,
        )

        best = stats["best"]
        if best:
            jump_url = (
                f"https://discord.com/channels/{ctx.guild.id}/"
                f"{best['channel_id']}/{best['message_id']}"
            )
            lines = (best["content"] or "").splitlines()
            summary = " ".join(lines[1:] if len(lines) > 1 else lines).strip()
            best_score = int(best["call_score"] or 0)
            best_value = (
                f"[Open best call]({jump_url}) · **{best_score:+d} pts**\n"
                f"🍳 {int(best['cook'] or 0)}  ·  ⏭️ {int(best['skip'] or 0)}"
            )
            if summary:
                best_value += f"\n> {summary[:220]}"
            embed.add_field(name=f"🏅 Best {meta['verb']} Call", value=best_value, inline=False)
        else:
            embed.add_field(
                name=f"🏅 Best {meta['verb']} Call",
                value=f"No {meta['verb'].lower()} calls yet.",
                inline=False,
            )

        embed.set_footer(
            text=f"Cook {SCORE_COOK:+d} · Skip {SCORE_SKIP:+d} · Live statistics"
        )
        await ctx.send(embed=embed)

    @community_command(name="alphascore", description="Show alpha caller stats for yourself or another member")
    async def alpha_score(
        self, ctx: commands.Context,
        member: Optional[discord.Member] = None,
    ) -> None:
        await self._send_caller_profile(ctx, "alpha", member)

    @community_command(name="memescore", description="Show meme caller stats for yourself or another member")
    async def meme_score(
        self, ctx: commands.Context,
        member: Optional[discord.Member] = None,
    ) -> None:
        await self._send_caller_profile(ctx, "meme", member)

    async def _send_leaderboard(self, ctx: commands.Context, kind: str,
                                limit: int) -> None:
        if not ctx.guild:
            return
        meta = KIND_META.get(kind, KIND_META["alpha"])
        limit = max(1, min(20, limit))
        rows = get_leaderboard(ctx.guild.id, kind, limit)

        embed = discord.Embed(
            title=f"🏆 {meta['verb']} Leaderboard",
            color=meta["color"],
            timestamp=datetime.now(timezone.utc),
        )
        icon = brand_logo_embed_icon()
        if icon:
            embed.set_author(name=f"{_BRAND} · Top Callers", icon_url=icon)

        if not rows:
            embed.description = f"No {meta['verb'].lower()} calls tracked yet."
        else:
            medals = {0: "🥇", 1: "🥈", 2: "🥉"}
            lines = []
            for index, row in enumerate(rows):
                member = ctx.guild.get_member(row["user_id"])
                name = member.mention if member else f"<@{row['user_id']}>"
                rank_label = medals.get(index, f"`#{index + 1}`")
                lines.append(
                    f"{rank_label} {name} — **{row['score']:+d} pts** "
                    f"({row['posts']} call{'s' if row['posts'] != 1 else ''})"
                )
            embed.description = "\n".join(lines)

        embed.set_footer(text=f"Cook {SCORE_COOK:+d} · Skip {SCORE_SKIP:+d} · Top {limit}")
        await ctx.send(embed=embed)

    @community_command(name="alphaleaderboard", description="Show alpha caller rankings")
    async def alpha_leaderboard(self, ctx: commands.Context, limit: int = 10) -> None:
        await self._send_leaderboard(ctx, "alpha", limit)

    @community_command(name="memeleaderboard", description="Show meme caller rankings")
    async def meme_leaderboard(self, ctx: commands.Context, limit: int = 10) -> None:
        await self._send_leaderboard(ctx, "meme", limit)


async def setup(bot: commands.Bot) -> None:
    await bot.add_cog(MarketAlertsCog(bot))

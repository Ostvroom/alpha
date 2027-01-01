"""Discord commands for the engagement points system.

Read-only reporting over the engagement ledger, Discord votes and staking
profile. Only the staking site knows which Alpha posts were actually paid.
"""
from __future__ import annotations

import asyncio
import logging
from datetime import datetime, timezone
from typing import Optional

import aiohttp
import discord
from discord.ext import commands

import engagement
import staking_help
from community_slash import community_command
from brand_assets import brand_logo_embed_icon

logger = logging.getLogger(__name__)

_BRAND = "VELCOR3"
_COLOR = 0x00C4FF
_ALPHA_POST_REWARD = 50

# Friendly labels for the ledger's event_type values.
_TYPE_LABELS = {
    "message_activity": "💬 Chat",
    "alpha_call": "📣 Qualified calls",
    "vote_cast": "🗳️ Votes cast",
    "call_vote_received": "⭐ Votes received",
    "x_engage": "🚀 X engagement",
}


def _label(event_type: str) -> str:
    return _TYPE_LABELS.get(event_type, f"`{event_type}`")


def _fmt_dt(raw: str) -> str:
    """Ledger timestamps are ISO-8601 UTC; render as a Discord relative stamp."""
    if not raw:
        return "—"
    try:
        dt = datetime.fromisoformat(raw)
        if dt.tzinfo is None:
            dt = dt.replace(tzinfo=timezone.utc)
        return f"<t:{int(dt.timestamp())}:R>"
    except Exception:
        return raw[:19]


async def _alpha_rewards(user_id: int) -> str:
    """Only expose lifetime Alpha post credits, never the private account balance."""
    unavailable = "Staking rewards temporarily unavailable. Try again shortly."
    try:
        account = await staking_help.fetch_account(user_id)
    except (aiohttp.ClientError, asyncio.TimeoutError, RuntimeError, ValueError) as exc:
        logger.warning("[POINTS] Staking lookup unavailable: %s", type(exc).__name__)
        return unavailable
    if not account["linked"]:
        return f"Link Discord on the [staking profile]({staking_help.SITE}/profile) to see rewards."
    alpha = account.get("alpha")
    if not isinstance(alpha, dict):
        return unavailable
    posts = alpha.get("verifiedPosts")
    if type(posts) is not int or posts < 0:
        return unavailable
    # The signed endpoint returns rewarded_posts, including the historical
    # backfill. Both that backfill and live credits paid 50 $V3 per post.
    earned = alpha.get("postRewardsXp", posts * _ALPHA_POST_REWARD)
    if type(earned) is not int or earned < 0:
        return unavailable
    return (
        f"## 💎 {earned:,} $V3 earned\n"
        f"**{posts:,}** credited {'post' if posts == 1 else 'posts'}, including historical rewards."
    )


class EngagementCommands(commands.Cog, name="Engagement"):
    def __init__(self, bot: commands.Bot) -> None:
        self.bot = bot

    # ---------------------------------------------------------------- leaderboard
    @community_command(name="engagelb", description="Show the all-time engagement leaderboard")
    async def engage_leaderboard(self, ctx: commands.Context, limit: int = 10) -> None:
        """Top engagement earners. `/engagelb [limit]`"""
        if not ctx.guild:
            return
        limit = max(1, min(25, int(limit)))
        rows = engagement.get_points_leaderboard(limit)

        embed = discord.Embed(
            title="🏆 Engagement Leaderboard",
            color=_COLOR,
            timestamp=datetime.now(timezone.utc),
        )
        icon = brand_logo_embed_icon()
        if icon:
            embed.set_author(name=f"{_BRAND} · Top Earners", icon_url=icon)

        if not rows:
            embed.description = (
                "No engagement recorded yet.\n"
                "Quality messages count in all server channels except configured exclusions."
            )
        else:
            medals = {0: "🥇", 1: "🥈", 2: "🥉"}
            lines = []
            for i, r in enumerate(rows):
                rank = medals.get(i, f"`#{i + 1}`")
                lines.append(
                    f"{rank} <@{r['user_id']}> — **{int(r['points']):+d} pts** "
                    f"({int(r['events'])} events)"
                )
            embed.description = "\n".join(lines)[:4000]

        embed.set_footer(text=f"All-time · top {limit}")
        await ctx.send(embed=embed, allowed_mentions=discord.AllowedMentions.none())

    # ---------------------------------------------------------------- weekly
    @community_command(name="engageweek", description="Show the last seven days of engagement scores")
    async def engage_week(self, ctx: commands.Context, limit: int = 10) -> None:
        """Top earners over the last 7 days. `/engageweek [limit]`"""
        if not ctx.guild:
            return
        limit = max(1, min(25, int(limit)))
        rows = engagement.get_points_leaderboard(limit, days=7)

        embed = discord.Embed(
            title="📅 Weekly Engagement Leaderboard",
            color=_COLOR,
            timestamp=datetime.now(timezone.utc),
        )
        icon = brand_logo_embed_icon()
        if icon:
            embed.set_author(name=f"{_BRAND} · Last 7 Days", icon_url=icon)

        if not rows:
            embed.description = "No engagement in the last 7 days."
        else:
            medals = {0: "🥇", 1: "🥈", 2: "🥉"}
            embed.description = "\n".join(
                f"{medals.get(i, f'`#{i + 1}`')} <@{r['user_id']}> — "
                f"**{int(r['points']):+d} pts** ({int(r['events'])} events)"
                for i, r in enumerate(rows)
            )[:4000]

        embed.set_footer(text=f"Rolling 7 days · top {limit}")
        await ctx.send(embed=embed, allowed_mentions=discord.AllowedMentions.none())

    # ---------------------------------------------------------------- member
    @community_command(name="points", description="Show lifetime Alpha post rewards in $V3, Discord score and rank for you or another member")
    async def points(self, ctx: commands.Context, member: Optional[discord.Member] = None):
        from alpha_ping import get_caller_stats, get_weekly_poster_score

        target = member or ctx.author
        await ctx.defer()
        rewards, s, weekly = await asyncio.gather(
            _alpha_rewards(target.id),
            asyncio.to_thread(get_caller_stats, ctx.guild.id, target.id, "alpha"),
            asyncio.to_thread(get_weekly_poster_score, ctx.guild.id, target.id, "alpha"),
        )
        weekly_score, weekly_calls, _ = weekly
        rank = f"#{s['rank']}" if s["rank"] else "Unranked"
        performance = "No Alpha calls tracked in this server."
        if s["calls"]:
            approval = f"**{s['approval']}%** approval" if s["approval"] is not None else "No votes yet"
            performance = (
                f"**{s['calls']:,}** {'call' if s['calls'] == 1 else 'calls'} tracked  ·  {approval}\n"
                f"🍳 Cook **{s['cook']:,}**  ·  ⏭️ Skip **{s['skip']:,}**"
            )

        ui = discord.ui
        card = ui.Container(
            ui.Section(
                f"### 🏆 Alpha Profile  ·  {target.mention}",
                f"**Alpha Score**  `{s['score']:+d}`  ·  **Rank**  `{rank}`",
                accessory=ui.Thumbnail(target.display_avatar.url),
            ),
            ui.Separator(),
            ui.TextDisplay(rewards),
            ui.Separator(),
            ui.TextDisplay(f"### 📊 Discord activity\n{performance}"),
            ui.TextDisplay(
                "### 📅 This week\n"
                f"**{weekly_score:+d}** score  ·  **{weekly_calls:,}** qualified {'call' if weekly_calls == 1 else 'calls'}"
            ),
            accent_colour=_COLOR,
        )
        best = s["best"]
        if best:
            url = f"https://discord.com/channels/{ctx.guild.id}/{best['channel_id']}/{best['message_id']}"
            card.add_item(ui.ActionRow(ui.Button(
                emoji="🔗", label=f"View best call  ·  {best['call_score']:+d} score", url=url,
            )))
        card.add_item(ui.Separator())
        card.add_item(ui.TextDisplay(
            f"Get **2 positive votes** from different members to earn **{_ALPHA_POST_REWARD} $V3** per Alpha post."
        ))
        view = ui.LayoutView(timeout=None)
        view.add_item(card)
        await ctx.send(view=view, allowed_mentions=discord.AllowedMentions.none())

    @community_command(name="engagescore", description="Show your engagement points or another member’s breakdown")
    async def engage_score(self, ctx: commands.Context,
                           member: Optional[discord.Member] = None) -> None:
        if not ctx.guild:
            return
        target = member or ctx.author
        s = engagement.get_user_breakdown(target.id)

        embed = discord.Embed(
            title=f"{target.display_name}'s Engagement",
            description=target.mention,
            color=_COLOR,
            timestamp=datetime.now(timezone.utc),
        )
        icon = brand_logo_embed_icon()
        if icon:
            embed.set_author(name=f"{_BRAND} · Member Activity", icon_url=icon)
        embed.set_thumbnail(url=target.display_avatar.url)

        rank = f"#{s['rank']}" if s["rank"] else "Unranked"
        embed.add_field(name="Total", value=f"**{s['total']:+d} pts**", inline=True)
        embed.add_field(name="Rank", value=f"**{rank}**", inline=True)
        embed.add_field(name="Events", value=f"**{s['events']}**", inline=True)
        embed.add_field(name="Today", value=f"**{s['today']:+d} pts**", inline=True)
        embed.add_field(name="Last 7d", value=f"**{s['week']:+d} pts**", inline=True)
        embed.add_field(
            name="Daily cap",
            value=f"**{s['today']}/{engagement.GLOBAL_DAILY_CAP}**",
            inline=True,
        )

        if s["by_type"]:
            embed.add_field(
                name="Breakdown",
                value="\n".join(
                    f"{_label(t['event_type'])} — **{int(t['points']):+d} pts** "
                    f"({int(t['events'])}x)"
                    for t in s["by_type"]
                )[:1024],
                inline=False,
            )
        else:
            embed.add_field(
                name="Breakdown",
                value="No activity recorded yet.",
                inline=False,
            )

        if s["events"]:
            embed.add_field(
                name="Activity",
                value=f"First: {_fmt_dt(s['first_at'])}\nLast: {_fmt_dt(s['last_at'])}",
                inline=False,
            )

        embed.set_footer(text="Engagement points · separate from $V3 and Vote Score")
        await ctx.send(embed=embed, allowed_mentions=discord.AllowedMentions.none())

    # ---------------------------------------------------------------- server
    @community_command(name="engagestats", description="Show server activity and engagement totals")
    async def engage_stats(self, ctx: commands.Context, days: int = 7) -> None:
        """Server-wide activity overview. `/engagestats [days]`"""
        if not ctx.guild:
            return
        days = max(1, min(90, int(days)))
        s = engagement.get_activity_summary(days)
        win, today, allt = s["window"], s["today"], s["alltime"]

        embed = discord.Embed(
            title="📊 Engagement Activity",
            color=_COLOR,
            timestamp=datetime.now(timezone.utc),
        )
        icon = brand_logo_embed_icon()
        if icon:
            embed.set_author(name=f"{_BRAND} · Server Activity", icon_url=icon)

        embed.add_field(
            name="Today",
            value=(
                f"**{int(today.get('points') or 0):+d} pts**\n"
                f"{int(today.get('events') or 0)} events · "
                f"{int(today.get('members') or 0)} members"
            ),
            inline=True,
        )
        embed.add_field(
            name=f"Last {days}d",
            value=(
                f"**{int(win.get('points') or 0):+d} pts**\n"
                f"{int(win.get('events') or 0)} events · "
                f"{int(win.get('members') or 0)} members"
            ),
            inline=True,
        )
        embed.add_field(
            name="All time",
            value=(
                f"**{int(allt.get('points') or 0):+d} pts**\n"
                f"{int(allt.get('events') or 0)} events · "
                f"{int(allt.get('members') or 0)} members"
            ),
            inline=True,
        )

        if s["by_type"]:
            embed.add_field(
                name=f"By activity (last {days}d)",
                value="\n".join(
                    f"{_label(t['event_type'])} — **{int(t['points']):+d} pts** · "
                    f"{int(t['events'])} events · {int(t['members'])} members"
                    for t in s["by_type"]
                )[:1024],
                inline=False,
            )
        else:
            embed.add_field(
                name=f"By activity (last {days}d)",
                value="No activity in this window.",
                inline=False,
            )

        backlog = engagement.log_backlog_size()
        footer = f"Rolling {days} days"
        if backlog:
            footer += f" · {backlog} log entries queued"
        embed.set_footer(text=footer)
        await ctx.send(embed=embed, allowed_mentions=discord.AllowedMentions.none())

    # ---------------------------------------------------------------- config check
    @community_command(name="engageconfig", description="Show the engagement rules and reward settings", manage_guild=True)
    async def engage_config(self, ctx: commands.Context) -> None:
        """Show quality-chat reward rules and channel setup (admin only)."""
        if not ctx.guild:
            return
        priority_ids = engagement._priority_channel_ids()
        excluded_ids = engagement._excluded_channel_ids()

        embed = discord.Embed(
            title="⚙️ Engagement Configuration",
            color=_COLOR,
            timestamp=datetime.now(timezone.utc),
        )
        embed.add_field(
            name="Quality chat rewards",
            value=(
                "Standard channels: **10 accepted messages = 1 $V3**\n"
                "Trading, shitcoin and Alpha channels: **10 accepted messages = 5 $V3**"
            ),
            inline=False,
        )
        embed.add_field(
            name="Daily caps",
            value=(
                f"Chat **{engagement.MSG_DAILY_CAP}** · Calls **{engagement.CALL_DAILY_CAP}**\n"
                f"Votes **{engagement.VOTE_CAST_DAILY_CAP}** · "
                f"Cook received **{engagement.COOK_RECEIVED_DAILY_CAP}**\n"
                f"X engage **{engagement.X_ENGAGE_DAILY_CAP}/day** · "
                f"**Global {engagement.GLOBAL_DAILY_CAP}**"
            ),
            inline=False,
        )
        embed.add_field(
            name="Anti-spam",
            value=(
                f"Distinct messages can count back-to-back · "
                f"Min length **{engagement.MSG_MIN_CHARS}** · "
                f"Min words **{engagement.MSG_MIN_WORDS}**\n"
                f"Account age **{engagement.MIN_ACCOUNT_AGE_DAYS}d** · "
                f"Member age **{engagement.MIN_MEMBER_AGE_HOURS}h**"
            ),
            inline=False,
        )
        if excluded_ids:
            shown = ", ".join(f"<#{c}>" for c in list(excluded_ids)[:15])
            embed.add_field(
                name=f"Excluded channels ({len(excluded_ids)})",
                value=shown[:1024],
                inline=False,
            )
        else:
            embed.add_field(
                name="Eligible channels",
                value="All server conversation channels.",
                inline=False,
            )
        priority_value = ", ".join(f"<#{c}>" for c in list(priority_ids)[:15])
        embed.add_field(
            name="Boosted channels",
            value=priority_value or "Matched by name: trading, shitcoin, Alpha discussion.",
            inline=False,
        )
        log_state = (
            f"<#{engagement.LOG_CHANNEL_ID}> every {engagement.LOG_FLUSH_SECONDS}s"
            if engagement.LOG_ENABLED and engagement.LOG_CHANNEL_ID
            else "disabled"
        )
        embed.add_field(name="Audit log", value=log_state, inline=False)
        await ctx.send(embed=embed, allowed_mentions=discord.AllowedMentions.none())

async def setup(bot: commands.Bot) -> None:
    await bot.add_cog(EngagementCommands(bot))

"""Read-only staking guidance for the existing VELCOR3 Discord bot."""

import asyncio
import hashlib
import hmac
import json
import os
import time

import aiohttp
import discord
from discord import app_commands
from discord.ext import commands


SITE = "https://staking.velcor3.com"
API = SITE + "/api/integrations/discord/staking-help"
SECRET = (os.getenv("DISCORD_SYNC_SECRET") or "").strip()
try:
    HELP_CHANNEL_ID = int(os.getenv("STAKING_HELP_CHANNEL_ID") or "0")
except ValueError:
    HELP_CHANNEL_ID = 0

TOPICS = {
    "alpha": (
        "Alpha Score",
        "Post an Alpha through the Ping Bot. Community Good Calls raise your current score and Skips can lower it. "
        "Your best score keeps unlocked cards available. Each verified post earns 50 $V3 separately. "
        "Claim milestone cards on your website profile: 10, 25 and 50 score give $V3; "
        "100, 250 and 500 unlock staking boosts. Only the highest claimed boost applies to future staking rewards.",
    ),
    "wallet": (
        "Wallets and access",
        "Sign in with your main wallet or a linked wallet that the main wallet has allowed to access the shared account. "
        "Linking needs a signature from each wallet. Your NFTs stay in your wallets; no transfer is needed. "
        "A Ledger may still ask you to approve a signature on the device.",
    ),
    "staking": (
        "Staking rewards",
        "The site checks verified Velcorians across your linked wallets and counts up to 3 NFTs for staking earnings. "
        "Daily rewards depend on eligible NFTs and applicable boosts. Check your Staking page for your exact next check and reward.",
    ),
    "balance": (
        "$V3 balance",
        "Your usable $V3 pays for raffle entries, auction bids and marketplace claims. "
        "If your account no longer holds a Velcorian, saved $V3 can be locked and requires team review to unlock. "
        "Use `/staking-me` to see your private account status.",
    ),
    "raffle": (
        "Raffles, auctions and marketplace",
        "Open the relevant website page to see the live price, deadline and entries. "
        "A raffle ticket spends $V3; an auction bid reserves $V3 while active. "
        "The team delivers prizes manually. Check the event page for its final result.",
    ),
}


def topic_for(text: str) -> str:
    lower = text.lower()
    if any(word in lower for word in ("alpha", "ping", "vote", "boost", "milestone")):
        return "alpha"
    if any(word in lower for word in ("wallet", "ledger", "login", "sign in", "link")):
        return "wallet"
    if any(word in lower for word in ("raffle", "giveaway", "auction", "marketplace", "bid")):
        return "raffle"
    if any(word in lower for word in ("balance", "points", "spend", "freeze", "locked")):
        return "balance"
    return "staking"


def help_embed(topic: str) -> discord.Embed:
    title, description = TOPICS[topic]
    embed = discord.Embed(title=title, description=description, color=0xD4AF37)
    embed.add_field(name="Website", value=f"[Open Velcorians staking]({SITE})")
    embed.set_footer(text="Read-only guidance · For your own numbers, use /staking-me")
    return embed


async def fetch_account(discord_id: int) -> dict:
    if len(SECRET) < 32:
        raise RuntimeError("Staking help is not configured")
    body = json.dumps({"discordUserId": str(discord_id)}, separators=(",", ":"))
    timestamp = str(int(time.time()))
    signature = hmac.new(SECRET.encode(), f"{timestamp}.{body}".encode(), hashlib.sha256).hexdigest()
    headers = {
        "Content-Type": "application/json",
        "X-Velcorians-Timestamp": timestamp,
        "X-Velcorians-Signature": signature,
    }
    timeout = aiohttp.ClientTimeout(total=8)
    async with aiohttp.ClientSession(timeout=timeout) as session:
        async with session.post(API, data=body, headers=headers) as response:
            if response.status != 200:
                raise RuntimeError("Staking account lookup is temporarily unavailable")
            data = await response.json()
            if not isinstance(data, dict) or not isinstance(data.get("linked"), bool):
                raise RuntimeError("Unexpected account response")
            return data


class StakingHelp(commands.Cog):
    def __init__(self, bot: commands.Bot):
        self.bot = bot
        self._last_mention: dict[int, float] = {}

    @app_commands.command(name="staking-help", description="How Velcorians staking and Alpha rewards work")
    @app_commands.describe(topic="Choose a topic")
    @app_commands.choices(topic=[
        app_commands.Choice(name="Staking rewards", value="staking"),
        app_commands.Choice(name="Alpha Score", value="alpha"),
        app_commands.Choice(name="Wallets and access", value="wallet"),
        app_commands.Choice(name="$V3 balance", value="balance"),
        app_commands.Choice(name="Raffles and auctions", value="raffle"),
    ])
    @app_commands.checks.cooldown(2, 30.0)
    async def staking_help(self, interaction: discord.Interaction, topic: str = "staking"):
        await interaction.response.send_message(embed=help_embed(topic if topic in TOPICS else "staking"), ephemeral=True)

    @app_commands.command(name="staking-me", description="See your private staking and Alpha status")
    @app_commands.checks.cooldown(2, 30.0)
    async def staking_me(self, interaction: discord.Interaction):
        await interaction.response.defer(ephemeral=True, thinking=True)
        try:
            account = await fetch_account(interaction.user.id)
        except (RuntimeError, aiohttp.ClientError, asyncio.TimeoutError):
            await interaction.followup.send("I can't read your account right now. Please try your website profile shortly.", ephemeral=True)
            return
        if not account["linked"]:
            await interaction.followup.send(f"Connect and verify your Discord account on [your website profile]({SITE}/profile) first.", ephemeral=True)
            return
        embed = discord.Embed(title="Your Velcorians account", color=0xD4AF37)
        balance = max(0, int(account.get("balance") or 0))
        embed.add_field(name="Usable $V3", value=f"{balance:,}" if not account.get("balanceLocked") else "Locked — contact the team")
        embed.add_field(name="Staking streak", value=f"{max(0, int(account.get('streakDays') or 0))} days")
        alpha = account.get("alpha") or {}
        embed.add_field(name="Alpha Score", value=f"Current {int(alpha.get('currentScore') or 0)} · Best {int(alpha.get('bestScore') or 0)}", inline=False)
        embed.add_field(name="Verified Alpha posts", value=str(int(alpha.get("verifiedPosts") or 0)))
        claimed = alpha.get("claimedMilestones") or []
        embed.add_field(name="Claimed cards", value=", ".join(str(x) for x in claimed) if claimed else "None yet")
        embed.add_field(name="Next staking reward", value=f"See [your Staking page]({SITE}/staking) for the live timer.", inline=False)
        embed.set_footer(text="Private, read-only account status")
        await interaction.followup.send(embed=embed, ephemeral=True)

    @commands.Cog.listener()
    async def on_message(self, message: discord.Message):
        if message.author.bot or not message.guild:
            return
        if HELP_CHANNEL_ID:
            allowed = message.channel.id == HELP_CHANNEL_ID
        else:
            guild_id = os.getenv("DISCORD_GUILD_ID") or ""
            allowed = (guild_id.isdigit() and message.guild.id == int(guild_id)
                       and getattr(message.channel, "name", "") == "botting-support")
        if not allowed:
            return
        if not self.bot.user or not self.bot.user.mentioned_in(message):
            return
        now = time.monotonic()
        if now - self._last_mention.get(message.author.id, 0) < 60:
            return
        self._last_mention[message.author.id] = now
        if len(self._last_mention) > 1000:
            self._last_mention = {user: tick for user, tick in self._last_mention.items() if now - tick < 60}
        await message.reply(embed=help_embed(topic_for(message.content)), mention_author=False)


async def setup(bot: commands.Bot):
    await bot.add_cog(StakingHelp(bot))

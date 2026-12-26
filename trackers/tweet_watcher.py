"""Persistent Discord controls for X alerts, including pre-migration posts."""
from __future__ import annotations

import time

import discord
from discord.ui import View, Button


ENGAGE_START_CUSTOM_ID = "tweet_engage_start"
ENGAGE_CLAIM_CUSTOM_ID = "tweet_engage_claim"


class TweetEngageView(View):
    """🚀 start button (tracked) + ✅ claim button (gated on the start).

    "Engage on X" used to be a link-style button. Discord handles those
    entirely client-side — the bot never receives an interaction for one — so
    the claim button had no way to know whether anyone had clicked it, or how
    fast. It's now a REGULAR tracked button: clicking it records a start time
    and hands back the real link in an ephemeral follow-up (link buttons work
    fine inside ephemeral replies, so the "opens directly" experience is
    preserved, just one step later). The claim button then refuses to pay out
    unless a start was recorded AND enough time has passed to have plausibly
    engaged — this closes the loop where "I Engaged" could be clicked with
    zero interaction at all.

    Both buttons carry STATIC custom_ids and resolve their tweet from
    interaction.message.id, which keeps the view restart-safe: registering
    one zero-state instance at boot is enough for Discord to route clicks on
    every previously-posted message.
    """

    def __init__(self, claim_count: int = 0) -> None:
        super().__init__(timeout=None)
        self.start_button = Button(
            style=discord.ButtonStyle.primary,
            label="1️⃣ Engage on X",
            custom_id=ENGAGE_START_CUSTOM_ID,
        )
        self.start_button.callback = self._on_start
        self.add_item(self.start_button)

        label = f"2️⃣ I Engaged ({claim_count})" if claim_count else "2️⃣ I Engaged"
        self.claim_button = Button(
            style=discord.ButtonStyle.success,
            label=label,
            custom_id=ENGAGE_CLAIM_CUSTOM_ID,
        )
        self.claim_button.callback = self._on_claim
        self.add_item(self.claim_button)

    async def _on_start(self, interaction: discord.Interaction) -> None:
        import engagement

        uid, mid = interaction.user.id, interaction.message.id
        row = engagement.get_tweet_for_message(mid)
        if not row:
            print(f"[X/ENGAGE] stale alert | message={mid}")
            await interaction.response.send_message(
                "This alert is no longer active.", ephemeral=True
            )
            return

        tweet_id = str(row.get("tweet_id") or "")
        url = str(row.get("tweet_url") or "")
        started = engagement.record_engage_start(uid, tweet_id)
        if not started:
            # Tell the truth instead of showing the "tap below, you're good"
            # message when the start wasn't actually saved — that mismatch
            # (looks successful, but Claim later says "not_started") is
            # exactly what made this confusing before.
            await interaction.response.send_message(
                "Something went wrong starting this — please tap **1️⃣ Engage on X** again.",
                ephemeral=True,
            )
            return

        unlock_ts = int(time.time() + engagement.MIN_ENGAGE_DELAY_SEC)
        embed = discord.Embed(
            title="🚀 Step 1 complete",
            description=(
                "Tap the button below to open the post — actually **like, reply, "
                "or repost it**, that's what earns the points.\n\n"
                f"Then come back to **this alert** and tap **2️⃣ I Engaged** "
                f"— unlocks <t:{unlock_ts}:R>."
            ),
            color=0xF5A623,
        )
        embed.set_footer(text="VELCOR3 · Engagement is tracked per-post — this button only unlocks this alert")
        link_view = View(timeout=max(180, engagement.MIN_ENGAGE_DELAY_SEC + 60))
        if url:
            link_view.add_item(
                Button(style=discord.ButtonStyle.link, label="Open the post", emoji="🔗", url=url)
            )
        await interaction.response.send_message(embed=embed, view=link_view, ephemeral=True)

    async def _on_claim(self, interaction: discord.Interaction) -> None:
        import engagement

        uid, mid = interaction.user.id, interaction.message.id
        row = engagement.get_tweet_for_message(mid)
        if not row:
            print(f"[X/ENGAGE] stale claim | message={mid}")
            await interaction.response.send_message(
                "This alert is no longer claimable.", ephemeral=True
            )
            return

        tweet_id = str(row.get("tweet_id") or "")
        ok, reason, pts = engagement.claim_tweet_engagement(uid, tweet_id)

        if ok:
            msg = f"✅ **+{pts} points** — thanks for engaging! 🎉"
        elif reason == "not_started":
            # Live evidence from Render logs: users were repeatedly mashing
            # ONLY this claim button, never touching "1️⃣ Engage on X" at all
            # (6 claim attempts, zero engage-start events, same tweet). Rather
            # than dead-ending them on an error every time, auto-start their
            # timer on this very click. The anti-farming property survives —
            # the clock only starts NOW, so an instant re-click still gets
            # "too_fast" — but this self-heals "clicked the wrong button
            # first" instead of requiring them to notice and go back.
            url = str(row.get("tweet_url") or "")
            auto_started = engagement.record_engage_start(uid, tweet_id)
            if auto_started:
                unlock_ts = int(time.time() + engagement.MIN_ENGAGE_DELAY_SEC)
                link_view = View(timeout=max(180, engagement.MIN_ENGAGE_DELAY_SEC + 60))
                if url:
                    link_view.add_item(
                        Button(style=discord.ButtonStyle.link, label="Open the post", emoji="🔗", url=url)
                    )
                await interaction.response.send_message(
                    "⏱️ Timer started! Tap below to open the post and actually engage "
                    f"with it, then tap **2️⃣ I Engaged** again <t:{unlock_ts}:R>.",
                    view=link_view,
                    ephemeral=True,
                )
                return
            msg = (
                "👉 Tap **1️⃣ Engage on X** on **this alert** first, then come back "
                "and tap **2️⃣ I Engaged**.\n"
                "-# Each post is tracked separately — engaging on a different alert doesn't unlock this one."
            )
        elif reason == "too_fast":
            elapsed = engagement.get_engage_start_elapsed(uid, tweet_id) or 0.0
            remaining = max(1, engagement.MIN_ENGAGE_DELAY_SEC - elapsed)
            unlock_ts = int(time.time() + remaining)
            msg = f"⏳ Not yet — you can claim <t:{unlock_ts}:R>. Go make sure you've actually engaged with the post!"
        elif reason == "already_claimed":
            msg = "You already claimed this post."
        elif reason in ("daily_cap", "global_cap"):
            msg = (
                f"Daily limit reached ({engagement.X_ENGAGE_DAILY_CAP}/"
                f"{engagement.X_ENGAGE_DAILY_CAP}). Resets at 00:00 UTC."
            )
        else:
            msg = "Could not record that claim — try again shortly."
        await interaction.response.send_message(msg, ephemeral=True)

        if ok:
            # Refresh the public counter so others see the social proof.
            try:
                count = engagement.get_engage_claim_count(tweet_id)
                self.claim_button.label = f"✅ I Engaged ({count})"
                await interaction.message.edit(view=self)
            except Exception:
                pass

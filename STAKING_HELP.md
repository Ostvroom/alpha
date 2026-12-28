# Velcorians staking help

The existing Discord bot provides two private slash commands:

- `/staking-help` explains staking, Alpha Score, wallet linking, $V3, raffles, auctions and marketplace rules.
- `/staking-me` shows the requesting Discord member's usable balance, staking streak, current and best Alpha Score, verified posts, and claimed cards. It links to the website for the live next reward timer.

The bot also replies when mentioned in the configured support channel. By default, this is the channel named `botting-support` in `DISCORD_GUILD_ID`. Set `STAKING_HELP_CHANNEL_ID` to use a different channel. Other channels do not receive automatic replies. Mention replies are limited to one per member per minute; slash commands are also rate limited.

## Setup

Run this code in the **existing** VELCOR3 bot deployment, using its current `DISCORD_TOKEN`, `DISCORD_GUILD_ID` and `DISCORD_SYNC_SECRET`. The staking website must use the same `DISCORD_SYNC_SECRET`; its read-only `/api/integrations/discord/staking-help` endpoint verifies signed bot requests. Keep the secret in the deployment environment, never in code. No new database migration is needed.

Only members who verified Discord on their website account receive personal data. `/staking-me` uses the Discord interaction's member ID, never a user-supplied wallet or target ID, and sends the result as an ephemeral response. If account lookup fails, the bot gives a generic error and does not expose account data. These commands never award points, claim rewards, place bids or modify wallets.

To check: deploy the website and bot, use `/staking-help`, then use `/staking-me` from a linked and an unlinked Discord account. Mention the bot in `botting-support` and in another channel to confirm replies stay in the support channel.

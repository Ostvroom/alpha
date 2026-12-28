# Velcorians staking help

The existing Discord bot provides three private slash commands:

- `/staking-help` shows a selected topic.
- `/ask-staking` privately answers a question in the member's own words.
- `/staking-me` shows the requesting Discord member's usable balance, staking streak, current and best Alpha Score, verified posts, and claimed cards. It links to the website for the live next reward timer.

The bot also answers questions when mentioned in the configured support channel. By default, this is the channel named `botting-support` in `DISCORD_GUILD_ID`. Set `STAKING_HELP_CHANNEL_ID` to use a different channel. Other channels do not receive automatic replies. Mention replies are limited to one per member per minute; slash commands are also rate limited.

## Setup

Run this code in the **existing** VELCOR3 bot deployment, using its current `DISCORD_TOKEN`, `DISCORD_GUILD_ID` and `DISCORD_SYNC_SECRET`. The staking website must use the same `DISCORD_SYNC_SECRET`; its read-only `/api/integrations/discord/staking-help` endpoint verifies signed bot requests. Keep the secret in the deployment environment, never in code. No new database migration is needed.

For natural-language explanations, set `OPENAI_API_KEY` in the bot's Render environment. `STAKING_HELP_MODEL` is optional and defaults to `gpt-4o-mini`. Questions are sent without wallet addresses, email addresses, Discord IDs or links. The AI receives the sanitized question and public rules in `staking_knowledge.py`; it has no database access or action tools. Responses are short, with two concurrent requests and at most 120 AI calls per hour per process. When the key is missing or the provider is down, exact common answers and topic guidance remain available. Update `staking_knowledge.py` when website rules change.

Only members who verified Discord on their website account receive personal data. `/staking-me` uses the Discord interaction's member ID, never a user-supplied wallet or target ID, and sends the result as an ephemeral response. If account lookup fails, the bot gives a generic error and does not expose account data. These commands never award points, claim rewards, place bids or modify wallets.

To check: deploy the bot, use `/ask-staking` with a question about Alpha boosts, then use `/staking-me` from a linked and an unlinked Discord account. Mention the bot in `botting-support` and in another channel to confirm replies stay in the support channel.

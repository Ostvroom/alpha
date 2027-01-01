# Velcor3 — Discord community and X alerts

Use Python 3.11+ and install with `python -m pip install -r requirements.txt`.
Keep the existing Discord and community settings. Use Render Environment secrets
or a local untracked .env (see .env.example). Run `python main.py` with one
bot instance and persistent DATA_DIR storage. Never put API keys in Git or Discord.

## Discord commands

Select a slash command under VELCOR3 in Discord. Use `/help` to browse commands,
`/ping` for latency, `/points` for lifetime Alpha post rewards and Discord caller score,
`/engagescore` for overall engagement and `/engagelb` for the leaderboard.
Chat messages are still moderated and tracked, but never run commands.

- `/points` reads the same signed staking profile as `/staking-me` using
  `DISCORD_SYNC_SECRET`. The site's verified post count includes historical
  credits. Both historical and new credits pay 50 $V3 each. The command shows
  lifetime post earnings, not spendable balance, milestone awards or bot
  engagement points. Score, rank, votes and weekly activity are server stats.
  A failed lookup never substitutes local points or zero for website rewards.
- `/alpha`: provide a link, description or image in a configured alpha channel.
  New calls need Good Call votes from two different members before the caller
  receives the Ping Bot posting points and, if eligible, the website's 50 $V3
  post reward. Vote points and Vote Score still update when a vote is cast.
  Calls paid before this rule keep their existing rewards.
- `/meme`: provide a contract, optionally a link, description and image. The
  address appears in the alert, not a user message. Bots that ignore bot posts
  may need a member to share the address separately.
- `/addpingrole`: select a role and emoji, optionally add a description.
- `/batchrole`: select a role, then paste user IDs or attach a text file.
- `/claim_roles_panel`, `/verification_panel`, `/crypto_payment_panel`: Manage Server.

For read-only staking support commands and mention replies, see [STAKING_HELP.md](STAKING_HELP.md).

## TwittrAPI setup

1. In https://app.twittrapi.com/ open Monitors, select the free Standard plan,
   and add the public account v3lcor3. Confirm monitoring is active. Select
   reply, repost and quote filters there. The default includes all three.
2. Copy the direct API key (not RapidAPI) to TWITTRAPI_API_KEY in Render.
   Keep TWEET_WATCHER_CHANNEL_ID and TWEET_WATCHER_ROLE_ID. Verify the bot can
   view the channel, send messages, embed links and mention the chosen role.
3. Deploy the new code with the API key. Recovery reads /monitors/events
   every 15 seconds until a signed event arrives, then every minute. After
   24 hours without a signed event it returns to 15 seconds. API errors back
   off to one minute. The first run looks back ten minutes, skipping posts at or
   below the previous watcher's last seen ID. Future pulls resume from the
   saved cursor. The provider retains events for seven days from detection.
4. Register a webhook in Monitors using the **bot service's** HTTPS URL plus
   /hooks/twittrapi (no trailing slash, no redirects, not a Discord webhook).
   Save its signing secret verbatim in TWITTRAPI_WEBHOOK_SECRET and redeploy.
   A signed test should return 204 and log WEBHOOK kind=test, with no ping.
   For a rejection, check the HTTP status and reason in the logs. A signature
   mismatch means the received body did not verify with the configured secret.
   Never share the secret. No matching request log means check delivery history
   and routing before changing credentials.
5. Check `/x_session_health` as a server manager. Verify a new post
   reaches the channel once with both engagement buttons. POSTED includes
   delay_seconds. An empty event feed alone does not prove an active monitor.
   Remove old proxy/cookie secrets only after verification and only if unused.

Original posts, quotes and reposts send one monitored X link plus the configured
role mention and engagement buttons. The bot does not paste tweet text or extra links.
Give it Embed Links, Read Message History and Attach Files. When TwittrAPI supplies
media, the bot checks the Discord preview after about six seconds. Missing images
trigger a same-message gallery upload (up to four photos or video stills), with
an image embed as a fallback. PREVIEW logs the outcome. No second role ping or
change to the engagement message ID. Previously delivered messages are not changed.

Manage subscriptions in the provider dashboard, not the retired watch_x,
unwatch_x, force_check_x or test_watch_x commands. The webhook and recovery
feed share the same source; recovery cannot find a tweet the provider missed.
Health checks still use GET /. No monitor credentials disables only X alerts.

Run offline checks: `python -m unittest discover -s scripts -p test_twittrapi.py`.
Provider protocol: https://www.twittrapi.com/docs/monitoring

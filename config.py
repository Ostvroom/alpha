import os
import re
from dotenv import load_dotenv

# Ensure variables in .env override any system environment variables (to bypass corrupted tokens in memory)
load_dotenv(override=True)

# Extra startup / scan logging (Render-friendly). Set VELCOR3_VERBOSE_LOGS=1 for more detail.
VELCOR3_VERBOSE_LOGS = os.getenv("VELCOR3_VERBOSE_LOGS", "0").strip().lower() in ("1", "true", "yes", "on")

# VelcorFeatures (community / moderation) config
VELCOR_AUTO_ROLE_ID = int(os.getenv("VELCOR_AUTO_ROLE_ID", "0") or 0)
VELCOR_WELCOME_CHANNEL_ID = int(os.getenv("VELCOR_WELCOME_CHANNEL_ID", "0") or 0)
VELCOR_AUTO_REACT_CHANNEL_ID = int(os.getenv("VELCOR_AUTO_REACT_CHANNEL_ID", "0") or 0)
VELCOR_WELCOME_BANNER_PATH = os.getenv("VELCOR_WELCOME_BANNER_PATH", "")
# #about-velcorians — linked in the welcome message so new members can learn more
VELCOR_ABOUT_CHANNEL_ID = int(os.getenv("VELCOR_ABOUT_CHANNEL_ID", "1521819046922817598") or 0)

# Claim-roles panel (`!velcor3 pingroles`, `!velcor3 post_claim_roles`, `/claim_roles_panel`)
def _env_or_default(key: str, default: str) -> str:
    raw = os.getenv(key)
    if raw is None:
        return default
    s = raw.strip()
    return s if s else default


# Existing Official Links embed maintained in place by the community bot.
# Editing the original message preserves its reactions, timestamp, and history.
OFFICIAL_LINKS_CHANNEL_ID = int(
    os.getenv("OFFICIAL_LINKS_CHANNEL_ID", "1054114933526233128") or 0
)
OFFICIAL_LINKS_MESSAGE_ID = int(
    os.getenv("OFFICIAL_LINKS_MESSAGE_ID", "1506316998592827505") or 0
)
OFFICIAL_STAKING_URL = _env_or_default(
    "OFFICIAL_STAKING_URL",
    "https://staking.velcor3.com/",
)


# Custom server emoji for auto-react (success channel). Name is only used for PartialEmoji; ID is what Discord uses.
VELCOR_AUTO_REACT_EMOJI_ID = int(os.getenv("VELCOR_AUTO_REACT_EMOJI_ID", "1497265215451172914") or 0)
VELCOR_AUTO_REACT_EMOJI_NAME = _env_or_default("VELCOR_AUTO_REACT_EMOJI_NAME", "velcor3")
VELCOR_AUTO_REACT_EMOJI_ANIMATED = os.getenv("VELCOR_AUTO_REACT_EMOJI_ANIMATED", "0").strip().lower() in (
    "1",
    "true",
    "yes",
    "on",
)

CLAIM_ROLES_EMBED_TITLE = _env_or_default("CLAIM_ROLES_EMBED_TITLE", "🎭  Claim your roles")
CLAIM_ROLES_EMBED_DESCRIPTION = _env_or_default(
    "CLAIM_ROLES_EMBED_DESCRIPTION",
    "Use the **dropdown below** to pick your roles. You can select more than one.",
)
CLAIM_ROLES_ROLES_FIELD_NAME = _env_or_default("CLAIM_ROLES_ROLES_FIELD_NAME", "Available roles")


def _env_color_hex(key: str, default: int) -> int:
    raw = (os.getenv(key) or "").strip().lower()
    if not raw:
        return default
    if raw.startswith("0x"):
        raw = raw[2:]
    try:
        return int(raw, 16) & 0xFFFFFF
    except ValueError:
        return default


CLAIM_ROLES_EMBED_COLOR = _env_color_hex("CLAIM_ROLES_EMBED_COLOR", 0x7C3AED)


def _env_optional_url(key: str) -> str:
    """
    Optional embed image URL from env. Empty if unset, blank, or placeholder (e.g. '0').
    Must start with http:// or https:// so Discord can load it.
    """
    raw = os.getenv(key)
    if raw is None:
        return ""
    s = raw.strip()
    if not s:
        return ""
    low = s.lower()
    if low in ("0", "false", "none", "null", "off", "no", "-", "n/a", "na", "(none)"):
        return ""
    if not (s.startswith("https://") or s.startswith("http://")):
        return ""
    return s


# Large image (embed "Image" / set_image). Must be https URL Discord can fetch.
CLAIM_ROLES_EMBED_IMAGE_URL = _env_optional_url("CLAIM_ROLES_EMBED_IMAGE_URL")
# Local file path or https URL for panel banner (used when EMBED_IMAGE_URL is unset).
# Empty = attach repo `banner.jpg` / brand banner when posting the panel.
CLAIM_ROLES_BANNER_PATH = (os.getenv("CLAIM_ROLES_BANNER_PATH") or "").strip()
# Direct HTTPS banner URL (recommended on Render): e.g. https://yoursite.com/banner.jpg
CLAIM_ROLES_BANNER_URL = _env_optional_url("CLAIM_ROLES_BANNER_URL")
# Small top-right thumbnail (optional).
CLAIM_ROLES_EMBED_THUMBNAIL_URL = _env_optional_url("CLAIM_ROLES_EMBED_THUMBNAIL_URL")

# Discord Configuration
DISCORD_TOKEN = os.getenv("DISCORD_TOKEN")
DISCORD_GUILD_ID = os.getenv("DISCORD_GUILD_ID")  # Optional: For guild-specific commands

# Multi-tenant alert licenses (see guild_license.py / slash commands alerts + owner_license)
def parse_user_ids(env_var: str):
    val = os.getenv(env_var, "")
    if not val:
        return []
    out = []
    for x in val.split(","):
        s = x.strip()
        if s.isdigit():
            try:
                out.append(int(s))
            except ValueError:
                pass
    return out


BOT_OWNER_IDS = parse_user_ids("BOT_OWNER_IDS")
LICENSE_KEY_PEPPER = (os.getenv("LICENSE_KEY_PEPPER") or "").strip()

def parse_channel_ids(env_var):
    val = os.getenv(env_var, "")
    if not val:
        return []
    # Handle single ID or comma-separated list
    return [int(id.strip()) for id in val.split(",") if id.strip().isdigit()]


def parse_channel_id(env_var: str, default: int = 0) -> int:
    """Single Discord channel snowflake from env (first ID if comma-separated)."""
    val = (os.getenv(env_var) or "").strip()
    if not val:
        return default
    first = val.split(",")[0].strip()
    if not first.isdigit():
        return default
    try:
        return int(first)
    except ValueError:
        return default

# --- CHANNEL CONFIGURATION (Dynamic from .env) ---
DISCORD_CHANNEL_IDS = parse_channel_ids("DISCORD_CHANNEL_ID")
TRENDING_CHANNEL_IDS = parse_channel_ids("TRENDING_CHANNEL_ID")
ESCALATION_CHANNEL_IDS = parse_channel_ids("ESCALATION_CHANNEL_ID")

# Age-Based Discovery Routing (from .env)
# NEW_ACCS_CHANNEL_ID -> ≤30 days
# OLDER_ACCS_CHANNEL_ID -> 31-130 days
NEW_PROJECTS_CHANNEL_IDS = parse_channel_ids("NEW_ACCS_CHANNEL_ID")
ESTABLISHED_PROJECTS_CHANNEL_IDS = parse_channel_ids("OLDER_ACCS_CHANNEL_ID")

# Fallbacks if specific age-based channels aren't set
if not NEW_PROJECTS_CHANNEL_IDS:
    NEW_PROJECTS_CHANNEL_IDS = DISCORD_CHANNEL_IDS
if not ESTABLISHED_PROJECTS_CHANNEL_IDS:
    ESTABLISHED_PROJECTS_CHANNEL_IDS = DISCORD_CHANNEL_IDS

# Dedicated Reporting Channels
TRENDING_REPORT_CHANNELS = TRENDING_CHANNEL_IDS

# Large embed banner on the periodic trending report (default off — wide banners often read as a black bar on dark Discord).
# Set TRENDING_REPORT_SHOW_BANNER=1 when you ship a proper banner asset.
TRENDING_REPORT_SHOW_BANNER = os.getenv("TRENDING_REPORT_SHOW_BANNER", "0").strip().lower() in (
    "1",
    "true",
    "yes",
    "on",
)

# Sniper Filter Channel (Usually established projects or a dedicated feed)
SNIPER_CHANNEL_ID = parse_channel_ids("OLDER_ACCS_CHANNEL_ID")[0] if parse_channel_ids("OLDER_ACCS_CHANNEL_ID") else (DISCORD_CHANNEL_IDS[0] if DISCORD_CHANNEL_IDS else 0)
SNIPER_MAX_AGE_DAYS = 130
# !hvastats: minimum scans before a zero-find hunter counts as "dead weight"
# (safe to cut). Below this a hunter is just "not yet evaluated".
HVA_PRUNE_MIN_SCANS = int(os.getenv("HVA_PRUNE_MIN_SCANS", "5") or 5)
SNIPER_MAX_TWEETS = 4

# If bio is shorter than this (characters), Discord discovery + escalation require obvious
# Web3/project terms in the account name, handle, bio, or recent tweets (not smart-follows alone).
# Set to 0 to disable this gate.
STRICT_WEB3_SIGNAL_MIN_BIO_LEN = 24

# Consolidated list used by bot main loops
MAIN_CHANNELS = list(set(DISCORD_CHANNEL_IDS + TRENDING_CHANNEL_IDS + ESCALATION_CHANNEL_IDS + NEW_PROJECTS_CHANNEL_IDS + ESTABLISHED_PROJECTS_CHANNEL_IDS))

# For backward compatibility
DISCORD_CHANNEL_ID = DISCORD_CHANNEL_IDS[0] if DISCORD_CHANNEL_IDS else 0

# New-Accs-Signal Settings
NEW_ACCS_MAX_AGE_DAYS = 7  # Ultra-fresh accounts only

# Project Classification Keywords
PROJECT_CATEGORIES = {
    "🐸 Meme": ["meme", "pepe", "doge", "shiba", "wojak", "frog", "pump", "moon", "ape", "cat", "dog", "inu", "elon", "based"],
    "💰 DeFi": ["defi", "yield", "swap", "liquidity", "lending", "dao", "vault", "staking", "farm", "apy", "tvl", "dex", "amm"],
    "🖼️ NFT": ["nft", "pfp", "collection", "mint", "art", "jpeg", "ordinals", "rune", "inscription", "generative"],
    "🎮 Gaming": ["game", "play", "metaverse", "p2e", "guild", "esport", "virtual", "world"],
    "⛓️ Infra": ["chain", "layer", "protocol", "bridge", "rollup", "zk", "node", "validator", "rpc", "sdk", "api"],
    "🤖 AI": ["ai", "agent", "neural", "gpu", "inference", "learning", "compute"]
}

# Bio Keyword Weights (Boost score for high-quality founders/VCs)
BIO_WEIGHTS = {
    "Founder": 15,
    "CEO": 10,
    "VC": 15,
    "Partner": 10,
    "Seed": 10,
    "Stealth": 15,
    "Built by": 15,
    "Ex-": 5,
    "Investor": 10
}

# Twitter API Configuration
TWITTER_API_KEY = os.getenv("TWITTER_API_KEY")
TWITTER_API_SECRET = os.getenv("TWITTER_API_SECRET")
TWITTER_BEARER_TOKEN = os.getenv("TWITTER_BEARER_TOKEN")
TWITTER_ACCESS_TOKEN = os.getenv("TWITTER_ACCESS_TOKEN")
TWITTER_ACCESS_SECRET = os.getenv("TWITTER_ACCESS_SECRET")

# Twitter Account Credentials (for Scraping)
TWITTER_USERNAME = os.getenv("TWITTER_USERNAME")
TWITTER_EMAIL = os.getenv("TWITTER_EMAIL")
TWITTER_PASSWORD = os.getenv("TWITTER_PASSWORD")

# Monitoring Settings — HVA "brain scan" loop (Twikit + cookies.json).
# Override on Render for testing, e.g. BRAIN_SCAN_INTERVAL_SECONDS=900 (15m). Clamped 300–86400.
try:
    _brain_scan_sec = int((os.getenv("BRAIN_SCAN_INTERVAL_SECONDS") or "14400").strip() or "14400")
except ValueError:
    _brain_scan_sec = 14400
CHECK_INTERVAL_SECONDS = max(300, min(86400, _brain_scan_sec))

# Brain-scan SCHEDULE MODE.
#   Default  -> run every 6 hours at 00:00, 06:00, 12:00, and 18:00 UTC.
#              Times are UTC because Render runs in UTC.
#   Interval → set BRAIN_SCAN_INTERVAL_SECONDS in the env to fall back to the
#              old fixed-interval loop (useful for quick testing).
# BRAIN_SCAN_DAILY_HOUR accepts a single UTC hour (0–23) or a comma list for
# multiple runs per day, e.g. "0,6,12,18" (every six hours).
BRAIN_SCAN_USE_DAILY = (os.getenv("BRAIN_SCAN_INTERVAL_SECONDS") is None)
def _parse_daily_hours():
    raw = (os.getenv("BRAIN_SCAN_DAILY_HOUR") or "0,6,12,18").strip()
    out = []
    for part in raw.split(","):
        part = part.strip()
        if part.isdigit() and 0 <= int(part) <= 23 and int(part) not in out:
            out.append(int(part))
    return out or [0, 6, 12, 18]
BRAIN_SCAN_DAILY_HOURS = _parse_daily_hours()

MAX_ACCOUNT_AGE_DAYS = 30      # Consider "newly created" if < 30 days old

# Off-Peak Scanning (Unified to 2 hours as requested)
OFF_PEAK_HOURS = (1, 7)        # 1 AM - 7 AM local time
OFF_PEAK_INTERVAL = 14400      # 4 hours
PEAK_INTERVAL = 14400           # 4 hours

# Daily X Trending Report
ENABLE_X_POST_DAILY = False
X_POST_TIME_UTC = "18:00"      # 6 PM UTC

# Daily X recap (twikit primary session): Solana top movers + Velcor3 finds (24h)
ENABLE_X_DAILY_RECAP = os.getenv("ENABLE_X_DAILY_RECAP", "0").strip().lower() in ("1", "true", "yes")
X_DAILY_RECAP_TIME_UTC = os.getenv("X_DAILY_RECAP_TIME_UTC", "12:00").strip() or "12:00"

def _env_flag(name: str, default: str = "1") -> bool:
    return os.getenv(name, default).strip().lower() not in ("0", "false", "no", "off")

# This deployment is intentionally the lightweight community + TweetWatcher
# bot. The retired scanners remain behind explicit opt-in flags so their code
# and historical data can be moved to a separate alerts service later without
# any chance of starting here by accident.
ENABLE_BRAIN_SCAN_FEATURE = _env_flag("ENABLE_BRAIN_SCAN_FEATURE", "0")
ENABLE_WALLET_TRACKER_FEATURE = _env_flag("ENABLE_WALLET_TRACKER_FEATURE", "0")
ENABLE_LIVE_MINTS_FEATURE = _env_flag("ENABLE_LIVE_MINTS_FEATURE", "0")
ENABLE_AUXILIARY_ALERT_FEEDS = _env_flag("ENABLE_AUXILIARY_ALERT_FEEDS", "0")

X_DAILY_RECAP_POST_TOKENS = _env_flag("X_DAILY_RECAP_POST_TOKENS", "1")
X_DAILY_RECAP_POST_FINDS = _env_flag("X_DAILY_RECAP_POST_FINDS", "1")
try:
    X_DAILY_RECAP_TOP_N = max(1, min(5, int(os.getenv("X_DAILY_RECAP_TOP_N", "3") or "3")))
except ValueError:
    X_DAILY_RECAP_TOP_N = 3

# Parallel Processing
MAX_CONCURRENT_REQUESTS = 3    # Max concurrent API requests

# HVA Tiers for Credibility
TIER_1_HVAs = [
    "a16z", "paradigm", "balajis", "vitalikbuterin", "naval",
    "frankdegods", "punk9059", "pranksy", "garyvee", "farokh", "punk6529"
]

# HVA Quality Weighting (for Signal Score calculation)
HVA_TIER_WEIGHTS = {
    "tier1": 3,  # VCs, big founders (a16z, paradigm, etc.)
    "tier2": 2,  # Verified Velcor3 hunters
    "tier3": 1   # Regular hunters
}

# Velocity Alert Settings
VELOCITY_THRESHOLD = 3      # Number of HVAs within window to trigger
VELOCITY_WINDOW_HOURS = 24  # Time window for velocity detection

# Signal Strength Tiers (for Escalation embeds)
SIGNAL_TIERS = {
    1: ("🟢 Initial Signal", 0x00FF00),   # Green
    2: ("🟡 Medium Signal", 0xFFFF00),    # Yellow
    3: ("🟡 Medium Signal", 0xFFFF00),    # Yellow
    4: ("🔴 Strong Signal", 0xFF0000),    # Red
}

LOW_CREDIBILITY_HVAs = [
]

# List of High Value Accounts to monitor (Twitter User IDs or Handles)
HVA_LIST = [
    "0itsali0", "0xHarassment", "0xRohitz", "0xRyderr", "0xvietnguyen",
    "AbrarTheCrypto_", "AvalancheXBT", "Cady_btc", "CryptoUsopp", "Degensultan",
    "DinamuWeb3", "Guga_2787", "I_am_patrimonio", "IbraTheDabra", "MannersST",
    "Mohitt_NFT", "RiceRiddler", "SOLBigBrain", "TheDream", "Trappwurld",
    "WhyCaptainY", "alphaeye_", "alphafries", "ashrobin", "bearzverse",
    "bribe", "bricexeth", "brommmyy", "garyvee", "huseyin1tekin",
    "hustlepedia", "iammattiex", "mango_", "mooneyy", "naval",
    "nayverfayver", "noothe43", "notab2d", "nunooeu", "roulacase1",
    "ruledout_", "ruthybuilds", "superteam", "what3verman", "yakuzadaddy"

    # Added HVAs
    , "Amordeev", "xmartsol", "tenacious_ar", "seeyaarar", "0xJeeya",
    "Labosssxxf", "living_stone696", "XBukkyExplorer", "ChessDaoo", "stake_mm",
    "StormFrens", "sigmadaoo", "weingfo", "jayjaynft4", "GuarEmperor",
    "Jampzey", "CrypSaf", "SOLPlayboy", "Potterplays1", "thejasich",
    "ImGroot66", "0xmmu", "zacxbt", "AzFlin", "frans6cur",
    "CloutedMind", "zjbrenner", "CryptoGorilla", "AvgJoesCrypto", "momochenming",
    "ssheyii", "erichsu_eth", "ItsWolfsRain", "Totinhiiio", "Chidiebere69",
    "aditya_web3_", "kikiviell",
    "Xeetbtcvox", "jussy_world", "Carl_m101", "kelvinoyibo2", "BR4ted",
    "0xZoom4X", "0xquinneth", "FabianoSolana",
    "supraEVM", "0xvaidhik", "solana_sailor", "Farmercist", "KratusFTL",
    "KAGEAF_", "Zz7_NFT", "0xsagarr", "StarPlatinum_", "ClyxAlex"
]

# Handles removed from HVA_LIST but still present in SQLite `hva_stats` are otherwise
# scanned forever. Entries here are deleted from `hva_stats` on startup and excluded from scans.
HVA_BLOCKLIST = [
    "ferreweb3",
]

# Twitter Client Settings
TWITTER_PROXY = os.getenv("TWITTER_PROXY") # Single proxy fallback
# Preferred deployment option: a newline/comma-separated secret containing
# host:port:user:password entries or complete proxy URLs. When set, it replaces
# proxies.txt entirely so stale provider endpoints cannot remain in the pool.
TWITTER_PROXIES = (os.getenv("TWITTER_PROXIES") or "").strip()

# OpenAI / xAI (Grok) Configuration
OPENAI_API_KEY = os.getenv("OPENAI_API_KEY")
XAI_API_KEY = os.getenv("XAI_API_KEY")
AI_MODEL = os.getenv("AI_MODEL", "gpt-4o-mini") # Default to gpt-4o-mini

# --- Wallet Tracker Configuration ---
SOLSCAN_API_KEY = os.getenv("SOLSCAN_API_KEY")
SOLANA_RPC_URL = os.getenv("SOLANA_RPC_URL")
ETHEREUM_RPC_URL = os.getenv("ETHEREUM_RPC_URL")
# Alchemy NFT API key (used only for wallet NFT tracking enrichment)
ALCHEMY_NFT_API_KEY = os.getenv("ALCHEMY_NFT_API_KEY")
# Etherscan v2 requires a valid key for account/token tx endpoints (no silent free tier).
ETHSCAN_API_KEY = (os.getenv("ETHSCAN_API_KEY") or os.getenv("ETHERSCAN_API_KEY") or "").strip()
MORALIS_API_KEY = os.getenv("MORALIS_API_KEY")
RESERVOIR_API_KEY = os.getenv("RESERVOIR_API_KEY")
HELIUS_API_KEY = os.getenv("HELIUS_API_KEY")

DISCORD_TOKEN_CHANNEL_ID = parse_channel_id("DISCORD_TOKEN_CHANNEL_ID")
DISCORD_NFT_CHANNEL_ID = parse_channel_id("DISCORD_NFT_CHANNEL_ID", default=1486393083179569152)
# Solana NFT wallet + live mint trackers removed — leave unset (0)
DISCORD_SOL_NFT_CHANNEL_ID = parse_channel_id("DISCORD_SOL_NFT_CHANNEL_ID", default=0)
# ETH live + hot mints (nftscan-style WebSocket feed) — Velcor3 server channels
LIVE_MINT_CHANNEL_ID = parse_channel_id(
    "LIVE_MINT_CHANNEL_ID", default=1505177985026756628
)
HOT_MINT_CHANNEL_ID = parse_channel_id(
    "HOT_MINT_CHANNEL_ID", default=1505178039460560997
)
ENABLE_NFTSCAN_LIVE_MINTS = _env_flag("ENABLE_NFTSCAN_LIVE_MINTS", "1")
# Highlight tracked-wallet mints/buys on live + hot mint embeds (merged with wallet tracker)
ENABLE_MINT_SMART_WALLET_INTEL = _env_flag("ENABLE_MINT_SMART_WALLET_INTEL", "1")
# X/HVA-enriched mint alerts (separate channel; read-only DB, no extra Twikit load)
ENABLE_MINT_X_ALPHA = _env_flag("ENABLE_MINT_X_ALPHA", "1")
# Smart-wallet buy alerts + X-alpha enrichment (same channel by default)
_MINT_SMART_ALERT_CHANNEL_DEFAULT = 1505238395843252375
MINT_X_ALPHA_CHANNEL_ID = parse_channel_id(
    "MINT_X_ALPHA_CHANNEL_ID", default=_MINT_SMART_ALERT_CHANNEL_DEFAULT
)
SMART_WALLET_BUY_CHANNEL_ID = parse_channel_id(
    "SMART_WALLET_BUY_CHANNEL_ID", default=_MINT_SMART_ALERT_CHANNEL_DEFAULT
)
# Legacy getLogs poller (trackers/eth_live_mints.py) — off when nftscan feed is on
ENABLE_ETH_LIVE_MINTS_POLLER = _env_flag("ENABLE_ETH_LIVE_MINTS_POLLER", "0")
SUPPRESS_UNNAMED = _env_flag("SUPPRESS_UNNAMED", "0")
# ETH active/trending mints + /active_mints — aliases hot/live when unset
DISCORD_MINTS_CHANNEL_ID = parse_channel_id(
    "DISCORD_MINTS_CHANNEL_ID", default=HOT_MINT_CHANNEL_ID or 1505178039460560997
)
DISCORD_NEW_MINTS_CHANNEL_ID = parse_channel_id(
    "DISCORD_NEW_MINTS_CHANNEL_ID", default=LIVE_MINT_CHANNEL_ID or 1505177985026756628
)
ENABLE_ETH_ERC20 = os.getenv("ENABLE_ETH_ERC20", "0") == "1"
ENABLE_ETH_NFT = os.getenv("ENABLE_ETH_NFT", "1") == "1"

# Premium wallet-tracker embed (trackers/wallet_tracker_embed.py)
WALLET_TRACKER_LUXURY_MODE = _env_flag("WALLET_TRACKER_LUXURY_MODE", "1")
WALLET_TRACKER_SHOW_FLOOR = _env_flag("WALLET_TRACKER_SHOW_FLOOR", "1")
WALLET_TRACKER_SHOW_RARITY = _env_flag("WALLET_TRACKER_SHOW_RARITY", "0")
WALLET_TRACKER_SHOW_WALLET_CLASS = _env_flag("WALLET_TRACKER_SHOW_WALLET_CLASS", "1")

# Tweet Watcher — monitor specific X accounts and auto-post new tweets to Discord
TWEET_WATCHER_CHANNEL_ID = int(os.getenv("TWEET_WATCHER_CHANNEL_ID", "0") or 0)
TWEET_WATCHER_ROLE_ID = int(os.getenv("TWEET_WATCHER_ROLE_ID", "0") or 0)
# This deployment's watcher cadence is intentionally fixed at five minutes.
# Render still has a legacy TWEET_WATCHER_INTERVAL_MIN=15 value; leaving this
# env-driven would silently keep production at 15 minutes after code deploys.
TWEET_WATCHER_INTERVAL_MIN = 5
TWEET_WATCHER_ENABLED = _env_flag("TWEET_WATCHER_ENABLED", "1")
TWEET_WATCHER_VERBOSE = _env_flag("TWEET_WATCHER_VERBOSE", "0")
try:
    TWEET_WATCHER_HANDLE_TIMEOUT_SEC = max(
        5.0,
        min(90.0, float(os.getenv("TWEET_WATCHER_HANDLE_TIMEOUT_SEC", "45") or "45")),
    )
except ValueError:
    TWEET_WATCHER_HANDLE_TIMEOUT_SEC = 45.0
WALLET_TRACKER_SHOW_WALLET_SCORE = _env_flag("WALLET_TRACKER_SHOW_WALLET_SCORE", "1")
WALLET_TRACKER_SHOW_ALPHA_SIGNAL = _env_flag("WALLET_TRACKER_SHOW_ALPHA_SIGNAL", "1")
try:
    WALLET_TRACKER_HIGH_VALUE_USD = float(os.getenv("WALLET_TRACKER_HIGH_VALUE_USD", "500") or "500")
except ValueError:
    WALLET_TRACKER_HIGH_VALUE_USD = 500.0
# Collection thumbnails: wsrv.nl square crop (free). Set 0 to use raw image URLs.
WALLET_TRACKER_IMAGE_PROXY = _env_flag("WALLET_TRACKER_IMAGE_PROXY", "1")

# --- Verification & crypto payment panels (/verification_panel, /crypto_payment_panel) ---
def _env_int(name: str, default: int = 0) -> int:
    v = os.getenv(name, "").strip()
    if not v:
        return default
    try:
        return int(v)
    except ValueError:
        return default


# Live escalation alerts can use a wider/different age gate than initial sniper
# discovery alerts. Defaults to the current 130d behavior.
ESCALATION_MAX_AGE_DAYS = max(1, min(10000, _env_int("ESCALATION_MAX_AGE_DAYS", SNIPER_MAX_AGE_DAYS)))


LIVE_MINT_INTERVAL = max(15, _env_int("LIVE_MINT_INTERVAL", 15))
HOT_MINT_THRESHOLD = max(2, _env_int("HOT_MINT_THRESHOLD", 10))
HOT_MINT_WINDOW = max(60, _env_int("HOT_MINT_WINDOW", 300))
HOT_MINT_COOLDOWN = max(60, _env_int("HOT_MINT_COOLDOWN", 600))
# How long collection shows smart-wallet mint/buy engagement on live + hot embeds (seconds)
MINT_SMART_ENGAGEMENT_WINDOW_SEC = max(
    60, _env_int("MINT_SMART_ENGAGEMENT_WINDOW_SEC", 1800)
)
MINT_X_ALPHA_MIN_SCORE = max(0, min(100, _env_int("MINT_X_ALPHA_MIN_SCORE", 20)))
MINT_X_ALPHA_COOLDOWN_SEC = max(60, _env_int("MINT_X_ALPHA_COOLDOWN_SEC", 600))


def _env_float(name: str, default: float) -> float:
    try:
        return float((os.getenv(name) or str(default)).strip())
    except ValueError:
        return default


# HVA brain-scan batching — lower / slower = gentler on X + residential proxies (optional .env)
BATCH_SIZE = max(1, min(25, _env_int("HVA_BATCH_SIZE", 5)))
BATCH_BREAK_SECONDS = max(30, min(900, _env_int("HVA_BATCH_BREAK_SECONDS", 240)))
# Optional time to wait for a pool-wide CF cooldown. Default 0: release the
# background job immediately instead of making BrainScan look hung for minutes.
BRAIN_SCAN_MAX_COOLDOWN_WAIT_SEC = max(0.0, min(7200.0, _env_float("BRAIN_SCAN_MAX_COOLDOWN_WAIT_SEC", 0.0)))
BRAIN_SCAN_STARTUP_CATCHUP = _env_flag("BRAIN_SCAN_STARTUP_CATCHUP", "1")
BRAIN_SCAN_STARTUP_CATCHUP_DELAY_SEC = max(0.0, min(1800.0, _env_float("BRAIN_SCAN_STARTUP_CATCHUP_DELAY_SEC", 180.0)))
BRAIN_SCAN_STARTUP_CATCHUP_SKIP_IF_NEXT_WITHIN_SEC = max(0.0, min(3600.0, _env_float("BRAIN_SCAN_STARTUP_CATCHUP_SKIP_IF_NEXT_WITHIN_SEC", 900.0)))
# If a BrainScan was already attempted (even if interrupted by a redeploy) more
# recently than this many seconds ago, skip the startup catch-up run entirely.
# Prevents a burst of redeploys during active development from repeatedly
# restarting the scan from batch 1 and wasting proxy/scan budget.
BRAIN_SCAN_STARTUP_CATCHUP_MIN_GAP_SEC = max(0.0, min(7200.0, _env_float("BRAIN_SCAN_STARTUP_CATCHUP_MIN_GAP_SEC", 1800.0)))

# Twikit (cookie / web-style X traffic) — reduce 429 bursts and “all sessions blocked” cooldowns
# Minimum pause before each Twikit call in the hot paths below (seconds).
TWIKIT_REQUEST_GAP_SEC = max(0.0, min(20.0, _env_float("TWIKIT_REQUEST_GAP_SEC", 9.0)))
# Extra random jitter added to each call gap (seconds).
TWIKIT_REQUEST_GAP_JITTER_SEC = max(0.0, min(10.0, _env_float("TWIKIT_REQUEST_GAP_JITTER_SEC", 0.75)))
# Multiplier applied to request gap to lower burst pressure.
TWIKIT_BURST_REDUCTION_FACTOR = max(1.0, min(5.0, _env_float("TWIKIT_BURST_REDUCTION_FACTOR", 1.30)))
# On HTTP 429, rotate to another cookie session this many times before hard-blocking the current session.
TWIKIT_429_SOFT_PER_SESSION = max(1, min(30, _env_int("TWIKIT_429_SOFT_PER_SESSION", 8)))
# On Cloudflare 403, treat as soft block for this many strikes before hard-blocking the session.
TWIKIT_403_SOFT_PER_SESSION = max(1, min(10, _env_int("TWIKIT_403_SOFT_PER_SESSION", 6)))
# How many proxy rotations are allowed for one session before hard-blocking it.
TWIKIT_PROXY_ROTATIONS_PER_SESSION = max(1, min(50, _env_int("TWIKIT_PROXY_ROTATIONS_PER_SESSION", 8)))
# Exponential backoff settings for Twikit session retries (seconds).
TWIKIT_BACKOFF_BASE_SEC = max(1.0, min(120.0, _env_float("TWIKIT_BACKOFF_BASE_SEC", 12.0)))
TWIKIT_BACKOFF_MAX_SEC = max(10.0, min(1800.0, _env_float("TWIKIT_BACKOFF_MAX_SEC", 300.0)))
# If Cloudflare 403 repeats quickly, pause all Twikit calls for a short cooldown window.
TWIKIT_CF_STREAK_FOR_GLOBAL_COOLDOWN = max(1, min(20, _env_int("TWIKIT_CF_STREAK_FOR_GLOBAL_COOLDOWN", 3)))
TWIKIT_CF_STREAK_WINDOW_SEC = max(10.0, min(1800.0, _env_float("TWIKIT_CF_STREAK_WINDOW_SEC", 60.0)))
TWIKIT_CF_GLOBAL_COOLDOWN_SEC = max(15.0, min(3600.0, _env_float("TWIKIT_CF_GLOBAL_COOLDOWN_SEC", 120.0)))
# Extra random rest added AFTER the global CF cooldown ends, before the first new request.
# Prevents the bot from bursting again immediately and re-triggering the streak.
TWIKIT_CF_POST_COOLDOWN_JITTER_SEC = max(0.0, min(600.0, _env_float("TWIKIT_CF_POST_COOLDOWN_JITTER_SEC", 120.0)))
# Keep CF-burned cookie sessions out of rotation for a while (seconds).
TWIKIT_CF_SESSION_QUARANTINE_SEC = max(60.0, min(86400.0, _env_float("TWIKIT_CF_SESSION_QUARANTINE_SEC", 1800.0)))
# When every session is hard-blocked, pause the whole Twikit pool (minutes) before retrying.
TWIKIT_ALL_SESSIONS_COOLDOWN_MIN = max(5, min(180, _env_int("TWIKIT_ALL_SESSIONS_COOLDOWN_MIN", 45)))
# If legacy/in-memory state marks the whole pool blocked without a cooldown
# timestamp, recover instead of skipping BrainScan/XSearch forever.
TWIKIT_RECOVER_STUCK_RATE_LIMIT = _env_flag("TWIKIT_RECOVER_STUCK_RATE_LIMIT", "1")
# Health scoring routes traffic away from sessions that recently timed out / 403 / 429.
TWITTER_SESSION_HEALTH_SCORING = _env_flag("TWITTER_SESSION_HEALTH_SCORING", "1")
TWITTER_SESSION_HEALTH_FAILURE_PENALTY = max(1, min(50, _env_int("TWITTER_SESSION_HEALTH_FAILURE_PENALTY", 8)))
TWITTER_SESSION_HEALTH_SUCCESS_REWARD = max(1, min(20, _env_int("TWITTER_SESSION_HEALTH_SUCCESS_REWARD", 2)))
TWITTER_SESSION_HEALTH_MIN_SCORE = max(-100, min(0, _env_int("TWITTER_SESSION_HEALTH_MIN_SCORE", -40)))
TWITTER_DEGRADED_MODE = _env_flag("TWITTER_DEGRADED_MODE", "1")
TWITTER_DEGRADED_FAILURE_WINDOW_SEC = max(60.0, min(1800.0, _env_float("TWITTER_DEGRADED_FAILURE_WINDOW_SEC", 300.0)))
TWITTER_DEGRADED_FAILURE_THRESHOLD = max(2, min(100, _env_int("TWITTER_DEGRADED_FAILURE_THRESHOLD", 5)))
TWITTER_DEGRADED_COOLDOWN_SEC = max(60.0, min(3600.0, _env_float("TWITTER_DEGRADED_COOLDOWN_SEC", 900.0)))
# AI quota handling (prevents noisy repeated OpenAI insufficient_quota errors)
AI_QUOTA_COOLDOWN_MIN = max(5, min(180, _env_int("AI_QUOTA_COOLDOWN_MIN", 15)))
AI_QUOTA_LOG_WINDOW_SEC = max(30, min(3600, _env_int("AI_QUOTA_LOG_WINDOW_SEC", 300)))
# Log visibility controls (keep output focused on discovery/alerts).
LOG_TWITTER_SESSION_ROTATION = _env_flag("LOG_TWITTER_SESSION_ROTATION", "0")
LOG_TWITTER_SESSION_HEALTH = _env_flag("LOG_TWITTER_SESSION_HEALTH", "0")
LOG_TWITTER_TIMELINE_FETCH = _env_flag("LOG_TWITTER_TIMELINE_FETCH", "0")
# Proxy/backoff chatter (522, rotated proxy, WAIT 429, soft CF403) — off by default for cleaner logs.
LOG_TWITTER_PROXY_BACKOFF = _env_flag("LOG_TWITTER_PROXY_BACKOFF", "0")
# Prevent the HVA brain scan, keyword search, and TweetWatcher from competing for
# the same Twikit/Scweet session pool. This trades occasional skipped ticks for
# fewer timeout cascades and fewer burned cookie/proxy sessions.
TWITTER_BACKGROUND_EXCLUSIVE_MODE = _env_flag("TWITTER_BACKGROUND_EXCLUSIVE_MODE", "1")

# ── Separate X session pools: TweetWatcher gets its own cookies/proxies so it can
# never stall the Brain scan (and vice-versa). Comma-separated cookie filenames. ──
TWEET_WATCHER_SEPARATE_POOL = _env_flag("TWEET_WATCHER_SEPARATE_POOL", "1")
# A reserved watcher pool keeps alerts responsive, but two bad reserved sessions
# must not make the watcher blind while the larger BrainScan pool is healthy.
TWEET_WATCHER_FALLBACK_TO_BRAIN_POOL = _env_flag("TWEET_WATCHER_FALLBACK_TO_BRAIN_POOL", "1")
# Filename-agnostic: reserve the LAST N loaded sessions for the watcher; the Brain
# keeps the rest. Auto-disabled if there aren't enough sessions to split.
TWEET_WATCHER_SESSION_COUNT = max(1, _env_int("TWEET_WATCHER_SESSION_COUNT", 2))
# Proxy ranges: Brain takes [0:split], Watcher takes [split:]. With 10 proxies, split=8.
TWEET_WATCHER_PROXY_SPLIT = max(1, _env_int("TWEET_WATCHER_PROXY_SPLIT", 8))
# TweetWatcher is real-time user-facing traffic, so start it quickly after deploy.
TWEET_WATCHER_STARTUP_DELAY_SEC = max(0.0, min(900.0, _env_float("TWEET_WATCHER_STARTUP_DELAY_SEC", 5.0)))

# IPRoyal residential traffic monitor. The API token comes from IPRoyal
# Dashboard -> Settings -> API. Never reuse the proxy password as this token.
IPROYAL_API_TOKEN = (os.getenv("IPROYAL_API_TOKEN") or "").strip()
IPROYAL_ALERT_USER_IDS = parse_user_ids("IPROYAL_ALERT_USER_IDS") or BOT_OWNER_IDS
IPROYAL_BALANCE_CHECK_HOURS = max(0.25, min(24.0, _env_float("IPROYAL_BALANCE_CHECK_HOURS", 6.0)))
IPROYAL_WARNING_GB = max(0.0, _env_float("IPROYAL_WARNING_GB", 2.0))
IPROYAL_CRITICAL_GB = max(0.0, min(IPROYAL_WARNING_GB, _env_float("IPROYAL_CRITICAL_GB", 0.5)))

X_PROJECT_SEARCH_STARTUP_DELAY_SEC = max(0.0, min(1800.0, _env_float("X_PROJECT_SEARCH_STARTUP_DELAY_SEC", 360.0)))
BRAIN_SCAN_YIELD_TO_TWEET_WATCHER = _env_flag("BRAIN_SCAN_YIELD_TO_TWEET_WATCHER", "1")
BRAIN_SCAN_TWEET_WATCHER_YIELD_SEC = max(
    5.0,
    min(180.0, _env_float("BRAIN_SCAN_TWEET_WATCHER_YIELD_SEC", 75.0)),
)
# Master switch for chatty routine heartbeats (mint polling, live-mint feed,
# wallet "scan complete", per-session login lines). OFF by default so the logs
# show only meaningful events (brain scan, discoveries, blocks, errors).
# Set LOG_HEARTBEATS=1 to bring the verbose per-tick lines back for debugging.
LOG_HEARTBEATS = _env_flag("LOG_HEARTBEATS", "0")
# Wallet tracker: periodic "scan complete" and ETH/USD refresh (very chatty on Render).
# Default now follows the master heartbeat switch (quiet unless explicitly enabled).
LOG_ETH_WALLET_HEARTBEAT = _env_flag("LOG_ETH_WALLET_HEARTBEAT", "1" if LOG_HEARTBEATS else "0")
LOG_ETH_USD_REFRESH = _env_flag("LOG_ETH_USD_REFRESH", "0")
# Per-tx [PRICE] lines next to NFT alerts (set 0 to hide).
LOG_ETH_TX_PRICE_LINES = _env_flag("LOG_ETH_TX_PRICE_LINES", "1")
# Live mints poller: RPC switch + rate-limit backoff lines (alerts still print).
LOG_ETH_LIVE_MINTS_RPC_NOISE = _env_flag("LOG_ETH_LIVE_MINTS_RPC_NOISE", "0")

# X project-first discovery (keyword search → new accounts → discovery pipeline)
ENABLE_X_PROJECT_SEARCH = _env_flag("ENABLE_X_PROJECT_SEARCH", "1")  # default ON
X_PROJECT_SEARCH_POLL_MINUTES = max(10, min(120, _env_int("X_PROJECT_SEARCH_POLL_MINUTES", 25)))
X_PROJECT_SEARCH_KEYWORDS_LIMIT = max(5, min(200, _env_int("X_PROJECT_SEARCH_KEYWORDS_LIMIT", 12)))
# Safety caps per cycle (prevents spam + rate-limit issues)
X_PROJECT_SEARCH_MAX_TWEETS_PER_KEYWORD = max(3, min(30, _env_int("X_PROJECT_SEARCH_MAX_TWEETS_PER_KEYWORD", 8)))
X_PROJECT_SEARCH_MAX_CANDIDATES_PER_CYCLE = max(5, min(80, _env_int("X_PROJECT_SEARCH_MAX_CANDIDATES_PER_CYCLE", 12)))
X_PROJECT_SEARCH_KEYWORD_TIMEOUT_SEC = max(10.0, min(90.0, _env_float("X_PROJECT_SEARCH_KEYWORD_TIMEOUT_SEC", 20.0)))
X_PROJECT_SEARCH_KEYWORD_RETRIES = max(0, min(4, _env_int("X_PROJECT_SEARCH_KEYWORD_RETRIES", 0)))
# Hard wall-clock budget for one keyword-search cycle. Keeps XSearch from
# overlapping the next cycle or starving HVA/TweetWatcher traffic when X is slow.
X_PROJECT_SEARCH_CYCLE_BUDGET_SEC = max(60.0, min(1800.0, _env_float("X_PROJECT_SEARCH_CYCLE_BUDGET_SEC", 90.0)))
# Internal client cap for Scweet/Twikit search calls. This is intentionally lower
# than the task-level keyword timeout so fallback/cleanup still has room to run.
X_PROJECT_SEARCH_CLIENT_TIMEOUT_SEC = max(5.0, min(60.0, _env_float("X_PROJECT_SEARCH_CLIENT_TIMEOUT_SEC", 12.0)))
X_PROJECT_SEARCH_CLIENT_RETRIES = max(0, min(3, _env_int("X_PROJECT_SEARCH_CLIENT_RETRIES", 0)))
# If several keyword searches time out in a row, stop the cycle early instead of
# spending the whole budget on a degraded proxy/session.
X_PROJECT_SEARCH_MAX_CONSECUTIVE_KEYWORD_TIMEOUTS = max(1, min(20, _env_int("X_PROJECT_SEARCH_MAX_CONSECUTIVE_KEYWORD_TIMEOUTS", 3)))
# Mention resolving is the most timeout-prone step; cap it hard to keep scans healthy.
X_PROJECT_SEARCH_MAX_MENTION_RESOLVES_PER_KEYWORD = max(1, min(30, _env_int("X_PROJECT_SEARCH_MAX_MENTION_RESOLVES_PER_KEYWORD", 4)))
X_PROJECT_SEARCH_MAX_MENTION_TIMEOUTS_PER_CYCLE = max(2, min(100, _env_int("X_PROJECT_SEARCH_MAX_MENTION_TIMEOUTS_PER_CYCLE", 12)))

# Discovery timeline fetches are useful, but they must not stall the whole finder
# for multiple 35s attempts on one bad profile.
DISCOVERY_TIMELINE_TIMEOUT_SEC = max(5.0, min(60.0, _env_float("DISCOVERY_TIMELINE_TIMEOUT_SEC", 18.0)))
DISCOVERY_TIMELINE_RETRIES = max(1, min(3, _env_int("DISCOVERY_TIMELINE_RETRIES", 2)))
TWITTER_TIMELINE_CLIENT_TIMEOUT_SEC = max(5.0, min(60.0, _env_float("TWITTER_TIMELINE_CLIENT_TIMEOUT_SEC", 18.0)))
TWITTER_TIMELINE_CLIENT_RETRIES = max(0, min(3, _env_int("TWITTER_TIMELINE_CLIENT_RETRIES", 1)))
# Scweet keeps its own per-cookie SQLite scheduler. Its upstream default of 30
# requests/day is too low for a 15-minute watcher (up to 96 checks/day), so use
# limits sized for this service and rotate outer sessions when one scheduler is
# cooling down, leased, or at quota.
SCWEET_DAILY_REQUESTS_LIMIT = max(30, min(500, _env_int("SCWEET_DAILY_REQUESTS_LIMIT", 120)))
SCWEET_DAILY_TWEETS_LIMIT = max(100, min(5000, _env_int("SCWEET_DAILY_TWEETS_LIMIT", 1200)))
SCWEET_AUTH_COOLDOWN_SEC = max(300.0, min(86400.0, _env_float("SCWEET_AUTH_COOLDOWN_SEC", 3600.0)))
SCWEET_TRANSIENT_COOLDOWN_SEC = max(30.0, min(3600.0, _env_float("SCWEET_TRANSIENT_COOLDOWN_SEC", 180.0)))
SCWEET_UNAVAILABLE_OUTER_BACKOFF_SEC = max(
    30.0,
    min(21600.0, _env_float("SCWEET_UNAVAILABLE_OUTER_BACKOFF_SEC", 900.0)),
)
SCWEET_UNAVAILABLE_SESSION_RETRIES = max(
    0,
    min(30, _env_int("SCWEET_UNAVAILABLE_SESSION_RETRIES", 20)),
)

# BrainScan task-level budgets. Keep these lower than the underlying Twikit/Scweet
# cooldown windows so one bad profile/proxy cannot stall the whole scan.
BRAIN_SCAN_ID_TIMEOUT_SEC = max(5.0, min(60.0, _env_float("BRAIN_SCAN_ID_TIMEOUT_SEC", 20.0)))
BRAIN_SCAN_FOLLOWING_TIMEOUT_SEC = max(10.0, min(90.0, _env_float("BRAIN_SCAN_FOLLOWING_TIMEOUT_SEC", 35.0)))
# How many of an HVA's most-recent follows to pull per scan. This is the single
# biggest lever on discovery volume: anything an HVA followed BEYOND this count
# since the last scan is invisible. It matters much more now the scan runs once
# daily (an active hunter easily follows 30+ accounts in 24h) — a value of 20
# was silently capping discovery. X returns up to ~100 per page, so raising this
# to 100 costs roughly the SAME number of HTTP requests as 20 (one page), not 5x.
BRAIN_SCAN_FOLLOWING_COUNT = max(20, min(200, _env_int("BRAIN_SCAN_FOLLOWING_COUNT", 100)))
BRAIN_SCAN_TIMELINE_TIMEOUT_SEC = max(5.0, min(60.0, _env_float("BRAIN_SCAN_TIMELINE_TIMEOUT_SEC", 28.0)))
BRAIN_SCAN_TIMELINE_ATTEMPTS = max(1, min(3, _env_int("BRAIN_SCAN_TIMELINE_ATTEMPTS", 2)))
# Hunter timelines add retweet/mention discoveries, but following is the primary
# scan.  Stop spending a whole batch on optional timeline reads when the proxy
# pool is transiently failing them.
BRAIN_SCAN_MAX_TIMELINE_FAILURES_PER_BATCH = max(
    1, min(10, _env_int("BRAIN_SCAN_MAX_TIMELINE_FAILURES_PER_BATCH", 2))
)
BRAIN_SCAN_HVA_BUDGET_SEC = max(45.0, min(300.0, _env_float("BRAIN_SCAN_HVA_BUDGET_SEC", 120.0)))
# Bound nested discovery work so it cannot defeat the per-HVA budget.
BRAIN_SCAN_DISCOVERY_TIMEOUT_SEC = max(5.0, min(60.0, _env_float("BRAIN_SCAN_DISCOVERY_TIMEOUT_SEC", 25.0)))
# A genuinely new project may need profile hydration + timeline classification
# + AI before it can be persisted and alerted.  Give that path a complete,
# independently bounded window even when the current HVA budget is nearly spent.
BRAIN_SCAN_NEW_DISCOVERY_TIMEOUT_SEC = max(30.0, min(120.0, _env_float("BRAIN_SCAN_NEW_DISCOVERY_TIMEOUT_SEC", 75.0)))
DISCOVERY_PROFILE_TIMEOUT_SEC = max(5.0, min(30.0, _env_float("DISCOVERY_PROFILE_TIMEOUT_SEC", 10.0)))
AI_PROJECT_TIMEOUT_SEC = max(5.0, min(60.0, _env_float("AI_PROJECT_TIMEOUT_SEC", 20.0)))
# Auto-prune dead HVAs: retire hunters scanned this many times with 0 discoveries
# so the scan budget is spent on productive accounts. Set ENABLE_HVA_AUTOPRUNE=0 to disable.
ENABLE_HVA_AUTOPRUNE = _env_flag("ENABLE_HVA_AUTOPRUNE", "1")
HVA_AUTOPRUNE_MIN_SCANS = max(3, min(200, _env_int("HVA_AUTOPRUNE_MIN_SCANS", 50)))
# If old prune state leaves too few configured HVAs active, revive dead config
# handles. Default 50% means a 100-HVA list will not collapse to 10 active scans.
HVA_AUTOPRUNE_MIN_ACTIVE_RATIO = max(0.0, min(1.0, _env_float("HVA_AUTOPRUNE_MIN_ACTIVE_RATIO", 0.50)))
BRAIN_SCAN_SKIP_MENTIONS_WHEN_TWEET_WATCHER_ACTIVE = _env_flag("BRAIN_SCAN_SKIP_MENTIONS_WHEN_TWEET_WATCHER_ACTIVE", "1")
BRAIN_SCAN_DEGRADED_BATCH_SIZE = max(1, min(10, _env_int("BRAIN_SCAN_DEGRADED_BATCH_SIZE", 2)))
BRAIN_SCAN_DEGRADED_TIMELINE_COUNT = max(3, min(15, _env_int("BRAIN_SCAN_DEGRADED_TIMELINE_COUNT", 8)))
BRAIN_SCAN_DEGRADED_SKIP_MENTIONS = _env_flag("BRAIN_SCAN_DEGRADED_SKIP_MENTIONS", "1")
BRAIN_SCAN_DEGRADED_EXTRA_REST_SEC = max(0.0, min(300.0, _env_float("BRAIN_SCAN_DEGRADED_EXTRA_REST_SEC", 0.0)))
BRAIN_SCAN_DEGRADED_BATCH_BREAK_SEC = max(0, min(120, _env_int("BRAIN_SCAN_DEGRADED_BATCH_BREAK_SEC", 30)))

# HVA scan @mention resolution — tune these to reduce timeout waste
# Hard timeout (seconds) per mention resolve. Lower = less wasted time per bad proxy.
MENTION_RESOLVE_TIMEOUT_SEC = max(5.0, min(60.0, _env_float("MENTION_RESOLVE_TIMEOUT_SEC", 12.0)))
# Retry attempts after a timeout (0 = no retry; retrying with a bad session just doubles the wait).
MENTION_RESOLVE_RETRIES = max(0, min(3, _env_int("MENTION_RESOLVE_RETRIES", 0)))
# Max @mentions to resolve per HVA scan (caps total lookups; each lookup costs ~12s if it times out).
MENTION_RESOLVE_MAX_PER_HVA_SCAN = max(1, min(30, _env_int("MENTION_RESOLVE_MAX_PER_HVA_SCAN", 6)))
# After this many timeouts in a batch, stop attempting more @mention lookups for that batch.
# Prevents a degraded proxy from burning minutes on every HVA in the batch.
MENTION_RESOLVE_MAX_TIMEOUTS_PER_BATCH = max(1, min(50, _env_int("MENTION_RESOLVE_MAX_TIMEOUTS_PER_BATCH", 3)))
# Bypass Scweet only after repeated timeouts.  Residential proxy latency makes
# one isolated timeout normal; permanently preferring Twikit after the first one
# amplified the transaction failures visible in BrainScan logs.
MENTION_SCWEET_BYPASS_AFTER_TIMEOUTS = max(1, min(10, _env_int("MENTION_SCWEET_BYPASS_AFTER_TIMEOUTS", 3)))


def _parse_time_hhmm(val: str, default: str = "00:00"):
    from datetime import datetime

    try:
        return datetime.strptime((val or default).strip(), "%H:%M").time()
    except ValueError:
        return datetime.strptime(default, "%H:%M").time()


# Daily Mints auto-feed (daily-mints.com HTML scrape → Discord; optional X PFP/banner)
DAILY_MINTS_AUTO_CHANNEL_ID = parse_channel_id(
    "DAILY_MINTS_AUTO_CHANNEL_ID", default=1490771474804375652
)
# Force-disabled per request — ignore any env var so it can't be re-enabled
# accidentally on the host. Set this back to env-driven if you want it again.
ENABLE_DAILY_MINTS_AUTO = False
# "today" = only the Minting Today section on /mints (recommended for daily alerts)
DAILY_MINTS_AUTO_SCOPE = (os.getenv("DAILY_MINTS_AUTO_SCOPE", "today") or "today").strip().lower()
if DAILY_MINTS_AUTO_SCOPE not in ("all", "today"):
    DAILY_MINTS_AUTO_SCOPE = "today"
DAILY_MINTS_AUTO_LIMIT = max(1, min(25, _env_int("DAILY_MINTS_AUTO_LIMIT", 10)))
# discord.ext.tasks daily `time=` is interpreted in UTC
DAILY_MINTS_AUTO_TIME = _parse_time_hhmm(os.getenv("DAILY_MINTS_AUTO_TIME_UTC", "00:00"))

# Solana token overview API (KOLFI_API_KEY in .env — x-api-key header)
KOLFI_API_KEY = (os.getenv("KOLFI_API_KEY") or "").strip()
# Force-disabled per request — ignore env so it can't be re-enabled on the host.
ENABLE_KOLFI_FEED = False
KOLFI_POLL_MINUTES = max(2, min(120, _env_int("KOLFI_POLL_MINUTES", 10)))
KOLFI_CHANNEL_LOW_ID = parse_channel_id("KOLFI_CHANNEL_LOW_ID", default=1490737082698825948)
KOLFI_CHANNEL_100K_ID = parse_channel_id("KOLFI_CHANNEL_100K_ID", default=1490738906818154607)
KOLFI_CHANNEL_1M_ID = parse_channel_id("KOLFI_CHANNEL_1M_ID", default=1490738930826346607)
# One Discord message per new token; delay avoids channel rate limits on large batches
KOLFI_SEND_DELAY_SEC = max(0.0, min(10.0, _env_float("KOLFI_SEND_DELAY_SEC", 1.25)))
# 0 = no cap (may hit Discord limits if hundreds of new mints appear at once)
KOLFI_MAX_ALERTS_PER_BUCKET = max(0, _env_int("KOLFI_MAX_ALERTS_PER_BUCKET", 0))
# Alerts only when new caller rows appear or MC/ATH moves meaningfully (not “new coin on board”)
KOLFI_MC_MOVE_ALERT_PCT = max(5.0, min(80.0, _env_float("KOLFI_MC_MOVE_ALERT_PCT", 15.0)))
KOLFI_ATH_BREAK_PCT = max(0.5, min(50.0, _env_float("KOLFI_ATH_BREAK_PCT", 2.0)))
KOLFI_USE_BRAND_BANNER = os.getenv("KOLFI_USE_BRAND_BANNER", "1").strip().lower() in ("1", "true", "yes", "on")
# Compact token alerts: one snapshot line, merged links, earliest KOL only, no AI block (set 0 for legacy verbose embed)
KOLFI_SIMPLE_ALERT_EMBED = os.getenv("KOLFI_SIMPLE_ALERT_EMBED", "1").strip().lower() in ("1", "true", "yes", "on")
# Short AI “Quick read” on token alerts (uses OPENAI_API_KEY + AI_MODEL)
KOLFI_AI_REVIEW = os.getenv("KOLFI_AI_REVIEW", "1").strip().lower() in ("1", "true", "yes", "on")
# Optional model override for token alerts only (empty = use AI_MODEL)
KOLFI_AI_MODEL = (os.getenv("KOLFI_AI_MODEL") or "").strip()
# standard = short blurbs | deep = structured brief (trigger / tape / callers / risk)
_kolfi_depth = (os.getenv("KOLFI_AI_REVIEW_DEPTH", "deep") or "deep").strip().lower()
KOLFI_AI_REVIEW_DEPTH = _kolfi_depth if _kolfi_depth in ("standard", "deep") else "deep"
KOLFI_AI_MAX_TOKENS = max(200, min(1200, _env_int("KOLFI_AI_MAX_TOKENS", 550)))
# Public pair APIs + optional holder API for liquidity / holders / pair age — grounds AI briefs
KOLFI_MARKET_ENRICH = os.getenv("KOLFI_MARKET_ENRICH", "1").strip().lower() in ("1", "true", "yes", "on")
BIRDEYE_API_KEY = (os.getenv("BIRDEYE_API_KEY") or "").strip()
# deep briefs: step1 JSON analysis → step2 Discord lines (set 0 for single LLM + facts JSON)
KOLFI_AI_TWO_STEP = os.getenv("KOLFI_AI_TWO_STEP", "1").strip().lower() in ("1", "true", "yes", "on")
KOLFI_AI_MODEL_STEP1 = (os.getenv("KOLFI_AI_MODEL_STEP1") or "").strip()

# Call leaderboard (ATH by first KOL call in window) — optional; off by default (use daily “our alerts” recap instead).
ENABLE_KOLFI_LEADERBOARD = os.getenv("ENABLE_KOLFI_LEADERBOARD", "0").strip().lower() in (
    "1",
    "true",
    "yes",
    "on",
)
KOLFI_LEADERBOARD_CHANNEL_ID = parse_channel_id(
    "KOLFI_LEADERBOARD_CHANNEL_ID", default=1490837149795483728
)
# discord.ext.tasks daily `time=` is interpreted in UTC
KOLFI_LEADERBOARD_TIME_UTC = _parse_time_hhmm(
    os.getenv("KOLFI_LEADERBOARD_TIME_UTC", "12:00")
)
# Leaderboard rows (hard cap 10)
KOLFI_LEADERBOARD_TOP_N = max(1, min(10, _env_int("KOLFI_LEADERBOARD_TOP_N", 10)))
# ATH leaderboard: **first** KOL call (with MC) must fall within this rolling window (default 30 days).
# Override with KOLFI_LEADERBOARD_MAX_CALL_AGE_HOURS for exact hours (e.g. 720 = 30d).
KOLFI_LEADERBOARD_MAX_CALL_AGE_DAYS = max(1, min(90, _env_int("KOLFI_LEADERBOARD_MAX_CALL_AGE_DAYS", 30)))
_env_lb_h = os.getenv("KOLFI_LEADERBOARD_MAX_CALL_AGE_HOURS")
if _env_lb_h is not None and str(_env_lb_h).strip() != "":
    KOLFI_LEADERBOARD_MAX_CALL_AGE_HOURS = max(0.0, float(str(_env_lb_h).strip()))
else:
    KOLFI_LEADERBOARD_MAX_CALL_AGE_HOURS = float(KOLFI_LEADERBOARD_MAX_CALL_AGE_DAYS * 24)

# Daily “top movers” (24h %%): require at least one KOL call within this window — **separate** from ATH leaderboard.
KOLFI_TOP_MOVERS_KOL_CALL_MAX_HOURS = max(0.0, _env_float("KOLFI_TOP_MOVERS_KOL_CALL_MAX_HOURS", 24.0))

# “Our alerts” daily recap (KOLFI_DAILY_TOP_MOVERS_CHANNEL_ID): KOL first-call messageTs must be within this many hours.
# Default 24 so the recap matches “fresh calls” only; set 0 to disable (shows older KOL first-call ages).
KOLFI_ALERT_RECAP_FIRST_CALL_MAX_HOURS = max(0.0, _env_float("KOLFI_ALERT_RECAP_FIRST_CALL_MAX_HOURS", 24.0))

# Daily top movers (24h) — ranked by 24h % change for the best-liquidity pair
# Force-disabled per request — ignore env so it can't be re-enabled on the host.
ENABLE_KOLFI_DAILY_TOP_MOVERS = False
KOLFI_DAILY_TOP_MOVERS_CHANNEL_ID = parse_channel_id(
    "KOLFI_DAILY_TOP_MOVERS_CHANNEL_ID", default=1491406034156261487
)
# discord.ext.tasks daily `time=` is interpreted in UTC
KOLFI_DAILY_TOP_MOVERS_TIME_UTC = _parse_time_hhmm(os.getenv("KOLFI_DAILY_TOP_MOVERS_TIME_UTC", "00:00"))
KOLFI_DAILY_TOP_MOVERS_TOP_N = max(1, min(25, _env_int("KOLFI_DAILY_TOP_MOVERS_TOP_N", 10)))
KOLFI_DAILY_TOP_MOVERS_MIN_LIQ_USD = max(0.0, _env_float("KOLFI_DAILY_TOP_MOVERS_MIN_LIQ_USD", 25_000.0))
# Dexscreener 24h %% is often nonsense on thin pools (e.g. millions %%). Cap display + flag low-liq pairs.
# Set KOLFI_H24_PCT_DISPLAY_CAP=0 to disable capping (not recommended for public feeds).
KOLFI_H24_PCT_DISPLAY_CAP = max(0.0, _env_float("KOLFI_H24_PCT_DISPLAY_CAP", 2500.0))
KOLFI_H24_MIN_LIQ_USD_FOR_PCT = max(0.0, _env_float("KOLFI_H24_MIN_LIQ_USD_FOR_PCT", 25_000.0))

# ---------------------------------------------------------------------------
# Telegram calls → Discord bridge (no bot; uses your Telegram user session)
# ---------------------------------------------------------------------------
ENABLE_TELEGRAM_CALLS = os.getenv("ENABLE_TELEGRAM_CALLS", "0").strip().lower() in ("1", "true", "yes", "on")
TELEGRAM_API_ID = (os.getenv("TELEGRAM_API_ID") or "").strip()
TELEGRAM_API_HASH = (os.getenv("TELEGRAM_API_HASH") or "").strip()
# Telethon StringSession (recommended). Generate once using telegram_session.py
TELEGRAM_SESSION = (os.getenv("TELEGRAM_SESSION") or "").strip()
# Comma-separated list of public channels/groups: @username, t.me/username, or just username
TELEGRAM_CALLS_SOURCES = [s.strip() for s in (os.getenv("TELEGRAM_CALLS_SOURCES") or "").split(",") if s.strip()]
# Where to post forwarded calls
TELEGRAM_CALLS_DISCORD_CHANNEL_ID = parse_channel_id(
    "TELEGRAM_CALLS_DISCORD_CHANNEL_ID", default=1493956824401973418
)
# Optional safety / formatting
TELEGRAM_CALLS_INCLUDE_RAW_TEXT = os.getenv("TELEGRAM_CALLS_INCLUDE_RAW_TEXT", "1").strip().lower() in (
    "1",
    "true",
    "yes",
    "on",
)
TELEGRAM_CALLS_MAX_TEXT_CHARS = max(120, min(3500, _env_int("TELEGRAM_CALLS_MAX_TEXT_CHARS", 900)))
TELEGRAM_CALLS_DEDUP_SECONDS = max(0, min(3600, _env_int("TELEGRAM_CALLS_DEDUP_SECONDS", 180)))
TELEGRAM_CALLS_CHAINS = [
    s.strip().lower()
    for s in (os.getenv("TELEGRAM_CALLS_CHAINS") or "solana,bsc,base,ethereum").split(",")
    if s.strip()
]

# Daily finds — rolling last-24h projects we alerted (see ESCALATION_DAILY_FINDS_MODE for when it posts)
# Live momentum alerts never post here (discord_bot excludes this ID from escalation targets).
ENABLE_ESCALATION_DAILY_TOP_MOVERS = os.getenv("ENABLE_ESCALATION_DAILY_TOP_MOVERS", "1").strip().lower() in (
    "1",
    "true",
    "yes",
    "on",
)
ESCALATION_DAILY_TOP_MOVERS_CHANNEL_ID = parse_channel_id(
    "ESCALATION_DAILY_TOP_MOVERS_CHANNEL_ID", default=1491477999105740911
)
ESCALATION_DAILY_TOP_MOVERS_TIME_UTC = _parse_time_hhmm(
    os.getenv("ESCALATION_DAILY_TOP_MOVERS_TIME_UTC", "00:00")
)
ESCALATION_DAILY_TOP_MOVERS_TOP_N = max(1, min(500, _env_int("ESCALATION_DAILY_TOP_MOVERS_TOP_N", 200)))
# Daily finds digest channel: **scan** = post full rolling-24h recap after each twitter monitor cycle;
# **scheduled** = only at ESCALATION_DAILY_TOP_MOVERS_TIME_UTC; **both** = cycle + scheduled.
_ESCALATION_DAILY_MODE = (os.getenv("ESCALATION_DAILY_FINDS_MODE", "scan") or "scan").strip().lower()
if _ESCALATION_DAILY_MODE not in ("scan", "scheduled", "both"):
    _ESCALATION_DAILY_MODE = "scan"
ESCALATION_DAILY_FINDS_MODE = _ESCALATION_DAILY_MODE

# Waypoint MintScan — 1h Mints Overview leaderboard (ETH); new post each interval (default hourly)
ENABLE_MINTS_OVERVIEW = os.getenv("ENABLE_MINTS_OVERVIEW", "1").strip().lower() in ("1", "true", "yes", "on")
MINTS_OVERVIEW_CHANNEL_ID = parse_channel_id("MINTS_OVERVIEW_CHANNEL_ID")
MINTS_OVERVIEW_POLL_MINUTES = max(5, min(120, _env_int("MINTS_OVERVIEW_POLL_MINUTES", 60)))
MINTS_OVERVIEW_TOP_N = max(3, min(20, _env_int("MINTS_OVERVIEW_TOP_N", 12)))


VERIFIED_ROLE_ID = _env_int("VERIFIED_ROLE_ID", 0)
# Staff log channel for verification events (set to 0 to disable)
VERIFICATION_LOG_CHANNEL_ID = parse_channel_id("VERIFICATION_LOG_CHANNEL_ID", default=1486392698763083790)
VERIFICATION_RULES_TEXT = os.getenv(
    "VERIFICATION_RULES_TEXT",
    "Welcome. Please read our rules, then verify below to access the server.",
)
# Holder role is still used by engagement and gated community tools. Holder
# verification and first-time welcome ownership now belong to the verifier bot.
HOLDER_VERIFIED_ROLE_ID = _env_int("HOLDER_VERIFIED_ROLE_ID", 1506380353877577738)

# Community tools: /collection, /watch, cook-score on live mints
ENABLE_COMMUNITY_MINT_TOOLS = _env_flag("ENABLE_COMMUNITY_MINT_TOOLS", "1")
ENABLE_USER_WATCHLIST = _env_flag("ENABLE_USER_WATCHLIST", "1")
WATCHLIST_MAX_PER_USER = max(1, min(50, _env_int("WATCHLIST_MAX_PER_USER", 15)))
WATCHLIST_DM_COOLDOWN_SEC = max(60, _env_int("WATCHLIST_DM_COOLDOWN_SEC", 600))
WATCHLIST_DM_DELAY_SEC = max(0.5, _env_float("WATCHLIST_DM_DELAY_SEC", 1.0))
ENABLE_COOK_SCORE = _env_flag("ENABLE_COOK_SCORE", "1")
COOK_SCORE_FIRE_EMOJI = (os.getenv("COOK_SCORE_FIRE_EMOJI") or "🔥").strip()
COOK_SCORE_HOT_THRESHOLD = max(2, min(50, _env_int("COOK_SCORE_HOT_THRESHOLD", 5)))

# #wl-request: holder posts X profile → bot intel embed + votes, deletes raw message
ENABLE_WL_REQUEST_HANDLER = _env_flag("ENABLE_WL_REQUEST_HANDLER", "1")
WL_REQUEST_CHANNEL_ID = parse_channel_id("WL_REQUEST_CHANNEL_ID", default=0)
WL_REQUEST_CHANNEL_IDS = parse_channel_ids("WL_REQUEST_CHANNEL_ID") or (
    [WL_REQUEST_CHANNEL_ID] if WL_REQUEST_CHANNEL_ID else []
)
WL_REQUEST_REQUIRE_HOLDER = _env_flag("WL_REQUEST_REQUIRE_HOLDER", "1")
WL_REQUEST_DEDUPE_HOURS = max(1, _env_float("WL_REQUEST_DEDUPE_HOURS", 168))
WL_REQUEST_BLOCK_DUPLICATES = _env_flag("WL_REQUEST_BLOCK_DUPLICATES", "1")
WL_REQUEST_VOTE_THUMBS = (os.getenv("WL_REQUEST_VOTE_THUMBS") or "👍").strip()
WL_REQUEST_VOTE_FIRE = (os.getenv("WL_REQUEST_VOTE_FIRE") or "🔥").strip()

# Unified 24h performance recap (one Discord message with sections)
ENABLE_PERFORMANCE_RECAP = _env_flag("ENABLE_PERFORMANCE_RECAP", "1")
PERFORMANCE_RECAP_CHANNEL_ID = parse_channel_id(
    "PERFORMANCE_RECAP_CHANNEL_ID",
    default=0,
)  # 0 = use ESCALATION_DAILY_TOP_MOVERS_CHANNEL_ID
PERFORMANCE_RECAP_TIME_UTC = _parse_time_hhmm(
    os.getenv("PERFORMANCE_RECAP_TIME_UTC", "09:00")
)
PERFORMANCE_RECAP_MIN_AGE_HOURS = max(12, _env_int("PERFORMANCE_RECAP_MIN_AGE_HOURS", 24))
PERFORMANCE_RECAP_LOOKBACK_HOURS = max(24, _env_int("PERFORMANCE_RECAP_LOOKBACK_HOURS", 30))
PERFORMANCE_RECAP_MEASURE_LIMIT = max(10, min(150, _env_int("PERFORMANCE_RECAP_MEASURE_LIMIT", 60)))
PERFORMANCE_RECAP_X_FETCH_CAP = max(5, min(80, _env_int("PERFORMANCE_RECAP_X_FETCH_CAP", 35)))
PERFORMANCE_RECAP_COOLDOWN_HOURS = max(
    20, min(28, _env_float("PERFORMANCE_RECAP_COOLDOWN_HOURS", 23))
)
_DEFAULT_ETH_TREASURY = "0xDB673105123c54611043144f18e8f145AFE052Df"
_DEFAULT_SOL_TREASURY = "CoNzMiAKSqZBUGu5XgEXRpiE3ByiP32wW3fJB76sf1p2"
CRYPTO_ETH_ADDRESS = (os.getenv("CRYPTO_ETH_ADDRESS", _DEFAULT_ETH_TREASURY) or "").strip()
CRYPTO_SOL_ADDRESS = (os.getenv("CRYPTO_SOL_ADDRESS", _DEFAULT_SOL_TREASURY) or "").strip()
CRYPTO_USDT_ERC20_ADDRESS = os.getenv("CRYPTO_USDT_ERC20_ADDRESS", "")
PAYMENT_PANEL_NOTES = os.getenv(
    "PAYMENT_PANEL_NOTES",
    "Send **native ETH** (Ethereum mainnet or **Base**) or **native SOL** to the treasuries below. "
    "Then run **`/claim_premium`**, pick the **same network** you used, and paste your **tx hash**.",
)
PAYMENT_EXTRA_INSTRUCTIONS = os.getenv("PAYMENT_EXTRA_INSTRUCTIONS", "")

# Panel display: monthly price in USD → shown as native ETH/SOL (live rates; fallbacks if API fails)
PAYMENT_PANEL_PRICE_USD = max(1.0, min(1_000_000.0, _env_float("PAYMENT_PANEL_PRICE_USD", 30.0)))
PAYMENT_PRICE_FALLBACK_ETH_USD = max(1.0, _env_float("PAYMENT_PRICE_FALLBACK_ETH_USD", 3500.0))
PAYMENT_PRICE_FALLBACK_SOL_USD = max(0.01, _env_float("PAYMENT_PRICE_FALLBACK_SOL_USD", 150.0))

# --- Premium crypto payments (/claim_premium): native ETH (mainnet + Base), native SOL ---
# Treasuries: mainnet can fall back to CRYPTO_ETH_ADDRESS; Sol can fall back to CRYPTO_SOL_ADDRESS.
PAYMENT_TREASURY_ETH_MAINNET = (
    (os.getenv("PAYMENT_TREASURY_ETH_MAINNET") or "").strip() or CRYPTO_ETH_ADDRESS or None
)
# Base uses same EVM address by default (override with PAYMENT_TREASURY_ETH_BASE in .env if different)
PAYMENT_TREASURY_ETH_BASE = (
    (os.getenv("PAYMENT_TREASURY_ETH_BASE") or "").strip() or CRYPTO_ETH_ADDRESS or None
)
PAYMENT_TREASURY_SOL = (
    (os.getenv("PAYMENT_TREASURY_SOL") or "").strip() or CRYPTO_SOL_ADDRESS or None
)

PREMIUM_LIFETIME_ROLE_ID = _env_int("PREMIUM_LIFETIME_ROLE_ID", 1491165334491627560)
PREMIUM_MONTHLY_ROLE_ID = _env_int("PREMIUM_MONTHLY_ROLE_ID", 1486392697760649394)

# Minimum accepted amounts (native). 0 = that tier/chain combo is disabled.
PAYMENT_LIFETIME_MIN_ETH_MAINNET = _env_float("PAYMENT_LIFETIME_MIN_ETH_MAINNET", 0.0)
PAYMENT_LIFETIME_MIN_ETH_BASE = _env_float("PAYMENT_LIFETIME_MIN_ETH_BASE", 0.0)
PAYMENT_LIFETIME_MIN_SOL = _env_float("PAYMENT_LIFETIME_MIN_SOL", 0.0)
PAYMENT_MONTHLY_MIN_ETH_MAINNET = _env_float("PAYMENT_MONTHLY_MIN_ETH_MAINNET", 0.0)
PAYMENT_MONTHLY_MIN_ETH_BASE = _env_float("PAYMENT_MONTHLY_MIN_ETH_BASE", 0.0)
PAYMENT_MONTHLY_MIN_SOL = _env_float("PAYMENT_MONTHLY_MIN_SOL", 0.0)

PAYMENT_MIN_CONFIRMATIONS_ETH = max(1, min(256, _env_int("PAYMENT_MIN_CONFIRMATIONS_ETH", 12)))
PAYMENT_MIN_CONFIRMATIONS_BASE = max(1, min(256, _env_int("PAYMENT_MIN_CONFIRMATIONS_BASE", 12)))
PREMIUM_MONTHLY_DAYS = max(1, min(365, _env_int("PREMIUM_MONTHLY_DAYS", 30)))
LIFETIME_REMOVES_MONTHLY = os.getenv("LIFETIME_REMOVES_MONTHLY", "1").strip().lower() in (
    "1",
    "true",
    "yes",
    "on",
)
PAYMENT_MAX_CLAIMS_PER_DAY = max(1, min(100, _env_int("PAYMENT_MAX_CLAIMS_PER_DAY", 5)))
PAYMENT_LOG_CHANNEL_ID = parse_channel_id("PAYMENT_LOG_CHANNEL_ID", default=0)

# Referrals (internal credits)
ENABLE_REFERRALS = os.getenv("ENABLE_REFERRALS", "1").strip().lower() in ("1", "true", "yes", "on")
REFERRAL_PAYOUT_PCT = max(0.0, min(0.8, _env_float("REFERRAL_PAYOUT_PCT", 0.20)))
REFERRAL_LOG_CHANNEL_ID = parse_channel_id("REFERRAL_LOG_CHANNEL_ID", default=0)
# Auto-referrals via Discord invites (requires bot permission: Manage Server to read invites)
ENABLE_INVITE_REFERRALS = os.getenv("ENABLE_INVITE_REFERRALS", "1").strip().lower() in ("1", "true", "yes", "on")

# ── CT (Certificate Transparency) Domain Watcher ─────────────────────────────
# Polls crt.sh for new TLS certs whose domains match crypto/NFT/gaming patterns.
# Completely independent of the HVA scan — posts to its own Discord channel.
ENABLE_CT_WATCHER = _env_flag("ENABLE_CT_WATCHER", "1")          # default ON
# Default 0: set CT_WATCHER_CHANNEL_ID in .env to a text channel the bot can post to.
CT_WATCHER_CHANNEL_ID = parse_channel_id("CT_WATCHER_CHANNEL_ID", default=0)
# How often to poll crt.sh (minutes). Min 15, max 120.
CT_POLL_MINUTES = max(15, min(120, _env_int("CT_POLL_MINUTES", 30)))
# Max new domains to process per cycle (Discord spam safety cap).
CT_MAX_PER_CYCLE = max(1, min(25, _env_int("CT_MAX_PER_CYCLE", 10)))


def _proxy_url_from_parts(host, port, user, pw):
    """Build http proxy URL for twikit/httpx. Do not percent-encode '=' in passwords — Decodo expects literal credentials."""
    return f"http://{user}:{pw}@{host}:{port}"


def _parse_proxy_entries(raw: str, *, source: str) -> list[str]:
    """Parse secret proxy entries without ever printing credentials."""
    proxies: list[str] = []
    entries = re.split(r"[\r\n,;]+", raw or "")
    for line_num, value in enumerate(entries, 1):
        value = value.strip().rstrip("\\").strip()
        if not value or value.startswith("#"):
            continue
        if "://" in value:
            proxies.append(value.rstrip("/"))
            continue
        parts = value.split(":", 3)
        if len(parts) == 4 and all(part.strip() for part in parts):
            host, port, user, pw = parts
            proxies.append(_proxy_url_from_parts(host.strip(), port.strip(), user.strip(), pw))
        elif len(parts) == 2 and all(part.strip() for part in parts):
            proxies.append(f"http://{parts[0].strip()}:{parts[1].strip()}")
        else:
            print(f"[PROXY] skipped invalid {source} entry {line_num}")
    return list(dict.fromkeys(proxies))


def get_proxies():
    """Load proxies from a Render secret variable or secret file."""
    if TWITTER_PROXIES:
        return _parse_proxy_entries(TWITTER_PROXIES, source="TWITTER_PROXIES")

    proxies = []
    from app_paths import DATA_DIR, BASE_DIR, ensure_dirs

    ensure_dirs()
    # Check locations in priority order: Render Secret File > DATA_DIR > BASE_DIR
    _candidates = [
        "/etc/secrets/proxies.txt",
        os.path.join(DATA_DIR, "proxies.txt"),
        os.path.join(BASE_DIR, "proxies.txt"),
    ]
    proxy_file = next((p for p in _candidates if os.path.exists(p)), None)
    if proxy_file and os.path.exists(proxy_file):
        with open(proxy_file, "r", encoding="utf-8-sig") as f:
            proxies.extend(_parse_proxy_entries(f.read(), source="proxies.txt"))

    # Optional single proxy from .env (normalize trailing slash)
    env_proxy = (TWITTER_PROXY or "").strip().rstrip("/")
    if env_proxy and env_proxy not in proxies:
        if "@" not in env_proxy.split("://", 1)[-1]:
            print(
                "⚠️ TWITTER_PROXY has no credentials (no user:pass before @). "
                "Traffic may be rejected; prefer full URL or use proxies.txt with host:port:user:pass."
            )
        proxies.append(env_proxy)

    for p in proxies:
        if p.startswith("http://") and "@" not in p[7:]:
            print(f"⚠️ Loaded proxy without auth in URL: {p[:32]}... — X/twikit often fails (KEY_BYTE, 407, etc.).")

    return proxies

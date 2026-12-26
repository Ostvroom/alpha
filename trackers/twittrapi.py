"""One-account TwittrAPI monitor. Both intake paths feed the same durable queue."""
from __future__ import annotations
import hashlib
import hmac
import json
import re
import sqlite3
import time
from contextlib import closing, contextmanager
from datetime import datetime, timezone

import aiohttp

import config
import database
from app_paths import DATA_DIR
from runtime_log import event
from trackers.tweet_watcher import TweetEngageView

DB = DATA_DIR / "twittrapi.db"
API = "https://api.twittrapi.com/monitors/events"


def disabled_reason():
    if not config.TWEET_WATCHER_ENABLED:
        return "TWEET_WATCHER_ENABLED is off"
    if not config.TWEET_WATCHER_CHANNEL_ID:
        return "missing TWEET_WATCHER_CHANNEL_ID"
    if not re.fullmatch(r"[a-z0-9_]{1,15}", config.TWITTRAPI_HANDLE):
        return "invalid TWITTRAPI_HANDLE"
    if not (config.TWITTRAPI_API_KEY or config.TWITTRAPI_WEBHOOK_SECRET):
        return "set TWITTRAPI_API_KEY and TWITTRAPI_WEBHOOK_SECRET in Render"
    return ""


@contextmanager
def _store():
    with closing(sqlite3.connect(DB, timeout=2)) as db, db:
        db.row_factory = sqlite3.Row
        db.execute("""CREATE TABLE IF NOT EXISTS alerts (
            tweet TEXT PRIMARY KEY, handle TEXT NOT NULL, created INTEGER NOT NULL,
            source TEXT NOT NULL, attempts INTEGER DEFAULT 0, retry_at INTEGER DEFAULT 0,
            message TEXT, done INTEGER DEFAULT 0)""")
        db.execute("""CREATE TABLE IF NOT EXISTS monitor (
            handle TEXT PRIMARY KEY, since TEXT NOT NULL, legacy_id TEXT NOT NULL,
            last_hook INTEGER, last_pull INTEGER, pull_error TEXT)""")
        handle = config.TWITTRAPI_HANDLE
        if not db.execute("SELECT 1 FROM monitor WHERE handle=?", (handle,)).fetchone():
            # Freeze the old high-water mark once. Never advance it on webhooks:
            # a delayed event for an earlier tweet must still be deliverable.
            legacy = {}
            try:
                legacy = database.get_tweet_watcher_state(handle) or {}
            except sqlite3.OperationalError as exc:
                if "no such table" not in str(exc):
                    raise
            start = datetime.fromtimestamp(time.time() - 600, timezone.utc).isoformat()
            db.execute("INSERT OR IGNORE INTO monitor(handle,since,legacy_id) VALUES(?,?,?)",
                       (handle, start, legacy.get("last_seen_tweet_id") or "0"))
        yield db


def _queue(db, item, source):
    if item.get("event") != "tweet":
        return
    tweet = item["tweet"]
    author = tweet["author"]
    if author["username"].lower().lstrip("@") != config.TWITTRAPI_HANDLE:
        return
    tid = str(item["tweetId"])
    if (not re.fullmatch(r"[0-9]{1,20}", tid) or tid != str(tweet["id"])
            or str(author["id"]) != str(item["monitoredUserId"])):
        raise ValueError("inconsistent tweet identity")
    handle = config.TWITTRAPI_HANDLE
    previous = db.execute("SELECT legacy_id FROM monitor WHERE handle=?", (handle,)).fetchone()[0]
    if previous.isdecimal() and int(tid) <= int(previous):
        return
    created = int(datetime.fromisoformat(item["tweetCreatedAt"].replace("Z", "+00:00")).timestamp())
    db.execute("INSERT OR IGNORE INTO alerts(tweet,handle,created,source) VALUES(?,?,?,?)",
               (tid, handle, created, source))


def _valid_signature(header, body, secret):
    parts = dict(p.strip().split("=", 1) for p in header.split(",") if "=" in p)
    stamp, sig = parts.get("t", ""), parts.get("v1", "")
    if not re.fullmatch(r"[0-9]{1,12}", stamp) or abs(time.time() - int(stamp)) > 300:
        return False
    expected = hmac.new(secret.encode(), stamp.encode() + b"." + body, hashlib.sha256)
    return sig.isascii() and hmac.compare_digest(expected.hexdigest(), sig)


def receive(headers, body):
    """Called by the health server's HTTP thread. Never wait for Discord here."""
    secret = config.TWITTRAPI_WEBHOOK_SECRET
    if disabled_reason() or not secret:
        return 503
    if not _valid_signature(headers.get("X-TwittrAPI-Signature", ""), body, secret):
        return 401
    try:
        kind = headers.get("X-TwittrAPI-Event")
        with _store() as db:
            if kind == "tweet":
                _queue(db, json.loads(body), "webhook")
            elif kind != "test":
                return 400
            db.execute("UPDATE monitor SET last_hook=? WHERE handle=?",
                       (int(time.time()), config.TWITTRAPI_HANDLE))
        event("X-WATCHER", "WEBHOOK", status="accepted", kind=kind)
        return 204
    except (ValueError, KeyError, TypeError, AttributeError, OverflowError):
        return 400
    except sqlite3.Error:
        event("X-WATCHER", "WEBHOOK", status="retry", reason="queue storage unavailable")
        return 503


async def recover_events():
    """Only the pull feed advances since, atomically with enqueuing each page."""
    handle = config.TWITTRAPI_HANDLE
    try:
        with _store() as db:
            since = db.execute("SELECT since FROM monitor WHERE handle=?", (handle,)).fetchone()[0]
        async with aiohttp.ClientSession(timeout=aiohttp.ClientTimeout(total=12)) as session:
            for _ in range(10):
                async with session.get(API, params={"since": since, "limit": 100},
                                       headers={"X-API-KEY": config.TWITTRAPI_API_KEY},
                                       allow_redirects=False) as response:
                    if response.status != 200:
                        raise RuntimeError(f"HTTP {response.status}")
                    page = await response.json()
                items = page["data"]
                cursor = str(page.get("nextSince") or since)
                if not isinstance(items, list) or (items and not cursor.isdecimal()):
                    raise ValueError("invalid monitor response")
                with _store() as db:
                    for item in items:
                        _queue(db, item, "recovery")
                    db.execute("UPDATE monitor SET since=?,last_pull=?,pull_error=NULL WHERE handle=?",
                               (cursor, int(time.time()), handle))
                if not page.get("hasMore") or cursor == since:
                    break
                since = cursor
    except Exception as exc:
        reason = str(exc) if type(exc) is RuntimeError and re.fullmatch(r"HTTP \d+", str(exc)) else type(exc).__name__
        event("X-WATCHER", "RECOVERY", status="retry", reason=reason,
              next_action="check direct API key and Monitors plan; retry in 60s")
        try:
            with _store() as db:
                db.execute("UPDATE monitor SET pull_error=? WHERE handle=?", (reason, handle))
        except sqlite3.Error:
            pass



async def _deliver(bot, row):
    import engagement

    tid, handle = row["tweet"], row["handle"]
    url = f"https://x.com/{handle}/status/{tid}"
    mid = row["message"]
    if not mid:
        channel_id = config.TWEET_WATCHER_CHANNEL_ID
        channel = bot.get_channel(channel_id) or await bot.fetch_channel(channel_id)
        role = config.TWEET_WATCHER_ROLE_ID
        content = f"<@&{role}>\n{url}" if role else url
        sent = await bot.safe_send(channel, content=content, view=TweetEngageView())
        mid = str(sent.id)
        # If engagement storage is down, retry the mapping, not the role ping.
        with _store() as db:
            db.execute("UPDATE alerts SET message=? WHERE tweet=?", (mid, tid))
        event("X-WATCHER", "POSTED", tweet=tid, message=mid, source=row["source"],
              delay_seconds=int(time.time()) - row["created"])
    engagement.register_tweet_post(int(mid), tid, handle, url)
    if not engagement.get_tweet_for_message(int(mid)):
        raise RuntimeError("engagement mapping unavailable")
    with _store() as db:
        db.execute("UPDATE alerts SET done=1 WHERE tweet=?", (tid,))


async def deliver_pending(bot):
    """Single Discord worker; use a short lease to recover interrupted sends."""
    try:
        now = int(time.time())
        with _store() as db:
            if not db.in_transaction:
                db.execute("BEGIN IMMEDIATE")
            row = db.execute("""SELECT * FROM alerts WHERE handle=? AND done=0
                AND retry_at<=? ORDER BY created, length(tweet), tweet LIMIT 1""",
                (config.TWITTRAPI_HANDLE, now)).fetchone()
            if not row:
                return
            db.execute("UPDATE alerts SET retry_at=?,attempts=attempts+1 WHERE tweet=?",
                       (now + 120, row["tweet"]))
        try:
            await _deliver(bot, row)
        except Exception as exc:
            delay = min(300, 10 * 2 ** min(row["attempts"], 5))
            with _store() as db:
                db.execute("UPDATE alerts SET retry_at=? WHERE tweet=?",
                           (int(time.time()) + delay, row["tweet"]))
            event("X-WATCHER", "DELIVERY", status="retry", tweet=row["tweet"],
                  reason=type(exc).__name__, code=getattr(exc, "code", None), retry_seconds=delay)
    except sqlite3.Error as exc:
        event("X-WATCHER", "QUEUE", status="retry", reason=type(exc).__name__)


def health():
    reason = disabled_reason()
    if reason:
        return f"TwittrAPI disabled: {reason}"
    with _store() as db:
        row = db.execute("SELECT * FROM monitor WHERE handle=?", (config.TWITTRAPI_HANDLE,)).fetchone()
        pending = db.execute("SELECT COUNT(*) FROM alerts WHERE done=0 AND handle=?",
                             (config.TWITTRAPI_HANDLE,)).fetchone()[0]
    def last(stamp):
        return f"<t:{stamp}:R>" if stamp else "none yet"

    hook = last(row["last_hook"]) if config.TWITTRAPI_WEBHOOK_SECRET else "off"
    pull = last(row["last_pull"]) if config.TWITTRAPI_API_KEY else "off"
    return (f"TwittrAPI · @{config.TWITTRAPI_HANDLE} · pending: {pending}\n"
            f"Last signed webhook (includes tests): {hook}\n"
            f"Last successful recovery check: {pull}\n"
            f"Recovery error: {row['pull_error'] or 'none'}")

"""One-account TwittrAPI monitor. Both intake paths feed the same durable queue."""
from __future__ import annotations

import asyncio
import hashlib
import hmac
import io
import json
import os
import re
import sqlite3
import time
from contextlib import closing, contextmanager
from datetime import datetime, timezone
from urllib.parse import parse_qs

import aiohttp
import discord

import config
import database
from app_paths import DATA_DIR
from runtime_log import event
from trackers.tweet_watcher import TweetEngageView

DB = DATA_DIR / "twittrapi.db"
API = "https://api.twittrapi.com/monitors"
PHOTO = re.compile(
    r"https://pbs\.twimg\.com/(?:media|(?:ext_tw_video_thumb|amplify_video_thumb|tweet_video_thumb)"
    r"(?:/[0-9]+)?(?:/pu)?(?:/img)?)/[A-Za-z0-9_-]+(?:\.[A-Za-z0-9]+)?(?:\?[A-Za-z0-9_=&%-]+)?"
)
MAX_PHOTO_BYTES = 6 * 1024 * 1024
PREVIEW_GRACE = 6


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
        upgrading = not db.execute("SELECT 1 FROM sqlite_master WHERE name='preview_jobs'").fetchone()
        db.execute("""CREATE TABLE IF NOT EXISTS preview_jobs (
            tweet TEXT PRIMARY KEY, photos TEXT NOT NULL, due INTEGER DEFAULT 0,
            attempts INTEGER DEFAULT 0, channel TEXT)""")
        # Carry forward unsent media from the old quote/repost formatter once.
        if upgrading and db.execute("SELECT 1 FROM sqlite_master WHERE type='table' AND name='reposts'").fetchone():
            db.execute("""INSERT OR IGNORE INTO preview_jobs(tweet, photos)
                          SELECT tweet,photos FROM reposts JOIN alerts USING(tweet)
                          WHERE done=0 AND photos!='[]'""")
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


def _preview_urls(tweet):
    """Keep only media references; never copy tweet text or embedded links."""
    repost = tweet.get("retweetOf")
    sources = [tweet, tweet.get("quoted")]
    if isinstance(repost, dict):
        sources = [repost, repost.get("quoted"), *sources]
    photos = {}
    for source in sources:
        media = source.get("media") if isinstance(source, dict) else None
        for item in media if isinstance(media, list) else ():
            if not isinstance(item, dict) or item.get("type") not in ("photo", "video", "gif"):
                continue
            keys = ("url", "previewUrl") if item["type"] == "photo" else ("previewUrl",)
            for key in keys:
                url = item.get(key)
                if isinstance(url, str) and len(url) <= 1024 and PHOTO.fullmatch(url):
                    photos.setdefault(url.partition("?")[0], url)
                    break
            if len(photos) == 4:
                return list(photos.values())
    return list(photos.values())


def _queue(db, item, source):
    if item.get("event") != "tweet":
        return
    tweet = item["tweet"]
    author = tweet["author"]
    if author["username"].lower().lstrip("@") != config.TWITTRAPI_HANDLE:
        return "other account"
    tid = str(item["tweetId"])
    if (not re.fullmatch(r"[0-9]{1,20}", tid) or tid != str(tweet["id"])
            or str(author["id"]) != str(item["monitoredUserId"])):
        raise ValueError("inconsistent tweet identity")
    handle = config.TWITTRAPI_HANDLE
    previous = db.execute("SELECT legacy_id FROM monitor WHERE handle=?", (handle,)).fetchone()[0]
    if previous.isdecimal() and int(tid) <= int(previous):
        return "already posted before migration"
    created = int(datetime.fromisoformat(item["tweetCreatedAt"].replace("Z", "+00:00")).timestamp())
    inserted = db.execute(
        "INSERT OR IGNORE INTO alerts(tweet,handle,created,source) VALUES(?,?,?,?)",
        (tid, handle, created, source),
    )
    if inserted.rowcount:
        photos = _preview_urls(tweet)
        if photos:
            db.execute("INSERT INTO preview_jobs(tweet, photos) VALUES (?,?)", (tid, json.dumps(photos)))
        return "queued"
    return "duplicate"


# Only fixed reason codes enter diagnostics. Never log requests, keys or signatures.
_last_rejection = None


def _reject(status, reason):
    global _last_rejection
    now = int(time.time())
    previous = _last_rejection
    # Avoid flooding the logs when the public endpoint is probed repeatedly.
    if previous is None or previous[1] != reason or now - previous[0] >= 60:
        _last_rejection = (now, reason, status)
        event("X-WATCHER", "WEBHOOK", status="rejected", http=status, reason=reason)
    return status


def _signature_error(header, body, secret):
    if not header:
        return "missing signature"
    parts = dict(p.strip().split("=", 1) for p in header.split(",") if "=" in p)
    stamp, sig = parts.get("t", ""), parts.get("v1", "")
    if not re.fullmatch(r"[0-9]{1,12}", stamp) or not re.fullmatch(r"[0-9a-fA-F]{64}", sig):
        return "invalid signature format"
    if abs(time.time() - int(stamp)) > 300:
        return "timestamp outside 5 minute window"
    expected = hmac.new(secret.encode(), stamp.encode() + b"." + body, hashlib.sha256)
    if not hmac.compare_digest(expected.hexdigest(), sig.lower()):
        return "signature mismatch"
    return None


def receive(headers, body):
    """Validate the original request bytes before parsing or writing to SQLite."""
    secret = config.TWITTRAPI_WEBHOOK_SECRET
    if not secret or disabled_reason():
        return _reject(503, "webhook disabled or secret missing")
    error = _signature_error(headers.get("X-TwittrAPI-Signature", ""), body, secret)
    if error:
        return _reject(401, error)
    try:
        kind = headers.get("X-TwittrAPI-Event", "").strip().lower()
        if kind not in {"tweet", "test"}:
            return _reject(400, "unsupported event header")
        result = "test"
        with _store() as db:
            if kind == "tweet":
                item = json.loads(body)
                if item.get("event") != "tweet":
                    return _reject(400, "unexpected tweet event body")
                result = _queue(db, item, "webhook")
            db.execute("UPDATE monitor SET last_hook=? WHERE handle=?",
                       (int(time.time()), config.TWITTRAPI_HANDLE))
        event("X-WATCHER", "WEBHOOK", status="accepted", kind=kind, result=result)
        return 204
    except (ValueError, KeyError, TypeError, AttributeError, OverflowError, RecursionError):
        return _reject(400, "invalid tweet payload")
    except sqlite3.Error:
        return _reject(503, "queue storage unavailable")


def http_app():
    """Accept fixed-length and chunked bodies. Acknowledge after durable intake."""
    from aiohttp import web

    async def health_check(request):
        return web.Response(text="Velcor3 bot online")

    async def webhook(request):
        try:
            body = await asyncio.wait_for(request.read(), timeout=2)
            status = await asyncio.to_thread(receive, request.headers, body)
        except web.HTTPRequestEntityTooLarge:
            status = _reject(413, "body too large")
        except asyncio.TimeoutError:
            status = _reject(408, "body read timeout")
        except (ConnectionError, aiohttp.ClientPayloadError):
            status = _reject(400, "incomplete request")
        return web.Response(status=status)

    app = web.Application(client_max_size=1024 * 1024)
    for path in ("/hooks/twittrapi", "/hooks/twittrapi/"):
        app.router.add_post(path, webhook)
    app.router.add_get("/{path:.*}", health_check)
    return app


async def check_delivery():
    """Test only this service's registered endpoint, never other webhook targets."""
    host = os.getenv("RENDER_EXTERNAL_HOSTNAME", "").strip()
    if not (host and config.TWITTRAPI_WEBHOOK_SECRET and config.TWITTRAPI_API_KEY):
        return
    try:
        with _store() as db:
            row = db.execute("SELECT last_hook FROM monitor WHERE handle=?",
                             (config.TWITTRAPI_HANDLE,)).fetchone()
        if row["last_hook"]:
            return
        target = f"https://{host}/hooks/twittrapi"
        async with aiohttp.ClientSession(headers={"X-API-KEY": config.TWITTRAPI_API_KEY},
                                         timeout=aiohttp.ClientTimeout(total=12)) as session:
            async with session.get(f"{API}/webhooks", allow_redirects=False) as response:
                response.raise_for_status()
                data = await response.json()
            hooks = data if isinstance(data, list) else data.get("webhooks", data.get("data", []))
            hook = next((h for h in hooks if h.get("url", "").rstrip("/") == target), None)
            if not hook or not str(hook.get("id", "")).isdecimal():
                event("X-WATCHER", "SELF_TEST", status="skipped", reason="no matching Render webhook")
                return
            if hook.get("active") is False:
                event("X-WATCHER", "SELF_TEST", status="disabled", reason="enable webhook in Monitors")
                return
            if re.fullmatch(r"whsec_[0-9a-fA-F]{48}", str(hook.get("secret"))) and not hmac.compare_digest(
                hook["secret"].encode(), config.TWITTRAPI_WEBHOOK_SECRET.encode()
            ):
                event("X-WATCHER", "SELF_TEST", status="warning", reason="check webhook secret in Render")
            async with session.post(f"{API}/webhooks/{hook['id']}/test",
                                    json={}, allow_redirects=False) as response:
                response.raise_for_status()
                result = await response.json()
            # Never print provider-supplied error strings, URLs, or credentials.
            code = result.get("statusCode")
            latency = result.get("latencyMs")
            error = str(result.get("error") or "").lower()
            reason = next((s for s in ("timeout", "timed out", "refused", "dns", "blocked", "fetch failed")
                           if s in error), None)
            event("X-WATCHER", "SELF_TEST", status="ok" if result.get("ok") is True else "failed",
                  http=code if isinstance(code, int) and code else "no response", reason=reason,
                  latency_ms=latency if isinstance(latency, (int, float)) else None)
    except Exception as exc:
        event("X-WATCHER", "SELF_TEST", status="unavailable", reason=type(exc).__name__,
              http=getattr(exc, "status", None))


def recovery_interval(row):
    if row["pull_error"]:
        return 60
    if not row["last_hook"] or time.time() - row["last_hook"] > 86400:
        return 15
    return 60


async def recover_events(*, startup=False):
    """Only the pull feed advances since, atomically with enqueuing each page."""
    handle = config.TWITTRAPI_HANDLE
    try:
        with _store() as db:
            state = db.execute("SELECT * FROM monitor WHERE handle=?", (handle,)).fetchone()
            since = state["since"]
        async with aiohttp.ClientSession(timeout=aiohttp.ClientTimeout(total=12)) as session:
            for _ in range(10):
                async with session.get(f"{API}/events", params={"since": since, "limit": 100},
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
                    queued = sum(_queue(db, item, "recovery") == "queued" for item in items)
                    db.execute("UPDATE monitor SET since=?,last_pull=?,pull_error=NULL WHERE handle=?",
                               (cursor, int(time.time()), handle))
                if queued or startup or not state["last_pull"] or state["pull_error"]:
                    event("X-WATCHER", "RECOVERY", status="ok", queued=queued)
                if not page.get("hasMore") or cursor == since:
                    break
                since = cursor
        with _store() as db:
            state = db.execute("SELECT * FROM monitor WHERE handle=?", (handle,)).fetchone()
        return recovery_interval(state)
    except Exception as exc:
        reason = str(exc) if type(exc) is RuntimeError and re.fullmatch(r"HTTP \d+", str(exc)) else type(exc).__name__
        event("X-WATCHER", "RECOVERY", status="retry", reason=reason,
              next_action="check direct API key and Monitors plan; retry in 60s")
        try:
            with _store() as db:
                db.execute("UPDATE monitor SET pull_error=? WHERE handle=?", (reason, handle))
        except sqlite3.Error:
            pass
        return 60


async def _photo_file(session, url, index):
    """Only fetch X CDN photos, without redirects, cookies or API credentials."""
    if not PHOTO.fullmatch(url):
        return None
    try:
        async with session.get(url, allow_redirects=False) as response:
            if response.status != 200 or (response.content_length or 0) > MAX_PHOTO_BYTES:
                return None
            buf = io.BytesIO()
            async for chunk in response.content.iter_chunked(65536):
                if buf.tell() + len(chunk) > MAX_PHOTO_BYTES:
                    return None
                buf.write(chunk)
    except (aiohttp.ClientError, asyncio.TimeoutError, OSError):
        return None
    buf.seek(0)
    header = buf.read(12)
    if header.startswith(b"\xff\xd8\xff"):
        ext = "jpg"
    elif header.startswith(b"\x89PNG\r\n\x1a\n"):
        ext = "png"
    elif header.startswith(b"RIFF") and header[8:] == b"WEBP":
        ext = "webp"
    else:
        return None
    buf.seek(0)
    return discord.File(buf, filename=f"photo-{index}.{ext}")


def _smaller_photo(url):
    """Ask the same CDN for a smaller rendition after timeouts or oversized responses."""
    path, _, query = url.partition("?")
    fmt = parse_qs(query).get("format", [""])[0]
    if fmt not in ("jpg", "png", "webp"):
        fmt = "jpg"
    return path + "?format=" + fmt + "&name=medium"


async def _check_preview(bot, row):
    """Repair only the original alert. Never resend or replace its buttons."""
    photos = [u for u in json.loads(row["photos"]) if isinstance(u, str) and PHOTO.fullmatch(u)]
    if not photos:
        return "no_media"
    cid = int(row["channel"] or config.TWEET_WATCHER_CHANNEL_ID)
    channel = bot.get_channel(cid) or await bot.fetch_channel(cid)
    mid = int(row["message"])
    visible = 0
    try:
        message = await channel.fetch_message(mid)
    except discord.Forbidden:
        # Read Message History may be denied even when editing our own post works.
        message = channel.get_partial_message(mid)
    else:
        if message.attachments:
            return "attached"
        if any(e.video.url for e in message.embeds):
            return "native_video"
        visible = sum(bool(e.image.url or e.thumbnail.url) for e in message.embeds)
        if visible >= len(photos):
            return "native_image"

    async def download(session, url, index):
        file = await _photo_file(session, url, index)
        if not file and row["attempts"] > 0:
            return await _photo_file(session, _smaller_photo(url), index)
        return file

    async with aiohttp.ClientSession(timeout=aiohttp.ClientTimeout(total=5),
                                     cookie_jar=aiohttp.DummyCookieJar()) as session:
        results = await asyncio.gather(*(download(session, u, i) for i, u in enumerate(photos, 1)))
    files = [file for file in results if file]
    # Bracket the same link on fallback to prevent a late duplicate X card.
    # Never rewrite the view: someone may have incremented the counter.
    url = f"https://x.com/{row['handle']}/status/{row['tweet']}"
    edit = {"allowed_mentions": discord.AllowedMentions.none()}
    if hasattr(message, "content"):
        match = re.match(r"^<@&[0-9]+>\n", message.content)
        prefix = match.group() if match else ""
        edit["content"] = f"{prefix}<{url}>"
    try:
        if len(files) < len(photos) and row["attempts"] == 0:
            raise TimeoutError("retry incomplete photo download")
        if visible and visible >= len(files):
            return "kept_native_partial"
        if files:
            try:
                await message.edit(attachments=files, embeds=[], **edit)
                return f"attached_{len(files)}_of_{len(photos)}"
            except discord.HTTPException as exc:
                if exc.status not in (403, 413) and exc.code != 40005:
                    raise
                event("X-WATCHER", "PHOTOS", status="upload_rejected", http=exc.status,
                      next_action="check Attach Files permission and upload limit")
        # Last resort if the CDN or upload failed: let Discord fetch the image.
        if visible:
            return "kept_native_partial"
        await message.edit(embed=discord.Embed().set_image(url=photos[0]), **edit)
        return "image_embed"
    finally:
        for file in files:
            file.close()


async def check_pending_preview(bot):
    """Single independent worker. A failed edit cannot trigger another ping."""
    try:
        with _store() as db:
            row = db.execute("""SELECT * FROM preview_jobs JOIN alerts USING(tweet)
                WHERE handle=? AND done=1 AND message IS NOT NULL AND due<=?
                ORDER BY due LIMIT 1""", (config.TWITTRAPI_HANDLE, int(time.time()))).fetchone()
        if not row:
            return
        try:
            result = await _check_preview(bot, row)
        except Exception as exc:
            retry = row["attempts"] < 2 and not isinstance(exc, (discord.NotFound, discord.Forbidden))
            event("X-WATCHER", "PREVIEW", status="retry" if retry else "link_only",
                  tweet=row["tweet"], error=type(exc).__name__, http=getattr(exc, "status", None))
            if retry:
                with _store() as db:
                    db.execute("UPDATE preview_jobs SET attempts=attempts+1, due=? WHERE tweet=?",
                               (int(time.time()) + 10 * (row["attempts"] + 1), row["tweet"]))
                return
        else:
            event("X-WATCHER", "PREVIEW", status=result, tweet=row["tweet"])
        with _store() as db:
            db.execute("DELETE FROM preview_jobs WHERE tweet=?", (row["tweet"],))
    except sqlite3.Error as exc:
        event("X-WATCHER", "PREVIEW", status="storage_retry", error=type(exc).__name__)


async def _deliver(bot, row):
    import engagement

    tid, handle = row["tweet"], row["handle"]
    url = f"https://x.com/{handle}/status/{tid}"
    mid = row["message"]
    if not mid:
        channel_id = config.TWEET_WATCHER_CHANNEL_ID
        channel = bot.get_channel(channel_id) or await bot.fetch_channel(channel_id)
        role = config.TWEET_WATCHER_ROLE_ID
        prefix = f"<@&{role}>\n" if role else ""
        sent = await bot.safe_send(channel, content=prefix + url, view=TweetEngageView())
        mid = str(sent.id)
        # If engagement storage is down, retry the mapping, not the role ping.
        with _store() as db:
            db.execute("UPDATE alerts SET message=? WHERE tweet=?", (mid, tid))
            db.execute("UPDATE preview_jobs SET channel=?, due=? WHERE tweet=?",
                       (str(channel_id), int(time.time()) + PREVIEW_GRACE, tid))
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
            row = db.execute("""SELECT * FROM alerts
                WHERE handle=? AND done=0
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
    pull = (f"{last(row['last_pull'])} · every {recovery_interval(row)}s"
            if config.TWITTRAPI_API_KEY else "off")
    rejection = ""
    if _last_rejection:
        stamp, detail, status = _last_rejection
        if stamp > (row["last_hook"] or 0):
            rejection = f"Last rejection: HTTP {status} · {detail} · {last(stamp)}\n"
    return (f"TwittrAPI · @{config.TWITTRAPI_HANDLE} · pending: {pending}\n"
            f"Last signed webhook (includes tests): {hook}\n"
            f"{rejection}Last successful recovery check: {pull}\n"
            f"Recovery error: {row['pull_error'] or 'none'}")

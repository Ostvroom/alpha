"""Offline monitor tests: no X or Discord calls and no production database."""
import base64
import hashlib
import hmac
import json
import sqlite3
import tempfile
import time
import unittest
from contextlib import closing
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import AsyncMock, MagicMock, patch

from aiohttp.test_utils import TestClient, TestServer

import engagement
from trackers import twittrapi as tw


def tweet(tid="123", username="V3LCOR3"):
    return {"event": "tweet", "id": "99", "tweetId": tid,
            "tweetCreatedAt": "2026-12-20T14:00:00Z", "monitoredUserId": "44",
            "tweet": {"id": tid, "author": {"id": "44", "username": username}}}


def webhook(item, *, kind="tweet", age=0, key="secret"):
    raw = json.dumps(item).encode()
    ts = str(int(time.time()) - age)
    sig = hmac.new(key.encode(), ts.encode() + b"." + raw, hashlib.sha256).hexdigest()
    return tw.receive({"X-TwittrAPI-Signature": f"t={ts},v1={sig}",
                       "X-TwittrAPI-Event": kind}, raw)


def page(items, cursor, more=False):
    result = MagicMock()
    result.__aenter__.return_value.status = 200
    result.__aenter__.return_value.json = AsyncMock(
        return_value={"data": items, "nextSince": cursor, "hasMore": more})
    return result


def repost(*urls):
    item = tweet()
    item["tweet"]["retweetOf"] = {
        "id": "77", "author": {"username": "0xRohitz"},
        "text": "Why should you hold? @everyone <@&123456789012345678>",
        "media": [{"type": "photo", "url": url} for url in urls],
    }
    return item


def quote(*urls):
    item = tweet()
    item["tweet"]["text"] = "Big win for the crew"
    item["tweet"]["quoted"] = {
        "id": "77", "author": {"username": "0xRohitz"},
        "text": "Original prize post",
        "media": [{"type": "photo", "url": url} for url in urls],
    }
    return item


PNG = base64.b64decode("iVBORw0KGgoAAAANSUhEUgAAAAEAAAABCAQAAAC1HAwCAAAAC0lEQVR42mNk"
                       "+A8AAQUBAScY42YAAAAASUVORK5CYII=")


def image_response(data=PNG):
    async def chunks(size):
        yield data[:5]
        yield data[5:]
    result = MagicMock()
    response = result.__aenter__.return_value = MagicMock()
    response.status = 200
    response.content_length = len(data)
    response.content.iter_chunked.side_effect = chunks
    return result


class MonitorTest(unittest.IsolatedAsyncioTestCase):
    def setUp(self):
        temp = tempfile.TemporaryDirectory()
        self.addCleanup(temp.cleanup)
        self.addCleanup(patch.stopall)
        patch.object(tw, "DB", Path(temp.name) / "test.db").start()
        patch.object(tw, "_last_rejection", None).start()
        patch.object(tw.database, "get_tweet_watcher_state",
                     return_value={"last_seen_tweet_id": "100"}).start()
        patch.multiple(tw.config, TWITTRAPI_WEBHOOK_SECRET="secret", TWITTRAPI_API_KEY="test",
                       TWITTRAPI_HANDLE="v3lcor3", TWEET_WATCHER_ENABLED=True,
                       TWEET_WATCHER_CHANNEL_ID=15, TWEET_WATCHER_ROLE_ID=17).start()
        self.register = patch.object(engagement, "register_tweet_post").start()
        self.lookup = patch.object(engagement, "get_tweet_for_message", return_value=True).start()
        self.bot = MagicMock()
        self.bot.safe_send = AsyncMock(return_value=SimpleNamespace(id=88))

        self.channel = self.bot.get_channel.return_value
        self.message = SimpleNamespace(
            content="<@&17>\nhttps://x.com/v3lcor3/status/123",
            embeds=[], attachments=[], edit=AsyncMock())
        self.channel.fetch_message = AsyncMock(return_value=self.message)

    async def check_now(self):
        with tw._store() as db:
            db.execute("UPDATE preview_jobs SET due=0")
        await tw.check_pending_preview(self.bot)

    def assert_one_link(self):
        self.bot.safe_send.assert_awaited_once()
        kwargs = self.bot.safe_send.await_args.kwargs
        self.assertEqual(set(kwargs), {"content", "view"})
        self.assertEqual(kwargs["content"], "<@&17>\nhttps://x.com/v3lcor3/status/123")
        self.assertEqual(len(kwargs["view"].children), 2)
        self.register.assert_called_once_with(88, "123", "v3lcor3", "https://x.com/v3lcor3/status/123")

    async def test_quote_uses_one_link_and_falls_back_to_gallery_without_reping(self):
        item = quote("https://pbs.twimg.com/media/quoted.png")
        item["tweet"]["text"] += " https://x.com/other/status/99 @everyone"
        item["tweet"]["media"] = [{"type": "photo", "url": "https://pbs.twimg.com/media/own.png"}]
        self.assertEqual(webhook(item), 204)
        self.assertEqual(webhook(item), 204)
        self.message.embeds = [tw.discord.Embed(description="text only")]
        with patch.object(tw.aiohttp, "ClientSession") as session:
            get = session.return_value.__aenter__.return_value.get = MagicMock()
            get.side_effect = [image_response(), image_response()]
            await tw.deliver_pending(self.bot)
            await tw.check_pending_preview(self.bot)
            self.channel.fetch_message.assert_not_awaited()
            session.assert_not_called()
            await self.check_now()
            await self.check_now()
            self.assertEqual([c.args[0] for c in get.call_args_list],
                             ["https://pbs.twimg.com/media/own.png", "https://pbs.twimg.com/media/quoted.png"])
            self.assertTrue(all(c.kwargs["allow_redirects"] is False for c in get.call_args_list))
        self.assert_one_link()
        self.channel.fetch_message.assert_awaited_once_with(88)
        self.message.edit.assert_awaited_once()
        kwargs = self.message.edit.await_args.kwargs
        self.assertEqual(kwargs["content"], "<@&17>\n<https://x.com/v3lcor3/status/123>")
        self.assertEqual(kwargs["embeds"], [])
        self.assertEqual(kwargs["allowed_mentions"].to_dict()["parse"], [])
        self.assertNotIn("view", kwargs)
        self.assertEqual([f.fp.read() for f in kwargs["attachments"]], [PNG, PNG])

    async def test_repost_uses_monitored_link_and_preserves_native_image(self):
        url = "https://pbs.twimg.com/media/original.png"
        webhook(repost(url))
        self.message.embeds = [tw.discord.Embed().set_image(url=url)]
        await tw.deliver_pending(self.bot)
        with patch.object(tw.aiohttp, "ClientSession") as session:
            await self.check_now()
            session.assert_not_called()
        self.channel.fetch_message.assert_awaited_once_with(88)
        self.message.edit.assert_not_awaited()
        self.assert_one_link()

    async def test_original_video_preview_preserved(self):
        url = "https://pbs.twimg.com/ext_tw_video_thumb/123/pu/img/poster.jpg"
        item = tweet()
        item["tweet"]["media"] = [{"type": "video", "previewUrl": url}]
        webhook(item)
        self.message.embeds = [tw.discord.Embed.from_dict({
            "video": {"url": "https://example.org/movie.mp4"}, "thumbnail": {"url": url}})]
        await tw.deliver_pending(self.bot)
        await self.check_now()
        self.channel.fetch_message.assert_awaited_once_with(88)
        self.message.edit.assert_not_awaited()
        self.assert_one_link()

    async def test_original_photo_repair_serializes_discord_upload(self):
        from discord.http import handle_message_parameters
        item = tweet()
        item["tweet"]["media"] = [{"type": "photo", "url": "https://pbs.twimg.com/media/original.png"}]
        webhook(item)
        payloads = []

        async def serialize(**kwargs):
            with handle_message_parameters(**kwargs) as params:
                payload = json.loads(params.multipart[0]["value"])
                payloads.append((payload, params.multipart[1]["value"].read()))

        self.message.edit.side_effect = serialize
        await tw.deliver_pending(self.bot)
        with patch.object(tw.aiohttp, "ClientSession") as session:
            session.return_value.__aenter__.return_value.get = MagicMock(return_value=image_response())
            await self.check_now()
        self.assert_one_link()
        self.assertEqual(len(payloads), 1)
        payload, image = payloads[0]
        self.assertEqual(image, PNG)
        self.assertEqual(payload["attachments"][0]["filename"], "photo-1.png")
        self.assertNotIn("components", payload)
        self.assertEqual(payload["allowed_mentions"]["parse"], [])

    async def test_recovery_repost_of_quote_upload_rejected_uses_image_embed(self):
        url = "https://pbs.twimg.com/media/nested.png"
        item = repost()
        item["tweet"]["retweetOf"]["quoted"] = quote(url)["tweet"]["quoted"]
        self.message.edit.side_effect = [
            tw.discord.Forbidden(SimpleNamespace(status=403, reason="Forbidden"), "missing permission"), None]
        with patch.object(tw.aiohttp, "ClientSession") as session:
            get = session.return_value.__aenter__.return_value.get = MagicMock()
            get.side_effect = [page([item], "99"), image_response()]
            await tw.recover_events()
            await tw.deliver_pending(self.bot)
            await self.check_now()
            get.assert_called_with(url, allow_redirects=False)
        self.assert_one_link()
        self.assertEqual(self.message.edit.await_count, 2)
        embed = self.message.edit.await_args.kwargs["embed"]
        self.assertEqual(embed.image.url, url)
        self.assertFalse(embed.description)

    async def test_slow_invalid_or_oversize_images_retry_without_resending(self):
        url = "https://pbs.twimg.com/media/test.png"
        webhook(quote(url))
        await tw.deliver_pending(self.bot)
        with patch.object(tw.aiohttp, "ClientSession") as session:
            get = session.return_value.__aenter__.return_value.get = MagicMock()
            get.side_effect = [TimeoutError(), image_response()]
            await self.check_now()
            self.message.edit.assert_not_awaited()
            await tw.deliver_pending(self.bot)
            await self.check_now()
            self.assertEqual(get.call_count, 2)
            get.side_effect = [image_response(b"html"), image_response()]
            with patch.object(tw, "MAX_PHOTO_BYTES", 32):
                self.assertIsNone(await tw._photo_file(session.return_value.__aenter__.return_value, url, 1))
                self.assertIsNone(await tw._photo_file(session.return_value.__aenter__.return_value, url, 1))
        self.assert_one_link()
        self.message.edit.assert_awaited_once()

    async def test_missing_gallery_tries_smaller_images_without_removing_working_preview(self):
        item = quote("https://pbs.twimg.com/media/quote.jpg", "https://pbs.twimg.com/media/second.jpg")
        webhook(item)
        await tw.deliver_pending(self.bot)
        self.message.embeds = [tw.discord.Embed().set_image(url="https://pbs.twimg.com/media/quote.jpg")]
        with patch.object(tw.aiohttp, "ClientSession") as session:
            get = session.return_value.__aenter__.return_value.get = MagicMock(side_effect=TimeoutError())
            await self.check_now()
            await self.check_now()
            self.assertTrue(any("name=medium" in c.args[0] for c in get.call_args_list))
        self.assert_one_link()
        self.message.edit.assert_not_awaited()

    async def test_deleted_alert_does_not_trigger_a_repost(self):
        webhook(quote("https://pbs.twimg.com/media/quote.jpg"))
        await tw.deliver_pending(self.bot)
        self.channel.fetch_message.side_effect = tw.discord.NotFound(
            SimpleNamespace(status=404, reason="Not Found"), "deleted")
        await self.check_now()
        await self.check_now()
        await tw.deliver_pending(self.bot)
        self.assert_one_link()
        self.channel.fetch_message.assert_awaited_once()

    async def test_no_photo_uses_monitored_link_without_download(self):
        webhook(repost("https://pbs.twimg.com@other.example/media/test.png"))
        with patch.object(tw.aiohttp, "ClientSession") as session:
            await tw.deliver_pending(self.bot)
            await self.check_now()
            session.assert_not_called()
        self.channel.fetch_message.assert_not_awaited()
        self.assert_one_link()

    async def test_legacy_queue_keeps_only_unsent_media(self):
        with closing(sqlite3.connect(tw.DB)) as db, db:
            db.execute("CREATE TABLE reposts (tweet TEXT PRIMARY KEY, original TEXT NOT NULL, "
                       "author TEXT NOT NULL, body TEXT NOT NULL, photos TEXT NOT NULL)")
            db.execute("CREATE TABLE alerts (tweet TEXT PRIMARY KEY, done INTEGER)")
            db.executemany("INSERT INTO alerts VALUES (?,?)", [("old", 1), ("pending", 0)])
            photos = json.dumps(["https://pbs.twimg.com/media/old.png"])
            for tid in ("old", "pending"):
                db.execute("INSERT INTO reposts VALUES (?, '77', '0xRohitz', 'Old post', ?)", (tid, photos))
        with tw._store() as db:
            rows = db.execute("SELECT tweet,photos FROM preview_jobs").fetchall()
        self.assertEqual([tuple(r) for r in rows], [("pending", photos)])

    def test_gallery_is_bounded_and_deduplicated(self):
        urls = [f"https://pbs.twimg.com/media/pic_{i}?format=png&name=large" for i in range(5)]
        item = repost("https://pbs.twimg.com.evil.example/media/fake.jpg", urls[0], *urls)
        self.assertEqual(tw._preview_urls(item["tweet"]), urls[:4])

    async def test_http_chunked_signed_test_and_rejections(self):
        raw = b'{"event": "test"}'
        ts = str(int(time.time()))
        sig = hmac.new(b"secret", ts.encode() + b"." + raw, hashlib.sha256).hexdigest()
        headers = {"X-TwittrAPI-Signature": f"t={ts},v1={sig}", "X-TwittrAPI-Event": "test"}
        path = "/hooks/twittrapi"
        async with TestClient(TestServer(tw.http_app())) as client:
            self.assertEqual((await client.get("/")).status, 200)
            self.assertEqual((await client.post(path, data=raw)).status, 401)
            self.assertIn("missing signature", tw.health())
            bad = await client.post(path, data=raw + b" ", headers=headers)
            self.assertEqual(bad.status, 401)
            self.assertIn("signature mismatch", tw.health())
            self.assertNotIn(sig, tw.health())
            good = await client.post(path, data=raw, headers=headers, chunked=True)
            self.assertEqual(good.status, 204)
            self.assertNotIn("Last rejection", tw.health())
            self.assertEqual((await client.post(path + "/", data=raw, headers=headers)).status, 204)
        await tw.deliver_pending(self.bot)
        self.bot.safe_send.assert_not_awaited()

    @patch.dict(tw.os.environ, {"RENDER_EXTERNAL_HOSTNAME": "bot.onrender.com"})
    async def test_delivery_check_scoped_silent_and_redacted(self):
        with patch.object(tw.aiohttp, "ClientSession") as session, patch.object(tw, "event") as log:
            client = session.return_value.__aenter__.return_value
            listing, result = MagicMock(), MagicMock()
            client.get = MagicMock(return_value=listing)
            client.post = MagicMock(return_value=result)
            other = {"id": 1, "url": "https://other.onrender.com/hooks/twittrapi"}
            ours = {"id": 2, "url": "https://bot.onrender.com/hooks/twittrapi", "secret": "hidden"}
            for response in (listing, result):
                response.__aenter__.return_value.raise_for_status = MagicMock()
            listing.__aenter__.return_value.json = AsyncMock(
                side_effect=[{"webhooks": [other]}, {"webhooks": [other, ours]}])
            result.__aenter__.return_value.json = AsyncMock(
                return_value={"ok": False, "error": "timeout hidden"})
            await tw.check_delivery()
            client.post.assert_not_called()
            await tw.check_delivery()
            self.assertEqual(log.call_args.kwargs["reason"], "timeout")
            self.assertNotIn("hidden", str(log.call_args_list))
            self.assertEqual(webhook({}, kind="test"), 204)
            await tw.check_delivery()
            client.post.assert_called_once_with(f"{tw.API}/webhooks/2/test", json={}, allow_redirects=False)
            self.assertEqual(client.get.call_count, 2)
        await tw.deliver_pending(self.bot)
        self.bot.safe_send.assert_not_awaited()

    async def test_pull_cadence_and_error_backoff(self):
        with patch.object(tw.aiohttp, "ClientSession") as session:
            get = session.return_value.__aenter__.return_value.get = MagicMock()
            get.side_effect = [page([], None), page([], None), TimeoutError()]
            self.assertEqual(await tw.recover_events(), 15)
            self.assertEqual(webhook({}, kind="test"), 204)
            self.assertEqual(await tw.recover_events(), 60)
            self.assertEqual(await tw.recover_events(), 60)
            self.assertIn("TimeoutError", tw.health())

    async def test_signature_scope_and_test_event(self):
        self.assertEqual(webhook(tweet(), key="wrong"), 401)
        self.assertEqual(webhook(tweet(), age=700), 401)
        self.assertEqual(webhook(tweet(), kind="test"), 204)
        self.assertEqual(webhook(tweet(username="someone")), 204)
        self.assertEqual(webhook(tweet("99")), 204)
        self.assertEqual(webhook(tweet("123\n@everyone")), 400)
        await tw.deliver_pending(self.bot)
        self.bot.safe_send.assert_not_awaited()

    async def test_paged_recovery_and_duplicates(self):
        self.assertEqual(webhook(tweet()), 204)
        self.assertEqual(webhook(tweet()), 204)
        with patch.object(tw.aiohttp, "ClientSession") as session:
            get = session.return_value.__aenter__.return_value.get = MagicMock()
            get.side_effect = [page([tweet("122")], "98", True), page([tweet()], "99")]
            await tw.recover_events()
            self.assertEqual(get.call_args.kwargs["params"]["since"], "98")
        for _ in range(3):
            await tw.deliver_pending(self.bot)
        self.assertEqual(self.bot.safe_send.await_count, 2)
        self.assertEqual(self.bot.safe_send.await_args.kwargs["content"],
                         "<@&17>\nhttps://x.com/v3lcor3/status/123")
        self.assertEqual(len(self.bot.safe_send.await_args.kwargs["view"].children), 2)
        self.register.assert_called_with(88, "123", "v3lcor3", "https://x.com/v3lcor3/status/123")
        with tw._store() as db:
            self.assertEqual(db.execute("SELECT since FROM monitor").fetchone()[0], "99")
        self.assertIn("pending: 0", tw.health())

    async def test_retry_after_discord_or_index_failure(self):
        webhook(tweet())
        self.bot.safe_send.side_effect = [PermissionError(), SimpleNamespace(id=88)]
        self.lookup.side_effect = [None, True]
        for _ in range(3):
            with tw._store() as db:
                db.execute("UPDATE alerts SET retry_at=0")
            await tw.deliver_pending(self.bot)
        self.assertIn("pending: 0", tw.health())
        self.assertEqual(self.bot.safe_send.await_count, 2)
        self.assertEqual(self.register.call_count, 2)

    async def test_recovery_does_not_skip_failed_page(self):
        with patch.object(tw.aiohttp, "ClientSession") as session:
            get = session.return_value.__aenter__.return_value.get = MagicMock()
            get.side_effect = [page([tweet(), {"event": "tweet"}], "99")]
            await tw.recover_events()
        with tw._store() as db:
            self.assertNotEqual(db.execute("SELECT since FROM monitor").fetchone()[0], "99")
            self.assertEqual(db.execute("SELECT count(*) FROM alerts").fetchone()[0], 0)
        self.assertIn("KeyError", tw.health())

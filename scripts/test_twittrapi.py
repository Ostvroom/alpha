"""Offline monitor tests: no X or Discord calls and no production database."""
import hashlib
import hmac
import json
import tempfile
import time
import unittest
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

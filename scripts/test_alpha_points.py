"""Offline checks: Alpha reporting must not change the shared points ledger."""
import tempfile
import unittest
import sqlite3
from contextlib import closing
from datetime import datetime, timedelta, timezone
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import AsyncMock, patch

import alpha_ping
import engagement
import staking_help
from engagement_commands import EngagementCommands


class AlphaPointsTest(unittest.IsolatedAsyncioTestCase):
    def setUp(self):
        temp = tempfile.TemporaryDirectory()
        self.addCleanup(temp.cleanup)
        self.addCleanup(patch.stopall)
        patch.multiple(alpha_ping, DB_PATH=Path(temp.name) / "stats.db",
                       SCORE_COOK=1, SCORE_SKIP=-1).start()
        patch.multiple(engagement, DB_PATH=str(Path(temp.name) / "points.db"),
                       GLOBAL_DAILY_CAP=10000, CALL_POINTS=25, CALL_DAILY_CAP=1000,
                       COOK_RECEIVED_POINTS=5, COOK_RECEIVED_DAILY_CAP=1000,
                       SKIP_RECEIVED_POINTS=-3, VOTE_CAST_POINTS=3,
                       VOTE_CAST_DAILY_CAP=1000).start()
        patch.object(engagement, "queue_staking_score_sync").start()
        patch.object(engagement, "queue_log_entry").start()
        self.lookup = patch.object(staking_help, "fetch_account", new_callable=AsyncMock).start()
        self.lookup.return_value = {"linked": True, "alpha": {"verifiedPosts": 0}}
        alpha_ping.init_alpha_tables()
        engagement.init_db()

    def post(self, message, poster, kind="alpha", guild=1):
        alpha_ping.save_alpha_post(guild, 9, message, poster, "description", kind)
        self.assertTrue(engagement.award_call_posted(poster, kind, message)[0])
        return alpha_ping.get_post_by_message(message)

    def vote(self, post, voter, vote):
        alpha_ping.cast_vote(post["id"], voter, vote, post["poster_id"], post["guild_id"], post["kind"])
        engagement.award_vote_cast(voter, post["id"], vote)
        engagement.award_vote_received(post["poster_id"], post["id"], voter, vote)

    def test_separates_guild_and_kind_even_when_event_labels_match(self):
        self.vote(self.post(10, 7), 8, "skip")
        self.vote(self.post(11, 8), 7, "cook")
        self.vote(self.post(12, 7, "meme"), 8, "cook")
        self.vote(self.post(13, 8, "meme"), 7, "cook")
        self.vote(self.post(14, 7, guild=2), 8, "cook")
        self.vote(self.post(15, 8, guild=2), 7, "cook")
        for category in ("message_activity", "x_engage"):
            engagement.award(7, category, 10, event_id=category)
        before = engagement.get_total_points(7)
        stats = engagement.get_alpha_breakdown(1, 7)
        self.assertEqual(stats["points"], {"alpha_call": 25, "vote_cast": 3, "call_vote_received": -3})
        self.assertEqual((stats["total"], stats["score"], stats["calls"]), (25, -1, 1))
        self.assertEqual((stats["weekly_points"], stats["weekly_score"], stats["weekly_calls"]), (25, -1, 0))
        self.assertEqual(stats["best"]["message_id"], 10)
        self.assertGreater(before, 25)
        self.assertEqual(engagement.get_user_breakdown(7)["total"], before)

    def test_vote_change_affects_score_but_does_not_repay_points(self):
        post = self.post(21, 7)
        self.vote(post, 8, "cook")
        self.vote(post, 8, "skip")
        stats = engagement.get_alpha_breakdown(1, 7)
        self.assertEqual((stats["score"], stats["cook"], stats["skip"]), (-1, 0, 1))
        self.assertEqual(stats["total"], 30)
        self.assertEqual(engagement.get_alpha_breakdown(1, 8)["total"], 3)

    async def test_member_option_and_no_alpha_activity(self):
        target = SimpleNamespace(id=7, mention="<@7>", display_avatar=SimpleNamespace(url="https://example.org/a.png"))
        ctx = SimpleNamespace(guild=SimpleNamespace(id=1), author=target, defer=AsyncMock(), send=AsyncMock())
        cog = EngagementCommands(None)
        self.post(45, 7, "meme")
        await cog.points.callback(cog, ctx)
        embed = ctx.send.await_args.kwargs["embed"]
        self.assertEqual(embed.fields[0].value, "**+0**")
        self.assertIn("Unranked", embed.fields[1].value)
        self.assertIn("**0 $V3**", embed.fields[2].value)
        self.assertIn("No Alpha calls", embed.fields[3].value)
        self.vote(self.post(46, 7), 8, "cook")
        self.lookup.return_value = {
            "linked": True, "balance": 123456, "balanceLocked": True,
            "alpha": {"verifiedPosts": 4, "claimedMilestones": [10]},
        }
        ctx.author = SimpleNamespace(id=8)
        await cog.points.callback(cog, ctx, member=target)
        self.lookup.assert_awaited_with(7)
        embed = ctx.send.await_args.kwargs["embed"]
        self.assertEqual(embed.description, "<@7>")
        self.assertEqual([(f.name, f.value, f.inline) for f in embed.fields[:2]], [
            ("Alpha Score", "**+1**", True), ("Rank", "**#1**", True),
        ])
        self.assertFalse(embed.fields[2].inline)
        self.assertIn("**200 $V3**", embed.fields[2].value)
        self.assertIn("**4** credited posts", embed.fields[2].value)
        self.assertIn("Calls tracked: **1**", embed.fields[3].value)
        self.assertIn("Approval rate: **100%**", embed.fields[3].value)
        self.assertIn("This week", embed.fields[4].name)
        self.assertIn("channels/1/9/46", embed.fields[-1].value)
        for unrelated in ("Meme", "Chat", "X engagement", "Daily cap", " pts", "Points:", "123456", "123,456", "Locked"):
            self.assertNotIn(unrelated, str(embed.to_dict()))

    async def test_legacy_rewards_without_local_calls_and_no_double_counting(self):
        target = SimpleNamespace(id=7, mention="<@7>", display_avatar=SimpleNamespace(url="https://example.org/a.png"))
        ctx = SimpleNamespace(guild=SimpleNamespace(id=1), author=target, defer=AsyncMock(), send=AsyncMock())
        cog = EngagementCommands(None)
        self.lookup.return_value = {"linked": True, "alpha": {"verifiedPosts": 12}}
        for _ in range(2):
            await cog.points.callback(cog, ctx)
            embed = ctx.send.await_args.kwargs["embed"]
            self.assertIn("**600 $V3**", embed.fields[2].value)
            self.assertIn("No Alpha calls tracked", embed.fields[3].value)
        self.assertEqual(engagement.get_total_points(7), 0)
        engagement.queue_staking_score_sync.assert_not_called()

    async def test_staking_lookup_does_not_guess_from_local_points(self):
        from engagement_commands import _alpha_rewards
        self.vote(self.post(101, 7), 8, "cook")
        self.assertIn("**0 $V3**", await _alpha_rewards(7))
        self.lookup.return_value = {"linked": True, "alpha": {"verifiedPosts": 2, "postRewardsXp": 150}}
        self.assertIn("**150 $V3**", await _alpha_rewards(7))
        self.lookup.return_value = {"linked": False}
        self.assertIn("Link Discord", await _alpha_rewards(7))
        for alpha in (None, {}, {"verifiedPosts": -1}, {"verifiedPosts": True}, {"verifiedPosts": "4"}):
            self.lookup.return_value = {"linked": True, "alpha": alpha}
            self.assertIn("unavailable", await _alpha_rewards(7))
        self.lookup.side_effect = TimeoutError()
        self.assertIn("unavailable", await _alpha_rewards(7))

    async def test_two_distinct_good_calls_qualify_once(self):
        alpha_ping.save_alpha_post(1, 9, 99, 7, "new call")
        post = alpha_ping.get_post_by_message(99)
        self.assertEqual(post["reward_verified"], 0)
        self.assertEqual(alpha_ping.get_weekly_poster_score(1, 7)[1], 0)
        self.assertEqual(alpha_ping.cast_vote(post["id"], 7, "cook", 7, 1), "self_vote")
        self.assertEqual(alpha_ping.cast_vote(post["id"], 8, "cook", 7, 1), "new")
        self.assertEqual(alpha_ping.cast_vote(post["id"], 8, "cook", 7, 1), "already_same")
        self.assertEqual(alpha_ping.get_post_by_message(99)["reward_verified"], 0)
        self.assertEqual(alpha_ping.cast_vote(post["id"], 9, "skip", 7, 1), "new")
        self.assertEqual(alpha_ping.get_post_by_message(99)["reward_verified"], 0)
        self.assertEqual(alpha_ping.cast_vote(post["id"], 9, "cook", 7, 1), "changed")
        qualified = alpha_ping.get_post_by_message(99)
        self.assertEqual(qualified["reward_verified"], 1)
        self.assertEqual(alpha_ping.get_weekly_poster_score(1, 7)[1], 1)

        member = SimpleNamespace(id=7)
        guild = SimpleNamespace(get_member=lambda uid: member)
        bot = SimpleNamespace(get_guild=lambda gid: guild)
        with patch.object(engagement, "award_call_posted", return_value=(True, "ok", 25)) as award:
            self.assertTrue(await alpha_ping.award_qualified_post(bot, qualified))
            self.assertFalse(await alpha_ping.award_qualified_post(bot, alpha_ping.get_post_by_message(99)))
            award.assert_called_once()
        self.assertEqual(len(alpha_ping.pending_verified_post_awards()), 0)
        alpha_ping.cast_vote(post["id"], 9, "skip", 7, 1)
        self.assertEqual(alpha_ping.get_weekly_poster_score(1, 7)[1], 1)

    def test_existing_calls_keep_their_paid_baseline(self):
        with closing(sqlite3.connect(alpha_ping.DB_PATH)) as conn, conn:
            conn.execute("DROP TABLE alpha_posts")
            conn.execute(
                "CREATE TABLE alpha_posts (id INTEGER PRIMARY KEY, guild_id INTEGER NOT NULL, "
                "channel_id INTEGER NOT NULL, message_id INTEGER NOT NULL UNIQUE, "
                "poster_id INTEGER NOT NULL, content TEXT NOT NULL, handle TEXT, "
                "kind TEXT NOT NULL DEFAULT 'alpha', posted_at TEXT NOT NULL)"
            )
            conn.execute(
                "INSERT INTO alpha_posts (guild_id,channel_id,message_id,poster_id,content,kind,posted_at) "
                "VALUES (1,9,101,7,'old call','alpha',?)",
                (alpha_ping.datetime.now(alpha_ping.timezone.utc).isoformat(),),
            )
        alpha_ping.init_alpha_tables()
        old = alpha_ping.get_post_by_message(101)
        self.assertEqual((old["reward_verified"], old["posting_award_done"]), (1, 1))
        self.assertEqual(alpha_ping.get_weekly_poster_score(1, 7)[1], 1)

    def test_qualification_counts_in_vote_week(self):
        alpha_ping.save_alpha_post(1, 9, 102, 7, "earlier call")
        post = alpha_ping.get_post_by_message(102)
        with closing(sqlite3.connect(alpha_ping.DB_PATH)) as conn, conn:
            conn.execute(
                "UPDATE alpha_posts SET posted_at=? WHERE id=?",
                ((datetime.now(timezone.utc) - timedelta(days=8)).isoformat(), post["id"]),
            )
        alpha_ping.cast_vote(post["id"], 8, "cook", 7, 1)
        alpha_ping.cast_vote(post["id"], 9, "cook", 7, 1)
        self.assertEqual(alpha_ping.get_weekly_poster_score(1, 7)[1], 1)

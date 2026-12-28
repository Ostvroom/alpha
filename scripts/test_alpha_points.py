"""Offline checks: Alpha reporting must not change the shared points ledger."""
import tempfile
import unittest
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import AsyncMock, patch

import alpha_ping
import engagement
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
        self.assertEqual((stats["weekly_points"], stats["weekly_score"], stats["weekly_calls"]), (25, -1, 1))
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
        self.assertEqual(embed.fields[0].value, "**0**")
        self.assertIn("Unranked", embed.fields[2].value)
        self.assertIn("No Alpha calls", embed.fields[4].value)
        self.post(46, 7)
        ctx.author = SimpleNamespace(id=8)
        await cog.points.callback(cog, ctx, member=target)
        embed = ctx.send.await_args.kwargs["embed"]
        self.assertEqual(embed.description, "<@7>")
        self.assertEqual(embed.fields[0].value, "**25**")
        self.assertIn("channels/1/9/46", embed.fields[-1].value)
        for unrelated in ("Meme", "Chat", "X engagement", "Daily cap"):
            self.assertNotIn(unrelated, str(embed.to_dict()))

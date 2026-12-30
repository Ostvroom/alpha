"""Offline checks for safe, question-specific staking support."""

import unittest
from types import SimpleNamespace

from staking_help import StakingHelp, answer_embed, clean_question, common_answer, explain_question


class FakeCompletions:
    def __init__(self):
        self.request = None

    async def create(self, **kwargs):
        self.request = kwargs
        return SimpleNamespace(choices=[SimpleNamespace(message=SimpleNamespace(
            content="Your best score keeps the card unlocked; only future earnings get the claimed boost."
        ))])


class StakingHelpTests(unittest.IsolatedAsyncioTestCase):
    def test_free_text_slash_command_is_registered(self):
        commands = {command.name for command in StakingHelp(None).get_app_commands()}
        self.assertIn("ask-staking", commands)
        self.assertIn("staking-me", commands)

    async def test_open_question_uses_public_rules_without_identifiers(self):
        completions = FakeCompletions()
        client = SimpleNamespace(chat=SimpleNamespace(completions=completions))
        answer = await explain_question(
            "Will my Alpha boost count old points for 0x" + "a" * 40 + "? email me@x.org",
            client,
        )
        self.assertIn("future earnings", answer)
        prompt = str(completions.request["messages"])
        self.assertIn("best recorded score", prompt)
        self.assertNotIn("0x" + "a" * 40, prompt)
        self.assertNotIn("me@x.org", prompt)

    async def test_fallback_answers_actual_question(self):
        cog = StakingHelp(None)
        cog._ai_client = None
        embed = await cog._answer("Does my Alpha boost multiply points earned before?")
        self.assertIn("future staking rewards only", embed.description)
        votes = await cog._answer("Do voters earn website $V3 points?")
        self.assertIn("separate Ping Bot Alpha points", votes.description)
        score_drop = await cog._answer(
            "If Skips lower my Alpha Score after I unlock a milestone, can I still claim its card later? "
            "How is that different from the $V3 earned for posting an Alpha?"
        )
        self.assertIn("available to claim later", score_drop.description)
        self.assertIn("two different members vote Good Call", score_drop.description)
        self.assertIn("50 $V3", score_drop.description)

    async def test_ai_outage_keeps_support_available(self):
        class FailingCompletions:
            async def create(self, **kwargs):
                raise TimeoutError("provider unavailable")

        cog = StakingHelp(None)
        cog._ai_client = SimpleNamespace(chat=SimpleNamespace(completions=FailingCompletions()))
        embed = await cog._answer("When do I get my first day of staking points?")
        self.assertIn("24-hour period", embed.description)
        self.assertGreater(cog._ai_pause_until, 0)

    async def test_secret_question_never_reaches_provider(self):
        cog = StakingHelp(None)
        cog._ai_client = SimpleNamespace(chat=SimpleNamespace(completions=FakeCompletions()))
        embed = await cog._answer("Can I share my seed phrase here?")
        self.assertIn("Never post a recovery phrase", embed.description)
        self.assertEqual(len(cog._ai_calls), 0)

    def test_public_reply_escapes_mentions_and_untrusted_links(self):
        embed = answer_embed("Hi @everyone visit https://example.org now")
        self.assertNotIn("https://example.org", embed.description)
        self.assertNotIn("@everyone", embed.description)
        self.assertEqual(clean_question("<@123456789012345678> my 0x" + "b" * 40), "my [wallet]")


if __name__ == "__main__":
    unittest.main()

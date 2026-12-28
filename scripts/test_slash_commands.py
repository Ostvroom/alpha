"""Offline Discord startup, permissions and command options. Run as a standalone script."""
import asyncio
import os
import sys
import tempfile
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import AsyncMock, MagicMock, patch

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))


async def verify():
    import discord
    from discord.ext import commands, tasks

    import alpha_ping
    import discord_bot
    import velcor_features

    bot = discord_bot.BlockBrainBot()
    guild = discord.Object(id=1052854063257096193)
    async with bot:
        with patch.object(bot.tree, "sync", new_callable=AsyncMock, return_value=[]) as sync, \
             patch.object(tasks.Loop, "start"), \
             patch.multiple(discord_bot.config, DISCORD_GUILD_ID=str(guild.id),
                            ENABLE_AUXILIARY_ALERT_FEEDS=False, ENABLE_WALLET_TRACKER_FEATURE=False,
                            ENABLE_LIVE_MINTS_FEATURE=False, ENABLE_BRAIN_SCAN_FEATURE=False):
            await bot.setup_hook()
            assert sync.await_count == 2
        tree = {cmd.name: cmd for cmd in bot.tree.get_commands()}
        assert tree.keys() == {cmd.name for cmd in bot.tree.get_commands(guild=guild)}
        assert {"help", "ping", "alpha", "meme", "x_session_health", "points", "engagescore",
                "engageconfig", "engagelb", "claim_roles_panel", "batchrole", "test_welcome"} <= tree.keys()
        assert not {"testwallets", "add_hva", "daily_mints", "active_mints", "track_eth"} & tree.keys()
        assert not await bot.get_prefix(MagicMock())
        with patch.object(bot, "process_commands", new_callable=AsyncMock) as process, \
             patch("engagement.award_message") as award:
            msg = SimpleNamespace(author=SimpleNamespace(bot=False), content="!velcor3 ping")
            await bot.on_message(msg)
            process.assert_not_awaited()
            award.assert_called_once_with(msg)

        for cmd in tree.values():
            data = cmd.to_dict(bot.tree)
            assert 0 < len(data["description"]) <= 100, cmd.name
            if isinstance(bot.get_command(cmd.name), commands.HybridCommand):
                assert cmd.guild_only and cmd.binding is not None, cmd.name

        def options(name):
            return {opt["name"]: opt for opt in tree[name].to_dict(bot.tree)["options"]}

        assert options("batchrole")["file"]["type"] == discord.AppCommandOptionType.attachment.value
        assert options("meme")["contract"]["required"]
        assert not options("alpha")["image"]["required"]
        assert "description" in options("addpingrole")
        assert tree["x_session_health"].default_permissions.manage_guild
        ctx = MagicMock()
        ctx.channel.id = 123
        ctx.author.id = 222
        ctx.send = AsyncMock()
        ctx.defer = AsyncMock()
        ctx.permissions = discord.Permissions.none()
        for name, perm in [("batchrole", "administrator"), ("addpingrole", "administrator"),
                           ("engageconfig", "manage_guild"), ("pingroles", "manage_guild")]:
            command = bot.get_command(name)
            assert getattr(tree[name].default_permissions, perm)
            try:
                for check in command.checks:
                    check(ctx)
            except commands.MissingPermissions as exc:
                assert perm in exc.missing_permissions
            else:
                raise AssertionError(f"{name} did not check {perm}")

        role = SimpleNamespace(id=42, mention="<@&42>", name="Alpha")
        features = tree["batchrole"].binding
        member = SimpleNamespace(add_roles=AsyncMock())
        ctx.guild.get_member.return_value = member
        upload = SimpleNamespace(filename="users.txt", read=AsyncMock(return_value=b"111\n222\n"))
        await features.batchrole(ctx, role, file=upload)
        assert member.add_roles.await_count == 2
        with patch.object(velcor_features, "emoji_already_used", return_value=False), \
             patch.object(velcor_features, "save_ping_role") as save:
            await features.addpingrole(ctx, role=role, emoji="🎫", description="Alpha calls")
            save.assert_called_once_with(ctx.guild.id, role.id, role.name, "🎫", "Alpha calls")

        market = tree["meme"].binding
        ctx.send.reset_mock()
        ctx.defer.reset_mock()
        ctx.guild.get_role.return_value = role
        contract = "0x" + "1" * 40
        image = SimpleNamespace(url="https://example.org/file.jpg", content_type="image/jpeg")
        with patch.object(alpha_ping, "get_poster_score", return_value=(0, 0)), \
             patch.object(alpha_ping, "save_alpha_post") as save, \
             patch.object(alpha_ping, "build_alert_embed") as build, \
             patch("engagement.award_call_posted") as award:
            await market._post_alert(ctx, "meme", (123,), role.id, "", "test", image, contract)
            ctx.defer.assert_awaited_once()
            ctx.send.assert_awaited_once()
            assert ctx.send.await_args.args[0] == role.mention + "\n" + contract
            assert build.call_args.kwargs["image_url"] == image.url
            assert ctx.send.await_args.kwargs["allowed_mentions"].roles == [role]
            save.assert_called_once()
            award.assert_called_once()
            await market._post_alert(ctx, "meme", (999,), role.id, "", "test", image, contract)
            assert ctx.send.await_args.kwargs["ephemeral"]
            save.assert_called_once()
        print(f"Verified {len(tree)} Discord commands, no prefix dispatch, permissions, uploads and role alerts.")


if __name__ == "__main__":
    with tempfile.TemporaryDirectory() as directory:
        os.environ["DATA_DIR"] = directory
        os.environ["ENABLE_BRAIN_SCAN_FEATURE"] = "0"
        os.environ["ENABLE_WALLET_TRACKER_FEATURE"] = "0"
        os.environ["ENABLE_LIVE_MINTS_FEATURE"] = "0"
        asyncio.run(verify())

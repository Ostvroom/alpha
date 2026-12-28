"""Guild slash commands that keep discord.py Context and its permission checks."""
import discord
from discord.ext import commands


def community_command(*, name: str, description: str, **permissions: bool):
    def decorate(callback):
        if permissions:
            callback = commands.has_permissions(**permissions)(callback)
            callback = discord.app_commands.default_permissions(**permissions)(callback)
        callback = discord.app_commands.guild_only()(callback)
        callback = commands.guild_only()(callback)
        # HybridCommand adapts the slash interaction to Context. The bot does
        # not dispatch text commands or listen for a message prefix.
        return commands.hybrid_command(name=name, description=description)(callback)

    return decorate

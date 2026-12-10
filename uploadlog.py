"""Live upload status messages in a log channel. Each upload gets one message that is
edited as it moves through the stages and deleted shortly after it finishes.

Logging must never break an upload, so every Discord error here is swallowed and logged.
"""

import asyncio
import logging
import time
from datetime import datetime, timezone

import discord

log = logging.getLogger("walle.uploadlog")

STAGES = {
    "uploading": ("⬆️ Uploading to Roblox", discord.Color.blue()),
    "processing": ("⏳ Processing on Roblox", discord.Color.orange()),
    "moderation": ("🔍 Waiting for moderation", discord.Color.gold()),
    "approved": ("✅ Approved", discord.Color.green()),
    "rejected": ("❌ Rejected by moderation", discord.Color.red()),
    "failed": ("❌ Upload failed", discord.Color.red()),
}
FINAL = {"approved", "rejected", "failed"}


class UploadLog:
    def __init__(self, bot: discord.Client, db, channel_id: int, delete_after: float = 30):
        self.bot = bot
        self.channel_id = channel_id
        self.delete_after = delete_after
        self.entries = db.upload_logs  # {_id: message id, delete_at: epoch or None}
        self._channel = None
        self._retry_at = 0.0
        self._tasks: set[asyncio.Task] = set()  # keep references so timers aren't garbage collected

    async def _get_channel(self):
        if self._channel is None:
            if time.time() < self._retry_at:
                return None  # recently failed; don't hit the API again for a few minutes
            try:
                self._channel = self.bot.get_channel(self.channel_id) or await self.bot.fetch_channel(self.channel_id)
            except discord.HTTPException as exc:
                self._retry_at = time.time() + 300
                log.warning("Cannot access upload log channel %s (HTTP %s); check the bot's permissions", self.channel_id, exc.status)
                return None
        return self._channel

    @staticmethod
    def _embed(stage: str, info: dict) -> discord.Embed:
        title, color = STAGES[stage]
        e = discord.Embed(title=title, color=color, timestamp=datetime.now(timezone.utc))
        e.add_field(name="Name", value=str(info.get("name", "?"))[:100])
        e.add_field(name="Type", value=str(info.get("type", "?")))
        e.add_field(name="Requested access", value=str(info.get("access", "?")))
        if info.get("user_id"):
            e.add_field(name="Uploaded by", value=f"<@{info['user_id']}>")
        if info.get("asset_id"):
            aid = info["asset_id"]
            e.add_field(name="Asset ID", value=f"[{aid}](https://create.roblox.com/store/asset/{aid})")
        if info.get("detail"):
            e.add_field(name="Details", value=str(info["detail"])[:500], inline=False)
        e.set_footer(text="UNIT-7 • Upload log")
        return e

    async def start(self, **info) -> int | None:
        """Post the first message. Returns its ID, or None if logging isn't possible."""
        channel = await self._get_channel()
        if channel is None:
            return None
        try:
            message = await channel.send(embed=self._embed("uploading", info), allowed_mentions=discord.AllowedMentions.none())
            await self.entries.update_one({"_id": message.id}, {"$set": {"delete_at": None, "created": time.time()}}, upsert=True)
            return message.id
        except discord.HTTPException as exc:
            log.warning("Could not post to the upload log (HTTP %s)", exc.status)
            return None

    async def update(self, message_id: int | None, stage: str, **info):
        """Move a message to a new stage. Final stages also schedule its deletion."""
        if not message_id:
            return
        channel = await self._get_channel()
        if channel is None:
            return
        try:
            await channel.get_partial_message(message_id).edit(embed=self._embed(stage, info))
        except discord.NotFound:
            await self.entries.delete_one({"_id": message_id})
            return
        except discord.HTTPException as exc:
            log.warning("Could not edit upload log message (HTTP %s)", exc.status)
            return
        if stage in FINAL:
            await self.entries.update_one({"_id": message_id}, {"$set": {"delete_at": time.time() + self.delete_after}}, upsert=True)
            task = asyncio.create_task(self._delete_later(message_id))
            self._tasks.add(task)
            task.add_done_callback(self._tasks.discard)

    async def _delete_later(self, message_id: int):
        await asyncio.sleep(self.delete_after)
        await self._delete(message_id)

    async def _delete(self, message_id: int):
        channel = await self._get_channel()
        if channel is None:
            return
        try:
            await channel.get_partial_message(message_id).delete()
        except discord.NotFound:
            pass
        except discord.HTTPException as exc:
            log.warning("Could not delete upload log message (HTTP %s); will retry", exc.status)
            return
        await self.entries.delete_one({"_id": message_id})

    async def sweep(self):
        """Delete finished messages that are due. Covers restarts that lost the timer."""
        async for entry in self.entries.find({"delete_at": {"$lte": time.time()}}).limit(20):
            await self._delete(entry["_id"])
            await asyncio.sleep(1)
        # Messages whose upload never reached a final stage (e.g. the bot restarted mid-upload).
        async for entry in self.entries.find({"delete_at": None, "created": {"$lte": time.time() - 86400}}).limit(20):
            await self._delete(entry["_id"])
            await asyncio.sleep(1)


STATUS_COLORS = {"Approved": discord.Color.green(), "Rejected": discord.Color.red()}


class AssetArchive:
    """Permanent record of uploaded assets in a channel (never deleted)."""

    def __init__(self, bot: discord.Client, channel_id: int):
        self.bot = bot
        self.channel_id = channel_id
        self._channel = None
        self._retry_at = 0.0

    async def _get_channel(self):
        if self._channel is None:
            if time.time() < self._retry_at:
                return None
            try:
                self._channel = self.bot.get_channel(self.channel_id) or await self.bot.fetch_channel(self.channel_id)
            except discord.HTTPException as exc:
                self._retry_at = time.time() + 300
                log.warning("Cannot access asset log channel %s (HTTP %s); check the bot's permissions", self.channel_id, exc.status)
                return None
        return self._channel

    @staticmethod
    def _embed(info: dict, status: str) -> discord.Embed:
        aid = info["asset_id"]
        e = discord.Embed(
            title=str(info.get("name") or "Asset")[:250],
            url=f"https://create.roblox.com/store/asset/{aid}",
            color=STATUS_COLORS.get(status, discord.Color.gold()),
            timestamp=datetime.now(timezone.utc),
        )
        e.add_field(name="Asset ID", value=f"`{aid}`")
        e.add_field(name="Type", value=str(info.get("type", "?")))
        e.add_field(name="Status", value=status)
        e.add_field(name="Requested access", value=str(info.get("access", "?")))
        if info.get("user_id"):
            e.add_field(name="Uploaded by", value=f"<@{info['user_id']}>")
        if info.get("group_id"):
            e.add_field(name="Group", value=str(info["group_id"]))
        e.add_field(name="Links", value=f"[Creator Hub](https://create.roblox.com/store/asset/{aid}) • [Roblox](https://www.roblox.com/library/{aid})", inline=False)
        # Image goes at the bottom of the embed; the timestamp param avoids a stale cached preview.
        e.set_image(url=f"https://www.roblox.com/asset-thumbnail/image?assetId={aid}&width=420&height=420&format=png&t={int(time.time())}")
        e.set_footer(text="UNIT-7 • Asset log")
        return e

    async def post(self, status: str = "Uploaded; moderation pending", **info) -> int | None:
        channel = await self._get_channel()
        if channel is None:
            return None
        try:
            message = await channel.send(embed=self._embed(info, status), allowed_mentions=discord.AllowedMentions.none())
            return message.id
        except Exception as exc:  # logging must never break an upload
            log.warning("Could not post to the asset log (%s)", getattr(exc, "status", type(exc).__name__))
            return None

    async def update_status(self, message_id: int | None, status: str, **info):
        if not message_id:
            return
        channel = await self._get_channel()
        if channel is None:
            return
        try:
            await channel.get_partial_message(message_id).edit(embed=self._embed(info, status))
        except Exception as exc:
            log.warning("Could not update asset log message (%s)", getattr(exc, "status", type(exc).__name__))

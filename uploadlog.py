"""Live upload status messages in a log channel. Each upload gets one message that is
edited as it moves through the stages and deleted shortly after it finishes.

Logging must never break an upload, so every Discord error here is swallowed and logged.
It also must never hammer Discord: a permanent 403 is remembered and not retried, a 404 means
"already gone", a 429 is waited out, and temporary failures back off exponentially.
"""

import asyncio
import logging
import time
from datetime import datetime, timezone

import discord
from pymongo import ReturnDocument

from lifecycle import retry_after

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

MAX_DELETE_ATTEMPTS = 8          # temporary failures before a record is given up on
DELETE_BACKOFF = (60, 3600)      # first retry after 60 s, doubling up to one hour
DEAD_KEEP_SECONDS = 7 * 86400    # quarantined records are purged (without any Discord call) after a week
CHANNEL_BACKOFF = {"temporary": (300, 3600), "permanent": (3600, 21600)}


class ChannelHandle:
    """Finds a channel once. A channel that can't be reached is retried with a growing delay,
    much longer for a permanent 403/404 than for a temporary error."""

    def __init__(self, bot: discord.Client, channel_id: int, label: str):
        self.bot, self.channel_id, self.label = bot, channel_id, label
        self._channel = None
        self._retry_at = 0.0
        self._failures = 0

    async def get(self):
        if self._channel is not None:
            return self._channel
        if time.time() < self._retry_at:
            return None
        try:
            self._channel = self.bot.get_channel(self.channel_id) or await self.bot.fetch_channel(self.channel_id)
        except discord.HTTPException as exc:
            self._failures += 1
            base, cap = CHANNEL_BACKOFF["permanent" if exc.status in (403, 404) else "temporary"]
            wait = max(min(base * 2 ** (self._failures - 1), cap), retry_after(exc))
            self._retry_at = time.time() + wait
            log.warning("Cannot access %s channel %s (HTTP %s); not asking again for %d s. Check the bot's permissions",
                        self.label, self.channel_id, exc.status, wait)
            return None
        self._failures = 0
        return self._channel


class UploadLog:
    def __init__(self, bot: discord.Client, db, channel_id: int, delete_after: float = 30):
        self.bot = bot
        self.channel_id = channel_id
        self.delete_after = delete_after
        # {_id: message id, delete_at, created, attempts, next_try, dead, dead_at}
        self.entries = db.upload_logs
        self.handle = ChannelHandle(bot, channel_id, "upload log")
        self._tasks: set[asyncio.Task] = set()  # keep references so timers aren't garbage collected
        self._inflight: set[int] = set()        # message ids being deleted right now
        self._paused_until = 0.0                # set after an HTTP 429 on a delete

    async def _get_channel(self):
        return await self.handle.get()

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
        except discord.Forbidden:
            log.warning("No permission to edit the upload log message; it will be left alone")
            await self._quarantine(message_id)
            return
        except discord.HTTPException as exc:
            log.warning("Could not edit upload log message (HTTP %s)", exc.status)
            if exc.status == 429:
                self._paused_until = max(self._paused_until, time.time() + max(retry_after(exc), 30))
            return
        if stage in FINAL:
            await self.entries.update_one({"_id": message_id}, {"$set": {"delete_at": time.time() + self.delete_after}}, upsert=True)
            task = asyncio.create_task(self._delete_later(message_id))
            self._tasks.add(task)
            task.add_done_callback(self._tasks.discard)

    async def _quarantine(self, message_id: int):
        """A permanent failure: keep the record (briefly) so it is never retried, then purge it."""
        await self.entries.update_one({"_id": message_id}, {"$set": {"dead": True, "dead_at": time.time()}}, upsert=True)

    async def _delete_later(self, message_id: int):
        try:
            await asyncio.sleep(self.delete_after)
            await self._delete(message_id)
        except asyncio.CancelledError:
            raise
        except Exception:
            log.warning("Scheduled upload log cleanup failed; the sweeper will retry", exc_info=True)

    async def _delete(self, message_id: int):
        """Delete one message. 404 = already gone, 403 = quarantine, 429 = pause, other errors back off."""
        if message_id in self._inflight or time.time() < self._paused_until:
            return  # another task is already on it, or Discord asked us to wait
        self._inflight.add(message_id)
        try:
            channel = await self._get_channel()
            if channel is None:
                return
            try:
                await channel.get_partial_message(message_id).delete()
            except discord.NotFound:
                pass  # already deleted
            except discord.Forbidden:
                log.warning("No permission to delete upload log message %s; not retrying", message_id)
                await self._quarantine(message_id)
                return
            except discord.HTTPException as exc:
                if exc.status == 429:
                    self._paused_until = time.time() + max(retry_after(exc), 30)
                    log.warning("Rate limited while cleaning the upload log; pausing %d s", self._paused_until - time.time())
                    return
                record = await self.entries.find_one_and_update(
                    {"_id": message_id}, {"$inc": {"attempts": 1}}, return_document=ReturnDocument.AFTER
                ) or {}
                attempts = int(record.get("attempts", 1))
                if attempts >= MAX_DELETE_ATTEMPTS:
                    log.warning("Giving up on upload log message %s after %d attempts (HTTP %s)", message_id, attempts, exc.status)
                    await self._quarantine(message_id)
                else:
                    wait = min(DELETE_BACKOFF[0] * 2 ** (attempts - 1), DELETE_BACKOFF[1])
                    await self.entries.update_one({"_id": message_id}, {"$set": {"next_try": time.time() + wait}})
                    log.warning("Could not delete upload log message (HTTP %s); retrying in %d s", exc.status, wait)
                return
            await self.entries.delete_one({"_id": message_id})
        finally:
            self._inflight.discard(message_id)

    async def sweep(self):
        """Delete finished messages that are due. Covers restarts that lost the timer."""
        now = time.time()
        await self.entries.delete_many({"dead": True, "dead_at": {"$lt": now - DEAD_KEEP_SECONDS}})  # no Discord call
        if now < self._paused_until:
            return
        ready = {"dead": {"$ne": True}, "next_try": {"$not": {"$gt": now}}}
        async for entry in self.entries.find({**ready, "delete_at": {"$lte": now}}).limit(20):
            await self._delete(entry["_id"])
            await asyncio.sleep(1)
        # Messages whose upload never reached a final stage (e.g. the bot restarted mid-upload).
        async for entry in self.entries.find({**ready, "delete_at": None, "created": {"$lte": now - 86400}}).limit(20):
            await self._delete(entry["_id"])
            await asyncio.sleep(1)

    async def close(self):
        """Cancel outstanding cleanup timers (called when the bot shuts down)."""
        for task in list(self._tasks):
            task.cancel()
        await asyncio.gather(*self._tasks, return_exceptions=True)
        self._tasks.clear()


STATUS_COLORS = {"Approved": discord.Color.green(), "Rejected": discord.Color.red()}


class AssetArchive:
    """Permanent record of uploaded assets in a channel (never deleted)."""

    def __init__(self, bot: discord.Client, channel_id: int):
        self.bot = bot
        self.channel_id = channel_id
        self.handle = ChannelHandle(bot, channel_id, "asset log")

    async def _get_channel(self):
        return await self.handle.get()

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

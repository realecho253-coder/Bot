"""UNIT-7: a private Discord companion bot that also uploads images and decals to a Roblox group."""

import asyncio
import hashlib
import io
import json
import logging
import os
import re
import signal
import sys
import time
from datetime import datetime, timezone

import discord
from aiohttp import ClientError, ClientSession, ClientTimeout, FormData, web
from discord import app_commands
from PIL import Image
from pymongo import AsyncMongoClient

import chat_actions
import servers as server_commands
from crashguard import CrashGuard, env_flag, env_number
from lifecycle import INSTANCE_ID, Supervisor, install_pacer, retry_after
from uploadlog import AssetArchive, UploadLog
from walle import WallE, WallEConfig
from walle import commands as walle_commands

logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(name)s: %(message)s")
log = logging.getLogger("walle.bot")

# --- Configuration -----------------------------------------------------------

OWNER = env_number("DISCORD_OWNER_ID", 1219266886143967245, int, 1)
ALLOWED = frozenset({OWNER, 1219266886143967245, 1356624733373857902})
GROUP = int(os.environ["ROBLOX_GROUP_ID"])
ROBLOX_KEY = os.environ["ROBLOX_API_KEY"]
ROBLOX_BASE = "https://apis.roblox.com/assets/v1/"
REPO = "realecho253-coder/Bot"

MAX_UPLOAD_BYTES = 10 * 1024 * 1024
MONTHLY_UPLOAD_BUDGET = 500_000_000
MAX_PIXELS = 16_000_000
POLL_INTERVAL = 300  # seconds between Roblox status checks
INSTALL_WINDOW = 300  # seconds; how recent a bot_add audit entry must be on join
AUDIT_RETRY_SECONDS = 86400  # after a 403 on the audit log, don't ask again for this long
UPLOAD_LOG_CHANNEL = env_number("UPLOAD_LOG_CHANNEL_ID", 1580052129979306088, int, 1)    # live upload progress
ASSET_LOG_CHANNEL = env_number("ASSET_LOG_CHANNEL_ID", 1580052133468700672, int, 1)      # permanent asset record
DEPLOY_LOG_CHANNEL = env_number("DEPLOY_LOG_CHANNEL_ID", 1580052137667207281, int, 1)      # redeployment notices
UPLOAD_LOG_DELETE_SECONDS = env_number("UPLOAD_LOG_DELETE_SECONDS", 30.0, float, 0)
FOOTER = "UNIT-7 • Asset Manager"
WALLE_YELLOW = 0xF2B33D

Image.MAX_IMAGE_PIXELS = MAX_PIXELS

db = AsyncMongoClient(os.environ["MONGODB_URI"], serverSelectionTimeoutMS=10_000, timeoutMS=15_000)[
    os.getenv("MONGODB_DATABASE", "roblox_asset_bot")
]
assets = db.assets
jobs = db.operations

upload_lock = asyncio.Lock()
dm_users: dict[int, discord.abc.User] = {}
guild_check_done = False
walle_config = WallEConfig.from_env()


# --- Client ------------------------------------------------------------------

class Bot(discord.Client):
    def __init__(self):
        super().__init__(
            intents=WallE.intents(walle_config, discord.Intents(guilds=True)),
            chunk_guilds_at_startup=False,  # UNIT-7 fetches only the owner's member record
            application_id=int(os.environ["DISCORD_CLIENT_ID"]),
            activity=discord.CustomActivity(name="🤖 booting up..."),  # replaced by the mood status
            status=discord.Status.online,
        )
        self.tree = app_commands.CommandTree(self)
        self.worker: asyncio.Task | None = None
        self.deploy_task: asyncio.Task | None = None

    async def setup_hook(self):
        # Local only: no Discord request here, so a failure can never be mistaken for a login failure.
        self.http_session = ClientSession(timeout=ClientTimeout(total=60))

    async def on_error(self, event_method, *args, **kwargs):
        """An event handler raised. discord.py keeps running; log it and leave a (deduplicated) crash report."""
        log.exception("Unhandled error in %s", event_method)
        await guard.record(f"event:{event_method}", sys.exc_info()[1], state="warning")

    async def close(self):
        await guard.stop()
        for name in ("worker", "deploy_task"):
            task = getattr(self, name, None)
            if task is not None:
                task.cancel()
                await asyncio.gather(task, return_exceptions=True)
                setattr(self, name, None)
        await upload_log.close()
        session = getattr(self, "http_session", None)
        if session is not None:
            await session.close()
        await walle.close()
        await super().close()


bot = Bot()
tree = bot.tree
upload_log = UploadLog(bot, db, UPLOAD_LOG_CHANNEL, UPLOAD_LOG_DELETE_SECONDS)
asset_log = AssetArchive(bot, ASSET_LOG_CHANNEL)
walle = WallE(bot, db, OWNER, walle_config)
walle.register()


async def alert_owner(text: str):
    """DM the owner a crash alert. True = sent, False = temporary failure (retry later), None = can't DM."""
    try:
        user = await dm_user(OWNER)
        embed = discord.Embed(title="Heads up: there might be a problem", description=text[:3800], color=discord.Color.orange())
        embed.set_footer(text=FOOTER)
        await user.send(embed=embed)
        return True
    except (discord.Forbidden, discord.NotFound):
        log.warning("Cannot DM the owner; dropping the crash alert")
        return None
    except discord.HTTPException:
        return False


guard = CrashGuard(
    db.runtime, INSTANCE_ID, log, send=alert_owner, is_ready=bot.is_ready,
    enabled=env_flag("CRASH_ALERTS", True),
    min_gap=env_number("ALERT_MIN_GAP_SECONDS", 1800.0, float, 60),
    max_per_day=env_number("ALERT_MAX_PER_DAY", 6, int, 1),
    memory_warn_mb=env_number("MEMORY_WARN_MB", 400.0, float, 50),
)


async def sync_commands_if_changed():
    """Upload slash commands only when they changed; Discord rate limits re-syncing."""
    payload = sorted((c.to_dict(tree) for c in tree.get_commands()), key=lambda c: c["name"])
    digest = hashlib.sha256(json.dumps(payload, sort_keys=True, default=str).encode()).hexdigest()
    key = f"command_sync:{bot.application_id}"  # one record per Discord application
    record = await db.runtime.find_one({"_id": key})
    if not record:  # records written before this change had no application id; accept a matching one
        legacy = await db.runtime.find_one({"_id": "command_sync"})
        if legacy and legacy.get("hash") == digest:
            await db.runtime.update_one({"_id": key}, {"$set": {"hash": digest, "synced": legacy.get("synced")}}, upsert=True)
            record = legacy
    if record and record.get("hash") == digest:
        log.info("Slash commands unchanged; skipping sync")
        return
    await tree.sync()
    await db.runtime.update_one(
        {"_id": key},
        {"$set": {"hash": digest, "synced": datetime.now(timezone.utc)}},
        upsert=True,
    )
    log.info("Slash commands synced")


async def sync_commands_with_retry():
    """Command sync is optional: a failure never restarts the login. Retry a couple of times, politely."""
    for wait in (0, 900, 3600):
        if wait:
            await asyncio.sleep(wait)
        try:
            await sync_commands_if_changed()
            return
        except discord.HTTPException as exc:
            hint = retry_after(exc)
            log.warning("Slash command sync failed (HTTP %s); existing commands keep working", exc.status)
            if hint > wait:
                await asyncio.sleep(hint - wait)
        except Exception as exc:
            log.warning("Slash command sync failed (%s); existing commands keep working", type(exc).__name__)
    log.warning("Giving up on slash command sync until the next start")


async def after_ready():
    """Optional startup work. It runs only once the gateway is ready and can never restart the login."""
    try:
        await walle.start()
    except Exception:
        log.warning("UNIT-7 state could not be loaded", exc_info=True)
    await guard.start()  # heartbeat, memory watch, and the alert for a previous crash (if any)
    if bot.worker is None:
        bot.worker = guard.supervise("poll", poll)  # restarted with a growing delay if it ever dies
    if bot.deploy_task is None:
        bot.deploy_task = guard.supervise("deployment_notice", deployment_notice)
    await sync_commands_with_retry()


async def dm_user(user_id: int):
    """Return a user for DMs, fetching from Discord at most once per process."""
    user = dm_users.get(user_id) or bot.get_user(user_id)
    if user is None:
        user = await bot.fetch_user(user_id)
    dm_users[user_id] = user
    return user


# --- Embeds and replies --------------------------------------------------------

def panel(title, message, color=discord.Color.blurple()):
    e = discord.Embed(title=title, description=str(message)[:4000], color=color)
    e.set_footer(text=FOOTER)
    return e


def asset_embed(row):
    aid = row["asset_id"]
    e = discord.Embed(
        title=row.get("name", "Asset"),
        url=f"https://create.roblox.com/store/asset/{aid}",
        description=(
            f"Asset ID: `{aid}`\n"
            f"Type: {row.get('type')}\n"
            f"Status: {row.get('status')}\n"
            f"Access: {row.get('access', 'Unverified')}"
        ),
        color=discord.Color.blurple(),
    )
    e.set_footer(text=FOOTER)
    e.set_image(url=f"https://www.roblox.com/asset-thumbnail/image?assetId={aid}&width=420&height=420&format=png")
    return e


def asset_card(row):
    """(embed, file) for an asset. The picture is the preview saved at upload time, so it shows even
    while Roblox moderation is pending; older assets fall back to Roblox's own thumbnail."""
    e = asset_embed(row)
    preview = row.get("preview")
    if not preview:
        return e, None
    data = bytes(preview)
    filename = f"{row['asset_id']}.{'png' if data[:4] == b'\x89PNG' else 'jpg'}"
    e.set_image(url=f"attachment://{filename}")
    return e, discord.File(io.BytesIO(data), filename=filename)


def cards(rows):
    embeds, files = [], []
    for row in rows:
        embed, file = asset_card(row)
        embeds.append(embed)
        if file is not None:
            files.append(file)
    return embeds, files


async def reply(i: discord.Interaction, title, message, color=discord.Color.blurple(), flavor: str | None = None):
    """Send an ephemeral embed. flavor="success"/"failure" adds a short in-character reaction line."""
    if flavor:
        line = await walle.flavor(flavor, f"/{getattr(i.command, 'name', 'command')}", str(message))
        message = f"{message}\n\n*{line}*"
    e = panel(title, message, color)
    if i.response.is_done():
        await i.followup.send(embed=e, ephemeral=True)
    else:
        await i.response.send_message(embed=e, ephemeral=True)


async def notify(message, recipient=OWNER):
    """DM a user. True = sent, False = temporary failure (retry), None = give up."""
    try:
        user = await dm_user(recipient)
        await user.send(embed=panel("Asset status update", message))
        return True
    except (discord.Forbidden, discord.NotFound):
        # Retrying a 403/404 forever counts toward Discord's invalid-request limit,
        # which is what triggers temporary IP bans.
        log.warning("Cannot DM user %s; dropping notification", recipient)
        return None
    except discord.HTTPException:
        return False


# --- Guild install verification ----------------------------------------------

async def find_installer(guild: discord.Guild, max_age=None):
    """Return the ID of whoever added the bot, or None if unknown.

    Raises discord.Forbidden if the bot cannot read the audit log.
    """
    async for entry in guild.audit_logs(limit=10, action=discord.AuditLogAction.bot_add):
        if not entry.target or entry.target.id != bot.user.id:
            continue
        if max_age is not None and (datetime.now(timezone.utc) - entry.created_at).total_seconds() > max_age:
            return None
        return entry.user.id if entry.user else None
    return None


async def verify_guild(guild: discord.Guild, max_age=None, attempts=1):
    installer = None
    for attempt in range(attempts):
        try:
            installer = await find_installer(guild, max_age)
        except discord.Forbidden:
            # Without "View Audit Log" we cannot tell who installed the bot. Stay, but leave
            # the server unverified: commands there are refused until it is verified.
            # Remember the 403 so later starts don't ask again for a day.
            log.warning("No audit log access in guild %s; leaving it unverified", guild.id)
            await db.guild_installs.update_one({"_id": str(guild.id)}, {"$set": {"audit_denied_at": time.time()}}, upsert=True)
            return
        except discord.HTTPException:
            log.warning("Audit log lookup failed in guild %s", guild.id)
            return
        if installer is not None or attempt == attempts - 1:
            break
        await asyncio.sleep(2)  # the audit entry can lag behind the join event

    if installer in ALLOWED:
        await db.guild_installs.update_one(
            {"_id": str(guild.id)}, {"$set": {"installer": installer}, "$unset": {"audit_denied_at": ""}}, upsert=True
        )
        return True
    log.info("Leaving guild %s: installer %s is not authorized", guild.id, installer)
    await db.guild_installs.delete_one({"_id": str(guild.id)})
    await guild.leave()
    return False


async def walle_welcome(guild: discord.Guild):
    me = guild.me
    if me is None:
        return
    role = next((r for r in me.roles if r.tags and r.tags.bot_id == bot.user.id), None)
    if role and role.name != "UNIT-7":
        try:
            await role.edit(name="UNIT-7", reason="UNIT-7 bot role")
        except discord.HTTPException:
            log.warning("Cannot rename managed bot role in guild %s", guild.id)

    candidates = []
    for channel in guild.text_channels:
        p = channel.permissions_for(me)
        if not (p.view_channel and p.send_messages and p.embed_links):
            continue
        name = channel.name.lower().replace("_", "-")
        score = 0
        if channel == guild.system_channel and guild.system_channel_flags.join_notifications:
            score += 100
        if any(w in name for w in ("welcome", "member-join", "joins", "join-log", "arrival", "new-member")):
            score += 60
        if any(w in name for w in ("leave", "goodbye", "staff", "mod-log")):
            score -= 80
        if score > 0:
            candidates.append((score, channel))
    candidates.sort(key=lambda pair: pair[0], reverse=True)

    for _, channel in candidates[:3]:
        try:
            e = discord.Embed(title="🤖 UNIT-7 online", description="Systems online. Please hold your applause.", color=WALLE_YELLOW)
            await channel.send(embed=e, allowed_mentions=discord.AllowedMentions.none())
            return
        except discord.HTTPException:
            continue
    log.info("No accessible welcome channel in guild %s", guild.id)


@bot.event
async def on_guild_join(guild):
    if await verify_guild(guild, max_age=INSTALL_WINDOW, attempts=3):
        await walle_welcome(guild)


@bot.event
async def on_guild_remove(guild):
    await db.guild_installs.delete_one({"_id": str(guild.id)})


@bot.event
async def on_ready():
    global guild_check_done
    log.info("UNIT-7 ready as %s", bot.user)
    try:
        await walle.on_ready()
    except Exception:
        log.exception("UNIT-7 startup failed")
    # on_ready fires again on every gateway reconnect; only audit guilds once per process.
    if guild_check_done:
        return
    guild_check_done = True
    for guild in list(bot.guilds):
        record = await db.guild_installs.find_one({"_id": str(guild.id)})
        if not record or record.get("installer") not in ALLOWED:
            if record and time.time() - record.get("audit_denied_at", 0) < AUDIT_RETRY_SECONDS:
                continue  # a recent 403 on the audit log; asking again would just fail again
            await verify_guild(guild)
            await asyncio.sleep(2)


# --- Deployment notice ---------------------------------------------------------

async def deployment_notice():
    await bot.wait_until_ready()
    sha = os.getenv("RENDER_GIT_COMMIT", "")
    if not sha:
        return
    # Keyed by commit only, so restarts of the same deploy don't send duplicate DMs.
    if await db.deployments.find_one({"_id": sha, "sent": True}):
        return

    message, actor = "Commit metadata unavailable", "Unknown"
    try:
        async with bot.http_session.get(f"https://api.github.com/repos/{REPO}/commits/{sha}") as response:
            if response.status == 200:
                info = await response.json()
                message = info.get("commit", {}).get("message", message)
                actor = (info.get("author") or {}).get("login", "Unknown")
    except Exception:
        log.warning("Commit metadata unavailable")

    await db.deployments.update_one(
        {"_id": sha},
        {"$setOnInsert": {"created": datetime.now(timezone.utc), "sent": False}},
        upsert=True,
    )
    version = await db.deployments.count_documents({})
    branch = os.getenv("RENDER_GIT_BRANCH", "main")

    e = discord.Embed(title="Redeployment", color=discord.Color.green())
    e.add_field(name="Bot version", value=f"`v{version} ({sha[:7]})`", inline=False)
    e.add_field(name="Branch", value=branch[:100], inline=False)
    e.add_field(name="Commit author", value=actor[:100], inline=False)
    e.add_field(name="Started at", value=f"<t:{int(time.time())}:F>", inline=False)
    e.add_field(name="Updated content", value=message[:1000], inline=False)
    e.add_field(name="Commit", value=f"[{sha[:7]}](https://github.com/{REPO}/commit/{sha})", inline=False)
    try:
        channel = bot.get_channel(DEPLOY_LOG_CHANNEL) or await bot.fetch_channel(DEPLOY_LOG_CHANNEL)
        await channel.send(embed=e, allowed_mentions=discord.AllowedMentions.none())
        await db.deployments.update_one({"_id": sha}, {"$set": {"sent": True}})
    except discord.HTTPException as exc:
        log.warning("Could not post the redeployment notice to channel %s (HTTP %s); check the bot's permissions", DEPLOY_LOG_CHANNEL, exc.status)


# --- Roblox ------------------------------------------------------------------

async def roblox(method, path, **kwargs):
    async with bot.http_session.request(method, ROBLOX_BASE + path, headers={"x-api-key": ROBLOX_KEY}, **kwargs) as r:
        if r.status >= 400:
            raise ValueError(f"Roblox API HTTP {r.status}. Please check API permissions or try again later.")
        return await r.json() if r.content_type == "application/json" else {}


def check_asset_id(asset_id: str):
    if not asset_id.isascii() or not asset_id.isdigit() or len(asset_id) > 20:
        raise ValueError("Enter a valid numeric asset ID.")


async def owned(asset_id: str):
    """Return (db row, live asset) if the asset is tracked and Roblox confirms group ownership."""
    check_asset_id(asset_id)
    row = await assets.find_one({"asset_id": asset_id, "group_id": GROUP})
    if not row:
        raise ValueError("Asset not tracked by this bot for your group.")
    live = await roblox("GET", f"assets/{asset_id}")
    creator = live.get("creationContext", {}).get("creator", live.get("creator", {}))
    if str(creator.get("groupId", "")) != str(GROUP):
        raise ValueError("Roblox did not confirm group ownership; refusing modification.")
    return row, live


async def authorized(i: discord.Interaction):
    if i.user.id not in ALLOWED:
        await reply(i, "Access denied", "Only authorized accounts can use this app.", discord.Color.red())
        return False
    await i.response.defer(ephemeral=True, thinking=True)
    if i.guild_id and i.is_guild_integration():
        verified = await db.guild_installs.find_one({"_id": str(i.guild_id), "installer": {"$in": list(ALLOWED)}})
        if not verified:
            await reply(i, "Server not verified", "This server installation is not authorized.", discord.Color.red())
            return False
    return True


def read_image(data: bytes):
    """Validate image bytes; return 'PNG' or 'JPEG'."""
    try:
        with Image.open(io.BytesIO(data)) as im:
            if im.format not in ("PNG", "JPEG") or im.width * im.height > MAX_PIXELS:
                raise ValueError("Use a PNG or JPEG under 16 megapixels.")
            fmt = im.format
            im.verify()
            return fmt
    except (OSError, Image.DecompressionBombError):
        raise ValueError("Invalid or oversized image.") from None


def make_preview(data: bytes) -> bytes | None:
    """A small picture (at most 256 px, under 200 KB) kept with the asset so it can always be shown."""
    try:
        with Image.open(io.BytesIO(data)) as im:
            im.thumbnail((256, 256))
            out = io.BytesIO()
            if im.mode in ("RGBA", "LA", "P") and ("A" in im.getbands() or "transparency" in im.info):
                im.convert("RGBA").save(out, "PNG", optimize=True)
            else:
                im.convert("RGB").save(out, "JPEG", quality=85, optimize=True)
            return out.getvalue() if len(out.getvalue()) <= 200_000 else None
    except Exception:
        return None


async def submit_upload(user_id: int, attachment: discord.Attachment, access: str, kind: str, name: str | None = None) -> str:
    """Validate and send one image to Roblox. Returns the display name. Raises ValueError for user errors."""
    if not 0 < attachment.size <= MAX_UPLOAD_BYTES:
        raise ValueError("Maximum attachment size is 10 MB.")

    data = await attachment.read()
    fmt = read_image(data)
    preview = make_preview(data)

    # Conservative monthly upload allowance. Counted only for valid images.
    month = datetime.now(timezone.utc).strftime("%Y-%m")
    async with upload_lock:
        usage = await db.usage.find_one({"_id": month}) or {}
        if usage.get("bytes", 0) + attachment.size > MONTHLY_UPLOAD_BUDGET:
            raise ValueError("Monthly upload budget reached.")
        await db.usage.update_one({"_id": month}, {"$inc": {"bytes": attachment.size}}, upsert=True)

    name = chat_actions.clean_name(name, chat_actions.clean_name(attachment.filename.rsplit(".", 1)[0]))
    request = {
        "assetType": kind,
        "displayName": name,
        "description": "Uploaded through private asset manager",
        "creationContext": {"creator": {"groupId": str(GROUP)}},
    }
    form = FormData()
    form.add_field("request", json.dumps(request), content_type="application/json")
    if fmt == "PNG":
        form.add_field("fileContent", data, filename="upload.png", content_type="image/png")
    else:
        form.add_field("fileContent", data, filename="upload.jpg", content_type="image/jpeg")

    log_info = {"name": name, "type": kind, "access": access, "user_id": user_id}
    log_id = await upload_log.start(**log_info)
    try:
        result = await roblox("POST", "assets", data=form)
        operation = result.get("path")
        if not operation or not operation.startswith("operations/"):
            raise RuntimeError("Roblox did not return an operation ID.")
    except Exception as exc:
        await upload_log.update(log_id, "failed", detail=str(exc)[:300], **log_info)
        try:  # nothing was uploaded, so give the monthly allowance back
            await db.usage.update_one({"_id": month}, {"$inc": {"bytes": -attachment.size}})
        except Exception:
            log.warning("Could not refund the upload budget", exc_info=True)
        raise
    await upload_log.update(log_id, "processing", **log_info)
    await jobs.update_one(
        {"operation": operation},
        {"$setOnInsert": {
            "operation": operation, "name": name, "type": kind, "requested_access": access,
            "state": "pending", "group_id": GROUP, "recipient": user_id, "log_message_id": log_id,
            **({"preview": preview} if preview else {}),
        }},
        upsert=True,
    )
    return name


async def upload(i: discord.Interaction, attachment: discord.Attachment, access: str, kind: str, name: str = ""):
    if not await authorized(i):
        return
    name = await submit_upload(i.user.id, attachment, access, kind, name or None)
    await reply(
        i, "Upload submitted",
        f"**Name:** {name}\n**Requested access:** {access}\n**Status:** Processing\n"
        "Updates will arrive by DM. The bot does not change access; set it in Creator Hub.",
        discord.Color.orange(), flavor="success",
    )


# --- Background polling --------------------------------------------------------

async def check_operations():
    async for job in jobs.find({"state": "pending"}).sort("checked_at", 1).limit(10):
        try:
            await jobs.update_one({"_id": job["_id"]}, {"$set": {"checked_at": datetime.now(timezone.utc)}})
            result = await roblox("GET", job["operation"])
            if not result.get("done"):
                continue
            log_info = {"name": job["name"], "type": job["type"], "access": job["requested_access"], "user_id": job.get("recipient")}
            if result.get("error"):
                message = f"Upload failed: {job['name']} — {str(result['error'])[:500]}"
                await upload_log.update(job.get("log_message_id"), "failed", detail=str(result["error"])[:300], **log_info)
            else:
                aid = str(result.get("response", {}).get("assetId", ""))
                if not aid.isdigit():
                    raise RuntimeError("Missing asset ID in completed operation")
                row = {
                    "asset_id": aid, "group_id": GROUP, "name": job["name"], "type": job["type"],
                    "status": "Uploaded; moderation unverified", "access": "Unverified",
                    "requested_access": job["requested_access"], "recipient": job.get("recipient", OWNER),
                }
                archive_info = {**log_info, "asset_id": aid, "group_id": GROUP}
                if job.get("preview"):
                    row["preview"] = job["preview"]
                row["archive_message_id"] = await asset_log.post(**archive_info)
                row["log_message_id"] = job.get("log_message_id")
                await assets.update_one({"asset_id": aid}, {"$setOnInsert": row}, upsert=True)
                await upload_log.update(job.get("log_message_id"), "moderation", asset_id=aid, **log_info)
                message = (
                    f"Upload processed: {job['name']} — asset ID {aid}. Moderation is pending. "
                    f"Requested access: {job['requested_access']}. Set access in Creator Hub."
                )
            await jobs.update_one(
                {"_id": job["_id"]},
                {"$set": {"state": "notification", "message": message, "result": "failed" if result.get("error") else "ok"},
                 "$unset": {"preview": ""}},  # the asset row has its own copy now
            )
        except Exception:
            log.warning("Operation polling failed; will retry", exc_info=True)


async def check_moderation():
    async for row in assets.find({"status": {"$nin": ["Approved", "Rejected", "Archived"]}}).sort("checked_at", 1).limit(10):
        try:
            await assets.update_one({"_id": row["_id"]}, {"$set": {"checked_at": datetime.now(timezone.utc)}})
            live = await roblox("GET", "assets/" + row["asset_id"])
            status = live.get("moderationResult", {}).get("moderationState", "")
            if status in ("Approved", "Rejected", "MODERATION_STATE_APPROVED", "MODERATION_STATE_REJECTED"):
                final = "Approved" if status.lower().endswith("approved") else "Rejected"
                await assets.update_one({"_id": row["_id"]}, {"$set": {"status": final, "notice_pending": True}})
                info = {"name": row["name"], "type": row["type"], "access": row.get("requested_access"),
                        "user_id": row.get("recipient"), "asset_id": row["asset_id"], "group_id": GROUP}
                await upload_log.update(row.get("log_message_id"), final.lower(), **info)
                await asset_log.update_status(row.get("archive_message_id"), final, **info)
        except Exception:
            log.warning("Moderation lookup failed; will retry", exc_info=True)


async def send_notifications():
    async for row in assets.find({"notice_pending": True}).limit(10):
        text = f"{row['name']} ({row['asset_id']}): {row['status']}."
        text += f"\n\n*{await walle.flavor('success' if row['status'] == 'Approved' else 'failure', 'upload moderation', text)}*"
        if await notify(text, row.get("recipient", OWNER)) is not False:
            await assets.update_one({"_id": row["_id"]}, {"$set": {"notice_pending": False}})
        await asyncio.sleep(1)
    async for job in jobs.find({"state": "notification"}).limit(10):
        text = job["message"] + f"\n\n*{await walle.flavor('failure' if job.get('result') == 'failed' else 'success', 'upload', job['message'])}*"
        if await notify(text, job.get("recipient", OWNER)) is not False:
            await jobs.update_one({"_id": job["_id"]}, {"$set": {"state": "done"}})
        await asyncio.sleep(1)


async def poll():
    await bot.wait_until_ready()
    while not bot.is_closed():
        for step in (check_operations, check_moderation, send_notifications, upload_log.sweep):
            try:
                await step()
            except Exception:
                log.warning("%s failed; will retry", step.__name__, exc_info=True)
        await asyncio.sleep(POLL_INTERVAL)


# --- Live data for the AI -------------------------------------------------------

async def bot_facts() -> str:
    """A compact snapshot of the bot's real state, given to the AI so it can answer questions about it."""
    month = datetime.now(timezone.utc).strftime("%Y-%m")
    group = {"group_id": GROUP}
    waiting_filter = {**group, "status": {"$nin": ["Approved", "Rejected", "Archived"]}}
    total = await assets.count_documents(group)
    approved = await assets.count_documents({**group, "status": "Approved"})
    rejected = await assets.count_documents({**group, "status": "Rejected"})
    waiting = [r async for r in assets.find(waiting_filter).limit(5)]
    waiting_count = await assets.count_documents(waiting_filter)
    uploading = [j async for j in jobs.find({"state": "pending"}).limit(5)]
    uploading_count = await jobs.count_documents({"state": "pending"})
    failed = await jobs.count_documents({"result": "failed"})
    recent = [r async for r in assets.find(group).sort("_id", -1).limit(5)]
    used = ((await db.usage.find_one({"_id": month})) or {}).get("bytes", 0)

    def names(rows, key="name"):
        return ", ".join(str(r.get(key, "?"))[:40] for r in rows) or "none"

    lines = [
        f"Assets uploaded and tracked: {total} (approved {approved}, rejected {rejected}, awaiting moderation {waiting_count}).",
        f"Uploads currently processing on Roblox: {uploading_count} ({names(uploading)}).",
        f"Assets waiting for moderation: {waiting_count} ({names(waiting)}).",
        f"Failed uploads (all time): {failed}.",
        f"Upload data used this month: {used / 1_000_000:.1f} MB of {MONTHLY_UPLOAD_BUDGET / 1_000_000:.0f} MB.",
        "Most recent uploads: " + (", ".join(f"{r.get('name', '?')[:40]} (ID {r['asset_id']}, {r.get('type')}, {r.get('status')})" for r in recent) or "none") + ".",
    ]
    return "\n".join(lines)


walle.context_provider = bot_facts


# --- Plain-language requests in the home channel / DMs --------------------------

async def chat_allowed(message: discord.Message) -> bool:
    """Same rules as the slash commands: an allowed user, and a verified server if it isn't a DM."""
    if message.author.id not in ALLOWED:
        return False
    if message.guild is None:
        return True
    return bool(await db.guild_installs.find_one({"_id": str(message.guild.id), "installer": {"$in": list(ALLOWED)}}))


async def chat_send(message: discord.Message, title: str, text: str, color=discord.Color.blurple(),
                    flavor: str | None = None, embeds=None, files=None):
    if flavor:
        line = await walle.flavor(flavor, title, text)
        text = f"{text}\n\n*{line}*"
    try:
        await message.channel.send(
            embeds=[panel(title, text, color)] + list(embeds or []), files=list(files or []),
            reference=message, mention_author=False, allowed_mentions=discord.AllowedMentions.none(),
        )
    except discord.HTTPException as exc:
        log.warning("Could not answer in the channel (HTTP %s)", exc.status)


async def chat_upload(message: discord.Message, request: chat_actions.UploadRequest):
    images = [a for a in message.attachments if chat_actions.is_image_attachment(a.filename, a.content_type)]
    if not images:
        await chat_send(message, "Nothing to upload", "I can only upload PNG or JPEG pictures. Attach one and ask again.",
                        discord.Color.orange(), flavor="failure")
        return
    chosen = images[:chat_actions.MAX_FILES]
    names = chat_actions.numbered_names(request.name, [a.filename for a in chosen])
    done, problems = [], []
    async with message.channel.typing():
        for attachment, name in zip(chosen, names):
            try:
                done.append(await submit_upload(message.author.id, attachment, request.access, request.kind, name))
            except ValueError as exc:
                problems.append(f"{attachment.filename}: {exc}")
            except Exception:
                log.warning("Chat upload failed", exc_info=True)
                problems.append(f"{attachment.filename}: the upload failed, try again later")
    lines = []
    if done:
        lines.append(f"**{request.kind}{'s' if len(done) > 1 else ''}:** " + ", ".join(done))
        lines.append(f"**Requested access:** {request.access}\n**Status:** Processing")
        lines.append("Updates will arrive in the log channels and by DM. The bot does not change access; set it in Creator Hub.")
    if request.kind_guessed:
        lines.append("You didn't say decal or image, so I made it a decal. Say \"image\" next time if you want an image.")
    if len(images) > len(chosen):
        lines.append(f"I only take {chat_actions.MAX_FILES} pictures at a time; the rest were skipped.")
    lines += [f"⚠️ {problem}" for problem in problems]
    ok = bool(done)
    await chat_send(message, "Upload submitted" if ok else "Upload failed", "\n".join(lines),
                    discord.Color.orange() if ok else discord.Color.red(), flavor="success" if ok else "failure")


async def chat_show(message: discord.Message, request: chat_actions.ShowRequest):
    query: dict = {"group_id": GROUP}
    if request.asset_ids:
        query["asset_id"] = {"$in": request.asset_ids}
    if request.kind:
        query["type"] = request.kind
    if request.name:
        query["name"] = {"$regex": re.escape(request.name), "$options": "i"}
    rows = await assets.find(query).sort("_id", -1).limit(request.count).to_list(length=request.count)
    if not rows:
        await chat_send(message, "Nothing found", "I couldn't find a matching asset. Try an asset ID, a name, or ask for the latest ones.",
                        discord.Color.orange())
        return
    embeds, files = cards(rows)
    await chat_send(message, "Your assets", f"Showing {len(rows)} matching asset{'s' if len(rows) != 1 else ''}.", embeds=embeds, files=files)


async def chat_actions_handler(message: discord.Message) -> bool:
    """Called for the owner's DMs and home-channel messages before the AI chats. True = handled here.

    Only a clear request acts: an upload needs an attachment plus "upload"/"make this a decal" wording,
    and showing needs a show verb plus an asset word. Everything else goes on to normal AI chat.
    """
    text = (message.content or "").strip()
    if message.attachments:
        request = chat_actions.parse_upload(text)
        if request is None:
            return False
    else:
        request = chat_actions.parse_show(text)
        if request is None:
            return False
    if not await chat_allowed(message):
        return False
    if isinstance(request, chat_actions.UploadRequest):
        await chat_upload(message, request)
    else:
        await chat_show(message, request)
    return True


walle.action_handler = chat_actions_handler


# --- Slash commands ------------------------------------------------------------

ACCESS_CHOICES = [
    app_commands.Choice(name="Private", value="Private"),
    app_commands.Choice(name="Open Use", value="Open Use"),
]


def everywhere(command):
    """Allow a command in servers, DMs and group DMs, for both install types."""
    command = app_commands.allowed_contexts(guilds=True, dms=True, private_channels=True)(command)
    return app_commands.allowed_installs(guilds=True, users=True)(command)


@tree.command(name="decals", description="Upload a group decal")
@everywhere
@app_commands.choices(access=ACCESS_CHOICES)
@app_commands.describe(attachment="PNG or JPEG", access="Requested access", name="Name for the decal (default: the file name)")
async def decals(i: discord.Interaction, attachment: discord.Attachment, access: str, name: app_commands.Range[str, None, 50] = ""):
    await upload(i, attachment, access, "Decal", name)


@tree.command(name="image", description="Upload a group image")
@everywhere
@app_commands.choices(access=ACCESS_CHOICES)
@app_commands.describe(attachment="PNG or JPEG", access="Requested access", name="Name for the image (default: the file name)")
async def image(i: discord.Interaction, attachment: discord.Attachment, access: str, name: app_commands.Range[str, None, 50] = ""):
    await upload(i, attachment, access, "Image", name)


@tree.command(name="list", description="List tracked group assets")
@everywhere
async def list_assets(i: discord.Interaction, page: app_commands.Range[int, 1, 100000] = 1):
    if not await authorized(i):
        return
    rows = await assets.find({"group_id": GROUP}).sort("_id", -1).skip((page - 1) * 5).limit(5).to_list(length=5)
    if rows:
        shown, files = cards(rows)
        embeds = [panel("Asset library", f"Page {page}")] + shown
    else:
        embeds, files = [panel("Asset library", "No assets on this page.")], []
    await i.followup.send(embeds=embeds, files=files, ephemeral=True)


@tree.command(name="view", description="View a tracked asset")
@everywhere
async def view(i: discord.Interaction, asset_id: str):
    if not await authorized(i):
        return
    check_asset_id(asset_id)
    row = await assets.find_one({"asset_id": asset_id, "group_id": GROUP})
    if not row:
        raise ValueError("Asset not found.")
    embed, file = asset_card(row)
    await i.followup.send(embed=embed, **({"file": file} if file else {}), ephemeral=True)


@tree.command(name="edit", description="Edit tracked asset metadata")
@everywhere
async def edit(i: discord.Interaction, asset_id: str, name: str = "", description: str = ""):
    if not await authorized(i):
        return
    await owned(asset_id)
    patch = {}
    if name:
        patch["displayName"] = name[:50]
    if description:
        patch["description"] = description[:1000]
    if not patch:
        raise ValueError("Provide a name or description. Access changes require Creator Hub.")
    form = FormData()
    form.add_field("request", json.dumps(patch), content_type="application/json")
    await roblox("PATCH", f"assets/{asset_id}", params={"updateMask": ",".join(patch)}, data=form)
    await reply(i, "Edit submitted", f"Asset ID: `{asset_id}`\nRoblox accepted the request.", discord.Color.orange(), flavor="success")


@tree.command(name="delete", description="Get instructions to archive a tracked asset")
@everywhere
async def delete(i: discord.Interaction, asset_id: str):
    if not await authorized(i):
        return
    await owned(asset_id)
    await reply(
        i, "Manual action required",
        f"Roblox doesn't allow archiving through this bot. Archive asset `{asset_id}` in Creator Hub. "
        "Archiving may affect experiences that use it.",
        discord.Color.orange(),
    )


walle_commands.setup(tree, walle, authorized=authorized, everywhere=everywhere)
server_commands.setup(tree, authorized=authorized, everywhere=everywhere, flavor=walle.flavor)


@tree.error
async def on_command_error(i: discord.Interaction, exc):
    original = getattr(exc, "original", exc)
    log.error(
        "Command %s failed: %s HTTP=%s code=%s",
        getattr(i.command, "name", "unknown"), type(original).__name__,
        getattr(original, "status", None), getattr(original, "code", None),
    )
    if isinstance(original, discord.HTTPException):
        msg = f"Discord HTTP {original.status}"
    elif isinstance(original, ValueError):
        msg = str(original)[:300]
    else:
        msg = "An internal or external service error occurred. Try again later."
        if not isinstance(original, (ClientError, asyncio.TimeoutError)):
            await guard.record(f"command:{getattr(i.command, 'name', 'unknown')}", original, state="warning")
    if "<html" in msg.lower() or "<!doctype" in msg.lower():
        msg = "External API returned an HTML error page."
    try:
        await reply(i, "Request failed", msg, discord.Color.red(), flavor="failure")
    except discord.HTTPException as delivery:
        log.warning("Could not deliver error embed: HTTP %s code=%s", delivery.status, delivery.code)


# --- Web server (Render health checks) ---------------------------------------

STARTED = time.monotonic()
supervisor: Supervisor | None = None
_last_health = [time.monotonic()]


def bot_state() -> str:
    return supervisor.state if supervisor else "starting"


async def health(request):
    """Lightweight and always 200 (also during a Discord cooldown). It never touches Discord."""
    now = time.monotonic()
    idle = now - _last_health[0]
    _last_health[0] = now
    if idle > 1200:
        # Render spins free services down after ~15 idle minutes; a long gap means this request woke it.
        log.info("Health request after %.0f s without traffic (the instance was probably asleep)", idle)
    headers = {"Cache-Control": "no-store", "X-Uptime-Seconds": str(int(now - STARTED)), "X-Bot-State": bot_state()[:120]}
    return web.Response(text="OK" if bot.is_ready() else "WAIT", headers=headers)


async def readiness(request):
    ready = bot.is_ready()
    return web.Response(text="OK" if ready else f"WAIT: {bot_state()}", status=200 if ready else 503)


async def start_web():
    app = web.Application()
    app.router.add_get("/", health)
    app.router.add_get("/health", health)
    app.router.add_get("/ready", readiness)
    runner = web.AppRunner(app, access_log=None)
    await runner.setup()
    await web.TCPSite(runner, "0.0.0.0", env_number("PORT", 10000, int, 1)).start()
    return runner


# --- Startup -------------------------------------------------------------------

async def prepare_database():
    """MongoDB first: the cooldown and the instance lease live there. No Discord request is made."""
    while True:
        try:
            await db.command("ping")
            await assets.create_index("asset_id", unique=True)
            await jobs.create_index("operation", unique=True)
            return
        except Exception as exc:
            log.warning("MongoDB not reachable yet (%s); not logging in. Retrying in 15 s", type(exc).__name__)
            await asyncio.sleep(15)


async def main():
    global supervisor
    log.info("Starting instance %s", INSTANCE_ID)
    runner = await start_web()  # 1. health server first, so Render and the cron ping see 200 immediately
    try:
        await prepare_database()  # 2. MongoDB
        clear = (os.getenv("CLEAR_SAVED_COOLDOWN") or "").strip().lower() in ("1", "true", "yes", "on")
        min_gap = env_number("LOGIN_MIN_GAP_SECONDS", 600.0, float, 0)  # least time between two logins, across restarts
        install_pacer(bot.http, env_number("DISCORD_MIN_REQUEST_INTERVAL", 0.25, float, 0))  # at most ~4 REST requests/s
        supervisor = Supervisor(
            bot, os.environ["DISCORD_TOKEN"], db.runtime, log, after_ready=after_ready, clear_cooldown=clear,
            min_gap=min_gap, on_stop=guard.mark_clean,
        )
        loop = asyncio.get_running_loop()
        loop.set_exception_handler(guard.loop_handler)  # errors nobody caught become crash reports, not silence
        for name in ("SIGTERM", "SIGINT"):  # Render sends SIGTERM on deploy: release the lease quickly
            try:
                loop.add_signal_handler(getattr(signal, name), supervisor.request_shutdown)
            except (NotImplementedError, RuntimeError):
                pass
        await supervisor.run()  # 3-9. lease, cooldown, login, gateway, optional startup, keep the lease
    except Exception as exc:
        # A real crash: leave a report for the next run, then exit non-zero so the host restarts the process.
        log.exception("The bot crashed")
        await guard.record_fatal(exc)
        raise
    finally:
        await runner.cleanup()
        await db.client.close()


if __name__ == "__main__":
    asyncio.run(main())

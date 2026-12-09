import os, asyncio, json, io, logging, time, math, hashlib
from datetime import datetime, timezone
import discord
from discord import app_commands
from aiohttp import web, ClientSession, FormData, ClientTimeout
from pymongo import AsyncMongoClient
from PIL import Image

logging.basicConfig(level=logging.INFO)
ALLOWED = frozenset({1219266886143967245, 1356624733373857902})
OWNER = 1219266886143967245
upload_lock = asyncio.Lock()
GROUP = int(os.environ["ROBLOX_GROUP_ID"])
KEY = os.environ["ROBLOX_API_KEY"]
db = AsyncMongoClient(os.environ["MONGODB_URI"], serverSelectionTimeoutMS=10000, timeoutMS=15000)[os.getenv("MONGODB_DATABASE", "roblox_asset_bot")]
assets = db.assets
jobs = db.operations
BASE = "https://apis.roblox.com/assets/v1/"
Image.MAX_IMAGE_PIXELS = 16000000

class Bot(discord.Client):
    async def setup_hook(self):
        self.http_session = ClientSession(timeout=ClientTimeout(total=60))
        await assets.create_index("asset_id", unique=True)
        await jobs.create_index("operation", unique=True)
        await sync_commands_if_changed()
        self.deploy_task = asyncio.create_task(deployment_notice())
        self.worker = asyncio.create_task(poll())
    async def close(self):
        for task_name in ("worker", "deploy_task"):
            task = getattr(self, task_name, None)
            if task is not None:
                task.cancel()
                await asyncio.gather(task, return_exceptions=True)
        if hasattr(self, "http_session"):
            await self.http_session.close()
        await super().close()

bot = Bot(intents=discord.Intents(guilds=True), application_id=int(os.environ["DISCORD_CLIENT_ID"]), activity=discord.CustomActivity(name="Eating banana 🍌"), status=discord.Status.online)
tree = app_commands.CommandTree(bot)
bot.tree = tree
guild_check_done = False
dm_users = {}

async def sync_commands_if_changed():
    # Re-uploading slash commands on every restart is rate limited by Discord.
    # Only sync when the command definitions actually changed.
    payload = sorted((c.to_dict(tree) for c in tree.get_commands()), key=lambda c: c["name"])
    digest = hashlib.sha256(json.dumps(payload, sort_keys=True, default=str).encode()).hexdigest()
    record = await db.runtime.find_one({"_id": "command_sync"})
    if record and record.get("hash") == digest:
        logging.info("Slash commands unchanged; skipping sync")
        return
    await tree.sync()
    await db.runtime.update_one({"_id": "command_sync"}, {"$set": {"hash": digest, "synced": datetime.now(timezone.utc)}}, upsert=True)
    logging.info("Slash commands synced")

async def dm_user(user_id):
    # Cache users so every DM doesn't cost an extra fetch_user API call.
    user = dm_users.get(user_id) or bot.get_user(user_id)
    if user is None:
        user = await bot.fetch_user(user_id)
    dm_users[user_id] = user
    return user

async def banana_welcome(guild):
    me = guild.me
    if me is None:
        return
    role = next((r for r in me.roles if r.tags and r.tags.bot_id == bot.user.id), None)
    if role and role.name != "color banana":
        try:
            await role.edit(name="color banana", reason="Banana bot role")
        except discord.HTTPException:
            logging.warning("Cannot rename managed bot role in guild %s; rename manually in server settings if available", guild.id)
    def usable(channel):
        p = channel.permissions_for(me)
        return p.view_channel and p.send_messages and p.embed_links
    candidates = []
    for channel in guild.text_channels:
        if not usable(channel):
            continue
        name = channel.name.lower().replace("_", "-")
        score = 0
        if channel == guild.system_channel and guild.system_channel_flags.join_notifications:
            score += 100
        if any(word in name for word in ("welcome", "member-join", "joins", "join-log", "arrival", "new-member")):
            score += 60
        if any(word in name for word in ("leave", "goodbye", "staff", "mod-log")):
            score -= 80
        if score > 0:
            candidates.append((score, channel))
    candidates.sort(key=lambda pair: pair[0], reverse=True)
    # Inspect only a small number of likely channels; never scan private history.
    for _, channel in candidates[:3]:
        try:
            e = discord.Embed(title="🍌 A Wild Banana Appeared!", color=0xFFE135)
            await channel.send(embed=e, allowed_mentions=discord.AllowedMentions.none())
            return
        except discord.HTTPException:
            continue
    logging.info("No accessible welcome channel in guild %s", guild.id)

@bot.event
async def on_guild_join(guild):
    # Audit log identifies the installer, not necessarily the guild owner.
    installer = None
    for attempt in range(3):
        try:
            async for entry in guild.audit_logs(limit=10, action=discord.AuditLogAction.bot_add):
                if entry.target and entry.target.id == bot.user.id and (datetime.now(timezone.utc)-entry.created_at).total_seconds() < 300:
                    installer = entry.user.id if entry.user else None
                    break
        except discord.HTTPException:
            break
        if installer is not None:
            break
        await asyncio.sleep(2)
    if installer not in ALLOWED:
        await db.guild_installs.delete_one({"_id": str(guild.id)})
        await guild.leave()
    else:
        await db.guild_installs.update_one({"_id": str(guild.id)}, {"$set": {"installer": installer}}, upsert=True)
        await banana_welcome(guild)

@bot.event
async def on_guild_remove(guild):
    await db.guild_installs.delete_one({"_id": str(guild.id)})

@bot.event
async def on_ready():
    global guild_check_done
    logging.info("Banana ready as %s", bot.user)
    # on_ready fires again on every gateway reconnect; only audit guilds once per process.
    if guild_check_done:
        return
    guild_check_done = True
    for guild in list(bot.guilds):
        record = await db.guild_installs.find_one({"_id": str(guild.id)})
        if not record or record.get("installer") not in ALLOWED:
            await on_guild_join(guild)
            await asyncio.sleep(2)

async def deployment_notice():
    await bot.wait_until_ready()
    sha = os.getenv("RENDER_GIT_COMMIT", "")
    if not sha:
        return
    key = os.getenv("RENDER_INSTANCE_ID", sha) + ":" + sha
    if await db.deployments.find_one({"_id": key, "sent": True}):
        return
    branch = os.getenv("RENDER_GIT_BRANCH", "main")
    message, actor = "Commit metadata unavailable", "Unknown"
    try:
        async with bot.http_session.get("https://api.github.com/repos/realecho253-coder/Bot/commits/" + sha) as response:
            if response.status == 200:
                info = await response.json()
                message = info.get("commit", {}).get("message", message)
                actor = (info.get("author") or {}).get("login", "Unknown")
    except Exception:
        logging.warning("Commit metadata unavailable")
    record = await db.deployments.find_one_and_update({"_id": key}, {"$setOnInsert": {"created": datetime.now(timezone.utc), "sent": False}}, upsert=True, return_document=True)
    version = await db.deployments.count_documents({})
    e = discord.Embed(title="Redeployment", color=discord.Color.green())
    e.add_field(name="Bot version", value=f"`v{version} ({sha[:7]})`", inline=False)
    e.add_field(name="Branch", value=branch[:100], inline=False)
    e.add_field(name="Commit author", value=actor[:100], inline=False)
    e.add_field(name="Started at", value=f"<t:{int(datetime.now(timezone.utc).timestamp())}:F>", inline=False)
    e.add_field(name="Updated content", value=message[:1000], inline=False)
    e.add_field(name="Commit", value=f"[{sha[:7]}](https://github.com/realecho253-coder/Bot/commit/{sha})", inline=False)
    try:
        user = await dm_user(OWNER)
        await user.send(embed=e)
        await db.deployments.update_one({"_id": key}, {"$set": {"sent": True}})
    except discord.HTTPException:
        logging.warning("Deployment DM unavailable")

async def api(method, path, **kwargs):
    async with bot.http_session.request(method, BASE + path, headers={"x-api-key": KEY}, **kwargs) as r:
        if r.status >= 400:
            raise ValueError(f"Roblox API HTTP {r.status}. Please check API permissions or try again later.")
        return await r.json() if r.content_type == "application/json" else {}

def panel(title, message, color=discord.Color.blurple()):
    e = discord.Embed(title=title, description=str(message)[:4000], color=color)
    e.set_footer(text="Roblox Asset Manager")
    return e

async def reply(i, title, message, color=discord.Color.blurple()):
    e = panel(title, message, color)
    if i.response.is_done():
        await i.followup.send(embed=e, ephemeral=True)
    else:
        await i.response.send_message(embed=e, ephemeral=True)

async def authorized(i):
    if i.user.id not in ALLOWED:
        await reply(i, "Access denied", "Only authorized accounts can use this app.", discord.Color.red())
        return False
    await i.response.defer(ephemeral=True, thinking=True)
    if i.guild_id and i.is_guild_integration() and not await db.guild_installs.find_one({"_id": str(i.guild_id), "installer": {"$in": list(ALLOWED)}}):
        await reply(i, "Server not verified", "This server installation is not authorized.", discord.Color.red())
        return False
    return True

async def notify(message, recipient=OWNER):
    # True = sent, False = temporary failure (retry later), None = give up (DMs closed / unknown user).
    try:
        user = await dm_user(recipient)
        await user.send(embed=panel("Asset status update", message))
        return True
    except (discord.Forbidden, discord.NotFound):
        # Retrying a 403/404 forever counts toward Discord's invalid-request limit,
        # which is what triggers temporary IP bans.
        logging.warning("Cannot DM user %s; dropping notification", recipient)
        return None
    except discord.HTTPException:
        return False

async def owned(asset_id):
    if not asset_id.isascii() or not asset_id.isdigit() or len(asset_id) > 20:
        raise ValueError("Enter a valid numeric asset ID.")
    row = await assets.find_one({"asset_id": asset_id, "group_id": GROUP})
    if not row:
        raise ValueError("Asset not tracked by this bot for your group.")
    live = await api("GET", f"assets/{asset_id}")
    creator = live.get("creationContext", {}).get("creator", live.get("creator", {}))
    if str(creator.get("groupId", "")) != str(GROUP):
        raise ValueError("Roblox did not confirm group ownership; refusing modification.")
    return row, live

def embed(row):
    aid = row["asset_id"]
    e = discord.Embed(title=row.get("name", "Asset"), url=f"https://create.roblox.com/store/asset/{aid}", description=f"Asset ID: `{aid}`\nType: {row.get('type')}\nStatus: {row.get('status')}\nAccess: {row.get('access', 'Unverified')}")
    e.color = discord.Color.blurple()
    e.set_footer(text="Roblox Asset Manager")
    e.set_image(url=f"https://www.roblox.com/asset-thumbnail/image?assetId={aid}&width=420&height=420&format=png")
    return e

async def upload(i, attachment, access, kind):
    if not await authorized(i):
        return
    if attachment.size <= 0 or attachment.size > 10 * 1024 * 1024:
        raise ValueError("Maximum attachment size is 10 MB.")
    month = datetime.now(timezone.utc).strftime("%Y-%m")
    # Conservative application upload allowance, not a Render billing meter.
    async with upload_lock:
        usage = await db.usage.find_one({"_id": month}) or {}
        if usage.get("bytes", 0) + attachment.size > 500_000_000:
            raise ValueError("Monthly upload budget reached.")
        await db.usage.update_one({"_id": month}, {"$inc": {"bytes": attachment.size}}, upsert=True)
    data = await attachment.read()
    try:
        with Image.open(io.BytesIO(data)) as im:
            if im.format not in ("PNG", "JPEG") or im.width * im.height > 16000000:
                raise ValueError("Use a PNG or JPEG under 16 megapixels.")
            fmt = im.format
            im.verify()
    except (OSError, Image.DecompressionBombError):
        raise ValueError("Invalid or oversized image.") from None
    name = attachment.filename.rsplit(".", 1)[0][:50] or "Image"
    form = FormData()
    form.add_field("request", json.dumps({"assetType": kind, "displayName": name, "description": "Uploaded through private asset manager", "creationContext": {"creator": {"groupId": str(GROUP)}}}), content_type="application/json")
    form.add_field("fileContent", data, filename="upload.png" if fmt == "PNG" else "upload.jpg", content_type="image/png" if fmt == "PNG" else "image/jpeg")
    result = await api("POST", "assets", data=form)
    operation = result.get("path")
    if not operation or not operation.startswith("operations/"):
        raise RuntimeError("Roblox did not return an operation ID.")
    await jobs.update_one({"operation": operation}, {"$setOnInsert": {"operation": operation, "name": name, "type": kind, "requested_access": access, "state": "pending", "group_id": GROUP, "recipient": i.user.id}}, upsert=True)
    await reply(i, "Upload submitted", f"**Name:** {name}\n**Requested access:** {access}\n**Status:** Processing\nUpdates will arrive by DM. Access is not yet verified.", discord.Color.orange())

async def poll():
    await bot.wait_until_ready()
    while not bot.is_closed():
        try:
            async for job in jobs.find({"state": "pending"}).sort("checked_at", 1).limit(10):
                try:
                    await jobs.update_one({"_id": job["_id"]}, {"$set": {"checked_at": datetime.now(timezone.utc)}})
                    result = await api("GET", job["operation"])
                    if not result.get("done"):
                        continue
                    if result.get("error"):
                        message = f"Upload failed: {job['name']} — {str(result['error'])[:500]}"
                    else:
                        response = result.get("response", {})
                        aid = str(response.get("assetId", ""))
                        if not aid.isdigit():
                            raise RuntimeError("Missing asset ID in completed operation")
                        row = {"asset_id": aid, "group_id": GROUP, "name": job["name"], "type": job["type"], "status": "Uploaded; moderation unverified", "access": "Unverified", "requested_access": job["requested_access"], "recipient": job.get("recipient", OWNER)}
                        await assets.update_one({"asset_id": aid}, {"$setOnInsert": row}, upsert=True)
                        message = f"Upload processed: {job['name']} — asset ID {aid}. Moderation and access still need verification. Requested access: {job['requested_access']}. Manage access in Creator Hub."
                    await jobs.update_one({"_id": job["_id"]}, {"$set": {"state": "notification", "message": message}})
                except Exception:
                    logging.warning("Operation polling failed; will retry")
            async for row in assets.find({"status": {"$nin": ["Approved", "Rejected", "Archived"]}}).sort("checked_at", 1).limit(10):
                try:
                    await assets.update_one({"_id": row["_id"]}, {"$set": {"checked_at": datetime.now(timezone.utc)}})
                    live = await api("GET", "assets/" + row["asset_id"])
                    status = live.get("moderationResult", {}).get("moderationState", "")
                    if status in ("Approved", "Rejected", "MODERATION_STATE_APPROVED", "MODERATION_STATE_REJECTED"):
                        final = "Approved" if status.lower().endswith("approved") else "Rejected"
                        await assets.update_one({"_id": row["_id"]}, {"$set": {"status": final, "notice_pending": True}})
                except Exception:
                    logging.warning("Moderation lookup failed; will retry")
            async for row in assets.find({"notice_pending": True}).limit(10):
                if await notify(f"{row['name']} ({row['asset_id']}): {row['status']}. Access remains unverified.", row.get("recipient", OWNER)) is not False:
                    await assets.update_one({"_id": row["_id"]}, {"$set": {"notice_pending": False}})
                await asyncio.sleep(1)
            async for job in jobs.find({"state": "notification"}).limit(10):
                if await notify(job["message"], job.get("recipient", OWNER)) is not False:
                    await jobs.update_one({"_id": job["_id"]}, {"$set": {"state": "done"}})
                await asyncio.sleep(1)
        except Exception:
            logging.warning("Polling failed; will retry")
        await asyncio.sleep(300)

@tree.command(name="decals", description="Upload a group decal")
@app_commands.allowed_installs(guilds=True, users=True)
@app_commands.allowed_contexts(guilds=True, dms=True, private_channels=True)
@app_commands.choices(access=[app_commands.Choice(name="Private", value="Private"), app_commands.Choice(name="Open Use", value="Open Use")])
async def decals(i: discord.Interaction, attachment: discord.Attachment, access: str):
    await upload(i, attachment, access, "Decal")

@tree.command(name="image", description="Upload a group image")
@app_commands.allowed_installs(guilds=True, users=True)
@app_commands.allowed_contexts(guilds=True, dms=True, private_channels=True)
@app_commands.choices(access=[app_commands.Choice(name="Private", value="Private"), app_commands.Choice(name="Open Use", value="Open Use")])
async def image(i: discord.Interaction, attachment: discord.Attachment, access: str):
    await upload(i, attachment, access, "Image")

@tree.command(name="list", description="List tracked group assets")
@app_commands.allowed_installs(guilds=True, users=True)
@app_commands.allowed_contexts(guilds=True, dms=True, private_channels=True)
async def list_assets(i: discord.Interaction, page: app_commands.Range[int, 1, 100000] = 1):
    if not await authorized(i): return
    rows = await assets.find({"group_id": GROUP}).sort("_id", -1).skip((page-1)*5).limit(5).to_list(length=5)
    await i.followup.send(embeds=[panel("Asset library", f"Page {page}")] + [embed(r) for r in rows] if rows else [panel("Asset library", "No assets on this page.")], ephemeral=True)

@tree.command(name="view", description="View a tracked asset")
@app_commands.allowed_installs(guilds=True, users=True)
@app_commands.allowed_contexts(guilds=True, dms=True, private_channels=True)
async def view(i: discord.Interaction, asset_id: str):
    if not await authorized(i): return
    row = await assets.find_one({"asset_id": asset_id, "group_id": GROUP})
    if not row: raise ValueError("Asset not found.")
    await i.followup.send(embed=embed(row), ephemeral=True)

@tree.command(name="edit", description="Edit tracked asset metadata")
@app_commands.allowed_installs(guilds=True, users=True)
@app_commands.allowed_contexts(guilds=True, dms=True, private_channels=True)
async def edit(i: discord.Interaction, asset_id: str, name: str = "", description: str = ""):
    if not await authorized(i): return
    await owned(asset_id)
    patch = {}
    if name: patch["displayName"] = name[:50]
    if description: patch["description"] = description[:1000]
    if not patch: raise ValueError("Provide a name or description. Access changes require Creator Hub.")
    form = FormData()
    form.add_field("request", json.dumps(patch), content_type="application/json")
    result = await api("PATCH", f"assets/{asset_id}", params={"updateMask": ",".join(patch)}, data=form)
    await reply(i, "Edit submitted", f"Asset ID: `{asset_id}`\nRoblox accepted the request. Final metadata is not yet verified.", discord.Color.orange())

@tree.command(name="delete", description="Archive a tracked asset if Roblox supports it")
@app_commands.allowed_installs(guilds=True, users=True)
@app_commands.allowed_contexts(guilds=True, dms=True, private_channels=True)
async def delete(i: discord.Interaction, asset_id: str, confirm: bool = False):
    if not await authorized(i): return
    await owned(asset_id)
    if not confirm:
        await reply(i, "Confirm archive", "Archiving may affect experiences. Run again with confirm: True.", discord.Color.orange())
        return
    await reply(i, "Manual action required", f"Automatic archiving is unavailable. Manage asset `{asset_id}` in Creator Hub.", discord.Color.orange())

@tree.error
async def error(i, exc):
    original = getattr(exc, "original", exc)
    logging.error("Command %s failed: %s HTTP=%s code=%s", getattr(i.command, "name", "unknown"), type(original).__name__, getattr(original, "status", None), getattr(original, "code", None))
    msg = f"Discord HTTP {original.status}" if isinstance(original, discord.HTTPException) else str(original)[:300] if isinstance(original, ValueError) else "An internal or external service error occurred. Try again later."
    if "<html" in msg.lower() or "<!doctype" in msg.lower():
        msg = "External API returned an HTML error page."
    try:
        await reply(i, "Request failed", msg, discord.Color.red())
    except discord.HTTPException as delivery:
        logging.warning("Could not deliver error embed: HTTP %s code=%s", delivery.status, delivery.code)

async def health(request):
    return web.Response(text="OK" if bot.is_ready() else "WAIT", status=200, headers={"Cache-Control": "no-store"})

async def readiness(request):
    return web.Response(text="OK" if bot.is_ready() else "WAIT", status=200 if bot.is_ready() else 503)

async def main():
    app = web.Application()
    app.router.add_get("/health", health)
    app.router.add_get("/", health)
    app.router.add_get("/ready", readiness)
    runner = web.AppRunner(app, access_log=None)
    await runner.setup()
    await web.TCPSite(runner, "0.0.0.0", int(os.getenv("PORT", "10000"))).start()
    try:
        delay = 900
        while True:
            # Preserve Discord cooldown across process restarts. Fail closed if storage is unavailable.
            try:
                record = await db.runtime.find_one({"_id": "discord_login_cooldown"})
                deadline = float((record or {}).get("until", 0))
            except Exception as exc:
                logging.warning("Cooldown storage unavailable (%s); login paused", type(exc).__name__)
                await asyncio.sleep(60)
                continue
            remaining = math.ceil(deadline - time.time())
            if remaining > 0:
                logging.info("Discord cooldown active until %s UTC; waiting %s seconds", datetime.fromtimestamp(deadline, timezone.utc).isoformat(), remaining)
                await asyncio.sleep(remaining)
                continue
            try:
                async with bot:
                    await bot.start(os.environ["DISCORD_TOKEN"])
                return
            except discord.LoginFailure:
                logging.error("Discord token rejected. Correct DISCORD_TOKEN and redeploy. No automatic login retries.")
                await asyncio.Event().wait()
            except Exception as exc:
                status = getattr(exc, "status", None)
                if status in (401, 403):
                    logging.error("Discord access denied (HTTP %s). Check configuration before redeploying.", status)
                    await asyncio.Event().wait()
                wait = delay
                response = getattr(exc, "response", None)
                if response is not None:
                    try:
                        retry_after = float(response.headers.get("Retry-After", "0"))
                        if math.isfinite(retry_after):
                            wait = max(wait, retry_after)
                    except (ValueError, TypeError):
                        pass
                logging.warning("Discord startup failed (%s, HTTP %s). Waiting %.0f seconds before retry.", type(exc).__name__, status, wait)
                if status == 429:
                    deadline = time.time() + wait + 5
                    while True:
                        try:
                            await db.runtime.update_one({"_id": "discord_login_cooldown"}, {"$max": {"until": deadline}}, upsert=True)
                            break
                        except Exception as storage_error:
                            logging.warning("Cannot persist cooldown (%s); login paused", type(storage_error).__name__)
                            await asyncio.sleep(60)
                await asyncio.sleep(wait + 5)
                bot.clear()
                delay = min(delay * 2, 7200)
    finally:
        await runner.cleanup()
        await db.client.close()

if __name__ == "__main__":
    asyncio.run(main())

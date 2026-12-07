import os, asyncio, json, io, logging
from datetime import datetime, timezone
import discord
from discord import app_commands
from aiohttp import web, ClientSession, FormData, ClientTimeout
from pymongo import AsyncMongoClient
from PIL import Image

logging.basicConfig(level=logging.INFO)
OWNER = int(os.environ["DISCORD_OWNER_ID"])
GROUP = int(os.environ["ROBLOX_GROUP_ID"])
KEY = os.environ["ROBLOX_API_KEY"]
db = AsyncMongoClient(os.environ["MONGODB_URI"])[os.getenv("MONGODB_DATABASE", "roblox_asset_bot")]
assets = db.assets
jobs = db.operations
BASE = "https://apis.roblox.com/assets/v1/"
Image.MAX_IMAGE_PIXELS = 16000000

class Bot(discord.Client):
    async def setup_hook(self):
        self.http_session = ClientSession(timeout=ClientTimeout(total=60))
        await assets.create_index("asset_id", unique=True)
        await jobs.create_index("operation", unique=True)
        await self.tree.sync()
        self.worker = asyncio.create_task(poll())
    async def close(self):
        if hasattr(self, "worker"):
            self.worker.cancel()
        if hasattr(self, "http_session"):
            await self.http_session.close()
        await super().close()

bot = Bot(intents=discord.Intents.default(), application_id=int(os.environ["DISCORD_CLIENT_ID"]))
tree = app_commands.CommandTree(bot)
bot.tree = tree

async def api(method, path, **kwargs):
    async with bot.http_session.request(method, BASE + path, headers={"x-api-key": KEY}, **kwargs) as r:
        if r.status >= 400:
            raise RuntimeError(f"Roblox API HTTP {r.status}: {(await r.text())[:500]}")
        return await r.json() if r.content_type == "application/json" else {}

async def authorized(i):
    if i.user.id != OWNER:
        await i.response.send_message("Not authorized.", ephemeral=True)
        return False
    await i.response.defer(ephemeral=True, thinking=True)
    return True

async def notify(message):
    try:
        user = await bot.fetch_user(OWNER)
        await user.send(message)
        return True
    except discord.HTTPException:
        return False

async def owned(asset_id):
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
    e.set_image(url=f"https://www.roblox.com/asset-thumbnail/image?assetId={aid}&width=420&height=420&format=png")
    return e

async def upload(i, attachment, access, kind):
    if not await authorized(i):
        return
    if attachment.size > 10 * 1024 * 1024:
        raise ValueError("Maximum attachment size is 10 MB.")
    data = await attachment.read()
    with Image.open(io.BytesIO(data)) as im:
        if im.format not in ("PNG", "JPEG") or im.width * im.height > 16000000:
            raise ValueError("Use a PNG or JPEG under 16 megapixels.")
        fmt = im.format
        im.verify()
    name = attachment.filename.rsplit(".", 1)[0][:50] or "Image"
    form = FormData()
    form.add_field("request", json.dumps({"assetType": kind, "displayName": name, "description": "Uploaded through private asset manager", "creationContext": {"creator": {"groupId": str(GROUP)}}}), content_type="application/json")
    form.add_field("fileContent", data, filename="upload.png" if fmt == "PNG" else "upload.jpg", content_type="image/png" if fmt == "PNG" else "image/jpeg")
    result = await api("POST", "assets", data=form)
    operation = result.get("path")
    if not operation or not operation.startswith("operations/"):
        raise RuntimeError("Roblox did not return an operation ID.")
    await jobs.update_one({"operation": operation}, {"$setOnInsert": {"operation": operation, "name": name, "type": kind, "requested_access": access, "state": "pending", "group_id": GROUP}}, upsert=True)
    await i.followup.send(f"Upload submitted: {name}. Requested access: {access}. I will DM you when status changes. Access is not confirmed until verified in Roblox.", ephemeral=True)

async def poll():
    await bot.wait_until_ready()
    while not bot.is_closed():
        try:
            async for job in jobs.find({"state": "pending"}):
                try:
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
                        row = {"asset_id": aid, "group_id": GROUP, "name": job["name"], "type": job["type"], "status": "Uploaded; moderation unverified", "access": "Unverified", "requested_access": job["requested_access"]}
                        await assets.update_one({"asset_id": aid}, {"$setOnInsert": row}, upsert=True)
                        message = f"Upload processed: {job['name']} — asset ID {aid}. Moderation and access still need verification. Requested access: {job['requested_access']}. Manage access in Creator Hub."
                    await jobs.update_one({"_id": job["_id"]}, {"$set": {"state": "notification", "message": message}})
                except Exception:
                    logging.exception("Operation polling failed")
            async for row in assets.find({"status": {"$nin": ["Approved", "Rejected", "Archived"]}}):
                try:
                    live = await api("GET", "assets/" + row["asset_id"])
                    status = live.get("moderationResult", {}).get("moderationState", "")
                    if status in ("Approved", "Rejected", "MODERATION_STATE_APPROVED", "MODERATION_STATE_REJECTED"):
                        final = "Approved" if status.lower().endswith("approved") else "Rejected"
                        await assets.update_one({"_id": row["_id"]}, {"$set": {"status": final, "notice_pending": True}})
                except Exception:
                    logging.exception("Moderation lookup failed")
            async for row in assets.find({"notice_pending": True}):
                if await notify(f"{row['name']} ({row['asset_id']}): {row['status']}. Access remains unverified."):
                    await assets.update_one({"_id": row["_id"]}, {"$set": {"notice_pending": False}})
            async for job in jobs.find({"state": "notification"}):
                if await notify(job["message"]):
                    await jobs.update_one({"_id": job["_id"]}, {"$set": {"state": "done"}})
        except Exception:
            logging.exception("Polling failed")
        await asyncio.sleep(60)

@tree.command(name="decals", description="Upload a group decal")
@app_commands.allowed_installs(guilds=False, users=True)
@app_commands.allowed_contexts(guilds=True, dms=True, private_channels=True)
@app_commands.choices(access=[app_commands.Choice(name="Private", value="Private"), app_commands.Choice(name="Open Use", value="Open Use")])
async def decals(i: discord.Interaction, attachment: discord.Attachment, access: str):
    await upload(i, attachment, access, "Decal")

@tree.command(name="image", description="Upload a group image")
@app_commands.allowed_installs(guilds=False, users=True)
@app_commands.allowed_contexts(guilds=True, dms=True, private_channels=True)
@app_commands.choices(access=[app_commands.Choice(name="Private", value="Private"), app_commands.Choice(name="Open Use", value="Open Use")])
async def image(i: discord.Interaction, attachment: discord.Attachment, access: str):
    await upload(i, attachment, access, "Image")

@tree.command(name="list", description="List tracked group assets")
@app_commands.allowed_installs(guilds=False, users=True)
@app_commands.allowed_contexts(guilds=True, dms=True, private_channels=True)
async def list_assets(i: discord.Interaction, page: app_commands.Range[int, 1, 100000] = 1):
    if not await authorized(i): return
    rows = await assets.find({"group_id": GROUP}).sort("_id", -1).skip((page-1)*5).limit(5).to_list(length=5)
    await i.followup.send(f"Page {page}" if rows else "No assets on this page.", embeds=[embed(r) for r in rows], ephemeral=True)

@tree.command(name="view", description="View a tracked asset")
@app_commands.allowed_installs(guilds=False, users=True)
@app_commands.allowed_contexts(guilds=True, dms=True, private_channels=True)
async def view(i: discord.Interaction, asset_id: str):
    if not await authorized(i): return
    row = await assets.find_one({"asset_id": asset_id, "group_id": GROUP})
    if not row: raise ValueError("Asset not found.")
    await i.followup.send(embed=embed(row), ephemeral=True)

@tree.command(name="edit", description="Edit tracked asset metadata")
@app_commands.allowed_installs(guilds=False, users=True)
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
    await i.followup.send(f"Edit submitted to Roblox. Result: {str(result)[:1000]}", ephemeral=True)

@tree.command(name="delete", description="Archive a tracked asset if Roblox supports it")
@app_commands.allowed_installs(guilds=False, users=True)
@app_commands.allowed_contexts(guilds=True, dms=True, private_channels=True)
async def delete(i: discord.Interaction, asset_id: str, confirm: bool = False):
    if not await authorized(i): return
    await owned(asset_id)
    if not confirm:
        await i.followup.send("Archiving may affect experiences. Run again with confirm: True to request archiving.", ephemeral=True)
        return
    await i.followup.send(f"Automatic archiving is not enabled until the official endpoint is verified. Manage asset {asset_id} in Creator Hub.", ephemeral=True)

@tree.error
async def error(i, exc):
    logging.error("Command failed: %s", type(exc).__name__)
    msg = str(getattr(exc, "original", exc))[:800].replace(KEY, "[redacted]")
    if i.response.is_done():
        await i.followup.send("Error: " + msg, ephemeral=True)
    else:
        await i.response.send_message("Error: " + msg, ephemeral=True)

async def health(request):
    return web.json_response({"discord_ready": bot.is_ready()}, status=200 if bot.is_ready() else 503)

async def main():
    app = web.Application()
    app.router.add_get("/health", health)
    app.router.add_get("/", health)
    runner = web.AppRunner(app)
    await runner.setup()
    await web.TCPSite(runner, "0.0.0.0", int(os.getenv("PORT", "10000"))).start()
    try:
        async with bot:
            await bot.start(os.environ["DISCORD_TOKEN"])
    finally:
        await runner.cleanup()
        await db.client.close()

if __name__ == "__main__":
    asyncio.run(main())

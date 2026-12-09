# Banana Bot

A private Discord bot that uploads images and decals to a Roblox group via Roblox Open Cloud, tracks moderation, and DMs you status updates.

## Commands

| Command | What it does |
| --- | --- |
| `/decals` | Upload a PNG/JPEG (≤10 MB, ≤16 MP) as a group decal |
| `/image` | Upload a PNG/JPEG as a group image |
| `/list` | List tracked assets, 5 per page |
| `/view` | Show one tracked asset |
| `/edit` | Change a tracked asset's name or description |
| `/delete` | Explains how to archive an asset in Creator Hub |

Only the user IDs in `ALLOWED` (in `main.py`) and `DISCORD_OWNER_ID` can use commands. The bot leaves servers added by anyone else. Access (Private / Open Use) is recorded but not applied — set it in Creator Hub.

## Setup

1. Copy `.env.example` to `.env` and fill it in:
   - `DISCORD_TOKEN`, `DISCORD_CLIENT_ID`, `DISCORD_OWNER_ID`
   - `ROBLOX_API_KEY` (Open Cloud key with asset read/write for the group), `ROBLOX_GROUP_ID`
   - `MONGODB_URI`, `MONGODB_DATABASE`
2. `pip install -r requirements.txt`
3. `python main.py`

Give the bot **View Audit Log** in each server so it can verify who installed it. Without it the server stays unverified and commands there are refused.

## Deploying on Render

`render.yaml` defines a free web service with a `/health` endpoint. Free services sleep after ~15 minutes without web traffic, so ping `/health` every 10–14 minutes with a cron job. `/ready` returns 503 until the bot is logged in.

## Avoiding Discord rate limits

- Slash commands are only re-uploaded when they change (a hash is stored in MongoDB).
- If Discord returns HTTP 429 at login, the cooldown is saved in MongoDB and honored across restarts.
- DMs that fail with 403/404 are dropped instead of retried forever.
- Render's free plan shares outbound IPs with other apps, so a Discord IP ban can come from someone else's bot. If bans keep happening, move to a paid plan or a host with a dedicated IP.
- Batch changes into fewer pushes: every push redeploys and logs in again.

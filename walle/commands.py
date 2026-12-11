"""UNIT-7 slash commands: /ask, /mood, /status, /time."""

import re
import time
from datetime import datetime, timedelta, timezone
from functools import lru_cache
from zoneinfo import ZoneInfo, ZoneInfoNotFoundError, available_timezones

import discord
from discord import app_commands

from . import lines
from .companion import human_duration
from .config import OWNER_TZ

WALLE_YELLOW = 0xF2B33D
FOOTER = "UNIT-7"
STARTED = time.time()

ABBREVIATIONS = {
    "jst": "Asia/Tokyo", "kst": "Asia/Seoul", "cst": "America/Chicago", "est": "America/New_York",
    "edt": "America/New_York", "pst": "America/Los_Angeles", "pdt": "America/Los_Angeles",
    "mst": "America/Denver", "gmt": "Etc/GMT", "bst": "Europe/London", "cet": "Europe/Paris",
    "ist": "Asia/Kolkata", "aest": "Australia/Sydney", "sgt": "Asia/Singapore", "pht": "Asia/Manila",
    "wib": "Asia/Jakarta", "hkt": "Asia/Hong_Kong",
}
OFFSET = re.compile(r"^(?:utc|gmt)?\s*([+-])\s*(\d{1,2})(?::?(\d{2}))?$", re.I)


@lru_cache(maxsize=1)
def zone_names() -> tuple[str, ...]:
    return tuple(sorted(z for z in available_timezones() if "/" in z and not z.startswith(("Etc/", "SystemV/"))))


def resolve_timezone(text: str):
    """Accept 'Asia/Tokyo', 'tokyo', 'JST' or 'UTC+9'. Returns (tzinfo, label)."""
    raw = text.strip()
    if not raw:
        raise ValueError("Enter a timezone, like `Asia/Tokyo`, `tokyo`, `JST` or `UTC+9`.")
    key = raw.lower()
    if key in ("utc", "z"):
        return timezone.utc, "UTC"
    if key in ABBREVIATIONS:
        name = ABBREVIATIONS[key]
        return ZoneInfo(name), name
    match = OFFSET.match(key)
    if match:
        sign, hours, minutes = match.group(1), int(match.group(2)), int(match.group(3) or 0)
        if minutes >= 60 or hours > (12 if sign == "-" else 14):
            raise ValueError("Offsets go from UTC-12 to UTC+14.")
        delta = timedelta(hours=hours, minutes=minutes) * (-1 if sign == "-" else 1)
        label = f"UTC{sign}{hours}" + (f":{minutes:02d}" if minutes else "")
        return timezone(delta), label
    try:
        return ZoneInfo(raw), raw
    except (ZoneInfoNotFoundError, ValueError):
        pass
    wanted = key.replace(" ", "_")
    for name in zone_names():
        if name.lower() == wanted or name.lower().rsplit("/", 1)[-1] == wanted:
            return ZoneInfo(name), name
    for name in zone_names():
        if wanted in name.lower():
            return ZoneInfo(name), name
    raise ValueError(f"I couldn't find a timezone called `{raw[:50]}`. Try a city like `tokyo` or `UTC+9`.")


def card(title: str, description: str = "") -> discord.Embed:
    e = discord.Embed(title=title, description=description, color=WALLE_YELLOW)
    e.set_footer(text=FOOTER)
    return e


def setup(tree: app_commands.CommandTree, walle, *, authorized, everywhere, allowed):
    """Register UNIT-7's commands. `authorized` and `everywhere` come from main.py."""

    @tree.command(name="ask", description="Ask UNIT-7 anything")
    @everywhere
    @app_commands.describe(question="What do you want to ask?", private="Only you can see the answer")
    async def ask(i: discord.Interaction, question: app_commands.Range[str, 1, 1500], private: bool = False):
        if i.user.id not in allowed:
            await i.response.send_message(embed=card("Access denied", "UNIT-7 only takes assignments from its operators."), ephemeral=True)
            return
        if not walle.enabled:
            await i.response.send_message(embed=card("UNIT-7 is offline", "Its brain isn't connected (no Gemini key)."), ephemeral=True)
            return
        await i.response.defer(ephemeral=private, thinking=True)
        line = await walle.converse(question, where="through the /ask command")
        if line is None:
            await i.followup.send(lines.BUSY, ephemeral=private)
            return
        await i.followup.send(line, ephemeral=private, allowed_mentions=discord.AllowedMentions.none())
        await walle.record(line)

    @tree.command(name="mood", description="Show UNIT-7's current mood")
    @everywhere
    async def mood(i: discord.Interaction):
        if not await authorized(i):
            return
        if not walle.mood:
            await i.followup.send(embed=card("🤖 Mood: unknown", "UNIT-7's brain isn't connected."), ephemeral=True)
            return
        m = walle.mood.describe()
        e = card(f"{m['emoji']} UNIT-7 is feeling {m['label']}")
        if m["status"]:
            e.add_field(name="Status", value=m["status"], inline=False)
        if m["reason"]:
            e.add_field(name="Why", value=m["reason"].capitalize(), inline=False)
        if m["since"]:
            e.add_field(name="Since", value=f"<t:{int(m['since'])}:R>", inline=False)
        await i.followup.send(embed=e, ephemeral=True)

    @tree.command(name="status", description="Check on UNIT-7")
    @everywhere
    async def status(i: discord.Interaction):
        if not await authorized(i):
            return
        bot = i.client
        e = card("🤖 UNIT-7 status")
        e.add_field(name="Uptime", value=human_duration(time.time() - STARTED))
        e.add_field(name="Ping", value=f"{round(bot.latency * 1000)} ms" if bot.latency == bot.latency else "—")
        e.add_field(name="Servers", value=str(len(bot.guilds)))
        if walle.enabled:
            s = walle.store.state
            m = walle.mood.describe() if walle.mood else None
            if m:
                e.add_field(name="Mood", value=f"{m['emoji']} {m['label']}")
            v = walle.voice
            e.add_field(name="Brain (3 tiers)", value=f"{v.tier_summary()}\n{v.calls_today}/{v.daily_limit} thoughts today", inline=False)
            if walle.presence_tracked:
                presence = "online" if s.status == "online" else "offline"
                tracking = f"Presence: {presence}"
            else:
                tracking = "Presence: unavailable (using DM activity)"
            e.add_field(name="You", value=f"{tracking}\nSession #{s.session}", inline=False)
            features = [
                f"Typing reactions: {'on' if walle.config.typing_enabled else 'off'}",
                f"Server mentions: {'on' if walle.config.chat_in_servers else 'off'}",
                f"Mood status: {'on' if walle.config.mood_status else 'off'}",
            ]
            e.add_field(name="Features", value="\n".join(features), inline=False)
        else:
            e.add_field(name="Brain", value="Not connected (set GEMINI_API_KEY)", inline=False)
        await i.followup.send(embed=e, ephemeral=True)

    @tree.command(name="time", description="Check the time in any timezone")
    @everywhere
    @app_commands.describe(zone="City, timezone or offset, e.g. tokyo, Europe/London, PST, UTC+9")
    async def time_cmd(i: discord.Interaction, zone: str = ""):
        if not await authorized(i):
            return
        tz, label = resolve_timezone(zone) if zone else (OWNER_TZ, "JST")
        now = datetime.now(tz)
        offset = now.strftime("%z")
        e = card(f"🕰️ {now.strftime('%H:%M')}", f"**{now.strftime('%A, %d %B %Y')}**\n{label} (UTC{offset[:3]}:{offset[3:]})")
        await i.followup.send(embed=e, ephemeral=True)

    @time_cmd.autocomplete("zone")
    async def zone_autocomplete(i: discord.Interaction, current: str):
        needle = current.lower().replace(" ", "_")
        names = [n for n in zone_names() if needle in n.lower()] if needle else ["Asia/Tokyo", "Europe/London", "America/New_York", "America/Los_Angeles", "UTC"]
        return [app_commands.Choice(name=n, value=n) for n in names[:25]]

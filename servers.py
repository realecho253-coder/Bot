"""/server: find a public Roblox server for a game, using only Roblox's public web endpoints.

No cookies or credentials are used. Roblox does NOT publish the region of public servers, so
the command never claims one; it recommends by player count and FPS and says the location is
unknown. Roblox's own `ping` field is deliberately not shown: it isn't documented as measured
from the user, so it can't be trusted as a Japan latency.
"""

import asyncio
import logging
import re
import time
import uuid

import aiohttp
import discord
from discord import app_commands

log = logging.getLogger("walle.servers")

OMNI_SEARCH = "https://apis.roblox.com/search-api/omni-search"
LEGACY_SEARCH = "https://games.roblox.com/v1/games/list"
PLACE_TO_UNIVERSE = "https://apis.roblox.com/universes/v1/places/{place}/universe"
UNIVERSE_DETAILS = "https://games.roblox.com/v1/games"
SERVERS = "https://games.roblox.com/v1/games/{place}/servers/Public"

MAX_PAGES = 5            # 5 x 100 servers is plenty and keeps us far from rate limits
PAGE_DELAY = 0.4         # seconds between pages
CACHE_SECONDS = 30       # repeated requests for the same game reuse the last answer
USER_COOLDOWN = 8        # seconds between /server uses per user
ROBLOX_RED = 0xE2231A

REGIONS = [
    app_commands.Choice(name="Japan", value="Japan"),
    app_commands.Choice(name="South Korea", value="South Korea"),
    app_commands.Choice(name="Taiwan", value="Taiwan"),
    app_commands.Choice(name="Singapore", value="Singapore"),
    app_commands.Choice(name="Any", value="Any"),
]

_cache: dict[int, tuple[float, list[dict]]] = {}
_locks: dict[int, asyncio.Lock] = {}  # one fetch per place at a time
_last_use: dict[int, float] = {}


class RobloxLookupError(ValueError):
    """An error whose message is safe to show to the user (main.py's error handler shows ValueErrors)."""


async def get_json(session: aiohttp.ClientSession, url: str, params: dict | None = None):
    try:
        async with session.get(url, params=params, timeout=aiohttp.ClientTimeout(total=15)) as r:
            if r.status == 429:
                wait = r.headers.get("Retry-After", "")
                hint = f" Try again in about {wait} seconds." if wait.isdigit() else " Try again in a minute."
                raise RobloxLookupError("Roblox is rate limiting requests right now." + hint)
            if r.status in (400, 404):
                raise RobloxLookupError("Roblox says that game doesn't exist or has no public servers.")
            if r.status >= 400:
                raise RobloxLookupError(f"Roblox returned an error (HTTP {r.status}). Try again later.")
            return await r.json(content_type=None)
    except RobloxLookupError:
        raise
    except asyncio.TimeoutError:
        raise RobloxLookupError("Roblox took too long to answer. Try again.") from None
    except ValueError:  # not JSON (e.g. an HTML error page served with HTTP 200)
        raise RobloxLookupError("Roblox sent an unexpected reply. Try again later.") from None
    except aiohttp.ClientError:
        raise RobloxLookupError("Couldn't reach Roblox. Try again later.") from None


# --- game name -> place ID ---------------------------------------------------

def parse_place_id(text: str) -> int | None:
    """Accept a numeric Place ID or a roblox.com/games/<id> link."""
    text = text.strip()
    if text.isdigit():
        return int(text)
    match = re.search(r"roblox\.com/(?:[a-z\-]+/)?games/(\d+)", text, re.I)
    return int(match.group(1)) if match else None


def pick_game(data) -> tuple[int, str] | None:
    """Find the first game in an omni-search response. Parsed defensively: Roblox can change it."""
    for group in (data or {}).get("searchResults", []) or []:
        for item in group.get("contents", []) or []:
            place = item.get("rootPlaceId")
            if place and (item.get("contentType") in (None, "Game")):
                return int(place), str(item.get("name") or "Unknown game")
    return None


async def resolve_game(session, query: str) -> tuple[int, str]:
    """Return (place_id, game_name) for a game name, Place ID or game link."""
    place = parse_place_id(query)
    if place:
        return place, await place_name(session, place)

    try:
        data = await get_json(session, OMNI_SEARCH, {"searchQuery": query, "sessionId": str(uuid.uuid4()), "pageType": "all"})
        found = pick_game(data)
    except RobloxLookupError:
        found = None
    if found is None:
        # Older search endpoint as a fallback.
        try:
            data = await get_json(session, LEGACY_SEARCH, {"keyword": query, "model.maxRows": 5})
            for game in (data or {}).get("games", []) or []:
                if game.get("placeId"):
                    found = (int(game["placeId"]), str(game.get("name") or "Unknown game"))
                    break
        except RobloxLookupError:
            pass
    if found is None:
        raise RobloxLookupError(f"I couldn't find a Roblox game called **{query[:60]}**. Try the exact name, or paste its Place ID or link.")
    return found


async def place_name(session, place: int) -> str:
    """Best-effort game name for a Place ID; never fails the command."""
    try:
        uni = await get_json(session, PLACE_TO_UNIVERSE.format(place=place))
        universe = (uni or {}).get("universeId")
        if universe:
            details = await get_json(session, UNIVERSE_DETAILS, {"universeIds": universe})
            rows = (details or {}).get("data") or []
            if rows and rows[0].get("name"):
                return str(rows[0]["name"])
    except RobloxLookupError:
        pass
    return f"Place {place}"


# --- servers -------------------------------------------------------------------

async def fetch_servers(session, place: int) -> list[dict]:
    """Open public servers for a place, following pagination. Cached briefly."""
    async with _locks.setdefault(place, asyncio.Lock()):
        return await _fetch_servers_locked(session, place)


async def _fetch_servers_locked(session, place: int) -> list[dict]:
    cached = _cache.get(place)
    if cached and time.time() - cached[0] < CACHE_SECONDS:
        return cached[1]
    servers: list[dict] = []
    cursor = ""
    for page in range(MAX_PAGES):
        params = {"sortOrder": "Desc", "excludeFullGames": "true", "limit": 100}
        if cursor:
            params["cursor"] = cursor
        try:
            data = await get_json(session, SERVERS.format(place=place), params)
        except RobloxLookupError:
            if servers:  # rate limited or failed mid-way: use what we already have
                log.warning("Server list for place %s stopped after %s page(s)", place, page)
                break
            raise
        servers.extend(s for s in (data or {}).get("data", []) or [] if isinstance(s, dict) and s.get("id"))
        cursor = (data or {}).get("nextPageCursor") or ""
        if not cursor:
            break
        await asyncio.sleep(PAGE_DELAY)
    _cache[place] = (time.time(), servers)
    if len(_cache) > 50:
        _cache.pop(min(_cache, key=lambda k: _cache[k][0]), None)
    return servers


def rank_servers(servers: list[dict]) -> list[dict]:
    """Best first: populated (so it's active) but with room to join, then smooth FPS.

    Region is unknown, so it plays no part in the ranking.
    """
    def n(s, key):  # Roblox occasionally sends null for counts
        try:
            return int(s.get(key) or 0)
        except (TypeError, ValueError):
            return 0

    usable = [s for s in servers if 0 < n(s, "playing") < n(s, "maxPlayers")]
    comfortable = [s for s in usable if n(s, "maxPlayers") - n(s, "playing") >= 2] or usable  # leave a seat for friends
    return sorted(comfortable, key=lambda s: (-n(s, "playing"), -float(s.get("fps") or 0)))


def join_url(place: int, job_id: str) -> str:
    return f"https://www.roblox.com/games/start?placeId={place}&gameInstanceId={job_id}"


def build_embed(name: str, place: int, ranked: list[dict], total: int, region: str) -> discord.Embed:
    e = discord.Embed(title=f"🌐 {name}"[:250], url=f"https://www.roblox.com/games/{place}", color=ROBLOX_RED)
    best = ranked[0]
    e.add_field(
        name="Recommended server",
        value=(
            f"**Location:** unknown (Roblox doesn't publish server regions)\n"
            f"**Players:** {best['playing']}/{best['maxPlayers']}\n"
            f"**Server FPS:** {float(best.get('fps') or 0):.0f}\n"
            f"[**Join this server**]({join_url(place, best['id'])})"
        ),
        inline=False,
    )
    if len(ranked) > 1:
        others = "\n".join(
            f"• {s['playing']}/{s['maxPlayers']} players, {float(s.get('fps') or 0):.0f} FPS • [join]({join_url(place, s['id'])})"
            for s in ranked[1:4]
        )
        e.add_field(name="Other open servers", value=others, inline=False)
    note = (
        f"I checked {total} open public server{'s' if total != 1 else ''}. "
        "Pressing **Play** on the game page lets Roblox pick a server near you automatically."
    )
    if region != "Any":
        note = (
            f"You asked for {region}, but Roblox doesn't say where public servers are, so I can't filter by region "
            "and won't guess. " + note
        )
    e.description = note
    e.set_footer(text="WALL-E • Roblox public servers")
    return e


# --- command -------------------------------------------------------------------

def setup(tree: app_commands.CommandTree, *, authorized, everywhere, flavor=None):
    @tree.command(name="server", description="Find a public Roblox server for a game")
    @everywhere
    @app_commands.describe(
        game="Game name, Place ID or roblox.com link",
        region="Preferred region (Roblox doesn't publish server regions, so this is only noted)",
    )
    @app_commands.choices(region=REGIONS)
    async def server(i: discord.Interaction, game: app_commands.Range[str, 1, 100], region: str = "Any"):
        if not await authorized(i):
            return
        now = time.time()
        if now - _last_use.get(i.user.id, 0) < USER_COOLDOWN:
            raise RobloxLookupError("Easy there! Wait a few seconds before searching again.")
        _last_use[i.user.id] = now

        session = i.client.http_session
        place, name = await resolve_game(session, game)
        servers = await fetch_servers(session, place)
        ranked = rank_servers(servers)
        if not ranked:
            raise RobloxLookupError(f"**{name}** has no open public servers right now (or the game is private).")
        embed = build_embed(name, place, ranked, len(servers), region)
        if flavor:
            embed.description += f"\n\n*{await flavor('success', '/server', name)}*"
        await i.followup.send(embed=embed, ephemeral=True)

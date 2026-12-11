"""Startup safety for the Discord client.

* Cooldown: a Discord/Cloudflare "wait" is saved in MongoDB, so a restart, redeploy or wake-up
  never logs in early. If MongoDB can't be read, no login happens (fail closed).
* Lease: one MongoDB lease so two processes (for example an old and a new Render instance during a
  deploy) never run the bot at the same time.
* Diagnostics: one log line per failure with the stage, request, status, Discord error code,
  Retry-After, scope and whether it was Discord JSON or Cloudflare HTML. Never any secrets.
* Supervisor: runs login, gateway and the optional startup work as separate stages, so only a real
  login/gateway failure restarts the client. discord.py keeps handling normal gateway reconnects.
"""

import asyncio
import logging
import math
import os
import time
import uuid
from datetime import datetime, timedelta, timezone
from urllib.parse import urlsplit

import discord
from pymongo.errors import DuplicateKeyError

JST = timezone(timedelta(hours=9), "JST")
HOST_ID = os.getenv("RENDER_INSTANCE_ID") or None  # the same on every process started in one Render container
INSTANCE_ID = f"{HOST_ID or 'local'}-{uuid.uuid4().hex[:8]}"

COOLDOWN_ID = "discord_login_cooldown"
ATTEMPT_ID = "discord_login_attempt"
CLEARED_ID = "discord_login_cooldown_cleared"
CLEAR_MIN_GAP = 1800.0   # a left-on CLEAR_SAVED_COOLDOWN switch clears at most once per 30 minutes
LEASE_ID = "bot_instance_lease"
FIRST_RETRY = 30.0          # seconds after the first non-429 failure
MAX_RETRY = 900.0           # cap for non-429 failures
FALLBACK_429 = (900.0, 7200.0)  # used only when a 429 carries no Retry-After
STABLE_AFTER = 600.0        # a session this long counts as healthy and resets the backoff

_SAFE_HEADERS = ("Retry-After", "X-RateLimit-Scope", "X-RateLimit-Global", "Via", "CF-Ray", "Content-Type")


def fmt_time(ts: float) -> str:
    moment = datetime.fromtimestamp(ts, timezone.utc)
    return f"{moment:%Y-%m-%d %H:%M:%S} UTC / {moment.astimezone(JST):%H:%M:%S} JST"


# --- Diagnostics -----------------------------------------------------------------

def _header(headers, name):
    if not headers:
        return None
    try:
        value = headers.get(name)
        if value is not None:
            return value
        lowered = name.lower()
        for key in headers:
            if str(key).lower() == lowered:
                return headers[key]
    except Exception:
        return None
    return None


def retry_after(exc) -> float:
    """Seconds Discord (or Cloudflare) asked for; 0 when there is no usable header."""
    response = getattr(exc, "response", None)
    try:
        value = float(_header(getattr(response, "headers", None), "Retry-After") or 0)
    except (TypeError, ValueError):
        return 0.0
    return value if math.isfinite(value) and value > 0 else 0.0


def _safe_path(url) -> str:
    try:
        path = urlsplit(str(url)).path
    except Exception:
        return "?"
    # Never print anything token-like: webhook tokens and similar long segments are masked.
    return "/".join("<redacted>" if len(part) > 40 else part for part in path.split("/")) or "/"


def describe_error(exc, stage: str) -> dict:
    """A log-safe summary of an HTTP error. Only whitelisted headers and a sanitized path are used."""
    response = getattr(exc, "response", None)
    headers = getattr(response, "headers", None)
    status = getattr(exc, "status", None) or getattr(response, "status", None)
    body = getattr(exc, "text", "")
    content_type = str(_header(headers, "Content-Type") or "").lower()
    looks_html = "html" in content_type or (isinstance(body, str) and body.lstrip()[:15].lower().startswith(("<!doctype", "<html")))
    via_missing = status == 429 and _header(headers, "Via") is None
    return {
        "stage": stage,
        "type": type(exc).__name__,
        "method": getattr(response, "method", None),
        "path": _safe_path(getattr(response, "url", "")) if response is not None else None,
        "status": status,
        "code": getattr(exc, "code", None),
        "retry_after": retry_after(exc) or None,
        "scope": _header(headers, "X-RateLimit-Scope"),
        "kind": "cloudflare-html" if (looks_html or via_missing) else ("discord-json" if response is not None else "no-response"),
        "ray": _header(headers, "CF-Ray"),
    }


def log_failure(log: logging.Logger, info: dict, until: float | None = None):
    parts = [f"{key}={value}" for key, value in info.items() if value not in (None, "")]
    parts.append(f"instance={INSTANCE_ID}")
    if until:
        parts.append(f"next_attempt={fmt_time(until)}")
    log.warning("Discord request failed: %s", " ".join(parts))


# --- Persisted cooldown -----------------------------------------------------------

class Cooldown:
    def __init__(self, runtime, clock=time.time):
        self.runtime = runtime
        self.clock = clock

    async def until(self) -> float:
        record = await self.runtime.find_one({"_id": COOLDOWN_ID})
        return float((record or {}).get("until", 0))

    async def save(self, until: float):
        await self.runtime.update_one({"_id": COOLDOWN_ID}, {"$max": {"until": until}}, upsert=True)

    async def last_attempt(self) -> float:
        record = await self.runtime.find_one({"_id": ATTEMPT_ID})
        return float((record or {}).get("at", 0))

    async def record_attempt(self):
        await self.runtime.update_one({"_id": ATTEMPT_ID}, {"$set": {"at": self.clock()}}, upsert=True)

    async def clear_once(self, min_gap: float = CLEAR_MIN_GAP) -> bool:
        """Delete the saved cooldown (owner's explicit switch). Refuses if it was already cleared a moment
        ago, so a left-on switch can't wipe a fresh 429 that was saved right after the last login."""
        last = await self.runtime.find_one({"_id": CLEARED_ID})
        if last and self.clock() - float(last.get("at", 0)) < min_gap:
            return False
        await self.runtime.delete_one({"_id": COOLDOWN_ID})
        await self.runtime.update_one({"_id": CLEARED_ID}, {"$set": {"at": self.clock()}}, upsert=True)
        return True


# --- Single-instance lease ----------------------------------------------------------

class Lease:
    """An expiring MongoDB lease. Whoever holds it may talk to Discord; everyone else waits."""

    def __init__(self, runtime, owner: str = INSTANCE_ID, ttl: float = 30.0, clock=time.time, host: str | None = HOST_ID):
        self.runtime = runtime
        self.owner = owner
        self.ttl = ttl
        self.clock = clock
        self.host = host  # container id; a lease left by an earlier process in the same container is dead

    async def try_acquire(self) -> bool:
        now = self.clock()
        free = [{"until": {"$lt": now}}, {"owner": self.owner}]
        if self.host:
            # A process that ran in this same container before us (hibernate/wake, crash restart) can no longer
            # be alive, so its unexpired lease must not block us for the whole ttl.
            free.append({"host": self.host})
        try:
            await self.runtime.update_one(
                {"_id": LEASE_ID, "$or": free},
                {"$set": {"owner": self.owner, "host": self.host, "until": now + self.ttl}},
                upsert=True,
            )
            return True
        except DuplicateKeyError:
            return False  # the document exists and somebody else holds an unexpired lease

    async def holder(self) -> str:
        """Who holds the lease and for how long, for the log. Never raises."""
        try:
            record = await self.runtime.find_one({"_id": LEASE_ID}) or {}
            left = float(record.get("until", 0)) - self.clock()
            return f"{record.get('owner')} (expires in {max(0.0, left):.0f}s)"
        except Exception:
            return "unknown"

    async def renew(self) -> bool:
        result = await self.runtime.update_one(
            {"_id": LEASE_ID, "owner": self.owner}, {"$set": {"until": self.clock() + self.ttl}}
        )
        return result.matched_count == 1

    async def release(self):
        try:
            await self.runtime.update_one({"_id": LEASE_ID, "owner": self.owner}, {"$set": {"until": 0}})
        except Exception:
            pass  # it expires on its own within `ttl` seconds


# --- Supervisor ----------------------------------------------------------------------

class Supervisor:
    """Owns the login loop. `bot` is a discord.Client; `after_ready` is optional startup work."""

    def __init__(self, bot, token: str, runtime, log: logging.Logger, after_ready=None, *,
                 lease_ttl: float = 30.0, lease_poll: float = 5.0, margin: float = 5.0, clear_cooldown: bool = False,
                 min_gap: float = 0.0, on_stop=None, clock=time.time):
        self.bot, self.token, self.log, self.after_ready, self.clock = bot, token, log, after_ready, clock
        self.on_stop = on_stop  # async callback: this process stopped serving on purpose (runs before the lease is released)
        self.cooldown = Cooldown(runtime, clock)
        self.lease = Lease(runtime, ttl=lease_ttl, clock=clock)
        self.lease_poll = lease_poll
        self.margin = margin  # added to Discord's Retry-After; never subtracted
        self.min_gap = min_gap  # least seconds between two login attempts, even across restarts
        self.clear_cooldown = clear_cooldown  # delete the saved cooldown once at startup (CLEAR_SAVED_COOLDOWN)
        self.shutdown = asyncio.Event()
        self.lost = asyncio.Event()
        self._wake = asyncio.Event()  # set by shutdown or a lost lease
        self.state = "starting"
        self.stage = "login"
        self.fatal: str | None = None
        self.connected_at = 0.0
        self.attempts = 0  # login attempts this process has made

    # -- control ---------------------------------------------------------------------

    def request_shutdown(self):
        """Called from SIGTERM/SIGINT: stop Discord activity, then let main() release the lease."""
        self.shutdown.set()
        self._wake.set()
        task = asyncio.get_running_loop().create_task(self._close_bot())
        task.add_done_callback(lambda t: t.exception() if not t.cancelled() else None)

    async def _close_bot(self):
        try:
            await self.bot.close()
        except Exception:
            self.log.warning("Error while closing the Discord client", exc_info=True)

    async def _nap(self, seconds: float):
        """Sleep, but wake early on shutdown or a lost lease."""
        if not self._stopping():
            self._wake.clear()
        try:
            await asyncio.wait_for(self._wake.wait(), timeout=max(0.0, seconds))
        except asyncio.TimeoutError:
            pass
        await asyncio.sleep(0)  # always yield, so a set flag can never turn a retry loop into a busy loop

    def _stopping(self) -> bool:
        return self.shutdown.is_set() or self.lost.is_set()

    # -- lease -------------------------------------------------------------------------

    async def _acquire(self) -> bool:
        announced = False
        while not self.shutdown.is_set():
            try:
                if await self.lease.try_acquire():
                    self.lost.clear()
                    return True
                if not announced:
                    self.log.info("Another instance owns the bot lease; waiting (instance=%s, holder=%s)",
                                  INSTANCE_ID, await self.lease.holder())
                    announced = True
            except Exception as exc:
                self.log.warning("Cannot reach MongoDB for the lease (%s); not logging in", type(exc).__name__)
            self.state = "waiting for instance lease"
            await self._nap(self.lease_poll)
        return False

    async def _keep(self):
        last_ok = self.clock()
        interval = max(0.05, self.lease.ttl / 3)
        while not self.shutdown.is_set():
            await asyncio.sleep(interval)
            try:
                if await self.lease.renew():
                    last_ok = self.clock()
                    continue
                reason = "another instance took the lease"
            except Exception as exc:
                if self.clock() - last_ok < self.lease.ttl * 0.8:
                    self.log.warning("Lease renewal failed (%s); will retry", type(exc).__name__)
                    continue
                reason = "the lease could not be verified (MongoDB unreachable)"
            self.log.error("Lost the bot lease: %s. Stopping Discord activity.", reason)
            self.lost.set()
            self._wake.set()
            await self._close_bot()
            return

    # -- cooldown ----------------------------------------------------------------------

    async def _wait_cooldown(self):
        """No Discord request is made while this runs. Fails closed if MongoDB is unreadable."""
        shown = 0.0
        while not self._stopping():
            try:
                until = await self.cooldown.until()
                if self.min_gap > 0:  # also keep a minimum gap since the last login attempt
                    until = max(until, await self.cooldown.last_attempt() + self.min_gap)
            except Exception as exc:
                self.log.warning("Cooldown storage unavailable (%s); login paused", type(exc).__name__)
                self.state = "paused: cooldown storage unavailable"
                await self._nap(60)
                continue
            remaining = until - self.clock()
            if remaining <= 0:
                return
            if until != shown:
                shown = until
                self.log.info("Discord login on hold until %s (%.0f seconds): saved wait or minimum gap between attempts", fmt_time(until), remaining)
            self.state = f"cooldown until {fmt_time(until)}"
            await self._nap(min(remaining, 600))  # re-read now and then in case another instance extended it

    # -- one login session -----------------------------------------------------------------

    async def _session(self):
        init = None
        async with self.bot:
            try:
                self.stage = "login"
                self.state = "logging in"
                self.attempts += 1
                await self.bot.login(self.token)
                if self.after_ready is not None:
                    init = asyncio.create_task(self._optional_startup())
                self.stage = "gateway"
                self.state = "connecting to the gateway"
                await self.bot.connect(reconnect=True)
            finally:
                if init is not None:
                    init.cancel()
                    await asyncio.gather(init, return_exceptions=True)

    async def _optional_startup(self):
        """Runs once the gateway is ready. Nothing here can restart the Discord login."""
        try:
            await self.bot.wait_until_ready()
            self.connected_at = self.clock()
            self.state = "connected"
            await self.after_ready()
        except asyncio.CancelledError:
            raise
        except Exception:
            self.log.warning("Optional startup work failed; the bot stays connected", exc_info=True)

    async def _clear_saved_cooldown(self):
        self.clear_cooldown = False  # once per process
        try:
            until = await self.cooldown.until()
            if await self.cooldown.clear_once():
                self.log.warning(
                    "CLEAR_SAVED_COOLDOWN is on: deleted the saved Discord cooldown%s. Logging in now. Turn the setting "
                    "off again, or every restart will ignore Discord's wait.",
                    f" (it ran until {fmt_time(until)})" if until > self.clock() else "",
                )
            else:
                self.log.warning("CLEAR_SAVED_COOLDOWN is on but the cooldown was already cleared in the last 30 minutes; keeping the current one")
        except Exception as exc:
            self.log.warning("Could not clear the saved cooldown (%s); keeping it", type(exc).__name__)

    async def _wait_forever(self, why: str):
        self.fatal = why
        self.state = f"stopped: {why}"
        self.log.error("%s", why)
        while not self._stopping():
            await self._nap(3600)

    async def _serve(self):
        delay = FIRST_RETRY
        fallback_429 = FALLBACK_429[0]
        if self.fatal:  # a bad token or denied access stays stopped until redeployed
            return await self._wait_forever(self.fatal)
        if self.clear_cooldown:
            await self._clear_saved_cooldown()
        while not self._stopping():
            await self._wait_cooldown()
            if self._stopping():
                return
            self.connected_at = 0.0
            try:
                if self.min_gap > 0:
                    await self.cooldown.record_attempt()  # counted before the request, so a crash can't skip it
                await self._session()
                if self._stopping():
                    return
                until, why = self.clock() + FIRST_RETRY, "the gateway closed without an error"
            except discord.LoginFailure:
                return await self._wait_forever("Discord token rejected. Fix DISCORD_TOKEN and redeploy. Not retrying.")
            except discord.PrivilegedIntentsRequired:
                return await self._wait_forever(
                    "Discord refused a privileged intent. Enable Presence, Server Members and Message Content in the "
                    "Developer Portal (Bot > Privileged Gateway Intents), then redeploy. To run without them, "
                    "set WALLE_PRESENCE_ENABLED=false and WALLE_HOME_CHANNEL_ID=0."
                )
            except asyncio.CancelledError:
                raise
            except Exception as exc:
                if self._stopping():
                    return
                info = describe_error(exc, self.stage)
                status = info["status"]
                if status in (401, 403):
                    log_failure(self.log, info)
                    return await self._wait_forever(f"Discord access denied (HTTP {status}). Fix configuration and redeploy.")
                if self.connected_at and self.clock() - self.connected_at >= STABLE_AFTER:
                    delay, fallback_429 = FIRST_RETRY, FALLBACK_429[0]  # it ran fine for a while; start over
                if status == 429:
                    wait = retry_after(exc)  # Discord's full request, never shortened
                    if wait <= 0:
                        wait, fallback_429 = fallback_429, min(fallback_429 * 2, FALLBACK_429[1])
                    until = self.clock() + wait + self.margin
                else:
                    until = self.clock() + delay
                    delay = min(delay * 2, MAX_RETRY)
                log_failure(self.log, info, until)
                why = f"{info['type']} at {info['stage']}"
            # Save it so a restart, redeploy or wake-up honors it. If MongoDB is down, stay put.
            while not self._stopping():
                try:
                    await self.cooldown.save(until)
                    break
                except Exception as exc:
                    self.log.warning("Cannot persist the cooldown (%s); login paused", type(exc).__name__)
                    self.state = "paused: cannot save cooldown"
                    await self._nap(60)
            self.log.info("Will retry after: %s", why)
            self.bot.clear()

    async def run(self):
        while not self.shutdown.is_set():
            if not await self._acquire():
                return
            keeper = asyncio.create_task(self._keep())
            try:
                await self._serve()
            finally:
                keeper.cancel()
                await asyncio.gather(keeper, return_exceptions=True)
                if self.on_stop is not None:
                    try:
                        await self.on_stop()  # before the release, so the next instance never sees a stale "unclean" mark
                    except Exception:
                        self.log.warning("on_stop hook failed", exc_info=True)
                await self.lease.release()
            if self.shutdown.is_set():
                return
            if self.lost.is_set():
                self.lost.clear()
                self._wake.clear()
                self.bot.clear()  # re-open the client; loop back to re-acquire the lease


# --- Request pacing ---------------------------------------------------------------------

def install_pacer(http, min_interval: float):
    """Space out the START of every Discord REST request by at least `min_interval` seconds.

    discord.py already waits out Discord's per-route limits; this adds one global floor on top, so a
    burst (many DMs, many deletes, a retry loop) can never become a flood. The request itself is not
    serialized: only its start time is spaced, so slow requests don't block each other.
    """
    if min_interval <= 0 or getattr(http, "_paced", False):
        return
    original = http.request
    lock = asyncio.Lock()
    last = [0.0]

    async def paced(route, **kwargs):
        async with lock:
            loop = asyncio.get_running_loop()
            wait = last[0] + min_interval - loop.time()
            if wait > 0:
                await asyncio.sleep(wait)
            last[0] = loop.time()
        return await original(route, **kwargs)

    http.request = paced
    http._paced = True

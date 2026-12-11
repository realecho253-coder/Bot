"""Crash safety net for the bot.

* Supervised tasks: background tasks that die are restarted with a growing delay, never in a tight loop.
* Crash reports: every failure is written to MongoDB (a short, secret-free summary, deduplicated), so a
  report survives even if the whole process dies.
* Heartbeat: a "last sign of life" record. If a run ends without a clean shutdown (a crash, a memory-limit
  kill, a platform restart), the next run notices and reports it.
* Memory watch: a warning before the process gets close to the host's memory limit.
* Owner alert: once the bot is back (a task running again, or a new process ready) it sends the owner ONE
  direct message saying there might be a problem. Alerts are batched and rate limited, so a crash loop can
  never turn into a flood of messages or Discord requests, and nothing here ever logs in to Discord.

Nothing in this module may raise into the rest of the bot: recording or alerting problems are logged only.
"""

import asyncio
import logging
import os
import re
import time
import traceback
from datetime import datetime

from lifecycle import JST, fmt_time

REPORTS_ID = "guard_reports"
HEARTBEAT_ID = "guard_heartbeat"
ALERT_ID = "guard_alert"

MAX_REPORTS = 20
RESTART_MIN = 5.0          # first restart delay for a crashed background task
RESTART_MAX = 300.0        # longest delay between restarts
STABLE_AFTER = 600.0       # a run this long resets the restart delay
RECOVERED_AFTER = 60.0     # a restarted task that stays up this long counts as recovered
FAILING_AFTER = 3          # consecutive crashes before a report says "still failing"
SEND_TIMEOUT = 30.0        # give up on one alert DM after this long (it is retried later)
SAME_ERROR_GAP = 5.0       # the same error is written to MongoDB at most this often
MEMORY_REPEAT = 6 * 3600   # one memory warning per this many seconds
DELIVERABLE = ("recovered", "restarted", "failing", "warning")  # "retrying" waits until the outcome is known

_SECRET_NAME = re.compile(r"TOKEN|KEY|SECRET|PASSWORD|PASS|URI|DSN", re.I)
_PATTERNS = (
    (re.compile(r"mongodb(?:\+srv)?://[^\s/@]+@"), "mongodb://[secret]@"),
    (re.compile(r"[\w-]{23,28}\.[\w-]{6,7}\.[\w-]{27,}"), "[token]"),
    (re.compile(r"AIza[0-9A-Za-z_\-]{30,}"), "[key]"),
    (re.compile(r"(?i)bearer\s+[\w.\-]+"), "Bearer [token]"),
)
_HERE = os.path.dirname(os.path.abspath(__file__))


# --- Small helpers -------------------------------------------------------------

def env_number(name: str, default, cast=float, minimum=None):
    """Read a numeric setting. A bad value falls back to the default instead of crashing the bot at startup."""
    raw = (os.getenv(name) or "").strip()
    if not raw:
        return default
    try:
        value = cast(raw)
    except (TypeError, ValueError):
        logging.getLogger("walle.bot").warning("%s is not a valid number; using the default %s", name, default)
        return default
    if minimum is not None and value < minimum:
        logging.getLogger("walle.bot").warning("%s is below the minimum %s; using the default %s", name, minimum, default)
        return default
    return value


def env_flag(name: str, default: bool) -> bool:
    raw = (os.getenv(name) or "").strip().lower()
    if not raw:
        return default
    return raw in ("1", "true", "yes", "on")


def sanitize(text, limit: int = 300) -> str:
    """Shorten text and remove anything that looks like a secret before it is stored or sent."""
    text = str(text)
    for name, value in os.environ.items():
        if _SECRET_NAME.search(name) and len(value) >= 8 and value in text:
            text = text.replace(value, "[secret]")
    for pattern, replacement in _PATTERNS:
        text = pattern.sub(replacement, text)
    text = " ".join(text.split())
    return text if len(text) <= limit else text[: limit - 1] + "…"


def describe(exc: BaseException) -> dict:
    """Type, the most useful place in OUR code, and a sanitized message. No full traceback, no locals."""
    frames = traceback.extract_tb(exc.__traceback__) if exc.__traceback__ else []
    mine = [f for f in frames if os.path.abspath(f.filename).startswith(_HERE)]
    frame = (mine or frames or [None])[-1]
    where = f"{os.path.basename(frame.filename)}:{frame.lineno} in {frame.name}" if frame else "unknown"
    return {"type": type(exc).__name__, "where": where, "message": sanitize(exc)}


def rss_mb() -> float | None:
    """Resident memory of this process in MB (Linux), or None if it can't be read."""
    try:
        with open("/proc/self/status") as status:
            for line in status:
                if line.startswith("VmRSS:"):
                    return int(line.split()[1]) / 1024
    except (OSError, ValueError, IndexError):
        pass
    return None


# --- The guard ---------------------------------------------------------------------

class CrashGuard:
    """`coll` is the MongoDB `runtime` collection, `send(text)` DMs the owner (True sent, False try again
    later, None can't be delivered), and `is_ready()` says whether the Discord client is connected."""

    def __init__(self, coll, instance: str, log: logging.Logger, *, send=None, is_ready=lambda: True,
                 clock=time.time, enabled: bool = True, min_gap: float = 1800.0, max_per_day: int = 6,
                 retry_gap: float = 300.0, memory_warn_mb: float = 400.0, interval: float = 60.0,
                 restart_min: float = RESTART_MIN, restart_max: float = RESTART_MAX,
                 stable_after: float = STABLE_AFTER, recovered_after: float = RECOVERED_AFTER):
        self.coll, self.instance, self.log, self.send, self.is_ready, self.clock = coll, instance, log, send, is_ready, clock
        self.enabled, self.min_gap, self.max_per_day, self.retry_gap = enabled, min_gap, max_per_day, retry_gap
        self.memory_warn_mb, self.interval = memory_warn_mb, interval
        self.restart_min, self.restart_max = restart_min, restart_max
        self.stable_after, self.recovered_after = stable_after, recovered_after
        self.started = clock()
        self._lock = asyncio.Lock()
        self._hint = False          # True when there may be something to deliver (saves MongoDB reads)
        self._last_try = 0.0        # last time a delivery was attempted
        self._last_write: dict[str, tuple[float, str]] = {}
        self._skipped: dict[str, int] = {}
        self._mem_warned_at = 0.0
        self._watch_task: asyncio.Task | None = None
        self._tasks: set[asyncio.Task] = set()
        self._stopped = False

    # -- reports ---------------------------------------------------------------------

    async def _load(self) -> list[dict]:
        doc = await self.coll.find_one({"_id": REPORTS_ID})
        return list((doc or {}).get("items", []))

    async def _save(self, items: list[dict]):
        await self.coll.update_one({"_id": REPORTS_ID}, {"$set": {"items": items[-MAX_REPORTS:]}}, upsert=True)

    async def record(self, source: str, exc: BaseException | None = None, *, kind: str | None = None,
                     summary: str | None = None, state: str = "warning") -> None:
        """Store one failure. Never raises. The same error within a few seconds is only counted."""
        if not self.enabled:
            return
        try:
            info = describe(exc) if exc is not None else {"type": kind or "problem", "where": "", "message": ""}
            if kind:
                info["type"] = kind
            if summary:
                info["message"] = sanitize(summary, 500)
            signature = f"{source}|{info['type']}|{info['where']}"
            now = self.clock()
            last_at, last_state = self._last_write.get(signature, (0.0, ""))
            if now - last_at < SAME_ERROR_GAP and state == last_state:
                self._skipped[signature] = self._skipped.get(signature, 0) + 1
                return
            async with self._lock:
                items = await self._load()
                extra = self._skipped.pop(signature, 0)
                for item in items:
                    if item.get("sig") == signature:
                        item.update(count=item.get("count", 1) + 1 + extra, last_at=now, state=state, message=info["message"])
                        break
                else:
                    items.append({"sig": signature, "source": source, "type": info["type"], "where": info["where"],
                                  "message": info["message"], "state": state, "count": 1 + extra,
                                  "first_at": now, "last_at": now, "instance": self.instance})
                await self._save(items)
                self._last_write[signature] = (now, state)
                self._hint = True
        except Exception as problem:
            self.log.warning("Could not store a crash report (%s)", type(problem).__name__)

    async def _mark(self, source: str, old: tuple, new: str):
        try:
            async with self._lock:
                items = await self._load()
                changed = False
                for item in items:
                    if item.get("source") == source and item.get("state") in old:
                        item["state"] = new
                        changed = True
                if changed:
                    await self._save(items)
                    self._hint = True
        except Exception as problem:
            self.log.warning("Could not update a crash report (%s)", type(problem).__name__)

    # -- supervised background tasks ------------------------------------------------------

    def supervise(self, name: str, factory) -> asyncio.Task:
        """Run `factory()` as a task that is restarted (with a growing delay) if it raises."""
        return asyncio.get_running_loop().create_task(self._supervised(name, factory), name=f"guard:{name}")

    async def _supervised(self, name: str, factory):
        loop = asyncio.get_running_loop()
        delay, streak = self.restart_min, 0
        while True:
            started = loop.time()
            recover = None
            if streak:
                recover = loop.call_later(self.recovered_after, self._spawn_recovered, name)
            try:
                await factory()
                if recover:
                    recover.cancel()
                return
            except asyncio.CancelledError:
                if recover:
                    recover.cancel()
                raise
            except Exception as exc:
                if recover:
                    recover.cancel()
                if loop.time() - started >= self.stable_after:
                    delay, streak = self.restart_min, 0
                streak += 1
                state = "failing" if streak >= FAILING_AFTER else "retrying"
                self.log.error("Background task %s crashed (crash %d in a row); restarting in %.0f s", name, streak, delay, exc_info=True)
                await self.record(name, exc, state=state)
                await asyncio.sleep(delay)
                delay = min(delay * 2, self.restart_max)

    def _spawn_recovered(self, name: str):
        self._spawn(self._mark(name, ("retrying", "failing"), "recovered"))

    def _spawn(self, coro):
        task = asyncio.get_running_loop().create_task(coro)
        self._tasks.add(task)
        task.add_done_callback(self._tasks.discard)

    # -- heartbeat, memory, delivery ------------------------------------------------------

    async def start(self):
        """Call once the Discord client is ready and this process holds the instance lease."""
        if not self.enabled or self._watch_task is not None:
            return
        try:
            await self._check_previous_run()
        except Exception as problem:
            self.log.warning("Could not check the previous run (%s)", type(problem).__name__)
        try:
            self._hint = bool(await self._load())  # reports left by a previous process must be delivered by this one
        except Exception as problem:
            self._hint = True  # can't tell; the watch loop will look again
            self.log.warning("Could not read saved crash reports (%s)", type(problem).__name__)
        self._stopped = False
        self._watch_task = self.supervise("guard-watch", self._watch)

    async def _check_previous_run(self):
        previous = await self.coll.find_one({"_id": HEARTBEAT_ID})
        if previous and not previous.get("clean") and previous.get("instance") != self.instance:
            memory = previous.get("rss_mb")
            await self.record(
                "process", kind="unclean_exit", state="restarted",
                summary=(f"The previous run ({previous.get('instance', '?')}) stopped without a clean shutdown. "
                         f"Last sign of life: {fmt_time(previous.get('at', 0))}"
                         + (f", using about {memory:.0f} MB of memory" if memory else "")
                         + ". It may have crashed or been killed, for example for using too much memory."))
        await self._beat(clean=False)

    async def _beat(self, clean: bool):
        if self._stopped and not clean:
            return
        memory = rss_mb()
        await self.coll.update_one(
            {"_id": HEARTBEAT_ID},
            {"$set": {"instance": self.instance, "at": self.clock(), "clean": clean, "started": self.started,
                      "rss_mb": round(memory, 1) if memory else None}},
            upsert=True,
        )

    async def _watch(self):
        while True:
            for step in (self._beat_safe, self._check_memory, self.deliver):
                try:
                    await step()
                except Exception as problem:
                    self.log.warning("Guard step %s failed (%s)", getattr(step, "__name__", "?"), type(problem).__name__)
            await asyncio.sleep(self.interval)

    async def _beat_safe(self):
        await self._beat(clean=False)

    async def _check_memory(self):
        memory = rss_mb()
        now = self.clock()
        if memory and memory >= self.memory_warn_mb and now - self._mem_warned_at >= MEMORY_REPEAT:
            self._mem_warned_at = now
            await self.record(
                "process", kind="memory_high", state="warning",
                summary=f"Memory use is {memory:.0f} MB (warning level {self.memory_warn_mb:.0f} MB). If it keeps growing, "
                        "the host may kill the bot for using too much memory.")

    async def deliver(self):
        """DM the owner about reports whose outcome is known. Batched, rate limited, never raises."""
        if not (self.enabled and self.send and self._hint and self.is_ready()):
            return
        now = self.clock()
        if now - self._last_try < self.retry_gap:
            return
        async with self._lock:  # only for reading: the lock is NOT held while the DM is sent
            items = await self._load()
            ready = [item for item in items if item.get("state") in DELIVERABLE]
            if not ready:
                self._hint = any(item.get("state") == "retrying" for item in items)
                return
            meta = await self.coll.find_one({"_id": ALERT_ID}) or {}
            if now - meta.get("last_sent", 0) < self.min_gap:
                return
            day = datetime.fromtimestamp(now, JST).strftime("%Y-%m-%d")
            sent_today = meta.get("sent_today", 0) if meta.get("day") == day else 0
            if sent_today >= self.max_per_day:
                return
            self._last_try = now
            snapshot = {item["sig"]: item.get("last_at") for item in ready}
            text = self._compose(ready)
        try:
            outcome = await asyncio.wait_for(self.send(text), SEND_TIMEOUT)
        except asyncio.TimeoutError:
            outcome = False  # Discord is slow or rate limiting; keep the reports and try again later
        async with self._lock:
            if outcome is False:
                return
            # Drop what was reported, but keep any report that changed while the DM was being sent.
            keep = [item for item in await self._load() if snapshot.get(item.get("sig"), -1) != item.get("last_at")]
            await self._save(keep)
            self._hint = bool(keep)
            if outcome:
                await self.coll.update_one(
                    {"_id": ALERT_ID}, {"$set": {"last_sent": now, "day": day, "sent_today": sent_today + 1}}, upsert=True)
            else:
                self.log.warning("The crash alert could not be delivered; dropping %d report(s)", len(snapshot))

    @staticmethod
    def _compose(reports: list[dict]) -> str:
        outcomes = {
            "restarted": "It restarted by itself and is back online.",
            "recovered": "It was restarted automatically and is running again.",
            "failing": "It keeps failing, so it needs a look.",
            "warning": "The bot kept running.",
        }
        lines = ["There might be a problem, and it needs to be looked at.", ""]
        for item in reports[:5]:
            times = f" ×{item['count']}" if item.get("count", 1) > 1 else ""
            place = f" at {item['where']}" if item.get("where") else ""
            detail = f": {item['message']}" if item.get("message") else ""
            lines.append(f"• **{item['source']}**: {item['type']}{place}{times}{detail}\n  {outcomes.get(item.get('state'), '')}")
        if len(reports) > 5:
            lines.append(f"…and {len(reports) - 5} more.")
        last = max(item.get("last_at", 0) for item in reports)
        lines += ["", f"Check the Render logs around {datetime.fromtimestamp(last, JST):%H:%M} JST."]
        return "\n".join(lines)[:3500]

    # -- process-level hooks -----------------------------------------------------------------

    def loop_handler(self, loop, context):
        """asyncio's handler for errors nobody caught (for example "Task exception was never retrieved")."""
        loop.default_exception_handler(context)
        exc = context.get("exception")
        if exc is None or isinstance(exc, asyncio.CancelledError):
            return
        try:
            self._spawn(self.record("asyncio", exc, state="warning"))
        except RuntimeError:
            pass

    async def record_fatal(self, exc: BaseException):
        """The process is about to exit because of `exc`: leave a report for the next run. Never raises."""
        try:
            await asyncio.wait_for(self._record_fatal(exc), 5)
        except Exception:
            self.log.warning("Could not store the final crash report")

    async def _record_fatal(self, exc: BaseException):
        self._last_write.clear()
        await self.record("process", exc, state="restarted")
        await self.mark_clean(note="crashed")

    async def mark_clean(self, note: str | None = None):
        """This run is stopping on purpose (or after a recorded crash): the next run should not call it a crash."""
        self._stopped = True
        task, self._watch_task = self._watch_task, None
        if task is not None:
            task.cancel()
            await asyncio.gather(task, return_exceptions=True)
        if not self.enabled:
            return
        try:
            await asyncio.wait_for(self._beat(clean=True), 5)
        except Exception as problem:
            self.log.warning("Could not mark the shutdown as clean (%s)", type(problem).__name__)

    async def stop(self):
        """Cancel the watch task and anything still running (used when the bot closes)."""
        task, self._watch_task = self._watch_task, None
        for item in [task, *self._tasks]:
            if item is not None:
                item.cancel()
        await asyncio.gather(*[t for t in [task, *self._tasks] if t is not None], return_exceptions=True)

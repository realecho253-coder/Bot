"""WALL-E's mood, shown as the bot's custom status ("Set your status" in Discord)."""

import asyncio
import logging
import random
import time
from datetime import datetime
from zoneinfo import ZoneInfo

import discord

log = logging.getLogger("walle.mood")

CHECK_EVERY = 300  # seconds between mood checks
MAX_STATUS_CHARS = 60

# key: (emoji, label, fallback status if Gemini is unavailable)
MOODS = {
    "happy":   ("😊", "happy",   "user detected. systems delighted"),
    "chatty":  ("💬", "chatty",  "mid-conversation. processing"),
    "sleepy":  ("😴", "sleepy",  "low power mode. zzz"),
    "lonely":  ("🥺", "lonely",  "awaiting input. patiently"),
    "curious": ("👀", "curious", "analysing a suspicious object"),
    "goofy":   ("🤪", "goofy",   "recalibrating. mostly"),
    "chill":   ("🌙", "chill",   "idle. suspiciously calm"),
    "busy":    ("🧹", "busy",    "running operations"),
}
IDLE_MOODS = ("curious", "goofy", "chill", "busy")


class MoodEngine:
    def __init__(self, walle):
        self.walle = walle
        self._task: asyncio.Task | None = None
        self._wake = asyncio.Event()
        self._last_change = 0.0

    @property
    def config(self):
        return self.walle.config

    def start(self):
        if self.config.mood_status and self._task is None:
            self._task = asyncio.create_task(self._loop())

    async def stop(self):
        if self._task:
            self._task.cancel()
            await asyncio.gather(self._task, return_exceptions=True)
            self._task = None

    def nudge(self):
        """Re-check the mood soon (after a conversation or a return)."""
        self._wake.set()

    def compute(self, now: float | None = None) -> tuple[str, str]:
        """Pick a mood from what WALL-E knows. No API calls."""
        now = now or time.time()
        s = self.walle.store.state
        try:
            hour = datetime.now(ZoneInfo(self.config.timezone)).hour
        except Exception:
            hour = datetime.utcnow().hour
        last_talk = max(s.last_user_message_at, s.last_bot_message_at)
        if s.session_started_at and now - s.session_started_at < 1800 and s.status != "offline":
            return "happy", "you just came back"
        if last_talk and now - last_talk < 900:
            return "chatty", "we're in the middle of a conversation"
        if 1 <= hour < 6:
            return "sleepy", "it's the middle of the night"
        if last_talk and now - last_talk >= self.config.idle_after:
            return "lonely", "he hasn't heard from you in a while"
        # Otherwise drift between idle moods, stable within each 2-hour block.
        return random.Random(int(now // 7200)).choice(IDLE_MOODS), "just robot things"

    async def refresh(self, force: bool = False):
        s = self.walle.store.state
        now = time.time()
        mood, reason = self.compute(now)
        stale = now - s.mood_set_at >= self.config.mood_refresh
        if not force and mood == s.mood and not stale:
            return
        if not force and now - self._last_change < self.config.mood_min_change:
            return  # protect against presence-update spam
        text = await self._status_text(mood) if (mood != s.mood or stale or not s.mood_text) else s.mood_text
        try:
            await self.walle.bot.change_presence(status=discord.Status.online, activity=discord.CustomActivity(name=text))
        except Exception as exc:
            log.warning("Could not update status (%s)", type(exc).__name__)
            self._last_change = now
            s.mood_set_at = now  # back off instead of regenerating (and paying for) a new text every cycle
            return
        self._last_change = now
        s.mood, s.mood_text, s.mood_reason, s.mood_set_at = mood, text, reason, now
        await self.walle.store.save()
        log.info("Mood: %s (%s)", mood, text)

    async def _status_text(self, mood: str) -> str:
        emoji, label, fallback = MOODS[mood]
        voice = self.walle.voice
        line = None
        if voice and voice.available():
            recent = self.walle.store.state.mood_text
            prompt = (
                f"Write your Discord custom status. Your mood right now: {label}. "
                f"Under {MAX_STATUS_CHARS - 4} characters, lowercase, playful, like a tiny robot diary entry "
                "(e.g. what you're up to). No emoji, no quotes, no hashtags."
                + (f" Don't reuse this previous status: {recent}" if recent else "")
            )
            line = await voice.generate(prompt, max_tokens=40, temperature=1.1)
        text = (line or fallback).splitlines()[0].strip().strip('"')
        if len(text) > MAX_STATUS_CHARS - 3:
            text = text[: MAX_STATUS_CHARS - 4].rstrip() + "…"
        return f"{emoji} {text}"

    async def _loop(self):
        await self.walle.bot.wait_until_ready()
        first = True
        while True:
            self._wake.clear()  # clear first, so a nudge that arrives during refresh() isn't lost
            try:
                await self.refresh(force=first)
                first = False
            except asyncio.CancelledError:
                raise
            except Exception:
                log.exception("Mood update failed")
            try:
                await asyncio.wait_for(self._wake.wait(), timeout=CHECK_EVERY)
                await asyncio.sleep(5)  # let the conversation settle first
            except asyncio.TimeoutError:
                pass

    def describe(self) -> dict:
        s = self.walle.store.state
        mood = s.mood or self.compute()[0]
        emoji, label, _ = MOODS.get(mood, ("🤖", mood, ""))
        return {"emoji": emoji, "label": label, "status": s.mood_text, "reason": s.mood_reason, "since": s.mood_set_at}

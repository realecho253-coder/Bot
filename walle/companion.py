"""UNIT-7: a companion personality that lives in the owner's DMs.

Signals used (all from Discord's official bot gateway):
  * TYPING_START in the owner's DM (DIRECT_MESSAGE_TYPING intent). Tells us *that*
    the owner is typing, never *what*.
  * PRESENCE_UPDATE for the owner (GUILD_PRESENCES + GUILD_MEMBERS intents). Only sent
    for users who share a server with the bot. Without a shared server we fall back to
    gaps in DM activity.
  * MESSAGE_CREATE in the owner's DM (DIRECT_MESSAGES intent). DMs to the bot include
    message content without the privileged Message Content intent.
"""

import asyncio
import logging
import random
import time
from datetime import datetime

import discord
from google.genai import types

from .config import OWNER_TZ, WallEConfig
from . import lines
from .gemini import GeminiVoice
from .mood import MoodEngine
from .state import StateStore

log = logging.getLogger("walle")

TYPING_BURST_GAP = 20       # typing events closer than this belong to the same burst
ACTIVITY_SAVE_EVERY = 60    # throttle MongoDB writes from typing events
BUSY_NOTICE_COOLDOWN = 600  # don't repeat the "brain overheating" notice
GREETING_TTL = 6 * 3600     # a pending welcome-back expires if nobody triggers it


def human_duration(seconds: float) -> str:
    seconds = int(max(seconds, 0))
    if seconds < 90:
        return f"{seconds} seconds"
    minutes = seconds // 60
    if minutes < 90:
        return f"{minutes} minutes"
    hours = minutes // 60
    if hours < 36:
        return f"{hours} hours"
    return f"{hours // 24} days"


class WallE:
    def __init__(self, bot: discord.Client, db, owner_id: int, config: WallEConfig | None = None):
        self.bot = bot
        self.owner_id = owner_id
        self.config = config or WallEConfig.from_env()
        self.store = StateStore(db.walle_state, owner_id)
        self.voice = None
        if self.config.enabled:
            self.voice = GeminiVoice(
                self.config.gemini_api_key, list(self.config.gemini_models), self.config.personality,
                self.config.gemini_min_interval, self.config.gemini_daily_limit, self.config.max_reply_chars,
            )
        self.mood = MoodEngine(self) if self.config.enabled else None
        self.presence_tracked = False  # True once Discord has given us the owner's presence
        self._lock = asyncio.Lock()
        self._dm: discord.DMChannel | None = None
        self._typing_task: asyncio.Task | None = None
        self._typing_kind: str | None = None
        self._last_typing_event = 0.0
        self._last_activity_save = 0.0
        self._last_busy_notice = 0.0
        self._loaded = False
        self._fold_greeting = False  # a greeting was folded into a reply; mark it done once sent
        self.context_provider = None  # async () -> str with live bot data (set by main.py)
        self.action_handler = None  # async (message) -> bool: uploads/shows assets from plain-language requests (set by main.py)

    # --- setup -----------------------------------------------------------------

    @property
    def enabled(self) -> bool:
        return self.config.enabled

    @staticmethod
    def intents(config: WallEConfig, base: discord.Intents) -> discord.Intents:
        """Add the gateway intents UNIT-7 needs to the bot's existing intents."""
        if not config.enabled:
            return base
        base.dm_messages = True
        base.dm_typing = True
        if config.chat_in_servers or config.home_channel_id:
            base.guild_messages = True  # mentions/replies, and the home channel
        if config.home_channel_id:
            base.guild_typing = True  # typing in the home channel
        if config.message_content or config.home_channel_id:
            base.message_content = True  # privileged; the home channel is read without pings
        if config.presence_enabled:
            base.presences = True  # privileged
            base.members = True    # privileged; discord.py needs it for presence updates
        return base

    def register(self):
        if not self.enabled:
            log.info("UNIT-7 disabled (set GEMINI_API_KEY and WALLE_ENABLED=true to enable)")
            return
        bot = self.bot

        @bot.event
        async def on_raw_typing(payload: discord.RawTypingEvent):
            if payload.user_id != self.owner_id:
                return
            if payload.guild_id is None:
                await self._safely(self.on_owner_typing())
            elif self.is_home(payload.channel_id):
                await self._safely(self.on_owner_typing(payload.channel_id))

        @bot.event
        async def on_presence_update(before: discord.Member, after: discord.Member):
            if after.id == self.owner_id:
                await self._safely(self.on_owner_presence(after.status))

        @bot.event
        async def on_message(message: discord.Message):
            if message.author.bot or message.author.id != self.owner_id:
                return  # only the owner can talk to UNIT-7
            if message.guild is None or self.is_home(message.channel.id) or self._is_addressed_in_server(message):
                await self._safely(self.on_owner_message(message))

    async def start(self):
        if self.enabled and not self._loaded:
            await self.store.load()
            self._loaded = True

    async def on_ready(self):
        """Pick up the owner's current presence and open the DM channel."""
        if not self.enabled:
            return
        await self.start()
        if self.config.presence_enabled:
            await self._sync_presence()
        if self.mood:
            self.mood.start()
        if self._dm is None:
            try:
                user = self.bot.get_user(self.owner_id) or await self.bot.fetch_user(self.owner_id)
                self._dm = user.dm_channel or await user.create_dm()
            except discord.HTTPException:
                log.warning("UNIT-7 could not open the owner's DM channel")

    async def close(self):
        if self._typing_task:
            self._typing_task.cancel()
        if self.mood:
            await self.mood.stop()
        if self.voice:
            await self.voice.aclose()

    async def _sync_presence(self):
        for guild in self.bot.guilds:
            member = guild.get_member(self.owner_id)
            if member is None:
                try:
                    found = await guild.query_members(user_ids=[self.owner_id], presences=True, cache=True)
                except (discord.ClientException, asyncio.TimeoutError, discord.HTTPException):
                    continue
                member = found[0] if found else None
            if member is not None:
                self.presence_tracked = True
                await self.on_owner_presence(member.status)
                return
        log.warning(
            "UNIT-7: you don't share a server with the bot, so Discord sends no presence updates. "
            "Falling back to DM activity gaps (%ss) to detect new sessions.", int(self.config.activity_gap)
        )

    async def _safely(self, coro):
        try:
            await coro
        except Exception:
            log.exception("UNIT-7 handler failed")

    # --- presence / sessions ----------------------------------------------------

    async def on_owner_presence(self, status: discord.Status):
        self.presence_tracked = True
        online = status != discord.Status.offline  # invisible also shows as offline
        now = time.time()
        async with self._lock:
            s = self.store.state
            if not online:
                if s.status != "offline":
                    s.status, s.offline_since = "offline", now
                    await self.store.save()
                return
            if s.status == "online":
                return  # same status reported again (one event per shared server)
            if s.offline_since:
                # The countdown starts when they went offline/invisible. If they kept typing or messaging
                # while invisible, they were never really away, so it restarts from that last activity.
                away = now - max(s.offline_since, s.last_user_activity_at)
                if away >= self.config.min_absence:
                    self._start_session(away, now)
            s.status, s.offline_since = "online", None
            await self.store.save()

    def _expire_greeting(self, s, now: float):
        if s.greeting_pending and s.session_started_at and now - s.session_started_at > GREETING_TTL:
            s.greeting_pending = False

    def _cancel_typing(self) -> str | None:
        """Called the moment the owner sends a message: stamp it and stop any typing reaction in flight."""
        self.store.state.last_user_message_at = time.time()
        if self._typing_task and not self._typing_task.done():
            self._typing_task.cancel()
            return self._typing_kind
        return None

    def _start_session(self, away: float, now: float):
        s = self.store.state
        s.session += 1
        s.session_started_at = now
        s.greeting_pending = True
        s.away_seconds = away
        log.info("UNIT-7: new session %s after %s away", s.session, human_duration(away))
        if self.mood:
            self.mood.nudge()

    def _fallback_session_check(self, now: float):
        """Without presence data, a long gap in DM activity counts as a new session."""
        s = self.store.state
        if self.presence_tracked or not s.last_user_activity_at:
            return
        gap = now - s.last_user_activity_at
        if gap >= self.config.activity_gap and not s.greeting_pending:
            self._start_session(gap, now)

    # --- typing ----------------------------------------------------------------

    def is_home(self, channel_id: int) -> bool:
        return bool(self.config.home_channel_id) and channel_id == self.config.home_channel_id

    async def on_owner_typing(self, channel_id: int | None = None):
        """Owner started typing in the DM (channel_id None) or in the home channel."""
        now = time.time()
        new_burst = now - self._last_typing_event > TYPING_BURST_GAP
        self._last_typing_event = now
        if not self.config.typing_enabled:
            return

        async with self._lock:
            s = self.store.state
            self._fallback_session_check(now)
            self._expire_greeting(s, now)
            previous_activity = s.last_user_activity_at
            s.last_user_activity_at = now
            kind = self._typing_situation(now, previous_activity, new_burst)
            if kind is None or (self._typing_task and not self._typing_task.done()):
                if now - self._last_activity_save > ACTIVITY_SAVE_EVERY:
                    self._last_activity_save = now
                    await self.store.save()
                return
            s.last_typing_reply_at = now
            await self.store.save()
            idle = now - max(previous_activity, s.last_bot_message_at) if previous_activity else 0
            prompt = self._typing_prompt(kind, idle)

        self._typing_kind = kind
        self._typing_task = asyncio.create_task(self._send_typing_reaction(prompt, now, channel_id, kind))

    def _typing_situation(self, now: float, previous_activity: float, new_burst: bool) -> str | None:
        s, c = self.store.state, self.config
        if not self.voice.available():
            return None
        greeting_ok = now - s.last_greeting_at >= c.greeting_cooldown
        if s.greeting_pending:
            if greeting_ok:
                return "return"
            s.greeting_pending = False  # greeted recently; don't greet twice in one session
        last_exchange = max(previous_activity, s.last_bot_message_at)
        if last_exchange and now - last_exchange >= c.idle_after and greeting_ok:
            return "long_silence"
        if now - max(s.last_user_message_at, s.last_bot_message_at) < c.active_window:
            return None  # mid-conversation; reacting to typing would be noise
        if new_burst and now - s.last_typing_reply_at >= c.typing_cooldown and random.random() < c.typing_chance:
            return "typing"
        return None

    def _typing_prompt(self, kind: str, idle: float) -> str:
        s = self.store.state
        if kind == "return":
            situation = (
                f"Your owner just came back online after being away for about {human_duration(s.away_seconds)}, "
                "and has started typing to you. Greet them like you noticed they're back."
            )
        elif kind == "long_silence":
            situation = (
                f"You and your owner haven't talked in about {human_duration(idle)}. "
                "They've just started typing to you. React to hearing from them again."
            )
        else:
            situation = (
                "Your owner just started typing in the chat. React briefly, like you perked up "
                "because you noticed. One short sentence, under 10 words."
            )
        return self._wrap(situation + " You can't see what they're typing; don't guess.")

    async def _send_typing_reaction(self, prompt: str, started: float, channel_id: int | None = None, kind: str = "typing"):
        try:
            line = await self.voice.generate(prompt, max_tokens=60)
            # If they sent their message while we were thinking, the reply handles it instead.
            if not line or self.store.state.last_user_message_at > started:
                return
            if await self._send(line, channel_id=channel_id) and kind in ("return", "long_silence"):
                # Only now is the greeting "used up"; a failed generation/send is retried next time.
                async with self._lock:
                    s = self.store.state
                    s.greeting_pending = False
                    s.last_greeting_at = time.time()
                    await self.store.save()
        except asyncio.CancelledError:
            pass
        except Exception:
            log.exception("UNIT-7 typing reaction failed")

    # --- messages --------------------------------------------------------------

    def _message_text(self, message: discord.Message) -> str:
        text = message.content
        if self.bot.user:  # drop "@UNIT-7" from server mentions
            for token in (f"<@{self.bot.user.id}>", f"<@!{self.bot.user.id}>"):
                text = text.replace(token, "")
        text = text.strip()
        if message.attachments:
            text = (text + f"\n[sent {len(message.attachments)} attachment(s)]").strip()
        return text

    def _is_addressed_in_server(self, message: discord.Message) -> bool:
        """True if the owner mentioned UNIT-7 or replied to one of its messages in a server."""
        if not self.config.chat_in_servers or self.bot.user is None:
            return False
        if self.bot.user in message.mentions:
            return True
        ref = message.reference
        return bool(ref and isinstance(ref.resolved, discord.Message) and ref.resolved.author.id == self.bot.user.id)

    async def on_owner_message(self, message: discord.Message):
        """Owner DMed UNIT-7, or mentioned/replied to it in a server."""
        if self.action_handler is not None and (message.guild is None or self.is_home(message.channel.id)):
            # "upload this as a decal called X" / "show me my last decals": handled without the AI.
            try:
                if await self.action_handler(message):
                    self._cancel_typing()  # answered directly; drop any pending typing reaction
                    return
            except Exception:
                log.warning("Chat action failed", exc_info=True)
        text = self._message_text(message)
        if not text:
            # A server reply without a ping has no content unless the Message Content intent is on.
            return
        cancelled = self._cancel_typing()  # before any await, so a late typing reaction can't slip out
        in_dm = message.guild is None
        plain = in_dm or self.is_home(message.channel.id)  # no threaded reply needed in a 1:1 space
        if in_dm:
            where = "in your DMs"
        elif self.is_home(message.channel.id):
            where = "in your private chat channel in the server"
        else:
            where = f"in the #{getattr(message.channel, 'name', 'server')} channel of a server"
        async with message.channel.typing():
            line = await self.converse(text, where=where, cancelled_kind=cancelled)
        if line is None:
            line = self._busy_line()
            if line is None:
                return
            await self._deliver(line, message.channel, reference=None if plain else message, remember=False)
            return
        await self._deliver(line, message.channel, reference=None if plain else message)

    async def converse(self, text: str, where: str = "in your DMs", cancelled_kind: str | None = "auto") -> str | None:
        """Generate the answer to the owner. The caller delivers it and calls record()."""
        now = time.time()
        if cancelled_kind == "auto":  # direct callers such as /ask
            cancelled_kind = self._cancel_typing()
        facts = await self._facts()

        async with self._lock:
            s = self.store.state
            self._fallback_session_check(now)
            self._expire_greeting(s, now)
            notes = [f"They're talking to you {where}."]
            greeting_ok = now - s.last_greeting_at >= self.config.greeting_cooldown
            self._fold_greeting = False
            if (s.greeting_pending and greeting_ok) or cancelled_kind == "return":
                notes.append(f"They just came back after about {human_duration(s.away_seconds)} away; "
                             "a quick, natural welcome-back fits before you answer.")
                self._fold_greeting = True  # marked as greeted once the reply is actually sent
            elif s.greeting_pending:
                s.greeting_pending = False  # greeted recently; one greeting per session is plenty
            elif cancelled_kind == "long_silence" or (
                s.last_user_activity_at and now - max(s.last_user_activity_at, s.last_bot_message_at) >= self.config.idle_after
            ):
                idle = now - max(s.last_user_activity_at, s.last_bot_message_at)
                notes.append(f"This is the first message in about {human_duration(idle)}.")
                self._fold_greeting = True
            s.last_user_message_at = s.last_user_activity_at = now
            s.history = (s.history + [{"role": "user", "text": text[:1500]}])[-self.config.history_turns * 2:]
            await self.store.save()
            contents = self._conversation(notes, facts)

        if not self.voice.available():
            return None
        return await self.voice.generate(contents, max_tokens=300, temperature=0.9)

    def _busy_line(self) -> str | None:
        now = time.time()
        if now - self._last_busy_notice < BUSY_NOTICE_COOLDOWN:
            return None
        self._last_busy_notice = now
        return lines.BUSY

    async def _facts(self) -> str | None:
        """Live numbers from the bot's database (uploads, moderation queue, ...), if main.py provided them."""
        if not self.context_provider:
            return None
        try:
            return await asyncio.wait_for(self.context_provider(), timeout=5)
        except Exception as exc:
            log.warning("Could not gather live bot data (%s)", type(exc).__name__)
            return None

    async def flavor(self, outcome: str, what: str, detail: str = "") -> str:
        """One short in-character line reacting to a command result. Never raises. Falls back to
        canned lines (also used when Gemini is disabled), so command replies are always on theme."""
        line = None
        if self.enabled and self.voice and self.voice.available():
            situation = (
                f"The owner ran the command {what} and it {'succeeded' if outcome == 'success' else 'FAILED'}."
                + (f" Details: {detail[:200]}." if detail else "")
                + " React with ONE short in-character line (under 140 characters). The details are shown to them "
                "separately, so don't restate them. Different wording and angle each time."
            )
            try:
                line = await asyncio.wait_for(self.voice.generate(self._wrap(situation), max_tokens=256, temperature=1.1), timeout=8)
            except Exception:
                line = None
        if line:
            self.store.state.remember_line(line)
        else:
            line = random.choice(lines.SUCCESS if outcome == "success" else lines.FAILURE)
        return line[:200]

    def _conversation(self, notes: list[str], facts: str | None = None) -> list[types.Content]:
        """Recent history as Gemini turns, with situational notes on the latest message."""
        turns: list[types.Content] = []
        history = self.store.state.history
        for i, item in enumerate(history):
            role = "model" if item["role"] == "model" else "user"
            text = item["text"]
            if i == len(history) - 1 and role == "user":
                text = self._wrap(" ".join(notes), message=text, facts=facts)
            if not turns and role == "model":       # history must start with the user
                turns.append(types.Content(role="user", parts=[types.Part(text="[earlier in the chat]")]))
            if turns and turns[-1].role == role:  # Gemini expects alternating turns
                turns[-1].parts.append(types.Part(text=text))
            else:
                turns.append(types.Content(role=role, parts=[types.Part(text=text)]))
        return turns

    # --- helpers ---------------------------------------------------------------

    def _wrap(self, situation: str, message: str | None = None, facts: str | None = None) -> str:
        """Add time-of-day and anti-repetition context to a prompt."""
        try:
            clock = datetime.now(OWNER_TZ).strftime("%A %H:%M")
        except Exception:
            clock = None
        parts = []
        if clock:
            parts.append(f"[Owner's local time: {clock}]")
        if situation:
            parts.append(f"[Situation: {situation}]")
        recent = self.store.state.recent_lines
        if recent:
            parts.append("[Lines you said recently; don't reuse their wording: " + " | ".join(recent) + "]")
        if facts:
            parts.append(
                "[Live bot data: real figures straight from the bot's database. Use them when the question is about "
                "uploads, assets, moderation or the bot itself. Never invent numbers; if something isn't listed here, say you don't have it.\n"
                + facts + "]"
            )
        if message is not None:
            parts.append("Their message:\n" + message)
        return "\n".join(parts)

    async def _home_channel(self, channel_id: int):
        try:
            return self.bot.get_channel(channel_id) or await self.bot.fetch_channel(channel_id)
        except discord.HTTPException:
            log.warning("UNIT-7 cannot access channel %s", channel_id)
            return None

    async def _send(self, line: str, remember: bool = True, channel_id: int | None = None):
        """Send a line to the owner's DM, or to the given channel."""
        if channel_id:
            target = await self._home_channel(channel_id)
            return await self._deliver(line, target, remember=remember) if target is not None else False
        channel = self._dm
        if channel is None:
            try:
                user = self.bot.get_user(self.owner_id) or await self.bot.fetch_user(self.owner_id)
                channel = self._dm = user.dm_channel or await user.create_dm()
            except discord.HTTPException:
                log.warning("UNIT-7 could not open the owner's DM channel")
                return False
        return await self._deliver(line, channel, remember=remember)

    async def _deliver(self, line: str, channel, reference: discord.Message | None = None, remember: bool = True) -> bool:
        try:
            if reference is not None:
                await reference.reply(line, mention_author=False, allowed_mentions=discord.AllowedMentions.none())
            else:
                await channel.send(line, allowed_mentions=discord.AllowedMentions.none())
        except discord.HTTPException as exc:
            log.warning("UNIT-7 could not send a message (HTTP %s)", exc.status)
            return False
        if remember:
            await self.record(line)
        return True

    async def record(self, line: str):
        """Remember a line UNIT-7 said (history, anti-repetition, timing)."""
        async with self._lock:
            s = self.store.state
            s.last_bot_message_at = time.time()
            s.remember_line(line)
            s.history = (s.history + [{"role": "model", "text": line}])[-self.config.history_turns * 2:]
            if self._fold_greeting:  # the welcome-back/long-silence note went out inside this reply
                self._fold_greeting = False
                s.greeting_pending = False
                s.last_greeting_at = s.last_bot_message_at
            await self.store.save()
        if self.mood:
            self.mood.nudge()

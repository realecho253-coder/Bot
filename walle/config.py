"""UNIT-7 settings, read from environment variables."""

import os
from dataclasses import dataclass
from datetime import timedelta, timezone
from pathlib import Path

DEFAULT_PERSONALITY_FILE = Path(__file__).with_name("personality.md")

# The owner's timezone, hardcoded: GMT+9 (Japan, no daylight saving). A fixed offset needs no tz database.
OWNER_TZ = timezone(timedelta(hours=9), "JST")


def _bool(name: str, default: bool) -> bool:
    value = os.getenv(name)
    if value is None or value.strip() == "":
        return default
    return value.strip().lower() in ("1", "true", "yes", "on")


def _num(name: str, default: float) -> float:
    value = os.getenv(name)
    try:
        return float(value) if value not in (None, "") else default
    except ValueError:
        return default


def _int(name: str, default: int) -> int:
    """Parse an integer without going through float (Discord IDs exceed 2**53)."""
    value = os.getenv(name)
    try:
        return int(value.strip()) if value and value.strip() else default
    except ValueError:
        return default


def _personality() -> str:
    text = os.getenv("WALLE_PERSONALITY", "").strip()
    if text:
        return text
    path = Path(os.getenv("WALLE_PERSONALITY_FILE") or DEFAULT_PERSONALITY_FILE)
    return path.read_text(encoding="utf-8").strip()


@dataclass(frozen=True)
class WallEConfig:
    enabled: bool
    typing_enabled: bool
    presence_enabled: bool
    gemini_api_key: str
    gemini_models: tuple[str, ...]  # 3-tier fallback, best first
    personality: str
    min_absence: float          # seconds offline before a return counts as a new session
    typing_cooldown: float      # seconds between typing reactions
    typing_chance: float        # 0-1 chance to react to a typing event once off cooldown
    greeting_cooldown: float    # minimum seconds between greetings
    idle_after: float           # seconds of silence before "haven't talked in a while"
    activity_gap: float         # fallback session gap when presence is unavailable
    active_window: float        # seconds after a message during which typing is ignored
    gemini_min_interval: float  # minimum seconds between any two Gemini calls
    gemini_daily_limit: int     # hard cap on Gemini calls per UTC day
    history_turns: int          # conversation turns remembered for replies
    home_channel_id: int        # server channel where UNIT-7 reads the owner's messages without a ping (0 = off)
    chat_in_servers: bool       # answer the owner's @mentions / replies in servers
    message_content: bool       # privileged intent; read server replies sent without a ping
    max_reply_chars: int        # hard cap on any AI reply
    mood_status: bool           # show UNIT-7's mood as the bot's custom status
    mood_refresh: float         # regenerate the status text at least this often (seconds)
    mood_min_change: float      # never change the status more often than this (seconds)

    @classmethod
    def from_env(cls) -> "WallEConfig":
        key = os.getenv("GEMINI_API_KEY", "").strip()
        return cls(
            enabled=_bool("WALLE_ENABLED", True) and bool(key),
            typing_enabled=_bool("WALLE_TYPING_ENABLED", True),
            presence_enabled=_bool("WALLE_PRESENCE_ENABLED", True),
            gemini_api_key=key,
            gemini_models=(
                os.getenv("GEMINI_MODEL", "").strip() or "gemini-3.5-flash-lite",
                os.getenv("GEMINI_MODEL_2", "").strip() or "gemini-3.1-flash-lite",
                os.getenv("GEMINI_MODEL_3", "").strip() or "gemini-3.8-flash",
            ),
            personality=_personality(),
            min_absence=_num("WALLE_MIN_ABSENCE_SECONDS", 60),
            typing_cooldown=_num("WALLE_TYPING_COOLDOWN_SECONDS", 900),
            typing_chance=min(max(_num("WALLE_TYPING_CHANCE", 0.35), 0.0), 1.0),
            greeting_cooldown=_num("WALLE_GREETING_COOLDOWN_SECONDS", 1800),
            idle_after=_num("WALLE_IDLE_AFTER_SECONDS", 6 * 3600),
            activity_gap=_num("WALLE_ACTIVITY_GAP_SECONDS", 1800),
            active_window=_num("WALLE_ACTIVE_WINDOW_SECONDS", 120),
            gemini_min_interval=_num("WALLE_GEMINI_MIN_INTERVAL_SECONDS", 4),
            gemini_daily_limit=int(_num("WALLE_GEMINI_DAILY_LIMIT", 200)),
            history_turns=max(1, _int("WALLE_HISTORY_TURNS", 12)),
            home_channel_id=_int("WALLE_HOME_CHANNEL_ID", 1580052122949390357),
            chat_in_servers=_bool("WALLE_CHAT_IN_SERVERS", True),
            message_content=_bool("WALLE_MESSAGE_CONTENT", False),
            max_reply_chars=min(max(int(_num("WALLE_MAX_REPLY_CHARS", 400)), 50), 1900),
            mood_status=_bool("WALLE_MOOD_STATUS", True),
            mood_refresh=_num("WALLE_MOOD_REFRESH_SECONDS", 7200),
            mood_min_change=_num("WALLE_MOOD_MIN_CHANGE_SECONDS", 600),
        )

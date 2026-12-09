"""WALL-E's memory of the owner's sessions, persisted in MongoDB."""

import logging
from dataclasses import asdict, dataclass, field, fields

log = logging.getLogger("walle.state")

RECENT_LINES = 8


@dataclass
class OwnerState:
    status: str | None = None            # "online" / "offline" from presence, None if unknown
    offline_since: float | None = None   # epoch seconds when the owner went offline
    session: int = 0                     # increments on each new session
    session_started_at: float | None = None
    greeting_pending: bool = False       # new session started, greet on next typing/message
    away_seconds: float = 0.0            # how long the last absence lasted
    last_greeting_at: float = 0.0
    last_typing_reply_at: float = 0.0
    last_user_message_at: float = 0.0
    last_user_activity_at: float = 0.0   # any typing or message from the owner
    last_bot_message_at: float = 0.0
    mood: str = ""                       # current mood key
    mood_text: str = ""                  # current custom status text
    mood_reason: str = ""
    mood_set_at: float = 0.0
    recent_lines: list[str] = field(default_factory=list)
    history: list[dict] = field(default_factory=list)  # [{"role": "user"|"model", "text": ...}]

    def remember_line(self, line: str):
        self.recent_lines = (self.recent_lines + [line])[-RECENT_LINES:]


class StateStore:
    def __init__(self, collection, owner_id: int):
        self.collection = collection
        self.key = str(owner_id)
        self.state = OwnerState()

    async def load(self) -> OwnerState:
        doc = await self.collection.find_one({"_id": self.key}) or {}
        known = {f.name for f in fields(OwnerState)}
        self.state = OwnerState(**{k: v for k, v in doc.items() if k in known})
        return self.state

    async def save(self):
        try:
            await self.collection.update_one({"_id": self.key}, {"$set": asdict(self.state)}, upsert=True)
        except Exception as exc:
            # Losing one save is better than crashing the event handler.
            log.warning("Could not save WALL-E state (%s)", type(exc).__name__)

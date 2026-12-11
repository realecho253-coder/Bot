"""Thin wrapper around the official Gemini SDK with local rate limiting."""

import asyncio
import logging
import re
import time
from datetime import datetime, timezone

from google import genai
from google.genai import errors, types

log = logging.getLogger("walle.gemini")



class GeminiVoice:
    """Generates R2-B0 lines with a 3-tier model fallback.

    Tiers are tried in order. A tier that fails (rate limit, outage, bad model name, timeout
    or empty answer) is put on a cooldown and the next tier answers instead. Every tier gets
    the same R2-B0 system instruction, so the persona never changes with the model.
    Returns None instead of raising when no tier can answer.
    """

    def __init__(self, api_key: str, models: list[str], system_instruction: str,
                 min_interval: float, daily_limit: int, max_chars: int = 400):
        self._api_key = api_key
        self._closed = False
        self.client = genai.Client(api_key=api_key)
        self.models = [m for i, m in enumerate(models) if m and m not in models[:i]][:3]
        self.system_instruction = system_instruction
        self.min_interval = min_interval
        self.daily_limit = daily_limit
        self.max_chars = max_chars
        self.last_model: str | None = None
        self._lock = asyncio.Lock()
        self._last_call = 0.0
        self._blocked_until: dict[str, float] = {}
        self._day = ""
        self._calls_today = 0

    @property
    def model(self) -> str:
        return self.models[0]

    def tier_available(self, model: str) -> bool:
        return time.monotonic() >= self._blocked_until.get(model, 0.0)

    def available(self) -> bool:
        """Cheap pre-check so callers can skip work when every tier is cooling down."""
        self._roll_day()
        return self._calls_today < self.daily_limit and any(self.tier_available(m) for m in self.models)

    @property
    def calls_today(self) -> int:
        self._roll_day()
        return self._calls_today

    def tier_summary(self) -> str:
        lines = []
        for n, m in enumerate(self.models, 1):
            state = "ready" if self.tier_available(m) else "cooling down"
            mark = " ← last used" if m == self.last_model else ""
            lines.append(f"{n}. `{m}` ({state}){mark}")
        return "\n".join(lines)

    def _roll_day(self):
        today = datetime.now(timezone.utc).strftime("%Y-%m-%d")
        if today != self._day:
            self._day, self._calls_today = today, 0

    def _block(self, model: str, seconds: float):
        self._blocked_until[model] = time.monotonic() + seconds

    def _ensure_client(self):
        """The client is closed whenever the Discord client restarts; build a fresh one on next use."""
        if self._closed:
            self.client = genai.Client(api_key=self._api_key)
            self._closed = False

    async def _ask(self, model: str, contents, max_tokens: int, temperature: float):
        self._ensure_client()
        response = await asyncio.wait_for(
            self.client.aio.models.generate_content(
                model=model,
                contents=contents,
                config=types.GenerateContentConfig(
                    system_instruction=(
                        f"{self.system_instruction}\n\nHARD LIMIT: every reply must be under {self.max_chars} characters."
                    ),
                    max_output_tokens=max_tokens,
                    temperature=temperature,
                ),
            ),
            timeout=20,
        )
        return clean(response.text, self.max_chars)

    async def generate(self, contents, *, max_tokens: int = 120, temperature: float = 1.0):
        # Thinking models spend output tokens on reasoning; too small a cap leaves an empty answer.
        max_tokens = max(max_tokens, 256)
        async with self._lock:
            if not self.available():
                log.info("Gemini skipped: every tier is cooling down or the daily limit is reached")
                return None
            wait = self.min_interval - (time.monotonic() - self._last_call)
            if wait > 0:
                await asyncio.sleep(wait)
            for tier, model in enumerate(self.models, 1):
                if not self.tier_available(model):
                    continue
                if self._calls_today >= self.daily_limit:
                    break
                self._last_call = time.monotonic()
                self._calls_today += 1
                try:
                    line = await self._ask(model, contents, max_tokens, temperature)
                except errors.APIError as exc:
                    code = exc.code or 0
                    # 429 quota/rate limit and 5xx outages are temporary; 400/404 mean a bad model name.
                    backoff = 300 if code == 429 else 60 if code >= 500 else 3600 if code in (400, 403, 404) else 30
                    self._block(model, backoff)
                    log.warning("Gemini tier %s (%s) failed with HTTP %s; cooling down %ss", tier, model, code, backoff)
                    continue
                except Exception as exc:
                    self._block(model, 30)
                    log.warning("Gemini tier %s (%s) failed (%s)", tier, model, type(exc).__name__)
                    continue
                if not line:
                    log.warning("Gemini tier %s (%s) returned nothing; trying the next tier", tier, model)
                    continue
                if tier > 1 or self.last_model not in (None, model):
                    log.info("Gemini answered from tier %s (%s)", tier, model)
                self.last_model = model
                return line
            log.warning("All Gemini tiers failed")
            return None

    async def aclose(self):
        self._closed = True
        try:
            await self.client.aio.aclose()
        except Exception:
            pass


# Robot noises / sound effects are never wanted: strip *asterisk actions* and onomatopoeia.
_ASTERISKS = re.compile(r"\*[^*\n]{0,60}\*")
_NOISES = re.compile(
    r"\b(?:beep+|boop+|bzz+t?|bzt+|whirr+|whir+|bleep+|blip+|bloop+|zzz+t|zap+|clank+|clunk+|"
    r"vroom+|ding+|buzz+|click-?clack|brrr+|pew+|kzzt+)\b[!.,…]*",
    re.IGNORECASE,
)


def strip_noises(text: str) -> str:
    text = _ASTERISKS.sub(" ", text)
    text = _NOISES.sub(" ", text)
    text = re.sub(r"[ \t]{2,}", " ", text)
    return re.sub(r"\s+([,.!?…])", r"\1", text).strip(" ,-—")


def clean(text, max_chars: int = 400) -> str | None:
    if not text:
        return None
    text = strip_noises(text.strip()).strip('"').strip()
    for prefix in ("R2-B0:", "R2B0:", "r2-b0:", "UNIT-7:", "Unit-7:", "UNIT7:", "WALL-E:", "Wall-E:", "WALLE:"):
        if text.startswith(prefix):
            text = text[len(prefix):].strip().strip('"').strip()
    if len(text) > max_chars:
        text = text[: max_chars - 1].rsplit(" ", 1)[0].rstrip() + "…"
    return text or None

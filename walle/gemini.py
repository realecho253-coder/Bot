"""Thin wrapper around the official Gemini SDK with local rate limiting."""

import asyncio
import logging
import time
from datetime import datetime, timezone

from google import genai
from google.genai import errors, types

log = logging.getLogger("walle.gemini")



class GeminiVoice:
    """Generates WALL-E lines. Returns None instead of raising when it can't."""

    def __init__(self, api_key: str, model: str, system_instruction: str,
                 min_interval: float, daily_limit: int, max_chars: int = 400):
        self.client = genai.Client(api_key=api_key)
        self.model = model
        self.system_instruction = system_instruction
        self.min_interval = min_interval
        self.daily_limit = daily_limit
        self.max_chars = max_chars
        self._lock = asyncio.Lock()
        self._last_call = 0.0
        self._blocked_until = 0.0
        self._day = ""
        self._calls_today = 0

    def available(self) -> bool:
        """Cheap pre-check so callers can skip work when Gemini is on cooldown."""
        self._roll_day()
        return time.monotonic() >= self._blocked_until and self._calls_today < self.daily_limit

    @property
    def calls_today(self) -> int:
        self._roll_day()
        return self._calls_today

    def _roll_day(self):
        today = datetime.now(timezone.utc).strftime("%Y-%m-%d")
        if today != self._day:
            self._day, self._calls_today = today, 0

    async def generate(self, contents, *, max_tokens: int = 120, temperature: float = 1.0):
        async with self._lock:
            if not self.available():
                log.info("Gemini skipped: cooling down or daily limit reached")
                return None
            wait = self.min_interval - (time.monotonic() - self._last_call)
            if wait > 0:
                await asyncio.sleep(wait)
            self._last_call = time.monotonic()
            self._calls_today += 1
            try:
                response = await asyncio.wait_for(
                    self.client.aio.models.generate_content(
                        model=self.model,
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
            except errors.APIError as exc:
                # 429 = quota/rate limit; 5xx = Google side. Back off instead of hammering.
                backoff = 300 if exc.code == 429 else 60 if (exc.code or 0) >= 500 else 0
                self._blocked_until = time.monotonic() + backoff
                log.warning("Gemini API error %s; backing off %ss", exc.code, backoff)
                return None
            except Exception as exc:
                self._blocked_until = time.monotonic() + 30
                log.warning("Gemini request failed (%s)", type(exc).__name__)
                return None
        return clean(response.text, self.max_chars)

    async def aclose(self):
        try:
            await self.client.aio.aclose()
        except Exception:
            pass


def clean(text, max_chars: int = 400) -> str | None:
    if not text:
        return None
    text = text.strip().strip('"').strip()
    for prefix in ("WALL-E:", "Wall-E:", "WALLE:", "WALL·E:"):
        if text.startswith(prefix):
            text = text[len(prefix):].strip().strip('"').strip()
    if len(text) > max_chars:
        text = text[: max_chars - 1].rsplit(" ", 1)[0].rstrip() + "…"
    return text or None

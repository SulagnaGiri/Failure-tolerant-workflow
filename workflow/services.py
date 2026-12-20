"""Client for the outside services: error classification, retries and backoff.

Retries are only safe because every call carries an idempotency key that
stays the same across all attempts (and across crashes: see keys.py). A
retry after a timeout therefore either performs the effect for the first
time or gets back the stored result of the attempt that already did.
"""

from __future__ import annotations

import asyncio
import random
import time
from typing import Awaitable, Callable

import httpx

from .config import Settings

# Statuses worth retrying: the request may succeed if sent again.
TRANSIENT_STATUS = {408, 425, 429, 500, 502, 503, 504}

EventSink = Callable[..., Awaitable[None]]


class StepFailed(Exception):
    """Base class: a step could not complete."""

    kind = "failed"

    def __init__(self, step: str, reason: str, status: int | None = None):
        super().__init__(f"{step}: {reason}")
        self.step = step
        self.reason = reason
        self.status = status


class PermanentError(StepFailed):
    """The service said no, and will say no again. Never retried."""

    kind = "permanent"


class RetriesExhausted(StepFailed):
    """Transient errors on every attempt. The outcome of the last attempts is unknown."""

    kind = "retries_exhausted"


def is_transient(status: int, error_code: str | None) -> bool:
    if status in TRANSIENT_STATUS:
        return True
    # Another request with the same key is still running: wait and ask again.
    return status == 409 and error_code == "request_in_progress"


class ServiceClient:
    def __init__(self, settings: Settings, http: httpx.AsyncClient, record: EventSink,
                 rng: random.Random | None = None):
        self.settings = settings
        self.http = http
        self.record = record
        self.rng = rng or random.Random()

    def backoff(self, attempt: int, retry_after: float | None) -> float:
        """Exponential backoff with jitter, never shorter than the server's Retry-After."""
        s = self.settings
        ceiling = min(s.retry_max_delay_seconds, s.retry_base_delay_seconds * 2 ** (attempt - 1))
        delay = ceiling / 2 + self.rng.uniform(0, ceiling / 2)
        if retry_after is not None:
            delay = max(delay, retry_after)
        return round(delay, 3)

    async def call(self, *, order_id: str, gen: int, step: str, path: str, payload: dict,
                   key: str, max_attempts: int) -> dict:
        last_error = "no attempt made"
        for attempt in range(1, max_attempts + 1):
            started = time.monotonic()
            retry_after: float | None = None
            status: int | None = None
            try:
                resp = await self.http.post(path, json=payload, headers={"Idempotency-Key": key})
            except httpx.TimeoutException:
                error = "timeout"
                detail = f"no response within {self.settings.http_timeout_seconds}s"
            except httpx.TransportError as exc:
                error = "network_error"
                detail = type(exc).__name__
            else:
                status = resp.status_code
                body = _json(resp)
                elapsed = int((time.monotonic() - started) * 1000)
                if status < 300:
                    replayed = resp.headers.get("idempotent-replayed") == "true"
                    await self.record(order_id, gen, step, attempt, "success", http_status=status,
                                      duration_ms=elapsed, detail={"key": key, "replayed": replayed, **body})
                    return body
                code = (body.get("error") or {}).get("code")
                detail = (body.get("error") or {}).get("message", "")
                if not is_transient(status, code):
                    await self.record(order_id, gen, step, attempt, "permanent_error", http_status=status,
                                      error=code or f"http_{status}", duration_ms=elapsed,
                                      detail={"key": key, "message": detail})
                    raise PermanentError(step, f"{code or 'http_' + str(status)}: {detail}", status)
                error = code or f"http_{status}"
                if "retry-after" in resp.headers:
                    retry_after = float(resp.headers["retry-after"])

            elapsed = int((time.monotonic() - started) * 1000)
            last_error = error
            if attempt == max_attempts:
                await self.record(order_id, gen, step, attempt, "gave_up", http_status=status, error=error,
                                  duration_ms=elapsed, detail={"key": key, "message": detail})
                break
            delay = self.backoff(attempt, retry_after)
            await self.record(order_id, gen, step, attempt, "retry", http_status=status, error=error,
                              backoff_s=delay, duration_ms=elapsed,
                              detail={"key": key, "message": detail, "retry_after": retry_after})
            await asyncio.sleep(delay)

        raise RetriesExhausted(step, f"gave up after {max_attempts} attempts, last error: {last_error}")


def _json(resp: httpx.Response) -> dict:
    try:
        data = resp.json()
        return data if isinstance(data, dict) else {"data": data}
    except ValueError:
        return {}

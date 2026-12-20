"""Settings for the order workflow, read from environment variables."""

from __future__ import annotations

import os
from dataclasses import dataclass, field


def _f(name: str, default: float) -> float:
    return float(os.getenv(name, str(default)))


def _i(name: str, default: int) -> int:
    return int(os.getenv(name, str(default)))


def _b(name: str, default: bool) -> bool:
    return os.getenv(name, str(default)).lower() in ("1", "true", "yes")


@dataclass
class Settings:
    database_url: str = field(default_factory=lambda: os.getenv("DATABASE_URL", "postgresql://localhost/ftw_workflow"))
    mock_services_url: str = field(default_factory=lambda: os.getenv("MOCK_SERVICES_URL", "http://localhost:8001"))
    # Public address of the mock, used only for links in API responses.
    mock_public_url: str = field(default_factory=lambda: os.getenv("MOCK_PUBLIC_URL", ""))

    # The client gives up on a call after this long and treats it as a timeout.
    http_timeout_seconds: float = field(default_factory=lambda: _f("HTTP_TIMEOUT_SECONDS", 2.5))

    # Retry policy for forward steps (reserve, charge, ship).
    retry_max_attempts: int = field(default_factory=lambda: _i("RETRY_MAX_ATTEMPTS", 8))
    retry_base_delay_seconds: float = field(default_factory=lambda: _f("RETRY_BASE_DELAY_SECONDS", 0.2))
    retry_max_delay_seconds: float = field(default_factory=lambda: _f("RETRY_MAX_DELAY_SECONDS", 5.0))
    # Compensation must not give up easily: it gets more attempts.
    compensation_max_attempts: int = field(default_factory=lambda: _i("COMPENSATION_MAX_ATTEMPTS", 15))

    # Lets POST /orders ask for a crash at a chosen point (for the crash-and-resume demo).
    enable_crash_simulation: bool = field(default_factory=lambda: _b("ENABLE_CRASH_SIMULATION", True))
    # "exit" kills the process (real crash; Docker restarts it). "raise" is for tests.
    crash_mode: str = field(default_factory=lambda: os.getenv("CRASH_MODE", "exit"))

    resume_on_startup: bool = field(default_factory=lambda: _b("RESUME_ON_STARTUP", True))
    admin_token: str = field(default_factory=lambda: os.getenv("ADMIN_TOKEN", ""))

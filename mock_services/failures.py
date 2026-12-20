"""Configurable failure profile for the mock services.

Every request draws one fault (or none) from the profile. Permanent
rejections are not random: they are driven by fixed lists of customer ids
and SKUs, so the same input is rejected every time.
"""

from __future__ import annotations

import os
import random
from typing import Literal

from pydantic import BaseModel, Field

Fault = Literal["none", "timeout", "server_error", "rate_limit"]
TimeoutKind = Literal["lost_response", "slow_commit", "dropped"]


def _env_list(name: str, default: str = "") -> list[str]:
    raw = os.getenv(name, default)
    return [item.strip() for item in raw.split(",") if item.strip()]


def _env_float(name: str, default: float) -> float:
    return float(os.getenv(name, str(default)))


class FailureProfile(BaseModel):
    # Transient faults, as probabilities per request (drawn independently of input).
    timeout_rate: float = Field(0.20, ge=0, le=1)
    server_error_rate: float = Field(0.10, ge=0, le=1)
    rate_limit_rate: float = Field(0.05, ge=0, le=1)

    # How long a "timed out" request stalls before the server gives up.
    # Must be longer than the workflow's client timeout to be seen as a timeout.
    timeout_stall_seconds: float = Field(4.0, ge=0)
    # Retry-After sent with 429 responses and with 409 "request in progress".
    retry_after_seconds: float = Field(0.5, ge=0)

    # What a timeout really did on the server. Weights for each kind:
    #   lost_response: effect applied, then the response is lost (client sees timeout)
    #   slow_commit:   server stalls, then applies the effect after the client gave up
    #   dropped:       server stalls and never applies the effect
    timeout_kind_weights: dict[str, float] = Field(
        default_factory=lambda: {"lost_response": 1.0, "slow_commit": 1.0, "dropped": 1.0}
    )

    # Permanent rejections (never succeed, no matter how often retried).
    reject_payment_customers: list[str] = Field(default_factory=list)
    reject_shipping_customers: list[str] = Field(default_factory=list)
    out_of_stock_skus: list[str] = Field(default_factory=list)

    # Whether compensating calls (release / refund / cancel) also suffer faults.
    faults_on_compensation: bool = True

    # Optional seed for reproducible fault sequences.
    seed: int | None = None

    @classmethod
    def from_env(cls) -> "FailureProfile":
        seed = os.getenv("FAILURE_SEED")
        return cls(
            timeout_rate=_env_float("FAILURE_TIMEOUT_RATE", 0.20),
            server_error_rate=_env_float("FAILURE_SERVER_ERROR_RATE", 0.10),
            rate_limit_rate=_env_float("FAILURE_RATE_LIMIT_RATE", 0.05),
            timeout_stall_seconds=_env_float("FAILURE_TIMEOUT_STALL_SECONDS", 4.0),
            retry_after_seconds=_env_float("FAILURE_RETRY_AFTER_SECONDS", 0.5),
            reject_payment_customers=_env_list(
                "REJECT_PAYMENT_CUSTOMERS", "cust_declined_1,cust_declined_2,cust_declined_3"
            ),
            reject_shipping_customers=_env_list(
                "REJECT_SHIPPING_CUSTOMERS", "cust_noaddress_1,cust_noaddress_2"
            ),
            out_of_stock_skus=_env_list("OUT_OF_STOCK_SKUS", "sku_discontinued"),
            faults_on_compensation=os.getenv("FAULTS_ON_COMPENSATION", "true").lower() == "true",
            seed=int(seed) if seed else None,
        )


class FaultInjector:
    """Draws faults from a profile. Holds its own RNG so a seed is reproducible."""

    def __init__(self, profile: FailureProfile):
        self.set_profile(profile)

    def set_profile(self, profile: FailureProfile) -> None:
        self.profile = profile
        self.rng = random.Random(profile.seed)

    def draw(self, compensation: bool) -> Fault:
        p = self.profile
        if compensation and not p.faults_on_compensation:
            return "none"
        r = self.rng.random()
        if r < p.timeout_rate:
            return "timeout"
        r -= p.timeout_rate
        if r < p.server_error_rate:
            return "server_error"
        r -= p.server_error_rate
        if r < p.rate_limit_rate:
            return "rate_limit"
        return "none"

    def timeout_kind(self) -> TimeoutKind:
        weights = self.profile.timeout_kind_weights
        kinds = [k for k in ("lost_response", "slow_commit", "dropped") if weights.get(k, 0) > 0]
        if not kinds:
            return "dropped"
        return self.rng.choices(kinds, weights=[weights[k] for k in kinds])[0]  # type: ignore[return-value]

"""Shared test fixtures.

- The mock services run as a real HTTP server (uvicorn in a thread), so
  client timeouts are real timeouts.
- The workflow runs in-process. A test can stop it mid-order (simulated
  crash) and start a fresh instance on the same Postgres database.

Needs Postgres. Set TEST_MOCK_DATABASE_URL / TEST_WORKFLOW_DATABASE_URL, or
create the default local databases ftw_test_mock and ftw_test_workflow.
"""

from __future__ import annotations

import os
import socket
import threading
import time

import httpx
import psycopg
import pytest
import uvicorn

from mock_services.app import create_app as create_mock_app
from mock_services.failures import FailureProfile
from workflow.config import Settings

MOCK_DB = os.getenv("TEST_MOCK_DATABASE_URL", "postgresql://localhost/ftw_test_mock")
WORKFLOW_DB = os.getenv("TEST_WORKFLOW_DATABASE_URL", "postgresql://localhost/ftw_test_workflow")

# Fast timings so tests run in seconds. The relationships match production:
# the server stalls longer than the client waits, so stalls are real timeouts.
FAST_PROFILE = dict(
    timeout_rate=0.0, server_error_rate=0.0, rate_limit_rate=0.0,
    timeout_stall_seconds=0.4, retry_after_seconds=0.1,
    timeout_kind_weights={"lost_response": 1.0, "slow_commit": 1.0, "dropped": 1.0},
    reject_payment_customers=["cust_declined_1", "cust_declined_2"],
    reject_shipping_customers=["cust_noaddress_1"],
    out_of_stock_skus=["sku_discontinued"],
    faults_on_compensation=True, seed=None,
)


def _free_port() -> int:
    with socket.socket() as s:
        s.bind(("127.0.0.1", 0))
        return s.getsockname()[1]


@pytest.fixture(scope="session")
def mock_url() -> str:
    port = _free_port()
    app = create_mock_app(MOCK_DB, FailureProfile(**FAST_PROFILE))
    server = uvicorn.Server(uvicorn.Config(app, host="127.0.0.1", port=port, log_level="warning"))
    thread = threading.Thread(target=server.run, daemon=True)
    thread.start()
    url = f"http://127.0.0.1:{port}"
    for _ in range(100):
        try:
            if httpx.get(f"{url}/health").status_code == 200:
                break
        except httpx.HTTPError:
            pass
        time.sleep(0.05)
    yield url
    server.should_exit = True
    thread.join(timeout=5)


def _truncate_existing(dsn: str, tables: list[str]) -> None:
    with psycopg.connect(dsn, autocommit=True) as conn:
        existing = {r[0] for r in conn.execute(
            "SELECT tablename FROM pg_tables WHERE schemaname='public'").fetchall()}
        present = [t for t in tables if t in existing]
        if present:
            conn.execute(f"TRUNCATE {', '.join(present)}")


@pytest.fixture
def set_profile(mock_url):
    def _set(**changes) -> None:
        resp = httpx.put(f"{mock_url}/admin/failure-profile", json={**FAST_PROFILE, **changes})
        resp.raise_for_status()

    return _set


@pytest.fixture(autouse=True)
def clean_state(mock_url, set_profile):
    """Every test starts with empty databases and a fault-free profile."""
    httpx.post(f"{mock_url}/admin/reset").raise_for_status()
    set_profile()
    _truncate_existing(WORKFLOW_DB, ["orders", "order_events", "dead_letters",
                                     "checkpoints", "checkpoint_writes", "checkpoint_blobs"])
    yield


@pytest.fixture
def settings(mock_url) -> Settings:
    return Settings(
        database_url=WORKFLOW_DB,
        mock_services_url=mock_url,
        http_timeout_seconds=0.2,
        retry_max_attempts=10,
        retry_base_delay_seconds=0.02,
        retry_max_delay_seconds=0.3,
        compensation_max_attempts=25,
        enable_crash_simulation=True,
        crash_mode="raise",
        resume_on_startup=True,
        admin_token="",
    )

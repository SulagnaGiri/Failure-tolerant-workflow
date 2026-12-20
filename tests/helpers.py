"""Helpers shared by the tests."""

from __future__ import annotations

from contextlib import asynccontextmanager

import httpx

from workflow.app import create_app as create_workflow_app
from workflow.config import Settings


@asynccontextmanager
async def running_workflow(settings: Settings):
    """Start a workflow instance (runs startup, including resume of in-flight orders)."""
    app = create_workflow_app(settings)
    async with app.router.lifespan_context(app):
        transport = httpx.ASGITransport(app=app)
        async with httpx.AsyncClient(transport=transport, base_url="http://workflow", timeout=60) as client:
            yield app, client


async def place(client: httpx.AsyncClient, **order) -> dict:
    order.setdefault("customer_id", "cust_ok")
    resp = await client.post("/orders", json=order)
    assert resp.status_code == 202, resp.text
    return resp.json()["order"]


def mock_records(mock_url: str, order_id: str) -> dict:
    return httpx.get(f"{mock_url}/admin/orders/{order_id}").json()

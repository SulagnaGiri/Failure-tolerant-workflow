"""Chaos test: 200 orders against the full failure profile; every rule must hold."""

import asyncio
import random

from tests.helpers import place, running_workflow


async def test_chaos_200_orders(settings, set_profile):
    set_profile(timeout_rate=0.20, server_error_rate=0.10, rate_limit_rate=0.05)
    rng = random.Random(42)
    customers = (["cust_ok"] * 80 + ["cust_declined_1", "cust_declined_2"] * 4
                 + ["cust_noaddress_1"] * 8)
    async with running_workflow(settings) as (app, client):
        await asyncio.gather(*[
            place(client, order_id=f"chaos-{i:03d}", run_id="pytest-chaos",
                  customer_id=rng.choice(customers),
                  sku="sku_discontinued" if rng.random() < 0.04 else "sku_widget",
                  amount_cents=rng.randint(500, 20000))
            for i in range(200)
        ])
        await app.state.runner.wait_all()

        stats = (await client.get("/stats")).json()
        assert stats["total_orders"] == 200
        assert sum(stats["by_final_state"].values()) == 200, stats
        assert stats["total_retries"] > 0
        assert stats["by_final_state"]["completed"] > 100

        result = (await client.get("/invariants")).json()
        assert result["orders_checked"] == 200
        failed = {k: v for k, v in result["rules"].items() if not v["passed"]}
        assert not failed, failed

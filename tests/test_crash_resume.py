"""A crash between payment and shipment, then resume: the customer is charged once.

The first workflow instance stops mid-order (the crash). A second instance
starts on the same Postgres database, finds the order in flight, loads its
checkpoint and continues. The mock's records prove a single charge.
"""

import pytest

from tests.helpers import mock_records, place, running_workflow


@pytest.mark.parametrize("crash_point", ["after_charge", "before_shipment"])
async def test_crash_between_payment_and_shipment_then_resume(settings, mock_url, crash_point):
    async with running_workflow(settings) as (app, client):
        order = await place(client, simulate_crash=crash_point)
        await app.state.runner.wait_all()
        state = (await client.get(f"/orders/{order['order_id']}")).json()
        assert state["order"]["status"] == "running"          # stuck: the process "died"
        assert any(e["outcome"] == "simulated_crash" for e in state["history"])

    rec = mock_records(mock_url, order["order_id"])
    assert len(rec["charges"]) == 1 and rec["shipments"] == []  # charged, not shipped yet

    # Restart: a fresh instance resumes in-flight orders on startup.
    async with running_workflow(settings) as (app, client):
        await app.state.runner.wait_all()
        detail = (await client.get(f"/orders/{order['order_id']}")).json()
        assert detail["order"]["status"] == "completed"
        resumed = [e for e in detail["history"] if e["outcome"] == "resumed"]
        assert len(resumed) == 1

        rec = mock_records(mock_url, order["order_id"])
        assert len(rec["charges"]) == 1                        # still exactly one charge
        assert rec["charges"][0]["status"] == "charged"
        assert len(rec["shipments"]) == 1
        charge_key = next(k for k in rec["idempotency_keys"] if k["op"] == "charge_payment")
        if crash_point == "after_charge":
            # The checkpoint never learned about the charge, so the step ran
            # again: same key, so the service replayed instead of charging.
            assert resumed[0]["detail"]["resume_at"] == ["charge_payment"]
            assert charge_key["hits"] == 2
        else:
            # The charge was checkpointed: resume starts at shipment, no second call.
            assert resumed[0]["detail"]["resume_at"] == ["create_shipment"]
            assert charge_key["hits"] == 1

        result = (await client.get("/invariants")).json()
        assert result["all_passed"], result

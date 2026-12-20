"""Part B: the order graph's paths: success, retries, permanent errors, compensation."""

from tests.helpers import mock_records, place, running_workflow


async def finish(app, client, order_id):
    await app.state.runner.wait_all()
    return (await client.get(f"/orders/{order_id}")).json()


async def invariants(client):
    result = (await client.get("/invariants")).json()
    assert result["all_passed"], result
    return result


async def test_happy_path_completes(settings, mock_url):
    async with running_workflow(settings) as (app, client):
        order = await place(client)
        detail = await finish(app, client, order["order_id"])
        assert detail["order"]["status"] == "completed"
        steps = [e["step"] for e in detail["history"] if e["outcome"] == "success"]
        assert steps == ["reserve_stock", "charge_payment", "create_shipment", "send_confirmation"]
        rec = mock_records(mock_url, order["order_id"])
        assert len(rec["charges"]) == 1 and len(rec["shipments"]) == 1
        await invariants(client)


async def test_post_orders_is_idempotent_on_order_id(settings):
    async with running_workflow(settings) as (app, client):
        await place(client, order_id="same-1")
        again = await client.post("/orders", json={"order_id": "same-1", "customer_id": "cust_ok"})
        assert again.json()["created"] is False
        await app.state.runner.wait_all()
        assert (await client.get("/stats")).json()["total_orders"] == 1


async def test_transient_errors_are_retried_with_growing_backoff(settings, set_profile):
    set_profile(server_error_rate=0.5, rate_limit_rate=0.2, seed=7)
    settings.retry_max_attempts = 30
    async with running_workflow(settings) as (app, client):
        order = await place(client)
        detail = await finish(app, client, order["order_id"])
        assert detail["order"]["status"] == "completed"
        retries = [e for e in detail["history"] if e["outcome"] == "retry"]
        assert retries, "expected some retries"
        assert all(e["backoff_s"] > 0 for e in retries)
        assert any(e["error"] == "rate_limited" and e["backoff_s"] >= 0.1 for e in retries)  # honours Retry-After
        await invariants(client)


async def test_payment_rejection_is_not_retried_and_is_compensated(settings, mock_url):
    async with running_workflow(settings) as (app, client):
        order = await place(client, customer_id="cust_declined_1")
        detail = await finish(app, client, order["order_id"])
        assert detail["order"]["status"] == "failed"
        assert detail["order"]["failed_step"] == "charge_payment"
        assert detail["order"]["failure_kind"] == "permanent"
        charge_attempts = [e for e in detail["history"] if e["step"] == "charge_payment"]
        assert len(charge_attempts) == 1                  # never retried

        # Only the stock was taken, so only the stock is given back.
        undo = [e for e in detail["history"] if e["step"] in ("release_stock", "refund_payment")]
        assert {e["step"] for e in undo} == {"release_stock"}

        dead = (await client.get("/dead-letters")).json()
        assert [d["order_id"] for d in dead] == [order["order_id"]]
        assert dead[0]["failed_step"] == "charge_payment" and "card_declined" in dead[0]["reason"]

        rec = mock_records(mock_url, order["order_id"])
        assert rec["charges"] == [] and rec["reservations"][0]["status"] == "released"
        await invariants(client)


async def test_shipping_rejection_refunds_and_releases(settings, mock_url):
    async with running_workflow(settings) as (app, client):
        order = await place(client, customer_id="cust_noaddress_1")
        detail = await finish(app, client, order["order_id"])
        assert detail["order"]["status"] == "failed"
        assert detail["order"]["failed_step"] == "create_shipment"
        rec = mock_records(mock_url, order["order_id"])
        assert rec["charges"][0]["status"] == "refunded" and len(rec["refunds"]) == 1
        assert rec["reservations"][0]["status"] == "released"
        assert rec["shipments"] == []
        await invariants(client)


async def test_out_of_stock_fails_without_touching_payment(settings, mock_url):
    async with running_workflow(settings) as (app, client):
        order = await place(client, sku="sku_discontinued")
        detail = await finish(app, client, order["order_id"])
        assert detail["order"]["failed_step"] == "reserve_stock"
        assert not any(e["step"].endswith("payment") for e in detail["history"])
        assert mock_records(mock_url, order["order_id"])["charges"] == []
        await invariants(client)


async def test_retries_exhausted_compensates_the_ambiguous_step(settings, mock_url, set_profile):
    # Every reserve attempt "times out", but the first one really went through
    # (lost response). The workflow cannot know that, so after giving up it
    # must still try to undo the step, and the undo must find the reservation.
    set_profile(timeout_rate=1.0, timeout_kind_weights={"lost_response": 1}, faults_on_compensation=False)
    settings.retry_max_attempts = 3
    async with running_workflow(settings) as (app, client):
        order_id = "ambiguous-1"
        await place(client, order_id=order_id)
        detail = await finish(app, client, order_id)
        assert detail["order"]["status"] == "failed"
        assert detail["order"]["failed_step"] == "reserve_stock"
        assert detail["order"]["failure_kind"] == "retries_exhausted"
        assert detail["attempts_per_step"]["reserve_stock"] == 3
        rec = mock_records(mock_url, order_id)
        assert len(rec["reservations"]) == 1                     # it did happen, once
        assert rec["reservations"][0]["status"] == "released"    # and was undone
        undo = next(e for e in detail["history"] if e["step"] == "release_stock")
        assert undo["detail"]["status"] == "released"
        await invariants(client)


async def test_retry_from_dead_letter_after_fixing_the_cause(settings, mock_url, set_profile):
    async with running_workflow(settings) as (app, client):
        order = await place(client, customer_id="cust_declined_2")
        assert (await finish(app, client, order["order_id"]))["order"]["status"] == "failed"

        # A person fixes the cause: the customer's card now works.
        set_profile(reject_payment_customers=["cust_declined_1"])
        resp = await client.post(f"/dead-letters/{order['order_id']}/retry")
        assert resp.status_code == 200 and resp.json()["gen"] == 2

        detail = await finish(app, client, order["order_id"])
        assert detail["order"]["status"] == "completed" and detail["order"]["gen"] == 2
        assert (await client.get("/dead-letters")).json() == []
        rec = mock_records(mock_url, order["order_id"])
        assert len(rec["charges"]) == 1 and len(rec["shipments"]) == 1
        assert [r["status"] for r in sorted(rec["reservations"], key=lambda r: r["created_at"])] \
            == ["released", "reserved"]
        await invariants(client)

        again = await client.post(f"/dead-letters/{order['order_id']}/retry")
        assert again.status_code == 404


async def test_dashboard_and_mock_relay(settings, mock_url):
    async with running_workflow(settings) as (app, client):
        page = await client.get("/")
        assert page.status_code == 200 and "Order workflow dashboard" in page.text
        config = (await client.get("/ui/config")).json()
        assert config["crash_simulation"] is True
        profile = (await client.get("/ui/mock/failure-profile")).json()
        assert "timeout_rate" in profile
        updated = await client.put("/ui/mock/failure-profile", json={"rate_limit_rate": 0.0})
        assert updated.status_code == 200
        order = await place(client)
        await app.state.runner.wait_all()
        records = (await client.get(f"/ui/mock/orders/{order['order_id']}")).json()
        assert len(records["charges"]) == 1

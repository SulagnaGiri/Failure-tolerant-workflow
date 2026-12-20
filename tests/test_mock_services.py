"""Part A: the mock services' idempotency and failure behaviour."""

import threading
import time

import httpx


def charge(url, key, customer="cust_ok", order="o1", amount=500, timeout=5.0):
    return httpx.post(f"{url}/payments/charge", headers={"Idempotency-Key": key}, timeout=timeout,
                      json={"order_id": order, "customer_id": customer, "amount_cents": amount})


def ledger(url):
    return httpx.get(f"{url}/admin/ledger").json()["orders"]


def test_same_key_returns_same_result_and_charges_once(mock_url):
    first = charge(mock_url, "k1")
    second = charge(mock_url, "k1")
    assert first.status_code == second.status_code == 201
    assert first.json()["charge_id"] == second.json()["charge_id"]
    assert second.headers["idempotent-replayed"] == "true"
    assert ledger(mock_url)["o1"]["charges"] == 1


def test_missing_key_is_rejected(mock_url):
    resp = httpx.post(f"{mock_url}/payments/charge",
                      json={"order_id": "o1", "customer_id": "c", "amount_cents": 1})
    assert resp.status_code == 400


def test_key_reused_with_different_request_is_rejected(mock_url):
    assert charge(mock_url, "k1", amount=500).status_code == 201
    resp = charge(mock_url, "k1", amount=999)
    assert resp.status_code == 422
    assert resp.json()["error"]["code"] == "idempotency_key_reused"


def test_permanent_rejection_is_stable_and_replayed(mock_url):
    for _ in range(3):
        resp = charge(mock_url, "k-declined", customer="cust_declined_1")
        assert resp.status_code == 402
        assert resp.json()["error"]["code"] == "card_declined"
    assert "o1" not in ledger(mock_url)


def test_lost_response_timeout_then_retry_with_same_key_charges_once(mock_url, set_profile):
    # The charge happens, but the response never arrives in time.
    set_profile(timeout_rate=1.0, timeout_kind_weights={"lost_response": 1})
    try:
        charge(mock_url, "k-lost", timeout=0.2)
        raise AssertionError("expected a timeout")
    except httpx.TimeoutException:
        pass
    assert ledger(mock_url)["o1"]["charges"] == 1   # it did happen

    set_profile()                                     # faults off; caller retries
    resp = charge(mock_url, "k-lost")
    assert resp.status_code == 201 and resp.headers["idempotent-replayed"] == "true"
    assert ledger(mock_url)["o1"]["charges"] == 1   # and only once


def test_slow_commit_blocks_retries_and_undo_until_it_settles(mock_url, set_profile):
    set_profile(timeout_rate=1.0, timeout_kind_weights={"slow_commit": 1}, faults_on_compensation=False)
    t = threading.Thread(target=lambda: charge(mock_url, "k-slow", timeout=5))
    t.start()
    time.sleep(0.1)
    set_profile(faults_on_compensation=False)         # no new faults; first request still stalled

    retry = charge(mock_url, "k-slow")
    assert retry.status_code == 409 and retry.json()["error"]["code"] == "request_in_progress"
    refund = httpx.post(f"{mock_url}/payments/refund", headers={"Idempotency-Key": "k-slow:undo"},
                        json={"order_id": "o1", "charge_idempotency_key": "k-slow"})
    assert refund.status_code == 409                  # cannot undo something still in flight

    t.join()
    refund = httpx.post(f"{mock_url}/payments/refund", headers={"Idempotency-Key": "k-slow:undo"},
                        json={"order_id": "o1", "charge_idempotency_key": "k-slow"})
    assert refund.json()["status"] == "refunded"
    row = ledger(mock_url)["o1"]
    assert row["charges"] == 1 and row["net_charged_cents"] == 0


def test_undo_of_something_that_never_happened_is_a_no_op(mock_url):
    resp = httpx.post(f"{mock_url}/payments/refund", headers={"Idempotency-Key": "u1"},
                      json={"order_id": "o9", "charge_idempotency_key": "never-sent"})
    assert resp.status_code == 200 and resp.json()["status"] == "nothing_to_refund"


def test_injected_errors_have_no_side_effect(mock_url, set_profile):
    set_profile(server_error_rate=1.0)
    assert charge(mock_url, "k5").status_code == 503
    set_profile(rate_limit_rate=1.0)
    resp = charge(mock_url, "k5")
    assert resp.status_code == 429 and "retry-after" in resp.headers
    assert ledger(mock_url) == {}

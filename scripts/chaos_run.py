"""Chaos run: fire N orders at a deployed workflow, wait for all, check the rules.

    python scripts/chaos_run.py --workflow-url https://orders.example.com \
        --mock-url https://mock.example.com --orders 200

Uses the mock's failure profile to mix in customers and SKUs that are
permanently rejected. Prints a Markdown report and exits non-zero if any
rule is broken.
"""

from __future__ import annotations

import argparse
import asyncio
import json
import random
import sys
import time
import uuid

import httpx

FINAL = {"completed", "failed", "compensation_failed"}


async def main() -> int:
    p = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    p.add_argument("--workflow-url", default="http://localhost:8000")
    p.add_argument("--mock-url", default="http://localhost:8001")
    p.add_argument("--orders", type=int, default=200)
    p.add_argument("--concurrency", type=int, default=50, help="orders submitted at once")
    p.add_argument("--run-id", default=None)
    p.add_argument("--seed", type=int, default=None)
    p.add_argument("--reject-share", type=float, default=0.15,
                   help="share of orders using a permanently rejected customer or SKU")
    p.add_argument("--timeout", type=float, default=900, help="seconds to wait for all orders")
    p.add_argument("--json-out", default=None, help="also write the full results to this file")
    args = p.parse_args()

    run_id = args.run_id or f"chaos-{time.strftime('%Y%m%d-%H%M%S')}-{uuid.uuid4().hex[:4]}"
    rng = random.Random(args.seed)

    async with httpx.AsyncClient(timeout=30) as http:
        profile = (await http.get(f"{args.mock_url}/admin/failure-profile")).json()
        bad = ([("customer", c) for c in profile["reject_payment_customers"]]
               + [("customer", c) for c in profile["reject_shipping_customers"]]
               + [("sku", s) for s in profile["out_of_stock_skus"]])

        def make_order(i: int) -> dict:
            order = {"order_id": f"{run_id}-{i:04d}", "run_id": run_id,
                     "customer_id": f"cust_{rng.randint(1000, 9999)}", "sku": "sku_widget",
                     "quantity": rng.randint(1, 3), "amount_cents": rng.randint(500, 20000)}
            if bad and rng.random() < args.reject_share:
                kind, value = rng.choice(bad)
                order["customer_id" if kind == "customer" else "sku"] = value
            return order

        orders = [make_order(i) for i in range(args.orders)]
        print(f"run {run_id}: {len(orders)} orders against {args.workflow_url}", file=sys.stderr)
        print("failure profile: " + json.dumps({k: profile[k] for k in (
            "timeout_rate", "server_error_rate", "rate_limit_rate", "timeout_stall_seconds")}), file=sys.stderr)

        started = time.monotonic()
        sem = asyncio.Semaphore(args.concurrency)

        async def submit(order: dict) -> None:
            async with sem:
                for attempt in range(5):  # POST is idempotent on order_id, so retrying is safe
                    try:
                        r = await http.post(f"{args.workflow_url}/orders", json=order)
                        if r.status_code < 500:
                            r.raise_for_status()
                            return
                    except httpx.TransportError:
                        pass
                    await asyncio.sleep(0.5 * 2 ** attempt)
                raise RuntimeError(f"could not submit {order['order_id']}")

        await asyncio.gather(*(submit(o) for o in orders))
        print(f"submitted in {time.monotonic() - started:.1f}s; waiting for final states...", file=sys.stderr)

        while True:
            rows = (await http.get(f"{args.workflow_url}/orders",
                                   params={"run_id": run_id, "limit": 1000})).json()
            done = sum(r["status"] in FINAL for r in rows)
            print(f"  {done}/{len(orders)} final", file=sys.stderr)
            if done == len(orders):
                break
            if time.monotonic() - started > args.timeout:
                print("timed out waiting for orders", file=sys.stderr)
                break
            await asyncio.sleep(3)
        elapsed = time.monotonic() - started

        stats = (await http.get(f"{args.workflow_url}/stats")).json()
        inv = (await http.get(f"{args.workflow_url}/invariants", params={"run_id": run_id})).json()
        ledger = (await http.get(f"{args.mock_url}/admin/ledger")).json()["totals"]

    by_state: dict[str, int] = {}
    for r in rows:
        by_state[r["status"]] = by_state.get(r["status"], 0) + 1
    failed_steps: dict[str, int] = {}
    for r in rows:
        if r["failed_step"]:
            k = f"{r['failed_step']} ({r['failure_kind']})"
            failed_steps[k] = failed_steps.get(k, 0) + 1

    out = [f"## Chaos run `{run_id}`", "",
           f"{len(orders)} orders, finished in {elapsed:.0f}s. Failure profile: "
           f"{profile['timeout_rate']:.0%} timeouts, {profile['server_error_rate']:.0%} server errors, "
           f"{profile['rate_limit_rate']:.0%} rate limits, plus permanently rejected customers/SKUs.", "",
           "| Final state | Orders |", "|---|---|"]
    out += [f"| {s} | {n} |" for s, n in sorted(by_state.items())]
    out += ["", "| Failed at step (kind) | Orders |", "|---|---|"]
    out += [f"| {s} | {n} |" for s, n in sorted(failed_steps.items())] or ["| none | 0 |"]
    out += ["", "| Retries by error (all runs) | Count |", "|---|---|"]
    out += [f"| {e} | {n} |" for e, n in stats["retries_by_error"].items()]
    out += ["", "| Mock service requests (all runs) | Count |", "|---|---|"]
    out += [f"| {o} | {n} |" for o, n in ledger["by_outcome"].items()]
    out += ["", "| Rule | Result |", "|---|---|"]
    out += [f"| {name}: {r['description']} | {'PASS' if r['passed'] else 'FAIL (' + str(r['violation_count']) + ')'} |"
            for name, r in inv["rules"].items()]
    out += ["", f"**All rules passed: {inv['all_passed']}** ({inv['orders_checked']} orders checked)"]
    print("\n".join(out))

    if args.json_out:
        with open(args.json_out, "w") as f:
            json.dump({"run_id": run_id, "elapsed_s": elapsed, "by_state": by_state, "stats": stats,
                       "invariants": inv, "mock_totals": ledger}, f, indent=2, default=str)
    return 0 if inv["all_passed"] and len(rows) == len(orders) else 1


if __name__ == "__main__":
    sys.exit(asyncio.run(main()))

"""Invariant checks: compare what the workflow says with what the services really did.

The services' ledger is the ground truth for money and goods, so every
rule is checked against it, not against the workflow's own opinion.
"""

from __future__ import annotations

from .db import FINAL

EMPTY = {"charges": 0, "charges_active": 0, "net_charged_cents": 0,
         "shipments_active": 0, "reservations_active": 0}

RULES = {
    "R1_never_charged_twice":
        "at most one live charge per order, and at most one charge per attempt generation",
    "R2_never_charged_without_shipment":
        "money is kept only when a live shipment exists",
    "R3_final_and_exactly_compensated":
        "every order is final; completed = charged + shipped + stock held, "
        "failed = everything undone",
    "R4_permanent_errors_never_retried":
        "no attempt follows a permanent rejection of the same step",
}


def check_invariants(orders: list[dict], ledger: dict[str, dict], permanent_retried: list[dict]) -> dict:
    violations: dict[str, list] = {name: [] for name in RULES}

    for o in orders:
        oid = o["order_id"]
        led = {**EMPTY, **ledger.get(oid, {})}

        if led["charges_active"] > 1 or led["charges"] > o["gen"]:
            violations["R1_never_charged_twice"].append({"order_id": oid, "ledger": led})

        if led["net_charged_cents"] > 0 and led["shipments_active"] == 0:
            violations["R2_never_charged_without_shipment"].append({"order_id": oid, "ledger": led})

        status = o["status"]
        problem = None
        if status not in FINAL:
            problem = f"not final (status={status})"
        elif status == "completed":
            if not (led["charges_active"] == 1 and led["net_charged_cents"] == o["amount_cents"]
                    and led["shipments_active"] == 1 and led["reservations_active"] == 1):
                problem = "completed but side effects do not match"
        elif status == "failed":
            if led["charges_active"] or led["net_charged_cents"] or led["shipments_active"] \
                    or led["reservations_active"]:
                problem = "failed but something was not undone"
        else:  # compensation_failed: a person has to finish the undo
            problem = "compensation did not finish"
        if problem:
            violations["R3_final_and_exactly_compensated"].append(
                {"order_id": oid, "status": status, "problem": problem, "ledger": led})

    violations["R4_permanent_errors_never_retried"] = permanent_retried

    rules = {name: {"description": desc, "passed": not violations[name],
                    "violations": violations[name][:20], "violation_count": len(violations[name])}
             for name, desc in RULES.items()}
    return {"orders_checked": len(orders), "all_passed": all(r["passed"] for r in rules.values()),
            "rules": rules}

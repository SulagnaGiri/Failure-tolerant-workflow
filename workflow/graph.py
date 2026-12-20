"""Part B: the order graph.

    START -> reserve_stock -> charge_payment -> create_shipment -> send_confirmation -> END
                  |                 |                  |
                  +--------(any step fails)-----------+-> compensate -> dead_letter -> END

The checkpointer saves the state after every node, so after a crash the
graph resumes at the first node that had not finished. A node that was
interrupted runs again from its start; that is safe because its service
call reuses the same idempotency key.
"""

from __future__ import annotations

import os
from dataclasses import dataclass
from typing import Callable, TypedDict

from langgraph.graph import END, START, StateGraph

from .config import Settings
from .db import OrderDB
from .keys import step_key, undo_key
from .services import RetriesExhausted, ServiceClient, StepFailed

FORWARD_STEPS = ("reserve_stock", "charge_payment", "create_shipment")
CRASH_POINTS = ("after_charge", "before_shipment")

# How to undo each forward step: endpoint, and the field naming the original key.
UNDO = {
    "create_shipment": ("cancel_shipment", "/shipping/cancel", "shipment_idempotency_key"),
    "charge_payment": ("refund_payment", "/payments/refund", "charge_idempotency_key"),
    "reserve_stock": ("release_stock", "/inventory/release", "reservation_idempotency_key"),
}


class OrderState(TypedDict, total=False):
    order_id: str
    gen: int
    customer_id: str
    sku: str
    quantity: int
    amount_cents: int
    simulate_crash: str | None

    reservation_id: str | None
    charge_id: str | None
    shipment_id: str | None
    done: list[str]               # forward steps that definitely succeeded

    failed_step: str | None
    failure_kind: str | None      # permanent | retries_exhausted
    failure_reason: str | None
    compensation: list[dict]
    final_status: str


class SimulatedCrash(Exception):
    """Raised instead of killing the process when CRASH_MODE=raise (tests)."""


@dataclass
class Deps:
    settings: Settings
    db: OrderDB
    services: ServiceClient
    crash: Callable[[], None]


def default_crash(settings: Settings) -> Callable[[], None]:
    def crash() -> None:
        if settings.crash_mode == "exit":
            os._exit(1)  # a real crash: no cleanup, no graceful shutdown
        raise SimulatedCrash("simulated crash")

    return crash


def build_graph(deps: Deps, checkpointer):
    db, services, settings = deps.db, deps.services, deps.settings

    async def maybe_crash(state: OrderState, point: str) -> None:
        if state.get("simulate_crash") == point and await db.consume_crash(state["order_id"]):
            await db.add_event(state["order_id"], state["gen"], point, None, "simulated_crash",
                               detail={"message": f"process crashed at {point}"})
            deps.crash()

    def failed(state: OrderState, exc: StepFailed) -> dict:
        return {"failed_step": exc.step, "failure_kind": exc.kind, "failure_reason": exc.reason}

    async def forward(state: OrderState, step: str, path: str, payload: dict) -> dict:
        oid, gen = state["order_id"], state["gen"]
        await db.update_order(oid, status="running", current_step=step)
        return await services.call(order_id=oid, gen=gen, step=step, path=path, payload=payload,
                                   key=step_key(oid, gen, step), max_attempts=settings.retry_max_attempts)

    # ---- forward nodes -------------------------------------------------
    async def reserve_stock(state: OrderState) -> dict:
        try:
            body = await forward(state, "reserve_stock", "/inventory/reserve", {
                "order_id": state["order_id"], "sku": state["sku"], "quantity": state["quantity"]})
        except StepFailed as exc:
            return failed(state, exc)
        return {"reservation_id": body["reservation_id"], "done": [*state.get("done", []), "reserve_stock"]}

    async def charge_payment(state: OrderState) -> dict:
        try:
            body = await forward(state, "charge_payment", "/payments/charge", {
                "order_id": state["order_id"], "customer_id": state["customer_id"],
                "amount_cents": state["amount_cents"]})
        except StepFailed as exc:
            return failed(state, exc)
        # Worst moment to crash: the card is charged but the checkpoint does not know yet.
        await maybe_crash(state, "after_charge")
        return {"charge_id": body["charge_id"], "done": [*state.get("done", []), "charge_payment"]}

    async def create_shipment(state: OrderState) -> dict:
        # Crash after the charge checkpoint was saved, before the shipment call.
        await maybe_crash(state, "before_shipment")
        try:
            body = await forward(state, "create_shipment", "/shipping/shipments", {
                "order_id": state["order_id"], "customer_id": state["customer_id"],
                "sku": state["sku"], "quantity": state["quantity"]})
        except StepFailed as exc:
            return failed(state, exc)
        return {"shipment_id": body["shipment_id"], "done": [*state.get("done", []), "create_shipment"]}

    async def send_confirmation(state: OrderState) -> dict:
        # Local step (an outbox entry). It cannot fail in a way that should undo the order.
        oid, gen = state["order_id"], state["gen"]
        await db.add_event(oid, gen, "send_confirmation", 1, "success", detail={
            "to": state["customer_id"], "message": f"Order {oid} confirmed, shipment {state['shipment_id']}"})
        await db.update_order(oid, status="completed", current_step="send_confirmation")
        return {"final_status": "completed"}

    # ---- failure path ----------------------------------------------------
    async def compensate(state: OrderState) -> dict:
        """Undo, in reverse order, every step whose effect may exist.

        - Steps in `done` definitely happened.
        - The failed step may also have happened if it ran out of retries:
          a timed-out attempt can have succeeded on the server. A permanent
          rejection means it did not happen, so it is not undone.
        The service answers "nothing_to_..." when an undo finds no effect,
        so the result records exactly what was reversed.
        """
        oid, gen = state["order_id"], state["gen"]
        await db.update_order(oid, status="compensating", current_step="compensate",
                              failed_step=state["failed_step"], failure_kind=state["failure_kind"],
                              failure_reason=state["failure_reason"])
        to_undo = list(reversed(state.get("done", [])))
        if state["failure_kind"] == RetriesExhausted.kind:
            to_undo.insert(0, state["failed_step"])

        results = []
        for step in to_undo:
            op, path, field = UNDO[step]
            try:
                body = await services.call(
                    order_id=oid, gen=gen, step=op, path=path,
                    payload={"order_id": oid, field: step_key(oid, gen, step)},
                    key=undo_key(oid, gen, step), max_attempts=settings.compensation_max_attempts)
                results.append({"step": step, "undo": op, "ok": True, "result": body.get("status")})
            except StepFailed as exc:
                results.append({"step": step, "undo": op, "ok": False, "error": exc.reason})
        return {"compensation": results}

    async def dead_letter(state: OrderState) -> dict:
        oid, gen = state["order_id"], state["gen"]
        comp = state.get("compensation", [])
        status = "failed" if all(r["ok"] for r in comp) else "compensation_failed"
        snapshot = {k: state.get(k) for k in ("order_id", "gen", "customer_id", "sku", "quantity",
                                               "amount_cents", "reservation_id", "charge_id", "done")}
        await db.add_dead_letter(oid, gen, state["failed_step"], state["failure_kind"],
                                 state["failure_reason"], comp, snapshot)
        await db.add_event(oid, gen, "dead_letter", None, status,
                           detail={"failed_step": state["failed_step"], "reason": state["failure_reason"]})
        await db.update_order(oid, status=status, current_step="dead_letter")
        return {"final_status": status}

    # ---- wiring ------------------------------------------------------------
    def route(next_step: str):
        def router(state: OrderState) -> str:
            return "compensate" if state.get("failed_step") else next_step
        return router

    g = StateGraph(OrderState)
    for name, fn in [("reserve_stock", reserve_stock), ("charge_payment", charge_payment),
                     ("create_shipment", create_shipment), ("send_confirmation", send_confirmation),
                     ("compensate", compensate), ("dead_letter", dead_letter)]:
        g.add_node(name, fn)
    g.add_edge(START, "reserve_stock")
    g.add_conditional_edges("reserve_stock", route("charge_payment"), ["charge_payment", "compensate"])
    g.add_conditional_edges("charge_payment", route("create_shipment"), ["create_shipment", "compensate"])
    g.add_conditional_edges("create_shipment", route("send_confirmation"), ["send_confirmation", "compensate"])
    g.add_edge("send_confirmation", END)
    g.add_edge("compensate", "dead_letter")
    g.add_edge("dead_letter", END)
    return g.compile(checkpointer=checkpointer)

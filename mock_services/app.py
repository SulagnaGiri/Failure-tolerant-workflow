"""Part A: mock inventory, payment and shipping services with injected faults.

Every mutating endpoint requires an `Idempotency-Key` header. The first
request with a key is executed; any later request with the same key gets
the stored response back (header `Idempotent-Replayed: true`) and causes no
new side effect. A key that is still being processed returns
409 `request_in_progress`, which callers must treat as retryable.
"""

from __future__ import annotations

import asyncio
import hashlib
import json
import logging
import os
from contextlib import asynccontextmanager

from fastapi import Depends, FastAPI, Header, HTTPException, Request
from fastapi.responses import JSONResponse
from pydantic import BaseModel, Field

from .failures import FailureProfile, FaultInjector
from .store import Effect, OriginalInProgress, Store

log = logging.getLogger("mock_services")


class ReserveRequest(BaseModel):
    order_id: str
    sku: str
    quantity: int = Field(gt=0)


class ChargeRequest(BaseModel):
    order_id: str
    customer_id: str
    amount_cents: int = Field(gt=0)


class ShipmentRequest(BaseModel):
    order_id: str
    customer_id: str
    sku: str
    quantity: int = Field(gt=0)


class ReleaseRequest(BaseModel):
    order_id: str
    reservation_idempotency_key: str  # the key the reserve call used


class RefundRequest(BaseModel):
    order_id: str
    charge_idempotency_key: str


class CancelShipmentRequest(BaseModel):
    order_id: str
    shipment_idempotency_key: str


def _error(status: int, code: str, message: str, retry_after: float | None = None) -> JSONResponse:
    headers = {"Retry-After": f"{retry_after:g}"} if retry_after is not None else None
    return JSONResponse({"error": {"code": code, "message": message}}, status_code=status, headers=headers)


def create_app(database_url: str | None = None, profile: FailureProfile | None = None) -> FastAPI:
    database_url = database_url or os.getenv("DATABASE_URL", "postgresql://localhost/ftw_mock")
    admin_token = os.getenv("ADMIN_TOKEN", "")

    @asynccontextmanager
    async def lifespan(app: FastAPI):
        app.state.store = Store(database_url)
        await app.state.store.open()
        app.state.faults = FaultInjector(profile or FailureProfile.from_env())
        yield
        await app.state.store.close()

    app = FastAPI(title="Mock order services", version="1.0", lifespan=lifespan)

    def require_admin(x_admin_token: str | None = Header(default=None)) -> None:
        if admin_token and x_admin_token != admin_token:
            raise HTTPException(status_code=401, detail="admin token required")

    async def execute(request: Request, op: str, key: str | None, payload: BaseModel,
                      effect: Effect, compensation: bool = False) -> JSONResponse:
        """Run one mutating operation with fault injection and idempotency."""
        store: Store = request.app.state.store
        faults: FaultInjector = request.app.state.faults
        profile = faults.profile
        order_id = getattr(payload, "order_id", None)

        if not key:
            return _error(400, "missing_idempotency_key", "Idempotency-Key header is required")
        request_hash = hashlib.sha256(json.dumps(payload.model_dump(), sort_keys=True).encode()).hexdigest()

        # Faults that hit "at the gateway", before the request reaches business logic.
        fault = faults.draw(compensation)
        if fault == "server_error":
            await store.log(op, key, order_id, "server_error", 503)
            return _error(503, "service_unavailable", "injected server error")
        if fault == "rate_limit":
            await store.log(op, key, order_id, "rate_limited", 429)
            return _error(429, "rate_limited", "injected rate limit", profile.retry_after_seconds)

        if not await store.claim(op, key, request_hash, order_id):
            existing = await store.get_idem(op, key)
            if existing is None or existing["state"] == "in_progress":
                await store.log(op, key, order_id, "in_progress", 409)
                return _error(409, "request_in_progress", "a request with this key is still running",
                              profile.retry_after_seconds)
            if existing["request_hash"] != request_hash:
                await store.log(op, key, order_id, "key_reused", 422)
                return _error(422, "idempotency_key_reused", "key was already used with a different request")
            await store.bump_hits(op, key)
            await store.log(op, key, order_id, "replayed", existing["status_code"])
            if fault == "timeout":  # a replay's response can be lost too
                await asyncio.sleep(profile.timeout_stall_seconds)
                return _error(504, "gateway_timeout", "injected timeout (replay)")
            return JSONResponse(existing["body"], status_code=existing["status_code"],
                                headers={"Idempotent-Replayed": "true"})

        # We hold the key: this request is the one that performs the effect.
        async def apply() -> tuple[int, dict]:
            return await store.apply(op, key, order_id, effect)

        try:
            if fault == "timeout":
                kind = faults.timeout_kind()
                if kind == "lost_response":      # effect happens, the reply is lost
                    await apply()
                    await asyncio.sleep(profile.timeout_stall_seconds)
                elif kind == "slow_commit":      # effect happens after the caller gave up
                    await asyncio.sleep(profile.timeout_stall_seconds)
                    await apply()
                else:                            # dropped: effect never happens
                    await asyncio.sleep(profile.timeout_stall_seconds)
                    await store.release_claim(op, key)
                await store.log(op, key, order_id, f"timeout:{kind}", 504)
                return _error(504, "gateway_timeout", f"injected timeout ({kind})")
            status, body = await apply()
            return JSONResponse(body, status_code=status)
        except OriginalInProgress as exc:
            await store.release_claim(op, key)
            await store.log(op, key, order_id, "in_progress", 409)
            return _error(409, "request_in_progress", str(exc), profile.retry_after_seconds)
        except Exception:
            log.exception("effect failed for %s %s", op, key)
            await store.release_claim(op, key)
            await store.log(op, key, order_id, "server_error", 500)
            return _error(500, "internal_error", "unexpected error")

    # ---- forward operations -----------------------------------------
    @app.post("/inventory/reserve", status_code=201)
    async def reserve_stock(req: ReserveRequest, request: Request, idempotency_key: str | None = Header(None)):
        async def effect(conn, key):
            if req.sku in request.app.state.faults.profile.out_of_stock_skus:
                return 422, {"error": {"code": "out_of_stock", "message": f"{req.sku} is out of stock"}}
            return 201, await Store.reserve(conn, req.order_id, req.sku, req.quantity, key)

        return await execute(request, "reserve_stock", idempotency_key, req, effect)

    @app.post("/payments/charge", status_code=201)
    async def charge_payment(req: ChargeRequest, request: Request, idempotency_key: str | None = Header(None)):
        async def effect(conn, key):
            if req.customer_id in request.app.state.faults.profile.reject_payment_customers:
                return 402, {"error": {"code": "card_declined", "message": "payment method declined"}}
            return 201, await Store.charge(conn, req.order_id, req.customer_id, req.amount_cents, key)

        return await execute(request, "charge_payment", idempotency_key, req, effect)

    @app.post("/shipping/shipments", status_code=201)
    async def create_shipment(req: ShipmentRequest, request: Request, idempotency_key: str | None = Header(None)):
        async def effect(conn, key):
            if req.customer_id in request.app.state.faults.profile.reject_shipping_customers:
                return 422, {"error": {"code": "address_undeliverable", "message": "cannot ship to this address"}}
            return 201, await Store.ship(conn, req.order_id, req.customer_id, req.sku, req.quantity, key)

        return await execute(request, "create_shipment", idempotency_key, req, effect)

    # ---- compensating operations ------------------------------------
    # Each undo names the key of the request it undoes. It reverses only what
    # that request really did, and answers "nothing_to_..." if it did nothing.

    @app.post("/inventory/release")
    async def release_stock(req: ReleaseRequest, request: Request, idempotency_key: str | None = Header(None)):
        async def effect(conn, key):
            await Store.ensure_original_settled(conn, "reserve_stock", req.reservation_idempotency_key)
            return 200, await Store.release(conn, req.reservation_idempotency_key)

        return await execute(request, "release_stock", idempotency_key, req, effect, compensation=True)

    @app.post("/payments/refund")
    async def refund_payment(req: RefundRequest, request: Request, idempotency_key: str | None = Header(None)):
        async def effect(conn, key):
            await Store.ensure_original_settled(conn, "charge_payment", req.charge_idempotency_key)
            return 200, await Store.refund(conn, req.charge_idempotency_key, key)

        return await execute(request, "refund_payment", idempotency_key, req, effect, compensation=True)

    @app.post("/shipping/cancel")
    async def cancel_shipment(req: CancelShipmentRequest, request: Request,
                              idempotency_key: str | None = Header(None)):
        async def effect(conn, key):
            await Store.ensure_original_settled(conn, "create_shipment", req.shipment_idempotency_key)
            return 200, await Store.cancel_shipment(conn, req.shipment_idempotency_key)

        return await execute(request, "cancel_shipment", idempotency_key, req, effect, compensation=True)

    # ---- health and admin -------------------------------------------
    @app.get("/health")
    async def health(request: Request):
        async with request.app.state.store.pool.connection() as conn:
            await conn.execute("SELECT 1")
        return {"status": "ok", "service": "mock-services"}

    @app.get("/admin/failure-profile")
    async def get_profile(request: Request):
        return request.app.state.faults.profile

    @app.put("/admin/failure-profile", dependencies=[Depends(require_admin)])
    async def update_profile(changes: dict, request: Request):
        merged = {**request.app.state.faults.profile.model_dump(), **changes}
        new = FailureProfile.model_validate(merged)
        request.app.state.faults.set_profile(new)
        return new

    @app.get("/admin/orders/{order_id}")
    async def order_records(order_id: str, request: Request):
        """Every record the services hold for one order: proof of what really happened."""
        return await request.app.state.store.order_records(order_id)

    @app.get("/admin/ledger")
    async def ledger(request: Request):
        store: Store = request.app.state.store
        return {"totals": await store.totals(), "orders": await store.ledger()}

    @app.post("/admin/reset", dependencies=[Depends(require_admin)])
    async def reset(request: Request):
        await request.app.state.store.reset()
        return {"status": "reset"}

    return app


app = create_app()

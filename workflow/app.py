"""Order workflow API.

POST /orders                       start an order (idempotent on order_id)
GET  /orders/{id}                  status and step history, with backoff per attempt
GET  /orders                       list orders
GET  /dead-letters                 orders that need a person
POST /dead-letters/{id}/retry      resume a dead-lettered order after the cause is fixed
GET  /stats                        counts by final state
GET  /invariants                   check the rules against the services' ledger
GET  /health
GET  /                             dashboard (workflow/static/index.html)
"""

from __future__ import annotations

import asyncio
import logging
import uuid
from contextlib import asynccontextmanager
from pathlib import Path
from typing import Callable, Literal

import httpx
from fastapi import Body, Depends, FastAPI, Header, HTTPException, Request
from fastapi.responses import HTMLResponse
from langgraph.checkpoint.postgres.aio import AsyncPostgresSaver
from pydantic import BaseModel, Field

from .config import Settings
from .db import FINAL, OrderDB
from .graph import CRASH_POINTS, Deps, SimulatedCrash, build_graph, default_crash
from .invariants import check_invariants
from .services import ServiceClient

log = logging.getLogger("workflow")

DASHBOARD = Path(__file__).parent / "static" / "index.html"


class OrderIn(BaseModel):
    order_id: str | None = Field(None, description="Optional client-chosen id; reusing it returns the same order")
    customer_id: str
    sku: str = "sku_widget"
    quantity: int = Field(1, gt=0)
    amount_cents: int = Field(2500, gt=0)
    run_id: str | None = Field(None, description="Label to group orders, e.g. a chaos run")
    simulate_crash: Literal["after_charge", "before_shipment"] | None = None


class OrderRunner:
    """Runs orders as background tasks and resumes them from their checkpoint."""

    def __init__(self, db: OrderDB, graph):
        self.db = db
        self.graph = graph
        self.tasks: dict[tuple[str, int], asyncio.Task] = {}

    @staticmethod
    def config(order_id: str, gen: int) -> dict:
        return {"configurable": {"thread_id": f"{order_id}:g{gen}"}}

    def spawn(self, order_id: str, gen: int) -> asyncio.Task:
        key = (order_id, gen)
        task = self.tasks.get(key)
        if task is None or task.done():
            task = asyncio.create_task(self._run(order_id, gen))
            self.tasks[key] = task
            task.add_done_callback(lambda t: self.tasks.pop(key, None) if self.tasks.get(key) is t else None)
        return task

    async def _run(self, order_id: str, gen: int) -> None:
        cfg = self.config(order_id, gen)
        snapshot = await self.graph.aget_state(cfg)
        if snapshot.values and not snapshot.next:
            return  # already finished
        if snapshot.values:
            # A checkpoint exists: continue from it (input None = resume).
            await self.db.add_event(order_id, gen, "workflow", None, "resumed",
                                    detail={"resume_at": list(snapshot.next)})
            graph_input = None
        else:
            order = await self.db.get_order(order_id)
            graph_input = {k: order[k] for k in ("order_id", "customer_id", "sku", "quantity",
                                                 "amount_cents", "simulate_crash")}
            graph_input.update(gen=gen, done=[], compensation=[])
        try:
            await self.graph.ainvoke(graph_input, cfg, durability="sync")
        except SimulatedCrash:
            log.warning("order %s crashed (simulated); it stays in flight until resumed", order_id)
        except asyncio.CancelledError:
            raise
        except Exception:
            log.exception("order %s stopped with an unexpected error; it will resume on restart", order_id)
            await self.db.add_event(order_id, gen, "workflow", None, "workflow_error")

    async def resume_in_flight(self) -> list[str]:
        rows = await self.db.in_flight()
        for r in rows:
            self.spawn(r["order_id"], r["gen"])
        return [r["order_id"] for r in rows]

    async def wait_all(self) -> None:
        while self.tasks:
            await asyncio.gather(*list(self.tasks.values()), return_exceptions=True)


def create_app(settings: Settings | None = None, crash: Callable[[], None] | None = None) -> FastAPI:
    settings = settings or Settings()

    @asynccontextmanager
    async def lifespan(app: FastAPI):
        db = OrderDB(settings.database_url)
        await db.open()
        checkpointer = AsyncPostgresSaver(db.pool)
        await checkpointer.setup()
        http = httpx.AsyncClient(
            base_url=settings.mock_services_url,
            timeout=settings.http_timeout_seconds,
            limits=httpx.Limits(max_connections=200, max_keepalive_connections=50),
        )
        services = ServiceClient(settings, http, db.add_event)
        deps = Deps(settings, db, services, crash or default_crash(settings))
        runner = OrderRunner(db, build_graph(deps, checkpointer))
        app.state.settings, app.state.db, app.state.runner = settings, db, runner
        if settings.resume_on_startup:
            resumed = await runner.resume_in_flight()
            if resumed:
                log.warning("resuming %d in-flight orders: %s", len(resumed), resumed[:10])
        yield
        for task in list(runner.tasks.values()):
            task.cancel()
        await asyncio.gather(*runner.tasks.values(), return_exceptions=True)
        await http.aclose()
        await db.close()

    app = FastAPI(title="Failure-tolerant order workflow", version="1.0", lifespan=lifespan)

    def require_admin(x_admin_token: str | None = Header(default=None)) -> None:
        if settings.admin_token and x_admin_token != settings.admin_token:
            raise HTTPException(status_code=401, detail="admin token required")

    def db_of(request: Request) -> OrderDB:
        return request.app.state.db

    @app.get("/health")
    async def health(request: Request):
        async with db_of(request).pool.connection() as conn:
            await conn.execute("SELECT 1")
        return {"status": "ok", "service": "order-workflow"}

    @app.post("/orders", status_code=202)
    async def start_order(body: OrderIn, request: Request, wait: bool = False):
        if body.simulate_crash and not settings.enable_crash_simulation:
            raise HTTPException(400, "crash simulation is disabled on this deployment")
        order = body.model_dump()
        order["order_id"] = body.order_id or f"ord_{uuid.uuid4().hex[:10]}"
        row, created = await db_of(request).create_order(order)
        runner: OrderRunner = request.app.state.runner
        if created:
            task = runner.spawn(row["order_id"], row["gen"])
            if wait:
                await asyncio.shield(task)
                row = await db_of(request).get_order(row["order_id"])
        return {"created": created, "order": row}

    @app.get("/orders")
    async def list_orders(request: Request, status: str | None = None, run_id: str | None = None,
                          limit: int = 100):
        return await db_of(request).list_orders(status, run_id, min(limit, 1000))

    @app.get("/orders/{order_id}")
    async def get_order(order_id: str, request: Request):
        db = db_of(request)
        order = await db.get_order(order_id)
        if order is None:
            raise HTTPException(404, "order not found")
        history = await db.events(order_id)
        attempts: dict[str, int] = {}
        for e in history:
            if e["attempt"] is not None:
                attempts[e["step"]] = max(attempts.get(e["step"], 0), e["attempt"])
        return {
            "order": order,
            "final": order["status"] in FINAL,
            "attempts_per_step": attempts,
            "total_backoff_s": round(sum(e["backoff_s"] or 0 for e in history), 3),
            "history": history,
            "service_records": f"{settings.mock_public_url or settings.mock_services_url}/admin/orders/{order_id}",
        }

    @app.get("/dead-letters")
    async def dead_letters(request: Request, status: Literal["open", "retried", "all"] = "open"):
        return await db_of(request).dead_letters(None if status == "all" else status)

    @app.post("/dead-letters/{order_id}/retry", dependencies=[Depends(require_admin)])
    async def retry_dead_letter(order_id: str, request: Request):
        """Stretch goal: resume an order after a person fixed the cause.

        The old attempt was fully compensated, so the order restarts from the
        first step under a new generation (new idempotency keys; the old keys
        would just replay the old rejection).
        """
        gen = await db_of(request).restart_from_dead_letter(order_id)
        if gen is None:
            raise HTTPException(404, "no open dead letter for this order")
        await db_of(request).add_event(order_id, gen, "workflow", None, "retried_from_dead_letter")
        request.app.state.runner.spawn(order_id, gen)
        return {"order_id": order_id, "gen": gen, "status": "pending"}

    @app.get("/stats")
    async def stats(request: Request):
        return await db_of(request).stats()

    @app.get("/invariants")
    async def invariants(request: Request, run_id: str | None = None):
        db = db_of(request)
        async with httpx.AsyncClient(base_url=settings.mock_services_url, timeout=30) as client:
            resp = await client.get("/admin/ledger")
            resp.raise_for_status()
            ledger = resp.json()["orders"]
        orders = await db.all_orders()
        if run_id:
            orders = [o for o in orders if o["run_id"] == run_id]
        ids = {o["order_id"] for o in orders}
        retried = [r for r in await db.permanent_errors_retried() if r["order_id"] in ids]
        return check_invariants(orders, ledger, retried)

    @app.post("/admin/resume", dependencies=[Depends(require_admin)])
    async def resume(request: Request):
        return {"resumed": await request.app.state.runner.resume_in_flight()}

    @app.get("/admin/crash-points")
    async def crash_points():
        return {"enabled": settings.enable_crash_simulation, "points": CRASH_POINTS}

    # ---- dashboard ---------------------------------------------------------
    # The browser cannot call the mock directly (another origin), so the few
    # mock endpoints the dashboard needs are relayed here.

    @app.get("/", response_class=HTMLResponse, include_in_schema=False)
    async def dashboard():
        return HTMLResponse(DASHBOARD.read_text(encoding="utf-8"))

    @app.get("/ui/config", include_in_schema=False)
    async def ui_config():
        return {
            "mock_public_url": settings.mock_public_url or settings.mock_services_url,
            "crash_simulation": settings.enable_crash_simulation,
            "admin_token_required": bool(settings.admin_token),
            "http_timeout_seconds": settings.http_timeout_seconds,
            "retry_max_attempts": settings.retry_max_attempts,
            "retry_base_delay_seconds": settings.retry_base_delay_seconds,
            "retry_max_delay_seconds": settings.retry_max_delay_seconds,
        }

    async def relay(method: str, path: str, json: dict | None = None):
        headers = {"X-Admin-Token": settings.admin_token} if settings.admin_token else {}
        async with httpx.AsyncClient(base_url=settings.mock_services_url, timeout=15) as client:
            resp = await client.request(method, path, json=json, headers=headers)
        if resp.status_code >= 400:
            raise HTTPException(resp.status_code, resp.text)
        return resp.json()

    @app.get("/ui/mock/failure-profile", include_in_schema=False)
    async def ui_profile():
        return await relay("GET", "/admin/failure-profile")

    @app.put("/ui/mock/failure-profile", dependencies=[Depends(require_admin)], include_in_schema=False)
    async def ui_update_profile(changes: dict = Body(...)):
        return await relay("PUT", "/admin/failure-profile", changes)

    @app.get("/ui/mock/orders/{order_id}", include_in_schema=False)
    async def ui_mock_records(order_id: str):
        return await relay("GET", f"/admin/orders/{order_id}")

    return app


def _make_default_app() -> FastAPI:
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(name)s: %(message)s")
    return create_app()


app = _make_default_app()

"""The workflow's own tables: orders, step history and dead letters.

The LangGraph checkpointer keeps its tables in the same Postgres database.
"""

from __future__ import annotations

from typing import Any

from psycopg.rows import dict_row
from psycopg.types.json import Jsonb
from psycopg_pool import AsyncConnectionPool

SCHEMA = """
CREATE TABLE IF NOT EXISTS orders (
    order_id       TEXT PRIMARY KEY,
    gen            INTEGER NOT NULL DEFAULT 1,
    run_id         TEXT,
    customer_id    TEXT NOT NULL,
    sku            TEXT NOT NULL,
    quantity       INTEGER NOT NULL,
    amount_cents   INTEGER NOT NULL,
    status         TEXT NOT NULL,
    current_step   TEXT,
    failed_step    TEXT,
    failure_kind   TEXT,
    failure_reason TEXT,
    simulate_crash TEXT,
    crash_consumed BOOLEAN NOT NULL DEFAULT FALSE,
    created_at     TIMESTAMPTZ NOT NULL DEFAULT now(),
    updated_at     TIMESTAMPTZ NOT NULL DEFAULT now(),
    finished_at    TIMESTAMPTZ
);
CREATE INDEX IF NOT EXISTS ix_orders_status ON orders(status);
CREATE INDEX IF NOT EXISTS ix_orders_run ON orders(run_id);

CREATE TABLE IF NOT EXISTS order_events (
    id          BIGSERIAL PRIMARY KEY,
    order_id    TEXT NOT NULL,
    gen         INTEGER NOT NULL,
    ts          TIMESTAMPTZ NOT NULL DEFAULT clock_timestamp(),
    step        TEXT NOT NULL,
    attempt     INTEGER,
    outcome     TEXT NOT NULL,
    http_status INTEGER,
    error       TEXT,
    backoff_s   DOUBLE PRECISION,
    duration_ms INTEGER,
    detail      JSONB
);
CREATE INDEX IF NOT EXISTS ix_events_order ON order_events(order_id, id);

CREATE TABLE IF NOT EXISTS dead_letters (
    order_id       TEXT NOT NULL,
    gen            INTEGER NOT NULL,
    failed_step    TEXT NOT NULL,
    failure_kind   TEXT NOT NULL,
    reason         TEXT NOT NULL,
    compensation   JSONB NOT NULL,
    order_snapshot JSONB NOT NULL,
    status         TEXT NOT NULL DEFAULT 'open',   -- open | retried
    created_at     TIMESTAMPTZ NOT NULL DEFAULT now(),
    retried_at     TIMESTAMPTZ,
    PRIMARY KEY (order_id, gen)
);
"""

IN_FLIGHT = ("pending", "running", "compensating")
FINAL = ("completed", "failed", "compensation_failed")
ORDER_COLUMNS = ("order_id", "run_id", "customer_id", "sku", "quantity", "amount_cents", "simulate_crash")


class OrderDB:
    def __init__(self, dsn: str, max_size: int = 30):
        # autocommit + dict_row + prepare_threshold=0 is what AsyncPostgresSaver
        # expects, so the checkpointer shares this pool.
        self.pool = AsyncConnectionPool(
            dsn, open=False, min_size=2, max_size=max_size,
            kwargs={"autocommit": True, "row_factory": dict_row, "prepare_threshold": 0},
        )

    async def open(self) -> None:
        await self.pool.open()
        async with self.pool.connection() as conn:
            # prepare_threshold=0 forbids several statements in one execute.
            for statement in filter(str.strip, SCHEMA.split(";")):
                await conn.execute(statement)

    async def close(self) -> None:
        await self.pool.close()

    async def _one(self, sql: str, args: tuple = ()) -> dict | None:
        async with self.pool.connection() as conn:
            cur = await conn.execute(sql, args)
            return await cur.fetchone()

    async def _all(self, sql: str, args: tuple = ()) -> list[dict[str, Any]]:
        async with self.pool.connection() as conn:
            cur = await conn.execute(sql, args)
            return await cur.fetchall()

    async def _exec(self, sql: str, args: tuple = ()) -> int:
        async with self.pool.connection() as conn:
            cur = await conn.execute(sql, args)
            return cur.rowcount

    # ---- orders ------------------------------------------------------
    async def create_order(self, order: dict) -> tuple[dict, bool]:
        """Insert an order. If the id exists already, return the stored one (POST is idempotent)."""
        cols = ", ".join(ORDER_COLUMNS)
        marks = ", ".join(["%s"] * len(ORDER_COLUMNS))
        row = await self._one(
            f"INSERT INTO orders ({cols}, status) VALUES ({marks}, 'pending') "
            "ON CONFLICT (order_id) DO NOTHING RETURNING *",
            tuple(order.get(c) for c in ORDER_COLUMNS),
        )
        if row is not None:
            return row, True
        return await self.get_order(order["order_id"]), False  # type: ignore[return-value]

    async def get_order(self, order_id: str) -> dict | None:
        return await self._one("SELECT * FROM orders WHERE order_id=%s", (order_id,))

    async def list_orders(self, status: str | None, run_id: str | None, limit: int) -> list[dict]:
        sql, args = "SELECT * FROM orders WHERE TRUE", []
        if status:
            sql += " AND status=%s"
            args.append(status)
        if run_id:
            sql += " AND run_id=%s"
            args.append(run_id)
        sql += " ORDER BY created_at DESC LIMIT %s"
        args.append(limit)
        return await self._all(sql, tuple(args))

    async def all_orders(self) -> list[dict]:
        return await self._all("SELECT * FROM orders")

    async def update_order(self, order_id: str, **fields: Any) -> None:
        sets = ", ".join(f"{k}=%s" for k in fields)
        final = " , finished_at=now()" if fields.get("status") in FINAL else ""
        await self._exec(
            f"UPDATE orders SET {sets}, updated_at=now(){final} WHERE order_id=%s",
            (*fields.values(), order_id),
        )

    async def in_flight(self) -> list[dict]:
        return await self._all("SELECT order_id, gen FROM orders WHERE status = ANY(%s)", (list(IN_FLIGHT),))

    async def consume_crash(self, order_id: str) -> bool:
        """Mark the simulated crash as used, so the resumed run does not crash again."""
        n = await self._exec(
            "UPDATE orders SET crash_consumed=TRUE WHERE order_id=%s AND NOT crash_consumed", (order_id,)
        )
        return n == 1

    # ---- step history ------------------------------------------------
    async def add_event(self, order_id: str, gen: int, step: str, attempt: int | None, outcome: str, *,
                        http_status: int | None = None, error: str | None = None,
                        backoff_s: float | None = None, duration_ms: int | None = None,
                        detail: dict | None = None) -> None:
        await self._exec(
            "INSERT INTO order_events(order_id,gen,step,attempt,outcome,http_status,error,backoff_s,"
            "duration_ms,detail) VALUES (%s,%s,%s,%s,%s,%s,%s,%s,%s,%s)",
            (order_id, gen, step, attempt, outcome, http_status, error, backoff_s, duration_ms,
             Jsonb(detail) if detail is not None else None),
        )

    async def events(self, order_id: str) -> list[dict]:
        return await self._all(
            "SELECT gen, ts, step, attempt, outcome, http_status, error, backoff_s, duration_ms, detail "
            "FROM order_events WHERE order_id=%s ORDER BY id",
            (order_id,),
        )

    async def permanent_errors_retried(self) -> list[dict]:
        """Any attempt made on a step after that step got a permanent error (should be none)."""
        return await self._all(
            "SELECT p.order_id, p.gen, p.step FROM order_events p "
            "JOIN order_events later ON later.order_id=p.order_id AND later.gen=p.gen "
            "AND later.step=p.step AND later.id > p.id AND later.attempt IS NOT NULL "
            "WHERE p.outcome='permanent_error'"
        )

    # ---- dead letters ------------------------------------------------
    async def add_dead_letter(self, order_id: str, gen: int, failed_step: str, failure_kind: str,
                              reason: str, compensation: list, snapshot: dict) -> None:
        await self._exec(
            "INSERT INTO dead_letters(order_id,gen,failed_step,failure_kind,reason,compensation,order_snapshot) "
            "VALUES (%s,%s,%s,%s,%s,%s,%s) ON CONFLICT (order_id, gen) DO NOTHING",
            (order_id, gen, failed_step, failure_kind, reason, Jsonb(compensation), Jsonb(snapshot)),
        )

    async def dead_letters(self, status: str | None) -> list[dict]:
        if status:
            return await self._all("SELECT * FROM dead_letters WHERE status=%s ORDER BY created_at DESC", (status,))
        return await self._all("SELECT * FROM dead_letters ORDER BY created_at DESC")

    async def restart_from_dead_letter(self, order_id: str) -> int | None:
        """Close the open dead letter and move the order to a new generation. Returns the new gen."""
        async with self.pool.connection() as conn:
            async with conn.transaction():
                cur = await conn.execute(
                    "UPDATE dead_letters SET status='retried', retried_at=now() "
                    "WHERE order_id=%s AND status='open' RETURNING gen",
                    (order_id,),
                )
                row = await cur.fetchone()
                if row is None:
                    return None
                cur = await conn.execute(
                    "UPDATE orders SET gen=gen+1, status='pending', current_step=NULL, failed_step=NULL, "
                    "failure_kind=NULL, failure_reason=NULL, finished_at=NULL, updated_at=now() "
                    "WHERE order_id=%s RETURNING gen",
                    (order_id,),
                )
                return (await cur.fetchone())["gen"]

    # ---- stats -------------------------------------------------------
    async def stats(self) -> dict:
        by_status = {r["status"]: r["n"] for r in await self._all(
            "SELECT status, COUNT(*) AS n FROM orders GROUP BY status ORDER BY status")}
        by_run = await self._all(
            "SELECT COALESCE(run_id,'(none)') AS run_id, status, COUNT(*) AS n FROM orders "
            "GROUP BY 1, 2 ORDER BY 1, 2")
        runs: dict[str, dict] = {}
        for r in by_run:
            runs.setdefault(r["run_id"], {})[r["status"]] = r["n"]
        retries = {r["error"]: r["n"] for r in await self._all(
            "SELECT error, COUNT(*) AS n FROM order_events WHERE outcome='retry' GROUP BY error ORDER BY error")}
        failures = {r["failure_kind"]: r["n"] for r in await self._all(
            "SELECT failure_kind, COUNT(*) AS n FROM orders WHERE failure_kind IS NOT NULL GROUP BY 1")}
        dl = {r["status"]: r["n"] for r in await self._all(
            "SELECT status, COUNT(*) AS n FROM dead_letters GROUP BY status")}
        return {
            "total_orders": sum(by_status.values()),
            "by_final_state": {s: by_status.get(s, 0) for s in FINAL},
            "in_flight": {s: by_status[s] for s in IN_FLIGHT if s in by_status},
            "failures_by_kind": failures,
            "retries_by_error": retries,
            "total_retries": sum(retries.values()),
            "dead_letters": dl,
            "by_run": runs,
        }

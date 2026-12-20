"""Postgres storage for the mock services: idempotency records and the ledger.

A side effect (a charge row, say) and the idempotency record that stores
its response are written in the same transaction, so one is never saved
without the other.
"""

from __future__ import annotations

import time
import uuid
from typing import Any, Awaitable, Callable

from psycopg import AsyncConnection
from psycopg.rows import dict_row
from psycopg.types.json import Jsonb
from psycopg_pool import AsyncConnectionPool

SCHEMA = """
CREATE TABLE IF NOT EXISTS idempotency (
    op           TEXT NOT NULL,
    key          TEXT NOT NULL,
    request_hash TEXT NOT NULL,
    state        TEXT NOT NULL,          -- in_progress | completed
    status_code  INTEGER,
    body         JSONB,
    order_id     TEXT,
    hits         INTEGER NOT NULL DEFAULT 1,
    created_at   DOUBLE PRECISION NOT NULL,
    PRIMARY KEY (op, key)
);
CREATE TABLE IF NOT EXISTS reservations (
    id TEXT PRIMARY KEY, order_id TEXT, sku TEXT, quantity INTEGER, status TEXT,
    idem_key TEXT UNIQUE, created_at DOUBLE PRECISION, released_at DOUBLE PRECISION
);
CREATE TABLE IF NOT EXISTS charges (
    id TEXT PRIMARY KEY, order_id TEXT, customer_id TEXT, amount_cents INTEGER, status TEXT,
    idem_key TEXT UNIQUE, created_at DOUBLE PRECISION, refunded_at DOUBLE PRECISION
);
CREATE TABLE IF NOT EXISTS refunds (
    id TEXT PRIMARY KEY, charge_id TEXT UNIQUE, order_id TEXT, amount_cents INTEGER,
    idem_key TEXT UNIQUE, created_at DOUBLE PRECISION
);
CREATE TABLE IF NOT EXISTS shipments (
    id TEXT PRIMARY KEY, order_id TEXT, customer_id TEXT, sku TEXT, quantity INTEGER, status TEXT,
    idem_key TEXT UNIQUE, created_at DOUBLE PRECISION, cancelled_at DOUBLE PRECISION
);
CREATE TABLE IF NOT EXISTS request_log (
    id BIGSERIAL PRIMARY KEY, ts DOUBLE PRECISION, op TEXT, idem_key TEXT,
    order_id TEXT, outcome TEXT, status_code INTEGER
);
CREATE INDEX IF NOT EXISTS ix_log_order ON request_log(order_id);
CREATE INDEX IF NOT EXISTS ix_idem_order ON idempotency(order_id);
CREATE INDEX IF NOT EXISTS ix_charges_order ON charges(order_id);
CREATE INDEX IF NOT EXISTS ix_res_order ON reservations(order_id);
CREATE INDEX IF NOT EXISTS ix_ship_order ON shipments(order_id);
"""

TABLES = ("idempotency", "reservations", "charges", "refunds", "shipments", "request_log")

Effect = Callable[[AsyncConnection, str], Awaitable[tuple[int, dict]]]


class OriginalInProgress(Exception):
    """An undo was asked for while the request it undoes is still being processed."""


def _new_id(prefix: str) -> str:
    return f"{prefix}_{uuid.uuid4().hex[:12]}"


class Store:
    def __init__(self, dsn: str):
        self.pool = AsyncConnectionPool(
            dsn, open=False, min_size=1, max_size=20,
            kwargs={"autocommit": True, "row_factory": dict_row},
        )

    async def open(self) -> None:
        await self.pool.open()
        async with self.pool.connection() as conn:
            await conn.execute(SCHEMA)

    async def close(self) -> None:
        await self.pool.close()

    # ---- idempotency -------------------------------------------------
    async def claim(self, op: str, key: str, request_hash: str, order_id: str | None) -> bool:
        """Atomically claim a key. False means some request already holds it."""
        async with self.pool.connection() as conn:
            cur = await conn.execute(
                "INSERT INTO idempotency(op,key,request_hash,state,order_id,created_at) "
                "VALUES (%s,%s,%s,'in_progress',%s,%s) ON CONFLICT DO NOTHING",
                (op, key, request_hash, order_id, time.time()),
            )
            return cur.rowcount == 1

    async def get_idem(self, op: str, key: str) -> dict | None:
        async with self.pool.connection() as conn:
            cur = await conn.execute("SELECT * FROM idempotency WHERE op=%s AND key=%s", (op, key))
            return await cur.fetchone()

    async def release_claim(self, op: str, key: str) -> None:
        async with self.pool.connection() as conn:
            await conn.execute(
                "DELETE FROM idempotency WHERE op=%s AND key=%s AND state='in_progress'", (op, key)
            )

    async def bump_hits(self, op: str, key: str) -> None:
        async with self.pool.connection() as conn:
            await conn.execute("UPDATE idempotency SET hits=hits+1 WHERE op=%s AND key=%s", (op, key))

    async def log(self, op: str, key: str | None, order_id: str | None, outcome: str, code: int) -> None:
        async with self.pool.connection() as conn:
            await conn.execute(
                "INSERT INTO request_log(ts,op,idem_key,order_id,outcome,status_code) "
                "VALUES (%s,%s,%s,%s,%s,%s)",
                (time.time(), op, key, order_id, outcome, code),
            )

    async def apply(self, op: str, key: str, order_id: str | None, effect: Effect) -> tuple[int, dict]:
        """Run the effect and store its response under the key, in one transaction."""
        async with self.pool.connection() as conn:
            async with conn.transaction():
                status, body = await effect(conn, key)
                await conn.execute(
                    "UPDATE idempotency SET state='completed', status_code=%s, body=%s "
                    "WHERE op=%s AND key=%s",
                    (status, Jsonb(body), op, key),
                )
                await conn.execute(
                    "INSERT INTO request_log(ts,op,idem_key,order_id,outcome,status_code) "
                    "VALUES (%s,%s,%s,%s,%s,%s)",
                    (time.time(), op, key, order_id, "ok" if status < 400 else "rejected", status),
                )
        return status, body

    # ---- effects (each runs inside Store.apply's transaction) --------
    @staticmethod
    async def ensure_original_settled(conn: AsyncConnection, op: str, key: str) -> None:
        """Lock the original request's key. If it is still in flight, refuse the undo.

        Locking the row also means a slow original cannot commit halfway
        through the undo: it waits for the lock, so the two are serialized.
        """
        cur = await conn.execute(
            "SELECT state FROM idempotency WHERE op=%s AND key=%s FOR UPDATE", (op, key)
        )
        row = await cur.fetchone()
        if row is not None and row["state"] == "in_progress":
            raise OriginalInProgress(f"{op} {key} is still in progress")

    @staticmethod
    async def reserve(conn: AsyncConnection, order_id: str, sku: str, quantity: int, key: str) -> dict:
        rid = _new_id("res")
        await conn.execute(
            "INSERT INTO reservations VALUES (%s,%s,%s,%s,'reserved',%s,%s,NULL)",
            (rid, order_id, sku, quantity, key, time.time()),
        )
        return {"reservation_id": rid, "status": "reserved", "order_id": order_id}

    @staticmethod
    async def charge(conn: AsyncConnection, order_id: str, customer_id: str, amount: int, key: str) -> dict:
        cid = _new_id("ch")
        await conn.execute(
            "INSERT INTO charges VALUES (%s,%s,%s,%s,'charged',%s,%s,NULL)",
            (cid, order_id, customer_id, amount, key, time.time()),
        )
        return {"charge_id": cid, "status": "charged", "amount_cents": amount, "order_id": order_id}

    @staticmethod
    async def ship(conn: AsyncConnection, order_id: str, customer_id: str, sku: str, qty: int, key: str) -> dict:
        sid = _new_id("shp")
        await conn.execute(
            "INSERT INTO shipments VALUES (%s,%s,%s,%s,%s,'created',%s,%s,NULL)",
            (sid, order_id, customer_id, sku, qty, key, time.time()),
        )
        return {"shipment_id": sid, "status": "created", "order_id": order_id}

    @staticmethod
    async def release(conn: AsyncConnection, reserve_key: str) -> dict:
        cur = await conn.execute("SELECT * FROM reservations WHERE idem_key=%s FOR UPDATE", (reserve_key,))
        row = await cur.fetchone()
        if row is None:
            return {"status": "nothing_to_release"}
        if row["status"] == "reserved":
            await conn.execute(
                "UPDATE reservations SET status='released', released_at=%s WHERE id=%s",
                (time.time(), row["id"]),
            )
        return {"status": "released", "reservation_id": row["id"]}

    @staticmethod
    async def refund(conn: AsyncConnection, charge_key: str, refund_key: str) -> dict:
        cur = await conn.execute("SELECT * FROM charges WHERE idem_key=%s FOR UPDATE", (charge_key,))
        row = await cur.fetchone()
        if row is None:
            return {"status": "nothing_to_refund"}
        if row["status"] == "charged":
            await conn.execute(
                "INSERT INTO refunds VALUES (%s,%s,%s,%s,%s,%s)",
                (_new_id("rf"), row["id"], row["order_id"], row["amount_cents"], refund_key, time.time()),
            )
            await conn.execute(
                "UPDATE charges SET status='refunded', refunded_at=%s WHERE id=%s", (time.time(), row["id"])
            )
        return {"status": "refunded", "charge_id": row["id"], "amount_cents": row["amount_cents"]}

    @staticmethod
    async def cancel_shipment(conn: AsyncConnection, ship_key: str) -> dict:
        cur = await conn.execute("SELECT * FROM shipments WHERE idem_key=%s FOR UPDATE", (ship_key,))
        row = await cur.fetchone()
        if row is None:
            return {"status": "nothing_to_cancel"}
        if row["status"] == "created":
            await conn.execute(
                "UPDATE shipments SET status='cancelled', cancelled_at=%s WHERE id=%s",
                (time.time(), row["id"]),
            )
        return {"status": "cancelled", "shipment_id": row["id"]}

    # ---- inspection --------------------------------------------------
    async def _rows(self, sql: str, args: tuple = ()) -> list[dict[str, Any]]:
        async with self.pool.connection() as conn:
            cur = await conn.execute(sql, args)
            return await cur.fetchall()

    async def order_records(self, order_id: str) -> dict:
        q = (order_id,)
        return {
            "order_id": order_id,
            "reservations": await self._rows("SELECT * FROM reservations WHERE order_id=%s", q),
            "charges": await self._rows("SELECT * FROM charges WHERE order_id=%s", q),
            "refunds": await self._rows("SELECT * FROM refunds WHERE order_id=%s", q),
            "shipments": await self._rows("SELECT * FROM shipments WHERE order_id=%s", q),
            "idempotency_keys": await self._rows(
                "SELECT op,key,state,status_code,hits FROM idempotency WHERE order_id=%s ORDER BY created_at", q
            ),
            "request_log": await self._rows(
                "SELECT ts,op,idem_key,outcome,status_code FROM request_log WHERE order_id=%s ORDER BY id", q
            ),
        }

    async def ledger(self) -> dict[str, dict]:
        """Per-order summary of every side effect, used for the invariant checks."""
        out: dict[str, dict] = {}

        def entry(oid: str) -> dict:
            return out.setdefault(oid, {
                "charges": 0, "charges_active": 0, "charged_cents": 0, "refunded_cents": 0,
                "shipments": 0, "shipments_active": 0, "reservations": 0, "reservations_active": 0,
            })

        for r in await self._rows("SELECT order_id,status,amount_cents FROM charges"):
            e = entry(r["order_id"])
            e["charges"] += 1
            e["charged_cents"] += r["amount_cents"]
            e["charges_active"] += r["status"] == "charged"
        for r in await self._rows("SELECT order_id,amount_cents FROM refunds"):
            entry(r["order_id"])["refunded_cents"] += r["amount_cents"]
        for r in await self._rows("SELECT order_id,status FROM shipments"):
            e = entry(r["order_id"])
            e["shipments"] += 1
            e["shipments_active"] += r["status"] == "created"
        for r in await self._rows("SELECT order_id,status FROM reservations"):
            e = entry(r["order_id"])
            e["reservations"] += 1
            e["reservations_active"] += r["status"] == "reserved"
        for e in out.values():
            e["net_charged_cents"] = e["charged_cents"] - e["refunded_cents"]
        return out

    async def totals(self) -> dict:
        rows = await self._rows("SELECT outcome, COUNT(*) AS n FROM request_log GROUP BY outcome ORDER BY outcome")
        by_outcome = {r["outcome"]: r["n"] for r in rows}
        counts = (await self._rows(
            "SELECT (SELECT COUNT(*) FROM charges) AS charges, (SELECT COUNT(*) FROM refunds) AS refunds, "
            "(SELECT COUNT(*) FROM shipments WHERE status='created') AS active_shipments"
        ))[0]
        return {"requests": sum(by_outcome.values()), "by_outcome": by_outcome, **counts}

    async def reset(self) -> None:
        async with self.pool.connection() as conn:
            await conn.execute(f"TRUNCATE {', '.join(TABLES)}")

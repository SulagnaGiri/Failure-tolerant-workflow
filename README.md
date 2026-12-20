# Failure-tolerant order workflow

An order-fulfilment workflow that calls three unreliable outside services
(inventory, payment, shipping) and guarantees, whatever fails:

1. **A customer is never charged twice.**
2. **A customer is never charged for an order that cannot ship.**
3. **Every order ends in a clean final state:** completed (charged, shipped, stock held) or
   failed (everything undone, order in the dead letters for a person).

It has two parts, each with a `/health` endpoint, and both start with `docker compose up`:

| Part | What it is | Port |
|---|---|---|
| **A. Mock services** (`mock_services/`) | Fake inventory, payment and shipping APIs that fail on purpose, from a configurable failure profile. Every mutating endpoint is idempotent. | 8001 |
| **B. Order workflow** (`workflow/`) | A LangGraph graph that runs each order, with retries, compensation, a dead-letter queue and a Postgres checkpointer. | 8000 |

## Architecture

```mermaid
flowchart LR
    client([Client / chaos script]) -->|POST /orders| api

    subgraph WF["Order workflow (FastAPI, port 8000)"]
        api[API] --> runner[Order runner<br/>background task per order]
        runner --> graph
        subgraph graph["LangGraph order graph"]
            direction LR
            R[reserve_stock] -->|ok| C[charge_payment] -->|ok| S[create_shipment] -->|ok| N[send_confirmation]
            R -->|fail| X[compensate]
            C -->|fail| X
            S -->|fail| X
            X --> D[dead_letter]
        end
        graph --> sc[Service client<br/>classify errors · retry with backoff<br/>same Idempotency-Key on every attempt]
    end

    sc -->|HTTP + Idempotency-Key| mock

    subgraph MK["Mock services (FastAPI, port 8001)"]
        mock[reserve · charge · ship<br/>release · refund · cancel] --> fp[Failure profile<br/>timeouts · 5xx · 429 · permanent rejections]
    end

    graph -. checkpoint after every node .-> pgw[(Postgres: order_workflow<br/>checkpoints · orders · step history · dead letters)]
    api --> pgw
    mock --> pgm[(Postgres: mock_services<br/>idempotency keys · charges · refunds · shipments)]
    pgw --- vol[[persistent volume pgdata]]
    pgm --- vol
```

### The order graph

| Node | Calls | On failure |
|---|---|---|
| `reserve_stock` | `POST /inventory/reserve` | → `compensate` |
| `charge_payment` | `POST /payments/charge` | → `compensate` |
| `create_shipment` | `POST /shipping/shipments` | → `compensate` |
| `send_confirmation` | local outbox entry | (cannot fail the order) |
| `compensate` | `POST /shipping/cancel`, `/payments/refund`, `/inventory/release` in reverse order | records what each undo found |
| `dead_letter` | stores order, failing step, reason and compensation results | — |

### How each failure is handled

| Failure | Classified as | What happens |
|---|---|---|
| Timeout (no reply within `HTTP_TIMEOUT_SECONDS`) | transient | retry, same key |
| 500 / 502 / 503 / 504 | transient | retry, same key |
| 429 rate limit | transient | retry after `max(backoff, Retry-After)` |
| 409 `request_in_progress` (same key still running) | transient | retry after `Retry-After` |
| 402 card declined, 422 out of stock / undeliverable | **permanent** | **no retry**, go straight to `compensate` |
| Transient errors on every attempt | retries exhausted | `compensate`, **including the failed step**, because a timed-out attempt may have succeeded |

Backoff is exponential with jitter: `ceiling = min(5s, 0.2s × 2^(attempt-1))`, then wait a random
time between `ceiling/2` and `ceiling`. Every attempt, its error and its backoff go into
the order's step history (`GET /orders/{id}`).

## Dashboard

The workflow serves a dashboard at its root URL (`/`), for example
<https://workflow-production-27b0094b.up.railway.app/>. It uses only the API below, and relays
the few mock-service calls it needs through `/ui/*`.

| Tab | Shows |
|---|---|
| **Overview** | Live counts by final state; the four invariant checks with a "Run checks" button; one-click scenarios (normal, declined card, undeliverable, out of stock, crash after payment, crash before shipment); a **chaos run** button that fires N orders and checks the rules when they are all final; retries by error |
| **Order detail** (click any order) | The pipeline coloured by what happened, every attempt with its HTTP status and **the backoff waited before the next one**, crash and resume events, and next to it **what the services really recorded**: charges, refunds, reservations, shipments and how many times each idempotency key was received |
| **Dead letters** | Failing step, permanent or exhausted, reason, what compensation undid, and a **Retry** button (stretch goal) |
| **Failure profile** | View and edit the mock's fault rates and rejection lists, with presets, and the workflow's retry policy |

Links: `/#order=<id>` opens an order; `/#orders`, `/#dead` and `/#profile` open a tab. Changing
the profile and retrying dead letters need the admin token (🔑 button, kept in the browser only).

## Why idempotency keys and retries have to be designed together

A timeout tells you nothing about whether the request worked. The charge may have gone
through and only the response was lost. So:

- **Retries without idempotency keys** turn every lost response into a double charge.
- **Idempotency keys without retries** are safe, but every small glitch leaves an order stuck.
- **Together they only work if the key is the same on every attempt.** A new random key per
  attempt makes each retry look like a new payment. This workflow derives the key from
  `(order_id, generation, step)` (`workflow/keys.py`), so it is identical across retries
  **and across crashes**: the resumed process computes the same key without having to
  remember it.

The two designs also constrain each other in less obvious ways:

- The service must store the key **in the same transaction** as the effect, or a crash
  between the two leaves an effect with no record of it (`mock_services/store.py: Store.apply`).
- A retry can arrive **while the first attempt is still running** (a slow commit). The service
  answers `409 request_in_progress` instead of running the effect a second time. The client
  must treat that 409 as retryable, not as a rejection.
- An **undo** (refund) must name the key of the request it undoes. The service then reverses
  exactly what that key did, answers "nothing to refund" if it did nothing, and refuses to
  undo a request that is still in flight. That is how compensation "undoes exactly what
  happened", even when the workflow itself cannot know.
- Retrying an order **from the dead letters** needs **new** keys (a new generation). The old
  keys would just replay the old rejection.

## Crash and resume

LangGraph saves a checkpoint to Postgres after every node, with `durability="sync"`, so the
checkpoint is written before the next node starts. Each order's status is also kept in the
`orders` table. On startup the workflow finds every order that is still in flight and calls
the graph with no input, which **resumes from the last checkpoint**.

`POST /orders` accepts `"simulate_crash": "after_charge" | "before_shipment"`. The process
then kills itself (`os._exit(1)`) at that point, and Docker (`restart: always`) starts it again:

- **`after_charge`**: the card was charged, but the process died before the checkpoint
  recorded it. On resume `charge_payment` runs again, sends the **same key**, and the payment
  service replays the stored result. Its records show **one charge, key used twice**.
- **`before_shipment`**: the charge was checkpointed. Resume starts at `create_shipment` and
  payment is never called again.

## API

### Order workflow (port 8000)

| Method & path | Purpose |
|---|---|
| `POST /orders` | Start an order. Body: `customer_id`, `sku`, `quantity`, `amount_cents`, optional `order_id` (makes the POST idempotent), `run_id`, `simulate_crash`. Add `?wait=true` to wait for the result. |
| `GET /orders/{id}` | Status, attempts per step, total backoff, full step history, link to the service records |
| `GET /orders?status=&run_id=` | List orders |
| `GET /dead-letters?status=open\|retried\|all` | Orders needing a person: failing step, reason, what compensation did |
| `POST /dead-letters/{id}/retry` | *Stretch:* restart a dead-lettered order after the cause is fixed (admin token) |
| `GET /stats` | Counts by final state, failures by kind, retries by error, per-run breakdown |
| `GET /invariants?run_id=` | Checks the rules against the payment/shipping ledger (the ground truth) |
| `POST /admin/resume` | Resume in-flight orders now (admin token) |
| `GET /health` | Health check (includes the database) |

### Mock services (port 8001)

| Method & path | Purpose |
|---|---|
| `POST /inventory/reserve`, `/payments/charge`, `/shipping/shipments` | Forward operations. Header `Idempotency-Key` required. |
| `POST /inventory/release`, `/payments/refund`, `/shipping/cancel` | Undo operations. Body names the original request's key. |
| `GET /admin/failure-profile`, `PUT /admin/failure-profile` | Read or change the failure profile at runtime (PUT needs the admin token) |
| `GET /admin/orders/{id}` | Every record for one order: charges, refunds, shipments, keys with hit counts, request log |
| `GET /admin/ledger` | Per-order totals used by the invariant checks |
| `POST /admin/reset` | Wipe the ledger (admin token) |
| `GET /health` | Health check |

The failure profile is set from environment variables (see `.env.example`) and can be
changed at runtime. A request that hits a "timeout" does one of three things, chosen at random:
**lost_response** (the effect happens, the reply is lost), **slow_commit** (the effect happens
after the caller gave up) or **dropped** (no effect).

## Run it

### With Docker (both parts)

```bash
cp .env.example .env          # set POSTGRES_PASSWORD and ADMIN_TOKEN
docker compose up --build
curl localhost:8000/health && curl localhost:8001/health
```

Swagger UI: <http://localhost:8000/docs> and <http://localhost:8001/docs>.

### Without Docker (local Postgres)

```bash
python3 -m venv .venv && .venv/bin/pip install -r requirements-dev.txt
createdb ftw_mock && createdb ftw_workflow
DATABASE_URL=postgresql://localhost/ftw_mock .venv/bin/uvicorn mock_services.app:app --port 8001
DATABASE_URL=postgresql://localhost/ftw_workflow MOCK_SERVICES_URL=http://localhost:8001 \
    .venv/bin/uvicorn workflow.app:app --port 8000
```

Run the workflow with **one worker**. Orders run as tasks inside the process, and that
process resumes them after a restart.

### Try it

```bash
# A normal order, waiting for the result
curl -X POST 'localhost:8000/orders?wait=true' -H 'content-type: application/json' \
     -d '{"customer_id":"cust_42","amount_cents":2500}'

# A permanently declined card: compensation, then the dead letters
curl -X POST 'localhost:8000/orders?wait=true' -H 'content-type: application/json' \
     -d '{"order_id":"demo-declined","customer_id":"cust_declined_1"}'
curl localhost:8000/dead-letters

# Crash after the charge, watch Docker restart it, then check for one charge
curl -X POST localhost:8000/orders -H 'content-type: application/json' \
     -d '{"order_id":"demo-crash","customer_id":"cust_7","simulate_crash":"after_charge"}'
curl localhost:8000/orders/demo-crash
curl localhost:8001/admin/orders/demo-crash
```

## Tests

The tests need Postgres. By default they use the local databases `ftw_test_mock` and
`ftw_test_workflow`. Set `TEST_MOCK_DATABASE_URL` and `TEST_WORKFLOW_DATABASE_URL` to use others.

```bash
createdb ftw_test_mock && createdb ftw_test_workflow
.venv/bin/pytest -v
```

| File | Covers |
|---|---|
| `tests/test_mock_services.py` | Same key gives the same result and one effect; key reuse with a different body is rejected; permanent rejections are stable; lost-response and slow-commit timeouts; undo of nothing is a no-op; injected 5xx/429 have no effect |
| `tests/test_workflow.py` | Happy path; idempotent `POST /orders`; retries with growing backoff and `Retry-After`; permanent errors not retried and compensated (payment, shipping, stock); exhausted retries undo the ambiguous step; retry from dead letter |
| `tests/test_crash_resume.py` | Crash `after_charge` and `before_shipment`, restart a fresh instance, resume, exactly one charge |
| `tests/test_chaos.py` | 200 orders with 20% timeouts, 10% 5xx, 5% 429 and rejected customers; all orders final; all rules pass |

## Chaos run

```bash
python scripts/chaos_run.py --workflow-url https://<workflow-domain> \
    --mock-url https://<mock-domain> --orders 200 --json-out chaos.json
```

The script reads the mock's failure profile, sends 200 orders (about 15% with a rejected
customer or SKU), waits until all are final, then prints `/stats` and the `/invariants`
result. It exits non-zero if any rule fails.

### Results: 200 orders on the deployed app

Live URLs:

- Order workflow: <https://workflow-production-27b0094b.up.railway.app> (`/stats`, `/invariants`, `/docs`)
- Mock services: <https://mock-production-ec724479.up.railway.app> (`/admin/failure-profile`, `/admin/ledger`)

Run `chaos-20261220-222918-23d2` against those URLs: 200 orders, all final in 52 s. Failure
profile: 20% timeouts, 10% server errors, 5% rate limits, plus permanently rejected customers
and SKUs. Client timeout 2.5 s, injected stall 4 s.

| Final state | Orders |
|---|---|
| completed | 180 |
| failed (compensated, in dead letters) | 20 |
| compensation_failed | 0 |

| Failed at step (kind) | Orders |
|---|---|
| charge_payment (permanent: card declined) | 13 |
| reserve_stock (permanent: out of stock) | 4 |
| create_shipment (permanent: undeliverable) | 3 |
| any step (retries exhausted) | 0 |

| Retries by error (this run) | Count |
|---|---|
| timeout | 203 |
| service_unavailable (5xx) | 98 |
| request_in_progress (409) | 95 |
| rate_limited (429) | 48 |

| Mock service requests (this run) | Count |
|---|---|
| ok (effect applied) | 579 |
| replayed (same key, stored result returned) | 141 |
| timeout: lost_response / slow_commit / dropped | 64 / 53 / 63 |
| server_error | 99 |
| in_progress | 95 |
| rate_limited | 50 |
| rejected (permanent) | 20 |

The 141 **replayed** requests are retries that would each have been a duplicate charge,
shipment or reservation without the idempotency key. In 117 of the injected timeouts the
effect really happened (lost response or slow commit), which is exactly the case where a
naive retry double-charges.

| Rule | Result |
|---|---|
| R1: never charged twice | PASS |
| R2: never charged without a shipment | PASS |
| R3: every order final, compensation undid exactly what happened | PASS |
| R4: permanent errors never retried | PASS |

`GET /stats` on the workflow shows the cumulative counts of every run made on the deployment.

### What the first deployed run taught us: timeouts must fit real latency

The first deployed run used the local defaults (1 s client timeout, 2 s stall). Under the load
of 200 concurrent orders a normal successful call took p50 310 ms, p90 850 ms and up to 1.1 s,
so many healthy calls were cut off by the client. The workflow counted 653 timeouts while the
mock had injected only 155, and 11 orders ran out of retries. **The rules still held**: in
those orders compensation found and reversed whatever had really happened. But the client was
creating its own failures. Raising the client timeout above the slowest normal response
(2.5 s), and the injected stall above that (4 s), removed the false timeouts. The rerun above
has 203 timeouts for 180 injected, and no exhausted retries.

## Deploy

### Railway (used for the public URLs)

Railway runs the same Dockerfile as two services from this repo, plus a Postgres database
with a persistent volume. `railway.json` sets the health check (`/health`) and
`restartPolicyType: ALWAYS`, so a crashed workflow is restarted and resumes its orders.

1. **New Project → Deploy PostgreSQL.** Railway attaches a volume to it automatically.
2. **New → GitHub Repo → this repo.** Rename the service to `mock`. Under **Variables**, add:
   ```
   APP_MODULE=mock_services.app:app
   PORT=8001
   DATABASE_URL=${{Postgres.DATABASE_URL}}
   ADMIN_TOKEN=<a long random string>
   FAILURE_TIMEOUT_STALL_SECONDS=4
   ```
   Then **Settings → Networking → Generate Domain** (port 8001).
3. **New → GitHub Repo → this repo** again. Rename the service to `workflow`. Variables:
   ```
   APP_MODULE=workflow.app:app
   PORT=8000
   DATABASE_URL=${{Postgres.DATABASE_URL}}
   MOCK_SERVICES_URL=http://${{mock.RAILWAY_PRIVATE_DOMAIN}}:8001
   MOCK_PUBLIC_URL=https://${{mock.RAILWAY_PUBLIC_DOMAIN}}
   ADMIN_TOKEN=<same string as above>
   HTTP_TIMEOUT_SECONDS=2.5
   ```
   Then **Settings → Networking → Generate Domain** (port 8000).
4. Check `https://<workflow-domain>/health` and `https://<mock-domain>/health`.

The failure profile defaults (20% timeouts, 10% 5xx, 5% 429, rejected customers and SKUs)
apply unless you override them with the variables in `.env.example`. Both services share
the one Postgres database. Their tables have different names, and the checkpointer's
tables live next to the workflow's. The workflow talks to the mock over Railway's private
network. `scripts/serve.py` listens on IPv4 and IPv6 at once, which that network needs.

### Any Linux VM with Docker Compose

```bash
# on the VM (ports 80 and 443 open)
git clone <this repo> && cd Failure-tolerant-workflow
cp .env.example .env
# set POSTGRES_PASSWORD, ADMIN_TOKEN, and two domains pointing at the VM, e.g. with sslip.io:
#   WORKFLOW_DOMAIN=orders.<vm-ip-with-dashes>.sslip.io
#   MOCK_DOMAIN=mock.<vm-ip-with-dashes>.sslip.io
#   MOCK_PUBLIC_URL=https://mock.<vm-ip-with-dashes>.sslip.io
docker compose -f docker-compose.yml -f docker-compose.prod.yml up -d --build
```

Caddy gets HTTPS certificates automatically, and Postgres data lives in the `pgdata` volume.
The compose override needs Docker Compose 2.24 or newer.

Admin endpoints need the header `X-Admin-Token: <ADMIN_TOKEN>` on either platform.

## Project layout

```
mock_services/   app.py (endpoints, fault injection, idempotency) · store.py (Postgres) · failures.py (profile)
workflow/        graph.py (LangGraph nodes) · services.py (retries, backoff, classification) · keys.py
                 app.py (API, runner, resume) · db.py (orders, history, dead letters) · invariants.py
scripts/         chaos_run.py · serve.py (container entrypoint, dual-stack)
tests/           pytest suite (needs Postgres)
docker/          Postgres init script, Caddyfile
```

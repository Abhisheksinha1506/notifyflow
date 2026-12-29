# Scalable Multi-Channel Notification System

Fault-tolerant notification platform: ingest → enrich → route → deliver across
Email, SMS, Push (FCM/APNs), and Live In-App WebSockets. Python 3.13 + FastAPI,
Apache Kafka (KRaft), Redis, MongoDB, Postgres — all orchestrated with Docker Compose.

![notifyflow Architecture](docs/architecture.svg)

<details>
<summary>Technical Architecture &amp; Audit Flowchart (Mermaid)</summary>

```mermaid
flowchart TB
    subgraph Entry["1. Entry & Interface (Python/Dockerfile)"]
        UI["requirements.txt, Dockerfile"]
    end
    subgraph Core["2. Audited Code Modules"]
        Logic["Orchestrator, __init__, ChannelWorker"]
    end
    subgraph Data["3. State, Assets & Integrations"]
        Store["FastAPI, PostgreSQL, Redis"]
        Audit["[AUDIT] No automated test suite detected"]
    end
    UI -->|"Invokes / Events"| Logic
    Logic -->|"Reads / Writes"| Store
    Logic -.->|"Audit Finding"| Audit
```

</details>

## Architecture

```
Upstream services ──► Ingestion (FastAPI) ──► notif.orchestrate ──► Orchestrator
                          │                      (route request)      │ decision engine
                     Redis idem                escalation_check  ┌────┴─────────────────┐
                     Mongo outbox              (via retry.1m)    │ RoutePlan            │
                                                                │ · mode (B/W/BEST)    │
                          ┌─────────────────────────────────────┤ · budget reserve     │
                          ▼                                     │ · session suppress   │
              Kafka channel topics ◄── ChannelEvents ───────────┤ · affinity/cohort    │
              (email/sms/push/inapp)                            │ · fatigue cap        │
                          │                                     └─────────────────────┘
              Channel workers ──► providers ──► webhooks ──► lifecycle ──► Mongo
                                     ▲                            │
                          budget refund (FAILED/SUPPRESSED)       ├─ acknowledged_at (READ)
                          affinity EMA (DELIVERED/READ/SENT)     └─ stops waterfall
```

## Constraint-driven routing (`services/orchestrator` + `notif/routing.py`)

Ingestion no longer fans out per channel — it publishes one `OrchestrateRequest`
to `notif.orchestrate` via the same outbox. The orchestrator decides:

- **Unit economics**: `COST_USD` = IN_APP $0.00001, PUSH $0.00005, EMAIL $0.0008,
  SMS $0.015. Daily budgets live in `channel_budgets` (Postgres) and are
  enforced via atomic Redis reservations `budget:remaining:{YYYY-MM-DD}:{channel}`
  (float USD, `INCRBYFLOAT` negative + rollback-on-negative). Budget is reserved
  per emitted waterfall step; `ChannelEvent` carries `budget_date` +
  `reserved_cost_usd`, persisted into `channel_statuses` at worker claim time.
  The lifecycle consumer refunds on terminal FAILED/SUPPRESSED exactly once —
  an atomic CAS on `channel_statuses.<ch>.budget_refunded` credits the exact
  reservation-date bucket, so duplicate lifecycle events and cross-midnight
  refunds can't double-credit or hit the wrong day.
- **Concurrency hardening**: route planning is guarded by a CAS on
  `routing_mode IS NULL`; each waterfall step is claimed by a CAS on
  `current_step` + `acknowledged_at IS NULL` *before* budget reservation or
  publish, and `emitted_channels.<ch>` makes publishes at-most-once per channel.
  Unchosen channels are marked SUPPRESSED (`not_selected`, `budget_exhausted`,
  `active_session`, `acknowledged`, `fatigue_cap`) so the doc always reaches a
  terminal state. A duplicate route delivery for an already-planned
  notification resumes a crashed emit phase (re-emits the claimed-but-unpublished
  step or re-arms an immediate escalation check) instead of being dropped.
- **Routing modes** (`mode_for` in `notif/routing.py`):
  - `BROADCAST` — `SECURITY_CRITICAL`, `TRANSACTIONAL_OTP`: all channels now,
    bypasses budgets/DND/session/fatigue.
  - `WATERFALL` — `TRANSACTIONAL` (default): ordered chain; each step emits one
    channel and parks an `escalation_check` (ChannelEvent with
    `msg_type="escalation_check"`, `target_topic="notif.orchestrate"`) on
    `notif.retry.1m`. The delay forwarder releases it after
    `WATERFALL_ESCALATION_S` (default 300s; compose sets 20s for demo); the orchestrator escalates only
    while `acknowledged_at` is null, else cancels the chain (remaining →
    SUPPRESSED/`acknowledged`). Over-budget steps are skipped → next channel.
  - `BEST_CHANNEL` — `PROMOTIONAL`/`DIGEST`/`MARKETING`/`NEWSLETTER`: single
    highest-utility channel; losers → SUPPRESSED/`not_selected`; per-user promo
    fatigue cap `fatigue:{user}:promo` = 3/24h → `fatigue_blocked`.
- **Active-session suppression**: `EXISTS ws:conn:{user_id}` → non-receipt,
  non-broadcast categories route exclusively to IN_APP (checked at plan time
  in the orchestrator and again per-dispatch in workers).
- **Affinity**: `user_channel_affinity` EMA (`score=(1-α)·score+α·reward`,
  α=0.2; rewards READ=1.0, DELIVERED=0.6, SENT=0.3, FAILED=0.0) updated by the
  lifecycle consumer; utility = `affinity / cost_usd`.
- **Cold start**: users with `<5` total interactions follow `user_cohorts` →
  `cohort_policies.channel_order` (`mobile_first`, `web_heavy`, `low_data`).

New Mongo doc fields: `routing_mode`, `planned_chain`, `current_step`,
`acknowledged_at`, `estimated_cost_usd`, `suppression_reasons`,
`chain_exhausted`/`chain_cancel_reason`, `fatigue_blocked`.

## Original pipeline (still applies)

- **Ingestion** (`services/ingestion`): auth token check, Redis idempotency
  (`idem:{key}`, 24h TTL), writes the notification doc with embedded
  `pending_events` (the outbox), returns 202. A background relay publishes
  outbox events to Kafka and clears them — no message is lost if the process
  dies between persist and publish.
- **Kafka topics**: `notif.{email|sms|push}.{urgent|normal}` (32/64 partitions,
  keyed by `user_id` for per-user ordering), `notif.inapp.events`,
  `notif.retry.{1m,5m,30m}`, `notif.deferred`→(via retry topics), `notif.dlq`,
  `notif.lifecycle.events`. Urgent and normal traffic use separate consumer
  groups so bulk campaigns can't starve OTPs.
- **Channel workers** (`services/worker`, `CHANNEL` env): atomic Mongo status
  transition (`QUEUED/FAILED/RETRY → PROCESSING`) is the idempotency gate —
  Kafka redeliveries can't double-send. Then: prefs/DND check → template render
  (Jinja2 sandbox, `{{var}}` syntax, Redis→Postgres read-through) → per-provider
  fixed-window rate limit → circuit-breaker failover (primary → secondary) →
  status update + lifecycle event. Retryable failures escalate 1m → 5m → 30m,
  then DLQ. Permanent failures DLQ immediately.
- **Delay forwarder** (`services/retry_forwarder`): drains retry topics and
  republishes to channel topics once `deliver_after` passes. Commits only the
  contiguous resolved offset prefix per partition — crash-safe.
- **DND/quiet hours**: NORMAL priority during DND is deferred (not retried —
  `attempt` is reset so deferrals never consume retry budget). `SECURITY_CRITICAL`
  and `TRANSACTIONAL_OTP` categories bypass opt-outs and DND.
- **In-App**: worker writes `inapp_inbox` (bell history), looks up
  `ws:conn:{user_id}` → gateway IDs, publishes to `ws:push:{gateway_id}` Redis
  pub/sub; gateways fan out to local sockets. Offline users fetch via REST.
- **Webhooks** (`services/webhook`): HMAC-SHA256 signature verification
  (`X-Webhook-Signature`/`X-Twilio-Signature`/`Svix-Signature`), vendor status
  normalization → `notif.lifecycle.events` → `services/lifecycle` applies
  status with monotonic precedence + append-only `delivery_events` audit.
- **Scheduler** (`services/scheduler`): polls `scheduled_jobs` (`FOR UPDATE
  SKIP LOCKED`), submits due jobs to ingestion, advances `cron_expr` schedules
  via croniter.

## Run

```bash
cp .env.example .env
docker compose up -d --build
docker compose ps    # all services healthy
```

Ports: ingestion `8000`, webhook `8001`, ws-gateway `8002`.

### Smoke test

```bash
curl -X POST localhost:8000/api/v1/notifications \
  -H "X-Service-Auth: dev-token" -H "Idempotency-Key: test-1" \
  -H "Content-Type: application/json" \
  -d '{"user_id":"u1","priority":"URGENT","category":"TRANSACTIONAL",
       "template_id":"payment_success_v2",
       "variables":{"user_name":"Aarav","amount":"₹2,499","txn_id":"TXN1"}}'

curl localhost:8000/api/v1/notifications/<notification_id>   # channel_statuses
curl "localhost:8002/inbox/u1"                              # in-app inbox
```

Seeded templates: `payment_success_v2`, `welcome` (see `infra/postgres/init.sql`).

### Routing-engine verification

```bash
# (a) Active-session suppression: connect a WS client first
#     (docker exec -it notif-ws-gateway python -c 'import asyncio,websockets;
#      asyncio.run(websockets.connect("ws://localhost:8002/ws/u2").__aenter__())' &)
curl -X POST localhost:8000/api/v1/notifications \
  -H "X-Service-Auth: dev-token" -H "Content-Type: application/json" \
  -d '{"user_id":"u2","priority":"NORMAL","category":"PROMOTIONAL",
       "template_id":"welcome","channels":["IN_APP","PUSH","EMAIL","SMS"],
       "variables":{"user_name":"Bo"}}'
# expect: IN_APP delivered; PUSH/EMAIL/SMS SUPPRESSED/active_session

# (b) Waterfall: TRANSACTIONAL escalates every WATERFALL_ESCALATION_S
#     (20s in compose) while unread; read it to cancel:
curl -X POST localhost:8000/api/v1/notifications/<id>/read?channel=IN_APP \
  -H "X-Service-Auth: dev-token"
# or over WS: {"type":"read","notification_id":"<id>"}
# expect remaining chain -> SUPPRESSED, chain_cancel_reason=acknowledged

# (c) Budget fallback: zero a channel budget, then send traffic that ranks it
#     first (BEST_CHANNEL) or early (WATERFALL):
docker exec notif-postgres psql -U notif -d notif \
  -c "update channel_budgets set daily_budget_usd=0 where channel='SMS'"
docker exec notif-redis redis-cli DEL "budget:remaining:$(date -u +%F):SMS"
# expect: SMS SUPPRESSED/budget_exhausted, next channel SENT
# refunds: terminal FAILED/SUPPRESSED lifecycle events credit the exact
# budget_date bucket exactly once (channel_statuses.<ch>.budget_refunded)
```

### WebSocket

`ws://localhost:8002/ws/{user_id}` — send `{"type":"ping"}` or
`{"type":"read","notification_id":"..."}`.

### Provider webhook

```bash
BODY='{"notification_id":"<id>","user_id":"u1","channel":"EMAIL","status":"delivered"}'
SIG=$(python3 -c "import hmac,hashlib,os;print(hmac.new(b'dev-secret',os.environ['B'].encode(),hashlib.sha256).hexdigest())" B="$BODY" 2>/dev/null || true)
# signature = HMAC-SHA256(webhook_secret, raw body), hex
curl -X POST localhost:8001/webhooks/v1/providers/resend \
  -H "X-Webhook-Signature: $SIG" -H "Content-Type: application/json" -d "$BODY"
```

## Configuration

Copy [`.env.example`](.env.example) to `.env` and adjust as needed (defaults work out of the box with `docker-compose.yml`):

| Variable | Default / Example | Description |
| :--- | :--- | :--- |
| `KAFKA_BOOTSTRAP` | `localhost:9092` | Kafka bootstrap servers |
| `REDIS_URL` | `redis://localhost:6379/0` | Redis connection URL |
| `MONGO_URI` | `mongodb://localhost:27017` | MongoDB connection URI |
| `MONGO_DB` | `notifications` | MongoDB database name |
| `POSTGRES_DSN` | `postgresql://notif:notif@localhost:5432/notif` | PostgreSQL connection DSN |
| `SERVICE_NAME` | `local` | Logical service identifier |
| `SERVICE_TOKEN` | `dev-token` | Shared `X-Service-Auth` token for internal/API auth |
| `WEBHOOK_SECRET` | `dev-secret` | HMAC-SHA256 secret for verifying provider webhooks |
| `PROVIDER_MODE` | `mock` | `mock` (simulated vendors) or `http` (real HTTP provider calls) |
| `PROVIDER_TIMEOUT_S` | `10` | Outbound provider HTTP timeout (seconds) |
| `PROVIDER_RATE_PER_MIN` | `600` | Per-provider outbound rate limit (requests/minute) |
| `FAILOVER_ENABLED` | `true` | Enable provider failover on delivery errors |
| `MOCK_FAIL_RATE` | `0.0` | Simulated failure rate (0.0–1.0) in `mock` mode |
| `RESEND_API_KEY` | *(empty)* | Resend API key (used when `PROVIDER_MODE=http`) |
| `RESEND_BASE_URL` | `https://api.resend.com` | Resend API base URL |
| `TWILIO_ACCOUNT_SID` | *(empty)* | Twilio Account SID (used when `PROVIDER_MODE=http`) |
| `TWILIO_AUTH_TOKEN` | *(empty)* | Twilio Auth Token (used when `PROVIDER_MODE=http`) |
| `TWILIO_BASE_URL` | `https://api.twilio.com` | Twilio API base URL |
| `FCM_SERVER_KEY` | *(empty)* | Firebase Cloud Messaging server key (`PROVIDER_MODE=http`) |
| `FCM_BASE_URL` | `https://fcm.googleapis.com` | FCM API base URL |
| `IDEMPOTENCY_TTL_S` | `86400` | Idempotency key TTL in Redis (seconds) |
| `PREFS_CACHE_TTL_S` | `3600` | User preferences cache TTL (seconds) |
| `TEMPLATE_CACHE_TTL_S` | `21600` | Template cache TTL (seconds) |
| `WS_CONN_TTL_S` | `300` | WebSocket connection registry TTL (seconds) |
| `MAX_RETRIES` | `3` | Maximum delivery retry attempts before DLQ |
| `INGESTION_URL` | `http://localhost:8000` | Ingestion service base URL |
| `GATEWAY_ID` | `gw-local` | WebSocket gateway instance identifier |
| `WATERFALL_ESCALATION_S` | `300` | Seconds between waterfall escalation steps |

### Docker Compose Services

`docker-compose.yml` orchestrates 4 infrastructure containers and 11 application services:

- **Infrastructure:** `kafka` (`9092`), `redis` (`6379`), `mongo` (`27017`), `postgres` (`5432`, initialized via `infra/postgres/init.sql`)
- **HTTP / WS APIs:** `ingestion` (`8000`), `webhook` (`8001`), `ws-gateway` (`8002`)
- **Workers & Daemons:** `orchestrator`, `worker-email`, `worker-sms`, `worker-push`, `worker-inapp`, `retry-forwarder`, `lifecycle`, `scheduler`

## Deliberate simplifications vs. the design doc

- **Providers are mocks by default**; `PROVIDER_MODE=http` posts a normalized
  payload to a generic `/v1/notifications` endpoint — vendor-specific request
  shaping (Resend/Twilio/FCM SDK payloads) plugs into `HttpProvider.send`.
- **Deferrals reuse `notif.retry.1m`** with `deliver_after` + `defer` flag —
  the delay forwarder treats them identically to retries, but `attempt` is
  never incremented, so DND/rate-limit deferrals can't hit the DLQ. Waterfall
  escalation checks ride the same mechanism with `target_topic` override.
- **In-memory delay buffer** in the forwarder (heap per partition) — durable
  enough for dev; production would back it with Redis sorted sets.
- **No real mTLS** — `X-Service-Auth` shared token stands in for service-mesh
  identity; terminate mTLS at the ingress/mesh layer.
- **PII masking/OTel tracing** are designed-for (trace_id field exists on
  events) but not yet instrumented.
- Mongo is a standalone (non-replicated) instance — the outbox avoids needing
  multi-document transactions.

## Project layout

```
notif/               shared library (kafka, mongo, redis, pg, prefs, templates,
                     ratelimit, circuit breaker, providers, delivery engine)
services/
  ingestion/         API + outbox relay + status/read endpoints
  orchestrator/      routing decision engine (budgets, modes, affinity, cohorts)
  worker/            channel workers (CHANNEL=EMAIL|SMS|PUSH)
  inapp_worker/      inbox persistence + WS push dispatch
  retry_forwarder/   delayed-delivery re-publisher (also routes escalation checks)
  webhook/           provider delivery callbacks
  lifecycle/         lifecycle -> Mongo statuses, affinity EMA, budget refunds
  ws_gateway/        WebSocket gateway + inbox REST
  scheduler/         scheduled/cron job runner
infra/postgres/      schema + seed templates
docker-compose.yml   kafka, redis, mongo, postgres + all app services
```

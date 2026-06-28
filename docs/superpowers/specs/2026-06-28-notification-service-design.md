# Notification Service — Design

**Date:** 2026-06-28
**Status:** Approved for planning

## 1. Summary

A production notification service. Internal services call a FastAPI endpoint to
send **email, SMS, and push** notifications. Requests are persisted, published
through an SNS topic that fans out to per-channel SQS queues, and processed by
per-channel workers that call provider adapters (SES, SNS/Twilio, FCM/APNs).
Failures retry with exponential backoff + jitter; exhausted or permanent
failures are recorded and routed to a dead-letter queue.

### Key decisions
- **Goal:** production service called by other internal services.
- **Infra:** AWS, committed to SQS.
- **Channels (v1):** Email (SES), SMS (Twilio), Push (FCM/APNs) — all three.
- **Queue topology:** single SNS topic fanning out to per-channel SQS queues.
- **Persistence:** Postgres with full status tracking.
- **Retries:** exponential backoff + jitter, transient vs. permanent classification.
- **API features:** idempotency keys, versioned templates, GET status endpoint, auth.
- **Production hardening:** transactional outbox, worker idempotency, observability,
  rate limiting.
- **Deployment:** plain EC2 (systemd services + Auto Scaling Groups).

## 2. Architecture

```
 Client services
   │  POST /v1/notifications   (Authorization: token, Idempotency-Key)
   ▼
┌──────────────────────────────────────────────┐
│ FastAPI (API layer)                           │
│  1. authenticate (service token)              │
│  2. validate payload                          │
│  3. idempotency-key lookup → replay if seen   │
│  4. render template (versioned)               │
│  5. ONE DB transaction:                       │
│        INSERT notification (status=queued)    │
│        INSERT outbox row                       │
└───────────────┬──────────────────────────────┘
                │ (no direct publish — avoids dual-write)
        ┌───────▼─────────┐
        │ Outbox relay     │  polls outbox, publishes to SNS,
        │ (background)     │  marks outbox row published
        └───────┬─────────┘
                ▼
          ┌───────────┐
          │ SNS topic │   message attribute: channel ∈ {email,sms,push}
          └─┬───┬───┬─┘   subscription filter policy per queue
   email────┘   │sms│push
   ┌────────────▼┐ ┌▼───┐ ┌▼──────────┐
   │ SQS email   │ │SQS │ │ SQS push  │   each has a redrive policy →
   │  + DLQ      │ │sms │ │  + DLQ    │   its own DLQ (maxReceiveCount)
   └──────┬──────┘ └─┬──┘ └────┬──────┘
   ┌──────▼──────┐ ┌─▼──┐ ┌────▼──────┐
   │Email worker │ │SMS │ │Push worker│   poll → idempotency guard →
   │             │ │wkr │ │           │   rate-limit → send → classify →
   └──────┬──────┘ └─┬──┘ └────┬──────┘   update DB → delete msg
          ▼          ▼         ▼
   ┌──────────────────────────────────┐
   │ Provider adapters (common iface)  │
   │   SES  │  SNS/Twilio  │  FCM/APNs │
   └──────────────────────────────────┘

 transient failure  → extend visibility timeout (backoff+jitter), leave on queue
 maxReceiveCount hit → SQS moves msg to DLQ → status=dead
 permanent failure   → status=failed, delete msg (no retry)
```

## 3. Components

**API layer (FastAPI)** — stateless. Auth, validation, idempotency, template
rendering, and the transactional write (notification row + outbox row in one DB
transaction). Never publishes to SNS directly.

**Outbox relay** — background process that polls unpublished `outbox` rows,
publishes each to SNS, marks them published. Makes "persist + enqueue" atomic and
solves the dual-write problem: the DB transaction is the single source of truth;
the SNS publish is derived from it and safely retryable.

**SNS topic + filter policies** — single publish point; fans out to the
per-channel queue(s) matching the `channel` message attribute. Adding a new
channel = new queue + subscription, no API change.

**Per-channel SQS queues, each with a DLQ** — redrive policy moves a message to
the DLQ after `maxReceiveCount` receives.

**Per-channel workers** — long-poll their queue, then for each message:
idempotency guard → rate-limit token → call adapter → classify result → update
DB → delete message (or extend visibility for retry).

**Provider adapters** — one interface, three implementations. Each returns a
normalized result: `Success | TransientFailure(reason) | PermanentFailure(reason)`.
Keeps retry logic provider-agnostic and makes adding channels trivial.

**Postgres** — `notifications`, `idempotency_keys`, `outbox` tables.

## 4. Data model

```
notifications
  id              uuid pk
  channel         enum(email,sms,push)
  recipient       text            -- email / phone / device token (consider encryption)
  template_id     text
  template_ver    int
  payload         jsonb           -- rendered + variables
  status          enum(queued,sending,sent,failed,dead)
  attempts        int default 0
  last_error      text null
  provider_msg_id text null
  created_at, updated_at timestamptz

idempotency_keys
  key             text pk         -- from Idempotency-Key header (scoped per caller)
  notification_id uuid fk
  response_snapshot jsonb         -- what to replay
  created_at      timestamptz
  -- TTL/expiry (e.g. 24h)

outbox
  id              uuid pk
  notification_id uuid fk
  sns_payload     jsonb
  published       bool default false
  created_at, published_at timestamptz
```

## 5. Request → delivery flow

1. `POST /v1/notifications` with auth token + `Idempotency-Key`.
2. Auth fails → `401`. Validation fails → `422`.
3. Idempotency lookup: key exists → return stored response (`200`), no new work.
4. Render template version; build message.
5. **One transaction:** insert `notifications` (`queued`) + insert `outbox` +
   insert `idempotency_keys`. Commit.
6. Respond `202 Accepted` with notification id.
7. Outbox relay publishes the message to SNS; marks outbox published.
8. SNS routes to the channel queue by `channel` attribute.
9. Worker receives message → **idempotency guard**:
   `UPDATE … SET status='sending' WHERE id=:id AND status IN ('queued','sending')`;
   0 rows ⇒ already terminal ⇒ delete message, skip.
10. Acquire rate-limit token (provider quota).
11. Call adapter.
    - **Success** → `status=sent`, store `provider_msg_id`, delete message.
    - **TransientFailure** → `attempts++`, extend visibility timeout
      (backoff+jitter), leave on queue.
    - **PermanentFailure** (bad address, 4xx) → `status=failed`, store error,
      delete message.
12. If transient retries exhaust `maxReceiveCount` → SQS moves it to the DLQ; a
    DLQ consumer (or the relay) marks `status=dead` and fires an alarm.

## 6. Retry & error handling

- **Classification** lives in each adapter; the worker only reacts to the
  normalized result.
- **Backoff schedule** (configurable per channel), e.g. 30s → 2m → 10m → 30m,
  each with jitter, applied via `ChangeMessageVisibility`.
- **maxReceiveCount** per queue (e.g. 5) before DLQ.
- **Permanent failures never retry** — they fail fast to `failed`.
- **DLQ** is monitored (see §8) and **replayable**: an admin endpoint/job can
  re-publish a `dead` notification through the outbox.

## 7. Rate limiting

- Per-channel/per-provider throughput ceiling so workers respect SES/Twilio
  quotas and avoid throttling-induced retry storms.
- Implemented as a worker-side concurrency limit + token-bucket (shared via Redis
  if multiple worker instances, local otherwise). Configurable per channel.

## 8. Observability

- **Structured JSON logs** with `notification_id`, `channel`, `attempt`,
  `status`, redacting PII (don't log full phone/email/body).
- **Metrics:** send rate, success/failure rate per channel & provider, retry
  count, end-to-end latency, queue depth, age-of-oldest-message, DLQ depth.
- **Alarms:** DLQ depth > 0, oldest-message age above threshold, failure-rate
  spike, outbox backlog growing (relay stuck).
- **Health checks:** API liveness/readiness; worker heartbeat.

## 9. Security & config

- Service-token auth on the API (per-caller keys); idempotency keys scoped per caller.
- Provider credentials in a secret manager (not env files in the repo).
- Recipient PII: encrypt at rest if compliance requires; minimize in logs.
- Least-privilege IAM: API can publish to SNS + write DB; workers can read their
  queue + write DB.

## 10. Deployment & scaling (plain EC2)

- **API:** runs as a `systemd` service (uvicorn/gunicorn) on EC2 instances behind
  a load balancer (ALB).
- **Workers:** each channel worker runs as its own `systemd` service; the outbox
  relay runs as its own `systemd` service. May be colocated or on separate
  instances.
- **Autoscaling:** EC2 Auto Scaling Groups with target-tracking on the SQS
  queue-depth CloudWatch metric (`ApproximateNumberOfMessagesVisible`); API ASG
  scales on CPU/request count.
- **Graceful shutdown:** `systemd` sends SIGTERM on deploy/stop; workers stop
  polling and finish in-flight messages (or let the visibility timeout redeliver
  — safe because of worker idempotency).
- **Config/secrets:** environment via systemd unit + secret manager (SSM
  Parameter Store / Secrets Manager).

## 11. Tech stack

- Python 3.12+, FastAPI, Pydantic v2
- SQLAlchemy + Alembic (Postgres)
- boto3 (SNS/SQS/SES), Twilio SDK, FCM/APNs libs
- Package manager: `uv` (`uv sync`, `uv run`, committed `uv.lock`)
- Workers: standalone Python processes (asyncio long-poll), not in the API process
- Local dev: docker-compose with Postgres + localstack (SNS/SQS/SES)
- No automated test suite (per user direction); each build step is verified by a
  smoke check (import / quick invocation)

## 12. Out of scope for v1

- User notification preferences / opt-out management
- Scheduled/delayed sends (beyond retry)
- Batch/bulk send API
- Multi-region / DR

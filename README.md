# Notification Service

Production notification service. Internal services POST a notification and it is
reliably delivered via **email (SES)**, **SMS (Twilio)**, or **push (FCM/APNs)**,
with retries and a dead-letter queue.

Design spec: [`docs/superpowers/specs/2026-06-28-notification-service-design.md`](docs/superpowers/specs/2026-06-28-notification-service-design.md)

## Architecture

```
FastAPI ──(1 txn: notification + outbox row)──▶ Postgres
   │
Outbox relay ──▶ SNS topic ──(filter by channel)──▶ per-channel SQS queue (+ DLQ)
                                                          │
                                                   channel worker
                                                   (idempotency guard, rate limit,
                                                    send, classify, retry w/ backoff)
                                                          │
                                          SES / Twilio / FCM provider adapters
```

- **Transactional outbox** — the API writes the notification row and an outbox row
  in one DB transaction; a relay publishes to SNS. No dual-write loss.
- **Worker idempotency** — SQS is at-least-once; a conditional `guard_sending`
  update ensures a redelivered message is never sent twice.
- **Retries** — transient failures extend the SQS visibility timeout with
  exponential backoff + jitter, up to `maxReceiveCount`, then land in the DLQ.
- **Permanent failures** (bad address / 4xx) fail fast, no retry.

## Stack

Python 3.12+, FastAPI, Pydantic v2, SQLAlchemy 2.0 + Alembic (Postgres), boto3
(SNS/SQS/SES), Twilio, structlog. Package manager: **uv**.

## Local development

```bash
# 1. Postgres + localstack (SNS/SQS/SES)
docker compose up -d

# 2. Install deps
uv sync

# 3. Apply migrations
uv run alembic upgrade head

# 4. Create the AWS topology (point AWS env at localstack first)
uv run python -m infra.provision_aws

# 5. Run the API
uv run uvicorn app.api.main:app --reload --port 8000

# 6. Run the relay and a worker (separate terminals)
uv run python -m app.relay
uv run python -m app.worker email
uv run python -m app.dlq email
```

Configure via environment (see `app/config.py` for all keys), e.g.
`SERVICE_API_TOKENS='["dev-token"]'`, `SNS_TOPIC_ARN`, `QUEUE_URLS`, `DLQ_URLS`,
`SES_FROM`, `TWILIO_*`, `DATABASE_URL`.

## Send a notification

```bash
curl -X POST localhost:8000/v1/notifications \
  -H "Authorization: Bearer dev-token" \
  -H "Idempotency-Key: $(uuidgen)" \
  -H "Content-Type: application/json" \
  -d '{"channel":"email","recipient":"user@example.com",
       "template_id":"welcome","template_ver":1,"data":{"name":"Sam"}}'
# -> 202 {"id":"<uuid>","status":"queued"}

curl localhost:8000/v1/notifications/<uuid> -H "Authorization: Bearer dev-token"
# -> {"id":"<uuid>","status":"sent"}
```

## Deployment (EC2)

systemd units in [`infra/systemd/`](infra/systemd/): `notification-api`,
`notification-relay`, templated `notification-worker@<channel>` and
`notification-dlq@<channel>`. See [`infra/README.md`](infra/README.md) for the
full runbook (env file, ASG target-tracking on SQS queue depth, DLQ alarm).

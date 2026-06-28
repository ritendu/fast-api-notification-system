# Deployment runbook (EC2)

Each process runs as a systemd service on EC2 instances. The API sits behind a
load balancer (ALB); workers/relay/DLQ consumers run on the same or separate
instances. Scale workers with Auto Scaling Groups.

## Per-instance setup

```bash
# code under /opt/notification
uv sync                      # creates /opt/notification/.venv
uv run alembic upgrade head  # once, against the production Postgres
```

## Environment

Put config in `/etc/notification/env` (referenced by every unit's
`EnvironmentFile`). Keys mirror `app/config.py` field names, upper-cased:

```
ENV=prod
DATABASE_URL=postgresql+psycopg://USER:PASS@HOST:5432/notifications
SERVICE_API_TOKENS=["svc-token-a","svc-token-b"]
AWS_REGION=us-east-1
SNS_TOPIC_ARN=arn:aws:sns:us-east-1:ACCOUNT:notifications
QUEUE_URLS={"email":"https://sqs...","sms":"...","push":"..."}
DLQ_URLS={"email":"https://sqs...","sms":"...","push":"..."}
SES_FROM=no-reply@yourdomain.com
TWILIO_ACCOUNT_SID=...
TWILIO_AUTH_TOKEN=...
TWILIO_FROM=+1...
FCM_CREDENTIALS_JSON=...
```

Prefer SSM Parameter Store / Secrets Manager for the secret values.

## Create AWS resources (once)

```bash
uv run python -m infra.provision_aws
```

Creates the SNS topic, the three channel queues + DLQs (redrive
`maxReceiveCount=5`), and the per-channel SNS→SQS subscriptions with filter
policies. Copy the printed `topic_arn` / `queue_urls` / `dlq_urls` into the env
file.

## Enable services

```bash
cp infra/systemd/*.service /etc/systemd/system/
systemctl daemon-reload
systemctl enable --now notification-api notification-relay \
  notification-worker@email notification-worker@sms notification-worker@push \
  notification-dlq@email notification-dlq@sms notification-dlq@push
```

## Scaling & alarms

- **Worker ASG:** target-tracking policy on the SQS metric
  `ApproximateNumberOfMessagesVisible` per channel queue — scale out when the
  backlog grows.
- **DLQ alarm:** CloudWatch alarm on each DLQ's
  `ApproximateNumberOfMessagesVisible > 0` → page on-call. A DLQ nobody watches
  is a slow way to lose messages.
- **Graceful shutdown:** systemd sends SIGTERM; workers finish the in-flight
  message (or the visibility timeout redelivers it — safe because of worker
  idempotency).

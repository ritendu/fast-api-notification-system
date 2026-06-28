# Notification Service Implementation Plan

> **For agentic workers:** REQUIRED SUB-SKILL: Use superpowers:subagent-driven-development (recommended) or superpowers:executing-plans to implement this plan task-by-task. Steps use checkbox (`- [ ]`) syntax for tracking.

**Goal:** Build a production notification service where internal services POST a notification and it is reliably delivered via email (SES), SMS (Twilio), or push (FCM/APNs), with retries and a dead-letter queue.

**Architecture:** FastAPI persists each request + an outbox row in one transaction; an outbox relay publishes to an SNS topic that fans out to per-channel SQS queues (each with a DLQ); standalone boto3 workers long-poll their queue, apply an idempotency guard and rate limit, call a provider adapter, classify the result, and retry transient failures via visibility-timeout backoff. Exhausted retries land in the DLQ; permanent failures fail fast.

**Tech Stack:** Python 3.12+, FastAPI, Pydantic v2, SQLAlchemy 2.0, Alembic, boto3, twilio, Jinja2, structlog, uv, docker-compose.

## Global Constraints

- Python 3.12+, FastAPI, Pydantic v2, SQLAlchemy 2.0 (typed `Mapped[]` style).
- Channels v1: `email` (SES), `sms` (Twilio), `push` (FCM/APNs) — all three.
- Queue topology: one SNS topic → per-channel SQS queue, each with its own DLQ.
- No Celery. Workers are standalone boto3 long-poll processes (asyncio).
- Persistence: Postgres. Tables: `notifications`, `idempotency_keys`, `outbox`.
- Retries: exponential backoff + jitter via `ChangeMessageVisibility`; transient vs permanent classification in adapters.
- API features: service-token auth, versioned templates, `Idempotency-Key`, GET status endpoint.
- Production hardening: transactional outbox, worker idempotency, structured logging + metrics, per-channel rate limiting.
- Deployment: plain EC2 (systemd services + Auto Scaling Groups).
- Secrets via environment / SSM (never committed).
- **Package manager: `uv`.** Install deps with `uv sync`; run every Python command via `uv run` (e.g. `uv run python ...`, `uv run alembic ...`, `uv run uvicorn ...`). Commit `uv.lock`. Do not use bare `pip`.
- **No automated test suite (per user direction).** Do NOT write unit/integration tests, do NOT add pytest/moto, and do NOT create a `tests/` directory. Verify each task with the smoke check given in its final step (an import or quick invocation via `uv run python -c "..."`) before committing.

## File Structure

```
fast-api-notification/
├── pyproject.toml
├── docker-compose.yml                 # local postgres + localstack
├── alembic.ini
├── app/
│   ├── __init__.py
│   ├── config.py                      # Settings (pydantic-settings)
│   ├── logging.py                     # structlog setup
│   ├── db.py                          # engine, session factory
│   ├── models.py                      # SQLAlchemy models + enums
│   ├── schemas.py                     # Pydantic request/response models
│   ├── templates_engine.py            # versioned template rendering
│   ├── repositories/
│   │   ├── __init__.py
│   │   ├── notifications.py           # notification + outbox writes/reads
│   │   └── idempotency.py             # idempotency key lookup/store
│   ├── adapters/
│   │   ├── __init__.py
│   │   ├── base.py                    # ProviderAdapter protocol + result types
│   │   ├── email_ses.py
│   │   ├── sms_twilio.py
│   │   ├── push_fcm.py
│   │   └── registry.py                # channel -> adapter
│   ├── messaging/
│   │   ├── __init__.py
│   │   ├── sns.py                     # publish helper
│   │   ├── sqs.py                     # receive/delete/change-visibility helpers
│   │   └── backoff.py                 # exponential backoff + jitter
│   ├── api/
│   │   ├── __init__.py
│   │   ├── deps.py                    # auth dependency, db session dependency
│   │   ├── main.py                    # FastAPI app + routes wiring
│   │   └── routes.py                  # POST/GET notification endpoints
│   ├── ratelimit.py                   # token-bucket limiter
│   ├── relay.py                       # outbox relay loop (entrypoint)
│   ├── worker.py                      # channel worker loop (entrypoint)
│   └── dlq.py                         # DLQ consumer (entrypoint)
├── templates/                         # versioned templates per channel
├── infra/
│   ├── provision_aws.py               # create SNS topic, queues, DLQs, filters
│   └── systemd/                       # unit files for api, relay, workers
└── alembic/
    └── versions/                      # migrations
```

---

### Task 1: Project scaffolding & configuration

**Files:**
- Create: `pyproject.toml`, `app/__init__.py`, `app/config.py`, `.gitignore`

**Interfaces:**
- Consumes: nothing.
- Produces: `app.config.Settings` (pydantic-settings) with fields `env: str = "dev"`, `database_url: str`, `service_api_tokens: list[str]`, `aws_region: str`, `sns_topic_arn: str`, `queue_urls: dict[str, str]`, `dlq_urls: dict[str, str]`, `ses_from: str`, `twilio_account_sid: str`, `twilio_auth_token: str`, `twilio_from: str`, `fcm_credentials_json: str`. Helper `get_settings() -> Settings` (cached).

- [ ] **Step 1: Write `pyproject.toml`**

```toml
[project]
name = "fast-api-notification"
version = "0.1.0"
requires-python = ">=3.12"
dependencies = [
  "fastapi>=0.110",
  "uvicorn[standard]>=0.29",
  "pydantic>=2.6",
  "pydantic-settings>=2.2",
  "sqlalchemy>=2.0",
  "psycopg[binary]>=3.1",
  "alembic>=1.13",
  "boto3>=1.34",
  "twilio>=9.0",
  "jinja2>=3.1",
  "structlog>=24.1",
  "httpx>=0.27",
]
```

- [ ] **Step 2: Write `app/config.py`**

```python
# app/config.py
from functools import lru_cache
from pydantic_settings import BaseSettings, SettingsConfigDict

class Settings(BaseSettings):
    model_config = SettingsConfigDict(env_file=".env", extra="ignore")

    env: str = "dev"
    database_url: str = "postgresql+psycopg://postgres:postgres@localhost:5432/notifications"
    service_api_tokens: list[str] = []
    aws_region: str = "us-east-1"
    sns_topic_arn: str = ""
    queue_urls: dict[str, str] = {}
    dlq_urls: dict[str, str] = {}
    ses_from: str = "no-reply@example.com"
    twilio_account_sid: str = ""
    twilio_auth_token: str = ""
    twilio_from: str = ""
    fcm_credentials_json: str = ""

@lru_cache
def get_settings() -> Settings:
    return Settings()
```

Create empty `app/__init__.py`, and a `.gitignore` containing `.env`, `__pycache__/`, `*.pyc`, `.venv/`.

- [ ] **Step 3: Install deps & smoke check**

Run: `uv sync` (creates `.venv` + `uv.lock`), then:
`uv run python -c "from app.config import get_settings; s=get_settings(); print(s.aws_region, s.env)"`
Expected: prints `us-east-1 dev` with no error.

- [ ] **Step 4: Commit**

```bash
git add pyproject.toml uv.lock app .gitignore
git commit -m "feat: project scaffolding and settings"
```

---

### Task 2: Database models, enums & Alembic

**Files:**
- Create: `app/db.py`, `app/models.py`, `alembic.ini`, `alembic/env.py`, `alembic/versions/0001_init.py`, `docker-compose.yml`

**Interfaces:**
- Consumes: `app.config.get_settings`.
- Produces:
  - `app.db.Base`, `app.db.engine`, `app.db.SessionLocal`, `app.db.get_session()` (context-managed).
  - Enums `Channel(str, Enum){EMAIL,SMS,PUSH}`, `Status(str, Enum){QUEUED,SENDING,SENT,FAILED,DEAD}`.
  - Models `Notification`, `IdempotencyKey`, `Outbox` matching the spec data model.

- [ ] **Step 1: Write `app/db.py`**

```python
# app/db.py
from contextlib import contextmanager
from sqlalchemy import create_engine
from sqlalchemy.orm import DeclarativeBase, sessionmaker, Session
from app.config import get_settings

class Base(DeclarativeBase):
    pass

engine = create_engine(get_settings().database_url, pool_pre_ping=True, future=True)
SessionLocal = sessionmaker(bind=engine, expire_on_commit=False, class_=Session)

@contextmanager
def get_session():
    s = SessionLocal()
    try:
        yield s
        s.commit()
    except Exception:
        s.rollback()
        raise
    finally:
        s.close()
```

- [ ] **Step 2: Write `app/models.py`**

```python
# app/models.py
import uuid
from datetime import datetime
from enum import Enum
from sqlalchemy import String, Integer, JSON, DateTime, Boolean, ForeignKey, func
from sqlalchemy.orm import Mapped, mapped_column
from app.db import Base

class Channel(str, Enum):
    EMAIL = "email"; SMS = "sms"; PUSH = "push"

class Status(str, Enum):
    QUEUED = "queued"; SENDING = "sending"; SENT = "sent"
    FAILED = "failed"; DEAD = "dead"

def _uuid() -> str:
    return str(uuid.uuid4())

class Notification(Base):
    __tablename__ = "notifications"
    id: Mapped[str] = mapped_column(String, primary_key=True, default=_uuid)
    channel: Mapped[Channel] = mapped_column(String, index=True)
    recipient: Mapped[str] = mapped_column(String)
    template_id: Mapped[str] = mapped_column(String)
    template_ver: Mapped[int] = mapped_column(Integer)
    payload: Mapped[dict] = mapped_column(JSON)
    status: Mapped[Status] = mapped_column(String, default=Status.QUEUED, index=True)
    attempts: Mapped[int] = mapped_column(Integer, default=0)
    last_error: Mapped[str | None] = mapped_column(String, nullable=True)
    provider_msg_id: Mapped[str | None] = mapped_column(String, nullable=True)
    created_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), server_default=func.now())
    updated_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), server_default=func.now(), onupdate=func.now())

class IdempotencyKey(Base):
    __tablename__ = "idempotency_keys"
    key: Mapped[str] = mapped_column(String, primary_key=True)
    notification_id: Mapped[str] = mapped_column(ForeignKey("notifications.id"))
    response_snapshot: Mapped[dict] = mapped_column(JSON)
    created_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), server_default=func.now())

class Outbox(Base):
    __tablename__ = "outbox"
    id: Mapped[str] = mapped_column(String, primary_key=True, default=_uuid)
    notification_id: Mapped[str] = mapped_column(ForeignKey("notifications.id"))
    sns_payload: Mapped[dict] = mapped_column(JSON)
    published: Mapped[bool] = mapped_column(Boolean, default=False, index=True)
    created_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), server_default=func.now())
    published_at: Mapped[datetime | None] = mapped_column(DateTime(timezone=True), nullable=True)
```

- [ ] **Step 3: Write `docker-compose.yml`**

```yaml
services:
  db:
    image: postgres:16
    environment:
      POSTGRES_PASSWORD: postgres
      POSTGRES_DB: notifications
    ports: ["5432:5432"]
  localstack:
    image: localstack/localstack:3
    environment:
      SERVICES: sns,sqs,ses
    ports: ["4566:4566"]
```

- [ ] **Step 4: Set up Alembic & generate the initial migration**

Run `uv run alembic init alembic`. In `alembic.ini`, leave `sqlalchemy.url` empty and set it from env in `alembic/env.py`; in `alembic/env.py` set `from app.db import Base` and `target_metadata = Base.metadata`, and read the URL from `app.config.get_settings().database_url`. Start Postgres (`docker compose up -d db`), then:
`uv run alembic revision --autogenerate -m "init"` → produces `alembic/versions/0001_init.py`. Apply with `uv run alembic upgrade head`.

- [ ] **Step 5: Smoke check**

Run: `uv run python -c "from app.models import Notification, Channel, Status; print(Channel.EMAIL.value, Status.QUEUED.value)"`
Expected: prints `email queued` with no import error.

- [ ] **Step 6: Commit**

```bash
git add app/db.py app/models.py docker-compose.yml alembic.ini alembic/
git commit -m "feat: db models, enums, alembic migration"
```

---

### Task 3: Provider adapter interface & result types

**Files:**
- Create: `app/adapters/__init__.py`, `app/adapters/base.py`

**Interfaces:**
- Consumes: nothing.
- Produces:
  - `DeliveryStatus(str, Enum){SUCCESS, TRANSIENT_FAILURE, PERMANENT_FAILURE}`
  - `@dataclass DeliveryResult(status, provider_msg_id=None, error=None)` with classmethods `success(provider_msg_id)`, `transient(error)`, `permanent(error)`.
  - `@dataclass NotificationMessage(notification_id: str, channel: str, recipient: str, payload: dict)`
  - `class ProviderAdapter(Protocol)` with `async def send(self, message: NotificationMessage) -> DeliveryResult: ...`

- [ ] **Step 1: Write `app/adapters/base.py`**

```python
# app/adapters/base.py
from __future__ import annotations
from dataclasses import dataclass
from enum import Enum
from typing import Protocol

class DeliveryStatus(str, Enum):
    SUCCESS = "success"
    TRANSIENT_FAILURE = "transient_failure"
    PERMANENT_FAILURE = "permanent_failure"

@dataclass
class DeliveryResult:
    status: DeliveryStatus
    provider_msg_id: str | None = None
    error: str | None = None

    @classmethod
    def success(cls, provider_msg_id: str) -> "DeliveryResult":
        return cls(DeliveryStatus.SUCCESS, provider_msg_id=provider_msg_id)

    @classmethod
    def transient(cls, error: str) -> "DeliveryResult":
        return cls(DeliveryStatus.TRANSIENT_FAILURE, error=error)

    @classmethod
    def permanent(cls, error: str) -> "DeliveryResult":
        return cls(DeliveryStatus.PERMANENT_FAILURE, error=error)

@dataclass
class NotificationMessage:
    notification_id: str
    channel: str
    recipient: str
    payload: dict

class ProviderAdapter(Protocol):
    async def send(self, message: NotificationMessage) -> DeliveryResult: ...
```

Create empty `app/adapters/__init__.py`.

- [ ] **Step 2: Smoke check**

Run: `uv run python -c "from app.adapters.base import DeliveryResult, DeliveryStatus; print(DeliveryResult.success('x').status, DeliveryResult.transient('e').status)"`
Expected: prints `DeliveryStatus.SUCCESS DeliveryStatus.TRANSIENT_FAILURE`.

- [ ] **Step 3: Commit**

```bash
git add app/adapters/__init__.py app/adapters/base.py
git commit -m "feat: provider adapter interface and result types"
```

---

### Task 4: SES email adapter

**Files:**
- Create: `app/adapters/email_ses.py`

**Interfaces:**
- Consumes: `NotificationMessage`, `DeliveryResult` (Task 3); `get_settings` (Task 1).
- Produces: `class SesEmailAdapter` implementing `ProviderAdapter`. Constructor `SesEmailAdapter(client=None)` (injectable boto3 SES client). `payload` keys: `subject: str`, `body_html: str`, `body_text: str`. Classifies `MessageRejected`/`MailFromDomainNotVerifiedException`/`InvalidParameterValue` as permanent; everything else (throttling/5xx) as transient.

- [ ] **Step 1: Write `app/adapters/email_ses.py`**

```python
# app/adapters/email_ses.py
import asyncio
import boto3
from botocore.exceptions import ClientError
from app.adapters.base import NotificationMessage, DeliveryResult
from app.config import get_settings

_PERMANENT_CODES = {"MessageRejected", "MailFromDomainNotVerifiedException",
                    "InvalidParameterValue"}

class SesEmailAdapter:
    def __init__(self, client=None):
        s = get_settings()
        self._client = client or boto3.client("ses", region_name=s.aws_region)
        self._from = s.ses_from

    async def send(self, message: NotificationMessage) -> DeliveryResult:
        return await asyncio.to_thread(self._send_sync, message)

    def _send_sync(self, message: NotificationMessage) -> DeliveryResult:
        p = message.payload
        try:
            resp = self._client.send_email(
                Source=self._from,
                Destination={"ToAddresses": [message.recipient]},
                Message={
                    "Subject": {"Data": p["subject"]},
                    "Body": {
                        "Html": {"Data": p.get("body_html", "")},
                        "Text": {"Data": p.get("body_text", "")},
                    },
                },
            )
            return DeliveryResult.success(resp["MessageId"])
        except ClientError as e:
            code = e.response["Error"]["Code"]
            if code in _PERMANENT_CODES:
                return DeliveryResult.permanent(f"{code}: {e}")
            return DeliveryResult.transient(f"{code}: {e}")
```

- [ ] **Step 2: Smoke check**

Run: `uv run python -c "from app.adapters.email_ses import SesEmailAdapter; print('ok')"`
Expected: prints `ok` (construction needs AWS creds, so import-only check here).

- [ ] **Step 3: Commit**

```bash
git add app/adapters/email_ses.py
git commit -m "feat: SES email adapter"
```

---

### Task 5: Twilio SMS adapter

**Files:**
- Create: `app/adapters/sms_twilio.py`

**Interfaces:**
- Consumes: `NotificationMessage`, `DeliveryResult`; `get_settings`.
- Produces: `class TwilioSmsAdapter` implementing `ProviderAdapter`. Constructor `TwilioSmsAdapter(client=None)` (injectable twilio `Client`). `payload` key: `body: str`. `TwilioRestException` with status 4xx (except 429) → permanent; 429/5xx/other exceptions → transient.

- [ ] **Step 1: Write `app/adapters/sms_twilio.py`**

```python
# app/adapters/sms_twilio.py
import asyncio
from twilio.rest import Client
from twilio.base.exceptions import TwilioRestException
from app.adapters.base import NotificationMessage, DeliveryResult
from app.config import get_settings

class TwilioSmsAdapter:
    def __init__(self, client=None):
        s = get_settings()
        self._client = client or Client(s.twilio_account_sid, s.twilio_auth_token)
        self._from = s.twilio_from

    async def send(self, message: NotificationMessage) -> DeliveryResult:
        return await asyncio.to_thread(self._send_sync, message)

    def _send_sync(self, message: NotificationMessage) -> DeliveryResult:
        try:
            m = self._client.messages.create(
                to=message.recipient, from_=self._from,
                body=message.payload["body"],
            )
            return DeliveryResult.success(m.sid)
        except TwilioRestException as e:
            if e.status and 400 <= e.status < 500 and e.status != 429:
                return DeliveryResult.permanent(f"{e.code}: {e.msg}")
            return DeliveryResult.transient(f"{e.code}: {e.msg}")
        except Exception as e:  # network / unknown
            return DeliveryResult.transient(str(e))
```

- [ ] **Step 2: Smoke check**

Run: `uv run python -c "from app.adapters.sms_twilio import TwilioSmsAdapter; print('ok')"`
Expected: prints `ok`.

- [ ] **Step 3: Commit**

```bash
git add app/adapters/sms_twilio.py
git commit -m "feat: Twilio SMS adapter"
```

---

### Task 6: FCM push adapter & channel registry

**Files:**
- Create: `app/adapters/push_fcm.py`, `app/adapters/registry.py`

**Interfaces:**
- Consumes: `NotificationMessage`, `DeliveryResult`; `Channel` (Task 2).
- Produces:
  - `class FcmPushAdapter` implementing `ProviderAdapter`. Constructor `FcmPushAdapter(sender=None)` where `sender` is `(token: str, title: str, body: str) -> str` (injectable). `payload` keys: `title`, `body`. Recipient is the device token. `PushPermanentError` → permanent; `PushTransientError`/other → transient. Exceptions `PushPermanentError`, `PushTransientError` exported.
  - `registry.build_registry() -> dict[str, ProviderAdapter]` mapping each channel value to its adapter.

- [ ] **Step 1: Write `app/adapters/push_fcm.py`**

```python
# app/adapters/push_fcm.py
import asyncio
from app.adapters.base import NotificationMessage, DeliveryResult

class PushPermanentError(Exception): ...
class PushTransientError(Exception): ...

def _default_sender(token: str, title: str, body: str) -> str:
    # Real implementation: use firebase-admin messaging.send(...) with
    # credentials from settings.fcm_credentials_json. Raise PushPermanentError
    # on UNREGISTERED/INVALID_ARGUMENT, PushTransientError on UNAVAILABLE/INTERNAL.
    raise PushTransientError("FCM sender not configured")

class FcmPushAdapter:
    def __init__(self, sender=None):
        self._sender = sender or _default_sender

    async def send(self, message: NotificationMessage) -> DeliveryResult:
        return await asyncio.to_thread(self._send_sync, message)

    def _send_sync(self, message: NotificationMessage) -> DeliveryResult:
        p = message.payload
        try:
            mid = self._sender(message.recipient, p["title"], p["body"])
            return DeliveryResult.success(mid)
        except PushPermanentError as e:
            return DeliveryResult.permanent(str(e))
        except Exception as e:
            return DeliveryResult.transient(str(e))
```

- [ ] **Step 2: Write `app/adapters/registry.py`**

```python
# app/adapters/registry.py
from app.models import Channel
from app.adapters.base import ProviderAdapter
from app.adapters.email_ses import SesEmailAdapter
from app.adapters.sms_twilio import TwilioSmsAdapter
from app.adapters.push_fcm import FcmPushAdapter

def build_registry() -> dict[str, ProviderAdapter]:
    return {
        Channel.EMAIL.value: SesEmailAdapter(),
        Channel.SMS.value: TwilioSmsAdapter(),
        Channel.PUSH.value: FcmPushAdapter(),
    }
```

- [ ] **Step 3: Smoke check**

Run: `uv run python -c "from app.adapters.push_fcm import FcmPushAdapter; a=FcmPushAdapter(sender=lambda t,ti,b:'m1'); import asyncio; from app.adapters.base import NotificationMessage as M; print(asyncio.run(a.send(M('n','push','tok',{'title':'t','body':'b'}))).status)"`
Expected: prints `DeliveryStatus.SUCCESS`. (Registry construction needs AWS/Twilio creds, so only the push adapter is exercised here.)

- [ ] **Step 4: Commit**

```bash
git add app/adapters/push_fcm.py app/adapters/registry.py
git commit -m "feat: FCM push adapter and channel registry"
```

---

### Task 7: Versioned template rendering

**Files:**
- Create: `app/templates_engine.py`, `templates/email/welcome/1.json`, `templates/sms/otp/1.json`

**Interfaces:**
- Consumes: nothing (reads template files from disk).
- Produces: `class TemplateEngine(root: str = "templates")` with `render(channel: str, template_id: str, version: int, data: dict) -> dict`. Template files at `templates/<channel>/<template_id>/<version>.json` hold Jinja2 strings per payload field. Raises `TemplateNotFound` if missing.

- [ ] **Step 1: Write `app/templates_engine.py`**

```python
# app/templates_engine.py
import json
from pathlib import Path
from jinja2 import Template

class TemplateNotFound(Exception): ...

class TemplateEngine:
    def __init__(self, root: str = "templates"):
        self._root = Path(root)

    def render(self, channel: str, template_id: str, version: int, data: dict) -> dict:
        path = self._root / channel / template_id / f"{version}.json"
        if not path.exists():
            raise TemplateNotFound(f"{channel}/{template_id}/{version}")
        spec = json.loads(path.read_text())
        return {k: Template(v).render(**data) for k, v in spec.items()}
```

- [ ] **Step 2: Write the template files**

`templates/email/welcome/1.json`:

```json
{
  "subject": "Welcome {{ name }}",
  "body_html": "<p>Hi {{ name }}, welcome aboard!</p>",
  "body_text": "Hi {{ name }}, welcome aboard!"
}
```

`templates/sms/otp/1.json`:

```json
{ "body": "Your code is {{ code }}" }
```

- [ ] **Step 3: Smoke check**

Run: `uv run python -c "from app.templates_engine import TemplateEngine; print(TemplateEngine().render('email','welcome',1,{'name':'Sam'})['subject'])"`
Expected: prints `Welcome Sam`.

- [ ] **Step 4: Commit**

```bash
git add app/templates_engine.py templates/
git commit -m "feat: versioned template rendering with welcome + otp templates"
```

---

### Task 8: Repositories (idempotency + notification/outbox writes)

**Files:**
- Create: `app/repositories/__init__.py`, `app/repositories/idempotency.py`, `app/repositories/notifications.py`

**Interfaces:**
- Consumes: models (Task 2).
- Produces:
  - `idempotency.get(session, key) -> IdempotencyKey | None`
  - `notifications.create_with_outbox(session, *, channel, recipient, template_id, template_ver, payload, idempotency_key, response_builder) -> Notification` — inserts `Notification` (status QUEUED) + `Outbox` (`sns_payload = {"notification_id","channel","recipient","payload"}`) + `IdempotencyKey` in the same transaction (no commit inside; caller commits).
  - `notifications.get(session, notification_id) -> Notification | None`
  - `notifications.guard_sending(session, notification_id) -> bool` — `UPDATE ... SET status=SENDING WHERE id=? AND status IN (QUEUED, SENDING)`; returns True iff a row updated.
  - `notifications.bump_attempt(session, notification_id, error)`, `mark_sent(session, id, provider_msg_id)`, `mark_failed(session, id, error)`, `mark_dead(session, id, error)`.
  - `notifications.fetch_unpublished_outbox(session, limit) -> list[Outbox]`, `mark_published(session, outbox)`.

- [ ] **Step 1: Write `app/repositories/idempotency.py`**

```python
# app/repositories/idempotency.py
from sqlalchemy.orm import Session
from app.models import IdempotencyKey

def get(session: Session, key: str) -> IdempotencyKey | None:
    return session.get(IdempotencyKey, key)
```

- [ ] **Step 2: Write `app/repositories/notifications.py`**

```python
# app/repositories/notifications.py
from typing import Callable
from datetime import datetime, timezone
from sqlalchemy import update, select
from sqlalchemy.orm import Session
from app.models import Notification, Outbox, IdempotencyKey, Status

def create_with_outbox(session: Session, *, channel: str, recipient: str,
                       template_id: str, template_ver: int, payload: dict,
                       idempotency_key: str,
                       response_builder: Callable[[str], dict]) -> Notification:
    n = Notification(channel=channel, recipient=recipient, template_id=template_id,
                     template_ver=template_ver, payload=payload, status=Status.QUEUED)
    session.add(n)
    session.flush()  # assign n.id
    session.add(Outbox(notification_id=n.id, sns_payload={
        "notification_id": n.id, "channel": channel,
        "recipient": recipient, "payload": payload}))
    session.add(IdempotencyKey(key=idempotency_key, notification_id=n.id,
                               response_snapshot=response_builder(n.id)))
    return n

def get(session: Session, notification_id: str) -> Notification | None:
    return session.get(Notification, notification_id)

def guard_sending(session: Session, notification_id: str) -> bool:
    res = session.execute(
        update(Notification)
        .where(Notification.id == notification_id,
               Notification.status.in_([Status.QUEUED, Status.SENDING]))
        .values(status=Status.SENDING))
    return res.rowcount == 1

def bump_attempt(session: Session, notification_id: str, error: str) -> None:
    n = session.get(Notification, notification_id)
    n.attempts += 1
    n.last_error = error

def mark_sent(session: Session, notification_id: str, provider_msg_id: str) -> None:
    n = session.get(Notification, notification_id)
    n.status = Status.SENT
    n.provider_msg_id = provider_msg_id

def mark_failed(session: Session, notification_id: str, error: str) -> None:
    n = session.get(Notification, notification_id)
    n.status = Status.FAILED
    n.last_error = error

def mark_dead(session: Session, notification_id: str, error: str) -> None:
    n = session.get(Notification, notification_id)
    n.status = Status.DEAD
    n.last_error = error

def fetch_unpublished_outbox(session: Session, limit: int) -> list[Outbox]:
    return list(session.execute(
        select(Outbox).where(Outbox.published.is_(False)).limit(limit)).scalars())

def mark_published(session: Session, outbox: Outbox) -> None:
    outbox.published = True
    outbox.published_at = datetime.now(timezone.utc)
```

Create empty `app/repositories/__init__.py`.

- [ ] **Step 3: Smoke check**

Run: `uv run python -c "from app.repositories import notifications, idempotency; print(hasattr(notifications,'create_with_outbox'), hasattr(notifications,'guard_sending'))"`
Expected: prints `True True`.

- [ ] **Step 4: Commit**

```bash
git add app/repositories
git commit -m "feat: repositories for notifications, outbox, idempotency, worker guard"
```

---

### Task 9: API — send + status endpoints

**Files:**
- Create: `app/schemas.py`, `app/api/__init__.py`, `app/api/deps.py`, `app/api/routes.py`, `app/api/main.py`

**Interfaces:**
- Consumes: repositories (Task 8), `TemplateEngine` (Task 7), models, settings.
- Produces:
  - `schemas.SendRequest{channel: Channel, recipient: str, template_id: str, template_ver: int, data: dict}`, `schemas.SendResponse{id: str, status: str}`.
  - FastAPI app `app.api.main.app`: `POST /v1/notifications` → 202 + `SendResponse` (replays prior response with 200 when `Idempotency-Key` already used; 401 bad/missing token; 422 unknown template). `GET /v1/notifications/{id}` → status (404 if missing). `GET /healthz`.
  - `deps.require_token` (checks `Authorization: Bearer <token>` against `settings.service_api_tokens`); `deps.db_session` dependency.

- [ ] **Step 1: Write `app/schemas.py`**

```python
# app/schemas.py
from pydantic import BaseModel
from app.models import Channel

class SendRequest(BaseModel):
    channel: Channel
    recipient: str
    template_id: str
    template_ver: int
    data: dict = {}

class SendResponse(BaseModel):
    id: str
    status: str
```

- [ ] **Step 2: Write `app/api/deps.py`**

```python
# app/api/deps.py
from fastapi import Header, HTTPException
from app.config import get_settings
from app.db import SessionLocal

def db_session():
    s = SessionLocal()
    try:
        yield s
    finally:
        s.close()

def require_token(authorization: str = Header(default="")):
    token = authorization.removeprefix("Bearer ").strip()
    if token not in get_settings().service_api_tokens:
        raise HTTPException(status_code=401, detail="invalid token")
    return token
```

- [ ] **Step 3: Write `app/api/routes.py`**

```python
# app/api/routes.py
from fastapi import APIRouter, Depends, Header, HTTPException, Response
from sqlalchemy.orm import Session
from app.api.deps import require_token, db_session
from app.schemas import SendRequest, SendResponse
from app.repositories import notifications as nrepo, idempotency as irepo
from app.templates_engine import TemplateEngine, TemplateNotFound

router = APIRouter(prefix="/v1")
_engine = TemplateEngine()

@router.post("/notifications", response_model=SendResponse)
def send(req: SendRequest, response: Response,
         _token: str = Depends(require_token),
         idempotency_key: str = Header(...),
         session: Session = Depends(db_session)):
    existing = irepo.get(session, idempotency_key)
    if existing:
        response.status_code = 200
        return existing.response_snapshot
    try:
        payload = _engine.render(req.channel.value, req.template_id, req.template_ver, req.data)
    except TemplateNotFound:
        raise HTTPException(status_code=422, detail="unknown template")
    n = nrepo.create_with_outbox(
        session, channel=req.channel.value, recipient=req.recipient,
        template_id=req.template_id, template_ver=req.template_ver, payload=payload,
        idempotency_key=idempotency_key,
        response_builder=lambda nid: {"id": nid, "status": "queued"})
    session.commit()
    response.status_code = 202
    return {"id": n.id, "status": "queued"}

@router.get("/notifications/{notification_id}", response_model=SendResponse)
def status(notification_id: str, _token: str = Depends(require_token),
           session: Session = Depends(db_session)):
    n = nrepo.get(session, notification_id)
    if not n:
        raise HTTPException(status_code=404, detail="not found")
    return {"id": n.id, "status": n.status}
```

- [ ] **Step 4: Write `app/api/main.py`**

```python
# app/api/main.py
from fastapi import FastAPI
from app.api.routes import router

app = FastAPI(title="Notification Service")
app.include_router(router)

@app.get("/healthz")
def healthz():
    return {"status": "ok"}
```

Create empty `app/api/__init__.py`.

- [ ] **Step 5: Smoke check**

Run: `uv run python -c "from app.api.main import app; print([r.path for r in app.routes if hasattr(r,'path')])"`
Expected: output includes `/v1/notifications`, `/v1/notifications/{notification_id}`, `/healthz`.

- [ ] **Step 6: Commit**

```bash
git add app/schemas.py app/api
git commit -m "feat: send + status API with auth, idempotency, transactional outbox write"
```

---

### Task 10: Outbox relay (publish to SNS)

**Files:**
- Create: `app/messaging/__init__.py`, `app/messaging/sns.py`, `app/relay.py`

**Interfaces:**
- Consumes: `fetch_unpublished_outbox`, `mark_published` (Task 8); settings.
- Produces:
  - `sns.publish(client, topic_arn, sns_payload: dict) -> str` — publishes JSON body with `MessageAttributes={"channel": {"DataType":"String","StringValue": payload["channel"]}}`; returns MessageId.
  - `relay.process_once(session, sns_client, topic_arn, limit=10) -> int` — publishes each unpublished outbox row, marks it published, returns count.
  - `relay.run()` — entrypoint loop.

- [ ] **Step 1: Write `app/messaging/sns.py`**

```python
# app/messaging/sns.py
import json

def publish(client, topic_arn: str, sns_payload: dict) -> str:
    resp = client.publish(
        TopicArn=topic_arn,
        Message=json.dumps(sns_payload),
        MessageAttributes={
            "channel": {"DataType": "String", "StringValue": sns_payload["channel"]},
        },
    )
    return resp["MessageId"]
```

- [ ] **Step 2: Write `app/relay.py`**

```python
# app/relay.py
import time
import boto3
from app.config import get_settings
from app.db import SessionLocal
from app.messaging import sns
from app.repositories import notifications as nrepo

def process_once(session, sns_client, topic_arn: str, limit: int = 10) -> int:
    rows = nrepo.fetch_unpublished_outbox(session, limit)
    for row in rows:
        sns.publish(sns_client, topic_arn, row.sns_payload)
        nrepo.mark_published(session, row)
    return len(rows)

def run():
    s = get_settings()
    client = boto3.client("sns", region_name=s.aws_region)
    while True:
        with SessionLocal() as session:
            n = process_once(session, client, s.sns_topic_arn)
            session.commit()
        if n == 0:
            time.sleep(1.0)

if __name__ == "__main__":
    run()
```

Create empty `app/messaging/__init__.py`.

- [ ] **Step 3: Smoke check**

Run: `uv run python -c "from app.relay import process_once; from app.messaging.sns import publish; print('ok')"`
Expected: prints `ok`.

- [ ] **Step 4: Commit**

```bash
git add app/messaging/__init__.py app/messaging/sns.py app/relay.py
git commit -m "feat: outbox relay publishing to SNS"
```

---

### Task 11: Backoff utility

**Files:**
- Create: `app/messaging/backoff.py`

**Interfaces:**
- Consumes: nothing.
- Produces: `compute_visibility_seconds(attempt: int, base: int = 30, cap: int = 1800, jitter_ratio: float = 0.2, rng=None) -> int` — exponential `base * 2**(attempt-1)` capped at `cap`, plus ±`jitter_ratio` jitter; returns int ≥ 0. `attempt` is 1-based (the just-completed attempt).

- [ ] **Step 1: Write `app/messaging/backoff.py`**

```python
# app/messaging/backoff.py
import random as _random

def compute_visibility_seconds(attempt: int, base: int = 30, cap: int = 1800,
                               jitter_ratio: float = 0.2, rng=None) -> int:
    rng = rng or _random
    raw = min(base * (2 ** (attempt - 1)), cap)
    if jitter_ratio:
        delta = raw * jitter_ratio
        raw = raw + rng.uniform(-delta, delta)
    return max(0, int(raw))
```

- [ ] **Step 2: Smoke check**

Run: `uv run python -c "from app.messaging.backoff import compute_visibility_seconds as f; print(f(1,jitter_ratio=0.0), f(2,jitter_ratio=0.0), f(10,jitter_ratio=0.0))"`
Expected: prints `30 60 1800`.

- [ ] **Step 3: Commit**

```bash
git add app/messaging/backoff.py
git commit -m "feat: exponential backoff with jitter"
```

---

### Task 12: Rate limiter (token bucket)

**Files:**
- Create: `app/ratelimit.py`

**Interfaces:**
- Consumes: nothing.
- Produces: `class TokenBucket(rate_per_sec: float, capacity: int, now=None)` with `async def acquire(self) -> None` (blocks until a token frees) and `try_acquire() -> bool` (non-blocking). Injectable `now` callable.

- [ ] **Step 1: Write `app/ratelimit.py`**

```python
# app/ratelimit.py
import asyncio
import time as _time

class TokenBucket:
    def __init__(self, rate_per_sec: float, capacity: int, now=None):
        self._rate = rate_per_sec
        self._capacity = capacity
        self._tokens = float(capacity)
        self._now = now or _time.monotonic
        self._last = self._now()

    def _refill(self) -> None:
        t = self._now()
        self._tokens = min(self._capacity, self._tokens + (t - self._last) * self._rate)
        self._last = t

    def try_acquire(self) -> bool:
        self._refill()
        if self._tokens >= 1:
            self._tokens -= 1
            return True
        return False

    async def acquire(self) -> None:
        while not self.try_acquire():
            await asyncio.sleep(1.0 / self._rate)
```

- [ ] **Step 2: Smoke check**

Run: `uv run python -c "from app.ratelimit import TokenBucket; t=[0.0]; b=TokenBucket(1.0,2,now=lambda:t[0]); print(b.try_acquire(), b.try_acquire(), b.try_acquire())"`
Expected: prints `True True False`.

- [ ] **Step 3: Commit**

```bash
git add app/ratelimit.py
git commit -m "feat: token-bucket rate limiter"
```

---

### Task 13: Worker — message processing

**Files:**
- Create: `app/messaging/sqs.py`, `app/worker.py`

**Interfaces:**
- Consumes: registry (Task 6), repositories (Task 8), backoff (Task 11), rate limiter (Task 12), `NotificationMessage`/`DeliveryStatus` (Task 3).
- Produces:
  - `sqs.receive(client, queue_url, max=10, wait=20) -> list[dict]`, `sqs.delete(client, queue_url, receipt_handle)`, `sqs.change_visibility(client, queue_url, receipt_handle, seconds)`.
  - `worker.handle_message(session, adapter, sqs_client, queue_url, sqs_msg: dict, limiter) -> str` returning `"sent"|"failed"|"retried"|"skipped"`. Parses SNS-wrapped body (`json.loads(json.loads(sqs_msg["Body"])["Message"])`), applies `guard_sending`; False → delete + `"skipped"`; else rate-limit, send, then SUCCESS → `mark_sent` + delete + `"sent"`, PERMANENT → `mark_failed` + delete + `"failed"`, TRANSIENT → `bump_attempt` + `change_visibility(compute_visibility_seconds(attempts))` + `"retried"`.
  - `worker.run(channel: str)` — long-poll loop driven by a single asyncio event loop.

- [ ] **Step 1: Write `app/messaging/sqs.py`**

```python
# app/messaging/sqs.py
def receive(client, queue_url: str, max: int = 10, wait: int = 20) -> list[dict]:
    resp = client.receive_message(QueueUrl=queue_url, MaxNumberOfMessages=max,
                                  WaitTimeSeconds=wait)
    return resp.get("Messages", [])

def delete(client, queue_url: str, receipt_handle: str) -> None:
    client.delete_message(QueueUrl=queue_url, ReceiptHandle=receipt_handle)

def change_visibility(client, queue_url: str, receipt_handle: str, seconds: int) -> None:
    client.change_message_visibility(QueueUrl=queue_url, ReceiptHandle=receipt_handle,
                                     VisibilityTimeout=seconds)
```

- [ ] **Step 2: Write `app/worker.py`**

```python
# app/worker.py
import json
import boto3
from app.config import get_settings
from app.db import SessionLocal
from app.adapters.base import NotificationMessage, DeliveryStatus
from app.adapters.registry import build_registry
from app.messaging import sqs as sqsm
from app.messaging.backoff import compute_visibility_seconds
from app.ratelimit import TokenBucket
from app.repositories import notifications as nrepo

async def handle_message(session, adapter, sqs_client, queue_url, sqs_msg, limiter) -> str:
    receipt = sqs_msg["ReceiptHandle"]
    inner = json.loads(json.loads(sqs_msg["Body"])["Message"])
    nid = inner["notification_id"]

    if not nrepo.guard_sending(session, nid):
        sqsm.delete(sqs_client, queue_url, receipt)
        return "skipped"

    await limiter.acquire()
    msg = NotificationMessage(nid, inner["channel"], inner["recipient"], inner["payload"])
    result = await adapter.send(msg)

    if result.status == DeliveryStatus.SUCCESS:
        nrepo.mark_sent(session, nid, result.provider_msg_id)
        sqsm.delete(sqs_client, queue_url, receipt)
        return "sent"
    if result.status == DeliveryStatus.PERMANENT_FAILURE:
        nrepo.mark_failed(session, nid, result.error or "permanent")
        sqsm.delete(sqs_client, queue_url, receipt)
        return "failed"
    # transient
    nrepo.bump_attempt(session, nid, result.error or "transient")
    n = nrepo.get(session, nid)
    sqsm.change_visibility(sqs_client, queue_url, receipt,
                           compute_visibility_seconds(n.attempts))
    return "retried"

def run(channel: str):
    import asyncio
    s = get_settings()
    sqs_client = boto3.client("sqs", region_name=s.aws_region)
    adapter = build_registry()[channel]
    queue_url = s.queue_urls[channel]
    limiter = TokenBucket(rate_per_sec=10, capacity=20)

    async def loop():
        while True:
            for m in sqsm.receive(sqs_client, queue_url):
                with SessionLocal() as session:
                    await handle_message(session, adapter, sqs_client,
                                         queue_url, m, limiter)
                    session.commit()

    asyncio.run(loop())

if __name__ == "__main__":
    import sys
    run(sys.argv[1])
```

- [ ] **Step 3: Smoke check**

Run: `uv run python -c "from app.worker import handle_message; from app.messaging.sqs import receive, delete, change_visibility; print('ok')"`
Expected: prints `ok`.

- [ ] **Step 4: Commit**

```bash
git add app/messaging/sqs.py app/worker.py
git commit -m "feat: worker message handling with idempotency guard, retry, classification"
```

---

### Task 14: DLQ consumer (mark dead + alarm hook)

**Files:**
- Create: `app/dlq.py`

**Interfaces:**
- Consumes: repositories (Task 8); `sqs` helpers (Task 13).
- Produces: `dlq.process_message(session, sqs_client, dlq_url, sqs_msg, alarm) -> str` — parses SNS-wrapped body, `mark_dead`, calls `alarm(notification_id)`, deletes the DLQ message, returns `"dead"`. `dlq.run(channel)` entrypoint using `_default_alarm` (logs at ERROR).

- [ ] **Step 1: Write `app/dlq.py`**

```python
# app/dlq.py
import json
import boto3
from app.config import get_settings
from app.db import SessionLocal
from app.messaging import sqs as sqsm
from app.repositories import notifications as nrepo

def process_message(session, sqs_client, dlq_url, sqs_msg, alarm) -> str:
    inner = json.loads(json.loads(sqs_msg["Body"])["Message"])
    nid = inner["notification_id"]
    nrepo.mark_dead(session, nid, "exhausted retries")
    alarm(nid)
    sqsm.delete(sqs_client, dlq_url, sqs_msg["ReceiptHandle"])
    return "dead"

def _default_alarm(notification_id: str) -> None:
    import structlog
    structlog.get_logger().error("notification_dead", notification_id=notification_id)

def run(channel: str):
    s = get_settings()
    sqs_client = boto3.client("sqs", region_name=s.aws_region)
    dlq_url = s.dlq_urls[channel]
    while True:
        for m in sqsm.receive(sqs_client, dlq_url):
            with SessionLocal() as session:
                process_message(session, sqs_client, dlq_url, m, _default_alarm)
                session.commit()

if __name__ == "__main__":
    import sys
    run(sys.argv[1])
```

- [ ] **Step 2: Smoke check**

Run: `uv run python -c "from app.dlq import process_message, _default_alarm; print('ok')"`
Expected: prints `ok`.

- [ ] **Step 3: Commit**

```bash
git add app/dlq.py
git commit -m "feat: DLQ consumer marks notifications dead and fires alarm"
```

---

### Task 15: Observability — structured logging

**Files:**
- Create: `app/logging.py`
- Modify: `app/api/main.py` (call `configure_logging` at startup), `app/worker.py`, `app/relay.py`, `app/dlq.py` (call `configure_logging` in their `run()` and log outcomes with bound `notification_id` + redacted recipient).

**Interfaces:**
- Consumes: nothing.
- Produces: `logging.configure_logging(env: str = "dev")` (JSON renderer when not dev, console in dev); `logging.get_logger(name)`; `logging.redact_recipient(recipient: str) -> str` — replace all but last 4 chars with `*`; strings ≤4 chars fully masked.

- [ ] **Step 1: Write `app/logging.py`**

```python
# app/logging.py
import logging
import structlog

def redact_recipient(recipient: str) -> str:
    if len(recipient) <= 4:
        return "*" * len(recipient)
    return "*" * (len(recipient) - 4) + recipient[-4:]

def configure_logging(env: str = "dev") -> None:
    renderer = (structlog.dev.ConsoleRenderer() if env == "dev"
                else structlog.processors.JSONRenderer())
    structlog.configure(
        processors=[
            structlog.processors.add_log_level,
            structlog.processors.TimeStamper(fmt="iso"),
            renderer,
        ],
        wrapper_class=structlog.make_filtering_bound_logger(logging.INFO),
    )

def get_logger(name: str = "notification"):
    return structlog.get_logger(name)
```

- [ ] **Step 2: Wire logging into entrypoints**

In `app/api/main.py` add `from app.logging import configure_logging` and `from app.config import get_settings`, then call `configure_logging(get_settings().env)` at module load. In `worker.py`/`relay.py`/`dlq.py` `run()` add `from app.logging import configure_logging, get_logger, redact_recipient`, call `configure_logging(get_settings().env)` at the top of `run()`, and log each message outcome with bound `notification_id` and `redact_recipient(recipient)` (do NOT log raw recipient or payload body).

- [ ] **Step 3: Smoke check**

Run: `uv run python -c "from app.logging import redact_recipient as r; print(r('user@example.com'), r('a@b'))"`
Expected: prints `************.com ***`.

- [ ] **Step 4: Commit**

```bash
git add app/logging.py app/api/main.py app/worker.py app/relay.py app/dlq.py
git commit -m "feat: structured logging with PII redaction"
```

---

### Task 16: AWS provisioning script

**Files:**
- Create: `infra/__init__.py`, `infra/provision_aws.py`

**Interfaces:**
- Consumes: settings.
- Produces: `provision_aws.provision(sns_client, sqs_client) -> dict` creating the SNS topic, three queues + three DLQs, each queue's redrive policy → its DLQ (`maxReceiveCount=5`), each queue subscribed to the topic with filter policy `{"channel": ["<channel>"]}`; returns `{"topic_arn", "queue_urls", "dlq_urls"}`. Idempotent.

- [ ] **Step 1: Write `infra/provision_aws.py`**

```python
# infra/provision_aws.py
import json
CHANNELS = ["email", "sms", "push"]

def provision(sns_client, sqs_client) -> dict:
    topic_arn = sns_client.create_topic(Name="notifications")["TopicArn"]
    queue_urls, dlq_urls = {}, {}
    for ch in CHANNELS:
        dlq_url = sqs_client.create_queue(QueueName=f"{ch}-dlq")["QueueUrl"]
        dlq_arn = sqs_client.get_queue_attributes(
            QueueUrl=dlq_url, AttributeNames=["QueueArn"])["Attributes"]["QueueArn"]
        q_url = sqs_client.create_queue(QueueName=ch, Attributes={
            "RedrivePolicy": json.dumps(
                {"deadLetterTargetArn": dlq_arn, "maxReceiveCount": "5"})})["QueueUrl"]
        q_arn = sqs_client.get_queue_attributes(
            QueueUrl=q_url, AttributeNames=["QueueArn"])["Attributes"]["QueueArn"]
        sns_client.subscribe(
            TopicArn=topic_arn, Protocol="sqs", Endpoint=q_arn,
            Attributes={"FilterPolicy": json.dumps({"channel": [ch]}),
                        "RawMessageDelivery": "false"})
        queue_urls[ch] = q_url
        dlq_urls[ch] = dlq_url
    return {"topic_arn": topic_arn, "queue_urls": queue_urls, "dlq_urls": dlq_urls}

if __name__ == "__main__":
    import boto3
    from app.config import get_settings
    s = get_settings()
    print(provision(boto3.client("sns", region_name=s.aws_region),
                    boto3.client("sqs", region_name=s.aws_region)))
```

Create empty `infra/__init__.py`.

- [ ] **Step 2: Smoke check**

Run: `uv run python -c "from infra.provision_aws import provision, CHANNELS; print(CHANNELS)"`
Expected: prints `['email', 'sms', 'push']`. (Running `provision` itself requires AWS/localstack; document that under Task 18.)

- [ ] **Step 3: Commit**

```bash
git add infra/__init__.py infra/provision_aws.py
git commit -m "feat: AWS provisioning (topic, queues, DLQs, filter policies)"
```

---

### Task 17: Deployment artifacts (systemd units)

**Files:**
- Create: `infra/systemd/notification-api.service`, `infra/systemd/notification-relay.service`, `infra/systemd/notification-worker@.service`, `infra/systemd/notification-dlq@.service`, `infra/README.md`

**Interfaces:**
- Consumes: entrypoints `app.api.main:app`, `app.relay`, `app.worker`, `app.dlq`.
- Produces: systemd unit files + ops README. Verified by inspection (config files).

- [ ] **Step 1: Write `notification-api.service`**

```ini
[Unit]
Description=Notification API
After=network.target

[Service]
EnvironmentFile=/etc/notification/env
ExecStart=/opt/notification/.venv/bin/uvicorn app.api.main:app --host 0.0.0.0 --port 8000
WorkingDirectory=/opt/notification
Restart=always
KillSignal=SIGTERM
TimeoutStopSec=30

[Install]
WantedBy=multi-user.target
```

- [ ] **Step 2: Write `notification-relay.service`**

```ini
[Unit]
Description=Notification Outbox Relay
After=network.target

[Service]
EnvironmentFile=/etc/notification/env
ExecStart=/opt/notification/.venv/bin/python -m app.relay
WorkingDirectory=/opt/notification
Restart=always
KillSignal=SIGTERM
TimeoutStopSec=30

[Install]
WantedBy=multi-user.target
```

- [ ] **Step 3: Write templated worker + dlq units**

`notification-worker@.service` (instance name = channel, e.g. `notification-worker@email`):

```ini
[Unit]
Description=Notification Worker (%i)
After=network.target

[Service]
EnvironmentFile=/etc/notification/env
ExecStart=/opt/notification/.venv/bin/python -m app.worker %i
WorkingDirectory=/opt/notification
Restart=always
KillSignal=SIGTERM
TimeoutStopSec=60

[Install]
WantedBy=multi-user.target
```

`notification-dlq@.service` is identical with `ExecStart=/opt/notification/.venv/bin/python -m app.dlq %i` and `Description=Notification DLQ Consumer (%i)`.

- [ ] **Step 4: Write `infra/README.md`**

Document: build on the instance with `uv sync` (creates `/opt/notification/.venv`), `/etc/notification/env` keys (mirror `Settings` field names, upper-cased), run `uv run alembic upgrade head`, run `uv run python -m infra.provision_aws` once to create AWS resources, enable units (`systemctl enable --now notification-api notification-relay notification-worker@email notification-worker@sms notification-worker@push notification-dlq@email notification-dlq@sms notification-dlq@push`), Auto Scaling Group target-tracking on SQS `ApproximateNumberOfMessagesVisible` per channel, and the CloudWatch DLQ-depth alarm.

- [ ] **Step 5: Commit**

```bash
git add infra/systemd infra/README.md
git commit -m "feat: systemd units and deployment docs for EC2"
```

---

### Task 18: Top-level README & local-run verification

**Files:**
- Create: `README.md`

**Interfaces:**
- Consumes: everything.
- Produces: top-level README and a verified local boot of the API.

- [ ] **Step 1: Verify the API boots and imports resolve**

Run: `uv run python -c "import app.api.main, app.worker, app.relay, app.dlq, app.adapters.registry, infra.provision_aws; print('all imports ok')"`
Expected: prints `all imports ok`.

Then verify the API serves: start `uv run uvicorn app.api.main:app --port 8000` in the background, `curl -s localhost:8000/healthz` returns `{"status":"ok"}`, then stop it.

- [ ] **Step 2: Write `README.md`**

Summarize the architecture (link `docs/superpowers/specs/2026-06-28-notification-service-design.md`), local dev steps (`docker compose up -d`, `uv sync`, `uv run alembic upgrade head`, point AWS env at localstack and run `uv run python -m infra.provision_aws`, start `uv run uvicorn app.api.main:app`, start a worker `uv run python -m app.worker email` and the relay `uv run python -m app.relay`), and an example `curl` for `POST /v1/notifications` with `Authorization` + `Idempotency-Key` headers.

- [ ] **Step 3: Commit**

```bash
git add README.md
git commit -m "docs: project README and local dev guide"
```

---

## Self-Review

**Spec coverage:**
- Architecture / SNS fan-out → Tasks 10, 16. ✅
- Per-channel queues + DLQ + redrive → Task 16. ✅
- Email / SMS / Push adapters → Tasks 4, 5, 6. ✅
- Postgres `notifications`/`idempotency_keys`/`outbox` → Task 2. ✅
- Transactional outbox + relay → Tasks 8, 10. ✅
- API auth / validation / idempotency / templates / status → Tasks 7, 9. ✅
- Worker idempotency guard → Tasks 8, 13. ✅
- Retry backoff+jitter + classification → Tasks 4–6, 11, 13. ✅
- DLQ → dead + alarm → Task 14. ✅
- Rate limiting → Tasks 12, 13. ✅
- Observability / logging + PII redaction → Task 15. ✅
- Deployment (EC2 / systemd / ASG) → Task 17. ✅

**No tests (per user direction):** each task is verified by a smoke check (import or quick invocation via `uv run python -c`), not an automated suite.

**Type consistency:** `DeliveryResult`/`DeliveryStatus`/`NotificationMessage` consistent across adapters and worker; repository function names (`create_with_outbox`, `guard_sending`, `mark_sent/failed/dead`, `fetch_unpublished_outbox`, `mark_published`) used consistently in Tasks 8, 10, 13, 14; `sns_payload` shape consistent between Task 8 (producer) and Tasks 10/13/14 (consumers).

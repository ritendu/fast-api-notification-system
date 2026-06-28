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

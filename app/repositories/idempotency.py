# app/repositories/idempotency.py
from sqlalchemy.orm import Session
from app.models import IdempotencyKey


def get(session: Session, key: str) -> IdempotencyKey | None:
    return session.get(IdempotencyKey, key)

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

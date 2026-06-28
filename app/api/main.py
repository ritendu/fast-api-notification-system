# app/api/main.py
from fastapi import FastAPI
from app.config import get_settings
from app.logging import configure_logging
from app.api.routes import router

configure_logging(get_settings().env)

app = FastAPI(title="Notification Service")
app.include_router(router)


@app.get("/healthz")
def healthz():
    return {"status": "ok"}

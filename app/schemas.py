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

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

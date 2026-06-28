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

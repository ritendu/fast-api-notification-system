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

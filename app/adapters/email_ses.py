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

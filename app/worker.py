# app/worker.py
import json
import boto3
from app.config import get_settings
from app.db import SessionLocal
from app.logging import configure_logging, get_logger, redact_recipient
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
    configure_logging(s.env)
    log = get_logger("worker")
    sqs_client = boto3.client("sqs", region_name=s.aws_region)
    adapter = build_registry()[channel]
    queue_url = s.queue_urls[channel]
    limiter = TokenBucket(rate_per_sec=10, capacity=20)
    log.info("worker_started", channel=channel, queue_url=queue_url)

    async def loop():
        while True:
            for m in sqsm.receive(sqs_client, queue_url):
                with SessionLocal() as session:
                    outcome = await handle_message(session, adapter, sqs_client,
                                                   queue_url, m, limiter)
                    session.commit()
                    inner = json.loads(json.loads(m["Body"])["Message"])
                    log.info("message_handled", channel=channel, outcome=outcome,
                             notification_id=inner["notification_id"],
                             recipient=redact_recipient(inner["recipient"]))

    asyncio.run(loop())


if __name__ == "__main__":
    import sys
    run(sys.argv[1])

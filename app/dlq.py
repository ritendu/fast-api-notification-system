# app/dlq.py
import json
import boto3
from app.config import get_settings
from app.db import SessionLocal
from app.logging import configure_logging, get_logger
from app.messaging import sqs as sqsm
from app.repositories import notifications as nrepo


def process_message(session, sqs_client, dlq_url, sqs_msg, alarm) -> str:
    inner = json.loads(json.loads(sqs_msg["Body"])["Message"])
    nid = inner["notification_id"]
    nrepo.mark_dead(session, nid, "exhausted retries")
    alarm(nid)
    sqsm.delete(sqs_client, dlq_url, sqs_msg["ReceiptHandle"])
    return "dead"


def _default_alarm(notification_id: str) -> None:
    get_logger("dlq").error("notification_dead", notification_id=notification_id)


def run(channel: str):
    s = get_settings()
    configure_logging(s.env)
    log = get_logger("dlq")
    sqs_client = boto3.client("sqs", region_name=s.aws_region)
    dlq_url = s.dlq_urls[channel]
    log.info("dlq_consumer_started", channel=channel, dlq_url=dlq_url)
    while True:
        for m in sqsm.receive(sqs_client, dlq_url):
            with SessionLocal() as session:
                process_message(session, sqs_client, dlq_url, m, _default_alarm)
                session.commit()


if __name__ == "__main__":
    import sys
    run(sys.argv[1])

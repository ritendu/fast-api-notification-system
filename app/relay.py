# app/relay.py
import time
import boto3
from app.config import get_settings
from app.db import SessionLocal
from app.logging import configure_logging, get_logger
from app.messaging import sns
from app.repositories import notifications as nrepo


def process_once(session, sns_client, topic_arn: str, limit: int = 10) -> int:
    rows = nrepo.fetch_unpublished_outbox(session, limit)
    for row in rows:
        sns.publish(sns_client, topic_arn, row.sns_payload)
        nrepo.mark_published(session, row)
    return len(rows)


def run():
    s = get_settings()
    configure_logging(s.env)
    log = get_logger("relay")
    client = boto3.client("sns", region_name=s.aws_region)
    log.info("relay_started", topic_arn=s.sns_topic_arn)
    while True:
        with SessionLocal() as session:
            n = process_once(session, client, s.sns_topic_arn)
            session.commit()
        if n:
            log.info("relay_published", count=n)
        else:
            time.sleep(1.0)


if __name__ == "__main__":
    run()

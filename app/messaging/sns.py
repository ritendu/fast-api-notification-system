# app/messaging/sns.py
import json


def publish(client, topic_arn: str, sns_payload: dict) -> str:
    resp = client.publish(
        TopicArn=topic_arn,
        Message=json.dumps(sns_payload),
        MessageAttributes={
            "channel": {"DataType": "String", "StringValue": sns_payload["channel"]},
        },
    )
    return resp["MessageId"]

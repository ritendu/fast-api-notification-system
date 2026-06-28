# infra/provision_aws.py
import json

CHANNELS = ["email", "sms", "push"]


def provision(sns_client, sqs_client) -> dict:
    topic_arn = sns_client.create_topic(Name="notifications")["TopicArn"]
    queue_urls, dlq_urls = {}, {}
    for ch in CHANNELS:
        dlq_url = sqs_client.create_queue(QueueName=f"{ch}-dlq")["QueueUrl"]
        dlq_arn = sqs_client.get_queue_attributes(
            QueueUrl=dlq_url, AttributeNames=["QueueArn"])["Attributes"]["QueueArn"]
        q_url = sqs_client.create_queue(QueueName=ch, Attributes={
            "RedrivePolicy": json.dumps(
                {"deadLetterTargetArn": dlq_arn, "maxReceiveCount": "5"})})["QueueUrl"]
        q_arn = sqs_client.get_queue_attributes(
            QueueUrl=q_url, AttributeNames=["QueueArn"])["Attributes"]["QueueArn"]
        sns_client.subscribe(
            TopicArn=topic_arn, Protocol="sqs", Endpoint=q_arn,
            Attributes={"FilterPolicy": json.dumps({"channel": [ch]}),
                        "RawMessageDelivery": "false"})
        queue_urls[ch] = q_url
        dlq_urls[ch] = dlq_url
    return {"topic_arn": topic_arn, "queue_urls": queue_urls, "dlq_urls": dlq_urls}


if __name__ == "__main__":
    import boto3
    from app.config import get_settings
    s = get_settings()
    print(provision(boto3.client("sns", region_name=s.aws_region),
                    boto3.client("sqs", region_name=s.aws_region)))

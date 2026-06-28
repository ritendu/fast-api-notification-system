# app/messaging/sqs.py
def receive(client, queue_url: str, max: int = 10, wait: int = 20) -> list[dict]:
    resp = client.receive_message(QueueUrl=queue_url, MaxNumberOfMessages=max,
                                  WaitTimeSeconds=wait)
    return resp.get("Messages", [])


def delete(client, queue_url: str, receipt_handle: str) -> None:
    client.delete_message(QueueUrl=queue_url, ReceiptHandle=receipt_handle)


def change_visibility(client, queue_url: str, receipt_handle: str, seconds: int) -> None:
    client.change_message_visibility(QueueUrl=queue_url, ReceiptHandle=receipt_handle,
                                     VisibilityTimeout=seconds)

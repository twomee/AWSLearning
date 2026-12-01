"""Stream forwarder 2: DynamoDB stream -> accounting FIFO queue, grouped per order."""

import json
from typing import Any, Protocol

import boto3
from stream_events import BatchResponse, process_stream_batch, require_env


class QueueClient(Protocol):
    def send_message(self, **kwargs: Any) -> dict[str, Any]: ...


def send_to_fifo(
    order_event: dict[str, Any], record: dict[str, Any], client: QueueClient, queue_url: str
) -> None:
    client.send_message(
        QueueUrl=queue_url,
        MessageBody=json.dumps(order_event),
        # Same group = strict order. One group per order, so a stuck order blocks only itself.
        MessageGroupId=order_event["orderId"],
        # The stream record id: if this forwarder retries a record it already sent,
        # SQS drops the copy (5-minute dedup window).
        MessageDeduplicationId=record["eventID"],
    )


_sqs_client = None


def _get_sqs_client() -> QueueClient:
    global _sqs_client
    if _sqs_client is None:
        _sqs_client = boto3.client("sqs")
    return _sqs_client


def lambda_handler(event: dict[str, Any], context: Any) -> BatchResponse:
    queue_url = require_env("ACCOUNTING_QUEUE_URL")
    client = _get_sqs_client()
    return process_stream_batch(
        event, lambda order_event, record: send_to_fifo(order_event, record, client, queue_url)
    )

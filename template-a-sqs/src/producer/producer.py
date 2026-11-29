"""Order producer: builds an order and sends it to the orders SQS queue.

Invoked manually (console Test tab or `sam remote invoke`). The test event controls
which failure mode the consumer should simulate:

    {"item": "book"}   -> happy path
    {"fail": true}     -> poison message (consumer raises)
    {"slow": true}     -> consumer sleeps longer than its timeout
"""

import json
import logging
import os
import uuid
from typing import Any, Protocol

import boto3

logger = logging.getLogger()
logger.setLevel(logging.INFO)


class QueueClient(Protocol):
    """The one SQS operation this module needs. Lets tests pass a fake instead of boto3."""

    def send_message(self, *, QueueUrl: str, MessageBody: str) -> dict[str, Any]: ...


class InvalidOrderError(ValueError):
    """The test event cannot be turned into an order."""


def build_order(event: dict[str, Any]) -> dict[str, Any]:
    """Validate the incoming event and turn it into an order message."""
    item = event.get("item", "book")
    if not isinstance(item, str) or not item.strip():
        raise InvalidOrderError("'item' must be a non-empty string")

    flags = {}
    for flag in ("fail", "slow"):
        value = event.get(flag, False)
        if not isinstance(value, bool):
            raise InvalidOrderError(f"'{flag}' must be true or false")
        flags[flag] = value

    return {"orderId": str(uuid.uuid4()), "item": item.strip(), **flags}


def send_order(order: dict[str, Any], client: QueueClient, queue_url: str) -> str:
    """Send the order to SQS and return the SQS message id."""
    response = client.send_message(QueueUrl=queue_url, MessageBody=json.dumps(order))
    return response["MessageId"]


def get_queue_url() -> str:
    """Read QUEUE_URL from the environment and fail loudly if it is missing."""
    queue_url = os.environ.get("QUEUE_URL")
    if not queue_url:
        raise RuntimeError("QUEUE_URL environment variable is not set")
    return queue_url


_sqs_client = None


def _get_sqs_client() -> QueueClient:
    # Created once per Lambda container and reused across invocations (cheaper, faster).
    global _sqs_client
    if _sqs_client is None:
        _sqs_client = boto3.client("sqs")
    return _sqs_client


def lambda_handler(event: dict[str, Any], context: Any) -> dict[str, Any]:
    order = build_order(event)
    message_id = send_order(order, _get_sqs_client(), get_queue_url())
    logger.info("Sent order %s as SQS message %s", order["orderId"], message_id)
    return order

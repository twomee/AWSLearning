"""Shared runtime for the three SQS consumers (analytics, accounting, notifications).

All three functions deploy this folder (CodeUri: src/consumers/) and differ only in their
handler module. The batch loop lives here once: partial batch responses (ADR 0002) work
the same way for every subscriber.
"""

import json
import logging
import os
import uuid
from collections.abc import Callable
from typing import Any

logger = logging.getLogger()
logger.setLevel(logging.INFO)

BatchResponse = dict[str, list[dict[str, str]]]


class PoisonMessageError(Exception):
    """The message can never be processed successfully, no matter how often it is retried."""


def parse_order(body: str) -> dict[str, Any]:
    """Parse a raw SNS -> SQS message body into an order.

    The subscriptions use RawMessageDelivery, so the body is exactly the JSON the Order
    Lambda published (no SNS envelope). orderId must be a UUID: it becomes part of an S3
    key and a DynamoDB key, so never trust it blindly.
    """
    try:
        order = json.loads(body)
    except json.JSONDecodeError as err:
        raise PoisonMessageError("body is not valid JSON") from err
    if not isinstance(order, dict):
        raise PoisonMessageError("body is not a JSON object")

    order_id = order.get("orderId")
    try:
        uuid.UUID(str(order_id))
    except ValueError as err:
        raise PoisonMessageError(f"orderId {order_id!r} is not a UUID") from err
    return order


def process_batch(
    event: dict[str, Any], handle: Callable[[dict[str, Any]], object]
) -> BatchResponse:
    """Run `handle` on every order in the batch; report only the failed message ids."""
    failures = []
    for record in event["Records"]:
        message_id = record["messageId"]
        receive_count = record.get("attributes", {}).get("ApproximateReceiveCount", "?")
        try:
            order = parse_order(record["body"])
            logger.info(
                "Processing order %s (receive #%s, message %s)",
                order["orderId"],
                receive_count,
                message_id,
            )
            handle(order)
            logger.info("Done: %s", order["orderId"])
        except Exception:
            # Per message, so one bad record never fails the other 9. Not swallowed:
            # logged with stack trace and reported back as failed, so SQS retries it
            # and it eventually lands in this subscriber's DLQ.
            logger.exception("Failed message %s (receive #%s)", message_id, receive_count)
            failures.append({"itemIdentifier": message_id})

    return {"batchItemFailures": failures}


def require_env(name: str) -> str:
    """Read a required environment variable and fail loudly if it is missing."""
    value = os.environ.get(name)
    if not value:
        raise RuntimeError(f"{name} environment variable is not set")
    return value

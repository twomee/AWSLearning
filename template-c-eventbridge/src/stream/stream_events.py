"""Shared logic for the two stream forwarders.

Turns a raw DynamoDB stream record into a clean domain event, so no consumer depends on how
the orders table stores data. Runs a batch in order and stops at the first failure: for a
stream, Lambda then retries from that record, which keeps per-order ordering intact.
"""

import logging
import os
from collections.abc import Callable
from typing import Any

from boto3.dynamodb.types import TypeDeserializer

logger = logging.getLogger()
logger.setLevel(logging.INFO)

_deserializer = TypeDeserializer()

BatchResponse = dict[str, list[dict[str, str]]]


def to_order_event(record: dict[str, Any]) -> dict[str, Any]:
    """{"dynamodb": {"NewImage": {"status": {"S": "placed"}, ...}}} -> {"status": "placed", ...}."""
    image = record["dynamodb"]["NewImage"]
    order = {key: _deserializer.deserialize(value) for key, value in image.items()}
    return {
        "orderId": order["orderId"],
        "status": order["status"],
        "item": order.get("item", ""),
        "version": int(order.get("version", 1)),  # Decimal -> int
        "fail": bool(order.get("fail", False)),
    }


def process_stream_batch(
    event: dict[str, Any], forward: Callable[[dict[str, Any], dict[str, Any]], None]
) -> BatchResponse:
    """Forward records in order. On the first failure, report it and stop."""
    for record in event["Records"]:
        sequence_number = record["dynamodb"]["SequenceNumber"]
        try:
            order_event = to_order_event(record)
            forward(order_event, record)
            logger.info(
                "Forwarded order %s v%s (%s)",
                order_event["orderId"],
                order_event["version"],
                order_event["status"],
            )
        except Exception:
            # Not swallowed: Lambda retries from this record. Records after it are NOT
            # processed now, otherwise a later status could overtake an earlier one.
            logger.exception("Failed to forward stream record %s", sequence_number)
            return {"batchItemFailures": [{"itemIdentifier": sequence_number}]}
    return {"batchItemFailures": []}


def require_env(name: str) -> str:
    value = os.environ.get(name)
    if not value:
        raise RuntimeError(f"{name} environment variable is not set")
    return value

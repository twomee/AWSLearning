"""Order Lambda: saves an order to DynamoDB, then publishes it to the SNS orders topic.

Invoked manually (`sam remote invoke`). The test event controls the order:

    {"item": "book", "status": "placed"}     -> analytics + accounting (notifications filtered)
    {"item": "book", "status": "delivered"}  -> all three subscribers
    {"fail": true}                           -> accounting treats it as poison

KNOWN RISK - the dual-write problem (fixed in Template C):
    save_order() and publish_order() are two separate writes with no shared transaction.
    If the save succeeds and the publish fails, the order exists in DynamoDB but no subscriber
    ever hears about it - and no queue or DLQ shows anything. We save first on purpose:
    a "missing" event is less damaging than an event about an order that was never saved.
"""

import json
import logging
import os
import uuid
from datetime import UTC, datetime
from typing import Any, Protocol

import boto3

logger = logging.getLogger()
logger.setLevel(logging.INFO)

VALID_STATUSES = ("placed", "shipped", "delivered")


class OrdersTable(Protocol):
    """The one DynamoDB operation this module needs. Tests pass a fake."""

    def put_item(self, *, Item: dict[str, Any], ConditionExpression: str) -> Any: ...


class Publisher(Protocol):
    """The one SNS operation this module needs. Tests pass a fake."""

    def publish(self, *, TopicArn: str, Message: str) -> dict[str, Any]: ...


class InvalidOrderError(ValueError):
    """The test event cannot be turned into an order."""


def build_order(event: dict[str, Any]) -> dict[str, Any]:
    """Validate the incoming event and turn it into an order."""
    item = event.get("item", "book")
    if not isinstance(item, str) or not item.strip():
        raise InvalidOrderError("'item' must be a non-empty string")

    status = event.get("status", "placed")
    if status not in VALID_STATUSES:
        raise InvalidOrderError(f"'status' must be one of {', '.join(VALID_STATUSES)}")

    fail = event.get("fail", False)
    if not isinstance(fail, bool):
        raise InvalidOrderError("'fail' must be true or false")

    return {
        "orderId": str(uuid.uuid4()),
        "item": item.strip(),
        "status": status,
        "fail": fail,
        "createdAt": datetime.now(UTC).isoformat(),
    }


def save_order(order: dict[str, Any], table: OrdersTable) -> None:
    """Write 1 of 2: store the order. Never overwrite an existing order with the same id."""
    table.put_item(Item=order, ConditionExpression="attribute_not_exists(orderId)")


def publish_order(order: dict[str, Any], publisher: Publisher, topic_arn: str) -> str:
    """Write 2 of 2: tell every subscriber. Returns the SNS message id."""
    response = publisher.publish(TopicArn=topic_arn, Message=json.dumps(order))
    return response["MessageId"]


def require_env(name: str) -> str:
    """Read a required environment variable and fail loudly if it is missing."""
    value = os.environ.get(name)
    if not value:
        raise RuntimeError(f"{name} environment variable is not set")
    return value


_table = None
_sns_client = None


def _get_table() -> OrdersTable:
    # Created once per Lambda container and reused across invocations.
    global _table
    if _table is None:
        _table = boto3.resource("dynamodb").Table(require_env("TABLE_NAME"))
    return _table


def _get_sns_client() -> Publisher:
    global _sns_client
    if _sns_client is None:
        _sns_client = boto3.client("sns")
    return _sns_client


def lambda_handler(event: dict[str, Any], context: Any) -> dict[str, Any]:
    order = build_order(event)
    topic_arn = require_env("TOPIC_ARN")  # check config BEFORE the first write

    save_order(order, _get_table())
    logger.info("Saved order %s (status %s)", order["orderId"], order["status"])

    try:
        message_id = publish_order(order, _get_sns_client(), topic_arn)
    except Exception:
        # Not swallowed: logged and re-raised so the invocation fails. But the order is
        # already saved - this log line is the ONLY trace of the dual-write gap.
        logger.exception("Order %s saved but NOT published (dual-write gap)", order["orderId"])
        raise

    logger.info("Published order %s as SNS message %s", order["orderId"], message_id)
    return order

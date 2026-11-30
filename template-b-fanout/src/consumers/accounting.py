"""Accounting subscriber: creates exactly one invoice per order.

SQS is at-least-once, so the same order can arrive twice. Charging twice is the worst bug
this service can have, so the write is conditional: DynamoDB rejects a second invoice for
the same orderId, and we treat that rejection as "already done" (success), not as an error.
"""

import logging
from datetime import UTC, datetime
from typing import Any, Protocol

import boto3
from botocore.exceptions import ClientError
from sqs_batch import BatchResponse, PoisonMessageError, process_batch, require_env

logger = logging.getLogger()


class InvoicesTable(Protocol):
    """The one DynamoDB operation this module needs. Tests pass a fake."""

    def put_item(self, *, Item: dict[str, Any], ConditionExpression: str) -> Any: ...


def create_invoice(order: dict[str, Any], table: InvoicesTable) -> bool:
    """Create the invoice. Returns False if it already existed (a duplicate delivery)."""
    if order.get("fail"):
        raise PoisonMessageError(f"order {order['orderId']} is marked to fail")

    invoice = {
        "orderId": order["orderId"],
        "item": order.get("item", "unknown"),
        "invoicedAt": datetime.now(UTC).isoformat(),
    }
    try:
        table.put_item(Item=invoice, ConditionExpression="attribute_not_exists(orderId)")
    except ClientError as err:
        if err.response["Error"]["Code"] != "ConditionalCheckFailedException":
            raise  # throttling, permissions, ...: a real failure, let SQS retry it
        logger.info("Order %s already invoiced, skipping duplicate", order["orderId"])
        return False
    return True


_table = None


def _get_table() -> InvoicesTable:
    global _table
    if _table is None:
        _table = boto3.resource("dynamodb").Table(require_env("TABLE_NAME"))
    return _table


def lambda_handler(event: dict[str, Any], context: Any) -> BatchResponse:
    table = _get_table()
    return process_batch(event, lambda order: create_invoice(order, table))

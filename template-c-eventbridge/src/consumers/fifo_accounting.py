"""Accounting: one invoice per order; a cancellation voids it. Order matters here.

- placed    -> create the invoice (conditional, so a duplicate never bills twice)
- cancelled -> void the invoice. If it does not exist yet, "cancelled" arrived before
               "placed": an ordering bug. We raise so it is retried, never silently ignored.
- other     -> nothing to do for accounting

The FIFO queue (grouped by orderId) is what makes the out-of-order case impossible.
"""

import logging
from datetime import UTC, datetime
from typing import Any, Protocol

import boto3
from botocore.exceptions import ClientError
from consumer_runtime import (
    BatchResponse,
    PoisonMessageError,
    parse_direct_message,
    process_fifo_batch,
    require_env,
)

logger = logging.getLogger()


class OutOfOrderError(RuntimeError):
    """A cancellation arrived for an order that was never invoiced."""


class InvoicesTable(Protocol):
    def put_item(self, **kwargs: Any) -> Any: ...

    def update_item(self, **kwargs: Any) -> Any: ...


def _is_condition_failure(err: ClientError) -> bool:
    return err.response["Error"]["Code"] == "ConditionalCheckFailedException"


def create_invoice(order: dict[str, Any], table: InvoicesTable) -> bool:
    try:
        table.put_item(
            Item={
                "orderId": order["orderId"],
                "item": order.get("item", ""),
                "invoiceStatus": "open",
                "invoicedAt": datetime.now(UTC).isoformat(),
            },
            ConditionExpression="attribute_not_exists(orderId)",
        )
    except ClientError as err:
        if not _is_condition_failure(err):
            raise
        logger.info("Order %s already invoiced, skipping duplicate", order["orderId"])
        return False
    return True


def void_invoice(order: dict[str, Any], table: InvoicesTable) -> None:
    try:
        table.update_item(
            Key={"orderId": order["orderId"]},
            UpdateExpression="SET invoiceStatus = :void, voidedAt = :now",
            ConditionExpression="attribute_exists(orderId)",
            ExpressionAttributeValues={":void": "void", ":now": datetime.now(UTC).isoformat()},
        )
    except ClientError as err:
        if not _is_condition_failure(err):
            raise
        raise OutOfOrderError(f"order {order['orderId']} cancelled before it was invoiced") from err


def handle_order(order: dict[str, Any], table: InvoicesTable) -> None:
    if order.get("fail"):
        raise PoisonMessageError(f"order {order['orderId']} is marked to fail")
    if order["status"] == "placed":
        create_invoice(order, table)
    elif order["status"] == "cancelled":
        void_invoice(order, table)
    else:
        logger.info("Order %s is %s: nothing to bill", order["orderId"], order["status"])


_table = None


def _get_table() -> InvoicesTable:
    global _table
    if _table is None:
        _table = boto3.resource("dynamodb").Table(require_env("TABLE_NAME"))
    return _table


def lambda_handler(event: dict[str, Any], context: Any) -> BatchResponse:
    table = _get_table()
    return process_fifo_batch(event, parse_direct_message, lambda o: handle_order(o, table))

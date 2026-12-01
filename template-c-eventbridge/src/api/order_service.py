"""Order business rules and persistence. Knows nothing about HTTP.

The service writes ONLY to DynamoDB. Events are produced by the table's stream, so there is
no second write that could fail (the dual-write gap from Template B).

Status lifecycle:

    placed --> shipped --> delivered
       \\
        +---> cancelled
"""

from datetime import UTC, datetime
from typing import Any, Protocol

from botocore.exceptions import ClientError

TRANSITIONS: dict[str, tuple[str, ...]] = {
    "placed": ("shipped", "cancelled"),
    "shipped": ("delivered",),
    "delivered": (),
    "cancelled": (),
}
STATUSES = tuple(TRANSITIONS)


class InvalidOrderError(ValueError):
    """The request is malformed (HTTP 400)."""


class OrderNotFoundError(LookupError):
    """No order with this id (HTTP 404)."""


class InvalidTransitionError(ValueError):
    """The order exists but cannot move to the requested status (HTTP 409)."""

    def __init__(self, order_id: str, current: str | None, requested: str):
        super().__init__(f"order {order_id} is {current!r}, cannot become {requested!r}")
        self.current = current


class OrdersTable(Protocol):
    """The DynamoDB operations this module needs. Tests pass a fake."""

    def put_item(self, **kwargs: Any) -> Any: ...

    def update_item(self, **kwargs: Any) -> dict[str, Any]: ...


def _now() -> str:
    return datetime.now(UTC).isoformat()


def build_order(order_id: str, body: dict[str, Any]) -> dict[str, Any]:
    """Validate a create request and turn it into a new order (version 1, status placed)."""
    item = body.get("item")
    if not isinstance(item, str) or not item.strip():
        raise InvalidOrderError("'item' must be a non-empty string")
    fail = body.get("fail", False)
    if not isinstance(fail, bool):
        raise InvalidOrderError("'fail' must be true or false")
    return {
        "orderId": order_id,
        "item": item.strip(),
        "status": "placed",
        "fail": fail,
        "version": 1,
        "createdAt": _now(),
    }


def create_order(table: OrdersTable, order: dict[str, Any]) -> dict[str, Any]:
    table.put_item(Item=order, ConditionExpression="attribute_not_exists(orderId)")
    return order


def change_status(table: OrdersTable, order_id: str, new_status: Any) -> dict[str, Any]:
    """Move an order to `new_status` if the lifecycle allows it.

    The check and the write are ONE conditional update, so two concurrent requests can never
    both succeed (no read-then-write race). On failure DynamoDB returns the current item,
    which tells us whether it was "not found" (404) or "wrong status" (409).
    """
    if new_status not in STATUSES:
        raise InvalidOrderError(f"'status' must be one of {', '.join(STATUSES)}")
    allowed_from = [s for s, targets in TRANSITIONS.items() if new_status in targets]
    if not allowed_from:
        raise InvalidTransitionError(order_id, None, new_status)

    from_values = {f":from{i}": status for i, status in enumerate(allowed_from)}
    try:
        response = table.update_item(
            Key={"orderId": order_id},
            UpdateExpression="SET #status = :new, #version = #version + :one, updatedAt = :now",
            ConditionExpression=(
                f"attribute_exists(orderId) AND #status IN ({', '.join(from_values)})"
            ),
            ExpressionAttributeNames={"#status": "status", "#version": "version"},
            ExpressionAttributeValues={
                ":new": new_status,
                ":one": 1,
                ":now": _now(),
                **from_values,
            },
            ReturnValues="ALL_NEW",
            ReturnValuesOnConditionCheckFailure="ALL_OLD",
        )
    except ClientError as err:
        if err.response["Error"]["Code"] != "ConditionalCheckFailedException":
            raise
        old_item = err.response.get("Item")  # low-level format: {"status": {"S": "..."}}
        if not old_item:
            raise OrderNotFoundError(order_id) from err
        current = old_item.get("status", {}).get("S")
        raise InvalidTransitionError(order_id, current, new_status) from err
    return response["Attributes"]

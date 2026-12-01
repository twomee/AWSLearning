"""HTTP layer for the orders API (API Gateway HTTP API, payload format 2.0).

Only translates HTTP <-> service calls and maps errors to status codes. Business rules live
in order_service.py.

    POST  /orders              {"item": "book"}           -> 201 + the order
    PATCH /orders/{orderId}    {"status": "shipped"}      -> 200 + the order
"""

import json
import logging
import os
import uuid
from decimal import Decimal
from typing import Any

import boto3
import order_service

logger = logging.getLogger()
logger.setLevel(logging.INFO)

Response = dict[str, Any]


def _json_default(value: Any) -> Any:
    if isinstance(value, Decimal):  # DynamoDB returns numbers as Decimal
        return int(value) if value == value.to_integral_value() else float(value)
    raise TypeError(f"not JSON serializable: {type(value).__name__}")


def response(status_code: int, body: dict[str, Any]) -> Response:
    return {
        "statusCode": status_code,
        "headers": {"content-type": "application/json"},
        "body": json.dumps(body, default=_json_default),
    }


def parse_body(event: dict[str, Any]) -> dict[str, Any]:
    raw = event.get("body") or "{}"
    if event.get("isBase64Encoded"):
        raise order_service.InvalidOrderError("body must be JSON text")
    try:
        body = json.loads(raw)
    except json.JSONDecodeError as err:
        raise order_service.InvalidOrderError("body is not valid JSON") from err
    if not isinstance(body, dict):
        raise order_service.InvalidOrderError("body must be a JSON object")
    return body


def require_env(name: str) -> str:
    value = os.environ.get(name)
    if not value:
        raise RuntimeError(f"{name} environment variable is not set")
    return value


_table = None


def _get_table() -> order_service.OrdersTable:
    global _table
    if _table is None:
        _table = boto3.resource("dynamodb").Table(require_env("TABLE_NAME"))
    return _table


def route(event: dict[str, Any]) -> Response:
    route_key = event.get("routeKey")
    if route_key == "POST /orders":
        order = order_service.build_order(str(uuid.uuid4()), parse_body(event))
        created = order_service.create_order(_get_table(), order)
        logger.info("Created order %s", created["orderId"])
        return response(201, created)

    if route_key == "PATCH /orders/{orderId}":
        order_id = event.get("pathParameters", {}).get("orderId", "")
        try:
            uuid.UUID(order_id)
        except ValueError as err:
            raise order_service.OrderNotFoundError(order_id) from err
        status = parse_body(event).get("status")
        updated = order_service.change_status(_get_table(), order_id, status)
        logger.info("Order %s is now %s", order_id, status)
        return response(200, updated)

    return response(404, {"error": "route not found"})


def lambda_handler(event: dict[str, Any], context: Any) -> Response:
    try:
        return route(event)
    except order_service.InvalidOrderError as err:
        return response(400, {"error": str(err)})
    except order_service.OrderNotFoundError:
        return response(404, {"error": "order not found"})
    except order_service.InvalidTransitionError as err:
        return response(409, {"error": str(err), "currentStatus": err.current})
    except Exception:
        # Log the details, but never leak internals (stack traces, table names) to the caller.
        logger.exception("Unhandled error for %s", event.get("routeKey"))
        return response(500, {"error": "internal error"})

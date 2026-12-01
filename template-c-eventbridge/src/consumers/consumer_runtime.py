"""Shared runtime for the three SQS consumers.

Two message shapes arrive:
- analytics / notifications get an EventBridge envelope; the order is in body["detail"]
- accounting gets the order JSON directly from its forwarder

Two batch strategies:
- standard queues: process every message, report the failed ones (ADR 0002)
- FIFO queues: stop at the first failure and report it plus everything after it, otherwise
  a later message for the same order could be processed before the failed earlier one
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
Parser = Callable[[str], dict[str, Any]]
Handler = Callable[[dict[str, Any]], object]


class PoisonMessageError(Exception):
    """The message can never be processed successfully, no matter how often it is retried."""


def validate_order_event(data: Any) -> dict[str, Any]:
    if not isinstance(data, dict):
        raise PoisonMessageError("order event is not a JSON object")
    try:
        uuid.UUID(str(data.get("orderId")))
        version = int(data.get("version"))
    except (ValueError, TypeError) as err:
        raise PoisonMessageError(f"invalid orderId/version in {data!r}") from err
    if not isinstance(data.get("status"), str):
        raise PoisonMessageError("status must be a string")
    return {**data, "version": version}


def _loads(body: str) -> Any:
    try:
        return json.loads(body)
    except json.JSONDecodeError as err:
        raise PoisonMessageError("body is not valid JSON") from err


def parse_bus_message(body: str) -> dict[str, Any]:
    envelope = _loads(body)
    if not isinstance(envelope, dict) or "detail" not in envelope:
        raise PoisonMessageError("not an EventBridge event (no 'detail')")
    return validate_order_event(envelope["detail"])


def parse_direct_message(body: str) -> dict[str, Any]:
    return validate_order_event(_loads(body))


def _process_one(record: dict[str, Any], parse: Parser, handle: Handler) -> None:
    order = parse(record["body"])
    logger.info(
        "Processing order %s v%s %s (receive #%s)",
        order["orderId"],
        order["version"],
        order["status"],
        record.get("attributes", {}).get("ApproximateReceiveCount", "?"),
    )
    handle(order)
    logger.info("Done: %s v%s", order["orderId"], order["version"])


def process_batch(event: dict[str, Any], parse: Parser, handle: Handler) -> BatchResponse:
    """Standard queue: every message on its own."""
    failures = []
    for record in event["Records"]:
        try:
            _process_one(record, parse, handle)
        except Exception:
            logger.exception("Failed message %s", record["messageId"])
            failures.append({"itemIdentifier": record["messageId"]})
    return {"batchItemFailures": failures}


def process_fifo_batch(event: dict[str, Any], parse: Parser, handle: Handler) -> BatchResponse:
    """FIFO queue: stop at the first failure, return it and all later messages."""
    records = event["Records"]
    for index, record in enumerate(records):
        try:
            _process_one(record, parse, handle)
        except Exception:
            logger.exception("Failed message %s, stopping the FIFO batch", record["messageId"])
            return {
                "batchItemFailures": [{"itemIdentifier": r["messageId"]} for r in records[index:]]
            }
    return {"batchItemFailures": []}


def require_env(name: str) -> str:
    value = os.environ.get(name)
    if not value:
        raise RuntimeError(f"{name} environment variable is not set")
    return value

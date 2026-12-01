"""Analytics: stores every order change as its own file in S3.

Key = orders/<orderId>/v<version>.json, so each status change is kept (a history), and a
duplicate delivery overwrites the same file with the same content (idempotent).
"""

import json
from typing import Any, Protocol

import boto3
from consumer_runtime import BatchResponse, parse_bus_message, process_batch, require_env


class ObjectStore(Protocol):
    def put_object(self, *, Bucket: str, Key: str, Body: bytes, ContentType: str) -> Any: ...


def object_key(order: dict[str, Any]) -> str:
    return f"orders/{order['orderId']}/v{order['version']}.json"


def store_order(order: dict[str, Any], store: ObjectStore, bucket: str) -> None:
    store.put_object(
        Bucket=bucket,
        Key=object_key(order),
        Body=json.dumps(order).encode(),
        ContentType="application/json",
    )


_s3_client = None


def _get_s3_client() -> ObjectStore:
    global _s3_client
    if _s3_client is None:
        _s3_client = boto3.client("s3")
    return _s3_client


def lambda_handler(event: dict[str, Any], context: Any) -> BatchResponse:
    bucket = require_env("BUCKET_NAME")
    store = _get_s3_client()
    return process_batch(event, parse_bus_message, lambda o: store_order(o, store, bucket))

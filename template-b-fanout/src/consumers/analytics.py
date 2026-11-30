"""Analytics subscriber: stores every order as a JSON file in S3.

Idempotent by design: the object key is derived from the orderId, so processing the same
message twice just overwrites the file with identical content.
"""

import json
from typing import Any, Protocol

import boto3
from sqs_batch import BatchResponse, process_batch, require_env


class ObjectStore(Protocol):
    """The one S3 operation this module needs. Tests pass a fake."""

    def put_object(self, *, Bucket: str, Key: str, Body: bytes, ContentType: str) -> Any: ...


def object_key(order: dict[str, Any]) -> str:
    return f"orders/{order['orderId']}.json"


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
    return process_batch(event, lambda order: store_order(order, store, bucket))

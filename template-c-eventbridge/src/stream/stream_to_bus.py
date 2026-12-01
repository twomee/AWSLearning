"""Stream forwarder 1: DynamoDB stream -> EventBridge bus (for analytics and notifications)."""

import json
from typing import Any, Protocol

import boto3
from stream_events import BatchResponse, process_stream_batch, require_env

EVENT_SOURCE = "orders.api"
DETAIL_TYPE = "OrderChanged"


class EventsClient(Protocol):
    def put_events(self, *, Entries: list[dict[str, Any]]) -> dict[str, Any]: ...


class PutEventsFailedError(RuntimeError):
    """EventBridge accepted the call but rejected the entry."""


def put_order_event(order_event: dict[str, Any], client: EventsClient, bus_name: str) -> None:
    result = client.put_events(
        Entries=[
            {
                "EventBusName": bus_name,
                "Source": EVENT_SOURCE,
                "DetailType": DETAIL_TYPE,
                "Detail": json.dumps(order_event),
            }
        ]
    )
    # PutEvents does NOT raise when an entry fails: it returns FailedEntryCount.
    # Ignoring this is a classic silent-loss bug.
    if result.get("FailedEntryCount", 0):
        entry = result["Entries"][0]
        raise PutEventsFailedError(f"{entry.get('ErrorCode')}: {entry.get('ErrorMessage')}")


_events_client = None


def _get_events_client() -> EventsClient:
    global _events_client
    if _events_client is None:
        _events_client = boto3.client("events")
    return _events_client


def lambda_handler(event: dict[str, Any], context: Any) -> BatchResponse:
    bus_name = require_env("EVENT_BUS_NAME")
    client = _get_events_client()
    return process_stream_batch(
        event, lambda order_event, _record: put_order_event(order_event, client, bus_name)
    )

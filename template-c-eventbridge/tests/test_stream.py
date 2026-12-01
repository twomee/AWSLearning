import json
import uuid

import pytest
import stream_events
import stream_to_accounting
import stream_to_bus


def stream_record(seq, order_id=None, status="placed", version=1, fail=False):
    order_id = order_id or str(uuid.uuid4())
    return {
        "eventID": f"evt-{seq}",
        "eventName": "INSERT" if version == 1 else "MODIFY",
        "dynamodb": {
            "SequenceNumber": str(seq),
            "Keys": {"orderId": {"S": order_id}},
            "NewImage": {
                "orderId": {"S": order_id},
                "item": {"S": "book"},
                "status": {"S": status},
                "version": {"N": str(version)},
                "fail": {"BOOL": fail},
            },
        },
    }


class TestToOrderEvent:
    def test_converts_dynamodb_json_to_a_clean_event(self):
        record = stream_record(1, order_id="o-1", status="shipped", version=2)

        assert stream_events.to_order_event(record) == {
            "orderId": "o-1",
            "status": "shipped",
            "item": "book",
            "version": 2,  # int, not Decimal: must be JSON serializable
            "fail": False,
        }


class TestProcessStreamBatch:
    def test_stops_at_first_failure_to_keep_order(self):
        forwarded = []

        def forward(order_event, record):
            if record["dynamodb"]["SequenceNumber"] == "2":
                raise RuntimeError("bus down")
            forwarded.append(record["dynamodb"]["SequenceNumber"])

        event = {"Records": [stream_record(1), stream_record(2), stream_record(3)]}

        result = stream_events.process_stream_batch(event, forward)

        assert result == {"batchItemFailures": [{"itemIdentifier": "2"}]}
        assert forwarded == ["1"]  # 3 was NOT sent ahead of 2

    def test_all_good(self):
        event = {"Records": [stream_record(1), stream_record(2)]}

        assert stream_events.process_stream_batch(event, lambda e, r: None) == {
            "batchItemFailures": []
        }


class FakeEventsClient:
    def __init__(self, failed=False):
        self.entries = []
        self.failed = failed

    def put_events(self, *, Entries):  # noqa: N803 - mirrors boto3
        self.entries.extend(Entries)
        if self.failed:
            return {"FailedEntryCount": 1, "Entries": [{"ErrorCode": "X", "ErrorMessage": "no"}]}
        return {"FailedEntryCount": 0, "Entries": [{"EventId": "e-1"}]}


class TestStreamToBus:
    def test_puts_the_order_on_the_bus(self, monkeypatch):
        client = FakeEventsClient()
        monkeypatch.setattr(stream_to_bus, "_get_events_client", lambda: client)
        monkeypatch.setenv("EVENT_BUS_NAME", "orders-bus")

        result = stream_to_bus.lambda_handler({"Records": [stream_record(1, order_id="o-1")]}, None)

        assert result == {"batchItemFailures": []}
        entry = client.entries[0]
        assert entry["EventBusName"] == "orders-bus"
        assert entry["Source"] == "orders.api"
        assert entry["DetailType"] == "OrderChanged"
        assert json.loads(entry["Detail"])["orderId"] == "o-1"

    def test_failed_entry_is_a_failure_not_silent_success(self):
        # PutEvents returns 200 with FailedEntryCount > 0 instead of raising.
        with pytest.raises(stream_to_bus.PutEventsFailedError):
            stream_to_bus.put_order_event({"orderId": "o-1"}, FakeEventsClient(failed=True), "b")


class FakeQueueClient:
    def __init__(self):
        self.messages = []

    def send_message(self, **kwargs):
        self.messages.append(kwargs)
        return {"MessageId": "m-1"}


class TestStreamToAccounting:
    def test_groups_by_order_and_dedups_by_stream_event(self, monkeypatch):
        client = FakeQueueClient()
        monkeypatch.setattr(stream_to_accounting, "_get_sqs_client", lambda: client)
        monkeypatch.setenv("ACCOUNTING_QUEUE_URL", "https://queue.fifo")

        stream_to_accounting.lambda_handler({"Records": [stream_record(7, order_id="o-1")]}, None)

        message = client.messages[0]
        assert message["QueueUrl"] == "https://queue.fifo"
        assert message["MessageGroupId"] == "o-1"
        assert message["MessageDeduplicationId"] == "evt-7"
        assert json.loads(message["MessageBody"])["status"] == "placed"

    def test_missing_config_fails_loudly(self, monkeypatch):
        monkeypatch.delenv("ACCOUNTING_QUEUE_URL", raising=False)
        with pytest.raises(RuntimeError, match="ACCOUNTING_QUEUE_URL"):
            stream_to_accounting.lambda_handler({"Records": []}, None)

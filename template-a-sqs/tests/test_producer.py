import json
import uuid

import producer
import pytest


class FakeQueueClient:
    """Records calls instead of talking to AWS."""

    def __init__(self):
        self.calls = []

    def send_message(self, *, QueueUrl, MessageBody):  # noqa: N803 - mirrors boto3's signature
        self.calls.append({"QueueUrl": QueueUrl, "MessageBody": MessageBody})
        return {"MessageId": "msg-123"}


class TestBuildOrder:
    def test_defaults_to_book_with_no_failure_flags(self):
        order = producer.build_order({})

        assert order["item"] == "book"
        assert order["fail"] is False
        assert order["slow"] is False
        uuid.UUID(order["orderId"])  # raises if not a valid UUID

    def test_passes_through_failure_flags(self):
        order = producer.build_order({"item": "lamp", "fail": True, "slow": True})

        assert order["item"] == "lamp"
        assert order["fail"] is True
        assert order["slow"] is True

    def test_each_order_gets_a_unique_id(self):
        assert producer.build_order({})["orderId"] != producer.build_order({})["orderId"]

    @pytest.mark.parametrize("item", ["", "   ", 42, None])
    def test_rejects_invalid_item(self, item):
        with pytest.raises(producer.InvalidOrderError):
            producer.build_order({"item": item})

    @pytest.mark.parametrize("flag", ["fail", "slow"])
    def test_rejects_non_boolean_flags(self, flag):
        # "true" as a string is a classic mistake when typing test events by hand
        with pytest.raises(producer.InvalidOrderError):
            producer.build_order({flag: "true"})


class TestSendOrder:
    def test_sends_order_as_json_to_the_queue(self):
        client = FakeQueueClient()
        order = {"orderId": "abc", "item": "book", "fail": False, "slow": False}

        message_id = producer.send_order(order, client, "https://queue-url")

        assert message_id == "msg-123"
        assert client.calls == [{"QueueUrl": "https://queue-url", "MessageBody": json.dumps(order)}]


class TestGetQueueUrl:
    def test_returns_env_value(self, monkeypatch):
        monkeypatch.setenv("QUEUE_URL", "https://queue-url")
        assert producer.get_queue_url() == "https://queue-url"

    @pytest.mark.parametrize("value", [None, ""])
    def test_fails_loudly_when_missing(self, monkeypatch, value):
        if value is None:
            monkeypatch.delenv("QUEUE_URL", raising=False)
        else:
            monkeypatch.setenv("QUEUE_URL", value)

        with pytest.raises(RuntimeError, match="QUEUE_URL"):
            producer.get_queue_url()


class TestLambdaHandler:
    def test_builds_sends_and_returns_order(self, monkeypatch):
        client = FakeQueueClient()
        monkeypatch.setattr(producer, "_get_sqs_client", lambda: client)
        monkeypatch.setenv("QUEUE_URL", "https://queue-url")

        result = producer.lambda_handler({"item": "book", "fail": True}, None)

        assert result["fail"] is True
        assert json.loads(client.calls[0]["MessageBody"]) == result

    def test_invalid_event_sends_nothing(self, monkeypatch):
        client = FakeQueueClient()
        monkeypatch.setattr(producer, "_get_sqs_client", lambda: client)
        monkeypatch.setenv("QUEUE_URL", "https://queue-url")

        with pytest.raises(producer.InvalidOrderError):
            producer.lambda_handler({"item": ""}, None)
        assert client.calls == []

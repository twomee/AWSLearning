import json
import uuid

import order
import pytest


class FakeTable:
    def __init__(self):
        self.items = []

    def put_item(self, *, Item, ConditionExpression):  # noqa: N803 - mirrors boto3
        self.items.append({"Item": Item, "ConditionExpression": ConditionExpression})


class FakePublisher:
    def __init__(self, error=None):
        self.calls = []
        self.error = error

    def publish(self, *, TopicArn, Message):  # noqa: N803 - mirrors boto3
        if self.error:
            raise self.error
        self.calls.append({"TopicArn": TopicArn, "Message": Message})
        return {"MessageId": "sns-123"}


@pytest.fixture
def fakes(monkeypatch):
    table, publisher = FakeTable(), FakePublisher()
    monkeypatch.setattr(order, "_get_table", lambda: table)
    monkeypatch.setattr(order, "_get_sns_client", lambda: publisher)
    monkeypatch.setenv("TOPIC_ARN", "arn:aws:sns:il-central-1:123456789012:orders")
    return table, publisher


class TestBuildOrder:
    def test_defaults(self):
        built = order.build_order({})

        assert built["item"] == "book"
        assert built["status"] == "placed"
        assert built["fail"] is False
        uuid.UUID(built["orderId"])

    @pytest.mark.parametrize("status", ["placed", "shipped", "delivered"])
    def test_accepts_valid_statuses(self, status):
        assert order.build_order({"status": status})["status"] == status

    @pytest.mark.parametrize(
        "event",
        [{"item": ""}, {"item": 7}, {"status": "lost"}, {"status": None}, {"fail": "true"}],
    )
    def test_rejects_invalid_events(self, event):
        with pytest.raises(order.InvalidOrderError):
            order.build_order(event)


class TestSaveAndPublish:
    def test_save_never_overwrites_an_existing_order(self):
        table = FakeTable()

        order.save_order({"orderId": "abc"}, table)

        assert table.items[0]["ConditionExpression"] == "attribute_not_exists(orderId)"

    def test_publish_sends_the_order_as_json(self):
        publisher = FakePublisher()
        built = order.build_order({"status": "delivered"})

        message_id = order.publish_order(built, publisher, "arn:topic")

        assert message_id == "sns-123"
        assert json.loads(publisher.calls[0]["Message"]) == built
        assert publisher.calls[0]["TopicArn"] == "arn:topic"


class TestRequireEnv:
    @pytest.mark.parametrize("value", [None, ""])
    def test_fails_loudly_when_missing(self, monkeypatch, value):
        if value is None:
            monkeypatch.delenv("TOPIC_ARN", raising=False)
        else:
            monkeypatch.setenv("TOPIC_ARN", value)

        with pytest.raises(RuntimeError, match="TOPIC_ARN"):
            order.require_env("TOPIC_ARN")


class TestLambdaHandler:
    def test_saves_then_publishes_the_same_order(self, fakes):
        table, publisher = fakes

        result = order.lambda_handler({"item": "lamp", "status": "delivered"}, None)

        assert table.items[0]["Item"] == result
        assert json.loads(publisher.calls[0]["Message"]) == result

    def test_invalid_event_writes_nothing(self, fakes):
        table, publisher = fakes

        with pytest.raises(order.InvalidOrderError):
            order.lambda_handler({"status": "lost"}, None)

        assert table.items == []
        assert publisher.calls == []

    def test_missing_topic_config_fails_before_any_write(self, fakes, monkeypatch):
        table, _ = fakes
        monkeypatch.delenv("TOPIC_ARN")

        with pytest.raises(RuntimeError, match="TOPIC_ARN"):
            order.lambda_handler({}, None)

        assert table.items == []

    def test_publish_failure_leaves_a_saved_order_behind(self, fakes, monkeypatch, caplog):
        # The dual-write gap, pinned down as a test: this is the behaviour Template C fixes.
        table, _ = fakes
        monkeypatch.setattr(
            order, "_get_sns_client", lambda: FakePublisher(error=RuntimeError("SNS down"))
        )

        with pytest.raises(RuntimeError, match="SNS down"):
            order.lambda_handler({}, None)

        assert len(table.items) == 1
        assert "saved but NOT published" in caplog.text

import json
import uuid

import accounting
import analytics
import notifications
import pytest
import sqs_batch
from botocore.exceptions import ClientError


def make_order(**fields):
    return {"orderId": str(uuid.uuid4()), "item": "book", "status": "placed", **fields}


def make_record(message_id, body, receive_count="1"):
    return {
        "messageId": message_id,
        "body": body if isinstance(body, str) else json.dumps(body),
        "attributes": {"ApproximateReceiveCount": receive_count},
    }


# ---------------------------------------------------------------- shared batch runtime
class TestParseOrder:
    def test_returns_the_order(self):
        o = make_order()
        assert sqs_batch.parse_order(json.dumps(o)) == o

    @pytest.mark.parametrize(
        "body",
        [
            "not json",
            "[1, 2]",
            "null",
            json.dumps({"item": "book"}),  # no orderId
            json.dumps({"orderId": "../../etc/passwd"}),  # would become part of an S3 key
        ],
    )
    def test_bad_bodies_are_poison(self, body):
        with pytest.raises(sqs_batch.PoisonMessageError):
            sqs_batch.parse_order(body)


class TestProcessBatch:
    def test_only_failed_messages_are_reported(self):
        def handle(order):
            if order.get("fail"):
                raise sqs_batch.PoisonMessageError("boom")

        records = [make_record(f"m-{i}", make_order()) for i in range(10)]
        records[3] = make_record("m-3", make_order(fail=True))

        result = sqs_batch.process_batch({"Records": records}, handle)

        assert result == {"batchItemFailures": [{"itemIdentifier": "m-3"}]}

    def test_failure_is_logged_with_receive_count(self, caplog):
        event = {"Records": [make_record("m-1", "not json", receive_count="2")]}

        sqs_batch.process_batch(event, lambda order: None)

        assert "Failed message m-1 (receive #2)" in caplog.text

    def test_require_env_fails_loudly(self, monkeypatch):
        monkeypatch.delenv("BUCKET_NAME", raising=False)
        with pytest.raises(RuntimeError, match="BUCKET_NAME"):
            sqs_batch.require_env("BUCKET_NAME")


# ---------------------------------------------------------------- analytics
class FakeObjectStore:
    def __init__(self):
        self.objects = {}

    def put_object(self, *, Bucket, Key, Body, ContentType):  # noqa: N803 - mirrors boto3
        self.objects[(Bucket, Key)] = Body


class TestAnalytics:
    def test_stores_order_under_its_id(self):
        store, o = FakeObjectStore(), make_order()

        analytics.store_order(o, store, "bucket")

        assert json.loads(store.objects[("bucket", f"orders/{o['orderId']}.json")]) == o

    def test_duplicate_delivery_overwrites_the_same_object(self):
        store, o = FakeObjectStore(), make_order()

        analytics.store_order(o, store, "bucket")
        analytics.store_order(o, store, "bucket")

        assert len(store.objects) == 1

    def test_handler(self, monkeypatch):
        store = FakeObjectStore()
        monkeypatch.setattr(analytics, "_get_s3_client", lambda: store)
        monkeypatch.setenv("BUCKET_NAME", "bucket")
        event = {"Records": [make_record("m-1", make_order()), make_record("m-2", "bad")]}

        result = analytics.lambda_handler(event, None)

        assert result == {"batchItemFailures": [{"itemIdentifier": "m-2"}]}
        assert len(store.objects) == 1


# ---------------------------------------------------------------- accounting
def conditional_check_failed():
    return ClientError(
        {"Error": {"Code": "ConditionalCheckFailedException", "Message": "exists"}}, "PutItem"
    )


class FakeInvoicesTable:
    """Behaves like DynamoDB with attribute_not_exists(orderId)."""

    def __init__(self, error=None):
        self.items = {}
        self.error = error

    def put_item(self, *, Item, ConditionExpression):  # noqa: N803 - mirrors boto3
        if self.error:
            raise self.error
        assert ConditionExpression == "attribute_not_exists(orderId)"
        if Item["orderId"] in self.items:
            raise conditional_check_failed()
        self.items[Item["orderId"]] = Item


class TestAccounting:
    def test_creates_one_invoice(self):
        table, o = FakeInvoicesTable(), make_order()

        assert accounting.create_invoice(o, table) is True
        assert table.items[o["orderId"]]["item"] == "book"

    def test_duplicate_delivery_is_not_invoiced_twice(self, caplog):
        table, o = FakeInvoicesTable(), make_order()

        accounting.create_invoice(o, table)
        second = accounting.create_invoice(o, table)

        assert second is False
        assert len(table.items) == 1
        assert "already invoiced" in caplog.text

    def test_other_dynamodb_errors_are_raised_for_retry(self):
        throttled = ClientError(
            {"Error": {"Code": "ProvisionedThroughputExceededException", "Message": "slow"}},
            "PutItem",
        )
        with pytest.raises(ClientError):
            accounting.create_invoice(make_order(), FakeInvoicesTable(error=throttled))

    def test_fail_flag_is_poison(self):
        with pytest.raises(sqs_batch.PoisonMessageError):
            accounting.create_invoice(make_order(fail=True), FakeInvoicesTable())

    def test_handler_isolates_the_poison_order(self, monkeypatch):
        table = FakeInvoicesTable()
        monkeypatch.setattr(accounting, "_get_table", lambda: table)
        event = {
            "Records": [
                make_record("m-1", make_order()),
                make_record("m-2", make_order(fail=True)),
                make_record("m-3", make_order()),
            ]
        }

        result = accounting.lambda_handler(event, None)

        assert result == {"batchItemFailures": [{"itemIdentifier": "m-2"}]}
        assert len(table.items) == 2


# ---------------------------------------------------------------- notifications
class TestNotifications:
    def test_delivered_order_is_notified(self, caplog):
        o = make_order(status="delivered")

        assert notifications.notify(o) is True
        assert f"Your order {o['orderId']} (book) was delivered" in caplog.text

    def test_non_delivered_order_is_skipped_not_failed(self, caplog):
        # Defense in depth if the subscription filter is ever removed: skip, don't retry.
        assert notifications.notify(make_order(status="shipped")) is False
        assert "subscription filter should have dropped it" in caplog.text

    def test_handler(self):
        event = {"Records": [make_record("m-1", make_order(status="delivered"))]}

        assert notifications.lambda_handler(event, None) == {"batchItemFailures": []}

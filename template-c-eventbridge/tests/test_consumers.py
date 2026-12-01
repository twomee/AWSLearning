import json
import uuid

import bus_analytics
import bus_notifications
import consumer_runtime
import fifo_accounting
import pytest
from botocore.exceptions import ClientError


def order_event(**fields):
    return {
        "orderId": str(uuid.uuid4()),
        "status": "placed",
        "item": "book",
        "version": 1,
        "fail": False,
        **fields,
    }


def bus_record(message_id, detail):
    body = {"source": "orders.api", "detail-type": "OrderChanged", "detail": detail}
    return {"messageId": message_id, "body": json.dumps(body), "attributes": {}}


def direct_record(message_id, order):
    return {"messageId": message_id, "body": json.dumps(order), "attributes": {}}


# ---------------------------------------------------------------- runtime
class TestParsing:
    def test_bus_message_returns_the_detail(self):
        detail = order_event(version="2")  # forwarders may send strings; normalized to int

        assert consumer_runtime.parse_bus_message(bus_record("m", detail)["body"])["version"] == 2

    @pytest.mark.parametrize(
        "body",
        [
            "nope",
            json.dumps({"no": "detail"}),
            json.dumps({"detail": "x"}),
            json.dumps({"detail": {"orderId": "bad", "version": 1, "status": "placed"}}),
            json.dumps({"detail": {"orderId": str(uuid.uuid4()), "version": 1, "status": 3}}),
        ],
    )
    def test_bad_bus_messages_are_poison(self, body):
        with pytest.raises(consumer_runtime.PoisonMessageError):
            consumer_runtime.parse_bus_message(body)


class TestFifoBatch:
    def test_stops_at_first_failure_and_returns_the_rest(self):
        handled = []

        def handle(order):
            if order["fail"]:
                raise consumer_runtime.PoisonMessageError("boom")
            handled.append(order["orderId"])

        orders = [order_event(), order_event(fail=True), order_event()]
        records = [direct_record(f"m-{i}", o) for i, o in enumerate(orders)]

        result = consumer_runtime.process_fifo_batch(
            {"Records": records}, consumer_runtime.parse_direct_message, handle
        )

        assert result == {
            "batchItemFailures": [{"itemIdentifier": "m-1"}, {"itemIdentifier": "m-2"}]
        }
        assert handled == [orders[0]["orderId"]]


# ---------------------------------------------------------------- analytics
class FakeObjectStore:
    def __init__(self):
        self.objects = {}

    def put_object(self, *, Bucket, Key, Body, ContentType):  # noqa: N803 - mirrors boto3
        self.objects[Key] = json.loads(Body)


class TestAnalytics:
    def test_each_version_is_its_own_file(self, monkeypatch):
        store = FakeObjectStore()
        monkeypatch.setattr(bus_analytics, "_get_s3_client", lambda: store)
        monkeypatch.setenv("BUCKET_NAME", "bucket")
        placed = order_event()
        shipped = {**placed, "status": "shipped", "version": 2}
        event = {"Records": [bus_record("m-1", placed), bus_record("m-2", shipped)]}

        assert bus_analytics.lambda_handler(event, None) == {"batchItemFailures": []}
        oid = placed["orderId"]
        assert set(store.objects) == {f"orders/{oid}/v1.json", f"orders/{oid}/v2.json"}


# ---------------------------------------------------------------- accounting
def condition_failed():
    return ClientError({"Error": {"Code": "ConditionalCheckFailedException"}}, "Op")


class FakeInvoicesTable:
    def __init__(self):
        self.items = {}

    def put_item(self, *, Item, ConditionExpression):  # noqa: N803 - mirrors boto3
        if Item["orderId"] in self.items:
            raise condition_failed()
        self.items[Item["orderId"]] = dict(Item)

    def update_item(self, *, Key, **kwargs):  # noqa: N803 - mirrors boto3
        if Key["orderId"] not in self.items:
            raise condition_failed()
        self.items[Key["orderId"]]["invoiceStatus"] = kwargs["ExpressionAttributeValues"][":void"]


class TestAccounting:
    def test_placed_then_cancelled_voids_the_invoice(self):
        table, placed = FakeInvoicesTable(), order_event()

        fifo_accounting.handle_order(placed, table)
        fifo_accounting.handle_order({**placed, "status": "cancelled", "version": 2}, table)

        assert table.items[placed["orderId"]]["invoiceStatus"] == "void"

    def test_cancelled_before_placed_is_an_error_not_ignored(self):
        # The bug FIFO prevents. If it ever happens, retry instead of losing the cancel.
        with pytest.raises(fifo_accounting.OutOfOrderError):
            fifo_accounting.handle_order(order_event(status="cancelled"), FakeInvoicesTable())

    def test_duplicate_placed_bills_once(self, caplog):
        table, placed = FakeInvoicesTable(), order_event()

        fifo_accounting.handle_order(placed, table)
        fifo_accounting.handle_order(placed, table)

        assert len(table.items) == 1
        assert "already invoiced" in caplog.text

    def test_shipped_and_delivered_do_nothing(self):
        table = FakeInvoicesTable()

        fifo_accounting.handle_order(order_event(status="shipped"), table)

        assert table.items == {}

    def test_fail_flag_is_poison(self):
        with pytest.raises(consumer_runtime.PoisonMessageError):
            fifo_accounting.handle_order(order_event(fail=True), FakeInvoicesTable())

    def test_other_dynamodb_errors_propagate(self):
        class Throttled(FakeInvoicesTable):
            def put_item(self, **kwargs):
                raise ClientError({"Error": {"Code": "ThrottlingException"}}, "PutItem")

            def update_item(self, **kwargs):
                raise ClientError({"Error": {"Code": "ThrottlingException"}}, "UpdateItem")

        with pytest.raises(ClientError):
            fifo_accounting.handle_order(order_event(), Throttled())
        with pytest.raises(ClientError):
            fifo_accounting.handle_order(order_event(status="cancelled"), Throttled())

    def test_handler_uses_fifo_batching(self, monkeypatch):
        table = FakeInvoicesTable()
        monkeypatch.setattr(fifo_accounting, "_get_table", lambda: table)
        records = [direct_record("m-1", order_event()), direct_record("m-2", order_event())]

        assert fifo_accounting.lambda_handler({"Records": records}, None) == {
            "batchItemFailures": []
        }
        assert len(table.items) == 2


# ---------------------------------------------------------------- notifications
class TestNotifications:
    def test_delivered_is_notified(self, caplog):
        event = {"Records": [bus_record("m-1", order_event(status="delivered"))]}

        assert bus_notifications.lambda_handler(event, None) == {"batchItemFailures": []}
        assert "NOTIFY customer" in caplog.text

    def test_other_status_is_skipped(self, caplog):
        assert bus_notifications.notify(order_event(status="shipped")) is False
        assert "rule should have filtered it" in caplog.text

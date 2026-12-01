import json
import uuid

import order_service
import orders_api
import pytest
from botocore.exceptions import ClientError


class FakeOrdersTable:
    """In-memory stand-in that honours the conditions order_service uses."""

    def __init__(self):
        self.items = {}

    def put_item(self, *, Item, ConditionExpression):  # noqa: N803 - mirrors boto3
        assert ConditionExpression == "attribute_not_exists(orderId)"
        if Item["orderId"] in self.items:
            raise ClientError({"Error": {"Code": "ConditionalCheckFailedException"}}, "PutItem")
        self.items[Item["orderId"]] = dict(Item)

    def update_item(self, **kwargs):
        order_id = kwargs["Key"]["orderId"]
        values = kwargs["ExpressionAttributeValues"]
        allowed = [v for k, v in values.items() if k.startswith(":from")]
        item = self.items.get(order_id)
        if item is None or item["status"] not in allowed:
            error = {"Error": {"Code": "ConditionalCheckFailedException"}}
            if item is not None:
                error["Item"] = {"status": {"S": item["status"]}}
            raise ClientError(error, "UpdateItem")
        item["status"] = values[":new"]
        item["version"] += values[":one"]
        return {"Attributes": dict(item)}


@pytest.fixture
def table(monkeypatch):
    fake = FakeOrdersTable()
    monkeypatch.setattr(orders_api, "_get_table", lambda: fake)
    return fake


def post(body):
    raw = body if isinstance(body, str) else json.dumps(body)
    return orders_api.lambda_handler({"routeKey": "POST /orders", "body": raw}, None)


def patch(order_id, body):
    event = {
        "routeKey": "PATCH /orders/{orderId}",
        "pathParameters": {"orderId": order_id},
        "body": json.dumps(body),
    }
    return orders_api.lambda_handler(event, None)


def body_of(resp):
    return json.loads(resp["body"])


class TestCreate:
    def test_creates_a_placed_order_version_1(self, table):
        resp = post({"item": "book"})

        assert resp["statusCode"] == 201
        order = body_of(resp)
        assert order["status"] == "placed"
        assert order["version"] == 1
        assert table.items[order["orderId"]]["item"] == "book"

    @pytest.mark.parametrize(
        "body", ["not json", "[1]", {"item": ""}, {"item": 3}, {"item": "x", "fail": "yes"}]
    )
    def test_bad_requests_are_400_and_write_nothing(self, table, body):
        resp = post(body)

        assert resp["statusCode"] == 400
        assert table.items == {}


class TestChangeStatus:
    def test_happy_lifecycle_bumps_version(self, table):
        order_id = body_of(post({"item": "book"}))["orderId"]

        assert body_of(patch(order_id, {"status": "shipped"}))["version"] == 2
        delivered = patch(order_id, {"status": "delivered"})

        assert delivered["statusCode"] == 200
        assert body_of(delivered)["status"] == "delivered"
        assert body_of(delivered)["version"] == 3

    def test_invalid_transition_is_409_with_current_status(self, table):
        order_id = body_of(post({"item": "book"}))["orderId"]

        resp = patch(order_id, {"status": "delivered"})  # placed -> delivered skips shipped

        assert resp["statusCode"] == 409
        assert body_of(resp)["currentStatus"] == "placed"

    def test_cannot_cancel_after_shipping(self, table):
        order_id = body_of(post({"item": "book"}))["orderId"]
        patch(order_id, {"status": "shipped"})

        assert patch(order_id, {"status": "cancelled"})["statusCode"] == 409

    def test_nothing_can_become_placed_again(self, table):
        order_id = body_of(post({"item": "book"}))["orderId"]

        assert patch(order_id, {"status": "placed"})["statusCode"] == 409

    @pytest.mark.parametrize("order_id", [str(uuid.uuid4()), "not-a-uuid"])
    def test_unknown_order_is_404(self, table, order_id):
        assert patch(order_id, {"status": "shipped"})["statusCode"] == 404

    @pytest.mark.parametrize("status", ["lost", None, 5])
    def test_unknown_status_is_400(self, table, status):
        order_id = body_of(post({"item": "book"}))["orderId"]

        assert patch(order_id, {"status": status})["statusCode"] == 400


class TestErrors:
    def test_unknown_route_is_404(self, table):
        assert orders_api.lambda_handler({"routeKey": "GET /x"}, None)["statusCode"] == 404

    def test_unexpected_error_is_500_without_leaking_details(self, monkeypatch, caplog):
        def boom():
            raise RuntimeError("TABLE_NAME secret-internal-detail")

        monkeypatch.setattr(orders_api, "_get_table", boom)

        resp = post({"item": "book"})

        assert resp["statusCode"] == 500
        assert "secret-internal-detail" not in resp["body"]
        assert "secret-internal-detail" in caplog.text

    def test_other_dynamodb_errors_propagate(self):
        class ThrottledTable:
            def update_item(self, **kwargs):
                raise ClientError({"Error": {"Code": "ThrottlingException"}}, "UpdateItem")

        with pytest.raises(ClientError):
            order_service.change_status(ThrottledTable(), "id", "shipped")

    def test_require_env_fails_loudly(self, monkeypatch):
        monkeypatch.delenv("TABLE_NAME", raising=False)
        with pytest.raises(RuntimeError, match="TABLE_NAME"):
            orders_api.require_env("TABLE_NAME")

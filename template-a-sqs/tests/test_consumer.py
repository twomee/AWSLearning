import json

import consumer
import pytest


def make_record(message_id, body, receive_count="1"):
    return {
        "messageId": message_id,
        "body": body if isinstance(body, str) else json.dumps(body),
        "attributes": {"ApproximateReceiveCount": receive_count},
    }


def order(order_id, **flags):
    return {"orderId": order_id, "item": "book", "fail": False, "slow": False, **flags}


class TestProcessOrder:
    def test_good_order_succeeds(self):
        consumer.process_order(order("o-1"))  # no exception

    def test_fail_flag_raises_poison_error(self):
        with pytest.raises(consumer.PoisonMessageError):
            consumer.process_order(order("o-1", fail=True))

    def test_missing_order_id_is_poison(self):
        with pytest.raises(consumer.PoisonMessageError):
            consumer.process_order({"item": "book"})

    def test_slow_order_sleeps(self, monkeypatch):
        slept = []
        monkeypatch.setattr(consumer.time, "sleep", slept.append)

        consumer.process_order(order("o-1", slow=True))

        assert slept == [consumer.SLOW_ORDER_SECONDS]


class TestLambdaHandler:
    def test_all_good_returns_no_failures(self):
        event = {"Records": [make_record(f"m-{i}", order(f"o-{i}")) for i in range(10)]}

        assert consumer.lambda_handler(event, None) == {"batchItemFailures": []}

    def test_one_poison_message_in_batch_of_ten_fails_only_that_message(self):
        # The batch-size question from the console experiments: the other 9 must NOT be retried.
        records = [make_record(f"m-{i}", order(f"o-{i}")) for i in range(10)]
        records[6] = make_record("m-6", order("o-6", fail=True))

        result = consumer.lambda_handler({"Records": records}, None)

        assert result == {"batchItemFailures": [{"itemIdentifier": "m-6"}]}

    @pytest.mark.parametrize("bad_body", ["not json", "[1, 2, 3]", "null"])
    def test_malformed_body_is_reported_not_raised(self, bad_body):
        event = {"Records": [make_record("m-1", bad_body), make_record("m-2", order("o-2"))]}

        result = consumer.lambda_handler(event, None)

        assert result == {"batchItemFailures": [{"itemIdentifier": "m-1"}]}

    def test_failure_is_logged_with_receive_count(self, caplog):
        event = {"Records": [make_record("m-1", order("o-1", fail=True), receive_count="3")]}

        consumer.lambda_handler(event, None)

        assert "Failed message m-1 (receive #3)" in caplog.text

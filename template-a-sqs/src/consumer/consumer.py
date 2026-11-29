"""Order consumer: processes a batch of SQS messages.

Uses *partial batch responses*: instead of failing the whole batch when one message is bad,
the handler returns only the failed message ids. SQS deletes the successful ones and
retries just the failures. This requires `FunctionResponseTypes: [ReportBatchItemFailures]`
on the event source mapping (see template.yaml).
"""

import json
import logging
import os
import time
from typing import Any

logger = logging.getLogger()
logger.setLevel(logging.INFO)

# How long a "slow" order sleeps. Default is longer than the function timeout (10s)
# so the invocation times out - that is the point of the experiment.
SLOW_ORDER_SECONDS = int(os.environ.get("SLOW_ORDER_SECONDS", "45"))


class PoisonMessageError(Exception):
    """The order can never be processed successfully, no matter how often it is retried."""


def process_order(order: dict[str, Any]) -> None:
    """Business logic for one order. In a real system: charge, reserve stock, etc."""
    if "orderId" not in order:
        raise PoisonMessageError("order has no orderId")
    if order.get("slow"):
        time.sleep(SLOW_ORDER_SECONDS)
    if order.get("fail"):
        raise PoisonMessageError(f"order {order['orderId']} is marked to fail")


def lambda_handler(event: dict[str, Any], context: Any) -> dict[str, list[dict[str, str]]]:
    failures = []
    for record in event["Records"]:
        message_id = record["messageId"]
        receive_count = record.get("attributes", {}).get("ApproximateReceiveCount", "?")
        try:
            order = json.loads(record["body"])
            logger.info(
                "Processing order %s (receive #%s, message %s)",
                order.get("orderId"),
                receive_count,
                message_id,
            )
            process_order(order)
            logger.info("Done: %s", order["orderId"])
        except Exception:
            # Catch everything per message so one bad record never fails the other 9.
            # Not swallowed: logged with stack trace and reported back to SQS as failed,
            # so it is retried and eventually lands in the DLQ.
            logger.exception("Failed message %s (receive #%s)", message_id, receive_count)
            failures.append({"itemIdentifier": message_id})

    return {"batchItemFailures": failures}

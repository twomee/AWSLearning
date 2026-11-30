"""Notifications subscriber: tells the customer their order was delivered.

"Sending" is a log line here (real email needs SES and a verified domain).
The SNS subscription filter already drops every non-delivered order before it reaches this
queue. The status check below is defense in depth: if someone removes the filter, the
customer still does not get a wrong "delivered" message.
"""

import logging
from typing import Any

from sqs_batch import BatchResponse, process_batch

logger = logging.getLogger()


def notification_text(order: dict[str, Any]) -> str:
    return f"Your order {order['orderId']} ({order.get('item', 'item')}) was delivered"


def notify(order: dict[str, Any]) -> bool:
    """Send the notification. Returns False if the order is not delivered (skipped)."""
    if order.get("status") != "delivered":
        logger.warning(
            "Order %s has status %r - the subscription filter should have dropped it",
            order["orderId"],
            order.get("status"),
        )
        return False
    logger.info("NOTIFY customer: %s", notification_text(order))
    return True


def lambda_handler(event: dict[str, Any], context: Any) -> BatchResponse:
    return process_batch(event, notify)

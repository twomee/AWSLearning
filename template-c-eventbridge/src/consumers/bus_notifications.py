"""Notifications: tells the customer their order was delivered (a log line in this lab).

The NotificationsRule only matches status = delivered. The check below is defense in depth.
"""

import logging
from typing import Any

from consumer_runtime import BatchResponse, parse_bus_message, process_batch

logger = logging.getLogger()


def notify(order: dict[str, Any]) -> bool:
    if order.get("status") != "delivered":
        logger.warning(
            "Order %s has status %r - the rule should have filtered it",
            order["orderId"],
            order.get("status"),
        )
        return False
    logger.info(
        "NOTIFY customer: your order %s (%s) was delivered", order["orderId"], order["item"]
    )
    return True


def lambda_handler(event: dict[str, Any], context: Any) -> BatchResponse:
    return process_batch(event, parse_bus_message, notify)

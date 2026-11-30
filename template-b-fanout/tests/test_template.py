"""Guardrails on template.yaml for things AWS accepts silently but that break fan-out.

The console steps showed the worst one: a queue without a policy for SNS deploys fine and
then drops every message without an error. These tests catch it in CI instead.
"""

from pathlib import Path

import pytest
import yaml

TEMPLATE_PATH = Path(__file__).resolve().parent.parent / "template.yaml"
VISIBILITY_TO_TIMEOUT_RATIO = 6


class CloudFormationLoader(yaml.SafeLoader):
    """SafeLoader that tolerates CloudFormation short-form tags like !Ref and !GetAtt."""


def _construct_cfn_tag(loader, tag_suffix, node):
    if isinstance(node, yaml.ScalarNode):
        return {tag_suffix: loader.construct_scalar(node)}
    if isinstance(node, yaml.SequenceNode):
        return {tag_suffix: loader.construct_sequence(node)}
    return {tag_suffix: loader.construct_mapping(node)}


CloudFormationLoader.add_multi_constructor("!", _construct_cfn_tag)


@pytest.fixture(scope="module")
def resources():
    template = yaml.load(TEMPLATE_PATH.read_text(), Loader=CloudFormationLoader)  # noqa: S506 - SafeLoader subclass
    return template["Resources"]


def _of_type(resources, resource_type):
    return {name: r["Properties"] for name, r in resources.items() if r["Type"] == resource_type}


def _getatt_id(value):
    """'!GetAtt AnalyticsQueue.Arn' -> 'AnalyticsQueue'."""
    return value["GetAtt"].split(".")[0]


def _sqs_subscriptions(resources):
    return {
        name: props
        for name, props in _of_type(resources, "AWS::SNS::Subscription").items()
        if props["Protocol"] == "sqs"
    }


def _sqs_event_sources(resources):
    for name, props in _of_type(resources, "AWS::Serverless::Function").items():
        for event in props.get("Events", {}).values():
            if event["Type"] == "SQS":
                yield name, props, _getatt_id(event["Properties"]["Queue"]), event["Properties"]


def _queues_sns_may_send_to(resources):
    """Queue logical ids that some QueuePolicy opens to sns.amazonaws.com with a SourceArn."""
    allowed = set()
    for policy in _of_type(resources, "AWS::SQS::QueuePolicy").values():
        for statement in policy["PolicyDocument"]["Statement"]:
            if (
                statement["Effect"] == "Allow"
                and statement["Principal"] == {"Service": "sns.amazonaws.com"}
                and statement["Action"] in ("sqs:SendMessage", ["sqs:SendMessage"])
                and "aws:SourceArn" in str(statement.get("Condition", {}))
            ):
                allowed |= {_getatt_id(arn) for arn in statement["Resource"]}
    return allowed


def test_there_are_three_sqs_subscribers(resources):
    assert len(_sqs_subscriptions(resources)) == 3


def test_every_queue_sns_writes_to_has_a_policy_allowing_it(resources):
    # The silent-loss bug from console step 8. Includes the subscription DLQs:
    # SNS writes to those too, and a DLQ that silently drops is worse than none.
    allowed = _queues_sns_may_send_to(resources)
    for name, sub in _sqs_subscriptions(resources).items():
        endpoint = _getatt_id(sub["Endpoint"])
        sub_dlq = _getatt_id(sub["RedrivePolicy"]["deadLetterTargetArn"])
        assert endpoint in allowed, f"{name}: queue {endpoint} does not allow SNS to send"
        assert sub_dlq in allowed, f"{name}: subscription DLQ {sub_dlq} does not allow SNS"


def test_every_sqs_subscription_has_its_own_dlq(resources):
    for name, sub in _sqs_subscriptions(resources).items():
        assert "RedrivePolicy" in sub, f"{name} has no subscription DLQ: failed deliveries vanish"


def test_subscriptions_use_raw_delivery(resources):
    # The consumers json.loads(body) directly; with the SNS envelope they would see
    # {"Type": "Notification", "Message": "..."} and treat every message as poison.
    for name, sub in _sqs_subscriptions(resources).items():
        assert sub.get("RawMessageDelivery") is True, name


def test_notifications_only_receive_delivered_orders(resources):
    sub = _sqs_subscriptions(resources)["NotificationsSubscription"]

    assert sub["FilterPolicyScope"] == "MessageBody"
    assert sub["FilterPolicy"] == {"status": ["delivered"]}


def test_visibility_timeout_is_at_least_6x_consumer_timeout(resources):
    for name, props, queue_id, _ in _sqs_event_sources(resources):
        visibility = resources[queue_id]["Properties"]["VisibilityTimeout"]
        assert visibility >= VISIBILITY_TO_TIMEOUT_RATIO * props["Timeout"], (
            f"{queue_id} VisibilityTimeout={visibility}s must be >= "
            f"{VISIBILITY_TO_TIMEOUT_RATIO} x {name} Timeout={props['Timeout']}s"
        )


def test_consumers_report_partial_batch_failures(resources):
    for name, _, _, event_props in _sqs_event_sources(resources):
        assert "ReportBatchItemFailures" in event_props.get("FunctionResponseTypes", []), name


def test_every_consumed_queue_has_a_dlq(resources):
    for _, _, queue_id, _ in _sqs_event_sources(resources):
        redrive = resources[queue_id]["Properties"].get("RedrivePolicy")
        assert redrive, f"{queue_id} has no DLQ"
        assert redrive["maxReceiveCount"] >= 1

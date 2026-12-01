"""Guardrails on template.yaml for mistakes AWS accepts silently."""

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
    return value["GetAtt"].split(".")[0]


def _event_sources(resources, event_type):
    for name, props in _of_type(resources, "AWS::Serverless::Function").items():
        for event in props.get("Events", {}).values():
            if event["Type"] == event_type:
                yield name, props, event["Properties"]


def _actions(function_props):
    actions = set()
    for policy in function_props.get("Policies", []):
        for statement in policy.get("Statement", []):
            action = statement["Action"]
            actions |= set(action if isinstance(action, list) else [action])
    return actions


# ---------------------------------------------------------------- the dual-write fix
def test_order_api_can_only_write_to_dynamodb(resources):
    # If someone adds sns:Publish / events:PutEvents / sqs:SendMessage here, the API is
    # doing a second write again - the exact gap Template C exists to close.
    actions = _actions(resources["OrderApiFunction"]["Properties"])
    assert actions == {"dynamodb:PutItem", "dynamodb:UpdateItem"}


def test_orders_table_streams_new_images(resources):
    spec = resources["OrdersTable"]["Properties"]["StreamSpecification"]
    assert spec["StreamViewType"] in ("NEW_IMAGE", "NEW_AND_OLD_IMAGES")


def test_stream_forwarders_never_drop_records_silently(resources):
    sources = list(_event_sources(resources, "DynamoDB"))
    assert len(sources) == 2, "expected the bus forwarder and the accounting forwarder"
    for name, _, props in sources:
        assert props["DestinationConfig"]["OnFailure"]["Type"] == "SQS", name
        assert "ReportBatchItemFailures" in props["FunctionResponseTypes"], name
        # Experiment 5: with a retry limit, a forwarder broken for a few seconds gives up and
        # the event never reaches the bus. An outbox relay must retry until it succeeds.
        assert props["MaximumRetryAttempts"] == -1, f"{name} must retry until success"


def test_every_stream_forwarder_has_a_falling_behind_alarm(resources):
    # Retrying forever is silent: nothing lands in a DLQ. IteratorAge is the only signal.
    watched = {
        alarm["Dimensions"][0]["Value"]["Ref"]
        for alarm in _of_type(resources, "AWS::CloudWatch::Alarm").values()
        if alarm["MetricName"] == "IteratorAge"
    }
    forwarders = {name for name, _, _ in _event_sources(resources, "DynamoDB")}
    assert forwarders <= watched, f"no IteratorAge alarm for {forwarders - watched}"


# ---------------------------------------------------------------- rules
def test_every_rule_target_has_a_dlq_and_a_matching_queue_policy(resources):
    allowed = set()  # (queue, rule) pairs some QueuePolicy allows
    for policy in _of_type(resources, "AWS::SQS::QueuePolicy").values():
        for st in policy["PolicyDocument"]["Statement"]:
            if st["Principal"] != {"Service": "events.amazonaws.com"}:
                continue
            source_arns = st["Condition"]["ArnEquals"]["aws:SourceArn"]
            source_arns = source_arns if isinstance(source_arns, list) else [source_arns]
            for arn in source_arns:
                allowed.add((_getatt_id(st["Resource"]), _getatt_id(arn)))

    for rule_name, rule in _of_type(resources, "AWS::Events::Rule").items():
        for target in rule["Targets"]:
            queue = _getatt_id(target["Arn"])
            dlq = _getatt_id(target["DeadLetterConfig"]["Arn"])
            assert (queue, rule_name) in allowed, f"{queue} does not let {rule_name} send"
            assert (dlq, rule_name) in allowed, f"{dlq} does not let {rule_name} send"


def test_notifications_rule_only_matches_delivered(resources):
    pattern = resources["NotificationsRule"]["Properties"]["EventPattern"]
    assert pattern["detail"] == {"status": ["delivered"]}


# ---------------------------------------------------------------- SQS consumers
def test_visibility_timeout_is_at_least_6x_consumer_timeout(resources):
    for name, props, event_props in _event_sources(resources, "SQS"):
        queue = resources[_getatt_id(event_props["Queue"])]["Properties"]
        assert queue["VisibilityTimeout"] >= VISIBILITY_TO_TIMEOUT_RATIO * props["Timeout"], name


def test_every_consumed_queue_reports_partial_failures_and_has_a_dlq(resources):
    for name, _, event_props in _event_sources(resources, "SQS"):
        assert "ReportBatchItemFailures" in event_props["FunctionResponseTypes"], name
        queue = resources[_getatt_id(event_props["Queue"])]["Properties"]
        assert queue["RedrivePolicy"]["maxReceiveCount"] >= 1, name


def test_fifo_queues_have_fifo_dlqs_and_no_batching_window(resources):
    for name, _, event_props in _event_sources(resources, "SQS"):
        queue = resources[_getatt_id(event_props["Queue"])]["Properties"]
        if not queue.get("FifoQueue"):
            continue
        dlq = resources[_getatt_id(queue["RedrivePolicy"]["deadLetterTargetArn"])]["Properties"]
        assert dlq.get("FifoQueue") is True, f"{name}: a FIFO queue needs a FIFO DLQ"
        assert "MaximumBatchingWindowInSeconds" not in event_props, name

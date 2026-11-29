"""Guardrails on template.yaml that AWS itself does not always enforce.

Experiment 6 showed that CloudFormation accepts a consumer timeout longer than the queue's
visibility timeout when only the function changes. These tests catch that in CI instead.
"""

from pathlib import Path

import pytest
import yaml

TEMPLATE_PATH = Path(__file__).resolve().parent.parent / "template.yaml"

# AWS guidance for SQS -> Lambda: visibility timeout >= 6x the function timeout.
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


def _sqs_event_sources(resources):
    """Yield (function_name, function_props, queue_logical_id, event_props) for each SQS trigger."""
    for name, resource in resources.items():
        if resource["Type"] != "AWS::Serverless::Function":
            continue
        props = resource["Properties"]
        for event in props.get("Events", {}).values():
            if event["Type"] == "SQS":
                queue_arn = event["Properties"]["Queue"]
                queue_id = queue_arn["GetAtt"].split(".")[0]
                yield name, props, queue_id, event["Properties"]


def test_template_has_at_least_one_sqs_consumer(resources):
    assert list(_sqs_event_sources(resources)), "expected an SQS-triggered function"


def test_visibility_timeout_is_at_least_6x_consumer_timeout(resources):
    for name, props, queue_id, _ in _sqs_event_sources(resources):
        visibility = resources[queue_id]["Properties"]["VisibilityTimeout"]
        timeout = props["Timeout"]
        assert visibility >= VISIBILITY_TO_TIMEOUT_RATIO * timeout, (
            f"{queue_id} VisibilityTimeout={visibility}s must be >= "
            f"{VISIBILITY_TO_TIMEOUT_RATIO} x {name} Timeout={timeout}s, "
            "or messages can be processed twice at the same time"
        )


def test_consumers_report_partial_batch_failures(resources):
    # Without this, the returned batchItemFailures list is ignored and failed
    # messages are deleted as if they succeeded (see ADR 0002).
    for name, _, _, event_props in _sqs_event_sources(resources):
        assert "ReportBatchItemFailures" in event_props.get("FunctionResponseTypes", []), name


def test_every_queue_with_consumers_has_a_dlq(resources):
    for _, _, queue_id, _ in _sqs_event_sources(resources):
        redrive = resources[queue_id]["Properties"].get("RedrivePolicy")
        assert redrive, f"{queue_id} has no DLQ"
        assert redrive["maxReceiveCount"] >= 1

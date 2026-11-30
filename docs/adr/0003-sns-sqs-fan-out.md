# ADR 0003: SNS -> SQS fan-out with a queue per subscriber

- Status: Accepted
- Date: 2026-11-30

## Context

One order event must reach three independent consumers (analytics, accounting,
notifications). They fail, scale and get deployed independently. A failure or slowdown in one
must not delay or lose messages for the others.

## Options considered

1. **SNS -> Lambda directly** - simplest, but no buffer. If a Lambda is throttled or broken,
   SNS retries for a while and then drops or dead-letters the event. No back pressure.
2. **One SQS queue, three consumers** - competing consumers: each message goes to ONE of them,
   not all three. Wrong pattern.
3. **SNS topic -> one SQS queue per subscriber** - SNS gives fan-out (push to many), each queue
   gives its consumer a buffer, retries and its own DLQ.
4. **EventBridge** - content routing and many targets, but limited to 5 targets per rule and
   not needed for a single event type. Revisited in Template C.

## Decision

Option 3, with:

- **Raw message delivery**, so consumers parse the published JSON directly.
- **Filter policies on the subscription**, not in consumer code.
- **Two DLQs per subscriber**: a subscription DLQ (SNS could not deliver) and a queue DLQ
  (the consumer failed 3 times).
- **One `AWS::SQS::QueuePolicy`** that lets only our topic (`aws:SourceArn`) send to every
  subscriber queue and subscription DLQ.

## Consequences

- Adding a subscriber is additive: a new queue + subscription, no change to the publisher.
- A missing queue policy deploys fine and loses messages silently. `tests/test_template.py`
  enforces the policy, and `DeliveryFailedAlarm` reports failed deliveries.
- 9 queues for 3 subscribers. The YAML is repetitive on purpose: every resource is visible
  while learning. `Fn::ForEach` or CDK would remove the repetition later.
- The publisher still writes to DynamoDB and SNS separately (dual-write). Accepted for this lab;
  Template C fixes it.

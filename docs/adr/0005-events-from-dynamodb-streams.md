# ADR 0005: Produce events from DynamoDB Streams (fixing the dual write)

- Status: Accepted
- Date: 2026-12-01

## Context

In Template B the Order Lambda saved to DynamoDB and then published to SNS. If the publish
failed (experiment 6: a missing permission), the order existed but no event was ever sent,
and nothing alerted anyone. Swapping the order of the writes only changes which
inconsistency you get.

## Options considered

1. **Retry the publish in code** - still lost if the Lambda crashes between the writes.
2. **Transactional outbox table** - write the order and an "outbox" row in one DynamoDB
   transaction, then a relay publishes the outbox. Correct, but extra table and relay code.
3. **DynamoDB Streams as the outbox** - the table's own change log is the outbox. One write;
   the stream holds the change for 24 hours and a reader retries until it is delivered.
4. **EventBridge Pipes** reading the stream - no code. **Not available in il-central-1**,
   so we use small forwarder Lambdas instead (option 3 with code).

## Decision

Option 3. The Order API writes only to DynamoDB (`tests/test_template.py` enforces that it has
no other permission). Two forwarder Lambdas read the stream:

- **Stream -> EventBridge bus** for analytics and notifications (fan-out with rules)
- **Stream -> accounting FIFO queue**, grouped by orderId, because accounting needs order and
  EventBridge does not guarantee delivery order

## Consequences

- A saved order always produces its events (at-least-once). Consumers must stay idempotent.
- A forwarder stops at the first failed record and retries from it, so per-order order is kept.
  After 3 retries a pointer to the record goes to the stream DLQ (with an alarm). The DLQ holds
  metadata, not the record itself; replay must happen within the stream's 24-hour retention.
- Events contain the table's data shape, converted to a clean domain event by the forwarder.
  Consumers never see DynamoDB's `{"S": ...}` format.
- A stream allows about 2 concurrent readers per shard. Two forwarders use that budget, so a
  third stream consumer would need a different design (for example, fan out from the bus).

# ADR 0002: Partial batch responses for SQS consumers

- Status: Accepted
- Date: 2026-11-28

## Context

Lambda reads SQS in batches (up to 10 here). By default success or failure applies to the
whole invocation: if one message raises, every message in the batch becomes visible again
and is retried, including the ones that were already processed successfully.

This causes duplicate processing (double charges, double emails) and can push good messages
into the DLQ once they exceed `maxReceiveCount`.

## Options considered

1. **Batch size 1** - simple and correct, but one invocation per message: slower and more expensive at volume.
2. **Delete successful messages manually** from inside the function - couples the business code to SQS APIs and needs extra IAM permissions.
3. **Partial batch responses** (`ReportBatchItemFailures`) - the handler returns only the failed message ids; the Lambda service deletes the rest.

## Decision

Option 3. Enable `FunctionResponseTypes: [ReportBatchItemFailures]` on the event source mapping
and catch errors per message in the handler.

## Consequences

- One bad message no longer fails the other nine.
- Consumers must still be **idempotent**: SQS standard queues are at-least-once, and a
  **timeout** kills the whole invocation, so partial responses do not help there - the whole
  batch is retried.
- Forgetting to enable `ReportBatchItemFailures` is dangerous: the returned list is ignored
  and the invocation counts as a success, so failed messages are **deleted silently**.
  The template sets it and a unit test covers the handler's return shape.

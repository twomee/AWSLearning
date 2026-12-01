# Template B: one-to-many fan-out with SNS

One order event, three independent subscribers. Each one has its own queue, retries and
DLQs, so a broken subscriber never affects the others.

## My design (drawn first)

![Hand-drawn design](docs/design.png)

Hand-drawn before building: the design review (push/pull, two DLQs per subscriber, the filter on the subscription).

## As built

```mermaid
flowchart TB
    I[sam remote invoke] --> O[Order Lambda]
    O -- "(1) PutItem" --> DB[(DynamoDB<br/>orders)]
    O -- "(2) Publish" --> T{{SNS orders topic}}

    T -- push --> QA[(analytics queue)]
    T -- push --> QB[(accounting queue)]
    T -- "push<br/>filter: status = delivered" --> QC[(notifications queue)]

    T -. "delivery failed" .-> SA[(sub DLQ)] & SB[(sub DLQ)] & SC[(sub DLQ)]

    QA -- pull --> LA[Analytics Lambda] --> S3[(S3<br/>orders/&lt;id&gt;.json)]
    QB -- pull --> LB[Accounting Lambda] --> INV[(DynamoDB<br/>invoices)]
    QC -- pull --> LC[Notifications Lambda] --> LOG[log: NOTIFY customer]

    QA -. "failed 3x" .-> DA[(queue DLQ)]
    QB -. "failed 3x" .-> DB2[(queue DLQ)]
    QC -. "failed 3x" .-> DC[(queue DLQ)]
```

## What you clicked in the console, and where it is now

| Console step | In `template.yaml` |
|---|---|
| Create topic `b-test-orders` | `OrdersTopic` |
| Create queues + subscribe from SNS | `AnalyticsQueue` + `AnalyticsSubscription` (×3) |
| The SNS block the console added to the queue policy | `SubscriberQueuesPolicy` — **you write it yourself now** |
| Subscription DLQ + its policy | `AnalyticsSubscriptionDLQ` (×3), included in `SubscriberQueuesPolicy` |
| Filter `{"status": ["delivered"]}`, scope Message body | `NotificationsSubscription` → `FilterPolicy` |
| `NumberOfNotificationsFailed` graph | `DeliveryFailedAlarm` (emails you) |

## Two DLQs per subscriber

| DLQ | Catches | Typical cause |
|---|---|---|
| **Subscription DLQ** (on the SNS subscription) | Messages SNS could not put into the queue | Missing queue policy, deleted queue |
| **Queue DLQ** (on the SQS queue) | Messages the consumer failed 3 times | A bug or a poison message |

If the consumer is just **down**, neither fills up: messages wait in the queue (up to 4 days).

## Key settings, and why

| Setting | Value | Why |
|---|---|---|
| `RawMessageDelivery` | true | The queue gets the exact JSON that was published, not wrapped in an SNS envelope |
| Filter on the **subscription** | `status = delivered` | Unwanted messages never enter the queue: no cost, no code change to adjust |
| One table per owner | `OrdersTable` (order), `InvoicesTable` (accounting) | Accounting gets everything it needs in the message and never reads another service's table |
| Accounting write | `attribute_not_exists(orderId)` | SQS is at-least-once. A duplicate delivery must not create a second invoice |
| Analytics key | `orders/<orderId>.json` | A duplicate overwrites the same file, so it is idempotent for free |
| Consumers share `src/consumers/` | 3 handlers, 1 batch loop | The partial-batch logic exists once. Trade-off: each function ships all 4 small files |
| IAM | One action per function on one resource | Order: `PutItem` + `Publish`. Analytics: `PutObject` on `orders/*`. Accounting: `PutItem` |

## Known gap: the dual-write problem

The Order Lambda does **(1) save** then **(2) publish**: two writes with no shared transaction.
If (2) fails, the order exists but no subscriber ever hears about it, and no queue or DLQ
shows it. Only the Order Lambda's log has `saved but NOT published`.

Saving first is deliberate. Publishing first is worse: subscribers would bill and notify for an
order that was never saved. Neither order is safe. **Template C fixes this** with DynamoDB
Streams: one write, and the event is produced from it.

## Deploy

```bash
cd template-b-fanout
sam build
sam deploy --guided        # stack name "orders-template-b", region il-central-1, your email
```

Confirm the SNS subscription email, or the alarms never reach you.

## Experiments

Send an order, and watch a subscriber in a second terminal:

```bash
sam remote invoke OrderFunction --stack-name orders-template-b --event-file events/placed.json
```

```bash
sam logs -n AccountingFunction --stack-name orders-template-b --tail
```

| # | Do | Expect |
|---|---|---|
| 1 | Invoke `events/placed.json` | Analytics and Accounting log `Done`. Notifications logs **nothing** (filtered). A file in S3, a row in each table |
| 2 | Invoke `events/delivered.json` | All three log `Done`. Notifications logs `NOTIFY customer: ...` |
| 3 | Invoke `events/poison.json` | Only Accounting fails: receive #1, #2, #3 → accounting DLQ → alarm email. Analytics stored it fine |
| 4 | Disable Accounting's trigger (Lambda console → AccountingFunction → Configuration → Triggers → Disable), invoke `placed.json` 3×, then enable it again | Analytics keeps working the whole time. Accounting catches up when re-enabled |
| 5 | Remove `- !Ref AnalyticsQueue` and `- !GetAtt AnalyticsQueue.Arn` from `SubscriberQueuesPolicy`, `sam deploy`, invoke | The same silent loss as in the console, but now caught by the analytics subscription DLQ + `DeliveryFailedAlarm`. `tests/test_template.py` fails on this change. Revert after |
| 6 | Remove the `sns:Publish` statement from `OrderFunction`, `sam deploy`, invoke | The invoke fails with `AccessDenied`, but the order **is** in the orders table: the dual-write gap. Revert after |
| 7 | Copy one order JSON from the S3 bucket and send it to the accounting queue twice (SQS console → Send and receive messages) | The second one logs `already invoiced, skipping duplicate`. Still one row in the invoices table |

## Delete everything

The S3 bucket must be empty before the stack can delete it:

```bash
aws s3 rm "s3://$(aws cloudformation describe-stacks --stack-name orders-template-b \
  --query "Stacks[0].Outputs[?OutputKey=='AnalyticsBucketName'].OutputValue" --output text)" --recursive
```

```bash
sam delete --stack-name orders-template-b
```

# Template C: event-driven orders without the dual-write gap

A real HTTP entry point, events produced by the database itself, routing with EventBridge,
and a FIFO queue where order matters.

## My design (drawn first)

![Hand-drawn design](docs/design.webp)

Hand-drawn before building. Accounting reads from the stream through its own forwarder and FIFO queue, because EventBridge does not guarantee order.

## As built

```mermaid
flowchart TB
    C[curl] -- "POST /orders<br/>PATCH /orders/{id}" --> API[API Gateway<br/>HTTP API, throttled]
    API --> L[Order API Lambda]
    L -- "the ONLY write" --> DB[(DynamoDB orders<br/>+ stream)]

    DB -- stream --> FB[Stream→Bus Lambda]
    DB -- stream --> FA[Stream→Accounting Lambda]

    FB -- PutEvents --> BUS{{EventBridge bus}}
    BUS -- "rule: all" --> QA[(analytics queue)] --> LA[Analytics λ] --> S3[(S3 history<br/>orders/id/vN.json)]
    BUS -- "rule: status = delivered" --> QN[(notifications queue)] --> LN[Notifications λ]

    FA -- "group = orderId" --> QF[(accounting.fifo)] --> LF[Accounting λ] --> INV[(DynamoDB invoices)]

    FB & FA -. "record expired (24h)" .-> SD[(stream DLQ)]
    BUS -. "rule could not deliver" .-> RD[(rule DLQ)]
```

Every queue also has its own DLQ (consumer failed 3 times), like A and B.

## What changed from B, and why

| | Template B | Template C | Why |
|---|---|---|---|
| Entry point | `sam remote invoke` | HTTP API (`POST`, `PATCH`) | A real client calls over HTTPS ([ADR 0004](../docs/adr/0004-api-gateway-http-api.md)) |
| Who publishes the event | The Order Lambda (2nd write) | The table's **stream** | No second write that can fail ([ADR 0005](../docs/adr/0005-events-from-dynamodb-streams.md)) |
| Fan-out | SNS topic + subscriptions | EventBridge bus + rules | Richer routing; the same idea |
| Filter | Subscription filter policy | Rule event pattern | — |
| "Could not deliver" DLQ | One per subscription | One shared rule DLQ | — |
| Accounting | Standard queue | **FIFO**, grouped by orderId | `cancelled` must never overtake `placed` |

### Why accounting does not read from the bus
EventBridge does **not** guarantee delivery order. A FIFO queue behind it would keep the order
EventBridge *happened* to deliver in, which may already be wrong. So accounting reads straight
from the stream (ordered per order) into the FIFO queue. **Ordering is only as strong as the
weakest hop.**

### Why two Lambdas between the stream and the rest
EventBridge Pipes would do this with no code, but it does not exist in il-central-1. Two
forwarders, not one: if one is broken, the other keeps delivering. A single forwarder doing
both `PutEvents` and `SendMessage` would be a small dual-write of its own.

### What Experiment 5 taught us (the first time)
The first version of this lab told you to **disable the forwarder's trigger** and re-enable it.
The orders written while it was off **never reached the bus**: with `StartingPosition: LATEST`,
the re-enabled trigger continued from "now". And the forwarders gave up after 3 retries, so a
failure longer than a few seconds would also have skipped events (into the stream DLQ).

Fixes: the forwarders now **retry until success** (`MaximumRetryAttempts: -1`), an
**IteratorAge alarm** reports a forwarder falling behind, and the experiment breaks a
permission instead of disabling the trigger. Lesson: *"it broke for a minute"* and *"I turned it
off for a minute"* are different failures, and only testing showed it.

## Order lifecycle

```
placed ──► shipped ──► delivered
   └─────► cancelled
```

Any other move returns **409 Conflict** with the current status. Check and write are one
conditional `UpdateItem`, so two simultaneous requests can never both win.

## Deploy

```bash
cd template-c-eventbridge
sam build
sam deploy --guided        # stack name "orders-template-c", region il-central-1, your email
```

Confirm the SNS email. Then save the API URL in your shell:

```bash
API=$(aws cloudformation describe-stacks --stack-name orders-template-c --query "Stacks[0].Outputs[?OutputKey=='ApiUrl'].OutputValue" --output text); echo $API
```

## Experiments

```bash
curl -s -X POST "$API/orders" -H 'content-type: application/json' -d '{"item": "book"}'
```

```bash
curl -s -X PATCH "$API/orders/<orderId>" -H 'content-type: application/json' -d '{"status": "shipped"}'
```

| # | Do | Expect |
|---|---|---|
| 1 | `POST` an order | `201` with `version: 1`. S3 `orders/<id>/v1.json`, one invoice. Notifications: nothing |
| 2 | `PATCH` it to `shipped`, then `delivered` | `v2`, `v3` files in S3. Notifications logs `NOTIFY customer`. Accounting: `nothing to bill` |
| 3 | `PATCH` a new order straight to `delivered` | `409` with `"currentStatus": "placed"` |
| 4 | `POST` an order, then `PATCH` it to `cancelled` | The invoice's `invoiceStatus` becomes `void` |
| 5 | **The dual-write test.** Remove the `events:PutEvents` statement from `StreamToBusFunction` in `template.yaml`, `sam deploy`, `POST` 2 orders, wait 5 minutes, restore it, `sam deploy` | While broken: orders are saved, the forwarder logs `AccessDenied` again and again, accounting works, and `StreamToBusBehindAlarm` emails you. After the fix: both orders arrive in S3. In B these events were gone forever |
| 6 | `POST` `{"item": "x", "fail": true}`, then `POST` a normal order | The poison order fails 3× → accounting FIFO DLQ → email. The normal order is invoiced right away: its group is not blocked |
| 7 | Run the POST 30 times quickly in a loop | Some return `429 Too Many Requests`: the throttle protects your bill |

## Delete everything

```bash
aws s3 rm "s3://$(aws cloudformation describe-stacks --stack-name orders-template-c --query "Stacks[0].Outputs[?OutputKey=='AnalyticsBucketName'].OutputValue" --output text)" --recursive
```

```bash
sam delete --stack-name orders-template-c
```

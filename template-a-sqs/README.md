# Template A: one-to-one async messaging with SQS

The same system you built by hand in the console, now as code.

## My design (drawn first)

![Hand-drawn design](docs/design.webp)

Hand-drawn before building: push into the queue, the Lambda service pulls, failures go to the DLQ, and CloudWatch alerts by email through SNS.

## As built

```mermaid
flowchart LR
    P[Producer Lambda<br/>manual invoke] -- SendMessage --> Q[(orders queue<br/>visibility 60s)]
    Q -- "Lambda service polls<br/>batch ≤ 10, window 10s" --> C[Consumer Lambda<br/>timeout 10s]
    C -. "success: delete<br/>failure: visible again after 60s" .-> Q
    Q -- "after 3 failed receives" --> D[(orders DLQ<br/>14 days)]
    D -- "metric: messages visible" --> A[CloudWatch alarm<br/>DLQ > 0]
    A --> T[SNS topic] --> E[email]
```

## Key settings, and why

| Setting | Value | Why |
|---|---|---|
| Consumer timeout | 10s | The work is tiny; a short timeout surfaces hangs quickly |
| Queue visibility timeout | 60s | AWS guidance: ≥ 6× function timeout, so a message never reappears while still being processed |
| `maxReceiveCount` | 3 | Time to reach the DLQ ≈ 60s × 3 ≈ 3 min |
| DLQ retention | 14 days | Maximum; humans need time to investigate |
| Batch size | 10 | Efficient, made safe by partial batch responses ([ADR 0002](../docs/adr/0002-partial-batch-responses.md)) |
| Batching window | 10s | Without it, the poller invokes with whatever SQS returns immediately (often 1-2 messages). Trade-off: fuller batches vs up to 10s extra latency |
| Log retention | 7 days | Log groups are declared in the template so `sam delete` removes them |
| Producer IAM | `sqs:SendMessage` on this queue only | Least privilege (the policy you were missing in the console) |

### What's different from the console version

1. **Batch size 10 + a 10s batching window + `ReportBatchItemFailures`**, so one poison message no longer causes the other good messages in its batch to be retried.
2. **The consumer catches errors per message** and returns the failed ids instead of raising.
3. **Log groups have retention** and are deleted with the stack.
4. **IAM is generated** from `SQSSendMessagePolicy`, and the SQS event source adds the poller permissions automatically.

## Deploy

```bash
cd template-a-sqs
sam build
sam deploy --guided        # first time: stack name "orders-template-a", your region, your email
```

`--guided` saves your answers to `samconfig.toml` (gitignored). After that, use plain `sam deploy`.
**Confirm the SNS subscription email**, or alarms never reach you.

## Experiments

Send orders:

```bash
sam remote invoke ProducerFunction --stack-name orders-template-a --event-file events/happy.json
```

Watch the consumer (keep this open in a second terminal):

```bash
sam logs -n ConsumerFunction --stack-name orders-template-a --tail
```

| # | Do | Expect |
|---|---|---|
| 1 | Invoke with `events/happy.json` | `Processing order … (receive #1)` then `Done` |
| 2 | Disable the trigger (Lambda console → Configuration → Triggers), invoke 5×, re-enable | Messages pile up in the queue, then drain. The producer never noticed |
| 3 | Invoke with `events/poison.json` | Receive #1, #2, #3 about 60s apart → DLQ → alarm email (~10 min) |
| 4 | Invoke `poison.json` once, then `happy.json` 9× right after | **New:** find the RequestId with several `Processing` lines including the poison order. Only the poison order comes back as receive #2 and #3 |
| 5 | Invoke with `events/slow.json` | `Task timed out after 10 seconds` ×3 → DLQ. Note: a timeout fails the **whole batch**; partial responses can't help |
| 6 | Change the consumer `Timeout: 10` to `90` in `template.yaml` and run `sam deploy` | **Predict first.** Result: the deploy **succeeds**. AWS only validates the timeout when the trigger is created or updated, not when the function changes. `tests/test_template.py` now fails CI on this, so revert after the experiment |

**Redrive after a fix:** SQS console → orders DLQ → *Start DLQ redrive*. If you don't fix the bug first, the message just fails again.

## Delete everything

```bash
sam delete --stack-name orders-template-a
```

Then check: SQS, Lambda and CloudWatch Logs in your region should show no `orders-template-a-*` resources.

## Questions to answer before Template B

1. Experiment 4 still processes each good message *at least* once. When could one be processed twice anyway?
2. An analytics team and an accounting team both need every order. Why can't they both consume from this queue?
3. The producer calls `SendMessage` after building the order. In B we will also save the order to DynamoDB. What happens if the Lambda crashes between the save and the send?

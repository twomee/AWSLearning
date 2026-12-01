# AWS Learning: messaging patterns with SQS, SNS and EventBridge

Hands-on labs that build the same e-commerce "order" system three times, each adding more AWS
services and more real-world concerns. Every lab is an [AWS SAM](https://docs.aws.amazon.com/serverless-application-model/)
template you can deploy, break on purpose, and delete with one command.

| Lab | Pattern | Services | Status |
|---|---|---|---|
| [A - SQS](template-a-sqs/) | One-to-one async, back pressure, retries, DLQ | Lambda, SQS, CloudWatch, SNS (alerts) | Done |
| [B - Fan-out](template-b-fanout/) | One-to-many: one order event, many subscribers | + SNS topic -> SQS queues, DynamoDB, S3, CloudWatch Logs | Done |
| [C - Event-driven](template-c-eventbridge/) | Real entry point, event routing, dual-write fix, FIFO ordering | + API Gateway, DynamoDB Streams, EventBridge, SQS FIFO | Done |

## The designs

Each lab started as a hand drawing, made before any code was written.

### A - SQS: one producer, one consumer
![Template A design](template-a-sqs/docs/design.webp)

### B - SNS fan-out: one event, three subscribers
![Template B design](template-b-fanout/docs/design.png)

### C - Event-driven: events come from the database
![Template C design](template-c-eventbridge/docs/design.webp)

## When to use what (the short version)

| | SQS | SNS | EventBridge |
|---|---|---|---|
| Shape | One-to-one (a queue) | One-to-many (pub/sub fan-out) | One-to-many with routing rules |
| Holds messages? | Yes, until consumed (up to 14 days) | No, delivers and forgets | No, delivers and forgets |
| Strength | Back pressure, retries, ordering (FIFO) | Huge fan-out, high throughput | AWS service events, SaaS integrations, content filtering |
| Watch out for | At-least-once delivery: consumers must be idempotent | Put SQS in front of subscribers or messages can be lost | Max 5 targets per rule |

## Prerequisites

- An AWS account with an admin user (not root), MFA, and a budget alert
- [AWS CLI v2](https://docs.aws.amazon.com/cli/latest/userguide/getting-started-install.html), configured with `aws configure`
- [AWS SAM CLI](https://docs.aws.amazon.com/serverless-application-model/latest/developerguide/install-sam-cli.html)
- [uv](https://docs.astral.sh/uv/) (Python tooling) and Python 3.12

Check:

```bash
aws sts get-caller-identity   # must show your admin user, not root
sam --version
```

## Developer workflow

```bash
uv sync                        # install dev tools (pytest, ruff, cfn-lint, pre-commit)
uv run pre-commit install      # lint + format + secret scan before every commit
uv run pytest --cov            # unit tests with coverage
uv run ruff check . && uv run ruff format --check .
uv run cfn-lint "template-*/template.yaml"
```

CI (GitHub Actions) runs lint, tests with an 80% coverage gate, `sam validate` + `sam build`,
a gitleaks secret scan and a pip-audit dependency scan on every PR, on push to `main`, and weekly.
Dependabot opens weekly update PRs for Python dependencies and GitHub Actions.

## Repository layout

```
template-a-sqs/          one lab = one SAM app
  template.yaml          infrastructure
  src/<function>/        Lambda code, one folder per function
  tests/                 unit tests
  events/                sample invoke payloads
  README.md              diagram, design decisions, experiments
template-b-fanout/       (same layout)
template-c-eventbridge/  (same layout)
docs/adr/                architecture decision records
```

## Decisions

- [ADR 0001 - Use AWS SAM for infrastructure as code](docs/adr/0001-use-aws-sam.md)
- [ADR 0002 - Partial batch responses for SQS consumers](docs/adr/0002-partial-batch-responses.md)
- [ADR 0003 - SNS -> SQS fan-out with a queue per subscriber](docs/adr/0003-sns-sqs-fan-out.md)
- [ADR 0004 - API Gateway HTTP API as the entry point](docs/adr/0004-api-gateway-http-api.md)
- [ADR 0005 - Produce events from DynamoDB Streams](docs/adr/0005-events-from-dynamodb-streams.md)

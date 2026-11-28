# ADR 0001: Use AWS SAM for infrastructure as code

- Status: Accepted
- Date: 2026-11-28

## Context

The labs exist to learn AWS messaging services. The infrastructure must be repeatable,
reviewable in Git, and removable with one command so nothing is left running and billing.

## Options considered

| Option | Pros | Cons |
|---|---|---|
| Console (click-ops) | Fastest first contact, visual | Not repeatable or reviewable, easy to forget resources |
| **AWS SAM** | AWS-native, each resource maps 1:1 to a service; shortcuts for Lambda + event sources; `sam delete` | AWS only; YAML gets long for big systems |
| Terraform | Industry standard, multi-cloud | Extra concepts to learn (state, providers) before learning AWS itself |
| AWS CDK | Real programming language, reusable constructs | Hides the raw resources - bad while learning what they are |

## Decision

Use AWS SAM. The labs were first built by hand in the console, then rebuilt in SAM so every
resource in `template.yaml` is one the learner has already seen.

## Consequences

- Infra is reviewed in PRs like code, validated in CI with `sam validate --lint` and `cfn-lint`.
- Switching to Terraform later means rewriting templates, which is an acceptable cost for a learning repo
  and a useful exercise in itself.

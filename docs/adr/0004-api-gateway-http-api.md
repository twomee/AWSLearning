# ADR 0004: API Gateway HTTP API as the entry point

- Status: Accepted
- Date: 2026-12-01

## Context

Template C needs a real HTTPS entry point for `POST /orders` and `PATCH /orders/{id}`, backed
by one Lambda. Traffic is tiny and bursty (a learner with curl).

## Options considered

Prices are approximate us-east-1 list prices; other regions cost somewhat more.

| Option | Cost model | Pros | Cons |
|---|---|---|---|
| **API Gateway HTTP API** | ~$1 per million requests, nothing when idle | Cheapest, simple, JWT authorizers, throttling | Fewer features than REST (no API keys/usage plans, no request validation, no WAF) |
| API Gateway REST API | ~$3.50 per million requests | Usage plans, API keys, request validation, WAF, caching | 3.5x the price; more configuration |
| Application Load Balancer | ~$16+/month fixed (hourly + LCUs), even with zero traffic | Best for steady high traffic and containers; WAF | Pays for itself only at sustained volume; no per-route throttling |
| Lambda function URL | Free (pay only for Lambda) | One line of config | One function, no routing, no throttling |

## Decision

HTTP API: zero idle cost, real routing, and per-route throttling (5 req/s, burst 10).

## Consequences

- **No authentication** in this lab, so anyone with the URL can create orders. Throttling caps
  the damage and the bill. A real system would add a JWT authorizer (Cognito/Auth0) or IAM auth.
- If we later need API keys per customer or request validation at the edge, we move to a REST API.
- At sustained high traffic (tens of millions of requests a month) an ALB becomes cheaper.

# Security

This document describes what signal-radar protects, where its trust boundaries are, which controls enforce them and how to report a vulnerability.

## Assets

| Asset | Where it lives | Why it matters |
|---|---|---|
| Tenant data: watches, rules, signals, audit log | PostgreSQL, Kafka topics, MinIO archive | one tenant must never read or change another tenant's data |
| API keys and sessions | hashed keys in PostgreSQL, sealed session cookies | they act as the user |
| Webhook rule secrets | encrypted at rest with the storage key | they let a receiver trust a delivery |
| Platform secrets: database, Kafka, Redis, MinIO and OIDC credentials, sealing keys | environment or mounted files per executable | they unlock every other asset |

## Trust boundaries

1. **Internet to `radar-api`** - browsers, API clients and the live WebSocket. Everything is untrusted input.
2. **Internet to `radar-ingest`** - public sources (Bluesky Jetstream, Hacker News, GitHub, RSS and Atom feeds). Bodies are untrusted.
3. **`radar-enrich` to the classifier** - responses are untrusted.
4. **`radar-alert` to webhook destinations** - destinations are chosen by tenants and may point anywhere.
5. **Between executables and dependencies** - mutual TLS and per-executable credentials; a compromised executable reaches only its own schema, topics and keys.

## Controls

| Threat | Control | Rule | Proof |
|---|---|---|---|
| Unauthenticated access | every `/v1` route is wrapped by the authenticator; only `/v1/live` probing and the site pages are public | WEB-4, SEC-3 | `TestNewRouter_EveryRouteAuthenticated` |
| Cross-tenant reads | every statement runs under `radar.tenant_id` with row-level security | IDX-5 | `TestE2E_TenantIsolation` |
| Brute force and floods | token bucket per key, user and address, separate login limit, local fallback when Redis fails | SEC-1, SEC-2 | `TestE2E_RateLimit`, `TestLimiter_TakeToken_FallbackWhenDown` |
| Oversized or malformed input | byte limits and strict JSON decoding at every edge; fuzzed parsers | SEC-3 | `FuzzParseQuery`, `FuzzDecodeJetstreamEvent`, `FuzzParseFeed`, `FuzzOpenSession` |
| Injection | parameterized SQL, `tsquery` built from parsed terms, escaped HTML, validated webhook headers | SEC-3 | `TestParseQuery_*`, template tests |
| SSRF through webhooks | blocked ranges checked at creation and again on the resolved address at delivery, redirects not followed | ALR-2 | `TestIsBlockedAddress`, `TestE2E_WebhookDelivery` |
| Secret disclosure | secrets come from the environment or mounted files, the logger redacts sensitive keys, no secret reaches process output | SEC-4, SEC-9 | `TestE2E_NoSecretInLogs`, gitleaks |
| Slow or hostile upstreams | dial, handshake, header and total timeouts; bodies read with a limit | SEC-5 | `TestNewClient_Timeouts` |
| Session theft and CSRF | sealed `Secure`, `HttpOnly`, `SameSite=Lax` cookies, CSRF token on every form, strict security headers | WEB-4 | `TestSetSecurityHeaders_Present`, sign-in tests |
| Lateral movement | per-executable credentials and grants, NetworkPolicies deny by default | SEC-7, SEC-11 | `TestE2E_LeastPrivilege`, `env/k8s/base/networkpolicy.yaml` |
| Container escape | distroless non-root images, read-only root filesystem, dropped capabilities, `RuntimeDefault` seccomp | SEC-6 | `env/k8s/base/*/deployment.yaml`, Trivy config scan |
| Vulnerable dependencies | `go.sum`, digest-pinned images and actions, `govulncheck` and Trivy gates, SBOM on releases | SEC-8, SEC-12 | `.github/workflows/ci.yml`, `.github/workflows/release.yml` |

## Verifying webhook deliveries

Each delivery carries `Radar-Signature: t=<unix seconds>,v1=<hex HMAC-SHA256 of "<t>.<body>">` signed with the rule secret. A receiver should:

1. recompute the HMAC over `<t>.<raw body>` and compare it in constant time;
2. reject the delivery when `t` is more than 5 minutes away from its own clock, which stops replays;
3. use `Radar-Delivery-ID` to drop duplicates, since deliveries are retried.

## Reporting a vulnerability

Please do not open a public issue. Use GitHub's private vulnerability reporting on this repository (Security tab, "Report a vulnerability") with the affected version, the steps to reproduce and the impact you observed. You will get an answer within 7 days, and a fix or mitigation plan within 30 days for confirmed issues.

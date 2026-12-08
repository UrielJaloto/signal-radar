# signal-radar

Real-time signal monitoring for public developer channels: keyword watches over Bluesky, Hacker News, GitHub and feeds, classified by a pluggable LLM, with alerts and a live dashboard.

[![Go](https://img.shields.io/badge/go-1.27-00ADD8)](go.mod)
[![CI](https://github.com/UrielJaloto/signal-radar/actions/workflows/ci.yml/badge.svg)](.github/workflows/ci.yml)
[![License](https://img.shields.io/badge/license-Apache%202.0-blue)](LICENSE)

![Live feed of a watch, with source, sentiment and topics set by the classifier](docs/images/dashboard.png)

## Highlights

- 2 million synthetic signals emitted at 100,000 per second, indexed and verified row by row through the API in 22 seconds, with every expected webhook delivered once.
- 2 hour run against live sources: 322,000 signals ingested, producer p99 under 25 ms in every sample, no restart, flat memory on every executable.
- One hour of raw traffic (155 085 records in 228 objects) replayed from the object store with no corrupt object and no duplicate in the index.
- Classifier outage of 5 minutes: the circuit breaker opened, the enrich consumer paused its partitions and drained the backlog to zero after recovery.
- A local 4B model (Qwen3 4B, Q4_K_M) on an 8 GB laptop GPU classifies the matched signals of a live run, and every alert reached a local HTTPS receiver with a valid signature.

## Platforms

Container images for linux/amd64 and linux/arm64. Binaries for linux, macOS and Windows on amd64 and arm64. The code has no OS-specific branch; paths, signals and TLS go through the standard library.

## Architecture

```mermaid
flowchart LR
    sources[Bluesky Jetstream<br>Hacker News<br>GitHub<br>RSS and Atom] --> ingest[radar-ingest]
    ingest --> raw[(signals.raw)]
    raw --> match[radar-match]
    raw --> archive[radar-archive]
    archive --> minio[(object store)]
    match --> matched[(signals.matched)]
    match --> spikes[(trends.spikes)]
    matched --> enrich[radar-enrich]
    enrich <--> llm[classifier<br>OpenAI or Anthropic protocol]
    enrich --> enriched[(signals.enriched)]
    enriched --> index[radar-index]
    enriched --> alert[radar-alert]
    enriched --> api[radar-api]
    spikes --> alert
    index --> pg[(PostgreSQL)]
    api --> pg
    api --> catalog[(catalog.watches<br>catalog.alert-rules)]
    catalog --> match
    catalog --> alert
    alert --> hooks[signed HTTPS webhooks]
    api --> browser[dashboard and REST API]
```

Eight executables share one module. Each owns its database schema, its Kafka credentials and its Redis key prefix; nothing reads another service's storage.

## Main flow

```mermaid
sequenceDiagram
    participant J as Jetstream
    participant I as radar-ingest
    participant M as radar-match
    participant E as radar-enrich
    participant X as radar-index
    participant A as radar-alert
    participant D as dashboard
    J->>I: post
    I->>M: signals.raw (normalized, fingerprinted)
    M->>E: signals.matched (every tenant that matched)
    E->>E: cached classification or one classifier call per fingerprint
    E->>X: signals.enriched (one record per tenant)
    E->>A: signals.enriched
    E->>D: signals.enriched over WebSocket
    X->>X: insert on conflict do nothing
    A->>A: evaluate rules, one delivery per rule and signal
```

## Performance

Measured on one laptop (Docker Desktop on Windows, stores capped at 4 GB in total) with the load generator in `packages/loadgen`, which replaces the Jetstream source and the classifier with local fakes and checks each tenant's indexed signals and webhooks through the public API.

| Run | Emit rate | Result |
|---|---|---|
| 2M signals, 1 tenant | 99,970 per second | all rows and webhooks verified 22.0 s after the first emit |
| 2M signals at 20,000 per second, 50 tenants with 20 watches each | 20,000 per second | 1M index rows verified in 7 min 34 s |

![Grafana pipeline dashboard during the live run](docs/images/pipeline-grafana.png)

```sh
docker compose -f env/load.compose.yaml up -d --wait
cd packages/loadgen && go run . run -signals 2000000 -rate 20000 -tenants 50 -watches 20
```

## Testing

| Suite | What it proves | Command |
|---|---|---|
| Unit | domain rules, services and adapters in isolation, plus the dependency order of the packages | `go test -race ./...` |
| Integration | every adapter against the real Kafka, PostgreSQL, Redis, MinIO and Keycloak | `go test -race -tags integration ./internal/infrastructure/... ./internal/presentation/...` |
| E2E | the whole pipeline through the public API: isolation, scopes, rate limits, webhooks, replay, dead letters | `go test -race -tags integration -skip '^TestChaos_' ./internal/test/e2e/...` |
| Chaos | no lost or duplicated signal when Kafka, PostgreSQL or the classifier stop, or every executable gets SIGTERM | `go test -race -tags integration -run '^TestChaos_' ./internal/test/e2e/...` |
| Contract | every REST operation matches `docs/openapi.json` | part of unit and E2E |
| Kubernetes | the kind deployment comes up and serves a smoke flow | `go test -tags kubernetes -run KubernetesSmoke ./internal/test/e2e/` |

## Quickstart

Requirements: Docker, Terraform, Go 1.27.

```sh
terraform -chdir=env/terraform/secrets init
terraform -chdir=env/terraform/secrets apply
mkdir -p env/models
curl -L -o env/models/model.gguf https://huggingface.co/Qwen/Qwen3-4B-GGUF/resolve/main/Qwen3-4B-Q4_K_M.gguf
docker compose -f env/compose.yaml --profile app --profile observability up -d --wait
```

With an NVIDIA GPU add `-f env/gpu.compose.yaml`. The dashboard listens on http://localhost:8080 and Grafana on http://localhost:3000.

On kind, the Kubernetes row of the Testing table creates the cluster and deploys the manifests of `env/k8s`.

## API

The contract is [docs/openapi.json](docs/openapi.json). Every call takes a session cookie or an API key:

```sh
curl -H "Authorization: ApiKey $RADAR_API_KEY" "http://localhost:8080/v1/signals?q=kubernetes"
```

## Recipe: a remote Go job search

The same pipeline becomes a job radar through configuration alone. Sources for `radar-ingest`:

```sh
RADAR_SOURCES=bluesky,hackernews,feed,document,issue,thread,mastodon
RADAR_FEED_URLS=https://golang.cafe/rss,https://weworkremotely.com/categories/remote-back-end-programming-jobs.rss,https://himalayas.app/jobs/rss
RADAR_DOCUMENT_TARGETS=greenhouse:<company>,lever:<company>,ashby:<company>,workable:<company>
RADAR_ISSUE_REPOSITORIES=<owner>/<repository>#<label>
RADAR_THREAD_SELECTORS=whoishiring:^Ask HN: Who is hiring\?
RADAR_MASTODON_TAGS=mastodon.social#gojobs,mastodon.social#golang
```

Folding for `radar-index`, so one posting seen on two boards is one signal:

```sh
RADAR_CONTENT_KEY_STOP_WORDS=inc,ltd,llc,gmbh,remote,senior,junior
```

One watch through the API, with the Bluesky hiring phrases as a second watch:

```sh
curl -X POST -H "Authorization: ApiKey $RADAR_API_KEY" -H "Content-Type: application/json" http://localhost:8080/v1/watches \
  -d '{"name":"go remote","query":"(go OR golang) (backend OR \"back-end\" OR platform OR infrastructure) (remote OR remoto OR latam OR worldwide) -(\"us only\" OR \"on-site\" OR onsite)"}'
curl -X POST -H "Authorization: ApiKey $RADAR_API_KEY" -H "Content-Type: application/json" http://localhost:8080/v1/watches \
  -d '{"name":"go hiring","query":"(\"hiring\" golang) OR (\"we are hiring\" go)","sources":["bluesky"]}'
```

The weekly export keeps the cursor between runs and lists only what was not triaged yet:

```sh
curl -D headers.txt -H "Authorization: ApiKey $RADAR_API_KEY" "http://localhost:8080/v1/watches/<id>/export?format=csv&since=$CURSOR" > week.csv
CURSOR=$(grep -i '^Radar-Next-Cursor' headers.txt | cut -d' ' -f2 | tr -d '\r')
curl -X PATCH -H "Authorization: ApiKey $RADAR_API_KEY" -H "Content-Type: application/json" "http://localhost:8080/v1/signals/<id>" -d '{"status":"done"}'
```

Left out on purpose: LinkedIn, Indeed and Glassdoor forbid automated reading in their terms; X has no free read API; Workday career sites have no public board format; Discord and Slack communities are closed to bots without an invitation.

## Observability

Prometheus scrapes every executable. Grafana ships three dashboards (pipeline, classifier, security), and four alert rules cover consumer lag, an open breaker, the error rate and dead letters. Traces go through OpenTelemetry to Jaeger, and the trace context travels in a Kafka header from ingest to delivery.

## Security

Summary of [docs/security.md](docs/security.md): mTLS between services, TLS 1.3 to every store, OIDC login with PKCE, CSRF on every form, scoped and revocable API keys, tenant isolation checked on every query, webhook destinations restricted to public HTTPS hosts and checked again at dial time, HMAC signed deliveries, secrets only from files or the environment, and a logger that redacts them.

## Design decisions

- Kafka between stages, so a slow stage builds lag instead of failing the one before it.
- Keyword match before the LLM, so the classifier only sees signals some tenant asked for.
- One schema and one set of credentials per service, so a compromised executable reaches only its own data.
- mTLS between services, so the network is not trusted.
- KEDA scales on consumer lag, the signal that measures the backlog.
- Cursor plus dedup for exactly-once effects: offsets are committed after the effect, and every effect is idempotent by fingerprint.
- Pluggable classifier protocols (OpenAI and Anthropic), so a local model and a hosted one are a configuration change.

## Tech stack

Go, Kafka (franz-go), PostgreSQL (pgx), Redis, MinIO, Keycloak, llama.cpp, Prometheus, Grafana, OpenTelemetry, Jaeger, Docker Compose, Kubernetes with KEDA, Terraform.

## Project layout

```
cmd/            one main package per executable
internal/       domain, services, infrastructure and presentation layers
docs/           OpenAPI contract, event schemas, security review
env/            Compose, Kubernetes, Terraform, Prometheus and Grafana
packages/       load generator, kept out of the production module
```

## License

[Apache 2.0](LICENSE)

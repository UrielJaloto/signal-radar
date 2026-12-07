# Event formats

Every Kafka record value is a message of the package `radar.events.v1` ([events.proto](proto/radar/events/v1/events.proto)) encoded as JSON with `protojson`, using the field names of the proto file. Producers encode with `UseProtoNames: true`; consumers decode with `DiscardUnknown: true`. Timestamps are RFC 3339 strings in UTC with nanoseconds when present.

The generated Go types live in `internal/contract/radar/events/v1`. After changing the proto file, run:

```
buf lint docs/proto
buf generate docs/proto --template docs/proto/buf.gen.yaml
```

## Compatibility

- Fields are only added. A consumer ignores fields it does not know.
- `version` changes only on a breaking change. A consumer that reads a version it does not know skips the record, increments `radar_records_skipped_total{reason="unsupported_version"}` and logs the topic, partition and offset. radar-enrich sends such a record to `signals.matched.dlq` instead of skipping it.
- A record that fails 5 times with an error that is not an outage is skipped the same way with reason `poison`. An outage is an error whose `Unavailable() bool` is true, `enrichment.ErrClassifierUnavailable` or `enrichment.ErrClassificationInProgress`; it pauses the partition and never skips a record. One bad record never stops a partition or crashes a pod.
- Every change to the proto file passes `buf breaking` against `main` (rule set `FILE`).

## Headers

| Header | Topics | Value |
|---|---|---|
| `traceparent` | all | W3C trace context of the producer span |
| `replayed` | `signals.raw` | `true` when radar-archive replays the record from the object store |
| `outbox-id` | `catalog.watches`, `catalog.alert-rules` | decimal id of the outbox row; a consumer ignores a record whose id is lower than the one it holds for the key |
| `error` | `signals.matched.dlq` | message of the last error |
| `attempts` | `signals.matched.dlq` | number of attempts before the record was moved |

## signals.raw

12 partitions, 72 h retention. Key `<source>:<external id>`. Message `RawSignal`. Produced by radar-ingest and by radar-archive on replay; consumed by radar-match and radar-archive.

```json
{
  "version": 1,
  "source": "bluesky",
  "external_id": "did:plc:abc123/3k2xyz",
  "fingerprint": "5f2b8c0e9d1a4b7c6e3f2a1b0c9d8e7f6a5b4c3d2e1f0a9b8c7d6e5f4a3b2c1d",
  "url": "https://bsky.app/profile/did:plc:abc123/post/3k2xyz",
  "author_handle": "gopher.bsky.social",
  "language": "en",
  "text": "We are hiring a Go backend engineer, remote in Brazil.",
  "published_at": "2026-11-19T14:03:21.123456789Z",
  "received_at": "2026-11-19T14:03:22.000000001Z"
}
```

`kind` is `published` for a new item and `withdrawn` when a source no longer carries an item it published before (a closed issue, a posting gone from its board twice in a row); a withdrawal carries only `source`, `external_id`, `fingerprint`, `published_at` (the withdrawal time) and `received_at`.

`attributes` is an optional map of at most 16 entries (key `^[a-z][a-z_]{0,31}$`, value at most 512 characters) that structured sources fill with `organization`, `title` and `location`:

```json
{
  "version": 1,
  "source": "document",
  "external_id": "greenhouse:acme:4001",
  "fingerprint": "9c1d2e3f4a5b6c7d8e9f0a1b2c3d4e5f6a7b8c9d0e1f2a3b4c5d6e7f8a9b0c1d",
  "url": "https://boards.greenhouse.io/acme/jobs/4001",
  "text": "Acme Labs
Backend Engineer (Go)
Remote

Build Kafka pipelines",
  "published_at": "2026-11-19T12:30:00Z",
  "received_at": "2026-11-19T12:31:04Z",
  "attributes": {"organization": "Acme Labs", "title": "Backend Engineer (Go)", "location": "Remote"}
}
```

## signals.matched

12 partitions, 72 h retention. Key `<fingerprint>`. Message `MatchedSignal`, one record per signal with the match of every tenant. Produced by radar-match; consumed by radar-enrich.

```json
{
  "version": 1,
  "signal": {
    "version": 1,
    "source": "hackernews",
    "external_id": "42424242",
    "fingerprint": "0a1b2c3d4e5f60718293a4b5c6d7e8f90a1b2c3d4e5f60718293a4b5c6d7e8f9",
    "url": "https://news.ycombinator.com/item?id=42424242",
    "author_handle": "pg",
    "language": "en",
    "text": "Show HN: a Kafka client written in Go",
    "published_at": "2026-11-19T14:05:00Z",
    "received_at": "2026-11-19T14:05:02.5Z"
  },
  "matches": [
    {"tenant_id": "0193a1b2-0000-7000-8000-000000000001", "watch_ids": ["0193a1b2-0000-7000-8000-0000000000a1"]},
    {"tenant_id": "0193a1b2-0000-7000-8000-000000000002", "watch_ids": ["0193a1b2-0000-7000-8000-0000000000b1", "0193a1b2-0000-7000-8000-0000000000b2"]}
  ],
  "matched_at": "2026-11-19T14:05:03Z"
}
```

## signals.matched.dlq

3 partitions, 14 days retention. Same key and message as `signals.matched`, plus the headers `error` and `attempts`. Produced by radar-enrich; replayed by an operator with `radar-enrich replay-dlq`.

## signals.enriched

12 partitions, 7 days retention. Key `<tenant id>:<fingerprint>`. Message `EnrichedSignal`, one record per tenant. Produced by radar-enrich; consumed by radar-index, radar-alert and radar-api.

```json
{
  "version": 1,
  "tenant_id": "0193a1b2-0000-7000-8000-000000000001",
  "watch_ids": ["0193a1b2-0000-7000-8000-0000000000a1"],
  "signal": {
    "version": 1,
    "source": "github",
    "external_id": "38123456789",
    "fingerprint": "9f8e7d6c5b4a39281706f5e4d3c2b1a09f8e7d6c5b4a39281706f5e4d3c2b1a0",
    "url": "https://github.com/acme/radar/issues/12",
    "author_handle": "octocat",
    "language": "en",
    "text": "Add retries to the webhook client",
    "published_at": "2026-11-19T14:06:00Z",
    "received_at": "2026-11-19T14:06:01Z"
  },
  "matched_at": "2026-11-19T14:06:02Z",
  "classification": {
    "topics": ["go", "webhooks"],
    "sentiment": "neutral",
    "is_job_posting": false,
    "summary": "Feature request to retry failed webhook calls.",
    "language": "en"
  },
  "classified_at": "2026-11-19T14:06:04Z",
  "classifier": "openai/qwen2.5-7b-instruct"
}
```

## catalog.watches

3 partitions, compacted. Key `<tenant id>:<watch id>`. Message `WatchChange`; a deletion is a tombstone (null value). Produced by the outbox relay of radar-api; read from the start by every radar-match replica, without a consumer group.

```json
{
  "version": 1,
  "tenant_id": "0193a1b2-0000-7000-8000-000000000001",
  "watch_id": "0193a1b2-0000-7000-8000-0000000000a1",
  "name": "Go jobs",
  "query": "golang AND (job OR hiring)",
  "sources": ["bluesky", "hackernews"],
  "languages": ["en", "pt"],
  "is_enabled": true,
  "changed_at": "2026-11-19T13:00:00Z"
}
```

## catalog.alert-rules

3 partitions, compacted. Key `<tenant id>:<rule id>`. Message `RuleChange`; a deletion is a tombstone. `secret_ciphertext` is the signing secret encrypted with the alerting key (ALR-6), base64 in JSON. Produced by the outbox relay of radar-api; read from the start by every radar-alert replica, without a consumer group.

```json
{
  "version": 1,
  "tenant_id": "0193a1b2-0000-7000-8000-000000000001",
  "rule_id": "0193a1b2-0000-7000-8000-0000000000c1",
  "watch_id": "0193a1b2-0000-7000-8000-0000000000a1",
  "kind": "match",
  "destination": "https://hooks.example.com/radar",
  "filters": {"is_job_posting_only": true, "sentiment": "positive", "topic": "go"},
  "is_enabled": true,
  "secret_ciphertext": "BASE64_SEALED_SECRET",
  "changed_at": "2026-11-19T13:10:00Z"
}
```

## alerting.rule-failures

3 partitions, 7 days retention. Key `<tenant id>:<rule id>`. Message `RuleFailure`. Produced by radar-alert when a rule's deliveries keep failing; consumed by radar-api, which disables the rule.

```json
{
  "version": 1,
  "tenant_id": "0193a1b2-0000-7000-8000-000000000001",
  "rule_id": "0193a1b2-0000-7000-8000-0000000000c1",
  "reported_at": "2026-11-19T15:00:00Z"
}
```

## trends.spikes

3 partitions, 7 days retention. Key `<tenant id>:<watch id>`. Message `Spike`. Produced by radar-match; consumed by radar-alert.

```json
{
  "version": 1,
  "tenant_id": "0193a1b2-0000-7000-8000-000000000001",
  "watch_id": "0193a1b2-0000-7000-8000-0000000000a1",
  "hour": "2026-11-19T14:00:00Z",
  "recent_count": 42,
  "baseline_average": 9.5,
  "detected_at": "2026-11-19T14:59:00Z"
}
```

## catalog.targets

3 partitions, compacted. Key `<format>:<reference>`. Message `TargetChange`; a deletion is a tombstone (null value). radar-match publishes the candidates it finds in raw signals, radar-ingest publishes probe results and health, and radar-api publishes the edits of an administrator. Read from the start by radar-match, radar-ingest and radar-api, without a consumer group. Timestamps that never happened are left out.

```json
{
  "version": 1,
  "format": "greenhouse",
  "reference": "acme",
  "origin": "discovered",
  "state": "active",
  "changed_at": "2026-11-19T13:00:00Z",
  "last_success_at": "2026-11-19T14:00:00Z",
  "consecutive_failures": 0,
  "items": 12
}
```

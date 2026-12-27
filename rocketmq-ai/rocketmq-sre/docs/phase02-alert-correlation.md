# Phase 02 Alert Correlation and Notification

P2-04 turns authenticated alert-like inputs into durable, tenant-scoped
Incidents. The implementation remains an operations metadata plane: it can
record alerts, notes, ownership, topology and notifications, but it cannot
change RocketMQ resources.

## Ingestion surface

The public Control Plane exposes these authenticated endpoints:

| Endpoint | Purpose | Request bound |
| --- | --- | ---: |
| `POST /v1/integrations/alertmanager/events` | Alertmanager webhook v4 | 256 KiB, 1–128 alerts |
| `POST /v1/integrations/events` | Kubernetes, health, operator, inspection, deployment and synthetic events | 64 KiB |
| `POST /v1/integrations/webhook/test` | Queue one existing notification target test | 16 KiB |
| `GET /v1/incidents/{id}/timeline` | Read the append-only incident timeline | repository bounded |
| `POST /v1/incidents/{id}/notes` | Add a bounded, sanitized operator note | default JSON bound and 2,048 characters |
| `GET /v1/incidents/{id}/topology` | Read the bounded impact graph | 128 nodes, 256 edges |
| `GET /v1/clusters/{id}/health` | Read active incident health | one cluster |

The normal JWT tenant and cluster authorization runs before ingestion. The
Alertmanager payload must use webhook version `4`; labels, annotations,
identifiers, timestamps and collection sizes are validated before conversion
to `AlertEvent`. Credential-like label names, message bodies, control
characters and unbounded text are rejected. Arbitrary Alertmanager annotation
bodies are not copied into notifications or Incident summaries.

The provider-neutral endpoint accepts every non-Alertmanager `AlertSource`:
`kubernetes_event`, `health_probe`, `operator_query`, `inspection`,
`deployment`, and `synthetic_probe`. All sources are normalized through the
same canonical event builder.

## Deterministic correlation

Each accepted event is sealed with a deterministic source-event identifier,
fingerprint and five-minute window. The first-pass key is:

```text
tenant + cluster + resource kind/key + symptom family + bounded window
```

PostgreSQL advisory transaction locks serialize that key. A duplicate source
event reuses its deterministic occurrence identifier, so webhook or worker
retries cannot inflate `occurrence_count`.

If no exact active Incident exists, the second pass evaluates the current
bounded topology graph. It covers the required RocketMQ paths:

```text
Topic → Queue → Broker → Store
Broker → Controller → Node → Pod
ConsumerGroup → Connection → Broker
```

Candidate selection is stable: exact non-terminal match, nearest topology
match, latest update, then stable Incident identifier. Tenant and cluster are
always part of repository predicates and can never be crossed by topology
correlation.

Severity is monotonic for an active Incident and `last_alert_at` only moves
forward, so an out-of-order event cannot downgrade current state. Deployment,
configuration, certificate and traffic-change Evidence from the preceding
30 minutes is copied into the append-only timeline using deterministic event
identifiers.

Phase 00 terminal-state protection remains intact. If the same fault recurs
after an Incident becomes `resolved` or `escalated`, P2-04 creates a new
Incident and records an immutable `recurrence` relation. It never transitions
the terminal aggregate back to an active state.

## Owner routing

Owner resolution uses this precedence:

1. bounded `owner`, `team`, or `on_call` event label;
2. an active `on_call_owners` exact resource selector;
3. resource-kind wildcard, such as `broker:*`;
4. cluster wildcard `cluster:*`;
5. `unassigned`.

Selectors can be tenant-wide or cluster-specific. `target_ids` associate a
route with configured notification targets. If no selector exists, enabled
tenant/cluster notification targets are used while the Incident remains in
the unassigned queue.

The schema deliberately supports a future CMDB adapter without making the
runtime depend on a CMDB client: an adapter only needs to maintain versioned
`on_call_owners` rows.

## Transactional notification outbox

Incident creation/correlation and notification enqueueing share one database
transaction. The unique delivery key is derived from Incident, target,
severity and alert status. A repeated alert therefore cannot enqueue a second
equivalent delivery.

The worker records the following transport outcomes:

- `signed_webhook`: sends a bounded JSON document containing only delivery
  identifier, Incident identifier, sanitized summary and UI deep link;
- `email` and `pager`: stored targets remain readable. Neither channel has
  a transport adapter. Its first attempt fails with
  `channel_transport_unavailable`, without a delivery time or scheduled retry.

Signed webhooks require HTTPS except for loopback development endpoints, do
not follow redirects, and reject URL credentials. Secrets are referenced as
`env:VARIABLE_NAME`; the database never stores secret material. The worker
claims at most 16 rows and recovers stale claims. Only HTTP 2xx records
receiver acceptance. The timeline binds that observation to the channel,
status code and delivery ID. Human acknowledgement is a separate Incident
action. Redirects and permanent client errors stop immediately. Transport
failures, HTTP 408, 425, 429 and server errors use the same delivery ID and a
bounded schedule, up to four total attempts. The final result is recorded in
the Incident timeline. Existing timeline rows are retained.

### Fair dispatch and shutdown

Each non-overlapping five-second tick owns a round with up to 16 claims.
Set `ROCKETMQ_SRE_NOTIFICATION_CONCURRENCY` to a value from 1 to 4
(default 4) to limit in-flight deliveries per instance. Each free slot
selects the earliest due row per tenant and target. Targets that have
never been served go first, then the least recently served. Retries use
their next attempt time. Ties use stable IDs.

Migration 0080 adds a target service timestamp and a partial unique index
on active leases. The worker locks the target briefly, commits the claim
and only then starts HTTP. A current delivery ID and token are required
to settle or release a claim. The two-minute lease also protects work
interrupted after dispatch. Recovery reuses the delivery ID. Receivers
should deduplicate by this ID when an earlier outcome is unknown.

The Control Plane scheduled task owns and joins every slot. A round has
a 20-second deadline. Admission requires at least 11 seconds remaining
for the eight-second HTTP timeout, two seconds of settlement and one
second of scheduling margin. Graceful shutdown closes admission before
draining in-flight sends. A hard stop leaves unresolved leases recoverable.

Before upgrading, drain all workers that cannot enforce target leases.
Existing in-flight rows block a new claim on the same target until they
finish or expire. Migration 0080 starts a two-minute grace period for
legacy in-flight rows with no claim timestamp. The grace period records
no delivery or receiver acceptance. For rollback, keep the migration and restart
lease-aware workers with concurrency 1. Older workers cannot enforce
this constraint.

## Receiver receipts and delivery-linked acknowledgement

A SignedWebhook receiver can POST a receipt to
`/v1/notifications/deliveries/{delivery_id}/receipts`. Take `delivery_id` and
`incident_id` from the verified outbound notification. Configure the tenant,
cluster and target IDs at the receiver. Authenticate using a receiver service
identity scoped to that tenant and cluster. Send those five UUID fields plus a
receiver-generated `receipt_id`, an RFC 3339 `received_at` and a fresh
`signed_at`. Serialize the JSON once. Compute HMAC-SHA256 with the signing
key used for the delivery over the UTF-8 bytes of
`rocketmq-sre.notification-receipt.v1`, a single LF byte, and those exact
JSON bytes. Send lowercase hex in `X-RocketMQ-SRE-Receipt-Signature: sha256=<hex>`.

The Control Plane allows five minutes of clock skew, checks the enabled target
and original delivery scope, and records the signed receipt independently of the
HTTP response. A receiver can retry with the same receipt ID and original
receive time, signing again with a fresh timestamp. Conflicting reuse returns
HTTP 409. The worker records the signing reference at each claim. Historical
deliveries without that binding have unknown receipt status.

An authorized operator can use **接手事件** on the desktop or POST to
`/v1/notifications/deliveries/{delivery_id}/acknowledgements`. The first
operator to acknowledge the incident retains ownership of that acknowledgement.
The same operator can repeat it for the same delivery. Direct incident
acknowledgement remains available. A later request cannot attach a different
delivery to an existing acknowledgement. Read `signed_received_at` and
`human_acknowledged_at` independently in the scoped notification history.

## Streaming and restart behavior

Every correlation, operator note and notification result is appended to the
durable workflow/event tables. Incident changes are also published through
the existing authenticated `/v1/events/stream` SSE surface. SSE is a progress
hint, not the source of truth: reconnecting clients reload the Incident and
timeline from PostgreSQL.

The following identities make retries and restarts safe:

- canonical alert ID: deterministic from tenant, cluster, source and source event;
- occurrence timeline ID: deterministic from alert and Incident;
- change timeline ID: deterministic from Incident and Evidence/change event;
- notification delivery key: unique per tenant and delivery semantics;
- recurrence relation: unique per tenant, cluster and Incident pair.

## Shadow comparison of occurrence ordering

Migration 0079 adds independent comparison tables. The legacy aggregate
continues to compare `last_sequence` numerically and remains authoritative
for correlation, receipts, notifications and SSE. Shadow results describe
what the new ordering would select. They never trigger these effects.

### Enabling a comparison

No generation is enabled on installation. In an isolated test database,
a database operator can enable one verified source configuration using
bound parameters for the tenant, cluster and generation number.

```sql
INSERT INTO alert_shadow_generations
    (tenant_id, cluster_id, source, generation, ordering_mode, enabled)
VALUES ($1, $2, 'alertmanager', $3, 'event_time', true);
```

Use `strict_sequence` only for a source that guarantees ordered integer
sequences. A generation with streams retains its comparator. Disable the old
generation before enabling another and reconcile their mappings separately.
The integration and unified envelopes lack a verified cycle start. These
inputs receive a `missing_context` review when enabled. No ordering is guessed.

After the existing business commit, comparison uses a separate transaction
and locks the scoped stream before reading its head. The whole webhook shares
two seconds of comparison time. Each comparison sets a 250 ms lock timeout
and a 1.5 second statement timeout. An error or timeout stops comparison for
the remaining batch and leaves the legacy receipt available. The comparison
can therefore have gaps. It is unsuitable as a delivery guarantee.

### Reviewing results and stopping collection

```sql
SELECT generation, reason, total
FROM alert_shadow_differences
WHERE tenant_id = $1 AND cluster_id = $2 AND source = 'alertmanager'
ORDER BY generation, reason;

SELECT legacy_source_event_id, stream_id, reason
FROM alert_shadow_alias_resolution
WHERE tenant_id = $1 AND cluster_id = $2 AND source = 'alertmanager'
  AND generation = $3;
```

The migration imports existing occurrence IDs into `alert_shadow_legacy`
with unknown ordering and no assigned cycle. The database operator can run
`SELECT backfill_alert_shadow_legacy()` again after older writers drain.
It scans all tenants and returns the number of added rows. Schedule this
work with capacity for the history scan and added storage. It leaves the
original rows and their IDs intact. A verified replay can remove an item
from the unknown count while preserving the historical record. An ambiguous
alias returns a null stream ID. Never use it to pick an Incident.

To stop collection, set `enabled = false` on the affected generation. Leave
the migration and the comparison data in place. A binary that only knows
migrations through 0078 can reject the newer migration ledger.

### Four identities

| Identity | Key and scope | Retry and compatibility rules |
| --- | --- | --- |
| Source alert | Tenant, cluster, source and `source_event_id` | Preserve the upstream fingerprint when supplied. Keep a separate stable source and resource identity for matching across cycles when the legacy fallback includes the start time. |
| Cycle | Source identity, verified source generation and `starts_at` | A later verified start identifies a new cycle. A five-minute correlation window or a later receipt time cannot establish recurrence. |
| Occurrence | Cycle and a tagged explicit sequence or derived occurrence identifier | Compare canonical content separately, excluding receipt time. An identical retry reuses the original outcome. Different content under the same key requires review. |
| Notification | Tenant and `incident:{incident_id}:target:{target_id}:severity:{severity}:status:{status}` | Keep the same `delivery_id` across retries. A `claim_token` only fences a worker's claim and never participates in deduplication. |

For consumer lag without a fingerprint, bind the alert name and the validated
consumer group and Topic within the source scope. For example, `billing/orders`
and `search/orders` identify separate streams. Retain the old ID as an alias
only when it maps to one verified target. Missing or conflicting parts and
ambiguous aliases require review before correlation.

### Ordering and replay decisions

Choose one ordering mode per source generation before accepting observations.
Changing modes requires an explicitly mapped generation. Preserve sequence
provenance at ingestion because a stored numeric value alone cannot prove
that the source issued it. Check for a known occurrence before comparing a
new observation with the current state.

| Input within one source | Decision |
| --- | --- |
| Unknown generation, missing cycle or incompatible ordering contexts | Hold for review. Keep the current state and do not infer a new Incident. |
| Different verified cycle starts | Compare `starts_at` first. An older cycle contributes history only, even if its recovery occurred later. Only a genuine new firing cycle can start a recurrence after closure. |
| Same cycle, strict sequence mode | Require a trusted explicit integer in `0..=9223372036854775807` (PostgreSQL `BIGINT`). Higher sequences advance the state. Lower unseen sequences add history only. Missing, malformed or overflowing values require review without falling back to a derived number. |
| Same cycle, event-time mode | Compare source occurrence time, using the start for firing and the end for recovery. At an equal time, `resolved` wins over `firing`. Ignore sequence magnitude and arrival order. |
| Recovery without a matching Incident | Return an internal `unmatched` result with no Incident ID. A late same-cycle firing cannot create a new Incident or notification for that recovery. |

A future versioned receipt must distinguish linked, replayed and unmatched
outcomes. A replay retains the original association, if any, with
`created=false`. The existing `AlertIngestionReceipt` requires a real
`incident_id`. Keep that contract until callers explicitly select a version
that can represent an unmatched recovery. Recovery never closes an Incident
on the operator's behalf.

### Shared decision vectors

The Alertmanager example uses 2026-12-01 UTC, one fingerprint, no explicit
`rocketmq_sequence` and a common start at 00:00. Firing A has no end.
Recovery B ends at 00:05. The existing derivation produces
`7606981514402215883` for A and `6719037203356261147` for B. The later
observation has the smaller identifier.

| Observations | Expected result |
| --- | --- |
| A → B or B → A | Both finish resolved. If B arrives first without an Incident, its unmatched outcome persists and A adds history only. |
| A → B → A | Two distinct observations. Replaying A preserves its original result and leaves B current. |
| Firing and recovery both at 00:00, in either order | Resolved wins the time tie. |
| New firing starts 00:10, then a recovery for the 00:00 cycle ends at 00:15 | The 00:10 cycle stays firing. |
| Explicit sequence 8 followed by 7, then a retry of 8 with changed content | 7 is historical. Conflicting reuse of 8 requires review. |
| Strict mode receives a derived identifier or `9223372036854775808` | No state advance and no automatic Incident creation. |
| Same observation under a different tenant, cluster, group or cycle | Distinct keys. A shared legacy alias cannot merge two groups. |
| Firing with two different future expiry times | Preserve both derived identifiers. Extending expiry alone adds history without advancing source time. |
| Two different brokers with identical extra group and Topic labels | The brokers remain distinct. A conflicting consumer lag symptom requires review. |

## Verification

Run all commands with Cargo directories outside the system drive:

```powershell
$env:CARGO_TARGET_DIR='D:\BuildCache\rocketmq-sre-target'
$env:CARGO_HOME='D:\BuildCache\rocketmq-sre-cargo-home'
$env:TEMP='D:\BuildCache\rocketmq-sre-temp'
$env:TMP='D:\BuildCache\rocketmq-sre-temp'

cargo test --manifest-path rocketmq-ai/rocketmq-sre/Cargo.toml --locked `
  -p rocketmq-sre-core correlation
cargo test --manifest-path rocketmq-ai/rocketmq-sre/Cargo.toml --locked `
  -p rocketmq-sre-control-plane --lib

$env:ROCKETMQ_SRE_TEST_DATABASE_URL = `
  'postgres://rocketmq_sre:rocketmq_sre@127.0.0.1:5432/rocketmq_sre'
cargo test --manifest-path rocketmq-ai/rocketmq-sre/Cargo.toml --locked `
  -p rocketmq-sre-control-plane 'alerting::repository::tests::postgres_' `
  -- --ignored --nocapture

# Use a dedicated disposable signing key for the controlled loopback receiver.
$env:ROCKETMQ_SRE_TEST_NOTIFICATION_SECRET = [Guid]::NewGuid().ToString('N')
cargo test --manifest-path rocketmq-ai/rocketmq-sre/Cargo.toml --locked `
  -p rocketmq-sre-control-plane --lib postgres_notification_worker_records_only_observed_acceptance `
  -- --ignored --nocapture
```

The PostgreSQL tests prove duplicate idempotency, required cross-component
topology correlation, out-of-order monotonicity, recurrence without terminal
state reversal, tenant/cluster isolation, durable operator notes, bounded
outbox retry and Incident survival after delivery failure.

The operator-loop smoke verifies first-attempt failure for its reserved Email
and Pager targets. With an enabled signed-webhook fixture in the smoke cluster,
pass `-SignedWebhookTargetId <uuid>` to also verify the receiver's HTTP 2xx
on the exact test delivery. The receiver can correlate its observations with
the delivery ID returned by the smoke.

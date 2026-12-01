# Reviewed knowledge retrieval

Knowledge is read-only diagnostic context. A reviewed item, a caller's human
confirmation declaration, and a matching version requirement do not authorize
execution or attest to a physical target's version. AI material cannot be
imported as Validated; promotion requires the existing explicit review lifecycle.

## Search and completeness

`GET /v1/knowledge/search` requires an authorized cluster, an explicit semantic
RocketMQ version and a query of at most 500 UTF-8 bytes. The supplied version is
knowledge applicability context; the server does not infer physical version
attestation from it. Tenant-wide material remains readable alongside material
for the requested cluster.

PostgreSQL `simple` full-text ranking is combined with a case-insensitive,
literal whole-query substring fallback. Punctuation in the fallback is literal,
including `%`, `_` and backslash.

Five complete query spellings also search measured aliases. Broker documents
match `DLQ` and `死信队列` through the phrase `dead letter queue`, and
`副本复制延迟` through `replication lag`. Consumer documents match `消费积压`
through `consumer lag`, and `consumer backlog` through either expression.
The additional matches use English word order or a literal Chinese substring.
Direct matches precede alias-only matches inside each eligibility class.
The response binding retains the submitted spelling. Longer, unrelated and
component-mismatched queries keep their direct lookup behavior.

The server materializes at most 1024 candidates plus one sentinel after the
tenant, scope, component and review-inclusion filters. It applies version and
eligibility rules within those candidates and returns eligible material before
ineligible context, preserving ranking within each class. This bound does not
limit how many underlying rows PostgreSQL scans. A transaction-local statement
timeout bounds the SQL operation; a timeout is unavailable, never a successful
empty search.

The response binds the actual tenant, cluster, trimmed query, component, version,
limit and inclusion flag to `observed_at`. `candidate_limit_reached` means the
candidate budget was exhausted; unseen applicable material may remain.
`results_truncated` reports additional matches inside the evaluated candidates.
Neither an exhausted empty result nor `partial=false` proves corpus absence.
The compatibility field `partial` means a returned row is ineligible.

Returned rows expose review status, conflict, version range, validity dates,
review due date and server exclusion reasons. Historical oversized text is
bounded and explicitly marked truncated and ineligible; its original stored
hash and bytes are not rewritten. Consumers must use `source_uri_display` or
hide the source. That display projection removes HTTP(S) userinfo, query and
fragment and rejects unsupported display schemes. The original declared URI
remains in existing API fields for compatibility.

The model consumer admits only server-eligible rows and retains their DataClass
classification for the existing provider policy. Internal prompt metadata
distinguishes an observed search, including its bounds, from unavailable
retrieval. Model queries also respect the 500-byte UTF-8 boundary. No external
model or embedding call is needed to evaluate retrieval.

## Curation and feedback

Direct Knowledge import and review require the literal `operator` role plus
the exact requested cluster authorization. Tenant-wide import or review also
requires the existing `sre-admin` role: both roles are necessary. Having access
to the currently listed clusters does not grant tenant-wide write authority.
Role and scope checks run before import chunking or writes.

The existing manually confirmed Postmortem publication path preserves its prior
role aliases, confirmation, immutable revisions and transactional revision CAS.
This compatibility exception does not grant direct Knowledge curation or
automatic publication of AI output.

Publication also keeps its literal single-chunk Markdown layout and full-content
hash. User text inside a valid confirmed revision is not reinterpreted through
the direct importer's heading or chunk-count restrictions. Oversized publication
chunks remain readable as bounded, explicitly ineligible context; their stored
content is not truncated or rewritten to satisfy the display bound.

Readers may append useful, incorrect or outdated feedback. Feedback does not
promote an item, change its review state or establish shared eligibility.
`human_validated`, `human_confirmed` and `ai_generated` are declarations; the
stored actor is the authenticated subject, not proof of external human review.

## History and source identity

`GET /v1/knowledge/{id}/history` authorizes the item before reading history.
It returns at most 32 review records and 32 feedback records, with separate
truncation flags. Stored feedback tenant and cluster scope are filtered before
the limit. Typed feedback tasks are excluded from the review stream because
that task table has no independent feedback scope; the scoped feedback stream
is authoritative for their display. No task is deleted by this projection.

New direct import and review records carry typed actor, status, hash and
declaration metadata. Older nullable metadata stays unknown; the reader never
extracts identities or scope from a reason prefix or treats owner as reviewer.
Legacy opaque tasks cannot establish review provenance. Actual Postmortem
lineage requires the stored published-item relation, matching tenant/cluster
and the current immutable human-confirmed revision; a declared URI alone is
insufficient.

New automatic conflicts compare exact tenant, optional cluster, source URI and
source version with a different content hash. Different legitimate source URIs
are independent sources. Existing conflict flags are preserved and are not
bulk-cleared. Exact duplicate imports reuse the existing item, status and
stored chunk count; new declarations do not silently promote it.

## Migration and deployment

[Migration 0065](../migrations/0065_reviewed_knowledge.sql) preserves existing
IDs, content, hashes, references and conflict flags while adding nullable typed
history metadata. It replaces tenant-only source uniqueness with two partial
unique indexes: one for a specific cluster and one for tenant-wide material.
This does not require PostgreSQL 15 `NULLS NOT DISTINCT` syntax or a sentinel
UUID. Knowledge import and Postmortem publication use the same bounded
transaction advisory lock for exact source identity; the digest is only a lock
key, never authority. Publication refuses a colliding existing source instead
of adopting an arbitrary imported item.

Deploy the migration and compatible writers together. Old binaries deduplicate
across clusters and are not safe writers after the new scope contract is in
use. Once legitimate cross-scope rows coexist, restoring the old unique
constraint may fail. A controlled rollback must reconcile that incompatibility
without silently deleting, rekeying or rewriting history. Do not alter old
migration checksums or strip typed provenance to make an old binary work.

Focused regressions live under
[`knowledge/retrieval_tests`](../crates/rocketmq-sre-control-plane/src/knowledge/retrieval_tests.rs).
Their PostgreSQL corpus and relevance expectations are explicit synthetic
engineering fixtures, not production qualification or general retrieval-quality
certification.

## Reproducing the bilingual relevance baseline

The [versioned corpus](../tests/knowledge/bilingual-relevance.v1.json) contains
ten documents and fourteen labeled queries. The benchmark imports the documents
into disposable tenant and cluster scopes, then calls `KnowledgeService::search`
as a viewer. Each query fixes a RocketMQ version, component, five result slots
and the normal 1,024-candidate budget. Run from the SRE workspace against an
isolated PostgreSQL database with the Control Plane migrations applied:

```sh
cargo test --locked -p rocketmq-sre-control-plane --lib postgres_reviewed_knowledge_relevance_report -- --ignored --nocapture
```

Set `ROCKETMQ_SRE_TEST_DATABASE_URL` to that database. To run locally maintained
labels, set `ROCKETMQ_SRE_KNOWLEDGE_RELEVANCE_CORPUS` to a JSON file following
the example, with `provenance.kind` set to `operator_supplied` and a label revision
in `provenance.reference`. The benchmark writes synthetic knowledge records and
historical chunks. Use a disposable database even for externally supplied labels.

The `KNOWLEDGE_RELEVANCE` JSON line identifies the corpus, query class, misses,
unexpected eligible results, ranked document labels, and per-query search time.
Micro recall divides recovered eligible document labels by all relevant labels
across the queries. Duplicate chunks count once per document. A class without
relevant labels reports null recall. Empty responses and candidate exhaustion
use the query count as their denominator and can overlap.

On the original lexical implementation the engineering fixture recovered 4 of
11 relevant document labels. Nine of fourteen queries had empty results, one
of which exhausted the candidate budget. The version cases recovered 2/2, the
literal cases 2/3, translations 0/3, abbreviations 0/1 and aliases 0/2.
Compare latency percentiles on the same database and hardware. One Docker
PostgreSQL 16 run measured a median of 2.2 ms and a p95 of 8.8 ms over these
fourteen searches, including the historical-candidate case.

The controlled alias comparison used the same 14 queries and the same label
revision on Docker PostgreSQL 16. It recovered 11/11 relevant document labels
with zero unexpected eligible labels, four empty responses and one exhausted
candidate budget. In two separate runs on this host, median/p95 latency was
2.4/9.9 ms for the original lexical search and 3.0/13.3 ms with aliases.
These timings include the exhaustion query. The sample measures local query
cost and the labeled use cases; target workloads need their own latency and
relevance measurements.

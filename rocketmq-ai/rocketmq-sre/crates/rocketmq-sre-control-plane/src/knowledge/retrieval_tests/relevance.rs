// Copyright 2026 The RocketMQ Rust Authors
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//     http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

use std::collections::{BTreeMap, BTreeSet};
use std::time::Instant;

use chrono::{Duration, Utc};
use rocketmq_sre_contracts::{ClusterId, KnowledgeItemId, KnowledgeReviewStatus};
use semver::{Version, VersionReq};
use serde::Deserialize;
use serde_json::{Value, json};
use sha2::{Digest, Sha256};

use super::support::{Fixture, insert_cluster};

const CORPUS: &str = include_str!("../../../../../tests/knowledge/bilingual-relevance.v1.json");

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Corpus {
    schema_version: String,
    provenance: Provenance,
    documents: Vec<Document>,
    queries: Vec<QueryCase>,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Provenance {
    kind: String,
    reference: String,
}

#[derive(Clone, Copy, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "snake_case")]
enum Visibility {
    Current,
    Expired,
    Withdrawn,
    ForeignCluster,
    ForeignTenant,
    CandidateCeiling,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Document {
    id: String,
    component: String,
    versions: String,
    text: String,
    visibility: Visibility,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct QueryCase {
    id: String,
    category: String,
    q: String,
    version: String,
    component: String,
    relevant: BTreeSet<String>,
    expected_empty: Option<bool>,
    expected_exhaustion: Option<bool>,
}

fn load_corpus() -> (Corpus, String) {
    let raw = match std::env::var_os("ROCKETMQ_SRE_KNOWLEDGE_RELEVANCE_CORPUS") {
        None => CORPUS.to_owned(),
        Some(path) => std::fs::read_to_string(path).expect("read labeled relevance corpus"),
    };
    let corpus: Corpus = serde_json::from_str(&raw).expect("parse relevance corpus");
    assert_eq!(corpus.schema_version, "rocketmq-sre.knowledge-relevance.v1");
    assert!(matches!(
        corpus.provenance.kind.as_str(),
        "engineering_fixture" | "operator_supplied"
    ));
    assert!(!corpus.provenance.reference.trim().is_empty());
    assert!((1..=256).contains(&corpus.documents.len()) && (1..=256).contains(&corpus.queries.len()));
    let documents: BTreeMap<_, _> = corpus.documents.iter().map(|doc| (&doc.id, doc)).collect();
    assert_eq!(documents.len(), corpus.documents.len(), "duplicate document label");
    let mut queries = BTreeSet::new();
    for case in &corpus.queries {
        assert!(queries.insert(&case.id), "duplicate query label");
        let version = Version::parse(&case.version).expect("query version");
        for label in &case.relevant {
            let doc = documents[label];
            assert!(doc.visibility == Visibility::Current && doc.component == case.component);
            assert!(VersionReq::parse(&doc.versions).unwrap().matches(&version));
        }
    }
    let hash = rocketmq_sre_contracts::encode_lower_hex(Sha256::digest(raw.replace("\r\n", "\n").as_bytes()));
    (corpus, hash)
}

async fn seed<'a>(fixture: &Fixture, corpus: &'a Corpus) -> BTreeMap<KnowledgeItemId, &'a Document> {
    let foreign = Fixture::new().await;
    let other = ClusterId::new();
    insert_cluster(&fixture.repository, fixture.operator.tenant_id, other).await;
    let mut broader = fixture.operator.clone();
    broader.clusters.insert(other);
    let mut labels = BTreeMap::new();
    for doc in &corpus.documents {
        let mut request = fixture.document(&doc.id, &doc.component, &doc.versions, &doc.text);
        let item = match doc.visibility {
            Visibility::ForeignTenant => {
                request.cluster_id = Some(foreign.cluster);
                foreign.import(request).await.item
            }
            Visibility::ForeignCluster => {
                request.cluster_id = Some(other);
                fixture.service.import(&broader, request).await.unwrap().item
            }
            _ => {
                if doc.visibility == Visibility::Withdrawn {
                    request.review_status = KnowledgeReviewStatus::Deprecated;
                    request.human_validated = false;
                }
                if doc.visibility == Visibility::Expired {
                    request.valid_from = Some(Utc::now() - Duration::days(3));
                    request.valid_until = Some(Utc::now() - Duration::days(1));
                }
                fixture.import(request).await.item
            }
        };
        if doc.visibility == Visibility::CandidateCeiling {
            // A historical large item exercises the real candidate sentinel, independently of the top-five result cap.
            sqlx::query(
                "INSERT INTO knowledge_chunks(id,knowledge_item_id,ordinal,heading,content,content_hash)
                SELECT gen_random_uuid(),$1,n,NULL,$2,$3 FROM generate_series(1,1024) n",
            )
            .bind(item.id.as_uuid())
            .bind(&doc.text)
            .bind(&item.content_hash)
            .execute(&fixture.repository.pool)
            .await
            .unwrap();
        }
        assert!(
            labels.insert(item.id, doc).is_none(),
            "corpus documents unexpectedly deduplicated"
        );
    }
    labels
}

#[derive(Default)]
struct Totals {
    queries: usize,
    expected: usize,
    recovered: usize,
    empty: usize,
    exhausted: usize,
    latencies_us: Vec<u128>,
}

impl Totals {
    fn record(&mut self, relevant: usize, found: usize, empty: bool, exhausted: bool, elapsed_us: u128) {
        self.queries += 1;
        self.expected += relevant;
        self.recovered += found;
        self.empty += usize::from(empty);
        self.exhausted += usize::from(exhausted);
        self.latencies_us.push(elapsed_us);
    }

    fn summary(mut self) -> Value {
        self.latencies_us.sort_unstable();
        let percentile = |p: usize| self.latencies_us[(self.latencies_us.len() * p).div_ceil(100) - 1];
        json!({
            "queries": self.queries, "relevant_documents": self.expected, "recovered_documents": self.recovered,
            "micro_recall_at_5": (self.expected > 0).then(|| self.recovered as f64 / self.expected as f64),
            "empty_responses": self.empty, "exhausted_candidates": self.exhausted,
            "latency_us_p50": percentile(50), "latency_us_p95": percentile(95)
        })
    }
}

#[tokio::test]
#[ignore = "requires explicit isolated PostgreSQL; emits a versioned relevance report"]
async fn postgres_reviewed_knowledge_relevance_report() {
    let (corpus, digest) = load_corpus();
    let fixture = Fixture::new().await;
    let documents = seed(&fixture, &corpus).await;
    let viewer = fixture.viewer();
    let mut overall = Totals::default();
    let mut strata = BTreeMap::<String, Totals>::new();
    let mut observations = Vec::new();
    for case in &corpus.queries {
        let mut query = fixture.query(&case.q, &case.version, 5);
        query.component = Some(case.component.clone());
        let start = Instant::now();
        let page = fixture.service.search(&viewer, &query).await.unwrap();
        let elapsed = start.elapsed().as_micros();
        assert_eq!(page.binding.tenant_id, viewer.tenant_id);
        assert_eq!(page.binding.cluster_id, fixture.cluster);
        assert_eq!(page.binding.component, query.component);
        assert_eq!(page.binding.rocketmq_version, case.version);
        assert_eq!(page.binding.q, case.q);
        assert_eq!(page.binding.limit, 5);
        assert!(!page.binding.include_unvalidated);
        assert_eq!(page.bounds.candidate_limit, 1024);
        assert!(page.items.len() <= 5);
        let mut eligible = BTreeSet::new();
        let mut ranks = Vec::new();
        for chunk in &page.items {
            let doc = documents[&chunk.knowledge_item_id];
            assert!(
                !matches!(doc.visibility, Visibility::ForeignCluster | Visibility::ForeignTenant),
                "scope leak in {}",
                case.id
            );
            if chunk.eligible_for_diagnosis {
                assert!(
                    doc.visibility == Visibility::Current,
                    "ineligible source admitted in {}",
                    case.id
                );
                assert!(
                    VersionReq::parse(&doc.versions)
                        .unwrap()
                        .matches(&Version::parse(&case.version).unwrap())
                );
                eligible.insert(doc.id.clone());
            }
            ranks.push(json!({"document": doc.id, "eligible": chunk.eligible_for_diagnosis}));
        }
        let recovered = eligible.intersection(&case.relevant).count();
        let missing: Vec<_> = case.relevant.difference(&eligible).collect();
        let unexpected: Vec<_> = eligible.difference(&case.relevant).collect();
        let exhausted = page.bounds.candidate_limit_reached;
        let empty = page.items.is_empty();
        if let Some(expected) = case.expected_empty {
            assert_eq!(empty, expected, "empty result for {}", case.id);
        }
        if let Some(expected) = case.expected_exhaustion {
            assert_eq!(exhausted, expected, "candidate sentinel for {}", case.id);
        }
        overall.record(case.relevant.len(), recovered, empty, exhausted, elapsed);
        strata.entry(case.category.clone()).or_default().record(
            case.relevant.len(),
            recovered,
            empty,
            exhausted,
            elapsed,
        );
        observations.push(json!({
            "query_id": case.id, "category":case.category, "expected":case.relevant, "ranked":ranks,
            "missed":missing, "unexpected_eligible":unexpected, "elapsed_us":elapsed, "empty":empty,
            "scanned_candidates":page.bounds.scanned_candidates, "candidate_limit_reached":exhausted,
            "results_truncated":page.bounds.results_truncated
        }));
    }
    let strata: BTreeMap<_, _> = strata
        .into_iter()
        .map(|(group, totals)| (group, totals.summary()))
        .collect();
    let report = json!({
        "schema_version":"rocketmq-sre.knowledge-relevance-report.v1", "corpus_sha256":digest,
        "label_provenance":corpus.provenance.kind, "label_reference":corpus.provenance.reference,
        "candidate_limit":1024, "result_limit":5, "include_unvalidated":false,
        "total":overall.summary(), "by_category":strata, "cases":observations
    });
    println!("KNOWLEDGE_RELEVANCE {}", serde_json::to_string(&report).unwrap());
}

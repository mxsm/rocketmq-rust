// Copyright 2023 The RocketMQ Rust Authors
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

use std::time::Duration;

use super::*;
use crate::sources::CancelSignal;
use chrono::Utc;
use rocketmq_sre_contracts::{ClusterId, CorrelationId, TenantId};

#[tokio::test]
#[ignore = "requires a disposable tenant-aware Tempo with OTLP HTTP and search enabled"]
async fn live_send_stages_scope_parent_and_private_attribute_projection() {
    let query_url = std::env::var("ROCKETMQ_SRE_TEST_TEMPO_URL").expect("isolated Tempo query URL");
    let otlp = std::env::var("ROCKETMQ_SRE_TEST_OTLP_URL").expect("isolated Tempo OTLP HTTP URL");
    let client = reqwest::Client::new();
    let tenant = TenantId::new();
    let start = Utc::now() - chrono::Duration::seconds(5);
    let ns = start.timestamp_nanos_opt().unwrap();
    let hex = CorrelationId::new().as_uuid().simple().to_string();
    let attr = |key: &str, value: &str| json!({"key":key,"value":{"stringValue":value}});
    let span = |id: &str, parent: &str, stage: &str, topic: &str, start: i64, end: i64| {
        json!({"traceId":hex,"spanId":id,"parentSpanId":parent,"name":"rocketmq.send.stage","startTimeUnixNano":start.to_string(),"endTimeUnixNano":end.to_string(),
        "attributes":[attr("rocketmq.send.topic",topic),attr("rocketmq.send.stage",stage),attr("rocketmq.send.outcome",if stage=="producer_sync"{"timeout"}else{"completed"}),
            {"key":"rocketmq.send.root_sampling_ppm","value":{"intValue":"250000"}},attr("private.attribute","private-payload-sentinel") ]})
    };
    let body = json!({"resourceSpans":[{"resource":{"attributes":[attr("rocketmq.sre.tenant",&tenant.to_string()),attr("rocketmq.cluster","latency-scope")]},
        "scopeSpans":[{"scope":{"name":"qualification"},"spans":[span("1111111111111111","","producer_sync","orders",ns,ns+220_000_000),
            span("2222222222222222","1111111111111111","proxy_forward","orders",ns+10_000_000,ns+13_000_000),
            span("3333333333333333","1111111111111111","proxy_forward","private-other-topic",ns+10_000_000,ns+12_000_000)]}]}]});
    client
        .post(otlp)
        .header("X-Scope-OrgID", tenant.to_string())
        .json(&body)
        .send()
        .await
        .unwrap()
        .error_for_status()
        .unwrap();
    let source = TempoSource::new(
        client,
        Some(query_url.parse().unwrap()),
        ["rocketmq.cluster".to_owned(), "topic".to_owned()]
            .into_iter()
            .collect(),
    );
    let cancel = CancelSignal::default();
    let context = ReadContext {
        tenant_id: tenant,
        cluster_id: ClusterId::new(),
        external_cluster: "latency-scope",
        subject: "question-read",
        correlation_id: CorrelationId::new(),
        time_range_start: start - chrono::Duration::seconds(5),
        time_range_end: Utc::now(),
        deadline: Utc::now() + chrono::Duration::seconds(50),
        cancel: &cancel,
    };
    // Tempo publishes ingested spans asynchronously. Poll the bounded read until the export is searchable.
    let observed = tokio::time::timeout(Duration::from_secs(40), async {
        loop {
            let output = source.send_stages(&context, "orders", 32, 65536).await.unwrap();
            if output.content["samples"].as_array().is_some_and(|v| v.len() == 2) {
                break output;
            }
            tokio::time::sleep(Duration::from_millis(300)).await;
        }
    })
    .await
    .expect("Tempo indexed the two matching spans");
    let serialized = observed.content.to_string();
    for private in [
        &hex,
        "1111111111111111",
        "2222222222222222",
        "private-payload-sentinel",
        "private-other-topic",
    ] {
        assert!(!serialized.contains(private));
    }
    let rows = observed.content["samples"].as_array().unwrap();
    let producer = rows.iter().find(|r| r["stage"] == "producer_sync").unwrap();
    let proxy = rows.iter().find(|r| r["stage"] == "proxy_forward").unwrap();
    assert_eq!(proxy["parent"], producer["span"]);
    assert_eq!(producer["outcome"], "timeout");
    let other = ReadContext {
        tenant_id: TenantId::new(),
        ..context
    };
    let empty = source.send_stages(&other, "orders", 32, 65536).await.unwrap();
    assert!(empty.content["samples"].as_array().unwrap().is_empty());
    assert!(empty.partial);
}

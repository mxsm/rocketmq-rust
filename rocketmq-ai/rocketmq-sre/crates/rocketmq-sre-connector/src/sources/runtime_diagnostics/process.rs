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

use std::collections::BTreeMap;

use chrono::{DateTime, Utc};
use rocketmq_observability::{ComponentCounters, ComponentObservation};
use rocketmq_sre_contracts::{ClusterId, TenantId};
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};

use super::{RuntimeDiagnosticsSource, schema_mismatch, schema_mismatch_source};
use crate::{ConnectorError, ConnectorFailure, read_gateway::ReadContext};

const MAX_SCOPES: usize = 32;
const MAX_SAMPLES: usize = 16;

#[derive(Clone, Copy, Debug, Eq, PartialEq, Ord, PartialOrd)]
pub(crate) enum Process {
    Proxy,
    Remoting,
}
impl Process {
    fn component(self) -> &'static str {
        match self {
            Self::Proxy => "proxy",
            Self::Remoting => "broker",
        }
    }
    fn gap(self, context: &ReadContext<'_>, coverage: &str) -> Value {
        json!({
            "schema_version": "rocketmq.sre-component-counters.v1",
            "component": self.component(), "coverage": coverage,
            "tenant_id": context.tenant_id, "cluster_id": context.cluster_id,
            "window": {"start": context.time_range_start,"end": context.time_range_end},
            "history": [], "history_limited": false
        })
    }

    fn accepts(self, counters: &ComponentCounters) -> bool {
        matches!(
            (self, counters),
            (Self::Proxy, ComponentCounters::Proxy { .. }) | (Self::Remoting, ComponentCounters::BrokerRemoting { .. })
        )
    }
}

#[derive(Deserialize)]
struct Envelope {
    schema_version: String,
    source: String,
    component: String,
    coverage: String,
    observed_at: DateTime<Utc>,
    observation: Option<ComponentObservation>,
}
#[derive(Clone, Serialize)]
struct Sample {
    observed_at: DateTime<Utc>,
    #[serde(flatten)]
    counters: ComponentCounters,
}
type Scope = (TenantId, ClusterId, String, Process);
#[derive(Default)]
struct Series {
    generation: String,
    rows: Vec<Sample>,
    evicted: Option<DateTime<Utc>>,
}
#[derive(Default)]
pub(super) struct History {
    samples: BTreeMap<Scope, Series>,
}

struct HistoryWindow {
    rows: Vec<Sample>,
    truncated: bool,
}

impl History {
    fn record(
        &mut self,
        context: &ReadContext<'_>,
        process: Process,
        generation: String,
        sample: Sample,
    ) -> Option<HistoryWindow> {
        let key = (
            context.tenant_id,
            context.cluster_id,
            context.subject.to_owned(),
            process,
        );
        if !self.samples.contains_key(&key) && self.samples.len() >= MAX_SCOPES {
            if let Some(old) = self
                .samples
                .iter()
                .min_by_key(|(_, series)| series.rows.last().map(|s| s.observed_at))
                .map(|(k, _)| k.clone())
            {
                self.samples.remove(&old);
            }
        }
        let series = self.samples.entry(key).or_default();
        let rows = &mut series.rows;
        let incarnation = &mut series.generation;
        if *incarnation != generation {
            if rows.last().is_some_and(|s| s.observed_at >= sample.observed_at) {
                return None;
            }
            rows.clear();
            series.evicted = None;
            *incarnation = generation;
        }
        if let Err(index) = rows.binary_search_by_key(&sample.observed_at, |s| s.observed_at) {
            rows.insert(index, sample);
        }
        if rows.len() > MAX_SAMPLES {
            let at = rows.remove(0).observed_at;
            series.evicted = Some(series.evicted.map_or(at, |old| old.max(at)));
        }
        Some(HistoryWindow {
            rows: rows
                .iter()
                .filter(|s| s.observed_at >= context.time_range_start && s.observed_at <= context.time_range_end)
                .cloned()
                .collect(),
            truncated: series.evicted.is_some_and(|t| t >= context.time_range_start),
        })
    }
}

fn ensure_active(context: &ReadContext<'_>) -> Result<(), ConnectorError> {
    if context.cancel.is_cancelled() {
        return Err(ConnectorError::new(
            ConnectorFailure::QueryCancelled,
            false,
            "process observation was cancelled",
        ));
    }
    if Utc::now() >= context.deadline {
        return Err(ConnectorError::new(
            ConnectorFailure::DeadlineExceeded,
            true,
            "process observation deadline elapsed",
        ));
    }
    Ok(())
}

impl RuntimeDiagnosticsSource {
    /// Prometheus supplies a separately authorized part of the combined evidence.
    /// Its metrics may be read when access to the optional component fields is denied.
    pub(crate) async fn counters_for_metrics(
        &self,
        context: &ReadContext<'_>,
        process: Process,
    ) -> Result<Value, ConnectorError> {
        match self.counters(context, process).await {
            Err(error) if error.failure() == ConnectorFailure::UnauthorizedScope => {
                Ok(process.gap(context, "permission_denied"))
            }
            result => result,
        }
    }

    pub(crate) async fn counters(&self, context: &ReadContext<'_>, process: Process) -> Result<Value, ConnectorError> {
        ensure_active(context)?;
        let gap = |status| process.gap(context, status);
        let Some(mut url) = self
            .config
            .as_ref()
            .and_then(|config| config.endpoints.get(process.component()))
            .cloned()
        else {
            return Ok(gap("not_configured"));
        };
        url.set_path(rocketmq_observability::COMPONENT_COUNTERS_PATH);
        let response = match self.fetch_json(url, context.deadline, context.cancel, true).await {
            Ok(Some(value)) => value,
            Ok(None) => return Ok(gap("unsupported")),
            Err(e) if e.failure() == ConnectorFailure::SourceUnavailable => return Ok(gap("unavailable")),
            Err(e) => return Err(e),
        };
        let env: Envelope = serde_json::from_value(response).map_err(schema_mismatch_source)?;
        if env.schema_version != rocketmq_observability::COMPONENT_COUNTERS_SCHEMA
            || env.source != "rocketmq_process"
            || env.component != process.component()
            || env.observed_at > context.deadline
        {
            return Err(schema_mismatch("process counter"));
        }
        let Some(observation) = env.observation else {
            return match env.coverage.as_str() {
                "unsupported" | "unavailable" => Ok(gap(&env.coverage)),
                _ => Err(schema_mismatch("process counter coverage")),
            };
        };
        if env.coverage != "available" {
            return Err(schema_mismatch("process counter coverage"));
        }
        let generation = uuid::Uuid::parse_str(&observation.generation)
            .map_err(schema_mismatch_source)?
            .to_string();
        if !process.accepts(&observation.counters) {
            return Err(schema_mismatch("process counter kind"));
        }
        let current = Sample {
            observed_at: env.observed_at,
            counters: observation.counters,
        };
        let mut history = self.history.lock().unwrap_or_else(std::sync::PoisonError::into_inner);
        ensure_active(context)?;
        let Some(window) = history.record(context, process, generation.clone(), current.clone()) else {
            return Ok(gap("superseded_generation"));
        };
        let mut projected = gap("available");
        projected["generation"] = json!(generation);
        projected["current"] = json!(current);
        projected["history"] = json!(window.rows);
        projected["history_limited"] = json!(window.truncated);
        Ok(projected)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::sources::common::CancelSignal;
    use rocketmq_sre_contracts::CorrelationId;
    fn at(i: i64) -> DateTime<Utc> {
        DateTime::from_timestamp(i, 0).unwrap()
    }
    fn context(cancel: &CancelSignal) -> ReadContext<'_> {
        ReadContext {
            tenant_id: TenantId::new(),
            cluster_id: ClusterId::new(),
            external_cluster: "test",
            subject: "reader",
            correlation_id: CorrelationId::new(),
            time_range_start: at(0),
            time_range_end: at(30),
            deadline: Utc::now() + chrono::Duration::seconds(4),
            cancel,
        }
    }
    fn observation(i: i64) -> Sample {
        Sample {
            observed_at: at(i),
            counters: ComponentCounters::Proxy {
                receipt_handles: i as u64,
                prepared_transactions: 0,
                sessions: 0,
                admission_open: true,
                rpc_in_flight: 0,
            },
        }
    }
    #[test]
    fn retention_is_scoped_ordered_and_cannot_reopen_an_old_incarnation() {
        let cancel = CancelSignal::default();
        let mut c = context(&cancel);
        let mut cache = History::default();
        for i in (1..=24).rev() {
            cache.record(&c, Process::Proxy, "g1".into(), observation(i));
        }
        let window = cache.record(&c, Process::Proxy, "g1".into(), observation(20)).unwrap();
        assert!(window.truncated);
        assert_eq!(window.rows.len(), 16);
        assert_eq!(window.rows[0].observed_at, at(9));
        let new = cache.record(&c, Process::Proxy, "g2".into(), observation(25)).unwrap();
        assert_eq!(new.rows.len(), 1);
        assert!(!new.truncated);
        assert!(cache.record(&c, Process::Proxy, "g1".into(), observation(24)).is_none());
        c.time_range_end = at(25);
        let bounded = cache.record(&c, Process::Proxy, "g2".into(), observation(26)).unwrap();
        assert_eq!(bounded.rows.len(), 1);
        c.time_range_end = at(30);
        c.subject = "other-operator";
        let other = cache.record(&c, Process::Proxy, "g2".into(), observation(27)).unwrap();
        assert_eq!(other.rows.len(), 1);
        assert_eq!(other.rows[0].observed_at, at(27));
        c.subject = "reader";
        c.tenant_id = TenantId::new();
        let other = cache.record(&c, Process::Proxy, "g2".into(), observation(28)).unwrap();
        assert_eq!(other.rows.len(), 1);
        assert_eq!(other.rows[0].observed_at, at(28));
    }

    #[tokio::test]
    async fn protected_reads_keep_zero_distinct_from_old_unavailable_and_denied_sources() {
        use crate::config::{RuntimeDiagnosticsSourceConfig, SecretValue};
        use axum::{Json, Router, http::StatusCode, response::IntoResponse, routing::get};
        use std::sync::{
            Arc,
            atomic::{AtomicUsize, Ordering},
        };
        let state = Arc::new(AtomicUsize::new(0));
        let switch = state.clone();
        let app = Router::new().route(
            rocketmq_observability::COMPONENT_COUNTERS_PATH,
            get(move |headers: axum::http::HeaderMap| {
                let switch = switch.clone();
                async move {
                    assert_eq!(headers["X-RocketMQ-SRE-Scope"], "rocketmq:diagnose");
                    assert_eq!(headers["Authorization"], "Bearer test-only");
                    let status = match switch.load(Ordering::Relaxed) {
                        1 => StatusCode::NOT_FOUND,
                        2 => StatusCode::SERVICE_UNAVAILABLE,
                        3 => StatusCode::FORBIDDEN,
                        _ => StatusCode::OK,
                    };
                    let body = json!({
                        "schema_version": rocketmq_observability::COMPONENT_COUNTERS_SCHEMA, "source": "rocketmq_process",
                        "component": "proxy", "observed_at": Utc::now(), "coverage": "available",
                        "observation": {
                            "generation": "00000000-0000-4000-8000-000000000001",
                            "counters": {"kind": "proxy", "receipt_handles": 0, "prepared_transactions": 0, "sessions": 0,
                                "admission_open": true, "rpc_in_flight": 0, "unexpected": "must-not-escape"}
                        }
                    });
                    (status, Json(body)).into_response()
                }
            }),
        );
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let (stop, stopped) = tokio::sync::oneshot::channel();
        let server = tokio::spawn(async move {
            axum::serve(listener, app)
                .with_graceful_shutdown(async {
                    let _ = stopped.await;
                })
                .await
                .unwrap()
        });
        let source = RuntimeDiagnosticsSource {
            http: reqwest::Client::new(),
            config: Some(RuntimeDiagnosticsSourceConfig {
                endpoints: BTreeMap::from([(
                    "proxy".into(),
                    format!("http://{addr}/internal/v1/runtime/diagnostics")
                        .parse()
                        .unwrap(),
                )]),
            }),
            token: SecretValue::new("test-only".into()),
            max_response_bytes: 4096,
            history: Default::default(),
        };
        let cancel = CancelSignal::default();
        let c = context(&cancel);
        let (first, second) = tokio::join!(source.counters(&c, Process::Proxy), source.counters(&c, Process::Proxy));
        for result in [first, second] {
            let body = result.unwrap();
            assert_eq!(body["coverage"], "available");
            assert_eq!(body["current"]["receipt_handles"], 0);
            assert!(!body.to_string().contains("must-not-escape"));
            assert_eq!(body["history"], json!([]));
        }
        for (switch, status) in [(1, "unsupported"), (2, "unavailable")] {
            state.store(switch, Ordering::Relaxed);
            let body = source.counters(&c, Process::Proxy).await.unwrap();
            assert_eq!(body["coverage"], status);
            assert!(body.get("current").is_none());
        }
        assert_eq!(
            source.counters(&c, Process::Remoting).await.unwrap()["coverage"],
            "not_configured"
        );
        state.store(3, Ordering::Relaxed);
        assert_eq!(
            source.counters(&c, Process::Proxy).await.unwrap_err().failure(),
            ConnectorFailure::UnauthorizedScope
        );
        let denied = source.counters_for_metrics(&c, Process::Proxy).await.unwrap();
        assert_eq!(denied["coverage"], "permission_denied");
        assert_eq!(denied["history"], json!([]));
        assert!(denied.get("current").is_none());
        cancel.cancel();
        assert_eq!(
            source.counters(&c, Process::Proxy).await.unwrap_err().failure(),
            ConnectorFailure::QueryCancelled
        );
        stop.send(()).unwrap();
        server.await.unwrap();
    }
}

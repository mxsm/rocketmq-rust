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

//! Version-pinned symptom vocabulary. A family is authoritative, even when
//! a free-form title contains a resource name that looks like another symptom.

use super::{ControlPlaneRequestFailure, IncidentView, lag_target};

struct Rule {
    pack: &'static str,
    aliases: &'static [&'static str],
    kinds: &'static [&'static str],
}

impl Rule {
    fn base(&self) -> &'static str {
        self.pack.split_once(".v").map_or(self.pack, |(base, _)| base)
    }
}

const fn rule(pack: &'static str, aliases: &'static [&'static str], kinds: &'static [&'static str]) -> Rule {
    Rule { pack, aliases, kinds }
}

const BROKER_STORE: &[&str] = &["broker", "store"];
const GROUP: &[&str] = &["consumer_group", "consumer-groups"];
const TOPIC: &[&str] = &["topic", "topics"];
const CLUSTER: &[&str] = &["cluster", "clusters"];

// The base name and its current qualified ID are always exact matches.
// Keep specific multi-word phrases here, never naked "lag" or "recovery".
const RULES: &[Rule] = &[
    rule("cluster-topology.v1", &["topology", "集群拓扑"], CLUSTER),
    rule(
        "consumer-lag.v2",
        &[
            "consumerlag",
            "consumerlaghigh",
            "consumer-lag-high",
            "consumer-backlog",
            "消费积压",
            "消费延迟",
            "消费者积压",
        ],
        GROUP,
    ),
    rule("consumer-runtime.v1", &["rebalance", "消费重平衡"], GROUP),
    rule(
        "producer-connectivity.v1",
        &["producer-connection", "生产者连接"],
        &["producer_group", "producer"],
    ),
    rule(
        "broker-health.v1",
        &["broker-unavailable", "brokerdown", "broker-down", "broker-不可用"],
        &["broker"],
    ),
    rule(
        "message-path.v1",
        &["message-journey", "消息链路"],
        &["topic", "queue", "cluster"],
    ),
    rule(
        "telemetry-pipeline.v1",
        &["telemetry", "metric-pipeline"],
        &["telemetry", "cluster"],
    ),
    rule(
        "deployment-drift.v1",
        &["deployment", "部署漂移"],
        &["cluster", "pod", "node", "broker"],
    ),
    rule(
        "store-pressure.v3",
        &["disk-pressure", "磁盘压力", "存储压力"],
        BROKER_STORE,
    ),
    rule(
        "store-integrity.v1",
        &[
            "store-recovery",
            "storage-recovery",
            "commitlog-recovery",
            "存储完整性",
            "存储恢复",
        ],
        BROKER_STORE,
    ),
    rule("rocksdb-health.v1", &["rocksdb"], BROKER_STORE),
    rule("tiered-store.v1", &["tiered-storage", "分层存储"], BROKER_STORE),
    rule(
        "broker-ha.v1",
        &[
            "broker-ha-lag",
            "replica-lag",
            "replication-lag",
            "broker-复制延迟",
            "主从复制延迟",
            "副本延迟",
        ],
        &["broker"],
    ),
    rule(
        "controller-ha.v1",
        &["controller-quorum", "quorum-lost"],
        &["controller", "cluster"],
    ),
    rule(
        "namesrv-route.v2",
        &["nameserver-route", "namesrv", "路由异常"],
        &["name_server", "topic", "cluster"],
    ),
    rule(
        "send-latency.v3",
        &["send-delay", "producer-latency", "发送耗时", "发送延迟"],
        &["topic", "producer_group", "broker"],
    ),
    rule("proxy-connectivity.v1", &["proxy-connection", "grpc"], &["proxy"]),
    rule("static-topic-route.v1", &["static-topic", "mapping-epoch"], TOPIC),
    rule(
        "topic-subscription-config.v1",
        &["subscription-config", "filter-drift"],
        &["topic", "consumer_group"],
    ),
    rule(
        "retry-dlq.v1",
        &["retry", "dlq", "死信队列"],
        &["topic", "consumer_group"],
    ),
    rule(
        "transaction-message.v1",
        &["transaction", "half-message", "事务消息"],
        &["topic", "broker"],
    ),
    rule(
        "pop-revive.v1",
        &["pop", "revive"],
        &["topic", "consumer_group", "broker"],
    ),
    rule("timer-backlog.v1", &["timer", "定时消息积压"], &["topic", "broker"]),
    rule("queue-hotspot.v1", &["queue-skew", "队列热点"], &["topic", "queue"]),
    rule(
        "auth-failure.v1",
        &["authentication-failure", "certificate", "认证失败"],
        &["certificate", "cluster", "broker", "proxy"],
    ),
    rule(
        "runtime-saturation.v1",
        &["runtime-blocking", "运行时饱和"],
        &["runtime", "node", "broker", "pod"],
    ),
    rule("upgrade-readiness.v1", &["upgrade", "升级就绪"], CLUSTER),
    rule(
        "capacity-runway.v1",
        &["capacity", "runway", "容量预测"],
        &["cluster", "broker", "store"],
    ),
    rule("cold-data-flow.v1", &["cold-data", "冷数据"], BROKER_STORE),
    rule(
        "dr-readiness.v1",
        &["disaster-recovery", "灾难恢复", "灾备", "灾备就绪", "容灾就绪"],
        CLUSTER,
    ),
    rule("security-posture.v1", &["安全态势"], CLUSTER),
    rule(
        "change-regression.v1",
        &["变更回归"],
        &["cluster", "broker", "topic", "pod", "node"],
    ),
];

fn normalize(raw: &str) -> String {
    let mut name = String::with_capacity(raw.len());
    let mut separator = false;
    for (index, ch) in raw.char_indices() {
        // Keep a version suffix attached, but treat sentence punctuation as a boundary.
        let suffix = &raw.as_bytes()[index + ch.len_utf8()..];
        if ch.is_alphanumeric() || (ch == '.' && matches!(suffix, [b'v' | b'V', digit, ..] if digit.is_ascii_digit())) {
            if separator && !name.is_empty() {
                name.push('-');
            }
            name.push(ch.to_ascii_lowercase());
            separator = false;
        } else {
            separator = true;
        }
    }
    name
}

fn ambiguous() -> ControlPlaneRequestFailure {
    ControlPlaneRequestFailure::validation("diagnostic_pack_ambiguous", "choose a single symptom family")
}

fn mismatch() -> ControlPlaneRequestFailure {
    ControlPlaneRequestFailure::validation("diagnostic_target_mismatch", "verify the diagnostic target")
}

fn resolve(raw: &str, allow_hints: bool) -> Result<&'static Rule, ControlPlaneRequestFailure> {
    let name = normalize(raw);
    let mut hint = None;
    for rule in RULES {
        let base = rule.base();
        if name == rule.pack || name == base || rule.aliases.contains(&name.as_str()) {
            return Ok(rule);
        }
    }
    // A compound description may contain multiple aliases of the same pack.
    // Match complete tokens and reject conflicts independently of table order.
    let words = format!("-{name}-");
    for rule in RULES {
        let mut aliases = [rule.pack, rule.base()].into_iter().chain(rule.aliases.iter().copied());
        if aliases.any(|key| {
            words.match_indices(key).any(|(index, _)| {
                index > 0
                    && words.as_bytes()[index - 1] == b'-'
                    && words.as_bytes().get(index + key.len()) == Some(&b'-')
            })
        }) {
            if hint.is_some() {
                return Err(ambiguous());
            }
            hint = Some(rule);
        }
    }
    if allow_hints && let Some(rule) = hint {
        return Ok(rule);
    }
    Err(ControlPlaneRequestFailure::validation(
        "diagnostic_pack_unknown",
        "select a supported symptom family",
    ))
}

pub(super) fn select_pack(view: &IncidentView) -> Result<&'static str, ControlPlaneRequestFailure> {
    let incident = &view.incident;
    let linked = view.investigation.as_ref();
    let mut selected = None;
    for family in [
        incident.symptom_family.as_deref(),
        linked.map(|i| i.symptom_family.as_str()),
    ]
    .into_iter()
    .flatten()
    .filter(|family| !family.trim().is_empty())
    {
        let rule = resolve(family, false)?;
        if selected.is_some_and(|prior: &Rule| prior.pack != rule.pack) {
            return Err(ambiguous());
        }
        selected = Some(rule);
    }
    let rule = match selected {
        Some(rule) => rule,
        None => resolve(&incident.title, true)?,
    };
    let own = incident.resource.as_deref();
    let other = linked.and_then(|item| item.resource.as_deref());
    if rule.pack == "consumer-lag.v2" {
        lag_target(own, other).ok_or_else(mismatch)?;
    } else {
        validate_targets(rule, own, other)?;
    }
    Ok(rule.pack)
}

fn validate_targets(rule: &Rule, own: Option<&str>, other: Option<&str>) -> Result<(), ControlPlaneRequestFailure> {
    let mut prior: Option<(Option<&str>, &str)> = None;
    for target in [own, other].into_iter().flatten() {
        // Legacy incidents can have an untyped short name. Never strip
        // an incompatible explicit kind and query it as another object.
        if target.trim().is_empty() || target != target.trim() || target.contains(char::is_control) {
            return Err(mismatch());
        }
        let (kind, key) = match target.split_once([':', '/']) {
            Some((kind, key)) if rule.kinds.contains(&kind) || kind == rule.base() => (Some(kind), key),
            Some(_) => return Err(mismatch()),
            None => (None, target),
        };
        if key.trim().is_empty() || key != key.trim() || key.starts_with('/') || key.ends_with('/') {
            return Err(mismatch());
        }
        if let Some((previous_kind, previous_key)) = prior
            && (previous_key != key || (previous_kind.is_some() && kind.is_some() && previous_kind != kind))
        {
            return Err(mismatch());
        }
        prior = Some((kind, key));
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use rocketmq_sre_contracts::{ClusterId, Incident, TenantId};
    use rocketmq_sre_core::diagnostics::{active_pack_ids, full_registry};

    use super::*;

    fn view(family: Option<&str>, title: &str, resource: Option<&str>) -> IncidentView {
        let mut incident = Incident::new(TenantId::new(), ClusterId::new(), title, chrono::Utc::now());
        incident.symptom_family = family.map(str::to_owned);
        incident.resource = resource.map(str::to_owned);
        IncidentView {
            incident,
            investigation: None,
            timeline: Vec::new(),
            diagnosis_revisions: Vec::new(),
        }
    }

    #[test]
    fn pack_selection_covers_the_registry_and_unique_aliases() {
        let registry = full_registry().unwrap();
        let mut expected = active_pack_ids();
        expected.sort();
        let mut actual = RULES.iter().map(|rule| rule.pack.to_owned()).collect::<Vec<_>>();
        actual.sort();
        assert_eq!(actual, expected);
        for rule in RULES {
            assert!(registry.resolve(rule.pack).is_some());
            for label in [rule.pack, rule.base()].into_iter().chain(rule.aliases.iter().copied()) {
                assert_eq!(resolve(label, false).unwrap().pack, rule.pack, "{label}");
            }
        }
    }

    #[test]
    fn pack_selection_uses_full_families_before_title_hints() {
        for (family, target, pack) in [
            ("disaster-recovery", "cluster:alpha", "dr-readiness.v1"),
            ("Disaster  Recovery", "cluster:alpha", "dr-readiness.v1"),
            ("dr-readiness", "cluster:alpha", "dr-readiness.v1"),
            ("灾备就绪", "cluster:alpha", "dr-readiness.v1"),
            ("store-integrity", "store:disk1", "store-integrity.v1"),
            ("Store_Recovery", "broker:b1", "store-integrity.v1"),
            ("存储恢复", "broker:b1", "store-integrity.v1"),
            ("consumer_lag", "consumer_group:g/orders", "consumer-lag.v2"),
            ("消费积压", "consumer_group:g/orders", "consumer-lag.v2"),
            ("Broker HA Lag", "broker:b1", "broker-ha.v1"),
            ("主从复制延迟", "broker:b1", "broker-ha.v1"),
            ("SEND-latency", "topic:orders", "send-latency.v3"),
            ("发送延迟", "topic:orders", "send-latency.v3"),
        ] {
            let item = view(Some(family), "retry group with unrelated store pressure", Some(target));
            assert_eq!(select_pack(&item).unwrap(), pack, "{family}");
        }
    }

    #[test]
    fn pack_selection_checks_both_incident_and_linked_targets() {
        let rule = resolve("store-integrity", false).unwrap();
        for other in ["broker:b", "store:a", "b"] {
            assert_eq!(
                validate_targets(rule, Some("broker:a"), Some(other))
                    .unwrap_err()
                    .code(),
                "diagnostic_target_mismatch"
            );
        }
        validate_targets(rule, Some("broker:a"), Some("broker:a")).unwrap();
        validate_targets(rule, Some("broker:a"), Some("a")).unwrap();
    }

    #[test]
    fn pack_selection_rejects_conflicting_or_incomplete_hints() {
        for title in [
            "consumer lag and broker HA lag",
            "send latency vs consumer lag",
            "灾备、存储恢复",
            "dr-readiness.v1 vs store recovery",
            "Broker HA. Send latency",
            "Broker HA lag or send latency",
        ] {
            assert_eq!(
                select_pack(&view(None, title, None)).unwrap_err().code(),
                "diagnostic_pack_ambiguous"
            );
        }
        for title in [
            "unknown",
            "flag",
            "population",
            "latency",
            "recovery",
            "consumer-lag.v999",
        ] {
            assert_eq!(
                select_pack(&view(None, title, None)).unwrap_err().code(),
                "diagnostic_pack_unknown"
            );
        }
        for (family, resource) in [
            ("disaster-recovery", "store:disk"),
            ("consumer_lag", "topic:orders"),
            ("consumer_lag", "consumer_group:no-topic"),
            ("store-integrity", "broker:"),
            ("broker-ha-lag", "consumer_group:g/orders"),
        ] {
            assert_eq!(
                select_pack(&view(Some(family), "lag", Some(resource)))
                    .unwrap_err()
                    .code(),
                "diagnostic_target_mismatch"
            );
        }
        assert_eq!(
            select_pack(&view(None, "Investigate broker HA lag.", Some("broker:b1"))).unwrap(),
            "broker-ha.v1"
        );
    }
}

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

use rocketmq_admin_core::client_adapter::services::topic::{TopicUpdateReport, TopicUpdateStep};

use super::{CommandResultViewModel, TableMetrics, TableViewModel, TopicUpdateStatus};

impl CommandResultViewModel {
    pub(crate) fn topic_update(report: TopicUpdateReport, local_failure: Option<&'static str>) -> Self {
        Self::change_report("Topic update", report, local_failure, Vec::new())
    }

    pub(crate) fn change_report(
        label: &'static str,
        report: TopicUpdateReport,
        local_failure: Option<&'static str>,
        refresh: Vec<String>,
    ) -> Self {
        let status = report.status();
        let reason = if report.all_conflicted() { " · conflict" } else { "" };
        let title = format!(
            "{label} · {}{reason} · {}",
            status.as_str(),
            report.topic.escape_debug()
        );
        let mut rows = report
            .brokers
            .into_iter()
            .map(|broker| step(&broker.broker, broker.result))
            .collect::<Vec<_>>();
        if let Some(order) = report.order {
            rows.push(step("NameServer order", order));
        }
        for line in refresh {
            rows.push(vec!["Refreshed".into(), "conflict".into(), line]);
        }
        if let Some(message) = local_failure {
            rows.push(vec!["Local".into(), "failed".into(), message.into()]);
        }
        Self::Table(TableViewModel {
            title,
            headers: vec!["Target".into(), "Status".into(), "Detail".into()],
            rows,
            metrics: Some(TableMetrics::TopicUpdate(status)),
        })
    }

    pub(crate) fn topic_update_status(&self) -> Option<TopicUpdateStatus> {
        match self {
            Self::Table(TableViewModel {
                metrics: Some(TableMetrics::TopicUpdate(status)),
                ..
            }) => Some(*status),
            _ => None,
        }
    }
}

fn step(target: &str, result: TopicUpdateStep) -> Vec<String> {
    vec![
        target.escape_debug().to_string(),
        result.outcome.as_str().into(),
        result.detail.into(),
    ]
}

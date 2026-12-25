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

//! One native presentation of returned Trace records, with no inferred causal graph.

use crate::i18n::{tr, tr_format};
use crate::state::Loadable;
use gpui::{App, InteractiveElement as _, ParentElement as _, Styled as _, div};
use gpui_component::ActiveTheme as _;
use rocketmq_dashboard_common::{MessageTextPreview, MessageTrace};

pub(crate) fn render(state: &Loadable<MessageTrace>, cx: &App) -> gpui::Div {
    let body = div().w_full().min_w_0().flex().flex_col().gap_3().text_sm();
    let trace = match state {
        Loadable::Failed { error, .. } => {
            return body.child(text(error.localized_summary().to_owned()).debug_selector(|| "trace-error".into()));
        }
        Loadable::InitialLoading | Loadable::Refreshing(_) => {
            return body.child(text(tr("Loading Trace records…").into()).debug_selector(|| "trace-loading".into()));
        }
        Loadable::Idle | Loadable::Empty => return body.child(tr("Select a candidate message to load its Trace.")),
        Loadable::Ready(trace) => trace,
    };
    let mut body = body
        .child(text(tr_format!(
            "Topic: %{topic} · Message ID: %{id}",
            topic = trace.identity.topic,
            id = trace.identity.message_id
        )))
        .child(text(tr_format!("Trace Topic: %{topic}", topic = trace.trace_topic)));
    let Some(producer_id) = &trace.producer_message_id else {
        return body.child(
            text(
                tr("The verified message has no producer ID. A physical offset alone cannot identify its Trace records.")
                    .into(),
            )
            .debug_selector(|| "trace-no-producer-id".into()),
        );
    };
    body = body
        .child(text(tr_format!("Producer ID: %{id}", id = producer_id.display())))
        .child(text(tr("Client-reported records indexed by this producer ID. Reused IDs can cover several sends; no edges or end-to-end latency are inferred.").into()));
    if !trace.trace_topic_found {
        return body.child(
            text(tr("No route was returned for this Trace Topic.").into())
                .debug_selector(|| "trace-topic-absent".into()),
        );
    }
    if trace.limit_reached {
        body = body.child(
            text(tr("Trace preview limit reached. Additional records may exist.").into())
                .debug_selector(|| "trace-truncated".into()),
        );
    }
    if !trace.unanswered_brokers.is_empty() {
        body = body.child(
            text(tr_format!(
                "Partial read; unanswered Brokers: %{brokers}",
                brokers = trace
                    .unanswered_brokers
                    .iter()
                    .map(MessageTextPreview::display)
                    .collect::<Vec<_>>()
                    .join(", ")
            ))
            .debug_selector(|| "trace-partial".into()),
        );
    }
    if trace.nodes.is_empty() {
        return body.child(
            text(tr("No Trace records returned for this producer ID.").into()).debug_selector(|| "trace-empty".into()),
        );
    }
    body.children(trace.nodes.iter().enumerate().map(|(index, node)| {
        let status = match node.success {
            Some(true) => tr("Succeeded"),
            Some(false) => tr("Failed"),
            None => tr("Unknown"),
        };
        let mut card = div()
            .id(("trace-node", index))
            .debug_selector(move || format!("trace-node-{index}"))
            .w_full()
            .min_w_0()
            .p_3()
            .border_1()
            .border_color(cx.theme().border)
            .rounded_md()
            .flex()
            .flex_col()
            .gap_1()
            .child(text(format!("{} · {}", tr(node.step.label()), label(&node.group))))
            .child(text(tr_format!(
                "Timestamp (UTC): %{time} · Status: %{status}",
                time = node.timestamp.map_or_else(|| tr("Unknown").into(), format_time),
                status = status
            )))
            .child(text(tr_format!(
                "Reported duration: %{duration}",
                duration = node
                    .cost_time_ms
                    .map_or_else(|| tr("Unknown").into(), |value| format!("{value} ms"))
            )));
        for (name, value) in [
            (tr("Client host"), &node.client_host),
            (tr("Store host"), &node.store_host),
            (tr("Offset Message ID"), &node.offset_message_id),
            (tr("Transaction state"), &node.transaction_state),
        ] {
            if let Some(value) = value {
                card = card.child(text(tr_format!(
                    "%{name}: %{value}",
                    name = name,
                    value = value.display()
                )));
            }
        }
        if let Some(retries) = node.retry_times {
            card = card.child(text(tr_format!("Reported retry count: %{retries}", retries = retries)));
        }
        card
    }))
}

fn label(value: &Option<MessageTextPreview>) -> String {
    value
        .as_ref()
        .map_or_else(|| tr("Unknown group").into(), MessageTextPreview::display)
}
fn text(value: String) -> gpui::Div {
    div()
        .w_full()
        .min_w_0()
        .overflow_hidden()
        .whitespace_normal()
        .child(value)
}

pub(crate) fn format_time(value: i64) -> String {
    chrono::DateTime::from_timestamp_millis(value).map_or_else(
        || tr("Unknown").into(),
        |time| time.format("%Y-%m-%d %H:%M:%S").to_string(),
    )
}

/// The same time with milliseconds.
pub(crate) fn precise_time(value: i64) -> String {
    chrono::DateTime::from_timestamp_millis(value).map_or_else(
        || tr("Unknown").into(),
        |time| time.format("%Y-%m-%d %H:%M:%S%.3f").to_string(),
    )
}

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

//! The Trace records that clients reported for one message. The order is only the reported time.

use crate::{
    components::{
        figures::{fact, grouped, section},
        states::{self, NoAction, NoticeTone},
        status_badge::{self, BadgeTone},
    },
    i18n::{tr, tr_format},
    state::{Loadable, UiErrorCode},
    theme::{ActivePalette as _, NumericText as _},
};
use gpui::{
    App, ClickEvent, Div, InteractiveElement as _, ParentElement as _, Styled as _, Window, div,
    prelude::FluentBuilder as _, px,
};
use gpui_component::{StyledExt as _, spinner::Spinner};
use rocketmq_dashboard_common::{MessageTextPreview, MessageTrace, MessageTraceNode, MessageTraceStep};

/// `idle` is the title and the text shown before a read.
pub(crate) fn render(
    state: &Loadable<MessageTrace>,
    idle: (&str, &str),
    retry: impl Fn(&ClickEvent, &mut Window, &mut App) + 'static,
    cx: &App,
) -> Div {
    match state {
        Loadable::Failed { error, .. } => {
            let title = if error.code() == UiErrorCode::Validation {
                "The Trace read was rejected"
            } else {
                "The Trace could not be loaded"
            };
            states::error_state(tr(title), error.localized_summary(), Some(retry), None::<NoAction>, cx)
                .debug_selector(|| "trace-error".into())
        }
        Loadable::InitialLoading | Loadable::Refreshing(_) => div()
            .debug_selector(|| "trace-loading".into())
            .py_4()
            .flex()
            .items_center()
            .gap_2()
            .text_sm()
            .text_color(cx.palette().secondary_text)
            .child(Spinner::new())
            .child(tr("Loading Trace records…")),
        Loadable::Idle | Loadable::Empty => states::empty_state(tr(idle.0), tr(idle.1), cx),
        Loadable::Ready(trace) => render_trace(trace, cx),
    }
}

fn render_trace(trace: &MessageTrace, cx: &App) -> Div {
    let body = div().w_full().min_w_0().flex().flex_col().gap_3();
    let Some(producer_id) = &trace.producer_message_id else {
        return body.child(
            states::empty_state(
                tr("No producer ID"),
                tr("The message has no ID from its producer. Trace records are indexed by this ID, so they cannot be found."),
                cx,
            )
            .debug_selector(|| "trace-no-producer-id".into()),
        );
    };
    let body = body
        .child(fact(tr("Producer ID"), producer_id.display(), cx))
        .child(fact(tr("Trace Topic"), trace.trace_topic.clone(), cx));
    if !trace.trace_topic_found {
        return body.child(
            states::empty_state(
                tr("The Trace Topic does not exist"),
                tr("The NameServer has no route for it. Check its name and whether the Brokers have Trace turned on."),
                cx,
            )
            .debug_selector(|| "trace-topic-absent".into()),
        );
    }
    let sends = trace
        .nodes
        .iter()
        .filter(|node| node.step == MessageTraceStep::Publish)
        .count();
    let body = body
        .when(!trace.unanswered_brokers.is_empty(), |body| {
            let brokers: Vec<_> = trace.unanswered_brokers.iter().map(MessageTextPreview::display).collect();
            body.child(
                states::notice(
                    NoticeTone::Warning,
                    tr_format!(
                        "Records can be missing, because these Brokers did not answer: %{brokers}",
                        brokers = brokers.join(", ")
                    ),
                    cx,
                )
                .debug_selector(|| "trace-partial".into()),
            )
        })
        .when(trace.limit_reached, |body| {
            body.child(
                states::notice(
                    NoticeTone::Warning,
                    tr("A read limit was reached: 32 Brokers, 64 Trace messages of each Broker or 128 records. There can be more records."),
                    cx,
                )
                .debug_selector(|| "trace-truncated".into()),
            )
        })
        .when(sends > 1, |body| {
            body.child(
                states::notice(
                    NoticeTone::Info,
                    tr_format!(
                        "%{count} sends were reported with this producer ID. A consumer record can belong to each of them.",
                        count = sends
                    ),
                    cx,
                )
                .debug_selector(|| "trace-reused-id".into()),
            )
        });
    if trace.nodes.is_empty() {
        return body.child(
            states::empty_state(
                tr("No Trace records"),
                tr("No client reported a record with this producer ID, or the records have expired."),
                cx,
            )
            .debug_selector(|| "trace-empty".into()),
        );
    }
    // The nodes without a time are at the end. They have no place in the order.
    let timed = trace.nodes.iter().take_while(|node| node.timestamp.is_some()).count();
    let nodes = |range: std::ops::Range<usize>| {
        div()
            .w_full()
            .min_w_0()
            .flex()
            .flex_col()
            .children(range.clone().map(|index| {
                let joined = index + 1 < range.end && index < timed;
                render_node(index, &trace.nodes[index], &trace.identity.message_id, joined, cx)
            }))
    };
    body.child(
        div()
            .w_full()
            .whitespace_normal()
            .text_xs()
            .text_color(cx.palette().auxiliary_text)
            .child(tr("Records as the clients reported them, sorted by their time (UTC). The line shows no cause and no latency.")),
    )
    .when(timed > 0, |body| body.child(nodes(0..timed)))
    .when(timed < trace.nodes.len(), |body| {
        body.child(
            div()
                .debug_selector(|| "trace-untimed".into())
                .w_full()
                .flex()
                .flex_col()
                .gap_2()
                .child(section(tr("Records without a time"), None::<Div>, cx))
                .child(nodes(timed..trace.nodes.len())),
        )
    })
}

fn render_node(index: usize, node: &MessageTraceNode, message_id: &str, joined: bool, cx: &App) -> Div {
    let palette = cx.palette();
    let (color, status) = match node.success {
        Some(true) => (palette.success.base, tr("Succeeded")),
        Some(false) => (palette.danger.base, tr("Failed")),
        None => (palette.auxiliary_text, tr("Unknown")),
    };
    let detail = |name: &str, value: String| tr_format!("%{name}: %{value}", name = name, value = value);
    let duration = node
        .cost_time_ms
        .map_or_else(|| tr("Unknown").to_owned(), |value| format!("{} ms", grouped(value)));
    let mut details = vec![
        detail(tr("Status"), status.to_owned()),
        detail(tr("Reported duration"), duration),
    ];
    details.extend(
        node.retry_times
            .map(|retries| detail(tr("Reported retry count"), grouped(retries))),
    );
    for (name, value) in [
        ("Transaction state", &node.transaction_state),
        ("Client host", &node.client_host),
        ("Store host", &node.store_host),
        ("Offset Message ID", &node.offset_message_id),
    ] {
        details.extend(value.as_ref().map(|value| detail(tr(name), value.display())));
    }
    let selected = node
        .offset_message_id
        .as_ref()
        .is_some_and(|id| !id.truncated && id.text == message_id);
    let rail = div()
        .flex_none()
        .w(px(10.))
        .flex()
        .flex_col()
        .items_center()
        .child(div().flex_none().mt(px(6.)).size(px(8.)).rounded_full().bg(color))
        .when(joined, |rail| {
            rail.child(
                div()
                    .flex_1()
                    .mt_1()
                    .w(px(6.))
                    .ml(px(5.))
                    .border_l_1()
                    .border_dashed()
                    .border_color(palette.dim),
            )
        });
    let title = div()
        .w_full()
        .flex()
        .flex_wrap()
        .items_center()
        .gap_x_2()
        .child(
            div()
                .font_semibold()
                .text_color(palette.heading)
                .child(tr(node.step.label())),
        )
        .when(node.success == Some(false), |title| {
            title.child(status_badge::render(tr("Failed"), BadgeTone::Danger, cx))
        })
        .when(selected, |title| {
            title.child(
                status_badge::render(tr("This message"), BadgeTone::Accent, cx)
                    .debug_selector(|| "trace-this-message".into()),
            )
        })
        .child(div().flex_1())
        .child(
            div().text_xs().numeric().text_color(palette.secondary_text).child(
                node.timestamp
                    .map_or_else(|| tr("Time unknown").to_owned(), precise_time),
            ),
        );
    div()
        .debug_selector(move || format!("trace-node-{index}"))
        .w_full()
        .min_w_0()
        .flex()
        .gap_3()
        .child(rail)
        .child(
            div()
                .flex_1()
                .min_w_0()
                .pb_4()
                .flex()
                .flex_col()
                .gap_1()
                .text_sm()
                .child(title)
                .child(
                    div().w_full().whitespace_normal().text_color(palette.text).child(
                        node.group
                            .as_ref()
                            .map_or_else(|| tr("Unknown group").to_owned(), MessageTextPreview::display),
                    ),
                )
                .child(
                    div()
                        .w_full()
                        .whitespace_normal()
                        .text_xs()
                        .text_color(palette.auxiliary_text)
                        // One text, because values that wrap collapse in a row of several elements.
                        .child(details.join(" · ")),
                ),
        )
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

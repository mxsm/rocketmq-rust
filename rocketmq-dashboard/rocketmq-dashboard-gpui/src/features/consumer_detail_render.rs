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

//! Typed Consumer clients, queue progress and per-Broker configuration presentation.
use super::{ConsumerDetail, ConsumerDetailIntent, loading_or_empty, observation_notice};
use crate::components::{figures, focus_button::focus_button, states};
use crate::features::consumers::{failure_code_label, failure_stage_label};
use crate::i18n::{tr, tr_format};
use crate::{route::AppRoute, state::Loadable, theme::ActivePalette as _};
use gpui::prelude::FluentBuilder as _;
use gpui::{Context, InteractiveElement as _, ParentElement as _, Styled as _, Window, div, px};
use gpui_component::{
    ActiveTheme as _, Disableable as _, Sizable as _, StyledExt as _, button::ButtonVariants as _,
    scroll::ScrollableElement as _,
};
use rocketmq_dashboard_common::{
    CapabilityAvailability, ConsumerConfigSnapshot, ConsumerDiagnosticKind, ConsumerObservationState,
    ConsumerProgressRow, ConsumerRetryPolicy,
};

impl ConsumerDetail {
    pub(super) fn render_clients(&self, cx: &mut Context<Self>) -> gpui::Div {
        let Some(observation) = self.store.clients.state.value() else {
            return loading_or_empty(&self.store.clients.state);
        };
        let palette = cx.palette();
        let body = div()
            .w_full()
            .min_w_0()
            .flex()
            .flex_col()
            .gap_4()
            .children(observation_notice(observation, cx));
        let Some(clients) = observation.value() else {
            return body.children(self.render_diagnostic(cx));
        };
        body.child(figures::section(
            tr("Online clients"),
            Some(
                div()
                    .text_sm()
                    .text_color(palette.auxiliary_text)
                    .child(clients.clients.len().to_string()),
            ),
            cx,
        ))
        .children(
            clients
                .clients
                .iter()
                .enumerate()
                .map(|(index, client)| self.render_client(index, client, cx)),
        )
        .when(clients.clients.is_empty(), |body| {
            body.child(
                div()
                    .text_sm()
                    .text_color(palette.secondary_text)
                    .child(tr("No client was observed for this group.")),
            )
        })
        .children(self.render_diagnostic(cx))
        .child(figures::section(tr("Subscriptions"), None::<gpui::Div>, cx))
        .child(render_subscriptions(&clients.subscriptions, cx))
    }

    fn render_client(
        &self,
        index: usize,
        client: &rocketmq_dashboard_common::ConsumerClientObservation,
        cx: &mut Context<Self>,
    ) -> gpui::Div {
        let palette = cx.palette();
        let diagnose = |kind: ConsumerDiagnosticKind, cx: &mut Context<Self>| {
            let (id, selector, label) = match kind {
                ConsumerDiagnosticKind::RunningInfo => {
                    ("running-info", "consumer-running-info", "Running Info · Direct")
                }
                ConsumerDiagnosticKind::Jstack => ("jstack", "consumer-jstack", "JStack · Direct"),
            };
            let client = client.identity.clone();
            focus_button((id, index))
                .debug_selector(move || format!("{selector}-{index}"))
                .label(tr(label))
                .disabled(self.capabilities.diagnostics != rocketmq_dashboard_common::CapabilityAvailability::Available)
                .small()
                .outline()
                .on_click(cx.listener(move |detail, _, _, cx| detail.load_diagnostic(client.clone(), kind, cx)))
        };
        div()
            .w_full()
            .min_w_0()
            .p_3()
            .rounded_lg()
            .border_1()
            .border_color(palette.rule)
            .flex()
            .flex_col()
            .gap_2()
            .child(
                div()
                    .w_full()
                    .min_w_0()
                    .flex()
                    .items_start()
                    .gap_2()
                    .child(
                        div()
                            .flex_1()
                            .min_w_0()
                            .whitespace_normal()
                            .text_sm()
                            .font_medium()
                            .text_color(palette.heading)
                            .debug_selector(move || format!("consumer-client-identity-{index}"))
                            .child(client.identity.as_str().to_owned()),
                    )
                    .child(
                        self.copy_button(
                            ("copy-consumer-client", index),
                            "Copy client ID",
                            client.identity.as_str().to_owned(),
                            cx,
                        )
                        .flex_none()
                        .debug_selector(move || format!("consumer-copy-client-{index}")),
                    ),
            )
            .child(
                div()
                    .w_full()
                    .min_w_0()
                    .flex()
                    .items_start()
                    .gap_2()
                    .text_sm()
                    .text_color(palette.secondary_text)
                    .child(
                        div()
                            .flex_1()
                            .min_w_0()
                            .whitespace_normal()
                            .child(client.address.clone()),
                    )
                    .child(
                        self.copy_button(
                            ("copy-consumer-address", index),
                            "Copy address",
                            client.address.clone(),
                            cx,
                        )
                        .flex_none(),
                    ),
            )
            .child(div().text_sm().text_color(palette.auxiliary_text).child(format!(
                "{} · {} (v{})",
                client.language, client.version_description, client.version
            )))
            .child(
                div()
                    .w_full()
                    .min_w_0()
                    .flex()
                    .flex_wrap()
                    .gap_2()
                    .child(diagnose(ConsumerDiagnosticKind::RunningInfo, cx))
                    .child(diagnose(ConsumerDiagnosticKind::Jstack, cx)),
            )
    }

    /// The result of the last diagnostic with the client it belongs to. It comes directly from
    /// that client, whatever scope the list uses.
    fn render_diagnostic(&self, cx: &mut Context<Self>) -> Option<gpui::Div> {
        let client = self.store.diagnostic_client.clone()?;
        let kind = self.store.diagnostic_kind?;
        let palette = cx.palette();
        let title = match kind {
            ConsumerDiagnosticKind::RunningInfo => tr("Running Info · Direct"),
            ConsumerDiagnosticKind::Jstack => tr("JStack · Direct"),
        };
        let clear = focus_button("consumer-diagnostic-clear")
            .debug_selector(|| "consumer-diagnostic-clear".to_owned())
            .label(tr("Clear"))
            .small()
            .ghost()
            .on_click(cx.listener(|detail, _, _, cx| {
                detail.diagnostic_task = None;
                detail.store.clear_diagnostic();
                cx.notify();
            }));
        let body = div()
            .debug_selector(|| "consumer-diagnostic".to_owned())
            .w_full()
            .min_w_0()
            .p_3()
            .rounded_lg()
            .bg(palette.faint)
            .flex()
            .flex_col()
            .gap_3()
            .child(figures::section(title, Some(clear), cx))
            .child(
                div()
                    .w_full()
                    .min_w_0()
                    .whitespace_normal()
                    .text_xs()
                    .text_color(palette.auxiliary_text)
                    .child(client.as_str().to_owned()),
            );
        Some(match &self.store.diagnostic.state {
            Loadable::Failed { previous: None, error } => {
                let retryable = error.is_retryable();
                body.child(
                    states::notice(states::NoticeTone::Danger, error.localized_summary().to_owned(), cx).when(
                        retryable,
                        |notice| {
                            notice.child(
                                focus_button("retry-consumer-diagnostic")
                                    .debug_selector(|| "retry-consumer-diagnostic".to_owned())
                                    .label(tr("Retry"))
                                    .small()
                                    .outline()
                                    .on_click(cx.listener(move |detail, _, _, cx| {
                                        detail.load_diagnostic(client.clone(), kind, cx)
                                    })),
                            )
                        },
                    ),
                )
            }
            state => match state.value() {
                Some(payload) => body.child(render_payload(payload, cx)),
                None => body.child(loading_or_empty(state)),
            },
        })
    }

    /// One row for each Topic and cluster, because a reset or a skip changes exactly one of them.
    pub(super) fn render_offset_actions(&self, cx: &mut Context<Self>) -> gpui::Div {
        let Some(observation) = self.store.offset_actions.state.value() else {
            return loading_or_empty(&self.store.offset_actions.state);
        };
        let palette = cx.palette();
        let available = self.capabilities.offset_actions == CapabilityAvailability::Available;
        let body = div()
            .w_full()
            .min_w_0()
            .flex()
            .flex_col()
            .gap_4()
            .children(observation_notice(observation, cx))
            .when(!available, |body| {
                body.child(read_only_notice(cx))
            })
            .child(
                detail_text(tr(
                    "An action changes the offsets of one Topic in one cluster. The result is shown for each queue, and a partial result is never repeated automatically.",
                ))
                .text_sm()
                .text_color(palette.secondary_text),
            );
        let Some(progress) = observation.value() else {
            return body;
        };
        let targets = offset_targets(&progress.rows, |broker| self.exact_cluster_for_broker(broker));
        if targets.is_empty() {
            return body.child(
                div()
                    .text_sm()
                    .text_color(palette.auxiliary_text)
                    .child(tr("This group has no consumer offsets.")),
            );
        }
        body.child(
            div()
                .w_full()
                .min_w_0()
                .children(targets.into_iter().enumerate().map(|(index, target)| {
                    let facts = tr_format!(
                        "%{cluster} · queues: %{queues} · lag: %{lag}",
                        cluster = target.cluster.clone().unwrap_or_else(|| tr_format!(
                            "Unknown cluster of %{brokers}",
                            brokers = target.brokers.join(", ")
                        )),
                        queues = target.queues,
                        lag = figures::grouped(target.lag),
                    );
                    div()
                        .w_full()
                        .min_w_0()
                        .py_3()
                        .border_b_1()
                        .border_color(palette.rule)
                        .flex()
                        .flex_wrap()
                        .items_center()
                        .gap_2()
                        .child(
                            div()
                                .flex_1()
                                .min_w(px(180.))
                                .text_sm()
                                .child(
                                    detail_text(target.topic.clone())
                                        .font_medium()
                                        .text_color(palette.heading),
                                )
                                .child(detail_text(facts).text_xs().text_color(palette.auxiliary_text)),
                        )
                        .when_some(target.cluster.filter(|_| available), |row, cluster| {
                            let action = |skip: bool, cx: &mut Context<Self>| {
                                let (id, label) = if skip {
                                    ("consumer-skip-offset", "Skip accumulated")
                                } else {
                                    ("consumer-reset-offset", "Reset offset")
                                };
                                let (topic, cluster) = (target.topic.clone(), cluster.clone());
                                focus_button((id, index))
                                    .debug_selector(move || format!("{id}-{index}"))
                                    .label(tr(label))
                                    .small()
                                    .outline()
                                    .disabled(self.mutation_task.is_some())
                                    .on_click(cx.listener(move |detail, _, window, cx| {
                                        detail.request_offset_action(topic.clone(), cluster.clone(), skip, window, cx);
                                    }))
                            };
                            row.child(action(false, cx)).child(action(true, cx))
                        })
                })),
        )
    }

    pub(super) fn render_configuration(&self, _window: &mut Window, cx: &mut Context<Self>) -> gpui::Div {
        let Some(configuration) = self.store.configuration.state.value() else {
            return loading_or_empty(&self.store.configuration.state);
        };
        let differences = configuration.differing_fields();
        let editable = self.capabilities.edit == CapabilityAvailability::Available;
        let complete = configuration.observation == ConsumerObservationState::Complete;
        div()
            .w_full()
            .min_w_0()
            .flex()
            .flex_col()
            .gap_4()
            .when(!complete, |body| {
                body.child(
                    states::notice(
                        states::NoticeTone::Warning,
                        tr("The configuration of some Brokers could not be read. They can differ from the ones below."),
                        cx,
                    )
                    .children(configuration.failures.iter().map(|failure| {
                        detail_text(format!(
                            "{} · {} · {}",
                            failure.target,
                            failure_stage_label(failure.stage),
                            failure_code_label(failure.code)
                        ))
                        .text_xs()
                    })),
                )
            })
            .when(!differences.is_empty(), |body| {
                body.child(states::notice(
                    states::NoticeTone::Warning,
                    tr_format!(
                        "The Brokers have different values for: %{fields}",
                        fields = differences
                            .iter()
                            .map(|field| field_label(field))
                            .collect::<Vec<_>>()
                            .join(", "),
                    ),
                    cx,
                ))
            })
            .when(!editable, |body| body.child(read_only_notice(cx)))
            .children(
                configuration
                    .snapshots
                    .iter()
                    .enumerate()
                    .map(|(index, snapshot)| self.render_snapshot(index, snapshot, &differences, editable, cx)),
            )
    }

    fn render_snapshot(
        &self,
        index: usize,
        snapshot: &ConsumerConfigSnapshot,
        differences: &[&'static str],
        editable: bool,
        cx: &mut Context<Self>,
    ) -> gpui::Div {
        let palette = cx.palette();
        let target = &snapshot.identity.target;
        let values = snapshot.entries;
        let read_only = &snapshot.read_only;
        let on_off = |value: bool| tr(if value { "On" } else { "Off" }).to_owned();
        let field = |name: &'static str, value: String| {
            let row = figures::fact(field_label(name), value, cx);
            if differences.contains(&name) {
                row.bg(palette.warning.surface)
            } else {
                row
            }
        };
        let topics = if read_only.subscribed_topics.is_empty() {
            tr("None reported").to_owned()
        } else {
            read_only.subscribed_topics.join(", ")
        };
        let selected = snapshot.clone();
        let versioned = snapshot.generation.is_some();
        div()
            .w_full()
            .min_w_0()
            .p_4()
            .rounded_lg()
            .border_1()
            .border_color(palette.rule)
            .flex()
            .flex_col()
            .gap_2()
            .child(figures::section(
                format!("{} / {}", target.cluster_name(), target.broker_name()),
                (editable && versioned).then(|| {
                    focus_button(("consumer-edit-config", index))
                        .debug_selector(move || format!("consumer-edit-config-{index}"))
                        .label(tr("Edit this Broker"))
                        .small()
                        .outline()
                        .disabled(self.mutation_task.is_some())
                        .on_click(cx.listener(move |detail, _, window, cx| {
                            detail.open_config_dialog(selected.clone(), window, cx)
                        }))
                }),
                cx,
            ))
            .child(div().text_xs().text_color(palette.auxiliary_text).child(tr_format!(
                "%{address} · version %{version}",
                address = target.broker_address(),
                version = figures::version(snapshot.generation),
            )))
            .child(field("consume_enable", on_off(values.consume_enable)))
            .child(field("consume_from_min_enable", on_off(values.consume_from_min_enable)))
            .child(field(
                "consume_broadcast_enable",
                on_off(values.consume_broadcast_enable),
            ))
            .child(field("consume_message_orderly", on_off(values.consume_message_orderly)))
            .child(field("retry_max_times", values.retry_max_times.to_string()))
            .child(field("retry_queue_nums", values.retry_queue_nums.to_string()))
            .child(field(
                "consume_timeout_minutes",
                values.consume_timeout_minutes.to_string(),
            ))
            .child(field("broker_id", values.broker_id.to_string()))
            .child(field(
                "which_broker_when_consume_slowly",
                values.which_broker_when_consume_slowly.to_string(),
            ))
            .child(
                div()
                    .mt_2()
                    .text_sm()
                    .font_medium()
                    .text_color(palette.heading)
                    .child(tr("Read only")),
            )
            .child(field(
                "notify_consumer_ids_changed_enable",
                on_off(values.notify_consumer_ids_changed_enable),
            ))
            .child(field("group_sys_flag", values.group_sys_flag.to_string()))
            .child(field("retry_policy", retry_policy(&read_only.retry_policy)))
            .child(field("subscribed_topics", topics))
            .children(
                read_only
                    .attributes
                    .iter()
                    .map(|(key, value)| figures::fact(key.clone(), value.clone(), cx)),
            )
            .when(editable && !versioned, |card| {
                card.child(
                    states::notice(states::NoticeTone::Info, tr(figures::NO_VERSION), cx)
                        .debug_selector(move || format!("consumer-config-no-version-{index}")),
                )
            })
            .when(read_only.truncated, |card| {
                card.child(
                    div()
                        .text_xs()
                        .text_color(palette.auxiliary_text)
                        .child(tr("Read-only details truncated to the display budget.")),
                )
            })
    }
}

/// The Brokers are read through the NameServer. That does not allow changes for a Proxy connection.
fn read_only_notice(cx: &mut Context<ConsumerDetail>) -> gpui::Div {
    states::notice(
        states::NoticeTone::Info,
        tr("Read only while consumer queries use a Proxy. Return to the NameServer to change something."),
        cx,
    )
    .debug_selector(|| "consumer-read-only".to_owned())
    .child(
        focus_button("consumer-read-only-open")
            .debug_selector(|| "consumer-read-only-open".to_owned())
            .label(tr("Proxy settings"))
            .small()
            .outline()
            .on_click(cx.listener(|_, _, _, cx| cx.emit(ConsumerDetailIntent::Navigate(AppRoute::Proxy)))),
    )
}

/// The queues that one offset action changes together.
#[derive(Debug, PartialEq, Eq)]
struct OffsetTarget {
    topic: String,
    /// `None` when the Brokers of these queues do not belong to exactly one known cluster.
    cluster: Option<String>,
    brokers: Vec<String>,
    queues: usize,
    lag: i64,
}

/// Groups queues by Topic and cluster. The order does not depend on the lag, so a refresh does not
/// move a row under the pointer.
fn offset_targets(rows: &[ConsumerProgressRow], cluster_of: impl Fn(&str) -> Option<String>) -> Vec<OffsetTarget> {
    let mut targets = std::collections::BTreeMap::<(String, Option<String>), OffsetTarget>::new();
    for row in rows {
        let cluster = cluster_of(&row.broker_name);
        let target = targets
            .entry((row.topic.clone(), cluster.clone()))
            .or_insert_with(|| OffsetTarget {
                topic: row.topic.clone(),
                cluster,
                brokers: Vec::new(),
                queues: 0,
                lag: 0,
            });
        target.queues += 1;
        target.lag = target.lag.saturating_add(row.delta);
        if !target.brokers.contains(&row.broker_name) {
            target.brokers.push(row.broker_name.clone());
        }
    }
    targets.into_values().collect()
}

fn field_label(field: &str) -> &'static str {
    match field {
        "consume_enable" => tr("Consume enabled"),
        "consume_from_min_enable" => tr("Consume from minimum"),
        "consume_broadcast_enable" => tr("Broadcast consume"),
        "consume_message_orderly" => tr("Orderly consume"),
        "retry_max_times" => tr("Maximum retries"),
        "retry_queue_nums" => tr("Retry queues"),
        "consume_timeout_minutes" => tr("Consume timeout (minutes)"),
        "broker_id" => tr("Broker ID"),
        "which_broker_when_consume_slowly" => tr("Slow consumer Broker ID"),
        "notify_consumer_ids_changed_enable" => tr("Notify about changed client IDs"),
        "group_sys_flag" => tr("System flag"),
        "retry_policy" => tr("Retry policy"),
        "subscribed_topics" => tr("Subscribed Topics"),
        _ => tr("Attributes"),
    }
}

fn retry_policy(policy: &ConsumerRetryPolicy) -> String {
    match policy {
        ConsumerRetryPolicy::DefaultCustomized => tr("Default customized retry policy").to_owned(),
        ConsumerRetryPolicy::DefaultFallback => {
            tr("Exponential selected without settings; Broker default fallback").to_owned()
        }
        ConsumerRetryPolicy::Customized { delays_ms } => tr_format!(
            "Customized retry delays (ms): %{delays_ms}",
            delays_ms = format!("{delays_ms:?}"),
        ),
        ConsumerRetryPolicy::Exponential {
            initial_ms,
            maximum_ms,
            multiplier,
        } => tr_format!(
            "Exponential retry: initial=%{initial_ms} ms, maximum=%{maximum_ms} ms, multiplier=%{multiplier}",
            initial_ms = initial_ms,
            maximum_ms = maximum_ms,
            multiplier = multiplier,
        ),
    }
}

fn detail_text(value: impl Into<String>) -> gpui::Div {
    div().w_full().min_w_0().whitespace_normal().child(value.into())
}

fn render_subscriptions(
    subscriptions: &[rocketmq_dashboard_common::ConsumerSubscription],
    cx: &gpui::App,
) -> gpui::Div {
    let palette = cx.palette();
    if subscriptions.is_empty() {
        return div()
            .text_sm()
            .text_color(palette.secondary_text)
            .child(tr("None reported"));
    }
    div()
        .w_full()
        .min_w_0()
        .children(subscriptions.iter().map(|subscription| {
            div()
                .w_full()
                .min_w_0()
                .py_2()
                .border_b_1()
                .border_color(palette.rule)
                .text_sm()
                .child(detail_text(subscription.topic.clone()))
                .child(
                    detail_text(format!(
                        "{} · {}",
                        subscription.expression_type, subscription.expression
                    ))
                    .text_xs()
                    .text_color(palette.auxiliary_text),
                )
        }))
}

fn render_payload(payload: &rocketmq_dashboard_common::ConsumerDiagnosticPayload, cx: &gpui::App) -> gpui::Div {
    let palette = cx.palette();
    let heading = |title: &'static str| {
        div()
            .text_sm()
            .font_medium()
            .text_color(palette.heading)
            .child(tr(title))
    };
    div()
        .w_full()
        .min_w_0()
        .flex()
        .flex_col()
        .gap_3()
        .when(!payload.subscriptions().is_empty(), |body| {
            body.child(heading("Running Info subscriptions"))
                .child(render_subscriptions(payload.subscriptions(), cx))
        })
        .when(!payload.process_queues().is_empty(), |body| {
            body.child(heading("Process queues (bounded)"))
                .children(payload.process_queues().iter().map(|queue| {
                    detail_text(tr_format!(
                        "%{topic} / %{broker} / q%{queue} · cached=%{cached} (%{size} MiB) · commit=%{commit} · dropped=%{dropped} · last consume=%{last} ms",
                        topic = queue.topic,
                        broker = queue.broker_name,
                        queue = queue.queue_id,
                        cached = queue.cached_message_count,
                        size = queue.cached_message_size_in_mib,
                        commit = queue.commit_offset,
                        dropped = queue.dropped,
                        last = queue.last_consume_timestamp,
                    ))
                    .text_sm()
                }))
        })
        .child(heading(if payload.truncated() {
            "Diagnostic output (truncated)"
        } else {
            "Diagnostic output"
        }))
        .child(
            div()
                .id("consumer-diagnostic-scroll")
                .debug_selector(|| "consumer-diagnostic-scroll".to_owned())
                .w_full()
                .min_w_0()
                .h_64()
                .overflow_hidden()
                .child(
                    div().size_full().overflow_scrollbar().child(
                        div()
                            .id("consumer-diagnostic-text")
                            .debug_selector(|| "consumer-diagnostic-text".to_owned())
                            .flex_shrink_0()
                            .flex()
                            .flex_col()
                            .items_start()
                            .whitespace_nowrap()
                            .text_sm()
                            .font_family(cx.theme().mono_font_family.clone())
                            .children(
                                payload
                                    .properties()
                                    .iter()
                                    .map(|(key, value)| div().child(format!("{key}: {value}"))),
                            )
                            .when_some(payload.text(), |this, text| this.child(div().child(text.to_owned()))),
                    ),
                ),
        )
}

#[cfg(test)]
mod tests {
    use rocketmq_dashboard_common::ConsumerProgressRow;

    use super::offset_targets;

    #[test]
    fn offset_actions_are_grouped_by_topic_and_known_cluster() {
        let row = |topic: &str, broker: &str, delta| ConsumerProgressRow {
            topic: topic.into(),
            broker_name: broker.into(),
            queue_id: 0,
            broker_offset: 0,
            consumer_offset: 0,
            delta,
            last_timestamp: 0,
        };
        let rows = [
            row("orders", "a", 5),
            row("orders", "b", 7),
            row("audit", "a", -2),
            row("orders", "c", 1),
            row("orders", "lost", 4),
        ];
        let targets = offset_targets(&rows, |broker| match broker {
            "a" | "b" => Some("east".into()),
            "c" => Some("west".into()),
            _ => None,
        });
        let summary = targets
            .iter()
            .map(|target| {
                (
                    target.topic.as_str(),
                    target.cluster.as_deref(),
                    target.brokers.join(","),
                    target.queues,
                    target.lag,
                )
            })
            .collect::<Vec<_>>();
        assert_eq!(
            summary,
            [
                ("audit", Some("east"), "a".to_owned(), 1, -2),
                ("orders", None, "lost".to_owned(), 1, 4),
                ("orders", Some("east"), "a,b".to_owned(), 2, 12),
                ("orders", Some("west"), "c".to_owned(), 1, 1),
            ]
        );
    }
}

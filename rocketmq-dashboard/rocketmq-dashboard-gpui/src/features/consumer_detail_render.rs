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
use super::{ConsumerDetail, loading_or_empty, observation_notice, observation_state_label};
use crate::components::{figures, states};
use crate::i18n::{Language, tr, tr_format};
use crate::{state::Loadable, theme::ActivePalette as _};
use gpui::prelude::FluentBuilder as _;
use gpui::{Context, InteractiveElement as _, ParentElement as _, Styled as _, Window, div};
use gpui_component::{
    ActiveTheme as _, Disableable as _, Sizable as _, StyledExt as _,
    button::{Button, ButtonVariants as _},
    scroll::ScrollableElement as _,
};
use rocketmq_dashboard_common::ConsumerDiagnosticKind;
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
            Button::new((id, index))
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
        let clear = Button::new("consumer-diagnostic-clear")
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
                                Button::new("retry-consumer-diagnostic")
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

    pub(super) fn render_offset_actions(&self, cx: &mut Context<Self>) -> gpui::Div {
        match self.store.offset_actions.state.value() {
            Some(observation) => {
                let mut body = div()
                    .w_full()
                    .min_w_0()
                    .flex()
                    .flex_col()
                    .gap_2()
                    .child(observation_state_label(observation));
                if let Some(progress) = observation.value() {
                    body = body.child(tr_format!(
                        "Signed total lag: %{delta}. Negative lag means the consumer offset is ahead of the observed Broker offset.",
                        delta = progress.total_delta,
                    ));
                    for (index, row) in progress.rows.iter().enumerate() {
                        let mut item = div().w_full().min_w_0().flex().flex_col().gap_1().child(tr_format!(
                            "%{topic} / %{broker} / queue %{queue} · broker=%{broker_offset} consumer=%{consumer_offset} delta=%{delta} · last queue timestamp=%{timestamp} ms",
                            topic = row.topic,
                            broker = row.broker_name,
                            queue = row.queue_id,
                            broker_offset = row.broker_offset,
                            consumer_offset = row.consumer_offset,
                            delta = row.delta,
                            timestamp = row.last_timestamp,
                        ));
                        if self.capabilities.offset_actions
                            == rocketmq_dashboard_common::CapabilityAvailability::Available
                            && let Some(cluster_name) = self.exact_cluster_for_broker(&row.broker_name)
                        {
                            let reset_topic = row.topic.clone();
                            let reset_cluster = cluster_name.clone();
                            let skip_topic = row.topic.clone();
                            item = item.child(
                                div()
                                    .flex()
                                    .flex_wrap()
                                    .items_center()
                                    .gap_2()
                                    .child(
                                        Button::new(("consumer-reset-offset", index))
                                            .debug_selector(move || format!("consumer-reset-offset-{index}"))
                                            .label(tr("Reset offset"))
                                            .small()
                                            .outline()
                                            .on_click(cx.listener(move |detail, _, window, cx| {
                                                detail.request_offset_action(
                                                    reset_topic.clone(),
                                                    reset_cluster.clone(),
                                                    false,
                                                    window,
                                                    cx,
                                                );
                                            })),
                                    )
                                    .child(
                                        Button::new(("consumer-skip-offset", index))
                                            .debug_selector(move || format!("consumer-skip-offset-{index}"))
                                            .label(tr("Skip accumulated"))
                                            .small()
                                            .outline()
                                            .on_click(cx.listener(move |detail, _, window, cx| {
                                                detail.request_offset_action(
                                                    skip_topic.clone(),
                                                    cluster_name.clone(),
                                                    true,
                                                    window,
                                                    cx,
                                                );
                                            })),
                                    ),
                            );
                        }
                        body = body.child(item);
                    }
                }
                body.child(
                    tr("Each action reuses the D4 exact Topic/group/one-cluster coordinator; detailed broker/queue outcomes remain partial and are never broadly replayed."),
                )
            }
            None => loading_or_empty(&self.store.offset_actions.state),
        }
    }

    pub(super) fn render_configuration(&self, _window: &mut Window, cx: &mut Context<Self>) -> gpui::Div {
        let Some(configuration) = self.store.configuration.state.value() else {
            return loading_or_empty(&self.store.configuration.state);
        };
        let differences = configuration.differing_fields();
        let mut body = div()
            .w_full()
            .min_w_0()
            .flex()
            .flex_col()
            .gap_3()
            .child(tr_format!(
                "Broker Direct configuration · %{observation} · %{count} observed target(s)",
                observation = match configuration.observation {
                    rocketmq_dashboard_common::ConsumerObservationState::Complete => tr("Complete"),
                    rocketmq_dashboard_common::ConsumerObservationState::Partial =>
                        Language::current().partial_observation(),
                    rocketmq_dashboard_common::ConsumerObservationState::Unknown => tr("Unknown"),
                },
                count = configuration.snapshots.len(),
            ))
            .child(if differences.is_empty() {
                tr("No differences among observed targets. Missing or failed targets are not assumed equal.").to_owned()
            } else {
                tr_format!("Cross-Broker differences: %{fields}", fields = differences.join(", "),)
            });
        for failure in &configuration.failures {
            body = body.child(div().child(format!("{} · {:?} · {:?}", failure.target, failure.stage, failure.code)));
        }
        for (index, snapshot) in configuration.snapshots.iter().enumerate() {
            let editable = self.capabilities.edit == rocketmq_dashboard_common::CapabilityAvailability::Available;
            let selected = snapshot.clone();
            let values = snapshot.entries;
            let read_only = &snapshot.read_only;
            let policy = match &read_only.retry_policy {
                rocketmq_dashboard_common::ConsumerRetryPolicy::DefaultCustomized => {
                    tr("Default customized retry policy").to_owned()
                }
                rocketmq_dashboard_common::ConsumerRetryPolicy::DefaultFallback => {
                    tr("Exponential selected without settings; Broker default fallback").to_owned()
                }
                rocketmq_dashboard_common::ConsumerRetryPolicy::Customized { delays_ms } => {
                    tr_format!(
                        "Customized retry delays (ms): %{delays_ms}",
                        delays_ms = format!("{:?}", delays_ms),
                    )
                }
                rocketmq_dashboard_common::ConsumerRetryPolicy::Exponential {
                    initial_ms,
                    maximum_ms,
                    multiplier,
                } => tr_format!(
                    "Exponential retry: initial=%{initial_ms} ms, maximum=%{maximum_ms} ms, multiplier=%{multiplier}",
                    initial_ms = initial_ms,
                    maximum_ms = maximum_ms,
                    multiplier = multiplier,
                ),
            };
            body = body.child(div().w_full().min_w_0().p_3().rounded_md().border_1().border_color(cx.theme().border).flex().flex_col().gap_2()
                .child(tr_format!(
                    "%{cluster} / %{broker} / %{address} · version %{version}",
                    cluster = snapshot.identity.target.cluster_name(),
                    broker = snapshot.identity.target.broker_name(),
                    address = snapshot.identity.target.broker_address(),
                    version = snapshot.generation,
                ))
                .child(tr_format!(
                    "Consumption: enabled=%{enabled} · from minimum=%{minimum} · broadcast=%{broadcast} · orderly=%{orderly}",
                    enabled = values.consume_enable,
                    minimum = values.consume_from_min_enable,
                    broadcast = values.consume_broadcast_enable,
                    orderly = values.consume_message_orderly,
                ))
                .child(tr_format!(
                    "Retry/routing: max=%{maximum} · queues=%{queues} · timeout=%{timeout} min · Broker ID=%{broker} · slow Broker ID=%{slow_broker}",
                    maximum = values.retry_max_times,
                    queues = values.retry_queue_nums,
                    timeout = values.consume_timeout_minutes,
                    broker = values.broker_id,
                    slow_broker = values.which_broker_when_consume_slowly,
                ))
                .child(tr_format!(
                    "Read only: notify IDs changed=%{notify} · system flag=%{flag}",
                    notify = values.notify_consumer_ids_changed_enable,
                    flag = values.group_sys_flag,
                ))
                .child(policy).child(tr_format!(
                    "Subscribed Topics: %{topics}",
                    topics = if read_only.subscribed_topics.is_empty() {tr("None reported").to_owned()} else {read_only.subscribed_topics.join(", ")},
                ))
                .children(read_only.attributes.iter().map(|(key,value)| div().child(format!("{key}: {value}"))))
                .when(read_only.truncated,|card| card.child(tr("Read-only details truncated to the display budget.")))
                .when(editable,|card| card.child(Button::new(("consumer-edit-config",index)).debug_selector(move || format!("consumer-edit-config-{index}"))
                    .label(tr("Edit this Broker")).small().outline().disabled(self.mutation_task.is_some())
                    .on_click(cx.listener(move |detail,_,window,cx| detail.open_config_dialog(selected.clone(),window,cx)))))
                .when(!editable,|card| card.child(tr("Read only in the configured connection scope. Choose NameServer Direct in connection settings to mutate."))));
        }
        body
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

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

//! Topic detail tabs. Each tab shows the state of its own resource.

use gpui::{
    Context, Div, InteractiveElement as _, IntoElement, ParentElement as _, Render, Styled as _, Window, div,
    prelude::FluentBuilder as _,
};
use gpui_component::{
    Disableable as _, IconName, Sizable as _, StyledExt as _, button::ButtonVariants as _,
    scroll::ScrollableElement as _, tab::TabBar,
};
use rocketmq_dashboard_common::{TopicCategory, TopicConsumerView, TopicQueueOffsetView, TopicRouteView};

use super::*;
use crate::{
    components::{
        figures::{self, fact, figure, grouped, rate},
        focus_button::{focus_button, focus_tab},
        grid::{self, GridRow, flexible, number, text},
        list_panel::Paging,
        states::{self, NoticeTone},
    },
    features::{
        audit_presentation::timestamp,
        message_detail::DLQ_TOPIC_PREFIX,
        topics::{category_label, failure_text, message_type_badge, message_type_label, permission_label},
    },
    i18n::{tr, tr_format},
    theme::ActivePalette as _,
};

const TABS: [(TopicTab, &str); 5] = [
    (TopicTab::Overview, "Overview"),
    (TopicTab::Stats, "Stats"),
    (TopicTab::Route, "Route"),
    (TopicTab::Configuration, "Configuration"),
    (TopicTab::Consumers, "Consumers"),
];
/// A Topic can have thousands of queues.
const PAGE_SIZE: usize = 20;

fn column() -> Div {
    div().w_full().min_w_0().flex().flex_col().gap_4()
}

impl TopicDetail {
    fn is_changeable(&self) -> bool {
        self.store.selected.item.is_mutable() && self.store.selected.inventory_verified()
    }

    fn copy_name(&mut self, window: &mut Window, cx: &mut Context<Self>) {
        self.access_task = Some(crate::components::protected_action::copy(
            self.services.clone(),
            self.session_owner.clone(),
            self.revision,
            self.store.selected.item.identity.as_str().to_owned(),
            window,
            cx,
        ));
    }

    fn render_header(&self, cx: &mut Context<Self>) -> Div {
        let palette = cx.palette();
        let item = &self.store.selected.item;
        div()
            .debug_selector(|| "topic-detail-header".to_owned())
            .w_full()
            .min_w_0()
            .px_4()
            .pt_3()
            .flex()
            .flex_col()
            .gap_2()
            .child(
                div()
                    .w_full()
                    .min_w_0()
                    .flex()
                    .items_center()
                    .gap_2()
                    .child(
                        div()
                            .flex_1()
                            .min_w_0()
                            .whitespace_normal()
                            .text_lg()
                            .font_semibold()
                            .text_color(palette.heading)
                            .child(item.identity.as_str().to_owned()),
                    )
                    .child(
                        focus_button("copy-topic-detail-name")
                            .icon(IconName::Copy)
                            .tooltip(tr("Copy Topic name"))
                            .xsmall()
                            .ghost()
                            .flex_none()
                            .on_click(cx.listener(|detail, _, window, cx| detail.copy_name(window, cx))),
                    ),
            )
            .child(
                div()
                    .w_full()
                    .flex()
                    .items_center()
                    .justify_between()
                    .gap_2()
                    .child(
                        div()
                            .flex()
                            .items_center()
                            .gap_2()
                            .text_sm()
                            .text_color(palette.secondary_text)
                            .child(message_type_badge(item.message_type, cx))
                            .child(category_label(item.category)),
                    )
                    .child(
                        focus_button("refresh-topic-tab")
                            .debug_selector(|| "refresh-topic-tab".to_owned())
                            .label(tr("Refresh"))
                            .small()
                            .ghost()
                            .disabled(self.active_is_loading())
                            .on_click(cx.listener(|detail, _, _, cx| detail.retry(detail.store.active_tab, cx))),
                    ),
            )
            .child(
                TabBar::new("topic-detail-tabs")
                    .underline()
                    .selected_index(
                        TABS.iter()
                            .position(|(tab, _)| *tab == self.store.active_tab)
                            .unwrap_or_default(),
                    )
                    .children(TABS.map(|(_, label)| focus_tab().label(tr(label))))
                    .on_click(cx.listener(|detail, index: &usize, _, cx| {
                        if let Some((tab, _)) = TABS.get(*index) {
                            detail.select_tab(*tab, cx);
                        }
                    })),
            )
    }

    fn active_is_loading(&self) -> bool {
        fn loading<T>(state: &Loadable<T>) -> bool {
            matches!(state, Loadable::InitialLoading | Loadable::Refreshing(_))
        }
        match self.store.active_tab {
            TopicTab::Overview => loading(&self.store.overview.state),
            TopicTab::Stats => loading(&self.store.stats.state),
            TopicTab::Route => loading(&self.store.route.state),
            TopicTab::Configuration => loading(&self.store.configuration.state),
            TopicTab::Consumers => loading(&self.store.consumers.state),
        }
    }

    fn render_overview(&self, cx: &mut Context<Self>) -> Div {
        let selected = &self.store.selected;
        let partial = !selected.inventory_completeness.is_complete();
        let empty_message = if partial {
            tr("The Topic was not observed in the partial inventory; presence remains unverified.")
        } else {
            tr("The Topic is absent from the authoritative inventory.")
        };
        column()
            .when(partial, |body| {
                body.child(
                    states::notice(
                        NoticeTone::Warning,
                        tr("The Topic list is incomplete. Changes stay disabled until every Broker answers."),
                        cx,
                    )
                    .debug_selector(|| "topic-inventory-partial-evidence".to_owned())
                    .children(failure_lines(&selected.inventory_failures)),
                )
            })
            .child(render_resource(
                &self.store.overview.state,
                TopicTab::Overview,
                empty_message,
                cx,
                |item, cx| self.render_overview_ready(item, cx),
            ))
    }

    fn render_overview_ready(&self, item: &TopicInventoryItem, cx: &mut Context<Self>) -> Div {
        let count = |value: Option<u32>| value.map_or_else(|| tr("Unknown").to_owned(), grouped);
        let names = |names: &[String]| {
            if names.is_empty() {
                tr("Unknown").to_owned()
            } else {
                names.join(", ")
            }
        };
        let changeable = item.is_mutable() && self.store.selected.inventory_verified();
        let (query_topic, send_topic, delete_topic) =
            (item.identity.clone(), item.identity.clone(), item.identity.clone());
        let delete_clusters = item.clusters.clone();
        let query = focus_button("query-topic-messages")
            .debug_selector(|| "topic-query-messages".to_owned())
            .label(tr("Query messages"))
            .icon(IconName::ExternalLink)
            .small()
            .ghost()
            .on_click(cx.listener(move |_, _, _, cx| {
                cx.emit(TopicDetailIntent::QueryMessages(query_topic.clone()));
            }));
        let dlq = item
            .identity
            .as_str()
            .strip_prefix(DLQ_TOPIC_PREFIX)
            .map(|group| group.to_owned())
            .map(|group| {
                focus_button("query-topic-dlq")
                    .debug_selector(|| "topic-query-dlq".to_owned())
                    .label(tr("Find dead-letter messages"))
                    .icon(IconName::ExternalLink)
                    .small()
                    .ghost()
                    .on_click(cx.listener(move |_, _, _, cx| {
                        cx.emit(TopicDetailIntent::QueryDlq(group.clone()));
                    }))
            });
        let links = div().flex().flex_wrap().gap_1().child(query).children(dlq);
        column()
            .child(figures::strip(
                [
                    figure(tr("Read queues"), count(item.read_queue_count)),
                    figure(tr("Write queues"), count(item.write_queue_count)),
                    figure(tr("Brokers"), grouped(item.brokers.len() as u64)),
                ],
                cx,
            ))
            .child(figures::section(tr("Basic information"), Some(links), cx))
            .child(
                div()
                    .flex()
                    .flex_col()
                    .gap_3()
                    .child(fact(tr("Clusters"), names(&item.clusters), cx))
                    .child(fact(tr("Brokers"), names(&item.brokers), cx))
                    .child(fact(tr("Category"), category_label(item.category), cx))
                    .child(fact(tr("Message type"), message_type_label(item.message_type), cx))
                    .child(fact(tr("Permission"), permission_label(item.permission), cx))
                    .child(fact(
                        tr("Ordered"),
                        item.ordered
                            .map_or(tr("Unknown"), |ordered| tr(if ordered { "Yes" } else { "No" })),
                        cx,
                    )),
            )
            .when(!item.is_mutable(), |body| {
                body.child(states::notice(
                    NoticeTone::Info,
                    if item.category == TopicCategory::System {
                        tr("A system Topic cannot be changed here.")
                    } else {
                        tr("This Topic cannot be changed because some of its properties are unknown.")
                    },
                    cx,
                ))
            })
            .child(
                div()
                    .flex()
                    .flex_wrap()
                    .gap_2()
                    .child(
                        focus_button("send-topic-message")
                            .label(tr("Send message"))
                            .outline()
                            .disabled(!changeable)
                            .debug_selector(|| "topic-overview-send".to_owned())
                            .on_click(cx.listener(move |_, _, _, cx| {
                                cx.emit(TopicDetailIntent::Send(send_topic.clone()));
                            })),
                    )
                    .child(
                        focus_button("delete-topic")
                            .label(tr("Delete Topic"))
                            .danger()
                            .outline()
                            .disabled(!changeable)
                            .debug_selector(|| "topic-overview-delete".to_owned())
                            .on_click(cx.listener(move |_, _, _, cx| {
                                cx.emit(TopicDetailIntent::DeleteTopic {
                                    topic: delete_topic.clone(),
                                    clusters: delete_clusters.clone(),
                                });
                            })),
                    ),
            )
    }

    fn render_stats(&self, cx: &mut Context<Self>) -> Div {
        render_resource(
            &self.store.stats.state,
            TopicTab::Stats,
            tr("No queue offsets were returned."),
            cx,
            |stats, cx| self.render_stats_ready(stats, cx),
        )
    }

    fn render_stats_ready(&self, stats: &rocketmq_dashboard_common::TopicStatsView, cx: &mut Context<Self>) -> Div {
        let complete = stats.completeness.is_complete();
        let messages = grouped(stats.total_message_count);
        let queues = queues_in_order(&stats.offsets);
        let pages = queues.len().div_ceil(PAGE_SIZE).max(1);
        let page = self.stats_page.clamp(1, pages);
        let owner = cx.weak_entity();
        let pager = (pages > 1).then(|| {
            Paging::Counted {
                page,
                pages,
                matches: queues.len(),
            }
            .render(
                ["topic-stats-previous", "topic-stats-next"],
                false,
                move |next, _, cx| {
                    let _ = owner.update(cx, |detail, cx| {
                        detail.stats_page = if next { page + 1 } else { page.saturating_sub(1) };
                        cx.notify();
                    });
                },
                cx,
            )
        });
        column()
            .children(partial_notice(stats.completeness, &stats.failures, cx))
            .child(figures::strip(
                [
                    figure(
                        tr("Stored messages"),
                        // Brokers that did not answer can store more.
                        if complete { messages } else { format!("≥ {messages}") },
                    ),
                    figure(tr("Queues"), grouped(queues.len() as u64)),
                ],
                cx,
            ))
            .when(!queues.is_empty(), |body| {
                body.child(grid::render(
                    "topic-stats-queues",
                    &[
                        flexible("Broker"),
                        number("Queue", 48.),
                        number("Minimum", 92.),
                        number("Maximum", 92.),
                        number("Messages", 92.),
                    ],
                    queues
                        .into_iter()
                        .skip((page - 1) * PAGE_SIZE)
                        .take(PAGE_SIZE)
                        .map(|queue| GridRow {
                            cells: vec![
                                queue.broker_name.clone().into(),
                                queue.queue_id.to_string().into(),
                                grouped(queue.min_offset).into(),
                                grouped(queue.max_offset).into(),
                                grouped(queue.message_count()).into(),
                            ],
                            note: Some(
                                match u64::try_from(queue.last_update_timestamp) {
                                    Ok(time) if time > 0 => {
                                        tr_format!("Last message stored %{time}", time = timestamp(time))
                                    }
                                    _ => tr("The time of the last message is unknown").to_owned(),
                                }
                                .into(),
                            ),
                        }),
                    pager,
                    cx,
                ))
            })
    }

    fn render_route(&self, cx: &mut Context<Self>) -> Div {
        render_resource(
            &self.store.route.state,
            TopicTab::Route,
            tr("No route targets were returned."),
            cx,
            |route, cx| {
                column()
                    .child(
                        div()
                            .text_sm()
                            .text_color(cx.palette().secondary_text)
                            .child(tr("Clients get these Brokers and queues from the NameServer.")),
                    )
                    .child(grid::render(
                        "topic-route-brokers",
                        &[
                            flexible("Broker"),
                            number("Addresses", 78.),
                            number("Read", 50.),
                            number("Write", 50.),
                            text("Permission", 110.),
                        ],
                        route_rows(route),
                        None,
                        cx,
                    ))
            },
        )
    }

    fn render_configuration(&self, cx: &mut Context<Self>) -> Div {
        render_resource(
            &self.store.configuration.state,
            TopicTab::Configuration,
            tr("No exact Broker configuration targets were returned."),
            cx,
            |config, cx| self.render_configuration_ready(config, cx),
        )
    }

    fn render_configuration_ready(&self, config: &TopicConfigView, cx: &mut Context<Self>) -> Div {
        column()
            .children(partial_notice(config.completeness, &config.failures, cx))
            .when(!config.inconsistent_fields.is_empty(), |body| {
                body.child(states::notice(
                    NoticeTone::Warning,
                    tr_format!(
                        "The Brokers have different values for: %{fields}",
                        fields = config
                            .inconsistent_fields
                            .iter()
                            .map(|field| tr(config_field_label(*field)))
                            .collect::<Vec<_>>()
                            .join(", "),
                    ),
                    cx,
                ))
            })
            .children(
                config
                    .targets
                    .iter()
                    .enumerate()
                    .map(|(index, target)| self.render_config_target(index, target, config, cx)),
            )
    }

    fn render_config_target(
        &self,
        index: usize,
        target: &TopicConfigTargetView,
        config: &TopicConfigView,
        cx: &mut Context<Self>,
    ) -> Div {
        let palette = cx.palette();
        let editable = target.editable_values().is_some();
        let changeable = self.is_changeable();
        let field = |field: TopicConfigField, value: String| {
            let row = fact(tr(config_field_label(field)), value, cx);
            if config.inconsistent_fields.contains(&field) {
                row.bg(palette.warning.surface)
            } else {
                row
            }
        };
        let facts = [
            field(TopicConfigField::ReadQueues, grouped(target.read_queue_count)),
            field(TopicConfigField::WriteQueues, grouped(target.write_queue_count)),
            field(TopicConfigField::Permission, permission_label(target.permission)),
            field(
                TopicConfigField::Ordered,
                tr(if target.ordered { "Yes" } else { "No" }).to_owned(),
            ),
            field(
                TopicConfigField::MessageType,
                message_type_label(target.message_type).to_owned(),
            ),
        ];
        let (edit_target, edit_targets) = (target.clone(), config.targets.clone());
        let (delete_topic, delete_target) = (self.store.selected.item.identity.clone(), target.target.clone());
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
                format!("{} / {}", target.target.cluster_name(), target.target.broker_name()),
                Some(
                    focus_button(("edit-topic-config-target", index))
                        .label(tr("Edit Topic"))
                        .small()
                        .outline()
                        .disabled(!changeable || !editable)
                        .debug_selector(move || format!("topic-config-edit-{index}"))
                        .on_click(cx.listener(move |_, _, _, cx| {
                            cx.emit(TopicDetailIntent::EditTarget {
                                target: edit_target.clone(),
                                targets: edit_targets.clone(),
                            });
                        })),
                ),
                cx,
            ))
            .child(div().text_xs().text_color(palette.auxiliary_text).child(tr_format!(
                "%{address} · version %{version}",
                address = target.target.broker_address(),
                version = figures::version(target.version),
            )))
            .children(facts)
            .when(!editable, |card| {
                card.child(states::notice(
                    NoticeTone::Info,
                    if target.version.is_none() {
                        tr(figures::NO_VERSION)
                    } else {
                        tr("Editing is not available: the permission or message type of this Topic is not supported here.")
                    },
                    cx,
                ))
            })
            .child(
                div().flex().child(
                    focus_button(("delete-topic-broker", index))
                        .label(tr("Delete from Broker"))
                        .small()
                        .danger()
                        .outline()
                        .disabled(!changeable)
                        .debug_selector(move || format!("topic-config-delete-broker-{index}"))
                        .on_click(cx.listener(move |_, _, _, cx| {
                            cx.emit(TopicDetailIntent::DeleteBroker {
                                topic: delete_topic.clone(),
                                target: delete_target.clone(),
                            });
                        })),
                ),
            )
    }

    fn render_consumers(&self, cx: &mut Context<Self>) -> Div {
        render_resource(
            &self.store.consumers.state,
            TopicTab::Consumers,
            tr("No consumers are currently associated with this Topic."),
            cx,
            |consumers, cx| {
                column()
                    .children(partial_notice(consumers.completeness, &consumers.failures, cx))
                    .when(consumers.items.is_empty(), |body| {
                        body.child(tr("No consumer rows were returned by the successful targets."))
                    })
                    .child(
                        div().w_full().min_w_0().children(
                            consumers
                                .items
                                .iter()
                                .enumerate()
                                .map(|(index, consumer)| self.render_consumer(index, consumer, cx)),
                        ),
                    )
            },
        )
    }

    fn render_consumer(&self, index: usize, consumer: &TopicConsumerView, cx: &mut Context<Self>) -> Div {
        let palette = cx.palette();
        let changeable = self.is_changeable();
        let action = |skip: bool, cx: &mut Context<Self>| {
            let (id, selector, label) = if skip {
                ("skip-topic-accumulated", "topic-consumer-skip", "Skip accumulated")
            } else {
                ("reset-topic-offset", "topic-consumer-reset", "Reset offset")
            };
            let topic = self.store.selected.item.identity.clone();
            let consumer_group = consumer.consumer_group.clone();
            let clusters = self.store.selected.item.clusters.clone();
            focus_button((id, index))
                .label(tr(label))
                .small()
                .outline()
                .disabled(!changeable)
                .debug_selector(move || format!("{selector}-{index}"))
                .on_click(cx.listener(move |_, _, _, cx| {
                    let (topic, consumer_group, clusters) = (topic.clone(), consumer_group.clone(), clusters.clone());
                    cx.emit(if skip {
                        TopicDetailIntent::SkipAccumulated {
                            topic,
                            consumer_group,
                            clusters,
                        }
                    } else {
                        TopicDetailIntent::ResetOffset {
                            topic,
                            consumer_group,
                            clusters,
                        }
                    });
                }))
        };
        let group = consumer.consumer_group.clone();
        div()
            .debug_selector(move || format!("topic-consumer-{index}"))
            .w_full()
            .min_w_0()
            .py_3()
            .border_b_1()
            .border_color(palette.rule)
            .flex()
            .flex_col()
            .gap_2()
            .child(
                div()
                    .w_full()
                    .min_w_0()
                    .flex()
                    .items_center()
                    .gap_2()
                    .child(
                        div()
                            .flex_1()
                            .min_w_0()
                            .whitespace_normal()
                            .text_sm()
                            .font_medium()
                            .text_color(palette.heading)
                            .child(consumer.consumer_group.clone()),
                    )
                    .child(
                        focus_button(("open-topic-consumer", index))
                            .label(tr("Open Consumer"))
                            .icon(IconName::ExternalLink)
                            .small()
                            .ghost()
                            .flex_none()
                            .on_click(cx.listener(move |_, _, _, cx| {
                                if let Ok(group) = RouteKey::parse(group.clone()) {
                                    cx.emit(TopicDetailIntent::NavigateConsumer(AppRoute::ConsumerDetail {
                                        group,
                                        tab: ConsumerTab::Overview,
                                    }));
                                }
                            })),
                    ),
            )
            .child(
                div()
                    .w_full()
                    .flex()
                    .flex_wrap()
                    .items_center()
                    .justify_between()
                    .gap_2()
                    .child(div().text_sm().text_color(palette.secondary_text).child(tr_format!(
                        "Lag %{lag} · In flight %{inflight} · %{rate} TPS",
                        lag = grouped(consumer.total_diff),
                        inflight = grouped(consumer.inflight_diff),
                        rate = rate(consumer.consume_tps),
                    )))
                    .child(div().flex().gap_2().child(action(false, cx)).child(action(true, cx))),
            )
    }
}

impl Render for TopicDetail {
    fn render(&mut self, _: &mut Window, cx: &mut Context<Self>) -> impl IntoElement {
        let header = self.render_header(cx);
        let body = match self.store.active_tab {
            TopicTab::Overview => self.render_overview(cx),
            TopicTab::Stats => self.render_stats(cx),
            TopicTab::Route => self.render_route(cx),
            TopicTab::Configuration => self.render_configuration(cx),
            TopicTab::Consumers => self.render_consumers(cx),
        };
        let stale = self
            .store
            .selected
            .stale
            .then(|| match self.store.selected.inventory_completeness {
                TopicCompleteness::Complete => tr("Stale — this Topic is missing from the current complete inventory"),
                TopicCompleteness::Partial { .. } => tr(
                    "Unverified — the current inventory is partial; absence is not authoritative and mutations are disabled",
                ),
            });
        div()
            .debug_selector(|| "topic-detail".to_owned())
            .size_full()
            .min_w_0()
            .min_h_0()
            .flex()
            .flex_col()
            .child(header)
            .child(
                div().flex_1().min_h_0().w_full().child(
                    div()
                        .id("topic-detail-scroll")
                        .size_full()
                        .min_w_0()
                        .min_h_0()
                        .overflow_y_scrollbar()
                        .child(
                            column()
                                .p_4()
                                .children(stale.map(|stale| states::notice(NoticeTone::Warning, stale, cx)))
                                .child(body),
                        ),
                ),
            )
    }
}

/// Shows the value of a tab. A failed refresh keeps the last value below its error.
fn render_resource<T>(
    state: &Loadable<T>,
    tab: TopicTab,
    empty_message: &'static str,
    cx: &mut Context<TopicDetail>,
    render_ready: impl Fn(&T, &mut Context<TopicDetail>) -> Div,
) -> Div {
    let retry = |cx: &mut Context<TopicDetail>| {
        let id = retry_button_id(tab);
        focus_button(id)
            .debug_selector(move || id.to_owned())
            .label(tr("Retry"))
            .small()
            .outline()
            .on_click(cx.listener(move |detail, _, _, cx| detail.retry(tab, cx)))
    };
    let quiet = |text: &'static str, cx: &Context<TopicDetail>| {
        div()
            .flex()
            .flex_wrap()
            .items_center()
            .gap_3()
            .text_sm()
            .text_color(cx.palette().secondary_text)
            .child(text)
    };
    match state {
        Loadable::Idle | Loadable::InitialLoading => quiet(tr("Loading…"), cx),
        Loadable::Empty => quiet(empty_message, cx).child(retry(cx)),
        Loadable::Ready(value) | Loadable::Refreshing(value) => render_ready(value, cx),
        Loadable::Failed { previous, error } => {
            let tone = if previous.is_some() {
                NoticeTone::Warning
            } else {
                NoticeTone::Danger
            };
            column()
                .child(states::notice(tone, error.localized_summary(), cx).child(retry(cx)))
                .children(previous.as_ref().map(|value| render_ready(value, cx)))
        }
    }
}

const fn retry_button_id(tab: TopicTab) -> &'static str {
    match tab {
        TopicTab::Overview => "retry-topic-overview",
        TopicTab::Stats => "retry-topic-stats",
        TopicTab::Route => "retry-topic-route",
        TopicTab::Configuration => "retry-topic-configuration",
        TopicTab::Consumers => "retry-topic-consumers",
    }
}

fn failure_lines(failures: &[TopicTargetFailure]) -> impl Iterator<Item = Div> {
    failures.iter().map(|failure| {
        div()
            .w_full()
            .whitespace_normal()
            .text_xs()
            .child(failure_text(failure))
    })
}

/// Says which targets are missing from the value. A complete value needs no note.
fn partial_notice(
    completeness: TopicCompleteness,
    failures: &[TopicTargetFailure],
    cx: &mut Context<TopicDetail>,
) -> Option<Div> {
    let TopicCompleteness::Partial {
        successful_target_count,
        failed_target_count,
    } = completeness
    else {
        return None;
    };
    Some(
        states::notice(
            NoticeTone::Warning,
            tr_format!(
                "The data is incomplete: %{failed} of %{total} targets did not answer.",
                failed = failed_target_count,
                total = successful_target_count + failed_target_count,
            ),
            cx,
        )
        .debug_selector(|| "topic-tab-partial".to_owned())
        .children(failure_lines(failures)),
    )
}

const fn config_field_label(field: TopicConfigField) -> &'static str {
    match field {
        TopicConfigField::ReadQueues => "Read queues",
        TopicConfigField::WriteQueues => "Write queues",
        TopicConfigField::Permission => "Permission",
        TopicConfigField::Ordered => "Ordered",
        TopicConfigField::MessageType => "Message type",
    }
}

/// Queue 0 exists on every Broker, so the Broker comes first.
fn queues_in_order(offsets: &[TopicQueueOffsetView]) -> Vec<&TopicQueueOffsetView> {
    let mut queues = offsets.iter().collect::<Vec<_>>();
    queues.sort_by_key(|queue| (&queue.broker_name, queue.queue_id));
    queues
}

/// Joins the addresses and the queues of each Broker. A Broker can be named by only one of them.
fn route_rows(route: &TopicRouteView) -> Vec<GridRow> {
    let mut names = route
        .brokers
        .iter()
        .map(|broker| &broker.broker_name)
        .chain(route.queues.iter().map(|queue| &queue.broker_name))
        .collect::<Vec<_>>();
    names.sort();
    names.dedup();
    names
        .into_iter()
        .map(|name| {
            let broker = route.brokers.iter().find(|broker| &broker.broker_name == name);
            let queue = route.queues.iter().find(|queue| &queue.broker_name == name);
            let count = |value: Option<u32>| value.map_or_else(|| tr("Unknown").to_owned(), grouped).into();
            GridRow {
                cells: vec![
                    name.clone().into(),
                    broker
                        .map_or_else(|| tr("Unknown").to_owned(), |broker| broker.address_count.to_string())
                        .into(),
                    count(queue.map(|queue| queue.read_queue_count)),
                    count(queue.map(|queue| queue.write_queue_count)),
                    permission_label(queue.and_then(|queue| queue.permission)).into(),
                ],
                note: broker.map(|broker| {
                    let mut facts = vec![broker.cluster_name.clone()];
                    facts.extend(broker.zone_name.clone().filter(|zone| !zone.is_empty()));
                    if broker.acting_master {
                        facts.push(tr("a replica acts as the master").to_owned());
                    }
                    facts.join(" · ").into()
                }),
            }
        })
        .collect()
}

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
//! List panels: a toolbar, a scrolling body and a pager. The three kinds of paging differ in what
//! The Progress tab. One observation supplies the figures, the chart and the table.
//!
//! A queue is identified by Topic, Broker and queue number. Queue 0 exists on every Broker.

use gpui::{
    Context, Div, InteractiveElement as _, ParentElement as _, StatefulInteractiveElement as _, Styled as _, div,
    prelude::FluentBuilder as _, px, relative,
};
use gpui_component::{
    IconName, Sizable as _, StyledExt as _, button::ButtonVariants as _, scroll::ScrollableElement as _,
    tooltip::Tooltip,
};
use rocketmq_dashboard_common::{ConsumerProgress, ConsumerProgressRow};

use super::{ConsumerDetail, ConsumerDetailIntent, observation_notice};
use crate::{
    components::{
        figures::{self, figure, grouped},
        focus_button::focus_button,
        list_panel::{Paging, option_row},
    },
    features::{audit_presentation::timestamp, consumers::observed_value},
    i18n::{tr, tr_format},
    route::{AppRoute, RouteKey, TopicTab},
    theme::{ActivePalette as _, NumericText as _},
};

const PAGE_SIZE: usize = 20;
/// More bars would leave no room for their figures next to a list.
const BARS: usize = 8;
const CHART_HEIGHT: f32 = 120.;

/// What the operator chose to see. It outlives a refresh.
#[derive(Default)]
pub(in crate::features) struct ProgressView {
    topic: Option<String>,
    all_queues: bool,
    page: usize,
}

#[derive(Debug, PartialEq, Eq)]
struct TopicLag<'a> {
    topic: &'a str,
    /// The signed sum, like the total of the group.
    lag: i64,
    queues: usize,
    behind: usize,
}

/// Returns every observed Topic. The one that is furthest behind comes first.
fn topics(progress: &ConsumerProgress) -> Vec<TopicLag<'_>> {
    let mut topics: Vec<TopicLag<'_>> = Vec::new();
    for row in &progress.rows {
        let index = topics
            .iter()
            .position(|topic| topic.topic == row.topic)
            .unwrap_or_else(|| {
                topics.push(TopicLag {
                    topic: &row.topic,
                    lag: 0,
                    queues: 0,
                    behind: 0,
                });
                topics.len() - 1
            });
        let topic = &mut topics[index];
        topic.lag = topic.lag.saturating_add(row.delta);
        topic.queues += 1;
        topic.behind += usize::from(row.delta > 0);
    }
    topics.sort_by(|left, right| right.lag.cmp(&left.lag).then(left.topic.cmp(right.topic)));
    topics
}

/// Returns the queues of one Topic. The one that is furthest behind comes first.
fn queues<'a>(progress: &'a ConsumerProgress, topic: &str, all: bool) -> Vec<&'a ConsumerProgressRow> {
    let mut rows: Vec<_> = progress
        .rows
        .iter()
        .filter(|row| row.topic == topic && (all || row.delta > 0))
        .collect();
    rows.sort_by(|left, right| {
        (right.delta.cmp(&left.delta))
            .then_with(|| left.broker_name.cmp(&right.broker_name))
            .then_with(|| left.queue_id.cmp(&right.queue_id))
    });
    rows
}

/// Returns the name of the only Broker in `rows`.
fn single_broker<'a>(rows: &[&'a ConsumerProgressRow]) -> Option<&'a str> {
    let first = rows.first()?.broker_name.as_str();
    rows.iter().all(|row| row.broker_name == first).then_some(first)
}

/// Brokers report a negative offset for a queue without a known position.
fn offset(value: i64) -> String {
    if value < 0 {
        tr("Unknown").to_owned()
    } else {
        grouped(value)
    }
}

fn last_consumed(row: &ConsumerProgressRow) -> String {
    match u64::try_from(row.last_timestamp) {
        Ok(time) if time > 0 => tr_format!("Consumed up to %{time}", time = timestamp(time)),
        _ => tr("Time of the consumed message is unknown").to_owned(),
    }
}

impl ConsumerDetail {
    fn show_queues(&mut self, change: impl FnOnce(&mut ProgressView), cx: &mut Context<Self>) {
        self.progress_view.page = 1;
        change(&mut self.progress_view);
        cx.notify();
    }

    #[cfg(test)]
    pub(crate) fn progress_rows_for_test(&self) -> Vec<(String, String, i32, i64)> {
        let Some(progress) = self.store.progress.state.value().and_then(|value| value.value()) else {
            return Vec::new();
        };
        let topics = topics(progress);
        self.selected_topic(&topics)
            .map(|topic| queues(progress, topic, self.progress_view.all_queues))
            .unwrap_or_default()
            .into_iter()
            .map(|row| (row.topic.clone(), row.broker_name.clone(), row.queue_id, row.delta))
            .collect()
    }

    /// Returns the chosen Topic while it is observed, and the first one otherwise.
    fn selected_topic<'a>(&self, topics: &[TopicLag<'a>]) -> Option<&'a str> {
        topics
            .iter()
            .find(|topic| Some(topic.topic) == self.progress_view.topic.as_deref())
            .or(topics.first())
            .map(|topic| topic.topic)
    }

    pub(super) fn render_progress(&self, cx: &mut Context<Self>) -> Div {
        let body = div().w_full().min_w_0().flex().flex_col().gap_4();
        let Some(observation) = self.store.progress.state.value() else {
            return super::loading_or_empty(&self.store.progress.state);
        };
        let body = body.children(observation_notice(observation, cx));
        let Some(progress) = observation.value() else {
            return body;
        };
        let topics = topics(progress);
        let behind: usize = topics.iter().map(|topic| topic.behind).sum();
        let body = body.child(
            figures::strip(
                [
                    figure(tr("Lag"), grouped(progress.total_delta)),
                    figure(tr("Queues with lag"), grouped(behind as u64))
                        .detail(format!("/ {}", grouped(progress.rows.len() as u64))),
                    figure(tr("Online clients"), self.online_clients()),
                ],
                cx,
            )
            .debug_selector(|| "consumer-progress-figures".to_owned()),
        );
        let Some(selected) = self.selected_topic(&topics) else {
            return body.child(
                div()
                    .text_sm()
                    .text_color(cx.palette().secondary_text)
                    .child(tr("No queue offsets were returned.")),
            );
        };
        let negative = progress.rows.iter().any(|row| row.delta < 0);
        body.when(negative, |body| {
            body.child(div().text_xs().text_color(cx.palette().auxiliary_text).child(tr(
                "Negative lag means that the consumer offset is ahead of the observed Broker offset.",
            )))
        })
        .child(self.render_topics(&topics, selected, cx))
        .child(self.render_queues(progress, selected, cx))
    }

    fn render_topics(&self, topics: &[TopicLag<'_>], selected: &str, cx: &mut Context<Self>) -> Div {
        let palette = cx.palette();
        let route = RouteKey::parse(selected.to_owned())
            .ok()
            .map(|topic| AppRoute::TopicDetail {
                topic,
                tab: TopicTab::Overview,
            });
        let open = route.map(|route| {
            focus_button("consumer-progress-open-topic")
                .debug_selector(|| "consumer-progress-open-topic".to_owned())
                .label(tr("Open Topic"))
                .icon(IconName::ExternalLink)
                .small()
                .ghost()
                .on_click(cx.listener(move |_, _, _, cx| cx.emit(ConsumerDetailIntent::Navigate(route.clone()))))
        });
        let topic = selected.to_owned();
        let links = div()
            .flex()
            .flex_wrap()
            .gap_1()
            .child(
                focus_button("consumer-progress-query-messages")
                    .debug_selector(|| "consumer-progress-query-messages".to_owned())
                    .label(tr("Query messages"))
                    .icon(IconName::ExternalLink)
                    .small()
                    .ghost()
                    .on_click(cx.listener(move |_, _, _, cx| {
                        cx.emit(ConsumerDetailIntent::QueryMessages(topic.clone()));
                    })),
            )
            .children(open);
        let rows = div()
            .flex()
            .flex_col()
            .gap_1()
            .children(topics.iter().enumerate().map(|(index, item)| {
                let topic = item.topic.to_owned();
                let selector = format!("consumer-progress-topic-{index}");
                let tooltip = item.topic.to_owned();
                option_row(("consumer-progress-topic", index), item.topic == selected, cx)
                    .debug_selector(move || selector.clone())
                    .child(div().flex_1().min_w_0().one_line().child(item.topic.to_owned()))
                    .child(
                        div()
                            .flex_none()
                            .text_color(palette.auxiliary_text)
                            .child(if item.queues == 1 {
                                tr("1 queue").to_owned()
                            } else {
                                tr_format!("%{count} queues", count = item.queues)
                            }),
                    )
                    .child(
                        div()
                            .flex_none()
                            .numeric()
                            .when(item.lag > 0, |lag| lag.font_semibold().text_color(palette.warning.base))
                            .child(grouped(item.lag)),
                    )
                    .tooltip(move |window, cx| Tooltip::new(tooltip.clone()).build(window, cx))
                    .on_click(cx.listener(move |detail, _, _, cx| {
                        let topic = topic.clone();
                        detail.show_queues(|view| view.topic = Some(topic), cx);
                    }))
            }));
        div()
            .w_full()
            .min_w_0()
            .flex()
            .flex_col()
            .gap_2()
            .child(figures::section(tr("Subscribed Topics"), Some(links), cx))
            .child(if topics.len() > 4 {
                div()
                    .h(px(164.))
                    .child(div().size_full().overflow_y_scrollbar().child(rows))
            } else {
                rows
            })
    }

    fn render_queues(&self, progress: &ConsumerProgress, topic: &str, cx: &mut Context<Self>) -> Div {
        let palette = cx.palette();
        let all = self.progress_view.all_queues;
        let rows = queues(progress, topic, all);
        let observed = progress.rows.iter().filter(|row| row.topic == topic).count();
        let broker = single_broker(&rows);
        let trailing = div()
            .text_sm()
            .text_color(palette.auxiliary_text)
            .children(broker.map(str::to_owned));
        let toggle = focus_button("consumer-progress-all-queues")
            .debug_selector(|| "consumer-progress-all-queues".to_owned())
            .label(if all {
                tr("Show queues with lag only").to_owned()
            } else {
                tr_format!("Show all %{count} queues", count = observed)
            })
            .small()
            .ghost()
            .on_click(cx.listener(move |detail, _, _, cx| detail.show_queues(|view| view.all_queues = !all, cx)));
        let behind = rows.iter().filter(|row| row.delta > 0).count();
        let pages = rows.len().div_ceil(PAGE_SIZE).max(1);
        let page = self.progress_view.page.clamp(1, pages);
        let owner = cx.weak_entity();
        let pager = (pages > 1).then(|| {
            Paging::Counted {
                page,
                pages,
                matches: rows.len(),
            }
            .render(
                ["consumer-progress-prev", "consumer-progress-next"],
                false,
                move |next, _, cx| {
                    let _ = owner.update(cx, |detail, cx| {
                        detail.progress_view.page = if next { page + 1 } else { page.saturating_sub(1) };
                        cx.notify();
                    });
                },
                cx,
            )
        });
        let shown: Vec<_> = rows
            .iter()
            .skip((page - 1) * PAGE_SIZE)
            .take(PAGE_SIZE)
            .copied()
            .collect();
        div()
            .w_full()
            .min_w_0()
            .flex()
            .flex_col()
            .gap_3()
            .when(behind > 0, |body| {
                body.child(figures::section(
                    if behind > BARS {
                        tr_format!(
                            "Largest queue lag · %{shown} of %{count} queues",
                            shown = BARS,
                            count = behind
                        )
                    } else {
                        tr("Queue lag").to_owned()
                    },
                    Some(trailing),
                    cx,
                ))
                .child(render_bars(&rows, broker.is_none(), cx))
            })
            .child(figures::section(tr("Queue offsets"), Some(toggle), cx))
            .child(if shown.is_empty() {
                div()
                    .text_sm()
                    .text_color(palette.secondary_text)
                    .child(tr("No queue of this Topic is behind."))
            } else {
                render_offsets(&shown, pager, cx)
            })
    }

    fn online_clients(&self) -> String {
        let Some(clients) = self.store.clients.state.value() else {
            return self
                .listed_clients
                .as_ref()
                .map_or_else(|| tr("Unknown").to_owned(), observed_value);
        };
        let count = clients.value().map(|clients| clients.clients.len());
        match count {
            Some(count) if clients.is_complete() => count.to_string(),
            Some(count) => tr_format!("Partial (%{value})", value = count),
            None => tr("Unknown").to_owned(),
        }
    }
}

/// Shows the largest lags. A queue that is not behind has no bar.
fn render_bars(rows: &[&ConsumerProgressRow], with_broker: bool, cx: &gpui::App) -> Div {
    let palette = cx.palette();
    let bars: Vec<_> = rows.iter().filter(|row| row.delta > 0).take(BARS).collect();
    let largest = bars.first().map_or(1, |row| row.delta).max(1);
    div()
        .debug_selector(|| "consumer-progress-chart".to_owned())
        .w_full()
        .flex()
        .gap_2()
        .children(bars.into_iter().enumerate().map(|(index, row)| {
            let share = (row.delta as f64 / largest as f64) as f32;
            let tooltip = format!(
                "{} · {} · Q{} · {}",
                row.topic,
                row.broker_name,
                row.queue_id,
                grouped(row.delta)
            );
            div()
                .id(("consumer-progress-bar", index))
                .debug_selector(move || format!("consumer-progress-bar-{index}"))
                .flex_1()
                .min_w_0()
                .max_w(px(96.))
                .text_xs()
                .text_center()
                .tooltip(move |window, cx| Tooltip::new(tooltip.clone()).build(window, cx))
                .child(
                    div()
                        .h(px(CHART_HEIGHT + 20.))
                        .flex()
                        .flex_col()
                        .justify_end()
                        .items_center()
                        .border_b_1()
                        .border_color(palette.line)
                        .child(
                            div()
                                .h(px(20.))
                                .numeric()
                                .whitespace_nowrap()
                                .text_color(palette.text)
                                .child(grouped(row.delta)),
                        )
                        .child(
                            div()
                                .w(relative(0.5))
                                .min_w(px(10.))
                                .h(px((CHART_HEIGHT * share).max(3.)))
                                .rounded_t(px(4.))
                                .bg(palette.backlog),
                        ),
                )
                .child(
                    div()
                        .mt_1()
                        .text_color(palette.secondary_text)
                        .child(format!("Q{}", row.queue_id)),
                )
                .when(with_broker, |bar| {
                    bar.child(
                        div()
                            .one_line()
                            .text_color(palette.auxiliary_text)
                            .child(row.broker_name.clone()),
                    )
                })
        }))
}

fn render_offsets(rows: &[&ConsumerProgressRow], pager: Option<Div>, cx: &gpui::App) -> Div {
    let palette = cx.palette();
    let cell = |width: f32| div().w(px(width)).flex_none().text_right().numeric();
    let line = || div().w_full().flex().items_center().gap_2().px_3().py_2().text_sm();
    div()
        .debug_selector(|| "consumer-progress-offsets".to_owned())
        .w_full()
        .min_w_0()
        .overflow_hidden()
        .rounded_lg()
        .border_1()
        .border_color(palette.rule)
        .child(
            line()
                .bg(palette.faint)
                .text_color(palette.secondary_text)
                .font_medium()
                .child(div().flex_1().min_w_0().child("Broker"))
                .child(cell(44.).child(tr("Queue")))
                .child(cell(104.).child(tr("Maximum offset")))
                .child(cell(104.).child(tr("Consumer offset")))
                .child(cell(72.).child(tr("Lag"))),
        )
        .children(rows.iter().enumerate().map(|(index, row)| {
            div()
                .id(("consumer-progress-row", index))
                .debug_selector(move || format!("consumer-progress-row-{index}"))
                .border_t_1()
                .border_color(palette.rule)
                .child(
                    line()
                        .child(div().flex_1().min_w_0().one_line().child(row.broker_name.clone()))
                        .child(cell(44.).child(row.queue_id.to_string()))
                        .child(cell(104.).child(offset(row.broker_offset)))
                        .child(cell(104.).child(offset(row.consumer_offset)))
                        .child(
                            cell(72.)
                                .when(row.delta > 0, |lag| {
                                    lag.font_semibold().text_color(palette.warning.base)
                                })
                                .child(grouped(row.delta)),
                        ),
                )
                .child(
                    div()
                        .px_3()
                        .pb_2()
                        .text_xs()
                        .text_color(palette.auxiliary_text)
                        .child(last_consumed(row)),
                )
        }))
        .children(pager)
}

#[cfg(test)]
mod tests {
    use rocketmq_dashboard_common::{ConsumerIdentity, ConsumerProgress, ConsumerProgressRow};

    use super::{last_consumed, offset, queues, single_broker, topics};

    fn row(topic: &str, broker: &str, queue: i32, delta: i64) -> ConsumerProgressRow {
        ConsumerProgressRow {
            topic: topic.into(),
            broker_name: broker.into(),
            queue_id: queue,
            broker_offset: 100,
            consumer_offset: 100 - delta,
            delta,
            last_timestamp: 0,
        }
    }

    fn progress(rows: Vec<ConsumerProgressRow>) -> ConsumerProgress {
        ConsumerProgress::from_rows(ConsumerIdentity::parse("group").unwrap(), rows)
    }

    #[test]
    fn the_same_queue_number_on_two_brokers_stays_two_queues() {
        let progress = progress(vec![
            row("orders", "broker-b", 0, 7),
            row("orders", "broker-a", 0, 7),
            row("orders", "broker-a", 1, 0),
            row("audit", "broker-a", 0, -4),
        ]);
        let lags = topics(&progress);
        assert_eq!(
            lags.iter()
                .map(|topic| (topic.topic, topic.lag, topic.queues, topic.behind))
                .collect::<Vec<_>>(),
            [("orders", 14, 3, 2), ("audit", -4, 1, 0)]
        );
        let shown = queues(&progress, "orders", false);
        assert_eq!(
            shown
                .iter()
                .map(|row| (row.broker_name.as_str(), row.queue_id))
                .collect::<Vec<_>>(),
            [("broker-a", 0), ("broker-b", 0)]
        );
        assert_eq!(single_broker(&shown), None);
        assert_eq!(queues(&progress, "orders", true).len(), 3);
        // A negative lag is shown with all queues and never counts as a queue that is behind.
        assert!(queues(&progress, "audit", false).is_empty());
        assert_eq!(single_broker(&queues(&progress, "audit", true)), Some("broker-a"));
    }

    #[test]
    fn a_missing_position_is_unknown_and_not_zero() {
        assert_eq!((offset(-1).as_str(), offset(0).as_str()), ("Unknown", "0"));
        let mut row = row("orders", "broker-a", 0, 1);
        assert_eq!(last_consumed(&row), "Time of the consumed message is unknown");
        row.last_timestamp = 1_000;
        assert_eq!(last_consumed(&row), "Consumed up to 1970-01-01 00:00:01.000 UTC");
    }
}

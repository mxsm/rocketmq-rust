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

//! Layout of the Producers page: the query, the discovered groups and the clients of the query.

use std::collections::BTreeSet;

use gpui::{
    AnyElement, Context, Div, InteractiveElement as _, IntoElement, ParentElement as _, Pixels, Render, SharedString,
    StatefulInteractiveElement as _, Styled as _, Window, div, prelude::FluentBuilder as _, px,
};
use gpui_component::{
    Disableable as _, Sizable as _, StyledExt as _,
    button::{Button, ButtonVariants as _},
    input::Input,
    tooltip::Tooltip,
};
use rocketmq_dashboard_common::{ConsumerObservation, ConsumerObservationState, ConsumerUnknownReason, ProducerPage};

use super::ProducersView;
use crate::{
    components::{
        app_shell::page_gutter,
        detail_host, figures,
        list_panel::{self, Paging},
        states::{self, NoAction, NoticeTone},
        table_columns, topic_picker,
    },
    i18n::{tr, tr_format},
    state::Loadable,
    theme::{ActivePalette as _, NumericText as _},
};

/// Width of the panel with the discovered groups.
const GROUPS_WIDTH: Pixels = px(300.);

impl ProducersView {
    fn render_query(&self, supported: bool, cx: &mut Context<Self>) -> Div {
        let palette = cx.palette();
        let field = |label: &'static str, control: AnyElement| {
            div()
                .flex_1()
                .min_w(px(200.))
                .max_w(px(320.))
                .flex()
                .flex_col()
                .gap_1()
                .child(div().text_xs().text_color(palette.secondary_text).child(tr(label)))
                .child(control)
        };
        let draft = &self.store.draft_query;
        let complete = !draft.topic.trim().is_empty() && !draft.group.trim().is_empty();
        let discovery = match &self.store.topics.state {
            Loadable::Failed { previous: None, .. } => "Topics could not be listed. Enter the Topic.",
            Loadable::Idle | Loadable::InitialLoading => "Loading the Topics. You can already enter one.",
            state => match state.value() {
                Some(found) if found.observation != ConsumerObservationState::Complete => {
                    "Some Topics could not be listed. Enter a Topic that is missing."
                }
                Some(found) if found.topics.is_empty() => "No Topic was found. Enter the Topic.",
                _ => "The query needs both the Topic and the producer group.",
            },
        };
        div()
            .flex_shrink_0()
            .w_full()
            .min_w_0()
            .p_3()
            .flex()
            .flex_col()
            .gap_2()
            .rounded_lg()
            .border_1()
            .border_color(palette.rule)
            .bg(palette.panel)
            .child(
                div()
                    .w_full()
                    .flex()
                    .flex_wrap()
                    .items_end()
                    .gap_3()
                    .child(field(
                        "Listed Topics",
                        div()
                            .id("producer-topic-candidates")
                            .debug_selector(|| "producer-topic-candidates".to_owned())
                            .w_full()
                            .child(topic_picker::render(&self.topic_picker))
                            .into_any_element(),
                    ))
                    .child(field("Topic", Input::new(&self.topic).into_any_element()))
                    .child(field("Producer group", Input::new(&self.group).into_any_element()))
                    .child(
                        Button::new("producer-apply-query")
                            .debug_selector(|| "producer-apply-query".to_owned())
                            .label(tr("Query clients"))
                            .primary()
                            .loading(is_loading(&self.store.connections.state))
                            .disabled(!complete || !supported)
                            .on_click(cx.listener(|view, _, window, cx| view.apply_query(window, cx))),
                    ),
            )
            .child(match self.validation_error {
                Some(error) => div()
                    .debug_selector(|| "producer-query-error".to_owned())
                    .text_sm()
                    .text_color(palette.danger.base)
                    .child(tr(error)),
                None => div().text_xs().text_color(palette.auxiliary_text).child(tr(discovery)),
            })
    }

    fn render_groups(&self, page: ProducerPage, cx: &mut Context<Self>) -> Div {
        let palette = cx.palette();
        let header = div()
            .flex()
            .flex_col()
            .gap_2()
            .child(
                div()
                    .flex()
                    .items_center()
                    .justify_between()
                    .gap_2()
                    .child(
                        div()
                            .font_semibold()
                            .text_color(palette.heading)
                            .child(tr("Producer groups")),
                    )
                    .child(
                        Button::new("producer-refresh")
                            .debug_selector(|| "producer-refresh".to_owned())
                            .label(tr("Refresh"))
                            .small()
                            .outline()
                            .loading(is_loading(&self.store.inventory.state))
                            .on_click(cx.listener(|view, _, window, cx| view.refresh(window, cx))),
                    ),
            )
            .child(div().flex().child(list_panel::search_field(&self.keyword, cx)));
        let state = &self.store.inventory.state;
        let message = match state {
            Loadable::Idle | Loadable::InitialLoading => Some(tr("Loading the producer groups…").to_owned()),
            Loadable::Failed { previous: None, error } => Some(format!(
                "{} {}",
                error.localized_summary(),
                tr("You can still enter a Topic and a group.")
            )),
            _ if !page.items.is_empty() => None,
            _ if !self.store.filter.keyword.trim().is_empty() => {
                Some(tr("No producer group matches the search.").to_owned())
            }
            _ => Some(tr("No Broker reported a producer group.").to_owned()),
        };
        let rows = page.items.iter().enumerate().map(|(index, item)| {
            let group = item.identity.as_str().to_owned();
            let name = SharedString::from(group.clone());
            list_panel::option_row(
                ("producer-group-row", index),
                group == self.store.draft_query.group.trim(),
                cx,
            )
            .debug_selector(move || format!("producer-group-row-{index}"))
            .tooltip(move |window, cx| Tooltip::new(name.clone()).build(window, cx))
            .child(
                // Without wrapping, the text layout keeps its first width and never adds an ellipsis.
                div()
                    .flex_1()
                    .min_w_0()
                    .overflow_hidden()
                    .text_ellipsis()
                    .line_clamp(1)
                    .child(group.clone()),
            )
            .child(
                div()
                    .flex_none()
                    .numeric()
                    .text_color(palette.secondary_text)
                    .child(match &item.client_count {
                        ConsumerObservation::Complete(count) => count.to_string(),
                        ConsumerObservation::Partial { value, .. } => format!("≥ {value}"),
                        ConsumerObservation::Unknown { .. } => tr("Unknown").to_owned(),
                    }),
            )
            .on_click(cx.listener(move |view, _, window, cx| view.use_group(group.clone(), window, cx)))
        });
        let body = div()
            .id("producer-group-list")
            .size_full()
            .overflow_y_scroll()
            .p_3()
            .flex()
            .flex_col()
            .gap_2()
            .when_some(retained_failure(state), |body, error| {
                body.child(states::notice(NoticeTone::Warning, error, cx))
            })
            .map(|body| match message {
                Some(message) => body.child(
                    div()
                        .text_sm()
                        .whitespace_normal()
                        .text_color(palette.secondary_text)
                        .child(message),
                ),
                None => body
                    .child(
                        div()
                            .flex_shrink_0()
                            .px_3()
                            .flex()
                            .justify_between()
                            .text_xs()
                            .text_color(palette.auxiliary_text)
                            .child(tr("Group"))
                            .child(tr("Connections")),
                    )
                    .children(rows),
            });
        let owner = cx.weak_entity();
        let pager = Paging::Counted {
            page: page.page,
            pages: page.page_count,
            matches: page.total,
        }
        .render(
            ["producer-prev-page", "producer-next-page"],
            false,
            move |next, _, cx| {
                let _ = owner.update(cx, |view, cx| {
                    let page = view.store.page;
                    view.store.set_page(if next {
                        page.saturating_add(1)
                    } else {
                        page.saturating_sub(1)
                    });
                    cx.notify();
                });
            },
            cx,
        );
        list_panel::panel(Some(header), body, Some(pager), cx)
    }

    fn render_clients(&self, cx: &mut Context<Self>) -> Div {
        let palette = cx.palette();
        let state = &self.store.connections.state;
        let connections = self.loaded_clients();
        let count = connections.len();
        let clients = connections
            .iter()
            .map(|client| client.identity.as_str())
            .collect::<BTreeSet<_>>()
            .len();
        let known = matches!(
            state.value(),
            Some(ConsumerObservation::Complete(_) | ConsumerObservation::Partial { .. })
        );
        let header = div()
            .flex()
            .flex_col()
            .gap_1()
            .child(
                div()
                    .flex()
                    .items_center()
                    .gap_2()
                    .child(
                        div()
                            .font_semibold()
                            .text_color(palette.heading)
                            .child(tr("Client connections")),
                    )
                    .when(known, |title| {
                        title.child(
                            div()
                                .numeric()
                                .text_color(palette.auxiliary_text)
                                .child(figures::grouped(count as i128)),
                        )
                        .child(
                            div()
                                .text_sm()
                                .text_color(palette.auxiliary_text)
                                .child(tr_format!("Client IDs: %{count}", count = clients)),
                        )
                    }),
            )
            .child(
                div()
                    .debug_selector(|| "producer-applied-query".to_owned())
                    .min_w_0()
                    .whitespace_normal()
                    .text_sm()
                    .text_color(palette.secondary_text)
                    .child(match &self.store.applied_query {
                        Some(query) => tr_format!(
                            "Topic %{topic} · Producer group %{group}",
                            topic = query.topic(),
                            group = query.group().as_str(),
                        ),
                        None => tr("No query yet").to_owned(),
                    }),
            )
            .when(self.store.is_draft_changed(), |header| {
                header.child(
                    div()
                        .debug_selector(|| "producer-draft-changed".to_owned())
                        .whitespace_normal()
                        .text_sm()
                        .text_color(palette.warning.base)
                        .child(tr(
                            "The Topic or the group in the query was changed. This result belongs to the earlier query.",
                        )),
                )
            });
        let retry =
            || Some(cx.listener(|view: &mut Self, _: &gpui::ClickEvent, window, cx| view.apply_query(window, cx)));
        let message = match state {
            Loadable::Idle => Some(states::empty_state(
                tr("No query yet"),
                tr("Enter a Topic and a producer group, then select “Query clients”."),
                cx,
            )),
            Loadable::Failed { previous: None, error } => Some(states::error_state(
                tr("The clients could not be loaded"),
                error.localized_summary(),
                retry().filter(|_| !self.store.is_draft_changed()),
                None::<NoAction>,
                cx,
            )),
            state => match state.value() {
                Some(ConsumerObservation::Unknown {
                    reason: ConsumerUnknownReason::InvalidResponse,
                }) => Some(states::empty_state(
                    tr("No Broker serves this Topic"),
                    tr("The NameServers have no route for the Topic. Check its name."),
                    cx,
                )),
                Some(ConsumerObservation::Unknown { .. }) => Some(states::error_state(
                    tr("The clients are unknown"),
                    tr("No Broker answered the query, so the group can still have clients."),
                    retry().filter(|_| !self.store.is_draft_changed()),
                    None::<NoAction>,
                    cx,
                )),
                Some(ConsumerObservation::Partial { .. }) if count == 0 => Some(states::empty_state(
                    tr("No client was reported"),
                    tr("Only some Brokers answered. The others can still have clients of this group."),
                    cx,
                )),
                Some(ConsumerObservation::Complete(_)) if count == 0 => Some(states::empty_state(
                    tr("No connected client"),
                    tr("No producer of this group is connected to a Broker of this Topic."),
                    cx,
                )),
                _ => None,
            },
        };
        let partial = matches!(state.value(), Some(ConsumerObservation::Partial { .. })) && count > 0;
        let notices = [
            partial.then(|| tr("Only some Brokers answered. Clients can be missing.").to_owned()),
            retained_failure(state),
        ];
        let body = div()
            .size_full()
            .flex()
            .flex_col()
            .children(
                notices
                    .into_iter()
                    .flatten()
                    .map(|text| div().p_3().child(states::notice(NoticeTone::Warning, text, cx))),
            )
            .child(match message {
                Some(message) => div()
                    .id("producer-client-message")
                    .debug_selector(|| "producer-client-message".to_owned())
                    .flex_1()
                    .min_h_0()
                    .overflow_y_scroll()
                    .child(message)
                    .into_any_element(),
                None => {
                    let owner = cx.weak_entity();
                    div()
                        .flex_1()
                        .min_h_0()
                        .child(table_columns::frame(&self.clients, move |row, window, cx| {
                            let _ = owner.update(cx, |view, cx| view.open_client(row, window, cx));
                        }))
                        .into_any_element()
                }
            });
        list_panel::panel(Some(header), body, None, cx)
    }
}

fn is_loading<T>(state: &Loadable<T>) -> bool {
    matches!(state, Loadable::InitialLoading | Loadable::Refreshing(_))
}

/// Explains why older data is still shown.
fn retained_failure<T>(state: &Loadable<T>) -> Option<String> {
    match state {
        Loadable::Failed {
            previous: Some(_),
            error,
        } => Some(format!(
            "{} {}",
            error.localized_summary(),
            tr("The earlier result is still shown.")
        )),
        _ => None,
    }
}

impl Render for ProducersView {
    fn render(&mut self, window: &mut Window, cx: &mut Context<Self>) -> impl IntoElement {
        table_columns::fit(&self.clients, self.detail_host.compact_list(window, cx), cx);
        let supported = self.is_supported();
        let partial = self
            .store
            .inventory
            .state
            .value()
            .is_some_and(|inventory| inventory.observation != ConsumerObservationState::Complete);
        let query = self.render_query(supported, cx);
        // An open detail needs the room of the groups. The query stays above both.
        let groups = (!self.detail_host.is_inline()).then(|| {
            div()
                .w(GROUPS_WIDTH)
                .flex_none()
                .h_full()
                .flex()
                .flex_col()
                .child(self.render_groups(self.store.page(), cx))
        });
        let clients = div()
            .flex_1()
            .min_w_0()
            .h_full()
            .flex()
            .flex_col()
            .child(self.render_clients(cx));
        let lists = div()
            .flex_1()
            .min_h_0()
            .w_full()
            .flex()
            .gap_4()
            .children(groups)
            .child(clients);
        div()
            .id("producers-page")
            .size_full()
            .min_w_0()
            .px(page_gutter(window))
            .pb_6()
            .flex()
            .flex_col()
            .gap_3()
            .when(!supported, |page| {
                page.child(states::notice(
                    NoticeTone::Info,
                    tr("Producer discovery and client inspection require NameServer Direct scope in connection settings."),
                    cx,
                ))
            })
            .when(partial, |page| {
                page.child(states::notice(
                    NoticeTone::Warning,
                    tr("Some Brokers did not report their producer groups. The list can be incomplete."),
                    cx,
                ))
            })
            .child(query)
            .child(detail_host::split(&self.detail_host, lists, window, cx))
    }
}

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

//! Header, tabs and key lists of the Broker detail.

use gpui::{
    App, Context, Div, Entity, InteractiveElement as _, IntoElement, ParentElement as _, Render, SharedString,
    Styled as _, Window, div, list, prelude::FluentBuilder as _,
};
use gpui_component::{
    Disableable as _, IconName, Sizable as _, StyledExt as _,
    button::{Button, ButtonVariants as _},
    input::InputState,
    scroll::ScrollableElement as _,
    tab::TabBar,
};
use rocketmq_dashboard_common::{EndpointAvailability, filter_runtime_entries, is_sensitive_key};

use crate::{
    components::{
        figures::{self, fact, figure},
        focus_button::{MainAction as _, focus_button, focus_tab},
        list_panel,
        states::{self, NoticeTone},
    },
    features::{
        brokers::{availability, observed_rate, observed_string, role_label},
        inspector_store::ConfigSubmissionState,
    },
    i18n::{tr, tr_format},
    route::BrokerTab,
    state::Loadable,
    theme::ActivePalette as _,
};

use super::BrokerInspector;

const TABS: [(BrokerTab, &str); 3] = [
    (BrokerTab::Overview, "Overview"),
    (BrokerTab::Runtime, "Runtime"),
    (BrokerTab::Configuration, "Config"),
];

/// One resource of the detail. The key names its buttons.
#[derive(Clone, Copy)]
struct Resource {
    key: &'static str,
    title: &'static str,
    reload: fn(&mut BrokerInspector, &mut Context<BrokerInspector>),
}

const OVERVIEW: Resource = Resource {
    key: "broker-overview",
    title: "Overview",
    reload: BrokerInspector::refresh_overview,
};
const RUNTIME: Resource = Resource {
    key: "broker-runtime",
    title: "Runtime",
    reload: BrokerInspector::refresh_runtime,
};
const CONFIG: Resource = Resource {
    key: "broker-config",
    title: "Config",
    reload: |inspector, cx| inspector.refresh_config(false, cx),
};

impl BrokerInspector {
    fn copy_button(
        &self,
        id: impl Into<gpui::ElementId>,
        label: &'static str,
        value: String,
        cx: &mut Context<Self>,
    ) -> Button {
        let session = self.session_owner.clone();
        let revision = self.revision;
        focus_button(id)
            .icon(IconName::Copy)
            .tooltip(tr(label))
            .xsmall()
            .ghost()
            .on_click(cx.listener(move |inspector, _, window, cx| {
                inspector.access_task = Some(crate::components::protected_action::copy(
                    inspector.services.clone(),
                    session.clone(),
                    revision,
                    value.clone(),
                    window,
                    cx,
                ));
            }))
    }

    fn render_header(&self, cx: &mut Context<Self>) -> Div {
        let palette = cx.palette();
        let identity = &self.store.identity;
        let observed = self
            .store
            .overview
            .state
            .value()
            .map_or(EndpointAvailability::Unknown, |item| item.availability);
        div()
            .debug_selector(|| "broker-detail-header".to_owned())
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
                    .gap_3()
                    .child(
                        div()
                            .flex_1()
                            .min_w_0()
                            .whitespace_normal()
                            .text_lg()
                            .font_semibold()
                            .text_color(palette.heading)
                            .child(format!("{} / ID {}", identity.broker_name, identity.broker_id)),
                    )
                    .child(div().flex_none().child(availability(observed, cx))),
            )
            .child(
                div()
                    .w_full()
                    .min_w_0()
                    .flex()
                    .items_center()
                    .gap_2()
                    .text_sm()
                    .text_color(palette.secondary_text)
                    .child(
                        div()
                            .flex_1()
                            .min_w_0()
                            .whitespace_normal()
                            .child(format!("{} · {}", identity.cluster, identity.address)),
                    )
                    .child(
                        self.copy_button(
                            "copy-broker-detail-address",
                            "Copy address",
                            identity.address.clone(),
                            cx,
                        )
                        .flex_none(),
                    ),
            )
            .child(
                TabBar::new("broker-inspector-tabs")
                    .underline()
                    .selected_index(
                        TABS.iter()
                            .position(|(tab, _)| *tab == self.active_tab)
                            .unwrap_or_default(),
                    )
                    .children(TABS.map(|(_, label)| focus_tab().label(tr(label))))
                    .on_click(cx.listener(|inspector, index: &usize, _, cx| {
                        if let Some((tab, _)) = TABS.get(*index) {
                            inspector.set_tab(*tab, cx);
                        }
                    })),
            )
    }

    /// The first load, an empty answer or a failure of a resource that has no value to show.
    fn render_missing<T>(&self, resource: Resource, state: &Loadable<T>, cx: &mut Context<Self>) -> Div {
        let retry = |cx: &mut Context<Self>| {
            focus_button(SharedString::from(format!("refresh-{}-empty", resource.key)))
                .debug_selector(move || format!("refresh-{}-empty", resource.key))
                .label(tr("Retry"))
                .small()
                .outline()
                .on_click(cx.listener(move |inspector, _, _, cx| (resource.reload)(inspector, cx)))
        };
        match state {
            Loadable::Failed { error, .. } => {
                let summary = match (&self.store.submission, resource.key) {
                    (
                        ConfigSubmissionState::AppliedReloadFailed {
                            reported_generation, ..
                        },
                        "broker-config",
                    ) => tr_format!(
                        "The update is saved as version %{generation}, but the configuration could not be loaded again: %{error}",
                        generation = reported_generation,
                        error = error.localized_summary(),
                    ),
                    _ => error.localized_summary().to_owned(),
                };
                states::notice(NoticeTone::Danger, summary, cx)
                    .debug_selector(move || format!("{}-error", resource.key))
                    .child(retry(cx))
            }
            Loadable::Empty => div()
                .flex()
                .items_center()
                .gap_3()
                .text_sm()
                .text_color(cx.palette().secondary_text)
                .child(tr("No entries returned."))
                .child(retry(cx)),
            Loadable::Idle | Loadable::InitialLoading | Loadable::Refreshing(_) | Loadable::Ready(_) => div()
                .text_sm()
                .text_color(cx.palette().secondary_text)
                .child(tr("Loading…")),
        }
    }

    /// A failed refresh keeps the values on screen and says so.
    fn render_status<T>(&self, resource: Resource, state: &Loadable<T>, cx: &mut Context<Self>) -> Option<Div> {
        matches!(state, Loadable::Failed { .. })
            .then(|| {
                let inspector = cx.entity().downgrade();
                states::resource_status(
                    resource.key,
                    tr(resource.title),
                    state,
                    None,
                    move |_, _, cx| {
                        let _ = inspector.update(cx, |inspector, cx| (resource.reload)(inspector, cx));
                    },
                    cx,
                )
            })
            .flatten()
    }

    fn render_overview(&self, cx: &mut Context<Self>) -> Div {
        let state = &self.store.overview.state;
        let Some(item) = state.value() else {
            return self.render_missing(OVERVIEW, state, cx);
        };
        div()
            .flex()
            .flex_col()
            .gap_4()
            .children(self.render_status(OVERVIEW, state, cx))
            .child(figures::strip(
                [
                    figure(tr("Produce TPS"), observed_rate(&item.produce_tps)),
                    figure(tr("Consume TPS"), observed_rate(&item.consume_tps)),
                ],
                cx,
            ))
            .child(
                div()
                    .flex()
                    .flex_col()
                    .gap_3()
                    .child(fact(tr("Cluster"), item.identity.cluster.clone(), cx))
                    .child(fact(tr("Broker ID"), item.identity.broker_id.to_string(), cx))
                    .child(fact(tr("Address"), item.identity.address.clone(), cx))
                    .child(fact(tr("Role"), role_label(item.role), cx))
                    .child(fact(tr("Version"), observed_string(&item.version), cx)),
            )
    }

    fn render_runtime(&mut self, cx: &mut Context<Self>) -> Div {
        let state = &self.store.runtime.state;
        let Some(entries) = state.value() else {
            return self.render_missing(RUNTIME, state, cx).m_4();
        };
        let total = entries.len();
        let rows = filter_runtime_entries(entries, &self.store.runtime_filter)
            .into_iter()
            .map(|entry| Entry {
                key: entry.key.clone(),
                value: entry.copy_value().map(str::to_owned),
                copyable: true,
            })
            .collect::<Vec<_>>();
        let refresh = focus_button("refresh-broker-runtime")
            .label(tr("Refresh"))
            .outline()
            .disabled(matches!(state, Loadable::Refreshing(_)))
            .on_click(cx.listener(|inspector, _, _, cx| inspector.refresh_runtime(cx)));
        let head = div()
            .flex()
            .flex_col()
            .gap_3()
            .children(self.render_status(RUNTIME, state, cx))
            .child(key_toolbar(&self.runtime_filter, rows.len(), total, refresh, cx));
        self.render_entries(head, rows, cx)
    }

    fn render_config(&mut self, cx: &mut Context<Self>) -> Div {
        let state = &self.store.config.state;
        let Some(snapshot) = state.value() else {
            return self.render_missing(CONFIG, state, cx).m_4();
        };
        let busy = matches!(self.store.submission, ConfigSubmissionState::Submitting);
        let filter = self.store.config_filter.trim().to_lowercase();
        let entries = snapshot.entries();
        let rows = entries
            .iter()
            .filter(|(key, _)| key.to_lowercase().contains(&filter))
            .map(|(key, value)| Entry {
                key: key.clone(),
                value: (!is_sensitive_key(key)).then(|| value.clone()),
                copyable: false,
            })
            .collect::<Vec<_>>();
        let actions = div()
            .flex()
            .gap_2()
            .child(
                focus_button("refresh-broker-config")
                    .label(tr("Refresh"))
                    .outline()
                    .disabled(busy || self.store.stale || matches!(state, Loadable::Refreshing(_)))
                    .on_click(cx.listener(|inspector, _, _, cx| inspector.refresh_config(false, cx))),
            )
            .child(
                focus_button("edit-broker-config")
                    .debug_selector(|| "edit-broker-config".to_owned())
                    .label(if busy { tr("Applying…") } else { tr("Edit") })
                    .main_action()
                    .disabled(busy || self.store.stale || !self.store.write_ready() || self.config_dialog_open)
                    .on_click(cx.listener(|inspector, _, window, cx| inspector.open_config_editor(window, cx))),
            );
        let head = div()
            .flex()
            .flex_col()
            .gap_3()
            .children(self.render_status(CONFIG, state, cx))
            .child(key_toolbar(&self.config_filter, rows.len(), entries.len(), actions, cx))
            .child(
                div()
                    .text_xs()
                    .text_color(cx.palette().auxiliary_text)
                    .child(tr_format!(
                        "Version %{version}. The values of sensitive keys are hidden and cannot be edited.",
                        version = snapshot.generation,
                    )),
            );
        self.render_entries(head, rows, cx)
    }

    /// Keeps the filter in place above the rows. A Broker has hundreds of keys, so only the visible
    /// ones are drawn.
    fn render_entries(&mut self, head: Div, rows: Vec<Entry>, cx: &mut Context<Self>) -> Div {
        if !rows.iter().map(|row| &row.key).eq(&self.listed_keys) {
            self.listed_keys = rows.iter().map(|row| row.key.clone()).collect();
            self.entries.reset(rows.len());
        }
        div()
            .size_full()
            .min_h_0()
            .flex()
            .flex_col()
            .child(head.flex_none().w_full().p_4())
            .child(
                div()
                    .debug_selector(|| "broker-entries".to_owned())
                    .relative()
                    .flex_1()
                    .min_h_0()
                    .w_full()
                    .child(
                        list(
                            self.entries.clone(),
                            cx.processor(move |inspector, index: usize, _, cx| match rows.get(index) {
                                Some(row) => inspector.render_entry(index, row, cx).into_any_element(),
                                None => div().into_any_element(),
                            }),
                        )
                        .size_full(),
                    )
                    .vertical_scrollbar(&self.entries),
            )
    }

    /// One key with its value, or without it when the value is sensitive.
    fn render_entry(&self, index: usize, row: &Entry, cx: &mut Context<Self>) -> Div {
        let palette = cx.palette();
        let copy = row
            .value
            .clone()
            .filter(|_| row.copyable)
            .map(|value| self.copy_button(("copy-runtime", index), "Copy", value, cx));
        div()
            .debug_selector(move || format!("broker-entry-{index}"))
            .w_full()
            .px_4()
            .pb_3()
            .child(
                div()
                    .w_full()
                    .min_w_0()
                    .pb_2()
                    .flex()
                    .items_start()
                    .gap_3()
                    .border_b_1()
                    .border_color(palette.rule)
                    .text_sm()
                    .child(
                        div()
                            .w_2_5()
                            .flex_none()
                            .whitespace_normal()
                            .text_color(palette.secondary_text)
                            .child(row.key.clone()),
                    )
                    .child(
                        div()
                            .flex_1()
                            .min_w_0()
                            .whitespace_normal()
                            .text_color(if row.value.is_some() {
                                palette.text
                            } else {
                                palette.auxiliary_text
                            })
                            .child(row.value.clone().unwrap_or_else(|| tr("Hidden").to_owned())),
                    )
                    .children(copy.map(|copy| div().flex_none().child(copy))),
            )
    }
}

/// A row of the runtime or configuration tab. A sensitive value is absent.
struct Entry {
    key: String,
    value: Option<String>,
    copyable: bool,
}

fn key_toolbar(filter: &Entity<InputState>, matches: usize, total: usize, actions: impl IntoElement, cx: &App) -> Div {
    div()
        .w_full()
        .flex()
        .flex_wrap()
        .items_center()
        .justify_between()
        .gap_3()
        .child(
            div()
                .flex()
                .items_center()
                .gap_3()
                .child(list_panel::search_field(filter, cx))
                .child(
                    div()
                        .flex_none()
                        .text_xs()
                        .text_color(cx.palette().auxiliary_text)
                        .child(tr_format!("%{matches} of %{total}", matches = matches, total = total)),
                ),
        )
        .child(actions)
}

impl Render for BrokerInspector {
    fn render(&mut self, _: &mut Window, cx: &mut Context<Self>) -> impl IntoElement {
        let header = self.render_header(cx);
        let body = match self.active_tab {
            BrokerTab::Overview => div().size_full().child(
                div()
                    .id("broker-overview-scroll")
                    .size_full()
                    .min_h_0()
                    .overflow_y_scrollbar()
                    .child(div().w_full().min_w_0().p_4().child(self.render_overview(cx))),
            ),
            BrokerTab::Runtime => self.render_runtime(cx),
            BrokerTab::Configuration => self.render_config(cx),
        };
        div()
            .debug_selector(|| "broker-detail".to_owned())
            .size_full()
            .min_w_0()
            .min_h_0()
            .flex()
            .flex_col()
            .child(header)
            .when(self.store.stale, |detail| {
                detail.child(
                    states::notice(
                        NoticeTone::Warning,
                        tr("Stale — this Broker is no longer in current inventory"),
                        cx,
                    )
                    .flex_none()
                    .mx_4()
                    .mt_4(),
                )
            })
            .child(div().flex_1().min_h_0().w_full().child(body))
    }
}

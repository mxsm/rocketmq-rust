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

//! The form that edits the configuration of one Broker, and the list of its changes.

use std::collections::BTreeMap;

use gpui::{
    App, AppContext as _, Context, Div, Entity, InteractiveElement as _, IntoElement, ParentElement as _, Pixels,
    Render, StatefulInteractiveElement as _, Styled as _, Subscription, UniformListScrollHandle, Window, div,
    prelude::FluentBuilder as _, px, uniform_list,
};
use gpui_component::{
    StyledExt as _,
    checkbox::Checkbox,
    input::{Input, InputEvent, InputState},
};
use rocketmq_dashboard_common::BrokerConfigChange;

use crate::{
    components::{
        focus_button::FocusBorder as _,
        list_panel,
        states::{self, NoticeTone},
    },
    i18n::{Message, placeholder, tr, tr_format},
    theme::{ActivePalette as _, NumericText as _, metrics},
};

/// Every row has this height, so that only the visible ones are drawn. A Broker has hundreds of keys.
const ROW_HEIGHT: Pixels = px(62.);

pub(super) struct ConfigEditor {
    pub(super) inputs: BTreeMap<String, Entity<InputState>>,
    /// The values of the Broker that the changes start from.
    loaded: BTreeMap<String, String>,
    pending_draft: Option<BTreeMap<String, String>>,
    pub(super) filter: Entity<InputState>,
    changed_only: bool,
    failure: Option<Message>,
    scroll: UniformListScrollHandle,
    _filter: Subscription,
}

impl ConfigEditor {
    pub(super) fn new(
        draft: BTreeMap<String, String>,
        loaded: BTreeMap<String, String>,
        window: &mut Window,
        cx: &mut Context<Self>,
    ) -> Self {
        let filter =
            cx.new(|cx| InputState::new(window, cx).placeholder(placeholder("Filter configuration keys", window, cx)));
        let subscription = cx.subscribe(&filter, |editor, _, event: &InputEvent, cx| {
            if matches!(event, InputEvent::Change) {
                editor.scroll.scroll_to_item(0, gpui::ScrollStrategy::Top);
                cx.notify();
            }
        });
        let mut editor = Self {
            inputs: BTreeMap::new(),
            loaded,
            pending_draft: Some(draft),
            filter,
            changed_only: false,
            failure: None,
            scroll: UniformListScrollHandle::new(),
            _filter: subscription,
        };
        editor.apply_pending(window, cx);
        editor
    }

    pub(super) fn reconcile(
        &mut self,
        draft: BTreeMap<String, String>,
        loaded: BTreeMap<String, String>,
        cx: &mut Context<Self>,
    ) {
        self.inputs.retain(|key, _| draft.contains_key(key));
        self.pending_draft = Some(draft);
        self.loaded = loaded;
        self.failure = None;
        cx.notify();
    }

    /// States why a load or an update failed. The changes stay as they are.
    pub(super) fn report(&mut self, failure: Message, cx: &mut Context<Self>) {
        self.failure = Some(failure);
        cx.notify();
    }

    pub(super) fn values(&self, cx: &App) -> BTreeMap<String, String> {
        let mut values = self.pending_draft.clone().unwrap_or_default();
        values.extend(
            self.inputs
                .iter()
                .map(|(key, input)| (key.clone(), input.read(cx).value().to_string())),
        );
        values
    }

    pub(super) fn change_count(&self, cx: &App) -> usize {
        self.inputs.keys().filter(|key| self.is_changed(key, cx)).count()
    }

    fn is_changed(&self, key: &str, cx: &App) -> bool {
        self.inputs
            .get(key)
            .is_some_and(|input| self.loaded.get(key).map(String::as_str) != Some(input.read(cx).value().as_ref()))
    }

    fn apply_pending(&mut self, window: &mut Window, cx: &mut Context<Self>) {
        let Some(draft) = self.pending_draft.take() else {
            return;
        };
        self.inputs.retain(|key, _| draft.contains_key(key));
        for (key, value) in draft {
            if let Some(input) = self.inputs.get(&key) {
                input.update(cx, |input, cx| input.set_value(value, window, cx));
            } else {
                let input = cx.new(|cx| {
                    let input = InputState::new(window, cx);
                    // Enter reviews the changes. It must not add a line to a value that has none.
                    let input = if value.contains('\n') {
                        input.multi_line(true)
                    } else {
                        input.validate(|text, _| !text.contains(['\r', '\n']))
                    };
                    input.default_value(value)
                });
                self.inputs.insert(key, input);
            }
        }
    }

    pub(super) fn visible_keys(&self, cx: &App) -> Vec<String> {
        let filter = self.filter.read(cx).value().trim().to_lowercase();
        self.inputs
            .keys()
            .filter(|key| key.to_lowercase().contains(&filter) && (!self.changed_only || self.is_changed(key, cx)))
            .cloned()
            .collect()
    }

    fn render_row(&self, key: &str, cx: &App) -> Div {
        let palette = cx.palette();
        let changed = self.is_changed(key, cx);
        div()
            .h(ROW_HEIGHT)
            .w_full()
            .pr_3()
            .flex()
            .gap_3()
            .child(
                div()
                    .w_2_5()
                    .flex_none()
                    .pt_2()
                    .text_sm()
                    .whitespace_normal()
                    .line_clamp(2)
                    .text_color(palette.text)
                    .when(changed, |name| name.font_semibold())
                    .child(key.to_owned()),
            )
            .children(self.inputs.get(key).map(|input| {
                div()
                    .flex_1()
                    .min_w_0()
                    .child(Input::new(input).h(px(34.)))
                    .when(changed, |field| {
                        field.child(
                            div()
                                .mt_1()
                                .one_line()
                                .text_xs()
                                .text_color(palette.auxiliary_text)
                                .child(tr_format!(
                                    "Broker value: %{value}",
                                    value = shown_value(self.loaded.get(key).map_or("", String::as_str)),
                                )),
                        )
                    })
            }))
    }
}

impl Render for ConfigEditor {
    fn render(&mut self, window: &mut Window, cx: &mut Context<Self>) -> impl IntoElement {
        self.apply_pending(window, cx);
        let palette = cx.palette();
        let keys = self.visible_keys(cx);
        let changed = self.change_count(cx);
        let room = (window.viewport_size().height - px(330.)).clamp(px(140.), px(430.));
        div()
            .w_full()
            .flex()
            .flex_col()
            .gap_3()
            .children(self.failure.as_ref().map(|failure| {
                states::notice(NoticeTone::Danger, failure.to_string(), cx)
                    .debug_selector(|| "broker-config-editor-failure".to_owned())
            }))
            .child(
                div()
                    .flex()
                    .flex_wrap()
                    .items_center()
                    .gap_3()
                    .child(list_panel::search_field(&self.filter, cx))
                    .child(
                        Checkbox::new("broker-config-changed-only")
                            .focus_border()
                            .label(tr("Only changed keys"))
                            .checked(self.changed_only)
                            .on_click(cx.listener(|editor, checked: &bool, _, cx| {
                                editor.changed_only = *checked;
                                cx.notify();
                            })),
                    )
                    .child(
                        div()
                            .debug_selector(|| "broker-config-change-count".to_owned())
                            .text_sm()
                            .text_color(palette.secondary_text)
                            .child(tr_format!("Changed: %{count}", count = changed)),
                    ),
            )
            .child(if keys.is_empty() {
                div()
                    .h(room)
                    .pt_3()
                    .text_sm()
                    .text_color(palette.secondary_text)
                    .child(tr("No configuration key matches."))
                    .into_any_element()
            } else {
                div()
                    .debug_selector(|| "broker-config-editor".to_owned())
                    .child(
                        uniform_list(
                            "broker-config-editor",
                            keys.len(),
                            cx.processor(move |editor, range: std::ops::Range<usize>, _, cx| {
                                range
                                    .filter_map(|index| keys.get(index))
                                    .map(|key| editor.render_row(key, cx))
                                    .collect::<Vec<_>>()
                            }),
                        )
                        .track_scroll(self.scroll.clone())
                        .h(room),
                    )
                    .into_any_element()
            })
    }
}

fn shown_value(value: &str) -> &str {
    if value.is_empty() { tr("(empty)") } else { value }
}

/// Lists the old and the new value of every key that an update sends.
pub(super) fn render_changes(changes: &[BrokerConfigChange], cx: &App) -> impl IntoElement + use<> {
    let palette = cx.palette();
    let value = |label: &'static str, value: &str| {
        div()
            .flex()
            .gap_2()
            .child(
                div()
                    .w(px(52.))
                    .flex_none()
                    .text_color(palette.secondary_text)
                    .child(tr(label)),
            )
            .child(
                div()
                    .flex_1()
                    .min_w_0()
                    .whitespace_normal()
                    .text_color(palette.text)
                    .child(shown_value(value).to_owned()),
            )
    };
    let rows = changes
        .iter()
        .enumerate()
        .map(|(index, change)| {
            div()
                .debug_selector(move || format!("broker-config-change-{index}"))
                .flex()
                .flex_col()
                .gap_1()
                .p_3()
                .when(index > 0, |row| row.border_t_1().border_color(palette.rule))
                .child(
                    div()
                        .font_medium()
                        .text_color(palette.heading)
                        .child(change.key.clone()),
                )
                .child(value("Before", &change.previous_value))
                .child(value("After", &change.next_value))
        })
        .collect::<Vec<_>>();
    div()
        .id("broker-config-changes")
        .max_h(px(300.))
        .overflow_y_scroll()
        .rounded(metrics::CONTROL_RADIUS)
        .border_1()
        .border_color(palette.rule)
        .bg(palette.faint)
        .children(rows)
}

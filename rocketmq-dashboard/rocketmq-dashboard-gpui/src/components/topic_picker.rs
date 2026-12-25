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

//! Searchable Topic candidates shared by resource workspaces; manual input stays caller-owned.

use gpui::{
    App, AppContext as _, ClickEvent, Div, Entity, InteractiveElement as _, ParentElement as _, Stateful, Styled as _,
    Window, div,
};
use gpui_component::{
    Disableable as _, IconName,
    button::{Button, ButtonVariants as _},
    select::{SearchableVec, Select, SelectState},
};
use rocketmq_dashboard_common::TopicInventory;

use crate::{components::focus_button::focus_button, i18n::tr, state::Loadable};

pub(crate) type TopicPickerState = SelectState<SearchableVec<String>>;
pub(crate) fn state(window: &mut Window, cx: &mut App) -> Entity<TopicPickerState> {
    cx.new(|cx| SelectState::new(SearchableVec::new(Vec::<String>::new()), None, window, cx).searchable(true))
}
pub(crate) fn set_topics(
    picker: &Entity<TopicPickerState>,
    mut topics: Vec<String>,
    window: &mut Window,
    cx: &mut App,
) {
    topics.sort();
    topics.dedup();
    picker.update(cx, |picker, cx| {
        picker.set_items(SearchableVec::new(topics), window, cx);
        picker.set_selected_index(None, window, cx);
    });
}
pub(crate) fn render(state: &Entity<TopicPickerState>) -> Select<SearchableVec<String>> {
    Select::new(state)
        .search_placeholder(tr("Search..."))
        .placeholder(tr("Choose a discovered Topic"))
}

/// The picker with a button that reads the Topics again.
///
/// The parts are named `<name>-topic-picker` and `<name>-topics-refresh`.
pub(crate) fn with_refresh(
    name: &'static str,
    state: &Entity<TopicPickerState>,
    topics: &Loadable<TopicInventory>,
    enabled: bool,
    refresh: impl Fn(&ClickEvent, &mut Window, &mut App) + 'static,
) -> Div {
    let refresh = focus_button((name, 2_usize))
        .debug_selector(move || format!("{name}-topics-refresh"))
        .tooltip(tr("Refresh Topics"))
        .disabled(!enabled)
        .loading(matches!(topics, Loadable::InitialLoading | Loadable::Refreshing(_)))
        .on_click(refresh);
    let picker = div()
        .id((name, 1_usize))
        .debug_selector(move || format!("{name}-topic-picker"))
        .child(render(state));
    refreshable(picker, refresh)
}

/// A picker next to the button that reads its entries again.
pub(crate) fn refreshable(picker: Stateful<Div>, refresh: Button) -> Div {
    div()
        .w_full()
        .flex()
        .items_center()
        .gap_1()
        .child(picker.flex_1().min_w_0())
        .child(refresh.icon(IconName::Redo).ghost())
}

/// Says why a Topic can be missing from the picker.
pub(crate) fn hint(topics: &Loadable<TopicInventory>) -> Option<&'static str> {
    match topics {
        Loadable::InitialLoading => Some("Loading the Topics. You can already enter one."),
        Loadable::Failed { previous: None, .. } => Some("Topics could not be listed. Enter the Topic."),
        state => state
            .value()
            .is_some_and(|inventory| !inventory.completeness.is_complete())
            .then_some("Some Topics could not be listed. Enter a Topic that is missing."),
    }
}

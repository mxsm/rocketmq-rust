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

//! Keyboard search over names that are already in memory. It never starts a request.

use gpui::{
    App, AppContext as _, Context, Entity, EntityInputHandler as _, EventEmitter, Focusable as _,
    InteractiveElement as _, IntoElement, KeyBinding, ParentElement as _, Render, ScrollHandle, SharedString,
    StatefulInteractiveElement as _, Styled as _, Subscription, Window, div, prelude::FluentBuilder as _, px,
};
use gpui_component::{
    Icon, IconName, Sizable as _, StyledExt as _,
    input::{Input, InputEvent, InputState},
};

use super::form_dialog::single_line;
use crate::{
    assets::DashboardIcon,
    i18n::{placeholder, tr, tr_format},
    route::AppRoute,
    theme::{ActivePalette as _, NumericText as _},
};

gpui::actions!(quick_search, [OpenQuickSearch, PreviousResult, NextResult]);

const CONTEXT: &str = "QuickSearch";
/// More results need a longer search text.
const MAX_RESULTS: usize = 50;

/// `secondary` is Cmd on macOS and Ctrl elsewhere.
pub(crate) fn init(cx: &mut App) {
    // The arrows otherwise move the cursor of the input.
    let input = Some("QuickSearch > Input");
    cx.bind_keys([
        KeyBinding::new("secondary-k", OpenQuickSearch, None),
        KeyBinding::new("up", PreviousResult, input),
        KeyBinding::new("down", NextResult, input),
    ]);
}

pub(crate) const fn shortcut() -> &'static str {
    if cfg!(target_os = "macos") { "⌘ K" } else { "Ctrl K" }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum SearchKind {
    Page,
    Broker,
    Topic,
    Consumer,
    Producer,
}

impl SearchKind {
    pub const RESOURCES: [Self; 4] = [Self::Broker, Self::Topic, Self::Consumer, Self::Producer];

    const fn label(self) -> &'static str {
        match self {
            Self::Page => "Page",
            Self::Broker => "Broker",
            Self::Topic => "Topic",
            Self::Consumer => "Consumer group",
            Self::Producer => "Producer group",
        }
    }

    /// The page that lists the resources of this kind.
    pub const fn page(self) -> Option<AppRoute> {
        match self {
            Self::Page => None,
            Self::Broker => Some(AppRoute::Brokers),
            Self::Topic => Some(AppRoute::Topics),
            Self::Consumer => Some(AppRoute::Consumers),
            Self::Producer => Some(AppRoute::Producers),
        }
    }

    fn icon(self) -> Icon {
        match self {
            Self::Page => IconName::ArrowRight.into(),
            Self::Broker => DashboardIcon::Server.into(),
            Self::Topic => DashboardIcon::Layers.into(),
            Self::Consumer => DashboardIcon::Users.into(),
            Self::Producer => DashboardIcon::RadioTower.into(),
        }
    }
}

/// What a result opens.
#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) enum SearchTarget {
    Route(AppRoute),
    /// Producer groups have no route of their own.
    Producer(String),
    /// Nothing was found here. The page of this kind reads its list and applies the text.
    LookIn {
        kind: SearchKind,
        text: String,
    },
}

/// A name that can be found.
pub(crate) struct SearchEntry {
    kind: SearchKind,
    name: SharedString,
    /// Tells entries with the same name apart.
    detail: SharedString,
    target: SearchTarget,
    icon: Option<Icon>,
    name_key: String,
    words: String,
}

impl SearchEntry {
    pub fn new(kind: SearchKind, name: String, detail: String, target: SearchTarget) -> Self {
        let name_key = name.to_lowercase();
        Self {
            words: format!("{name_key}\n{}", detail.to_lowercase()),
            name_key,
            kind,
            name: name.into(),
            detail: detail.into(),
            target,
            icon: None,
        }
    }

    pub fn icon(mut self, icon: Icon) -> Self {
        self.icon = Some(icon);
        self
    }

    /// Lets another word find the entry, such as the English name of a translated page.
    pub fn also(mut self, word: &str) -> Self {
        self.words.push('\n');
        self.words.push_str(&word.to_lowercase());
        self
    }

    /// Smaller is better. All parts of the text must occur.
    fn rank(&self, text: &str) -> Option<u8> {
        if !text.split_whitespace().all(|part| self.words.contains(part)) {
            return None;
        }
        Some(if self.name_key == text {
            0
        } else if self.name_key.starts_with(text) {
            1
        } else if self.name_key.contains(text) {
            2
        } else {
            3
        })
    }
}

/// The names of one environment and session. The search drops them when it closes.
#[derive(Default)]
pub(crate) struct SearchIndex {
    pub entries: Vec<SearchEntry>,
    /// Kinds with no or only some names in memory.
    pub incomplete: Vec<SearchKind>,
}

pub(crate) struct QuickSearch {
    input: Entity<InputState>,
    index: SearchIndex,
    text: String,
    /// Positions in the index, best first.
    results: Vec<usize>,
    matches: usize,
    selected: usize,
    scroll: ScrollHandle,
    _input: Subscription,
}

impl EventEmitter<SearchTarget> for QuickSearch {}

impl QuickSearch {
    pub fn new(index: SearchIndex, window: &mut Window, cx: &mut Context<Self>) -> Self {
        let input = cx.new(|cx| {
            InputState::new(window, cx)
                .validate(single_line)
                .placeholder(placeholder("Search pages and loaded resources", window, cx))
        });
        let mut search = Self {
            _input: cx.subscribe_in(&input, window, |search, input, event, window, cx| match event {
                InputEvent::Change => {
                    search.text = input.read(cx).value().trim().to_lowercase();
                    search.update_results();
                    cx.notify();
                }
                InputEvent::PressEnter { .. } if !search.is_composing(window, cx) => search.open(search.selected, cx),
                _ => {}
            }),
            input,
            index,
            text: String::new(),
            results: Vec::new(),
            matches: 0,
            selected: 0,
            scroll: ScrollHandle::new(),
        };
        search.update_results();
        search
    }

    pub fn focus(&self, window: &mut Window, cx: &mut Context<Self>) {
        self.input.focus_handle(cx).focus(window);
    }

    /// While an input method composes text, Enter and the arrows belong to its candidates.
    fn is_composing(&self, window: &mut Window, cx: &mut Context<Self>) -> bool {
        self.input
            .update(cx, |input, cx| input.marked_text_range(window, cx).is_some())
    }

    fn update_results(&mut self) {
        let mut ranked = self
            .index
            .entries
            .iter()
            .enumerate()
            .filter_map(|(position, entry)| {
                if self.text.is_empty() {
                    // Without a text, the pages are the useful part of a long list.
                    return (entry.kind == SearchKind::Page).then_some((0, position));
                }
                entry.rank(&self.text).map(|rank| (rank, position))
            })
            .collect::<Vec<_>>();
        ranked.sort_unstable();
        self.matches = ranked.len();
        self.results = ranked
            .into_iter()
            .take(MAX_RESULTS)
            .map(|(_, position)| position)
            .collect();
        self.selected = 0;
        self.scroll.scroll_to_item(0);
    }

    /// Without a match, each resource page can be searched instead. A page that can still have the name comes first.
    fn fallback(&self) -> [SearchKind; 4] {
        let mut kinds = SearchKind::RESOURCES;
        kinds.sort_by_key(|kind| !self.index.incomplete.contains(kind));
        kinds
    }

    fn rows(&self) -> usize {
        if self.results.is_empty() {
            SearchKind::RESOURCES.len()
        } else {
            self.results.len()
        }
    }

    fn step(&mut self, forward: bool, window: &mut Window, cx: &mut Context<Self>) {
        if self.is_composing(window, cx) {
            cx.propagate();
            return;
        }
        let rows = self.rows();
        self.selected = (self.selected + if forward { 1 } else { rows - 1 }) % rows;
        self.scroll.scroll_to_item(self.selected);
        cx.notify();
    }

    fn open(&mut self, row: usize, cx: &mut Context<Self>) {
        let target = match self.results.get(row) {
            Some(position) => Some(self.index.entries[*position].target.clone()),
            None => self.fallback().get(row).map(|kind| SearchTarget::LookIn {
                kind: *kind,
                text: self.input.read(cx).value().trim().to_owned(),
            }),
        };
        if let Some(target) = target {
            cx.emit(target);
        }
    }

    fn render_row(&self, row: usize, cx: &mut Context<Self>) -> impl IntoElement + use<> {
        let palette = *cx.palette();
        let (kind, icon, name, detail) = match self.results.get(row) {
            Some(position) => {
                let entry = &self.index.entries[*position];
                let icon = entry.icon.clone().unwrap_or_else(|| entry.kind.icon());
                (tr(entry.kind.label()), icon, entry.name.clone(), entry.detail.clone())
            }
            None => {
                let kind = self.fallback()[row];
                let page = kind.page().map_or("", |page| tr(page.title()));
                let label = tr_format!("Look in %{page}", page = page);
                ("", kind.icon(), label.into(), SharedString::default())
            }
        };
        let selected = row == self.selected;
        div()
            .id(("quick-search-result", row))
            .debug_selector(move || format!("quick-search-result-{row}"))
            .w_full()
            .h(px(38.))
            .flex_none()
            .px_3()
            .flex()
            .items_center()
            .gap_3()
            .rounded_lg()
            .text_sm()
            .cursor_pointer()
            .when(selected, |line| line.bg(palette.selected))
            .when(!selected, |line| line.hover(|line| line.bg(palette.hover)))
            .child(icon.size(px(16.)).flex_none().text_color(if selected {
                palette.accent
            } else {
                palette.auxiliary_text
            }))
            .child(
                div()
                    .min_w(px(120.))
                    .one_line()
                    .font_medium()
                    .text_color(palette.heading)
                    // A name without a detail can use the room of the detail.
                    .map(|text| match detail.is_empty() {
                        true => text.flex_1(),
                        false => text.flex_shrink_0().max_w(px(300.)),
                    })
                    .child(name),
            )
            .when(!detail.is_empty(), |line| {
                line.child(
                    div()
                        .flex_1()
                        .min_w_0()
                        .one_line()
                        .text_xs()
                        .text_color(palette.secondary_text)
                        .child(detail),
                )
            })
            .child(
                div()
                    .flex_none()
                    .text_xs()
                    .text_color(palette.auxiliary_text)
                    .child(kind),
            )
            .on_click(cx.listener(move |search, _, _, cx| search.open(row, cx)))
    }

    /// Says what the search covers, so that a missing name is not taken for a missing resource.
    fn coverage(&self) -> Option<String> {
        if self.index.incomplete.is_empty() {
            return None;
        }
        let kinds = self
            .index
            .incomplete
            .iter()
            .filter_map(|kind| kind.page())
            .map(|page| tr(page.title()))
            .collect::<Vec<_>>()
            .join(", ");
        Some(tr_format!(
            "Not completely loaded: %{kinds}. Open the page to load its list.",
            kinds = kinds
        ))
    }
}

impl Render for QuickSearch {
    fn render(&mut self, window: &mut Window, cx: &mut Context<Self>) -> impl IntoElement {
        let palette = *cx.palette();
        let line = |name: &'static str, text: String| {
            div()
                .debug_selector(move || name.to_owned())
                .w_full()
                .px_3()
                .whitespace_normal()
                .text_xs()
                .text_color(palette.secondary_text)
                .child(text)
        };
        let nothing = self
            .results
            .is_empty()
            .then(|| line("quick-search-empty", tr("No loaded name matches.").to_owned()));
        let more = (self.matches > self.results.len()).then(|| {
            line(
                "quick-search-more",
                tr_format!(
                    "The first %{shown} of %{count} matches. Type more to find the others.",
                    shown = self.results.len(),
                    count = self.matches
                ),
            )
        });
        let coverage = self.coverage().map(|text| line("quick-search-coverage", text));
        let room = (window.viewport_size().height - px(260.)).max(px(114.)).min(px(418.));
        div()
            .key_context(CONTEXT)
            .debug_selector(|| "quick-search".into())
            .on_action(cx.listener(|search, _: &PreviousResult, window, cx| search.step(false, window, cx)))
            .on_action(cx.listener(|search, _: &NextResult, window, cx| search.step(true, window, cx)))
            .w_full()
            .flex()
            .flex_col()
            .gap_2()
            .child(
                Input::new(&self.input).prefix(Icon::new(IconName::Search).small().text_color(palette.secondary_text)),
            )
            .children(nothing)
            .child(
                div()
                    .id("quick-search-results")
                    .w_full()
                    .max_h(room)
                    .overflow_y_scroll()
                    .track_scroll(&self.scroll)
                    .flex()
                    .flex_col()
                    .children(
                        (0..self.rows())
                            .map(|row| self.render_row(row, cx).into_any_element())
                            .collect::<Vec<_>>(),
                    ),
            )
            .children(more)
            .children(coverage)
            .child(
                line(
                    "quick-search-keys",
                    tr("Up and Down select · Enter opens · Esc closes").to_owned(),
                )
                .pt_2()
                .border_t_1()
                .border_color(palette.rule),
            )
    }
}

#[cfg(test)]
impl QuickSearch {
    pub(crate) fn input_for_test(&self) -> Entity<InputState> {
        self.input.clone()
    }

    pub(crate) fn names_for_test(&self) -> Vec<String> {
        self.results
            .iter()
            .map(|position| {
                let entry = &self.index.entries[*position];
                format!("{} {}", entry.name, entry.detail).trim().to_owned()
            })
            .collect()
    }

    pub(crate) fn selected_for_test(&self) -> usize {
        self.selected
    }
}

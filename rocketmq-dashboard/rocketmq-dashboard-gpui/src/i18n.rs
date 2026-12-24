// Copyright 2025 The RocketMQ Rust Authors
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

//! Presentation strings share the active locale with the native component library.

use std::fmt;

use gpui::{
    App, AppContext as _, Context, Div, ElementId, Entity, Global, InteractiveElement as _, IntoElement, KeyBinding,
    ParentElement as _, SharedString, Styled as _, Subscription, Window, div, px,
};
use gpui_component::{
    IndexPath, Selectable as _, Sizable as _,
    button::Button,
    input::InputState,
    select::{Select, SelectEvent, SelectItem, SelectState},
    table::Column,
    tooltip::Tooltip,
};

use crate::preferences::{Preference, Preferences};

rust_i18n::i18n!("locales");

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub(crate) enum Language {
    #[default]
    English,
    SimplifiedChinese,
}

impl Global for Language {}

impl Preference for Language {
    const EXTENSION: &'static str = "locale";

    fn from_tag(tag: &str) -> Self {
        match tag {
            "zh-CN" => Self::SimplifiedChinese,
            _ => Self::English,
        }
    }

    fn tag(self) -> &'static str {
        match self {
            Self::English => "en",
            Self::SimplifiedChinese => "zh-CN",
        }
    }
}

impl Language {
    const ALL: [Self; 2] = [Self::English, Self::SimplifiedChinese];

    fn name(self) -> &'static str {
        match self {
            Self::English => "English",
            Self::SimplifiedChinese => "简体中文",
        }
    }

    pub(crate) fn translate(self, english: &'static str) -> &'static str {
        lookup(self, english, english)
    }

    pub(crate) fn partial_observation(self) -> &'static str {
        lookup(self, "observation.partial", "Partial")
    }

    pub(crate) fn current() -> Self {
        Self::from_tag(&gpui_component::locale())
    }
}

pub(crate) fn initialize(language: Language, preferences: Preferences<Language>, cx: &mut App) {
    bind_dialog_language_keys(cx);
    cx.set_global(preferences);
    gpui_component::set_locale(language.tag());
    cx.set_global(language);
}

fn select(language: Language, window: &mut Window, cx: &mut App) {
    if language == Language::current() {
        return;
    }
    gpui_component::set_locale(language.tag());
    cx.set_global(language);
    if let Some(preferences) = cx.try_global::<Preferences<Language>>() {
        // A failed write is logged. The choice stays active for this run.
        drop(preferences.save(language));
    }
    window.set_window_title(tr("RocketMQ Dashboard"));
    cx.refresh_windows();
}

impl SelectItem for Language {
    type Value = Self;
    fn title(&self) -> SharedString {
        self.name().into()
    }
    fn value(&self) -> &Self {
        self
    }
}

/// A stable native Select retains its focus and selection while the rest of the window redraws.
pub(crate) struct LanguagePicker {
    state: Entity<SelectState<Vec<Language>>>,
    _subscriptions: [Subscription; 2],
}

impl LanguagePicker {
    pub(crate) fn new<V: 'static>(window: &mut Window, cx: &mut Context<V>) -> Self {
        let choices = Language::ALL.to_vec();
        let selected = choices
            .iter()
            .position(|choice| *choice == Language::current())
            .map(|ix| IndexPath::default().row(ix));
        let state = cx.new(|cx| SelectState::new(choices, selected, window, cx));
        let subscription = cx.subscribe_in(&state, window, |_, _, event, window, cx| {
            if let SelectEvent::Confirm(Some(language)) = event {
                select(*language, window, cx);
            }
        });
        let shell_select = state.clone();
        let sync = cx.observe_global_in::<Language>(window, move |_, window, cx| {
            let language = *cx.global::<Language>();
            if shell_select.read(cx).selected_value() != Some(&language) {
                shell_select.update(cx, |state, cx| state.set_selected_value(&language, window, cx));
            }
        });
        Self {
            state,
            _subscriptions: [subscription, sync],
        }
    }

    pub(crate) fn render(&self) -> impl IntoElement {
        div()
            .id("dashboard-language")
            .debug_selector(|| "dashboard-language".into())
            .w(px(116.))
            .h(px(30.))
            .flex_shrink_0()
            .live_tooltip(|_| tr("Language"))
            .child(Select::new(&self.state).small())
    }
}

gpui::actions!(dashboard, [ChooseDialogLanguage]);

pub(crate) fn bind_dialog_language_keys(cx: &mut App) {
    // Enter on a language choice must not submit the enclosing form.
    cx.bind_keys([KeyBinding::new(
        "enter",
        ChooseDialogLanguage,
        Some("DialogLanguageChoice"),
    )]);
}

/// Keep language choices inside the dialog's focus group, above the blocking overlay.
pub(crate) fn editable_dialog_title(english: &'static str) -> impl IntoElement {
    let title = tr(english);
    div()
        .flex()
        .flex_wrap()
        .items_center()
        .justify_between()
        .gap_2()
        // Some editable dialogs also have a native close button in the top-right corner.
        .pr_5()
        .child(
            div()
                .debug_selector(move || format!("dialog-title-{title}"))
                .child(title),
        )
        .child(div().flex().gap_1().children(Language::ALL.map(|language| {
            Button::new(language.tag())
                .small()
                .label(language.name())
                .selected(language == Language::current())
                .debug_selector(move || format!("dialog-language-{}", language.tag()))
                .key_context("DialogLanguageChoice")
                .on_action(move |_: &ChooseDialogLanguage, window, cx| select(language, window, cx))
                .on_click(move |_, window, cx| select(language, window, cx))
        })))
}

fn lookup<'a>(language: Language, key: &str, english: &'a str) -> &'a str {
    if language == Language::English {
        return english;
    }
    _RUST_I18N_BACKEND.translate(language.tag(), key).unwrap_or(english)
}

/// English source text is also the key and the fallback for missing translations.
pub(crate) fn tr(english: &str) -> &str {
    lookup(Language::current(), english, english)
}

pub(crate) fn tr_context(key: &'static str, english: &'static str) -> &'static str {
    lookup(Language::current(), key, english)
}

pub(crate) trait LiveTooltip {
    fn live_tooltip<E: IntoElement>(self, content: impl Fn(&App) -> E + Clone + 'static) -> Self;
}

impl<T: gpui::InteractiveElement> LiveTooltip for T {
    fn live_tooltip<E: IntoElement>(mut self, content: impl Fn(&App) -> E + Clone + 'static) -> Self {
        let state = self.interactivity();
        let language = Language::current();
        // Translated layouts can move the control away from a stationary pointer.
        // Expire the old hover state. Button and Select keep their own focus handles.
        if language != Language::English {
            state.element_id = state.element_id.take().map(|id| match id {
                ElementId::Name(name) => ElementId::NamedInteger(name, language as u64),
                id => (id, language.tag()).into(),
            });
        }
        state.tooltip(move |window, cx| {
            let content = content.clone();
            Tooltip::element(move |_, cx| content(cx)).build(window, cx)
        });
        self
    }
}

macro_rules! tr_format {
    ($key:expr, $($name:ident = $value:expr),+ $(,)?) => {{
        rust_i18n::replace_patterns($crate::i18n::tr($key), &[$(stringify!($name)),+], &[$(($value).to_string()),+])
    }};
}
pub(crate) use tr_format;

/// Keep feedback as a template until the next render, including feedback already on screen.
#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) enum Message {
    Text(&'static str),
    Raw(String),
    Formatted(&'static str, Vec<(&'static str, Message)>),
}

impl Message {
    pub(crate) fn text(english: &'static str) -> Self {
        Self::Text(english)
    }
    pub(crate) fn raw(value: impl Into<String>) -> Self {
        Self::Raw(value.into())
    }
    pub(crate) fn formatted(key: &'static str, values: impl IntoIterator<Item = (&'static str, String)>) -> Self {
        Self::with_messages(key, values.into_iter().map(|(name, value)| (name, Self::Raw(value))))
    }
    pub(crate) fn with_messages(key: &'static str, values: impl IntoIterator<Item = (&'static str, Message)>) -> Self {
        Self::Formatted(key, values.into_iter().collect())
    }
}

impl From<&'static str> for Message {
    fn from(key: &'static str) -> Self {
        Self::Text(key)
    }
}

impl From<String> for Message {
    fn from(value: String) -> Self {
        Self::Raw(value)
    }
}

impl fmt::Display for Message {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Text(key) => f.write_str(tr(key)),
            Self::Raw(value) => f.write_str(value),
            Self::Formatted(template, values) => {
                let (keys, values): (Vec<_>, Vec<_>) =
                    values.iter().map(|(key, value)| (*key, value.to_string())).unzip();
                f.write_str(&rust_i18n::replace_patterns(tr(template), &keys, &values))
            }
        }
    }
}

/// A locale change edits only the existing input's placeholder, preserving its editor and selection.
pub(crate) fn placeholder(key: &'static str, window: &mut Window, cx: &mut Context<InputState>) -> &'static str {
    let subscription = cx.observe_global_in::<Language>(window, move |input, window, cx| {
        input.set_placeholder(tr(key), window, cx);
    });
    cx.on_release(move |_, _| drop(subscription)).detach();
    tr(key)
}

/// Column names remain stable for sorting and resizing.
pub(crate) fn table_header(column: &Column) -> Div {
    let language = Language::current();
    let translated = if language == Language::English {
        None
    } else {
        _RUST_I18N_BACKEND.translate(language.tag(), column.name.as_ref())
    };
    div().size_full().child(
        translated
            .map(SharedString::from)
            .unwrap_or_else(|| column.name.clone()),
    )
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn uses_english_and_falls_back_to_the_source_for_missing_translations() {
        assert_eq!(lookup(Language::English, "Topics", "Topics"), "Topics");
        assert_eq!(lookup(Language::SimplifiedChinese, "Topics", "Topics"), "主题");
        assert_eq!(
            lookup(Language::SimplifiedChinese, "missing.key", "Original wording"),
            "Original wording"
        );
        assert_eq!(
            lookup(Language::SimplifiedChinese, "observation.partial", "Partial"),
            "不完整"
        );
    }

    #[test]
    fn formatting_does_not_interpret_user_values_as_translation_patterns() {
        let endpoint = String::from("Test / 主题 / %{proxy} / {name}");
        for (language, expected) in [(Language::English, "Proxy: "), (Language::SimplifiedChinese, "Proxy：")] {
            let key = "Proxy: %{proxy}";
            let rendered =
                rust_i18n::replace_patterns(lookup(language, key, key), &["proxy"], std::slice::from_ref(&endpoint));
            assert_eq!(rendered, expected.to_owned() + &endpoint);
        }
    }
}

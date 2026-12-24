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
//! A select with a fixed set of translated options. It opens and changes with the keyboard.

use gpui::{App, AppContext as _, Entity, SharedString, Window};
use gpui_component::select::{SelectItem, SelectState};

use crate::i18n::Message;

#[derive(Clone)]
pub(crate) struct Choice<T: Clone> {
    label: Message,
    value: T,
}

impl<T: Clone> SelectItem for Choice<T> {
    type Value = T;

    /// Translates on every frame, so a language change needs no update of the options.
    fn title(&self) -> SharedString {
        self.label.to_string().into()
    }

    fn value(&self) -> &T {
        &self.value
    }
}

pub(crate) type Picker<T> = SelectState<Vec<Choice<T>>>;

pub(crate) fn choice<T: Clone>(label: impl Into<Message>, value: T) -> Choice<T> {
    Choice {
        label: label.into(),
        value,
    }
}

pub(crate) fn picker<T: Clone + PartialEq + 'static>(
    items: Vec<Choice<T>>,
    value: &T,
    window: &mut Window,
    cx: &mut App,
) -> Entity<Picker<T>> {
    cx.new(|cx| {
        let mut picker = SelectState::new(items, None, window, cx);
        picker.set_selected_value(value, window, cx);
        picker
    })
}

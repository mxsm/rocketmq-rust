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
//! Shared column state, row selection and cells of the resource tables.

use crate::i18n::{Language, tr};
use gpui::{
    AnyElement, App, Div, ElementId, Entity, Focusable as _, InteractiveElement as _, IntoElement, KeyBinding,
    ParentElement as _, SharedString, Styled as _, Subscription, Window, div, px,
};
use gpui_component::{
    ActiveTheme as _, IconName, Sizable as _, Size, StyledExt as _,
    button::{Button, ButtonVariants as _},
    table::{Column, Table, TableDelegate, TableEvent, TableState},
};

gpui::actions!(inventory, [OpenSelectedRow]);

pub(crate) fn init(cx: &mut App) {
    cx.bind_keys([KeyBinding::new("enter", OpenSelectedRow, Some("Inventory"))]);
}

pub(crate) struct ColumnSpec {
    key: &'static str,
    title: &'static str,
    width: f32,
    number: bool,
    fixed: bool,
}

pub(crate) const fn text(key: &'static str, title: &'static str, width: f32) -> ColumnSpec {
    ColumnSpec {
        key,
        title,
        width,
        number: false,
        fixed: false,
    }
}

/// Numbers and their header are aligned to the right.
pub(crate) const fn number(key: &'static str, title: &'static str, width: f32) -> ColumnSpec {
    ColumnSpec {
        number: true,
        ..text(key, title, width)
    }
}

impl ColumnSpec {
    pub const fn fixed(mut self) -> Self {
        self.fixed = true;
        self
    }
}

struct ColumnState {
    title: &'static str,
    number: bool,
    column: Column,
}

/// Columns in their current order. Cells are found by key because a column can be moved.
pub(crate) struct TableColumns(Vec<ColumnState>);

impl TableColumns {
    pub fn new(specs: impl IntoIterator<Item = ColumnSpec>, cx: &App) -> Self {
        let language = cx.try_global::<Language>().copied().unwrap_or_default();
        Self(
            specs
                .into_iter()
                .map(|spec| {
                    let column = Column::new(spec.key, language.translate(spec.title)).width(px(spec.width));
                    ColumnState {
                        title: spec.title,
                        number: spec.number,
                        // Another column dropped before a fixed one would take its place.
                        column: if spec.fixed {
                            column.fixed_left().movable(false)
                        } else {
                            column
                        },
                    }
                })
                .collect(),
        )
    }

    pub fn len(&self) -> usize {
        self.0.len()
    }

    pub fn column(&self, index: usize) -> &Column {
        &self.0[index].column
    }

    pub fn key(&self, index: usize) -> &str {
        self.column(index).key.as_ref()
    }

    pub fn move_column(&mut self, from: usize, to: usize) {
        let column = self.0.remove(from);
        self.0.insert(to, column);
    }

    pub fn header(&self, index: usize) -> Div {
        self.aligned(index).font_medium().child(self.column(index).name.clone())
    }

    pub fn cell(&self, index: usize, value: impl Into<SharedString>) -> AnyElement {
        self.aligned(index).child(value.into()).into_any_element()
    }

    fn aligned(&self, index: usize) -> Div {
        let cell = div().w_full().min_w_0().truncate().text_sm();
        if self.0[index].number { cell.text_right() } else { cell }
    }

    /// The table keeps its own column names and widths. Copy resized widths back, or the next table
    /// refresh would restore the initial widths.
    pub fn observe<D: ResourceTable>(table: &Entity<TableState<D>>, cx: &mut App) -> [Subscription; 2] {
        table.update(cx, |_, cx| {
            let widths = cx.subscribe(&cx.entity(), |table, _, event, _| {
                if let TableEvent::ColumnWidthsChanged(widths) = event {
                    for (state, width) in table.delegate_mut().columns_mut().0.iter_mut().zip(widths) {
                        state.column.width = *width;
                    }
                }
            });
            let language = cx.observe_global::<Language>(|table, cx| {
                let language = *cx.global::<Language>();
                for state in &mut table.delegate_mut().columns_mut().0 {
                    state.column.name = language.translate(state.title).into();
                }
                table.refresh(cx);
            });
            [widths, language]
        })
    }
}

pub(crate) trait ResourceTable: TableDelegate {
    type Key: PartialEq + 'static;

    fn columns_mut(&mut self) -> &mut TableColumns;

    /// The stable identity of the resource shown in `row`.
    fn row_key(&self, row: usize) -> Option<Self::Key>;
}

/// Change the rows and keep the same resource selected. Selection is cleared when that resource is
/// no longer shown, so Enter cannot open another resource that moved into its row.
pub(crate) fn update_rows<D: ResourceTable>(table: &Entity<TableState<D>>, cx: &mut App, update: impl FnOnce(&mut D)) {
    table.update(cx, |table, cx| {
        let selected = table.selected_row();
        let key = selected.and_then(|row| table.delegate().row_key(row));
        update(table.delegate_mut());
        if selected.is_some() {
            let rows = table.delegate().rows_count(cx);
            let row = key.and_then(|key| (0..rows).find(|row| table.delegate().row_key(*row).as_ref() == Some(&key)));
            match row {
                Some(row) if selected == Some(row) => {}
                Some(row) => table.set_selected_row(row, cx),
                None => table.clear_selection(cx),
            }
        }
        cx.notify();
    });
}

/// A table that scrolls horizontally inside its own area. Enter opens the selected row.
pub(crate) fn frame<D: ResourceTable>(
    table: &Entity<TableState<D>>,
    open: impl Fn(usize, &mut Window, &mut App) + 'static,
) -> Div {
    let state = table.clone();
    div()
        .size_full()
        .min_h_0()
        .min_w_0()
        .key_context("Inventory")
        .on_action(move |_: &OpenSelectedRow, window, cx| {
            let table = state.read(cx);
            // Enter on a button in a row belongs to that button.
            match table.selected_row() {
                Some(row) if table.focus_handle(cx).is_focused(window) => open(row, window, cx),
                _ => cx.propagate(),
            }
        })
        .child(
            Table::new(table)
                .bordered(false)
                .scrollbar_visible(true, true)
                .with_size(Size::Large),
        )
}

pub(crate) fn empty(message: impl Into<SharedString>, cx: &App) -> Div {
    div()
        .size_full()
        .p_4()
        .flex()
        .items_center()
        .justify_center()
        .text_sm()
        .text_color(cx.theme().muted_foreground)
        .child(message.into())
}

/// A long identifier. The tooltip shows all of it and the button copies it.
pub(crate) fn identifier(
    id: impl Into<ElementId>,
    value: impl Into<SharedString>,
    copy: impl Fn(String, &mut Window, &mut App) + 'static,
) -> AnyElement {
    let value = value.into();
    let id = id.into();
    let selector = id.to_string();
    let tooltip = value.clone();
    div()
        .w_full()
        .min_w_0()
        .flex()
        .items_center()
        .gap_1()
        .text_sm()
        .child(div().flex_1().min_w_0().truncate().child(value.clone()))
        .child(
            Button::new(id)
                .icon(IconName::Copy)
                .xsmall()
                .ghost()
                .debug_selector(move || selector)
                .tooltip(format!("{} · {tooltip}", tr("Copy")))
                .on_click(move |_, window, cx| copy(value.to_string(), window, cx)),
        )
        .into_any_element()
}

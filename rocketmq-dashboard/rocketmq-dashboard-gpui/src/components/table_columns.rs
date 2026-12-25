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

use std::rc::Rc;

use crate::{
    components::focus_button::focus_button,
    i18n::{Language, tr},
    theme::NumericText as _,
};
use gpui::{
    AnyElement, App, Div, ElementId, Entity, Focusable as _, InteractiveElement as _, IntoElement, KeyBinding,
    ParentElement as _, Pixels, ScrollStrategy, SharedString, Styled as _, Subscription, Window, canvas, div,
    prelude::FluentBuilder as _, px,
};
use gpui_component::{
    ActiveTheme as _, Icon, IconName, Sizable as _, Size, StyledExt as _,
    button::{Button, ButtonVariants as _},
    table::{Column, Table, TableDelegate, TableEvent, TableState},
};

gpui::actions!(inventory, [OpenSelectedRow]);

pub(crate) fn init(cx: &mut App) {
    cx.bind_keys([KeyBinding::new("enter", OpenSelectedRow, Some("Inventory"))]);
}

#[derive(Clone, Copy)]
pub(crate) struct ColumnSpec {
    key: &'static str,
    title: &'static str,
    width: f32,
    number: bool,
    fixed: bool,
    wide: bool,
    sortable: bool,
    optional: u8,
}

pub(crate) const fn text(key: &'static str, title: &'static str, width: f32) -> ColumnSpec {
    ColumnSpec {
        key,
        title,
        width,
        number: false,
        fixed: false,
        wide: false,
        sortable: false,
        optional: 0,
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

    /// The header is a button that sorts the list. See [`TableColumns::on_sort`].
    pub const fn sortable(mut self) -> Self {
        self.sortable = true;
        self
    }

    /// A column that a narrow list leaves out, because the detail shows it too. The lowest number goes first.
    pub const fn optional(mut self, order: u8) -> Self {
        self.optional = order;
        self
    }

    /// A compact column that needs a wide list.
    pub const fn wide(mut self) -> Self {
        self.wide = true;
        self
    }
}

/// The button column of a compact list.
pub(crate) const OPEN: ColumnSpec = text("actions", "", 44.);

/// Space of a list that has its detail next to it.
#[derive(Clone, Copy, Debug, PartialEq)]
pub(crate) struct CompactList {
    pub width: Pixels,
    pub wide: bool,
}

struct ColumnState {
    title: &'static str,
    number: bool,
    sortable: bool,
    /// The smallest useful width. A wide table adds to it.
    base: Pixels,
    optional: u8,
    column: Column,
}

impl ColumnState {
    fn new(spec: &ColumnSpec, language: Language) -> Self {
        let column = Column::new(spec.key, language.translate(spec.title)).width(px(spec.width));
        Self {
            title: spec.title,
            number: spec.number,
            sortable: spec.sortable,
            base: px(spec.width),
            optional: spec.optional,
            // Another column dropped before a fixed one would take its place.
            column: if spec.fixed {
                column.fixed_left().movable(false)
            } else {
                column
            },
        }
    }
}

/// Columns in their current order. Cells are found by key because a column can be moved.
///
/// A list next to its detail shows its compact columns. They are separate from the full columns,
/// whose widths and order therefore return when the detail closes.
pub(crate) struct TableColumns {
    full: Vec<ColumnState>,
    compact_specs: Vec<ColumnSpec>,
    compact: Option<(CompactList, Vec<ColumnState>)>,
    on_sort: Option<OnSort>,
    sort: Option<(&'static str, SortOrder)>,
    /// Optional columns that the narrow table left out, with the place that each one had.
    dropped: Vec<(usize, ColumnState)>,
    /// The table width that the full columns fill.
    filled: Option<Pixels>,
    /// Widths that the operator chose stay as they are.
    resized: bool,
}

type OnSort = Rc<dyn Fn(&str, &mut Window, &mut App)>;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum SortOrder {
    Ascending,
    Descending,
}

impl TableColumns {
    pub fn new(specs: impl IntoIterator<Item = ColumnSpec>, cx: &App) -> Self {
        let language = cx.try_global::<Language>().copied().unwrap_or_default();
        Self {
            full: specs
                .into_iter()
                .map(|spec| ColumnState::new(&spec, language))
                .collect(),
            compact_specs: Vec::new(),
            compact: None,
            on_sort: None,
            sort: None,
            dropped: Vec::new(),
            filled: None,
            resized: false,
        }
    }

    /// Called with the key of a sortable column when its header is pressed.
    pub fn on_sort(&mut self, on_sort: impl Fn(&str, &mut Window, &mut App) + 'static) {
        self.on_sort = Some(Rc::new(on_sort));
    }

    /// States the order of the rows in the headers.
    pub fn set_sort(&mut self, key: &'static str, order: SortOrder) {
        self.sort = Some((key, order));
    }

    /// Sets the columns shown next to an open detail. The first text column uses the space that the
    /// others leave.
    pub fn with_compact(mut self, specs: impl IntoIterator<Item = ColumnSpec>) -> Self {
        self.compact_specs = specs.into_iter().collect();
        self
    }

    fn shown(&self) -> &[ColumnState] {
        self.compact.as_ref().map_or(&self.full, |(_, columns)| columns)
    }

    fn shown_mut(&mut self) -> &mut Vec<ColumnState> {
        match &mut self.compact {
            Some((_, columns)) => columns,
            None => &mut self.full,
        }
    }

    pub fn is_compact(&self) -> bool {
        self.compact.is_some()
    }

    /// Returns whether the shown columns changed.
    fn set_compact(&mut self, list: Option<CompactList>, language: Language) -> bool {
        if self.compact.as_ref().map(|(list, _)| *list) == list {
            return false;
        }
        self.compact = list.map(|list| {
            let specs = || self.compact_specs.iter().filter(|spec| list.wide || !spec.wide);
            let total: f32 = specs().map(|spec| spec.width).sum();
            // The panel around the table has a border at both sides.
            let rest = (list.width - px(2. + total)).max(px(0.));
            let mut columns: Vec<_> = specs().map(|spec| ColumnState::new(spec, language)).collect();
            if let Some(flexible) = columns
                .iter_mut()
                .find(|state| !matches!(state.column.key.as_ref(), "select" | "actions"))
            {
                flexible.column.width += rest;
            }
            (list, columns)
        });
        true
    }

    /// Fits the full columns to the table. A narrow table leaves out its optional columns, the lowest
    /// number first. A wide table shares its rest among the columns in proportion to their widths.
    /// Returns whether a column changed.
    fn fill(&mut self, width: Pixels) -> bool {
        if !self.needs_fill(width) {
            return false;
        }
        self.filled = Some(width);
        let before: Vec<_> = self
            .full
            .iter()
            .map(|state| (state.title, state.column.width))
            .collect();
        while let Some((index, state)) = self.dropped.pop() {
            self.full.insert(index.min(self.full.len()), state);
        }
        let total = |states: &[ColumnState]| states.iter().fold(px(0.), |sum, state| sum + state.base);
        while total(&self.full) > width {
            let next = self.full.iter().enumerate().filter(|(_, state)| state.optional > 0);
            let Some((index, _)) = next.min_by_key(|(_, state)| state.optional) else {
                break;
            };
            self.dropped.push((index, self.full.remove(index)));
        }
        let grows = |state: &&mut ColumnState| !matches!(state.column.key.as_ref(), "select" | "actions");
        let rest = (width - total(&self.full)).max(px(0.));
        let growing = self
            .full
            .iter_mut()
            .filter(grows)
            .fold(px(0.), |sum, state| sum + state.base);
        for state in self.full.iter_mut().filter(grows) {
            state.column.width = state.base + (rest * (state.base / growing)).floor();
        }
        let after = self.full.iter().map(|state| (state.title, state.column.width));
        !after.eq(before)
    }

    fn needs_fill(&self, width: Pixels) -> bool {
        self.compact.is_none() && !self.resized && self.filled != Some(width)
    }

    pub fn len(&self) -> usize {
        self.shown().len()
    }

    pub fn column(&self, index: usize) -> &Column {
        &self.shown()[index].column
    }

    pub fn key(&self, index: usize) -> &str {
        self.column(index).key.as_ref()
    }

    pub fn move_column(&mut self, from: usize, to: usize) {
        let columns = self.shown_mut();
        let column = columns.remove(from);
        columns.insert(to, column);
    }

    pub fn header(&self, index: usize) -> AnyElement {
        let state = &self.shown()[index];
        let name = state.column.name.clone();
        let Some(on_sort) = self.on_sort.clone().filter(|_| state.sortable) else {
            return self.aligned(index).font_medium().child(name).into_any_element();
        };
        let key = state.column.key.clone();
        let selector = format!("sort-{key}");
        let (icon, tooltip) = match self.sort.filter(|(sorted, _)| *sorted == key.as_ref()) {
            Some((_, SortOrder::Ascending)) => (IconName::ArrowUp, "Sorted from low to high"),
            Some((_, SortOrder::Descending)) => (IconName::ArrowDown, "Sorted from high to low"),
            None => (IconName::ChevronsUpDown, "Sort by this column"),
        };
        // The name has its own width. Rounding would cut it if it could end with an ellipsis.
        div()
            .w_full()
            .min_w_0()
            .overflow_hidden()
            .whitespace_nowrap()
            // Room for the focus ring.
            .py(px(2.))
            .flex()
            .when(state.number, |header| header.justify_end())
            .child(
                focus_button(SharedString::from(selector.clone()))
                    .debug_selector(move || selector.clone())
                    .xsmall()
                    .ghost()
                    .px_1()
                    .tooltip(tr(tooltip))
                    .child(
                        div()
                            .flex()
                            .items_center()
                            .gap_1()
                            .text_sm()
                            .font_medium()
                            .child(name)
                            .child(Icon::new(icon).xsmall()),
                    )
                    .on_click(move |_, window, cx| on_sort(&key, window, cx)),
            )
            .into_any_element()
    }

    pub fn cell(&self, index: usize, value: impl Into<SharedString>) -> AnyElement {
        self.aligned(index).child(value.into()).into_any_element()
    }

    /// A cell with its own element, for a value that needs more than plain text.
    pub fn cell_with(&self, index: usize, value: impl IntoElement) -> AnyElement {
        self.aligned(index).child(value).into_any_element()
    }

    fn aligned(&self, index: usize) -> Div {
        let cell = div().w_full().min_w_0().one_line().text_sm();
        if self.shown()[index].number {
            cell.text_right()
        } else {
            cell
        }
    }

    /// The table keeps its own column names and widths. Copy resized widths back, or the next table
    /// refresh would restore the initial widths.
    pub fn observe<D: ResourceTable>(table: &Entity<TableState<D>>, cx: &mut App) -> [Subscription; 2] {
        table.update(cx, |_, cx| {
            let widths = cx.subscribe(&cx.entity(), |table, _, event, _| {
                if let TableEvent::ColumnWidthsChanged(widths) = event {
                    let columns = table.delegate_mut().columns_mut();
                    columns.resized |= columns.compact.is_none();
                    for (state, width) in columns.shown_mut().iter_mut().zip(widths) {
                        state.column.width = *width;
                    }
                }
            });
            let language = cx.observe_global::<Language>(|table, cx| {
                let language = *cx.global::<Language>();
                let columns = table.delegate_mut().columns_mut();
                let compact = columns.compact.iter_mut().flat_map(|(_, columns)| columns);
                let dropped = columns.dropped.iter_mut().map(|(_, state)| state);
                for state in columns.full.iter_mut().chain(dropped).chain(compact) {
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

/// Shows the compact columns while the detail is next to the list. Pages call this on every render.
pub(crate) fn fit<D: ResourceTable>(table: &Entity<TableState<D>>, list: Option<CompactList>, cx: &mut App) {
    let language = cx.try_global::<Language>().copied().unwrap_or_default();
    table.update(cx, |table, cx| {
        if table.delegate_mut().columns_mut().set_compact(list, language) {
            table.refresh(cx);
            // The toolbar needs more lines next to a detail, which can hide the opened row.
            if list.is_some()
                && let Some(row) = table.selected_row()
            {
                table.vertical_scroll_handle.scroll_to_item(row, ScrollStrategy::Center);
            }
            cx.notify();
        }
    });
}

/// Selects the row of an opened resource, so that it stays marked next to its detail.
pub(crate) fn select<D: ResourceTable>(table: &Entity<TableState<D>>, key: &D::Key, cx: &mut App) {
    table.update(cx, |table, cx| {
        let row = (0..table.delegate().rows_count(cx)).find(|row| table.delegate().row_key(*row).as_ref() == Some(key));
        match row {
            Some(row) if table.selected_row() == Some(row) => {}
            Some(row) => table.set_selected_row(row, cx),
            None => table.clear_selection(cx),
        }
    });
}

/// The button that opens a row. A compact list has room for an icon only.
pub(crate) fn open_button(columns: &TableColumns, id: impl Into<ElementId>) -> Button {
    let button = focus_button(id).small();
    if columns.is_compact() {
        button.icon(IconName::ChevronRight).ghost().tooltip(tr("Open"))
    } else {
        button.label(tr("Open")).outline()
    }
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
    let measured = table.clone();
    div()
        .relative()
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
            canvas(
                move |bounds, _, cx| {
                    let width = bounds.size.width;
                    if !measured.update(cx, |table, _| table.delegate_mut().columns_mut().needs_fill(width)) {
                        return;
                    }
                    // The table keeps its own copy of the columns. Both change together after this frame.
                    cx.defer(move |cx| {
                        measured.update(cx, |table, cx| {
                            if table.delegate_mut().columns_mut().fill(width) {
                                table.refresh(cx);
                                cx.notify();
                            }
                        });
                    });
                },
                |_, _, _, _| {},
            )
            .absolute()
            .size_full(),
        )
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
    shortened(id, value.clone(), value, copy)
}

/// The start and the end of a Message ID. Messages of one Broker or producer share the start.
///
/// `start` and `end` are the numbers of characters to keep.
pub(crate) fn short_id(id: &str, start: usize, end: usize) -> SharedString {
    if id.is_ascii() && id.len() > start + end + 1 {
        format!("{}…{}", &id[..start], &id[id.len() - end..]).into()
    } else {
        id.to_owned().into()
    }
}

/// An identifier that shows other text. The tooltip and the button still use all of it.
pub(crate) fn shortened(
    id: impl Into<ElementId>,
    shown: SharedString,
    value: SharedString,
    copy: impl Fn(String, &mut Window, &mut App) + 'static,
) -> AnyElement {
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
        .child(div().flex_1().min_w_0().one_line().child(shown))
        .child(
            focus_button(id)
                .icon(IconName::Copy)
                .xsmall()
                .ghost()
                .debug_selector(move || selector)
                .tooltip(format!("{} · {tooltip}", tr("Copy")))
                .on_click(move |_, window, cx| copy(value.to_string(), window, cx)),
        )
        .into_any_element()
}

#[cfg(test)]
mod tests {
    use gpui::px;

    use super::{CompactList, TableColumns, short_id, text};
    use crate::i18n::Language;

    #[gpui::test]
    fn a_wide_table_shares_its_rest_until_the_operator_chooses_a_width(cx: &mut gpui::TestAppContext) {
        let columns = || {
            [
                text("select", "", 40.),
                text("name", "Name", 300.),
                text("role", "Role", 100.).optional(1),
                text("actions", "", 60.),
            ]
        };
        let mut table = cx.update(|cx| TableColumns::new(columns(), cx).with_compact([text("name", "Name", 100.)]));
        let widths = |table: &TableColumns| {
            (0..table.len())
                .map(|index| table.column(index).width)
                .collect::<Vec<_>>()
        };
        assert!(table.fill(px(900.)));
        assert_eq!(widths(&table), [px(40.), px(600.), px(200.), px(60.)]);
        assert!(!table.fill(px(900.)), "the same width needs no refresh");
        // A narrow table leaves out its optional column, then it scrolls.
        assert!(table.fill(px(460.)));
        assert_eq!(widths(&table), [px(40.), px(360.), px(60.)]);
        assert!(table.fill(px(300.)));
        assert_eq!(widths(&table), [px(40.), px(300.), px(60.)]);
        assert!(table.fill(px(500.)));
        assert_eq!(widths(&table), [px(40.), px(300.), px(100.), px(60.)]);
        assert_eq!(table.key(2), "role", "a returned column has its old place");
        let compact = CompactList {
            width: px(500.),
            wide: false,
        };
        assert!(table.set_compact(Some(compact), Language::English));
        assert!(!table.fill(px(900.)), "compact columns have their own rule");
        assert!(table.set_compact(None, Language::English));
        table.resized = true;
        assert!(!table.fill(px(900.)));
    }

    #[test]
    fn a_short_id_keeps_both_ends_and_a_shorter_one_stays_complete() {
        assert_eq!(short_id("AC1F0003122C6B884D577C80", 8, 6).as_ref(), "AC1F0003…577C80");
        assert_eq!(short_id("AC1F0003122C6B8", 8, 6).as_ref(), "AC1F0003122C6B8");
        let text = "\u{6d88}".repeat(40);
        assert_eq!(short_id(&text, 8, 6).as_ref(), text);
    }
}

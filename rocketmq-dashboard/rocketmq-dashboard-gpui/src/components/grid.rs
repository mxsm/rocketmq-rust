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
//! A small read-only table inside a detail.
//!
//! It draws every row it gets. Page long results before.

use gpui::{AnyElement, App, Div, InteractiveElement as _, ParentElement as _, SharedString, Styled as _, div, px};
use gpui_component::StyledExt as _;

use crate::{
    i18n::tr,
    theme::{ActivePalette as _, NumericText as _, metrics},
};

pub(crate) struct GridColumn {
    title: &'static str,
    /// A column without a width shares the space that the others leave.
    width: Option<f32>,
    number: bool,
}

pub(crate) const fn flexible(title: &'static str) -> GridColumn {
    GridColumn {
        title,
        width: None,
        number: false,
    }
}

pub(crate) const fn text(title: &'static str, width: f32) -> GridColumn {
    GridColumn {
        title,
        width: Some(width),
        number: false,
    }
}

/// Numbers and their header are aligned to the right.
pub(crate) const fn number(title: &'static str, width: f32) -> GridColumn {
    GridColumn {
        title,
        width: Some(width),
        number: true,
    }
}

pub(crate) enum GridCell {
    Text(SharedString),
    /// An action or a value with its own style.
    Element(AnyElement),
}

impl From<SharedString> for GridCell {
    fn from(text: SharedString) -> Self {
        Self::Text(text)
    }
}

impl From<String> for GridCell {
    fn from(text: String) -> Self {
        Self::Text(text.into())
    }
}

impl From<&'static str> for GridCell {
    fn from(text: &'static str) -> Self {
        Self::Text(text.into())
    }
}

impl From<AnyElement> for GridCell {
    fn from(element: AnyElement) -> Self {
        Self::Element(element)
    }
}

pub(crate) struct GridRow {
    /// One value for each column.
    pub(crate) cells: Vec<GridCell>,
    /// Quiet text below the values.
    pub(crate) note: Option<SharedString>,
}

/// Draws the rows below their headers. Rows are named `<id>-row-<index>`.
pub(crate) fn render(
    id: &'static str,
    columns: &[GridColumn],
    rows: impl IntoIterator<Item = GridRow>,
    footer: Option<Div>,
    cx: &App,
) -> Div {
    let palette = cx.palette();
    let cell = |column: &GridColumn| {
        let cell = match column.width {
            Some(width) => div().w(px(width)).flex_none(),
            None => div().flex_1().min_w_0(),
        };
        if column.number {
            cell.text_right().numeric()
        } else {
            cell.whitespace_normal()
        }
    };
    let line = || div().w_full().flex().items_center().gap_2().px_3().py_2().text_sm();
    div()
        .debug_selector(move || id.to_owned())
        .w_full()
        .min_w_0()
        .overflow_hidden()
        .rounded(metrics::CONTROL_RADIUS)
        .border_1()
        .border_color(palette.rule)
        .child(
            line()
                .bg(palette.faint)
                .text_color(palette.secondary_text)
                .font_medium()
                .children(columns.iter().map(|column| cell(column).child(tr(column.title)))),
        )
        .children(rows.into_iter().enumerate().map(|(index, row)| {
            div()
                .debug_selector(move || format!("{id}-row-{index}"))
                .border_t_1()
                .border_color(palette.rule)
                .child(
                    line().children(columns.iter().zip(row.cells).map(|(column, value)| match value {
                        GridCell::Text(text) => cell(column).child(text),
                        GridCell::Element(element) => cell(column).child(element),
                    })),
                )
                .children(row.note.map(|note| {
                    div()
                        .px_3()
                        .pb_2()
                        .text_xs()
                        .text_color(palette.auxiliary_text)
                        .child(note)
                }))
        }))
        .children(footer)
}

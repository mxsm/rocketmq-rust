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
//! the data source knows about further pages.

use crate::{
    components::figures,
    components::focus_button::focus_button,
    i18n::{tr, tr_format},
    state::UiError,
    theme::{ActivePalette as _, metrics},
};
use gpui::{
    AnyElement, App, Div, ElementId, Entity, InteractiveElement as _, IntoElement, MouseButton, ParentElement as _,
    Pixels, Stateful, Styled as _, Window, canvas, div, prelude::FluentBuilder as _, px,
};
use gpui_component::{
    Disableable as _, Icon, IconName, Sizable as _,
    input::{Input, InputState},
};

/// Fewest rows of a page.
pub(crate) const MIN_ROWS: usize = 10;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum Paging {
    /// All matching rows are known.
    Counted { page: usize, pages: usize, matches: usize },
    /// The storage returns the cursor of the next page. The number of matches is unknown.
    Cursor {
        page: usize,
        size: usize,
        previous: bool,
        next: bool,
    },
    /// A scan of Broker queues. A full page may be followed by an empty one.
    Scan { page: u32, rows: usize, next: bool },
}

impl Paging {
    pub const EMPTY: Self = Self::Counted {
        page: 1,
        pages: 1,
        matches: 0,
    };

    fn label(self) -> String {
        match self {
            Self::Counted { page, pages, matches } => tr_format!(
                "Page %{page} of %{total} · %{count} in total",
                page = page,
                total = pages,
                count = matches,
            ),
            Self::Cursor { page, size, .. } => {
                tr_format!("Page %{page} · up to %{size} records", page = page, size = size)
            }
            Self::Scan { page, next: true, .. } => tr_format!("Page %{page} · more pages may follow", page = page),
            Self::Scan { page, rows: 0, .. } if page > 1 => {
                tr_format!("Page %{page} · this page is empty", page = page)
            }
            Self::Scan { page, .. } => tr_format!("Page %{page}", page = page),
        }
    }

    fn previous(self) -> bool {
        match self {
            Self::Counted { page, .. } => page > 1,
            Self::Scan { page, .. } => page > 1,
            Self::Cursor { previous, .. } => previous,
        }
    }

    fn next(self) -> bool {
        match self {
            Self::Counted { page, pages, .. } => page < pages,
            Self::Cursor { next, .. } | Self::Scan { next, .. } => next,
        }
    }

    /// `ids` name the Previous and Next buttons. `on_page` receives `true` for the next page.
    pub fn render(
        self,
        ids: [&'static str; 2],
        busy: bool,
        on_page: impl Fn(bool, &mut Window, &mut App) + Clone + 'static,
        cx: &App,
    ) -> Div {
        let button = |forward: bool| {
            let on_page = on_page.clone();
            let (id, icon, label, enabled) = if forward {
                (ids[1], IconName::ChevronRight, tr("Next"), self.next())
            } else {
                (ids[0], IconName::ChevronLeft, tr("Previous"), self.previous())
            };
            focus_button(id)
                .debug_selector(move || id.to_owned())
                .icon(icon)
                .tooltip(label)
                .small()
                .outline()
                .disabled(busy || !enabled)
                .on_click(move |_, window, cx| on_page(forward, window, cx))
        };
        div()
            .flex_shrink_0()
            .w_full()
            .px_4()
            .py_2()
            .flex()
            .flex_wrap()
            .items_center()
            .justify_between()
            .gap_2()
            .border_t_1()
            .border_color(cx.palette().rule)
            .text_sm()
            .text_color(cx.palette().secondary_text)
            .child(self.label())
            .child(div().flex().gap_2().child(button(false)).child(button(true)))
    }
}

/// Filters on the left and page actions on the right. Both wrap in a narrow window.
pub(crate) fn toolbar(filters: Div, actions: Div) -> Div {
    div()
        .w_full()
        .flex_shrink_0()
        .flex()
        .flex_wrap()
        .items_center()
        .justify_between()
        .gap_2()
        .child(filters.flex_1().min_w_0().flex().flex_wrap().items_center().gap_2())
        .child(actions.flex().flex_wrap().items_center().gap_2())
}

pub(crate) fn search_field(input: &Entity<InputState>, cx: &App) -> Div {
    div().flex_1().min_w(px(220.)).max_w(px(360.)).child(
        Input::new(input).prefix(
            Icon::new(IconName::Search)
                .small()
                .text_color(cx.palette().secondary_text),
        ),
    )
}

/// A labeled control of a query. The controls of a query share the width and wrap.
pub(crate) fn field(label: &'static str, control: impl IntoElement, cx: &App) -> Div {
    div()
        .flex_1()
        .min_w(px(200.))
        .max_w(px(320.))
        .flex()
        .flex_col()
        .gap_1()
        .child(div().text_xs().text_color(cx.palette().secondary_text).child(tr(label)))
        .child(control)
}

/// The query of a page: its modes, the scope that it reads and its fields with a line below them.
pub(crate) fn query_card(modes: impl IntoElement, scope: &'static str, fields: Div, footer: Div, cx: &App) -> Div {
    let palette = cx.palette();
    let header = div()
        .w_full()
        .px_4()
        .pt_1()
        .flex()
        .flex_wrap()
        .items_center()
        .justify_between()
        .gap_2()
        .border_b_1()
        .border_color(palette.rule)
        .child(modes)
        .child(div().text_sm().text_color(palette.auxiliary_text).child(tr(scope)));
    let content = div()
        .w_full()
        .p_4()
        .flex()
        .flex_col()
        .gap_2()
        .child(fields.w_full().flex().flex_wrap().items_end().gap_3())
        .child(footer.w_full().flex().flex_wrap().items_center().gap_2());
    surface(
        None,
        div().w_full().flex().flex_col().child(header).child(content),
        None,
        cx,
    )
}

/// The error of a query, or what the query needs or limits.
pub(crate) fn query_hint(name: &'static str, error: Option<&UiError>, hint: &'static str, cx: &App) -> Div {
    let palette = cx.palette();
    let line = div().flex_1().min_w(px(260.));
    match error {
        Some(error) => line
            .debug_selector(move || format!("{name}-query-error"))
            .text_sm()
            .text_color(palette.danger.base)
            .child(error.localized_summary()),
        None => line.text_xs().text_color(palette.auxiliary_text).child(tr(hint)),
    }
}

/// One entry of a short list that selects what the rest of a detail shows. It can be reached with
/// Tab and pressed with Enter or Space.
pub(crate) fn option_row(id: impl Into<ElementId>, selected: bool, cx: &App) -> Stateful<Div> {
    let palette = cx.palette();
    div()
        .id(id)
        .tab_index(0)
        .w_full()
        .min_w_0()
        .flex_shrink_0()
        .px_3()
        .py(px(7.))
        .flex()
        .items_center()
        .gap_2()
        .rounded(metrics::CONTROL_RADIUS)
        .border_1()
        .border_color(if selected { palette.accent } else { palette.rule })
        .text_sm()
        .when(selected, |row| row.bg(palette.selected_row))
        .when(!selected, |row| row.hover(|row| row.bg(palette.hover)))
        .focus(|row| row.border_color(palette.focus_ring))
        .on_mouse_down(MouseButton::Left, |_, window, _| window.prevent_default())
        .cursor_pointer()
}

/// Height of a row and of the header in a resource table.
const TABLE_ROW: Pixels = px(40.);

/// Fills the area of a list and reports how many rows of `row` height fit below its `head`.
/// `resize` runs after the frame, and only when that number differs from `current`.
pub(crate) fn fitting_rows(
    head: Pixels,
    row: Pixels,
    current: usize,
    resize: impl FnOnce(usize, &mut App) + 'static,
) -> impl IntoElement {
    canvas(
        move |bounds, _, cx| {
            let rows = rows_in(bounds.size.height - head, row);
            if rows != current {
                cx.defer(move |cx| resize(rows, cx));
            }
        },
        |_, _, _, _| {},
    )
    .absolute()
    .size_full()
}

/// The same for the rows of a resource table.
pub(crate) fn fitting_table_rows(current: usize, resize: impl FnOnce(usize, &mut App) + 'static) -> impl IntoElement {
    fitting_rows(TABLE_ROW, TABLE_ROW, current, resize)
}

/// A low window keeps the smallest page and scrolls it.
fn rows_in(height: Pixels, row: Pixels) -> usize {
    ((height / row).floor().max(0.) as usize).max(MIN_ROWS)
}

/// The page that shows the first row of `page` after the number of rows changed. Pages start at 1.
pub(crate) fn page_after_resize(page: usize, before: usize, after: usize) -> usize {
    page.saturating_sub(1) * before / after.max(1) + 1
}

/// The bordered surface that fills the remaining page height with scrolling rows.
pub(crate) fn panel(toolbar: Option<Div>, body: impl IntoElement, pager: Option<Div>, cx: &App) -> Div {
    let body = div().flex_1().min_h_0().min_w_0().child(body);
    surface(toolbar, body, pager, cx).flex_1().min_h_0()
}

/// A titled part of a settings page with one line that says what it is for.
pub(crate) fn card(title: &'static str, about: &'static str, trailing: Option<AnyElement>, body: Div, cx: &App) -> Div {
    let header = div()
        .w_full()
        .flex()
        .flex_col()
        .gap_1()
        .px_1()
        .child(figures::section(tr(title), trailing, cx))
        .child(
            div()
                .w_full()
                .whitespace_normal()
                .text_sm()
                .text_color(cx.palette().secondary_text)
                .child(tr(about)),
        );
    surface(Some(div().child(header)), body.w_full().min_w_0(), None, cx)
}

/// The same surface at the height of its rows, for a list on a page that scrolls as a whole.
pub(crate) fn surface(toolbar: Option<Div>, body: Div, pager: Option<Div>, cx: &App) -> Div {
    div()
        .flex_shrink_0()
        .min_w_0()
        .w_full()
        .flex()
        .flex_col()
        .overflow_hidden()
        .rounded_lg()
        .border_1()
        .border_color(cx.palette().rule)
        .bg(cx.palette().panel)
        .children(toolbar.map(|toolbar| toolbar.p_3().border_b_1().border_color(cx.palette().rule)))
        .child(body)
        .children(pager)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_page_has_the_rows_that_fit_and_keeps_its_first_row() {
        assert_eq!(rows_in(px(-40.), TABLE_ROW), MIN_ROWS);
        assert_eq!(rows_in(px(439.), TABLE_ROW), MIN_ROWS);
        assert_eq!(rows_in(px(440.), TABLE_ROW), 11);
        assert_eq!(rows_in(px(999.), TABLE_ROW), 24);

        assert_eq!(page_after_resize(1, 10, 24), 1);
        assert_eq!(page_after_resize(3, 10, 24), 1);
        assert_eq!(page_after_resize(4, 10, 24), 2);
        assert_eq!(page_after_resize(2, 24, 10), 3);
    }

    #[test]
    fn each_kind_of_paging_states_only_what_its_source_knows() {
        let counted = |page| Paging::Counted {
            page,
            pages: 2,
            matches: 11,
        };
        assert_eq!(counted(1).label(), "Page 1 of 2 · 11 in total");
        assert_eq!((counted(1).previous(), counted(1).next()), (false, true));
        assert_eq!((counted(2).previous(), counted(2).next()), (true, false));

        let cursor = Paging::Cursor {
            page: 3,
            size: 25,
            previous: true,
            next: false,
        };
        assert_eq!(cursor.label(), "Page 3 · up to 25 records");
        assert_eq!((cursor.previous(), cursor.next()), (true, false));

        let scan = |page, rows, next| Paging::Scan { page, rows, next };
        assert_eq!(scan(2, 20, true).label(), "Page 2 · more pages may follow");
        assert_eq!(scan(3, 0, false).label(), "Page 3 · this page is empty");
        assert_eq!((scan(3, 0, false).previous(), scan(3, 0, false).next()), (true, false));
        assert_eq!(scan(1, 0, false).label(), "Page 1");
        assert_eq!((scan(1, 5, false).previous(), scan(1, 5, false).next()), (false, false));
    }
}

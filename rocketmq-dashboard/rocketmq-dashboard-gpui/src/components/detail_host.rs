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

//! Opens and closes the one detail surface a list page owns.
//!
//! Wide windows show the detail next to its list. Narrow windows show it in the Root Sheet. A
//! resize moves the same detail between both places, so it keeps its entity, requests and drafts.
//!
//! `gpui-component` runs a Sheet's `on_close` only when the operator dismisses it. A close from
//! code never does, so this host releases the page's detail itself on both paths.

use std::rc::Rc;

use gpui::{
    AnyElement, App, Context, Div, FocusHandle, InteractiveElement as _, IntoElement, KeyBinding, ParentElement as _,
    Pixels, SharedString, Styled as _, Window, div, prelude::FluentBuilder as _, px,
};
use gpui_component::{
    IconName, Sizable as _, StyledExt as _, TITLE_BAR_HEIGHT, WindowExt as _, button::ButtonVariants as _,
    scroll::ScrollableElement as _,
};

use super::{app_shell::ShellLayout, table_columns::CompactList};
use crate::{
    components::focus_button::focus_button,
    i18n::tr,
    theme::{ActivePalette as _, NumericText as _},
};

gpui::actions!(detail, [CloseDetail]);

const CONTEXT: &str = "Inspector";

/// Narrowest detail next to its list.
const MIN_DETAIL: Pixels = px(482.);
/// Width of the list in relation to the detail.
const LIST_SHARE: f32 = 1.15;
const SPLIT_GAP: Pixels = px(16.);
/// Window width from which the compact Consumer list has room for the client count.
const WIDE_LIST: Pixels = px(1510.);
/// Height of the Sheet's title row: a small button and its padding.
const SHEET_TITLE_ROW: Pixels = px(42.);

pub(crate) fn init(cx: &mut App) {
    cx.bind_keys([KeyBinding::new("escape", CloseDetail, Some(CONTEXT))]);
}

/// Returns whether this window shows details next to their list.
fn is_split(window: &Window) -> bool {
    window.viewport_size().width >= px(1240.)
}

/// Why a detail is being released.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum DetailClose {
    /// The operator left the detail, so the route must return to the list.
    Dismissed,
    /// The shell or the page already selected what comes next.
    Superseded,
}

type Content = Rc<dyn Fn(&mut Window, &mut App) -> AnyElement>;

/// What a detail shows, independent of where it is shown.
#[derive(Clone)]
pub(crate) struct DetailView {
    title: Rc<dyn Fn() -> SharedString>,
    sheet_width: Pixels,
    fills: bool,
    content: Content,
}

impl DetailView {
    /// `title` runs on every frame, so that a language change reaches it.
    pub(crate) fn new<E: IntoElement>(
        title: impl Fn() -> SharedString + 'static,
        sheet_width: Pixels,
        content: impl Fn(&mut Window, &mut App) -> E + 'static,
    ) -> Self {
        Self {
            title: Rc::new(title),
            sheet_width,
            fills: false,
            content: Rc::new(move |window, cx| content(window, cx).into_any_element()),
        }
    }

    /// The content has its own padding and scroll area.
    pub(crate) fn filling(mut self) -> Self {
        self.fills = true;
        self
    }
}

struct OpenDetail {
    view: DetailView,
    /// Shown next to the list instead of in the Root Sheet.
    inline: bool,
    /// The content's own focus. It stays valid while the detail moves.
    focus: FocusHandle,
    /// Gets the focus back when the detail closes.
    return_focus: Option<FocusHandle>,
}

impl OpenDetail {
    fn focused_inside(&self, window: &Window, cx: &App) -> bool {
        self.focus.contains_focused(window, cx)
    }

    fn return_focus(&self, window: &mut Window) {
        if let Some(handle) = &self.return_focus {
            handle.focus(window);
        }
    }

    fn body(&self, window: &mut Window, cx: &mut App) -> Div {
        div()
            .track_focus(&self.focus)
            .min_w_0()
            .min_h_0()
            .child((self.view.content)(window, cx))
    }
}

/// The open detail of one page. It is empty while the navigation drawer or another page uses the
/// Root Sheet.
#[derive(Default)]
pub(crate) struct DetailHost(Option<OpenDetail>);

impl DetailHost {
    /// Closes the owned surface without releasing the page's detail.
    ///
    /// Use this only when the page has already dropped or cleared the detail itself.
    pub(crate) fn clear(&mut self, window: &mut Window, cx: &mut App) -> bool {
        let Some(open) = self.0.take() else {
            return false;
        };
        if !open.inline {
            window.close_sheet(cx);
        } else if open.focused_inside(window, cx) {
            // The list stays usable next to a detail. Do not take the focus from it.
            open.return_focus(window);
        }
        true
    }

    pub(crate) fn is_inline(&self) -> bool {
        self.0.as_ref().is_some_and(|open| open.inline)
    }

    /// Returns the space of the list while the detail is next to it.
    pub(crate) fn compact_list(&self, window: &Window, cx: &App) -> Option<CompactList> {
        self.is_inline().then(|| {
            let split = ShellLayout::for_window(window).content_width(window, cx) - SPLIT_GAP;
            CompactList {
                width: split - (split / (LIST_SHARE + 1.)).max(MIN_DETAIL),
                wide: window.viewport_size().width >= WIDE_LIST,
            }
        })
    }

    /// Returns whether a resize left the detail in the wrong place.
    pub(crate) fn is_misplaced(&self, window: &Window) -> bool {
        self.0.as_ref().is_some_and(|open| open.inline != is_split(window))
    }
}

/// A list page with one detail surface.
pub(crate) trait DetailPage: Sized + 'static {
    /// Returns the page's host state.
    fn detail_host(&mut self) -> &mut DetailHost;

    /// Drops the detail with its subscriptions and sensitive data, and restores list focus.
    ///
    /// The host calls this once for each opened detail. It never calls it for a move.
    fn release_detail(&mut self, close: DetailClose, window: &mut Window, cx: &mut Context<Self>);
}

/// Shows the page's detail next to the list or in the Root Sheet.
///
/// The caller must close its previous detail first. The element that has the focus now gets it
/// back later.
pub(crate) fn open<P: DetailPage>(page: &mut P, view: DetailView, window: &mut Window, cx: &mut Context<P>) {
    let open = OpenDetail {
        view,
        inline: is_split(window),
        focus: cx.focus_handle(),
        return_focus: window.focused(cx),
    };
    if !open.inline {
        show_sheet(&open, window, cx);
    }
    open.focus.focus(window);
    page.detail_host().0 = Some(open);
    cx.notify();
}

fn show_sheet<P: DetailPage>(open: &OpenDetail, window: &mut Window, cx: &mut Context<P>) {
    let owner = cx.entity().downgrade();
    let open = OpenDetail {
        view: open.view.clone(),
        inline: false,
        focus: open.focus.clone(),
        return_focus: None,
    };
    window.open_sheet(cx, move |sheet, window, cx| {
        let owner = owner.clone();
        let viewport = window.viewport_size();
        let width = open.view.sheet_width.min(viewport.width);
        let body = open.body(window, cx);
        let sheet = if open.view.fills {
            // The Sheet's scroll area gives its content no size to fill, so the window supplies it.
            let padding = gpui_component::window_paddings(window);
            let height = viewport.height - padding.top - padding.bottom - TITLE_BAR_HEIGHT - SHEET_TITLE_ROW;
            sheet.p_0().child(body.w(width - px(1.)).h(height))
        } else {
            sheet.child(body.size_full())
        };
        sheet
            .title(div().flex_1().min_w_0().one_line().child((open.view.title)()))
            .size(width)
            .on_close(move |_, window, cx| {
                // The Sheet closes itself and restores focus after this callback.
                let _ = owner.update(cx, |page, cx| dismissed(page, window, cx));
            })
    });
}

fn dismissed<P: DetailPage>(page: &mut P, window: &mut Window, cx: &mut Context<P>) {
    let Some(open) = page.detail_host().0.take() else {
        return;
    };
    open.return_focus(window);
    page.release_detail(DetailClose::Dismissed, window, cx);
    // After a dialog over the Sheet, the Root would restore the focus to the removed content.
    if let Some(focus) = window.focused(cx) {
        window.defer(cx, move |window, _| focus.focus(window));
    }
}

/// Closes the page's detail from code. It never closes a Sheet the page does not own.
pub(crate) fn close<P: DetailPage>(page: &mut P, close: DetailClose, window: &mut Window, cx: &mut Context<P>) {
    if page.detail_host().clear(window, cx) {
        page.release_detail(close, window, cx);
    }
}

/// Moves an open detail to the place that fits the window. The page is not told, because its
/// detail stays open.
pub(crate) fn relocate<P: DetailPage>(page: &mut P, window: &mut Window, cx: &mut Context<P>) {
    // A dialog restores the focus that was active when it opened. Move the detail after it closes.
    if !page.detail_host().is_misplaced(window) || window.has_active_dialog(cx) {
        return;
    }
    let Some(mut open) = page.detail_host().0.take() else {
        return;
    };
    let focused = window.focused(cx).filter(|_| open.focused_inside(window, cx));
    if open.inline {
        // The Root remembers the current focus as the one to restore after the Sheet.
        open.return_focus(window);
        show_sheet(&open, window, cx);
    } else {
        window.close_sheet(cx);
    }
    open.inline = !open.inline;
    focused.unwrap_or_else(|| open.focus.clone()).focus(window);
    page.detail_host().0 = Some(open);
    cx.notify();
}

/// Lays out a list with the detail that is shown next to it, if there is one.
pub(crate) fn split<P: DetailPage>(host: &DetailHost, list: Div, window: &mut Window, cx: &mut Context<P>) -> Div {
    let Some(open) = host.0.as_ref().filter(|open| open.inline) else {
        return list;
    };
    let palette = cx.palette();
    let body = open.body(window, cx).w_full();
    let detail = div()
        .debug_selector(|| "detail-inline".to_owned())
        .key_context(CONTEXT)
        .tab_group()
        .on_action(cx.listener(|page, _: &CloseDetail, window, cx| close(page, DetailClose::Dismissed, window, cx)))
        .flex_1()
        .min_w(MIN_DETAIL)
        .h_full()
        .flex()
        .flex_col()
        .overflow_hidden()
        .rounded_lg()
        .border_1()
        .border_color(palette.rule)
        .bg(palette.panel)
        .child(
            div()
                .flex_shrink_0()
                .px_4()
                .py_2()
                .flex()
                .items_center()
                .gap_2()
                .border_b_1()
                .border_color(palette.rule)
                .child(
                    div()
                        .flex_1()
                        .min_w_0()
                        .one_line()
                        .font_semibold()
                        .text_color(palette.heading)
                        .child((open.view.title)()),
                )
                .child(
                    focus_button("close-detail")
                        .debug_selector(|| "close-detail".to_owned())
                        .icon(IconName::Close)
                        .ghost()
                        .small()
                        .tooltip(tr("Close"))
                        .on_click(cx.listener(|page, _, window, cx| close(page, DetailClose::Dismissed, window, cx))),
                ),
        )
        .map(|panel| {
            if open.view.fills {
                panel.child(body.flex_1())
            } else {
                panel.child(
                    div()
                        .flex_1()
                        .min_h_0()
                        .overflow_y_scrollbar()
                        .child(body.px_4().py_3()),
                )
            }
        });
    let mut list = div().flex_1().min_w_0().h_full().flex().flex_col().child(list);
    list.style().flex_grow = Some(LIST_SHARE);
    div()
        .flex_1()
        .min_h_0()
        .w_full()
        .flex()
        .gap(SPLIT_GAP)
        .child(list)
        .child(detail)
}

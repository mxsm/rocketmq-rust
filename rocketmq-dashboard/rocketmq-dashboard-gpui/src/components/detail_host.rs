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
//! `gpui-component` runs a Sheet's `on_close` only when the operator dismisses it. A close from
//! code never does, so this host releases the page's detail itself on both paths.

use gpui::{App, Context, Window};
use gpui_component::{WindowExt as _, sheet::Sheet};

/// Why a detail is being released.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum DetailClose {
    /// The operator left the detail, so the route must return to the list.
    Dismissed,
    /// The shell or the page already selected what comes next.
    Superseded,
}

/// Records whether the page, rather than the navigation drawer or another page, owns the Sheet.
#[derive(Debug, Default)]
pub(crate) struct DetailHost {
    open: bool,
}

impl DetailHost {
    /// Closes the owned Sheet without releasing the page's detail.
    ///
    /// Use this only when the page has already dropped or cleared the detail itself.
    pub(crate) fn close_sheet(&mut self, window: &mut Window, cx: &mut App) -> bool {
        let open = std::mem::take(&mut self.open);
        if open {
            window.close_sheet(cx);
        }
        open
    }
}

/// A list page with one detail surface.
pub(crate) trait DetailPage: Sized + 'static {
    /// Returns the page's host state.
    fn detail_host(&mut self) -> &mut DetailHost;

    /// Drops the detail with its subscriptions and sensitive data, and restores list focus.
    ///
    /// The host calls this once for each opened detail.
    fn release_detail(&mut self, close: DetailClose, window: &mut Window, cx: &mut Context<Self>);
}

/// Shows the page's detail in the Root Sheet.
///
/// The caller must close its previous detail first. `build` must not set `on_close`.
pub(crate) fn open<P: DetailPage>(
    page: &mut P,
    build: impl Fn(Sheet, &mut Window, &mut App) -> Sheet + 'static,
    window: &mut Window,
    cx: &mut Context<P>,
) {
    page.detail_host().open = true;
    let owner = cx.entity().downgrade();
    window.open_sheet(cx, move |sheet, window, cx| {
        let owner = owner.clone();
        build(sheet, window, cx).on_close(move |_, window, cx| {
            // The Sheet closes itself and restores focus after this callback.
            let _ = owner.update(cx, |page, cx| {
                if std::mem::take(&mut page.detail_host().open) {
                    page.release_detail(DetailClose::Dismissed, window, cx);
                }
            });
        })
    });
}

/// Closes the page's detail from code. It never closes a Sheet the page does not own.
pub(crate) fn close<P: DetailPage>(page: &mut P, close: DetailClose, window: &mut Window, cx: &mut Context<P>) {
    if page.detail_host().close_sheet(window, cx) {
        page.release_detail(close, window, cx);
    }
}

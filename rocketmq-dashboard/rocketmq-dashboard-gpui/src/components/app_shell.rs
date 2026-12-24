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

//! Layout rules of the desktop shell for each window size.

use gpui::{App, Global, Pixels, Size, Window, px};

/// Width at which the dashboard keeps its permanent navigation sidebar.
pub const SIDEBAR_BREAKPOINT: Pixels = px(1024.);

/// Width of the sidebar while it shows icons only.
pub(crate) const FOLDED_SIDEBAR: Pixels = px(66.);

/// Whether the operator folded the fixed sidebar.
#[derive(Clone, Copy, Default)]
pub(crate) struct SidebarFolded(pub bool);

impl Global for SidebarFolded {}

/// Widest page content. Wider windows center it.
pub(crate) const MAX_CONTENT: Pixels = px(1870.);

/// Returns whether a window should display the fixed sidebar rather than the Sheet drawer.
pub fn uses_fixed_sidebar(width: Pixels) -> bool {
    width >= SIDEBAR_BREAKPOINT
}

/// Shell measurements of one window size, in logical pixels.
#[derive(Clone, Copy, Debug, PartialEq)]
pub(crate) struct ShellLayout {
    /// Width of the fixed sidebar. Narrow windows use a drawer instead.
    pub(crate) sidebar: Option<Pixels>,
    pub(crate) topbar: Pixels,
    /// Space at both sides of the page content.
    pub(crate) gutter: Pixels,
    pub(crate) brand: Pixels,
    pub(crate) nav_row: Pixels,
    pub(crate) nav_text: Pixels,
    pub(crate) nav_group_gap: Pixels,
}

impl ShellLayout {
    pub(crate) fn for_window(window: &Window) -> Self {
        Self::new(window.viewport_size())
    }

    /// Returns the width that the page content has between its gutters.
    pub(crate) fn content_width(&self, window: &Window, cx: &App) -> Pixels {
        let folded = cx.try_global::<SidebarFolded>().is_some_and(|folded| folded.0);
        let sidebar = self
            .sidebar
            .map_or(px(0.), |width| if folded { FOLDED_SIDEBAR } else { width });
        (window.viewport_size().width - sidebar).min(self.max_page()) - self.gutter * 2.
    }

    /// Widest page with the space at both sides.
    pub(crate) fn max_page(&self) -> Pixels {
        MAX_CONTENT + self.gutter * 2.
    }

    pub(crate) fn new(Size { width, height }: Size<Pixels>) -> Self {
        let roomy = width >= px(1540.) && height >= px(970.);
        let sidebar = uses_fixed_sidebar(width).then(|| {
            if roomy {
                px(226.)
            } else if width >= px(1361.) {
                px(212.)
            } else if width >= px(1240.) {
                px(195.)
            } else {
                px(186.)
            }
        });
        let gutter = if roomy {
            px(32.)
        } else if width >= px(1361.) {
            px(28.)
        } else if width >= px(1240.) {
            px(22.)
        } else if sidebar.is_some() {
            px(20.)
        } else if width > px(640.) {
            px(18.)
        } else {
            px(14.)
        };
        // Short windows use tighter navigation, so that the last entry needs less scrolling.
        let (brand, nav_row, nav_group_gap) = if height <= px(789.) {
            (px(59.), px(31.), px(8.))
        } else if height <= px(845.) {
            (px(64.), px(34.), px(9.))
        } else if height <= px(940.) {
            (px(72.), px(36.), px(13.))
        } else {
            (px(78.), if roomy { px(40.) } else { px(36.) }, px(20.))
        };
        Self {
            sidebar,
            topbar: if height <= px(789.) || width <= px(640.) {
                px(52.)
            } else if sidebar.is_none() {
                px(54.)
            } else {
                px(60.)
            },
            gutter,
            brand,
            nav_row,
            nav_text: if height <= px(789.) || (sidebar.is_some() && width < px(1361.)) {
                px(13.)
            } else {
                px(14.)
            },
            nav_group_gap,
        }
    }
}

/// Space at both sides of the page content in this window.
pub(crate) fn page_gutter(window: &Window) -> Pixels {
    ShellLayout::for_window(window).gutter
}

#[cfg(test)]
mod tests {
    use gpui::size;

    use super::*;

    fn layout(width: f32, height: f32) -> ShellLayout {
        ShellLayout::new(size(px(width), px(height)))
    }

    #[test]
    fn breakpoint_keeps_sidebar_at_1024_and_uses_drawer_at_960_or_below() {
        assert!(uses_fixed_sidebar(px(1024.)));
        assert!(!uses_fixed_sidebar(px(1023.)));
        assert!(!uses_fixed_sidebar(px(960.)));
    }

    #[test]
    fn each_documented_width_has_its_own_sidebar_and_gutter() {
        for (width, sidebar, gutter) in [
            (640., None, 14.),
            (641., None, 18.),
            (1023., None, 18.),
            (1024., Some(186.), 20.),
            (1239., Some(186.), 20.),
            (1240., Some(195.), 22.),
            (1360., Some(195.), 22.),
            (1361., Some(212.), 28.),
            (1539., Some(212.), 28.),
            (1540., Some(226.), 32.),
        ] {
            let layout = layout(width, 1000.);
            assert_eq!(layout.sidebar, sidebar.map(px), "{width}");
            assert_eq!(layout.gutter, px(gutter), "{width}");
        }
        // The widest tier also needs height.
        assert_eq!(layout(1920., 969.), layout(1539., 969.));
    }

    #[test]
    fn short_windows_use_a_lower_topbar_and_tighter_navigation() {
        assert_eq!(layout(1440., 900.).topbar, px(60.));
        assert_eq!(layout(960., 900.).topbar, px(54.));
        assert_eq!(layout(1440., 720.).topbar, px(52.));
        assert_eq!(layout(640., 900.).topbar, px(52.));
        assert!(layout(1440., 720.).nav_row < layout(1440., 900.).nav_row);
    }
}

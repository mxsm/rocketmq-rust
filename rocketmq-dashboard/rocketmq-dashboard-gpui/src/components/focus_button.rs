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

//! The buttons and tabs that every page uses.

use gpui::{
    App, BoxShadow, Div, ElementId, InteractiveElement, MouseButton, Rgba, Styled as _, Window, div, point,
    prelude::FluentBuilder as _, px, rgb,
};
use gpui_component::{
    button::{Button, ButtonVariants as _},
    checkbox::Checkbox,
    radio::Radio,
    tab::Tab,
};

use crate::theme::metrics;

/// Visible on the surfaces of both themes. A focus style is chosen before the theme is known.
fn focus_color() -> Rgba {
    rgb(0x8079FF)
}

/// A button with a clear border while the keyboard focus is on it. The component library draws its own
/// ring at a fifth of the color, which is hard to see. A mouse press does not move the focus.
pub(crate) fn focus_button(id: impl Into<ElementId>) -> Button {
    Button::new(id).focus(|style| style.border_color(focus_color()))
}

pub(crate) trait MainAction: Sized {
    /// The filled button of the main action. Its border is hard to tell from the fill, so the focus
    /// adds a ring outside. A button without a fill would show the ring through.
    fn main_action(self) -> Self;
}

impl MainAction for Button {
    fn main_action(self) -> Self {
        self.primary()
            .focus(|style| style.border_color(focus_color()).shadow(outer_ring()))
    }
}

fn outer_ring() -> Vec<BoxShadow> {
    vec![BoxShadow {
        color: focus_color().into(),
        offset: point(px(0.), px(0.)),
        // The renderers divide by the blur.
        blur_radius: px(0.5),
        spread_radius: px(2.),
    }]
}

pub(crate) trait FocusBorder: InteractiveElement {
    /// A border around a control without its own one, only for the keyboard focus. It takes its room
    /// from the margin, so nothing moves.
    fn focus_border(self) -> Self {
        self.focus(|style| style.m(px(-1.)).border_1().border_color(focus_color()).rounded(px(4.)))
    }
}

impl FocusBorder for Checkbox {}
impl FocusBorder for Radio {}

/// A tab that Tab reaches and that Enter or Space selects. The component library has no keyboard
/// access to its tabs.
pub(crate) fn focus_tab() -> Tab {
    Tab::new()
        .tab_index(0)
        // A click selects the tab. Only the keyboard shows the focus.
        .on_mouse_down(MouseButton::Left, |_, window, _| window.prevent_default())
        // The bar measures its tabs, and their height is fixed. Lines above and below change nothing.
        .focus(|style| style.border_t_2().border_b_2().border_color(focus_color()))
}

/// The place of a filled button that the component library builds itself, such as the answers of a
/// dialog. It shows the ring while the focus is inside.
pub(crate) fn focus_frame(id: impl Into<ElementId>, window: &mut Window, cx: &mut App) -> Div {
    let focus = window
        .use_keyed_state(id, cx, |_, cx| cx.focus_handle())
        .read(cx)
        .clone();
    div()
        .track_focus(&focus)
        .rounded(metrics::CONTROL_RADIUS)
        .when(focus.contains_focused(window, cx), |frame| frame.shadow(outer_ring()))
}

#[cfg(test)]
mod tests {
    use std::cell::Cell;

    use gpui::{AppContext as _, Context, IntoElement, KeyUpEvent, Keystroke, ParentElement as _, Render};
    use gpui_component::{Root, tab::TabBar};

    use super::*;

    struct Tabs(Cell<usize>);

    impl Render for Tabs {
        fn render(&mut self, _: &mut Window, cx: &mut Context<Self>) -> impl IntoElement {
            div().size_full().child(
                TabBar::new("tabs")
                    .children(["First", "Second"].map(|label| focus_tab().label(label)))
                    .on_click(cx.listener(|tabs, index: &usize, _, _| tabs.0.set(*index))),
            )
        }
    }

    #[gpui::test]
    fn the_keyboard_reaches_and_selects_a_tab(cx: &mut gpui::TestAppContext) {
        cx.update(gpui_component::init);
        cx.update(crate::components::key_press::init);
        let tabs = cx.new(|_| Tabs(Cell::new(0)));
        let content = tabs.clone();
        let (_, cx) = cx.add_window_view(move |window, cx| Root::new(content, window, cx));
        cx.run_until_parked();
        cx.simulate_keystrokes("tab tab enter");
        cx.simulate_event(KeyUpEvent {
            keystroke: Keystroke::parse("enter").unwrap(),
        });
        assert_eq!(cx.read(|app| tabs.read(app).0.get()), 1);
    }
}

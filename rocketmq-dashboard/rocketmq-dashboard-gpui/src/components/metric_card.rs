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

//! Overview metric with a key figure and a decorative illustration.

use gpui::{
    App, Div, InteractiveElement as _, IntoElement as _, ObjectFit, ParentElement as _, Pixels, Styled as _,
    StyledImage as _, div, img, px,
};
use gpui_component::{ActiveTheme as _, Icon, StyledExt as _};

use crate::{
    assets::MetricArt,
    theme::{ActivePalette as _, NumericText as _, metrics},
};

const ART_WIDTH: Pixels = px(112.);
/// A smaller illustration is only a spot, so it is left out.
const MIN_ART_WIDTH: Pixels = px(48.);
const ART_HEIGHT: Pixels = px(96.);
const FALLBACK_ICON: Pixels = px(32.);

const PADDING_LEFT: Pixels = px(22.);
const PADDING_RIGHT: Pixels = px(11.);

/// Renders one metric. The text keeps its width first and the illustration takes what is left.
///
/// The card is at least `min_width` wide, and wider when the value needs it. A wrapping row then
/// moves the card to the next line instead of cutting off digits.
pub(crate) fn render(
    art: MetricArt,
    label: impl Into<String>,
    value: impl Into<String>,
    min_width: Pixels,
    cx: &App,
) -> Div {
    let palette = cx.palette();
    let value = value.into();
    let (value_size, value_width) = value_extent(&value);
    div()
        .flex_1()
        .min_w(min_width.max(value_width + PADDING_LEFT + PADDING_RIGHT + px(2.)))
        .h(px(106.))
        .pl(PADDING_LEFT)
        .pr(PADDING_RIGHT)
        .flex()
        .items_center()
        .gap_2()
        .overflow_hidden()
        .rounded(metrics::PANEL_RADIUS)
        .border_1()
        .border_color(palette.line)
        .bg(palette.panel)
        .child(
            div()
                .debug_selector(move || format!("metric-text-{art:?}"))
                .flex_shrink_0()
                .max_w_full()
                .flex()
                .flex_col()
                .gap(px(6.))
                .child(
                    div()
                        .truncate()
                        .text_sm()
                        .font_medium()
                        .text_color(palette.secondary_text)
                        .child(label.into()),
                )
                .child(
                    div()
                        .whitespace_nowrap()
                        .numeric()
                        .text_size(value_size)
                        .line_height(px(40.))
                        .font_semibold()
                        .text_color(palette.heading)
                        .child(value),
                ),
        )
        .child(
            div()
                .debug_selector(move || format!("metric-art-{art:?}"))
                .flex_1()
                .min_w_0()
                .h(ART_HEIGHT)
                .flex()
                .flex_wrap()
                .justify_end()
                .overflow_hidden()
                // It fills the first line, so a narrow illustration wraps below it and out of sight.
                .child(div().h(ART_HEIGHT).w(px(0.)))
                .child(
                    div()
                        .flex_grow()
                        .debug_selector(move || format!("metric-picture-{art:?}"))
                        .flex_basis(MIN_ART_WIDTH)
                        .min_w_0()
                        .max_w(ART_WIDTH)
                        .child(
                            img(art.path(cx.theme().mode))
                                .w_full()
                                .h(ART_HEIGHT)
                                .object_fit(ObjectFit::Contain)
                                .with_fallback(move || {
                                    div()
                                        .debug_selector(move || format!("metric-icon-{art:?}"))
                                        .size_full()
                                        .flex()
                                        .items_center()
                                        .justify_center()
                                        .child(Icon::from(art.icon()).size(FALLBACK_ICON))
                                        .into_any_element()
                                }),
                        ),
                ),
        )
}

/// Returns the font size of a value and the width that its characters can need.
fn value_extent(value: &str) -> (Pixels, Pixels) {
    let characters = value.chars().count();
    let size = match characters {
        0..=9 => metrics::KEY_FIGURE,
        10..=13 => px(26.),
        _ => px(20.),
    };
    // Digits are close to 0.6 em wide in the interface fonts. A translated word is full width.
    let advance = if value.is_ascii() { 0.65 } else { 1. };
    (size, size * (advance * characters as f32))
}

#[cfg(test)]
mod tests {
    use gpui::{Context, Entity, IntoElement, Render, Styled as _, VisualTestContext, Window, point, px, size};

    use super::{ART_WIDTH, PADDING_LEFT, PADDING_RIGHT};
    use crate::assets::MetricArt;

    /// The illustration loads through a view, so the card needs one around it.
    struct Card {
        label: &'static str,
        value: &'static str,
    }

    impl Render for Card {
        fn render(&mut self, _: &mut Window, cx: &mut Context<Self>) -> impl IntoElement {
            super::render(MetricArt::Backlog, self.label, self.value, px(190.), cx).w_full()
        }
    }

    fn open(cx: &mut gpui::TestAppContext) -> (Entity<Card>, &mut VisualTestContext) {
        cx.update(gpui_component::init);
        cx.add_window_view(|_, _| Card {
            label: "Backlog",
            value: "-12345678",
        })
    }

    /// Returns the widths of the text and of the space that is left for the illustration.
    fn widths(card: &Entity<Card>, width: f32, cx: &mut VisualTestContext) -> [gpui::Pixels; 2] {
        let area = size(px(width), px(120.));
        cx.simulate_resize(area);
        cx.draw(point(px(0.), px(0.)), area, |_, _| card.clone());
        ["metric-text-Backlog", "metric-art-Backlog"].map(|selector| cx.debug_bounds(selector).unwrap().size.width)
    }

    #[gpui::test]
    fn the_illustration_gives_way_before_the_key_figure(cx: &mut gpui::TestAppContext) {
        let (card, cx) = open(cx);
        let [text, art] = widths(&card, 400., cx);
        assert!(art >= ART_WIDTH);
        let area = cx.debug_bounds("metric-art-Backlog").unwrap();
        let picture = cx.debug_bounds("metric-picture-Backlog").unwrap();
        assert_eq!((picture.top(), picture.right()), (area.top(), area.right()));
        // With less space than a readable illustration needs, it is below the clipped area.
        let [_, small] = widths(&card, f32::from(text + PADDING_LEFT + PADDING_RIGHT) + 40., cx);
        assert!(small < super::MIN_ART_WIDTH);
        let area = cx.debug_bounds("metric-art-Backlog").unwrap();
        assert!(cx.debug_bounds("metric-picture-Backlog").unwrap().top() >= area.bottom());
        let [narrow_text, narrow_art] = widths(&card, 200., cx);
        assert_eq!(narrow_text, text, "the figure keeps its width");
        assert!(narrow_art < ART_WIDTH);

        cx.update(|_, app| {
            card.update(app, |card, cx| {
                card.label = "Consumer groups with a very long translated label";
                card.value = "Unknown";
                cx.notify();
            });
        });
        let [text, _] = widths(&card, 280., cx);
        assert!(
            text <= px(280.) - PADDING_LEFT - PADDING_RIGHT,
            "a long label is shortened"
        );
    }

    #[gpui::test]
    fn a_missing_illustration_shows_the_related_icon(cx: &mut gpui::TestAppContext) {
        // The test application has no asset source, so every illustration fails to load.
        let (card, cx) = open(cx);
        for _ in 0..2 {
            widths(&card, 320., cx);
            cx.run_until_parked();
        }
        assert!(cx.debug_bounds("metric-icon-Backlog").is_some());
    }
}

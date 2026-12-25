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

//! Light and dark semantic colors and shared geometry, mapped onto the GPUI Component theme.
//!
//! Views read component colors through [`gpui_component::ActiveTheme`] and Dashboard-only roles
//! through [`ActivePalette`]. No view embeds a color literal.

use std::sync::{Arc, LazyLock};

use gpui::{App, FontFallbacks, FontFeatures, Global, Hsla, Styled, Task, Window, rgb, rgba};
use gpui_component::{ActiveTheme as _, Theme, ThemeColor, ThemeMode};

use crate::{
    components::toast::ToastHost,
    preferences::{Preference, Preferences},
};

/// Geometry shared by both themes, in logical pixels.
pub(crate) mod metrics {
    use gpui::{Pixels, px};

    /// Corner radius of buttons, inputs and other controls.
    pub(crate) const CONTROL_RADIUS: Pixels = px(7.);
    /// Corner radius of panels, dialogs and notifications.
    pub(crate) const PANEL_RADIUS: Pixels = px(12.);
    /// Font size of the page title.
    pub(crate) const PAGE_TITLE: Pixels = px(25.);
    /// Font size of an overview key figure.
    pub(crate) const KEY_FIGURE: Pixels = px(34.);
}

/// One interactive color with the foreground that stays readable on all of its states.
#[derive(Clone, Copy, Debug, PartialEq)]
pub(crate) struct Tone {
    /// Resting color. It is also the text color for this meaning.
    pub(crate) base: Hsla,
    pub(crate) hover: Hsla,
    pub(crate) active: Hsla,
    pub(crate) foreground: Hsla,
    /// Quiet background for notices and labels that use `base` as their text color.
    pub(crate) surface: Hsla,
}

impl Tone {
    fn new(base: u32, hover: u32, active: u32, foreground: u32, surface: u32) -> Self {
        Self {
            base: rgb(base).into(),
            hover: rgb(hover).into(),
            active: rgb(active).into(),
            foreground: rgb(foreground).into(),
            surface: rgb(surface).into(),
        }
    }
}

/// Semantic color roles of one theme.
#[derive(Clone, Copy, Debug, PartialEq)]
pub(crate) struct Palette {
    /// Window area behind the panels.
    pub(crate) canvas: Hsla,
    /// Navigation sidebar.
    pub(crate) rail: Hsla,
    /// Panels, inputs, sheets, dialogs and the top bar.
    pub(crate) panel: Hsla,
    /// Table heads and other quiet areas inside a panel.
    pub(crate) faint: Hsla,
    /// Neutral controls, tags and progress tracks.
    pub(crate) neutral: Hsla,
    /// Pointer hover on rows and menu items.
    pub(crate) hover: Hsla,
    /// Selected navigation items and selected controls.
    pub(crate) selected: Hsla,
    /// Selected table rows.
    pub(crate) selected_row: Hsla,
    /// Panel borders.
    pub(crate) line: Hsla,
    /// Lines between table rows.
    pub(crate) rule: Hsla,
    /// Input borders and scrollbars.
    pub(crate) strong_line: Hsla,
    /// Titles and key figures.
    pub(crate) heading: Hsla,
    /// Body text.
    pub(crate) text: Hsla,
    /// Secondary text such as column names.
    pub(crate) secondary_text: Hsla,
    /// Auxiliary text such as units and times.
    pub(crate) auxiliary_text: Hsla,
    /// Decoration only. It does not meet the text contrast target.
    pub(crate) dim: Hsla,
    /// Links, selected navigation text and selected tabs.
    pub(crate) accent: Hsla,
    /// Main action button.
    pub(crate) primary: Tone,
    /// Keyboard focus ring.
    pub(crate) focus_ring: Hsla,
    /// Produce rate line.
    pub(crate) produce: Hsla,
    /// Consume rate line.
    pub(crate) consume: Hsla,
    /// Backlog bar. It shows an amount and does not mean an alert.
    pub(crate) backlog: Hsla,
    pub(crate) success: Tone,
    /// Warnings and backlog figures.
    pub(crate) warning: Tone,
    pub(crate) danger: Tone,
    pub(crate) info: Tone,
    /// Layer between the window and a sheet or dialog.
    pub(crate) overlay: Hsla,
}

static LIGHT: LazyLock<Palette> = LazyLock::new(|| Palette {
    canvas: rgb(0xF6F7FB).into(),
    rail: rgb(0xFCFCFE).into(),
    panel: rgb(0xFFFFFF).into(),
    faint: rgb(0xF8F9FC).into(),
    neutral: rgb(0xEDEFF5).into(),
    hover: rgb(0xF3F5FB).into(),
    selected: rgb(0xEEEFFF).into(),
    selected_row: rgb(0xF5F5FF).into(),
    line: rgb(0xE3E6EE).into(),
    rule: rgb(0xEDF0F5).into(),
    strong_line: rgb(0xD9DFE9).into(),
    heading: rgb(0x151B2C).into(),
    text: rgb(0x30384D).into(),
    secondary_text: rgb(0x576279).into(),
    auxiliary_text: rgb(0x636E84).into(),
    dim: rgb(0x929BB0).into(),
    accent: rgb(0x514AE4).into(),
    primary: Tone::new(0x5753E8, 0x4B46DA, 0x403BC4, 0xFFFFFF, 0xEEEFFF),
    focus_ring: rgb(0x8079FF).into(),
    produce: rgb(0x645DFA).into(),
    consume: rgb(0x09A18F).into(),
    backlog: rgb(0xDD7314).into(),
    success: Tone::new(0x0A7C5F, 0x08694F, 0x065741, 0xFFFFFF, 0xE6F8F1),
    warning: Tone::new(0xA8580F, 0x924B0B, 0x7D4009, 0xFFFFFF, 0xFFF4E2),
    danger: Tone::new(0xBD4254, 0xA73447, 0x912B3C, 0xFFFFFF, 0xFFF0F1),
    info: Tone::new(0x2765BB, 0x1F57A4, 0x19498B, 0xFFFFFF, 0xEBF3FF),
    overlay: rgba(0x10132840).into(),
});

static DARK: LazyLock<Palette> = LazyLock::new(|| Palette {
    canvas: rgb(0x101115).into(),
    rail: rgb(0x15161C).into(),
    panel: rgb(0x1A1B22).into(),
    faint: rgb(0x1F2029).into(),
    neutral: rgb(0x292B36).into(),
    hover: rgb(0x252735).into(),
    selected: rgb(0x2C2B4E).into(),
    selected_row: rgb(0x242439).into(),
    line: rgb(0x2D303B).into(),
    rule: rgb(0x292B35).into(),
    strong_line: rgb(0x393C49).into(),
    heading: rgb(0xF5F6FB).into(),
    text: rgb(0xD9DCE7).into(),
    secondary_text: rgb(0xB4B9CB).into(),
    auxiliary_text: rgb(0x9BA3B9).into(),
    dim: rgb(0x727B93).into(),
    accent: rgb(0xAAA4FF).into(),
    primary: Tone::new(0x655DE9, 0x5952DB, 0x4D46C8, 0xFFFFFF, 0x2C2B4E),
    focus_ring: rgb(0xAAA1FF).into(),
    produce: rgb(0x9589FF).into(),
    consume: rgb(0x3ED4BC).into(),
    backlog: rgb(0xF4A457).into(),
    success: Tone::new(0x53DBB8, 0x78E5CA, 0x3CC4A1, 0x07110B, 0x1C342E),
    warning: Tone::new(0xFABA77, 0xFCCB98, 0xEDA355, 0x1F1300, 0x372B23),
    danger: Tone::new(0xFF8F9D, 0xFFABB6, 0xF0707F, 0x1A0707, 0x38262E),
    info: Tone::new(0x8EBAFF, 0xADCDFF, 0x6FA5F5, 0x06101F, 0x1E304B),
    overlay: rgba(0x00000080).into(),
});

impl Palette {
    /// Returns the palette of a theme mode.
    pub(crate) fn of(mode: ThemeMode) -> &'static Self {
        if mode.is_dark() { &DARK } else { &LIGHT }
    }

    /// Maps the roles onto every component color.
    ///
    /// The literal names each field, so a component upgrade that adds a color fails to compile
    /// until the color has a role here.
    fn component_colors(&self, base: &ThemeColor) -> ThemeColor {
        ThemeColor {
            accent: self.hover,
            accent_foreground: self.heading,
            accordion: self.panel,
            accordion_hover: self.hover,
            background: self.panel,
            border: self.line,
            group_box: self.faint,
            group_box_foreground: self.text,
            caret: self.accent,
            chart_1: self.produce,
            chart_2: self.consume,
            chart_3: self.backlog,
            chart_4: self.info.base,
            chart_5: self.accent,
            danger: self.danger.base,
            danger_hover: self.danger.hover,
            danger_active: self.danger.active,
            danger_foreground: self.danger.foreground,
            description_list_label: self.faint,
            description_list_label_foreground: self.auxiliary_text,
            drag_border: self.accent,
            drop_target: self.accent.opacity(0.18),
            foreground: self.text,
            info: self.info.base,
            info_hover: self.info.hover,
            info_active: self.info.active,
            info_foreground: self.info.foreground,
            input: self.strong_line,
            link: self.accent,
            link_active: self.accent,
            link_hover: self.accent,
            list: self.panel,
            list_active: self.selected_row,
            list_active_border: self.focus_ring,
            list_even: self.panel,
            list_head: self.faint,
            list_hover: self.hover,
            muted: self.neutral,
            muted_foreground: self.secondary_text,
            popover: self.panel,
            popover_foreground: self.text,
            primary: self.primary.base,
            primary_hover: self.primary.hover,
            primary_active: self.primary.active,
            primary_foreground: self.primary.foreground,
            progress_bar: self.primary.base,
            ring: self.focus_ring,
            scrollbar: self.panel.opacity(0.),
            scrollbar_thumb: self.strong_line,
            scrollbar_thumb_hover: self.dim,
            secondary: self.neutral,
            secondary_hover: self.line,
            secondary_active: self.selected,
            secondary_foreground: self.heading,
            selection: self.primary.base.opacity(0.28),
            sidebar: self.rail,
            sidebar_accent: self.selected,
            sidebar_accent_foreground: self.accent,
            sidebar_border: self.line,
            sidebar_foreground: self.secondary_text,
            sidebar_primary: self.primary.base,
            sidebar_primary_foreground: self.primary.foreground,
            skeleton: self.neutral,
            slider_bar: self.primary.base,
            slider_thumb: self.panel,
            success: self.success.base,
            success_hover: self.success.hover,
            success_active: self.success.active,
            success_foreground: self.success.foreground,
            bullish: self.success.base,
            bearish: self.danger.base,
            switch: self.dim,
            switch_thumb: self.panel,
            tab: self.panel.opacity(0.),
            tab_active: self.panel,
            tab_active_foreground: self.accent,
            tab_bar: self.panel,
            tab_bar_segmented: self.neutral,
            tab_foreground: self.secondary_text,
            table: self.panel,
            // The table paints this color over the text of the selected row.
            table_active: self.accent.opacity(0.1),
            table_active_border: self.focus_ring,
            table_even: self.panel,
            table_head: self.faint,
            table_head_foreground: self.secondary_text,
            table_hover: self.faint,
            table_row_border: self.rule,
            tiles: self.canvas,
            title_bar: self.panel,
            title_bar_border: self.line,
            warning: self.warning.base,
            warning_hover: self.warning.hover,
            warning_active: self.warning.active,
            warning_foreground: self.warning.foreground,
            overlay: self.overlay,
            window_border: self.line,
            red: base.red,
            red_light: base.red_light,
            green: base.green,
            green_light: base.green_light,
            blue: base.blue,
            blue_light: base.blue_light,
            yellow: base.yellow,
            yellow_light: base.yellow_light,
            magenta: base.magenta,
            magenta_light: base.magenta_light,
            cyan: base.cyan,
            cyan_light: base.cyan_light,
        }
    }
}

/// Chinese typefaces that ship with each platform. The interface font has no CJK glyphs, and the
/// default choice of a system can be a Japanese or Korean variant.
#[cfg(target_os = "windows")]
const CJK_FONTS: &[&str] = &["Microsoft YaHei UI"];
#[cfg(target_os = "macos")]
const CJK_FONTS: &[&str] = &["PingFang SC"];
#[cfg(not(any(target_os = "windows", target_os = "macos")))]
const CJK_FONTS: &[&str] = &["Noto Sans CJK SC"];

static CJK_FALLBACKS: LazyLock<FontFallbacks> =
    LazyLock::new(|| FontFallbacks::from_fonts(CJK_FONTS.iter().map(|&name| name.to_owned()).collect()));
static TABULAR_FIGURES: LazyLock<FontFeatures> = LazyLock::new(|| FontFeatures(Arc::new(vec![("tnum".to_owned(), 1)])));

/// Typography shared by figures and mixed Chinese and Latin text.
pub(crate) trait NumericText: Styled + Sized {
    /// Gives every digit the same width, so changing values do not move.
    fn numeric(mut self) -> Self {
        self.text_style().get_or_insert_default().font_features = Some(TABULAR_FIGURES.clone());
        self
    }

    /// Keeps the text on one line. A cut text ends with an ellipsis, which `truncate` does not draw in a flex row.
    fn one_line(self) -> Self {
        self.overflow_hidden().whitespace_normal().text_ellipsis().line_clamp(1)
    }

    /// Sets the Chinese typeface for this element and everything inside it.
    fn cjk_fallbacks(mut self) -> Self {
        self.text_style().get_or_insert_default().font_fallbacks = Some(CJK_FALLBACKS.clone());
        self
    }
}

impl<T: Styled> NumericText for T {}

/// Reads the palette of the active theme.
pub(crate) trait ActivePalette {
    fn palette(&self) -> &'static Palette;
}

impl ActivePalette for App {
    fn palette(&self) -> &'static Palette {
        Palette::of(self.theme().mode)
    }
}

/// Applies the Dashboard theme after `gpui_component::init` has registered its global state.
///
/// The component defaults of `mode` load first, so the result does not depend on the theme that
/// was active before.
pub(crate) fn apply(mode: ThemeMode, cx: &mut App) {
    Theme::change(mode, None, cx);
    let theme = Theme::global_mut(cx);
    theme.colors = Palette::of(mode).component_colors(&theme.colors);
    theme.radius = metrics::CONTROL_RADIUS;
    theme.radius_lg = metrics::PANEL_RADIUS;
}

impl Preference for ThemeMode {
    const EXTENSION: &'static str = "theme";

    fn from_tag(tag: &str) -> Self {
        match tag {
            "light" => Self::Light,
            _ => Self::Dark,
        }
    }

    fn tag(self) -> &'static str {
        match self {
            Self::Light => "light",
            Self::Dark => "dark",
        }
    }
}

/// Reports the outcome of the latest write. A newer choice replaces it, so a series of quick
/// switches reports one failure at most.
struct PendingSave {
    _report: Option<Task<()>>,
}

impl Global for PendingSave {}

/// Applies the saved theme before the first window opens.
pub(crate) fn initialize(mode: ThemeMode, preferences: Preferences<ThemeMode>, cx: &mut App) {
    cx.set_global(preferences);
    apply(mode, cx);
}

/// Switches between light and dark, redraws every window in place and saves the choice.
///
/// A failed write shows a notification and keeps the new theme for this run.
pub(crate) fn toggle(window: &mut Window, cx: &mut App) {
    let mode = if cx.theme().mode.is_dark() {
        ThemeMode::Light
    } else {
        ThemeMode::Dark
    };
    apply(mode, cx);
    cx.refresh_windows();
    let Some(preferences) = cx.try_global::<Preferences<ThemeMode>>() else {
        return;
    };
    let outcome = preferences.save(mode);
    let report = window.spawn(cx, async move |cx| {
        if outcome.await.unwrap_or(false) {
            return;
        }
        // The window may close before the write ends. There is nobody left to notify then.
        let _ = cx.update(|window, cx| {
            ToastHost::error(
                "The appearance choice could not be saved. It stays active until the dashboard closes.",
                window,
                cx,
            );
        });
    });
    cx.set_global(PendingSave { _report: Some(report) });
}

/// Takes the task that reports the latest write, so a test can wait for it.
#[cfg(test)]
pub(crate) fn take_pending_save(cx: &mut App) -> Option<Task<()>> {
    cx.global_mut::<PendingSave>()._report.take()
}

#[cfg(test)]
mod tests {
    use gpui::{Hsla, rgb};
    use gpui_component::{ActiveTheme as _, ThemeMode};

    use super::{ActivePalette as _, Palette, Tone, apply};

    fn relative_luminance(color: Hsla) -> f32 {
        fn linearize(component: f32) -> f32 {
            if component <= 0.04045 {
                component / 12.92
            } else {
                ((component + 0.055) / 1.055).powf(2.4)
            }
        }

        let color = color.to_rgb();
        0.2126 * linearize(color.r) + 0.7152 * linearize(color.g) + 0.0722 * linearize(color.b)
    }

    fn contrast_ratio(foreground: Hsla, background: Hsla) -> f32 {
        let foreground = relative_luminance(foreground);
        let background = relative_luminance(background);
        let (lighter, darker) = if foreground >= background {
            (foreground, background)
        } else {
            (background, foreground)
        };

        (lighter + 0.05) / (darker + 0.05)
    }

    fn palettes() -> [(&'static str, &'static Palette); 2] {
        [
            ("light", Palette::of(ThemeMode::Light)),
            ("dark", Palette::of(ThemeMode::Dark)),
        ]
    }

    #[track_caller]
    fn assert_contrast(name: &str, foreground: Hsla, background: Hsla, target: f32) {
        let ratio = contrast_ratio(foreground, background);
        assert!(ratio >= target, "{name} is {ratio:.2}, below {target}");
    }

    fn assert_status_tone_is_accessible(name: &str, tone: Tone) {
        assert_ne!(tone.base, tone.hover, "{name} hover must be distinguishable");
        assert_ne!(tone.base, tone.active, "{name} active must be distinguishable");
        assert_ne!(
            tone.hover, tone.active,
            "{name} hover and active must be distinguishable"
        );
        for (state, background) in [("normal", tone.base), ("hover", tone.hover), ("active", tone.active)] {
            assert_contrast(&format!("{name} {state}"), tone.foreground, background, 4.5);
        }
    }

    #[test]
    fn light_palette_uses_the_corrected_plan_values() {
        let palette = Palette::of(ThemeMode::Light);

        assert_eq!(palette.canvas, rgb(0xF6F7FB).into());
        assert_eq!(palette.panel, rgb(0xFFFFFF).into());
        assert_eq!(palette.auxiliary_text, rgb(0x636E84).into());
        assert_eq!(palette.success.base, rgb(0x0A7C5F).into());
        assert_eq!(palette.danger.base, rgb(0xBD4254).into());
        assert_eq!(palette.warning.base, rgb(0xA8580F).into());
        assert_eq!(palette.focus_ring, rgb(0x8079FF).into());
        assert_eq!(palette.consume, rgb(0x09A18F).into());
        assert_eq!(palette.backlog, rgb(0xDD7314).into());
    }

    #[test]
    fn dark_palette_exposes_distinct_semantic_status_colors() {
        let palette = Palette::of(ThemeMode::Dark);

        assert_eq!(palette.canvas, rgb(0x101115).into());
        assert_eq!(palette.rail, rgb(0x15161C).into());
        assert_eq!(palette.panel, rgb(0x1A1B22).into());
        assert_eq!(palette.line, rgb(0x2D303B).into());
        assert_eq!(palette.heading, rgb(0xF5F6FB).into());
        assert_eq!(palette.auxiliary_text, rgb(0x9BA3B9).into());
        assert_eq!(palette.primary.base, rgb(0x655DE9).into());
        assert_eq!(palette.success.base, rgb(0x53DBB8).into());
        assert_eq!(palette.warning.base, rgb(0xFABA77).into());
        assert_eq!(palette.danger.base, rgb(0xFF8F9D).into());
        assert_eq!(palette.focus_ring, rgb(0xAAA1FF).into());
        assert_ne!(palette.success.base, palette.warning.base);
        assert_ne!(palette.warning.base, palette.danger.base);
        assert_ne!(palette.danger.base, palette.info.base);
    }

    #[test]
    fn status_tones_keep_foregrounds_accessible_across_interaction_states() {
        for (theme, palette) in palettes() {
            for (name, tone) in [
                ("primary", palette.primary),
                ("success", palette.success),
                ("warning", palette.warning),
                ("danger", palette.danger),
                ("info", palette.info),
            ] {
                assert_status_tone_is_accessible(&format!("{theme} {name}"), tone);
                // Solid violet is a button color. Violet text uses the accent color.
                let text = if name == "primary" { palette.accent } else { tone.base };
                assert_contrast(&format!("{theme} {name} surface"), text, tone.surface, 4.5);
            }
        }
    }

    #[test]
    fn text_focus_and_chart_colors_meet_contrast_targets_on_their_surfaces() {
        for (theme, palette) in palettes() {
            let bases = [
                ("canvas", palette.canvas),
                ("rail", palette.rail),
                ("panel", palette.panel),
                ("selected", palette.selected),
                ("selected row", palette.selected_row),
                ("hover", palette.hover),
                ("table head", palette.faint),
            ];
            for (surface, base) in bases {
                for (name, color) in [
                    ("heading", palette.heading),
                    ("text", palette.text),
                    ("secondary text", palette.secondary_text),
                    ("auxiliary text", palette.auxiliary_text),
                    ("accent", palette.accent),
                    ("success", palette.success.base),
                    ("warning", palette.warning.base),
                    ("danger", palette.danger.base),
                    ("info", palette.info.base),
                ] {
                    assert_contrast(&format!("{theme} {name} on {surface}"), color, base, 4.5);
                }
                assert_contrast(&format!("{theme} focus on {surface}"), palette.focus_ring, base, 3.);
            }
            for (surface, base) in [("canvas", palette.canvas), ("panel", palette.panel)] {
                for (name, color) in [
                    ("produce", palette.produce),
                    ("consume", palette.consume),
                    ("backlog", palette.backlog),
                ] {
                    assert_contrast(&format!("{theme} {name} on {surface}"), color, base, 3.);
                }
            }
            for (name, color) in [("text", palette.text), ("secondary text", palette.secondary_text)] {
                assert_contrast(&format!("{theme} {name} on neutral"), color, palette.neutral, 4.5);
            }
            assert_contrast(&format!("{theme} button hover"), palette.heading, palette.line, 4.5);
            let highlight = palette
                .component_colors(&gpui_component::ThemeColor::default())
                .table_active;
            assert_contrast(
                &format!("{theme} text below the selected row highlight"),
                palette.text.blend(highlight),
                palette.panel.blend(highlight),
                4.5,
            );
        }
    }

    #[gpui::test]
    fn switching_themes_is_deterministic_from_any_previous_theme(cx: &mut gpui::TestAppContext) {
        cx.update(|cx| {
            gpui_component::init(cx);
            let snapshot = |mode, cx: &mut gpui::App| {
                apply(mode, cx);
                assert_eq!(cx.theme().mode, mode);
                assert_eq!(cx.palette(), Palette::of(mode));
                assert_eq!(cx.theme().background, cx.palette().panel);
                assert_eq!(cx.theme().radius_lg, super::metrics::PANEL_RADIUS);
                format!("{:?}", cx.theme().colors)
            };
            let light = snapshot(ThemeMode::Light, cx);
            let dark = snapshot(ThemeMode::Dark, cx);
            assert_ne!(light, dark);
            for _ in 0..2 {
                assert_eq!(snapshot(ThemeMode::Light, cx), light);
                assert_eq!(snapshot(ThemeMode::Dark, cx), dark);
            }
        });
    }
}

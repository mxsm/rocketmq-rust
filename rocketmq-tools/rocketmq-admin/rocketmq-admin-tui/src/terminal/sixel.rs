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

//! The terminal owns graphics output. No escape sequence is a Ratatui cell.

use std::env;
use std::io;
use std::io::IsTerminal;
use std::io::Write;

use ratatui::buffer::Buffer;
use ratatui::buffer::CellDiffOption;
use ratatui::layout::Rect;

use crate::ui::ColorDepth;

const CYAN: &[u8; 16_694] = include_bytes!("../../assets/broker-cyan.bmp");
const VIOLET: &[u8; 16_694] = include_bytes!("../../assets/broker-violet.bmp");

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
struct CellPixels {
    width: u16,
    height: u16,
}

impl CellPixels {
    // Windows Terminal uses a fixed logical grid for Sixel, independent of its font size.
    const WINDOWS_TERMINAL: Self = Self { width: 10, height: 20 };

    fn parse(value: &str) -> Option<Self> {
        let (width, height) = value.split_once('x')?;
        Self::new(width.parse().ok()?, height.parse().ok()?)
    }

    fn new(width: u16, height: u16) -> Option<Self> {
        ((3..=64).contains(&width) && (6..=128).contains(&height)).then_some(Self { width, height })
    }

    fn measured() -> Option<Self> {
        let size = crossterm::terminal::window_size().ok()?;
        Self::new(
            size.width.checked_div(size.columns)?,
            size.height.checked_div(size.rows)?,
        )
    }
}

/// Auto mode uses environment hints only. Query replies share the input
/// stream with keystrokes in a Windows console, so probing would risk mixing
/// user input and terminal control data.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
enum Graphics {
    #[default]
    Text,
    Fixed(CellPixels),
    Measure,
}

impl Graphics {
    fn from_env(windows: bool, var: impl Fn(&str) -> Option<String>) -> Self {
        let present = |key| var(key).is_some_and(|s| !s.is_empty());
        let mode = var("ROCKETMQ_TUI_GRAPHICS").unwrap_or_else(|| "auto".to_owned());
        if present("NO_COLOR") || !matches!(mode.as_str(), "auto" | "sixel") {
            return Self::Text;
        }
        if mode == "auto" {
            let term = var("TERM").unwrap_or_default();
            let nested = ["TMUX", "STY", "SSH_CONNECTION", "SSH_CLIENT", "SSH_TTY", "VSCODE_PID"]
                .into_iter()
                .any(present)
                || term == "dumb"
                || term.starts_with("screen")
                || term.starts_with("tmux")
                || var("TERM_PROGRAM")
                    .is_some_and(|p| !matches!(p.as_str(), "" | "Windows_Terminal" | "Windows Terminal"));
            let supported = if windows {
                present("WT_SESSION")
                    && present("WT_PROFILE_ID")
                    && var("WT_VERSION").is_none_or(|version| {
                        let mut fields = version.trim_start_matches('v').split('.');
                        let major = fields.next().and_then(|v| v.parse::<u32>().ok());
                        let minor = fields.next().and_then(|v| v.parse::<u32>().ok());
                        major.zip(minor).is_some_and(|v| v >= (1, 22))
                    })
            } else {
                term == "sixel" || term.ends_with("-sixel")
            };
            if nested || !supported {
                return Self::Text;
            }
        }
        match var("ROCKETMQ_TUI_CELL_PIXELS") {
            Some(value) => CellPixels::parse(&value).map_or(Self::Text, Self::Fixed),
            None if windows => Self::Fixed(CellPixels::WINDOWS_TERMINAL),
            None => Self::Measure,
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
struct Placement {
    area: Rect,
    selected: bool,
}

#[derive(Debug, Default)]
pub(crate) struct BrokerIcons {
    graphics: Graphics,
    cell: Option<CellPixels>,
    color_depth: ColorDepth,
    screen: Rect,
    previous: Vec<Placement>,
    pending: Vec<Placement>,
    encoded: Option<[Vec<u8>; 2]>,
}

impl BrokerIcons {
    pub(crate) fn detect() -> Self {
        if !io::stdin().is_terminal() || !io::stdout().is_terminal() {
            return Self::default();
        }
        Self {
            graphics: Graphics::from_env(cfg!(windows), |key| env::var(key).ok()),
            color_depth: ColorDepth::detect(),
            ..Self::default()
        }
    }

    #[cfg(test)]
    pub(crate) fn for_test() -> Self {
        Self {
            graphics: Graphics::Fixed(CellPixels::WINDOWS_TERMINAL),
            ..Self::default()
        }
    }

    pub(crate) fn invalidate(&mut self) {
        self.previous.clear();
        self.screen = Rect::default();
    }

    pub(crate) fn begin_frame(&mut self, area: Rect) {
        self.pending.clear();
        if self.screen != area {
            self.invalidate();
            self.screen = area;
            let cell = match self.graphics {
                Graphics::Text => None,
                Graphics::Fixed(cell) => Some(cell),
                Graphics::Measure => CellPixels::measured(),
            };
            if cell != self.cell {
                self.encoded = None;
                self.cell = cell;
            }
        }
    }

    /// Reserve exactly the cells covered by the bitmap. Returning to ordinary cells
    /// changes their diff option, so Ratatui repaints the previous footprint.
    pub(crate) fn place(&mut self, buffer: &mut Buffer, slot: Rect, selected: bool) -> bool {
        let Some(cell) = self.cell else { return false };
        // Sixel bands are six pixels tall. Never spill the final band into the label.
        let side = cell.height.saturating_mul(slot.height).min(180) / 6 * 6;
        let width = side.div_ceil(cell.width);
        if width > slot.width || width < 3 || side < 30 {
            return false;
        }
        let height = side.div_ceil(cell.height);
        let area = Rect::new(
            slot.x + slot.width / 2 - width / 2,
            slot.y + (slot.height - height) / 2,
            width,
            height,
        );
        self.encoded
            .get_or_insert_with(|| [encode(CYAN, side), encode(VIOLET, side)]);
        for position in area.positions() {
            buffer[position].set_diff_option(CellDiffOption::Skip);
        }
        self.pending.push(Placement { area, selected });
        true
    }

    /// Called after text diffing and before the synchronized update ends. Save
    /// the cursor only if at least one image has actually changed.
    pub(crate) fn flush(&mut self, output: &mut impl Write) -> io::Result<()> {
        let Some(images) = &self.encoded else { return Ok(()) };
        let mut moved = false;
        for (index, placement) in self.pending.iter().enumerate() {
            if self.previous.get(index) == Some(placement) {
                continue;
            }
            if !moved {
                output.write_all(match self.color_depth {
                    ColorDepth::TrueColor => b"\x1b7\x1b[48;2;8;13;24m",
                    ColorDepth::Indexed => b"\x1b7\x1b[48;5;233m",
                })?;
                moved = true;
            }
            // Skip cells are not cleared by Ratatui on entry. Paint the edges
            // too, as a scaled square need not fill an integral number of cells.
            let area = placement.area;
            for y in area.y..area.bottom() {
                write!(
                    output,
                    "\x1b[{};{}H{:width$}",
                    y + 1,
                    area.x + 1,
                    "",
                    width = usize::from(area.width)
                )?;
            }
            write!(output, "\x1b[{};{}H", area.y + 1, area.x + 1)?;
            output.write_all(&images[usize::from(placement.selected)])?;
        }
        if moved {
            output.write_all(b"\x1b[0m\x1b8")?;
        }
        std::mem::swap(&mut self.previous, &mut self.pending);
        Ok(())
    }
}

/// Our two embedded BMPs are 128×128, bottom-up, uncompressed, with a 64-entry
/// BGRA palette. Encode each color plane of a six-pixel band in a single pass.
fn encode(bmp: &[u8; 16_694], side: u16) -> Vec<u8> {
    use std::fmt::Write as _;

    let side = usize::from(side);
    let mut data = format!("\x1bP0;0;0q\"1;1;{side};{side}");
    let percent = |byte: u8| (u16::from(byte) * 100 + 127) / 255;
    for (index, color) in bmp[54..310].chunks_exact(4).enumerate() {
        let (r, g, b) = (percent(color[2]), percent(color[1]), percent(color[0]));
        let _ = write!(data, "#{index};2;{r};{g};{b}");
    }
    let mut planes = vec![0_u8; side * 64];
    for y in (0..side).step_by(6) {
        if y != 0 {
            data.push('-');
        }
        planes.fill(0);
        for bit in 0..6 {
            let source_y = 127 - (y + bit) * 128 / side;
            for x in 0..side {
                let color = usize::from(bmp[310 + source_y * 128 + x * 128 / side]);
                planes[color * side + x] |= 1 << bit;
            }
        }
        for (index, plane) in planes.chunks_exact(side).enumerate() {
            let Some(last) = plane.iter().rposition(|value| *value != 0) else {
                continue;
            };
            let _ = write!(data, "$#{index}");
            for run in plane[..=last].chunk_by(|a, b| a == b) {
                let symbol = char::from(b'?' + run[0]);
                if run.len() >= 4 {
                    let _ = write!(data, "!{}{symbol}", run.len());
                } else {
                    data.extend(std::iter::repeat_n(symbol, run.len()));
                }
            }
        }
    }
    data.push_str("\x1b\\");
    data.into_bytes()
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn auto_mode_recognizes_direct_sessions_without_terminal_queries() {
        let detect = |windows, vars: &[(&str, &str)]| {
            Graphics::from_env(windows, |key| {
                vars.iter()
                    .rev()
                    .find(|(name, _)| *name == key)
                    .map(|(_, v)| (*v).to_owned())
            })
        };
        let wt = [("WT_SESSION", "session"), ("WT_PROFILE_ID", "profile")];
        assert_eq!(detect(true, &wt), Graphics::Fixed(CellPixels::WINDOWS_TERMINAL));
        assert_eq!(detect(true, &wt[..1]), Graphics::Text);
        for extra in [
            ("WT_VERSION", "1.21.9"),
            ("NO_COLOR", "1"),
            ("TERM", "tmux-256color"),
            ("TERM_PROGRAM", "vscode"),
            ("SSH_TTY", "tty"),
            ("ROCKETMQ_TUI_GRAPHICS", "text"),
        ] {
            assert_eq!(detect(true, &[wt[0], wt[1], extra]), Graphics::Text);
        }
        assert_eq!(detect(false, &wt), Graphics::Text);
        assert_eq!(detect(false, &[("TERM", "xterm-sixel")]), Graphics::Measure);
        let force = ("ROCKETMQ_TUI_GRAPHICS", "sixel");
        assert_eq!(detect(false, &[force]), Graphics::Measure);
        assert_eq!(
            detect(false, &[force, ("ROCKETMQ_TUI_CELL_PIXELS", "9x18")]),
            Graphics::Fixed(CellPixels { width: 9, height: 18 })
        );
        assert_eq!(detect(true, &[force, ("NO_COLOR", "1")]), Graphics::Text);
        assert_eq!(
            detect(true, &[force, ("ROCKETMQ_TUI_CELL_PIXELS", "0x0")]),
            Graphics::Text
        );
    }

    #[test]
    fn embedded_palettes_and_rasters_are_complete() {
        for image in [CYAN, VIOLET] {
            assert_eq!(&image[0..2], b"BM");
            assert_eq!(&image[10..14], &310_u32.to_le_bytes());
            assert_eq!(&image[18..22], &128_u32.to_le_bytes());
            assert_eq!(&image[22..26], &128_u32.to_le_bytes());
            assert_eq!(&image[28..30], &8_u16.to_le_bytes());
            assert_eq!(&image[46..50], &64_u32.to_le_bytes());
            assert_eq!(&image[54..57], &[24, 13, 8]);
            assert!(image[310..].iter().all(|&index| index < 64));
            let bytes = encode(image, 96);
            assert!(bytes.starts_with(b"\x1bP0;0;0q\"1;1;96;96#0;2;3;5;9"));
            assert!(bytes.ends_with(b"\x1b\\"));
            assert_eq!(bytes.iter().filter(|&&b| b == b'-').count(), 15);
            assert_eq!(bytes.iter().filter(|&&b| b == 27).count(), 2);
        }
        assert_ne!(encode(CYAN, 96), encode(VIOLET, 96));
    }

    #[test]
    fn cell_dimensions_bound_the_raster_and_old_footprints_are_repainted() {
        for value in ["", "0x20", "10x0", "300x300", "-1x-2", "15", "9x9x2"] {
            assert!(CellPixels::parse(value).is_none());
        }
        let area = Rect::new(0, 0, 28, 5);
        let mut icons = BrokerIcons {
            graphics: Graphics::Fixed(CellPixels::parse("8x15").unwrap()),
            color_depth: ColorDepth::Indexed,
            ..BrokerIcons::default()
        };
        icons.begin_frame(area);
        let mut image = Buffer::empty(area);
        assert!(icons.place(&mut image, area, false));
        let mut output = Vec::new();
        icons.flush(&mut output).unwrap();
        let output = String::from_utf8(output).unwrap();
        assert!(!output.contains("\x1b[48;2;") && output.contains("48;5;233m"));
        assert!(output.contains("\"1;1;72;72"));
        let blank = Buffer::empty(area);
        assert!(blank.diff(&image).is_empty());
        assert_eq!(image.diff(&blank).len(), 9 * 5);
        assert!(!BrokerIcons::default().place(&mut image, area, true));
    }
}

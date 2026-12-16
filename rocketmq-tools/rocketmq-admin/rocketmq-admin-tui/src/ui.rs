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

//! Terminal rendering.
//!
//! A frame is painted in three passes: the panes, the motion effects that recolor
//! what the panes drew, and the overlays. While painting, every clickable region is
//! registered in the [`ViewCache`], which is what turns a mouse position back into
//! an intent on the next event.

#[cfg(feature = "agent-control")]
mod agent;
mod effects;
mod footer;
mod header;
mod inspection;
mod overlay;
mod result;
mod sidebar;
mod theme;
mod widgets;
mod workspace;

use std::collections::BTreeMap;

use ratatui::layout::Position;
use ratatui::layout::Rect;
use ratatui::style::Color;
use ratatui::style::Style;
use ratatui::Frame;

use crate::commands::CommandCategory;
use crate::state::AppState;
use crate::state::CommandTreeItem;
use crate::state::ExecutionPhase;
use crate::state::FocusArea;
use crate::state::Overlay;
use crate::state::Pane;

pub(crate) use theme::ColorDepth;

const MIN_WIDTH: u16 = 48;
const MIN_HEIGHT: u16 = 12;
/// Narrower terminals show the command list and the workspace one at a time.
const SPLIT_MIN_WIDTH: u16 = 96;
const SIDEBAR_MIN_WIDTH: u16 = 30;
const SIDEBAR_MAX_WIDTH: u16 = 44;
const HEADER_HEIGHT: u16 = 2;
const FOOTER_HEIGHT: u16 = 1;
const COMMAND_MIN_HEIGHT: u16 = 5;
const RESULT_MIN_HEIGHT: u16 = 8;
/// Ticks a border takes to light up or settle when focus moves.
const FOCUS_TICKS: u64 = 7;
/// Ticks of the staggered reveal played once at startup.
const INTRO_TICKS: u64 = 26;

/// What a click or a wheel notch at some cell acts on.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum HitTarget {
    Namesrv,
    Search,
    Tree,
    /// Position in the visible command tree.
    TreeRow(usize),
    Command,
    ArgRow(usize),
    ArgChoice {
        arg: usize,
        choice: usize,
    },
    RunButton,
    Result,
    /// Absolute row of a tabular result.
    ResultRow(usize),
    TrendRow {
        execution_id: u64,
        row: usize,
    },
    /// Chart elements select a row but never open it, even on repeated clicks.
    ChartRow {
        execution_id: u64,
        row: usize,
    },
    /// Inside an open overlay.
    Overlay,
    /// Outside an open overlay.
    Backdrop,
}

/// Interface state that only exists because something was drawn.
///
/// It outlives a frame so list viewports stay where the operator left them and so
/// input can be resolved against the layout that is actually on screen.
#[derive(Debug, Default)]
pub(crate) struct ViewCache {
    pub(crate) icons: crate::terminal::BrokerIcons,
    trends: result::trends::Cache,
    color_depth: ColorDepth,
    terminal_area: Option<Rect>,
    hits: Vec<(Rect, HitTarget)>,
    hover: Option<Position>,
    tree_top: usize,
    args_top: usize,
    pub(crate) tree_rows: usize,
    /// Data rows available below the optional chart and table header.
    pub(crate) result_rows: usize,
    pub(crate) chart_available: bool,
    /// Keep input bound to the last frame even if a worker finishes before redraw.
    pub(crate) showing_candidates: bool,
    pub(crate) visible_rewind: Option<u64>,
    /// The last confirmation frame that actually showed a supervised diff.
    pub(crate) visible_change: Option<u64>,
    /// Approval requires a complete review in the most recent frame.
    #[cfg(feature = "agent-control")]
    pub(crate) agent_review_drawn: bool,
    #[cfg(feature = "agent-control")]
    pub(crate) drawn_approval: Option<u64>,
    #[cfg(feature = "agent-control")]
    pub(crate) drawn_proposal: Option<crate::agent::proposal_panel::DrawnProposal>,
    /// Pending until the terminal confirms the entire frame was written.
    #[cfg(feature = "agent-control")]
    pub(crate) drawn_query: Option<crate::agent::admission::Drawn>,
    /// Cleared on resize and every new frame. Populated only after a complete write.
    #[cfg(feature = "agent-control")]
    pub(crate) visible_query: Option<crate::agent::admission::Snapshot>,
    /// Largest scroll offset the open overlay can use.
    pub(crate) overlay_max_scroll: usize,
    pub(crate) overlay_rows: usize,
}

impl ViewCache {
    pub(crate) fn new(color_depth: ColorDepth) -> Self {
        Self {
            color_depth,
            ..Self::default()
        }
    }

    /// Returns the topmost registered target at a terminal cell.
    pub(crate) fn target_at(&self, column: u16, row: u16) -> Option<HitTarget> {
        let position = Position::new(column, row);
        self.hits
            .iter()
            .rev()
            .find(|(area, _)| area.contains(position))
            .map(|(_, target)| *target)
    }

    /// Records where the mouse pointer is, or that keyboard input took over.
    pub(crate) fn set_hover(&mut self, position: Option<Position>) {
        self.hover = position;
    }

    /// A resize can be followed by input before the next frame is drawn.
    pub(crate) fn invalidate_layout(&mut self) {
        self.visible_rewind = None;
        self.visible_change = None;
        self.hits.clear();
        self.terminal_area = None;
        self.result_rows = 0;
        self.chart_available = false;
        #[cfg(feature = "agent-control")]
        {
            self.agent_review_drawn = false;
            self.drawn_approval = None;
            self.drawn_proposal = None;
            self.drawn_query = None;
            self.visible_query = None;
        }
    }

    #[cfg(feature = "agent-control")]
    pub(crate) fn visible_agent_snapshot(&self, state: &AppState) -> Option<&crate::agent::admission::Snapshot> {
        // Focus can change the compact layout between the last frame and a
        // queued request. A previous draw acknowledgement alone is insufficient.
        frames(self.terminal_area?, state).result?;
        let visible = self.visible_query.as_ref()?;
        (state.agent_snapshot()? == visible).then_some(visible)
    }

    /// Discard mouse coordinates on a mode change, but keep paging accurate if
    /// another key arrives before the next draw. A resize invalidates the area too.
    pub(crate) fn reflow_result(&mut self, state: &mut AppState) {
        self.hits.clear();
        if let Some(area) = self.terminal_area {
            let panes = frames(area, state);
            self.layout_result(state, &panes);
        }
    }

    fn layout_result(&mut self, state: &mut AppState, panes: &Frames) -> Option<result::ResultLayout> {
        self.result_rows = 0;
        self.chart_available = false;
        let area = panes.result?;
        let wide = panes.sidebar.is_some() || state.result_zoom;
        let result = state.displayed_result();
        let displayed = result.is_some();
        let mut layout = result::ResultLayout::for_result(area, result, wide);
        if let Some(rows) = layout.prepare_trends(state, wide) {
            self.chart_available = true;
            self.result_rows = rows;
            return Some(layout);
        }
        self.chart_available = layout.chart_available;
        if let Some(result) = state.result_mut().filter(|_| displayed) {
            self.result_rows = usize::from(layout.body.height);
            result.sync(layout.body.width, self.result_rows);
        }
        Some(layout)
    }

    pub(crate) fn trends_visible(&self, state: &AppState) -> bool {
        self.chart_available && !state.trend.table_only && state.lag_history().is_some()
    }

    fn register(&mut self, area: Rect, target: HitTarget) {
        if !area.is_empty() {
            self.hits.push((area, target));
        }
    }
}

/// Pane rectangles of one frame. A pane that is not shown has no rectangle.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
struct Frames {
    header: Rect,
    sidebar: Option<Rect>,
    command: Option<workspace::CommandPane>,
    result: Option<Rect>,
    footer: Rect,
}

fn frames(area: Rect, state: &AppState) -> Frames {
    let header = Rect {
        height: HEADER_HEIGHT.min(area.height),
        ..area
    };
    let footer_height = FOOTER_HEIGHT.min(area.height.saturating_sub(header.height));
    let footer = Rect {
        y: area.bottom() - footer_height,
        height: footer_height,
        ..area
    };
    let body = Rect {
        y: header.bottom(),
        height: area.height - header.height - footer_height,
        ..area
    };

    if state.result_zoom {
        return Frames {
            header,
            sidebar: None,
            command: None,
            result: Some(body),
            footer,
        };
    }

    let (sidebar, main) = if area.width >= SPLIT_MIN_WIDTH {
        let width = (area.width.saturating_mul(3) / 10).clamp(SIDEBAR_MIN_WIDTH, SIDEBAR_MAX_WIDTH);
        (
            Some(Rect { width, ..body }),
            Some(Rect {
                x: body.x + width,
                width: body.width - width,
                ..body
            }),
        )
    } else if matches!(state.focus, FocusArea::Args | FocusArea::Result) {
        (None, Some(body))
    } else {
        (Some(body), None)
    };

    let (command, result) = match main {
        Some(main) => {
            let pane = workspace::CommandPane::layout(main, &state.selected_command().args);
            (
                Some(pane),
                Some(Rect {
                    y: pane.area.bottom(),
                    height: main.height - pane.area.height,
                    ..main
                }),
            )
        }
        None => (None, None),
    };

    Frames {
        header,
        sidebar,
        command,
        result,
        footer,
    }
}

/// Sizes the command pane to its form, leaving the result pane a usable minimum.
fn command_height(available: u16, field_rows: usize) -> u16 {
    // Two border rows, the description, and the action row surround the fields.
    let wanted = u16::try_from(field_rows.max(1)).unwrap_or(u16::MAX).saturating_add(4);
    let limit = available.saturating_sub(RESULT_MIN_HEIGHT).max(COMMAND_MIN_HEIGHT);
    wanted.min(limit).min(available)
}

/// Per-frame context shared by the pane painters.
struct Ctx<'a> {
    state: &'a AppState,
    tick: u64,
    tree: Vec<CommandTreeItem>,
    category_sizes: BTreeMap<CommandCategory, usize>,
    hover: Option<Position>,
}

impl<'a> Ctx<'a> {
    fn new(state: &'a AppState, hover: Option<Position>) -> Self {
        let mut category_sizes = BTreeMap::new();
        for command in state
            .commands()
            .iter()
            .filter(|command| command.matches_query(&state.search))
        {
            *category_sizes.entry(command.category).or_default() += 1;
        }
        Self {
            state,
            tick: state.animation_tick(),
            tree: state.visible_tree_items(),
            category_sizes,
            hover,
        }
    }

    fn hovered(&self, area: Rect) -> bool {
        self.hover.is_some_and(|position| area.contains(position))
    }

    fn running_marker(&self) -> &'static str {
        if self.state.motion().enabled() {
            theme::spinner(self.tick)
        } else {
            theme::GLYPH_DOT
        }
    }

    /// Returns the border color of `pane`, easing between the idle and focused colors.
    fn pane_border(&self, pane: Pane) -> Color {
        let motion = self.state.motion();
        let tracked = motion.pane();
        let focused = self.state.focus.pane();
        // A focus change made after the last observation has no start tick yet.
        let amount = if tracked.current() == focused {
            motion.transition(tracked.changed_at(), FOCUS_TICKS)
        } else {
            1.0
        };
        if pane == focused {
            theme::mix(theme::BORDER, theme::CYAN, amount)
        } else if pane == tracked.previous() && tracked.current() == focused {
            theme::mix(theme::CYAN, theme::BORDER, amount)
        } else {
            theme::BORDER
        }
    }

    /// Returns how many ticks ago the execution entered `phase`, if it is the current one.
    fn phase_age(&self, phase: ExecutionPhase) -> Option<u64> {
        let tracked = self.state.motion().phase();
        (self.state.execution.phase() == phase && tracked.current().0 == phase)
            .then(|| self.tick.saturating_sub(tracked.changed_at()))
    }
}

/// Paints one frame and records what was drawn where.
pub(crate) fn render(frame: &mut Frame, state: &mut AppState, view: &mut ViewCache) {
    let area = frame.area();
    view.invalidate_layout();
    view.showing_candidates = false;
    if let Some(picker) = &mut state.inspection {
        picker.drawn = false;
    }
    view.icons.begin_frame(area);
    frame
        .buffer_mut()
        .set_style(area, Style::new().fg(theme::TEXT).bg(theme::BACKGROUND));

    if area.width < MIN_WIDTH || area.height < MIN_HEIGHT {
        view.trends = Default::default();
        overlay::paint_too_small(frame, area);
        #[cfg(feature = "agent-control")]
        if let Some(panel) = &state.agent {
            agent::paint_status(frame, area, panel, false, false);
        }
        finish(frame, view);
        return;
    }

    // Give the operator an unobstructed review, including on terminals with
    // Sixel graphics. No ordinary pane, cursor, or toast can cover the code.
    #[cfg(feature = "agent-control")]
    if let Some(panel) = state
        .agent
        .as_ref()
        .filter(|panel| panel.open && state.overlay() == Overlay::None)
    {
        agent::paint_panel(frame, area, panel, view);
        finish(frame, view);
        return;
    }

    if state.overlay() == Overlay::None && state.inspection.is_some() {
        #[cfg(feature = "agent-control")]
        let area = match &state.agent {
            Some(panel) => {
                agent::paint_status(frame, area, panel, false, state.showing_agent_result());
                Rect {
                    height: area.height.saturating_sub(1),
                    ..area
                }
            }
            None => area,
        };
        if let Some(picker) = &mut state.inspection {
            inspection::paint(frame, area, picker);
            view.showing_candidates = true;
        }
        finish(frame, view);
        return;
    }

    view.terminal_area = Some(area);
    let frames = frames(area, state);
    let result_layout = view.layout_result(state, &frames);
    if !view.trends_visible(state) {
        view.trends = Default::default();
    }

    let ctx = Ctx::new(state, view.hover);
    header::paint(frame, &ctx, frames.header, view);
    if let Some(sidebar) = frames.sidebar {
        sidebar::paint(frame, &ctx, sidebar, view);
    }
    if let Some(command) = frames.command {
        workspace::paint(frame, &ctx, command, view);
    }
    if let Some(layout) = result_layout {
        result::paint(frame, &ctx, layout, view);
        if state.overlay() == Overlay::None {
            view.visible_rewind = state
                .displayed_result()
                .and_then(|result| result.rewind.as_ref())
                .map(|(id, _)| *id);
        }
    }
    // The connection and stop key stay visible even during the startup fade.
    #[cfg(feature = "agent-control")]
    let frames = match &state.agent {
        Some(panel) => Frames {
            footer: agent::paint_status(
                frame,
                frames.footer,
                panel,
                state.overlay() == Overlay::None,
                state.showing_agent_result(),
            ),
            ..frames
        },
        None => frames,
    };
    #[cfg(feature = "agent-control")]
    if frames.result.is_none() && state.agent_snapshot().is_some() {
        agent::paint_result_hint(frame, frames.footer);
    } else {
        footer::paint(frame, &ctx, frames.footer, view.chart_available);
    }
    #[cfg(not(feature = "agent-control"))]
    footer::paint(frame, &ctx, frames.footer, view.chart_available);

    paint_comet(frame, &ctx, &frames);
    paint_intro(frame, &ctx, &frames);
    overlay::paint(frame, &ctx, area, view);
    overlay::paint_toast(frame, &ctx, area);
    finish(frame, view);
}

fn finish(frame: &mut Frame, view: &ViewCache) {
    if view.color_depth == ColorDepth::Indexed {
        effects::quantize(frame.buffer_mut());
    }
}

/// Sends a highlight around the border of the focused pane.
///
/// A running command and an open overlay have indicators of their own, so the
/// highlight rests then instead of adding to what every frame has to repaint.
fn paint_comet(frame: &mut Frame, ctx: &Ctx<'_>, frames: &Frames) {
    let state = ctx.state;
    let intensity = state.motion().ambient();
    if intensity <= 0.0 || state.execution.phase() == ExecutionPhase::Running || state.overlay() != Overlay::None {
        return;
    }
    let area = match state.focus.pane() {
        Pane::Header => None,
        Pane::Sidebar => frames.sidebar,
        Pane::Command => frames.command.map(|pane| pane.area),
        Pane::Result => frames.result,
    };
    if let Some(area) = area {
        effects::comet(frame.buffer_mut(), area, ctx.tick, theme::BRIGHT, intensity);
    }
}

/// Reveals the panes one after another during the first frames after startup.
fn paint_intro(frame: &mut Frame, ctx: &Ctx<'_>, frames: &Frames) {
    let motion = ctx.state.motion();
    if !motion.is_playing(0, INTRO_TICKS) {
        return;
    }
    let buffer = frame.buffer_mut();
    let stages = [
        Some(frames.header),
        frames.sidebar,
        frames.command.map(|pane| pane.area),
        frames.result,
        Some(frames.footer),
    ];
    for (stage, area) in stages.into_iter().enumerate() {
        if let Some(area) = area {
            effects::fade(buffer, area, motion.transition(stage as u64 * 3, 12));
        }
    }
}

#[cfg(test)]
mod tests;

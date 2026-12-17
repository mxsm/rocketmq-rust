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

//! The persistent connection indicator and the operator's explicit pairing review.

use ratatui::layout::Rect;
use ratatui::text::Line;
use ratatui::text::Span;
use ratatui::Frame;

use super::overlay;
use super::theme;
use super::widgets;
use super::ViewCache;
use crate::agent::session::Panel;
use crate::agent::session::Status;

fn badge(status: &Status) -> Span<'static> {
    let (text, color) = match status {
        Status::Listening => ("Agent listening", theme::CYAN),
        Status::Pairing { .. } => ("Agent pending", theme::WARNING),
        Status::Paired => ("Agent paired", theme::SUCCESS),
        Status::Disabled => ("Agent disabled", theme::MUTED),
    };
    widgets::chip(text, theme::BACKGROUND, color)
}

fn stop_hint(status: &Status) -> Line<'static> {
    let label = match status {
        Status::Pairing { .. } => " Reject",
        Status::Paired => " Revoke",
        Status::Listening | Status::Disabled => return Line::default(),
    };
    Line::from(vec![
        widgets::keycap("F8"),
        Span::styled(label, theme::bold(theme::WARNING)),
    ])
}

/// Reserve the right end of the key bar. Keep the stop action even on a
/// terminal too small to display the regular panes.
pub(super) fn paint_status(frame: &mut Frame, area: Rect, panel: &Panel, can_open: bool, showing_agent: bool) -> Rect {
    let mut line = Line::from(if panel.paused {
        widgets::chip("Agent paused", theme::BACKGROUND, theme::WARNING)
    } else if panel.monitoring.is_some() {
        widgets::chip("Scan pending", theme::BACKGROUND, theme::WARNING)
    } else {
        badge(&panel.status)
    });
    if can_open {
        let action = if panel.monitoring.is_some() || matches!(panel.status, Status::Pairing { .. }) {
            " Review "
        } else {
            " Info "
        };
        line.push_span(widgets::keycap("F6"));
        line.push_span(Span::styled(action, theme::text()));
        if panel.paused || showing_agent {
            line.push_span(widgets::keycap(if panel.paused { "F4" } else { "F10" }));
            line.push_span(Span::styled(
                if panel.paused { " Resume " } else { " Back " },
                theme::text(),
            ));
        }
    }
    if panel.pending_changes > 0 {
        let mut pending = Line::from(vec![
            widgets::keycap("F12"),
            Span::styled(
                format!(" Proposals ({}) ", panel.pending_changes),
                theme::bold(theme::WARNING),
            ),
        ]);
        if pending.width() + line.width() + stop_hint(&panel.status).width() <= usize::from(area.width) {
            pending.spans.extend(line.spans);
        }
        line = pending;
    }
    let stop = stop_hint(&panel.status);
    if line.width() + stop.width() > usize::from(area.width) && !stop.spans.is_empty() {
        line = stop;
    } else {
        line.spans.extend(stop.spans);
    }
    widgets::put_line_right(
        frame.buffer_mut(),
        area.x,
        area.right(),
        area.bottom().saturating_sub(1),
        &line,
    );
    Rect {
        width: area.width.saturating_sub(line.width() as u16 + 1),
        ..area
    }
}

/// A completed query can be hidden behind the operator's current pane.
/// Leave focus alone and reserve the existing pairing and revoke controls.
pub(super) fn paint_result_hint(frame: &mut Frame, area: Rect) {
    let line = Line::from(vec![
        Span::styled("Agent result ready ", theme::accent()),
        widgets::keycap("r"),
        Span::styled(" Show", theme::text()),
    ]);
    frame.render_widget(line, area);
}

fn review_lines(panel: &Panel) -> Vec<Line<'_>> {
    let mut lines = vec![
        Line::from(vec![
            Span::styled("Session ", theme::muted()),
            Span::styled(&panel.alias, theme::bright()),
        ]),
        Line::from(vec![
            Span::styled("Context ", theme::muted()),
            Span::styled(&panel.context, theme::bright()),
        ]),
        Line::from(vec![
            Span::styled("Access  ", theme::muted()),
            match panel.permission {
                rocketmq_tui_protocol::Permission::QueryOnly => Span::styled("Query only", theme::bold(theme::SUCCESS)),
                rocketmq_tui_protocol::Permission::ProposeChange => Span::styled(
                    if panel.proposal_trial() {
                        "Queries + proposal trial"
                    } else {
                        "Queries + topic proposals"
                    },
                    theme::bold(theme::WARNING),
                ),
            },
            Span::styled("   No writes", theme::text()),
        ]),
    ];
    // A trial grant also covers dangerous commands. Say so before approval,
    // not only in the README.
    if panel.permission == rocketmq_tui_protocol::Permission::ProposeChange && panel.proposal_trial() {
        lines.push(Line::from(vec![
            Span::styled("        ", theme::muted()),
            Span::styled(
                format!(
                    "Proposals include {} dangerous commands",
                    crate::agent::trial_dangerous_proposals()
                ),
                theme::bold(theme::DANGER),
            ),
        ]));
    }
    lines.push(Line::default());
    match &panel.status {
        Status::Pairing { short_code } => {
            lines.push(Line::from("Compare this code with your MCP host."));
            lines.push(Line::from(vec![
                Span::styled("Code    ", theme::muted()),
                widgets::chip(short_code, theme::BACKGROUND, theme::WARNING),
            ]));
            lines.push(Line::default());
            let mut actions = Line::from(vec![
                widgets::keycap("F7"),
                Span::styled(" Approve   ", theme::bright()),
                widgets::keycap("P"),
                Span::styled(" Toggle proposals   ", theme::text()),
            ]);
            actions.spans.extend(stop_hint(&panel.status).spans);
            lines.push(actions);
        }
        Status::Paired => {
            if let Some(review) = &panel.monitoring {
                let params = review.params;
                lines.extend([
                    Line::styled(
                        format!("Scan all consumer groups · e_{}", review.id),
                        theme::bold(theme::WARNING),
                    ),
                    Line::from(format!("Cluster {}", review.cluster.as_str())),
                    Line::from(format!(
                        "Lag only · {} rounds · {} ms between rounds",
                        params.round_count(),
                        params.round_interval_millis()
                    )),
                    Line::from(format!(
                        "Keep {} events · scans all groups each round",
                        params.max_events()
                    )),
                    Line::from("Approval starts this scan immediately."),
                    if review.paused {
                        Line::styled(
                            "Approval paused. Press F6 to review again.",
                            theme::bold(theme::WARNING),
                        )
                    } else {
                        Line::from("Pause typing for 0.5 s before approving.")
                    },
                    Line::default(),
                ]);
                let mut actions = Line::from(vec![
                    widgets::keycap(if review.paused { "F6" } else { "F7" }),
                    Span::styled(
                        if review.paused { " Review   " } else { " Approve   " },
                        theme::bright(),
                    ),
                    widgets::keycap("F9"),
                    Span::styled(" Reject   ", theme::text()),
                ]);
                actions.spans.extend(stop_hint(&panel.status).spans);
                lines.push(actions);
            } else {
                if panel.paused {
                    lines.push(Line::from("Queries paused. Close this panel and press F4 to resume."));
                }
                lines.push(stop_hint(&panel.status));
            }
        }
        Status::Listening => lines.push(Line::from("Waiting for a pairing request.")),
        Status::Disabled => lines.push(Line::from("Agent control is disabled.")),
    }
    lines
}

pub(super) fn paint_panel(frame: &mut Frame, area: Rect, panel: &Panel, view: &mut ViewCache) {
    if let Some(proposal) = &panel.proposal {
        return overlay::paint_proposal(frame, area, proposal, view);
    }
    let lines = review_lines(panel);
    let width = lines.iter().map(Line::width).max().unwrap_or_default();
    let rect = overlay::modal(area, (width as u16).max(44) + 4, lines.len() as u16 + 4, 1.0);
    let title = Line::from(vec![widgets::pane_title("Agent control", true), badge(&panel.status)]);
    let body = overlay::open(frame, rect, theme::CYAN, title, overlay::close_hint(), view);
    let buffer = frame.buffer_mut();

    // A clipped session or context can look like another valid target. Never
    // offer approval until the entire review fits in this frame.
    if width > usize::from(body.width) || lines.len() > usize::from(body.height) {
        widgets::put_line_centered(
            buffer,
            body,
            body.y + 1,
            &Line::from("Enlarge the terminal to see all details."),
        );
        widgets::put_line_centered(buffer, body, body.y + 3, &stop_hint(&panel.status));
        return;
    }
    let top = body.y + (body.height - lines.len() as u16) / 2;
    for (index, line) in lines.iter().enumerate() {
        widgets::put_line(buffer, body.x, top + index as u16, line, body.width);
    }
    view.agent_review_drawn = matches!(panel.status, Status::Pairing { .. });
    view.drawn_approval = panel.monitoring.as_ref().filter(|r| !r.paused).map(|r| r.id);
}

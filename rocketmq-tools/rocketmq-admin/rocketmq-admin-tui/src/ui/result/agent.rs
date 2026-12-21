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

//! Show the same aggregate that accompanies the result receipt. Use the actual
//! chart layout for the receipt, including when the table is the only visible view.

use ratatui::style::Style;
use ratatui::text::Line;
use rocketmq_tui_protocol::{ConsumerProgressSummary, QuerySummary, View};

use super::{broker_map, theme, ChartData, ResultLayout, ResultView};
use crate::agent::admission::{Drawn, Snapshot};
use crate::text::display_width;

pub(super) fn drawn(layout: ResultLayout, result: &ResultView) -> Option<Drawn> {
    let snapshot = result.agent_snapshot.as_ref()?;
    let view = match layout.visible_chart(result).map(|chart| &chart.data) {
        Some(ChartData::Brokers(_)) => View::BrokerMap,
        Some(ChartData::Queues(_)) => View::QueueLag,
        None => View::Table,
    };
    Some(Drawn {
        snapshot: snapshot.clone(),
        view,
    })
}

pub(super) fn footer(layout: ResultLayout, snapshot: &Snapshot) -> Option<Line<'static>> {
    let width = usize::from(layout.area.width.saturating_sub(2));
    let (label, style) = match snapshot.summary.as_ref() {
        QuerySummary::ClusterList(summary) => {
            let missing = format!("Missing stats {}", summary.missing_stats);
            let style = if summary.missing_stats == 0 {
                theme::muted()
            } else {
                theme::bold(theme::WARNING)
            };
            // The full broker map already labels both counts. Keep them available
            // in the compact map and raw table as well, without parsing cells.
            let label = if !layout.chart.is_empty() && layout.chart.width >= broker_map::ICON_WIDTH {
                format!(" {missing} ")
            } else {
                let brokers = if summary.brokers == 1 { "broker" } else { "brokers" };
                let instances = if summary.instances == 1 {
                    "instance"
                } else {
                    "instances"
                };
                format!(
                    " {} {brokers} · {} {instances} · {missing} ",
                    summary.brokers, summary.instances
                )
            };
            (label, style)
        }
        QuerySummary::ConsumerProgress(summary) => queue_label(summary, width),
        QuerySummary::TopicRoute(summary) => (
            format!(
                " Brokers {} · Read queues {} · Write queues {} ",
                summary.brokers, summary.read_queues, summary.write_queues
            ),
            theme::muted(),
        ),
        QuerySummary::TopicCluster(summary) => (format!(" Matching clusters {} ", summary.clusters), theme::muted()),
        // Diagnostic tables include their status and coverage above the evidence.
        QuerySummary::Doctor(_)
        | QuerySummary::DiagnoseLag(_)
        | QuerySummary::WatchLag(_)
        | QuerySummary::PlanOffset(_)
        | QuerySummary::InspectMessage(_) => return None,
        QuerySummary::Monitoring(summary) => (
            format!(
                " {} rounds · {} errors{} ",
                summary.rounds_completed,
                summary.error_count,
                if summary.truncated { " · truncated" } else { "" }
            ),
            theme::muted(),
        ),
    };
    (display_width(&label) <= width).then(|| Line::styled(label, style))
}

fn queue_label(summary: &ConsumerProgressSummary, width: usize) -> (String, Style) {
    if summary.no_rows {
        return (" No queues returned ".to_owned(), theme::muted());
    }
    let count = summary.queue_count;
    let unit = if count == 1 { "queue" } else { "queues" };
    let (Some(total), Some(peak), Some(queue)) = (&summary.diff_total, &summary.max_diff, &summary.max_diff_queue)
    else {
        return (
            format!(" {count} {unit} · Missing lag data "),
            theme::bold(theme::WARNING),
        );
    };
    // Drop optional context before shortening the labels. Never clip an identifier or number.
    let mut label = format!(" {count} {unit} · Total diff {total} · Max diff {peak} ");
    if display_width(&label) > width {
        label = format!(" {count} {unit} · Sum {total} · Max {peak} ");
    } else {
        let identity = format!("· {}/{}/Q{:02} ", queue.topic, queue.broker_name, queue.queue_id);
        if display_width(&label) + display_width(&identity) <= width {
            label.push_str(&identity);
        }
    }
    (label, theme::muted())
}

#[cfg(test)]
mod tests {
    use ratatui::backend::TestBackend;
    use ratatui::Terminal;
    use rocketmq_admin_core::client_adapter::services::consumer::ScopedConsumerProgressRow;

    use super::*;
    use crate::agent::projection::consumer_progress;
    use crate::result_view::ResultTone;
    use crate::state::{AppState, CommandExecutionState};
    use crate::test_support::screen;
    use crate::ui::ViewCache;

    #[test]
    fn empty_progress_paints_a_table_and_missing_lag_marks_the_selected_queue() {
        let row = ScopedConsumerProgressRow {
            topic: "T".into(),
            broker_name: "broker-a".into(),
            queue_id: 2,
            broker_offset: Some(32),
            consumer_offset: None,
            pull_offset: None,
            last_timestamp: 0,
        };
        for rows in [&[][..], &[row][..]] {
            let mut state = AppState::new(None);
            state.context_name = Some("local".into());
            state.execution = CommandExecutionState::Running {
                command_id: "consumer.progress".into(),
                execution_id: 1,
            };
            // A manual query in the same named context still needs the warning.
            assert!(super::super::target_warning(&state).is_some());
            state.begin_agent_result("east".to_owned().try_into().unwrap());
            state.execution = CommandExecutionState::Running {
                command_id: "consumer.progress".into(),
                execution_id: 2,
            };
            let (model, summary) = consumer_progress("Progress", "group", rows).unwrap();
            state.set_result(model, ResultTone::Normal);
            state.result_mut().unwrap().agent_snapshot = Some(Snapshot {
                local_id: 2,
                result_seq: 1,
                summary: QuerySummary::ConsumerProgress(summary).into(),
            });
            state.execution = CommandExecutionState::Succeeded {
                command_id: "consumer.progress".into(),
                execution_id: 2,
            };
            let mut cache = ViewCache::default();
            let mut terminal = Terminal::new(TestBackend::new(160, 48)).unwrap();
            terminal
                .draw(|frame| crate::ui::render(frame, &mut state, &mut cache))
                .unwrap();
            let text = screen(terminal.backend().buffer());
            assert!(!text.contains("Target unverified"));
            let actual = cache.drawn_query.unwrap().view;
            if rows.is_empty() {
                assert_eq!(actual, View::Table);
                assert!(
                    text.contains("No rows.") && text.contains("No queues returned"),
                    "{text}"
                );
            } else {
                assert_eq!(actual, View::QueueLag);
                assert!(text.contains("Diff —") && text.contains("Missing lag data"), "{text}");
                assert!(!text.contains("Diff 0"));
            }
        }
    }
}

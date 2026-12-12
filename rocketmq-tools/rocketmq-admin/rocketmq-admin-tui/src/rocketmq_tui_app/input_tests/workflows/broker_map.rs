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

use rocketmq_admin_core::client_adapter::services::cluster::ClusterListMode;
use rocketmq_admin_core::client_adapter::services::cluster::ClusterListQueryResult;
use rocketmq_admin_core::client_adapter::services::cluster::ClusterMoreStatsRow;

use super::*;

fn cluster_app(data: &ClusterListQueryResult) -> RocketmqTuiApp {
    completed(
        "cluster.list",
        CommandResultViewModel::cluster_list("Cluster List", data),
    )
}

#[test]
fn instance_click_selects_the_original_row_and_preserves_raw_details() {
    let mut app = cluster_app(&test_support::cluster_list());
    let wide = draw_sized(&mut app, 160, 48);
    let text = screen(wide.backend().buffer());
    for label in [
        "Broker map",
        "2 brokers  ·  3 instances",
        "DefaultCluster",
        "broker-a",
        "broker-b",
        "#0",
        "#1",
        "14,860",
        "13,120",
    ] {
        assert!(text.contains(label), "missing {label}");
    }
    let header = text.lines().find(|line| line.contains("In TPS")).unwrap();
    for label in ["Broker", "ID", "Address", "In TPS", "Out TPS", "State"] {
        assert!(header.contains(label));
    }
    assert!(!header.contains("Cluster") && !header.contains("Version"));
    assert!(text.contains('□') && !text.contains("cols 2-8/8"));
    let bar = locate(&wide, "■■");
    let buffer = wide.backend().buffer();
    assert_ne!(buffer[bar].fg, buffer[(bar.0 + 1, bar.1)].fg);
    assert!(text.contains("─┬─"));
    click(&mut app, bar);
    click(&mut app, bar);
    assert_eq!(app.state.overlay(), Overlay::None);
    let instance = locate(&wide, "#1");
    let (x, y) = locate(&wide, "broker-b");
    assert_eq!(app.view.target_at(x, y), Some(HitTarget::Result));
    click(&mut app, instance);
    click(&mut app, instance);
    assert_eq!(app.state.overlay(), Overlay::None);
    assert_eq!(app.state.result().unwrap().cursor(), 2);
    let selected = draw_sized(&mut app, 160, 48);
    click(&mut app, locate(&selected, "broker-a"));
    assert_eq!(app.state.result().unwrap().cursor(), 2);
    let zero = locate(&selected, "○ #0");
    assert_eq!(zero.1, instance.1);
    click(&mut app, zero);
    assert_eq!(app.state.result().unwrap().cursor(), 0);
    let selected = draw_sized(&mut app, 160, 48);
    click(&mut app, locate(&selected, "○ #0"));
    assert_eq!(app.state.result().unwrap().cursor(), 1);
    let selected = draw_sized(&mut app, 160, 48);
    let text = screen(selected.backend().buffer());
    assert!(text.lines().any(|line| line.contains("▸")
        && line.contains("192.0.2.20:10911")
        && line.contains("14,860")
        && line.contains("13,120")));
    press(&mut app, KeyCode::Enter);
    let fields = &app.state.detail().unwrap().fields;
    assert_eq!(fields[3].1, "192.0.2.20:10911");
    assert_eq!(fields[5].1, "14860.00(0,0ms)");
    assert_eq!(fields[6].1, "13120.00(0,0ms|0,0ms)");
}

#[test]
fn the_same_broker_and_id_in_another_cluster_have_distinct_targets() {
    let mut data = test_support::cluster_list();
    data.base_rows[0].cluster_name = "Orders".into();
    data.base_rows[0].broker_name = "broker-b".into();
    data.base_rows.swap(1, 2);
    let mut app = cluster_app(&data);
    let first = draw_sized(&mut app, 160, 48);
    assert!(!screen(first.backend().buffer()).contains("#1"));
    assert!(screen(first.backend().buffer()).contains("All clusters below"));
    let first_node = locate(&first, "#0");
    assert!(matches!(
        app.view.target_at(first_node.0, first_node.1),
        Some(HitTarget::ChartRow { row: 0, .. })
    ));
    press(&mut app, KeyCode::Down);
    let second = draw_sized(&mut app, 160, 48);
    let second_node = locate(&second, "#0");
    assert!(matches!(
        app.view.target_at(second_node.0, second_node.1),
        Some(HitTarget::ChartRow { row: 2, .. })
    ));
    click(&mut app, second_node);
    press(&mut app, KeyCode::Enter);
    let fields = &app.state.detail().unwrap().fields;
    assert_eq!(fields[0].1, "DefaultCluster");
    assert_eq!(fields[3].1, "192.0.2.20:10911");
}

#[test]
fn resizing_drops_icons_then_the_map_and_keeps_the_raw_row() {
    let mut app = cluster_app(&test_support::cluster_list());
    let wide = draw_sized(&mut app, 160, 48);
    assert_eq!(screen(wide.backend().buffer()).matches("▪ ━━").count(), 6);
    click(&mut app, locate(&wide, "192.0.2.20:10911"));
    press(&mut app, KeyCode::Char('z'));
    let compact = draw_sized(&mut app, 74, 19);
    let text = screen(compact.backend().buffer());
    assert!(!text.contains("▪ ━━"));
    assert!(text.contains("Broker map") && text.contains("▸ #0"));
    assert!(text.contains("14,860") && text.contains("13,120"));
    assert_eq!(app.view.result_rows, 4);
    for (width, height) in [(73, 19), (74, 18), (47, 12)] {
        let frame = draw_sized(&mut app, width, height);
        assert!(!screen(frame.backend().buffer()).contains("Broker map"));
        assert!(!app.view.chart_available);
    }
    let chart = draw_sized(&mut app, 160, 48);
    let node = locate(&chart, "▸ #0");
    press(&mut app, KeyCode::Char('v'));
    assert_eq!(app.view.target_at(node.0, node.1), None);
    let raw = draw_sized(&mut app, 160, 48);
    let text = screen(raw.backend().buffer());
    assert!(text.contains(" v  broker map") && text.contains("13120.00(0,0ms|0,0ms)"));
    assert!(!text.contains("Broker map"));
    press(&mut app, KeyCode::Char('v'));
    let restored = draw_sized(&mut app, 160, 48);
    assert!(screen(restored.backend().buffer()).contains("Broker map"));
    assert_eq!(app.state.result().unwrap().cursor(), 1);
}

#[test]
fn rates_share_a_scale_and_missing_values_do_not_imply_an_outage() {
    let mut data = test_support::cluster_list();
    for (row, (input, output)) in
        data.base_rows
            .iter_mut()
            .zip([(" 50 (a)(b)", "100"), ("0.00(,ms)", "100"), ("NaN", "-5")])
    {
        row.in_tps = input.into();
        row.out_tps = output.into();
        row.broker_active = false;
    }
    let mut app = cluster_app(&data);
    let chart = draw_sized(&mut app, 160, 48);
    let text = screen(chart.backend().buffer());
    let row = |address: &str| text.lines().find(|line| line.contains(address)).unwrap();
    let full = row("192.0.2.20:10911").matches('■').count();
    assert!(full > 2 && row("192.0.2.20:10911").contains(" 0 "));
    assert_eq!(row("192.0.2.10:10911").matches('■').count(), full + full.div_ceil(2));
    let missing = row("192.0.2.21:10911");
    assert_eq!(missing.matches('—').count(), 2);
    assert!(missing.contains("false") && !text.to_lowercase().contains("offline"));
    press(&mut app, KeyCode::End);
    press(&mut app, KeyCode::Enter);
    let fields = &app.state.detail().unwrap().fields;
    assert_eq!(fields[5].1, "NaN");
    assert_eq!(fields[6].1, "-5");
}

#[test]
fn empty_base_and_daily_statistics_stay_as_tables() {
    let mut data = test_support::cluster_list();
    data.mode = ClusterListMode::MoreStats;
    data.more_stats_rows.push(ClusterMoreStatsRow {
        cluster_name: "Orders".into(),
        broker_name: "broker-a".into(),
        in_total_yesterday: 1,
        out_total_yesterday: 2,
        in_total_today: 3,
        out_total_today: 4,
    });
    let mut daily = cluster_app(&data);
    data.mode = ClusterListMode::Base;
    data.base_rows.clear();
    let mut empty = cluster_app(&data);
    for (app, label) in [(&mut daily, "Out Yesterday"), (&mut empty, "No rows.")] {
        let frame = draw_sized(app, 160, 48);
        let text = screen(frame.backend().buffer());
        assert!(text.contains(label) && !text.contains("Broker map"));
        assert!(!app.view.chart_available && app.state.result().unwrap().chart().is_none());
    }
}

#[test]
fn large_maps_follow_the_selected_broker_and_instance_windows() {
    let mut data = test_support::cluster_list();
    data.base_rows.resize(10_000, data.base_rows[0].clone());
    for (index, row) in data.base_rows.iter_mut().enumerate() {
        row.broker_name = format!("broker-{:03}", index / 100);
        row.broker_id = (index % 100) as u64;
    }
    data.base_rows.last_mut().unwrap().broker_id = u64::MAX;
    let mut app = cluster_app(&data);
    let first = draw_sized(&mut app, 160, 48);
    let text = screen(first.backend().buffer());
    assert!(text.contains("/ 100 brokers") && !text.contains("broker-099"));
    let node = locate(&first, "▸ #0");
    mouse(&mut app, MouseEventKind::ScrollDown, node, KeyModifiers::NONE);
    let scrolled = draw_sized(&mut app, 160, 48);
    assert!(screen(scrolled.backend().buffer()).contains("▸ #3"));
    press(&mut app, KeyCode::End);
    let last = draw_sized(&mut app, 160, 48);
    let text = screen(last.backend().buffer());
    assert!(text.contains("broker-099") && text.contains("▸ #18446744073709551615"));
    let node = locate(&last, "#18446744073709551615");
    assert!(matches!(
        app.view.target_at(node.0, node.1),
        Some(HitTarget::ChartRow { row: 9999, .. })
    ));
}

#[test]
fn sixel_images_follow_the_visible_map_without_replaying_on_every_frame() {
    let mut app = cluster_app(&test_support::cluster_list());
    app.view.icons = crate::terminal::BrokerIcons::for_test();
    let mut terminal = Terminal::new(TestBackend::new(160, 48)).unwrap();
    let mut render = |app: &mut RocketmqTuiApp, width, height| {
        terminal.backend_mut().resize(width, height);
        let frame = terminal
            .draw(|frame| crate::ui::render(frame, &mut app.state, &mut app.view))
            .unwrap();
        assert!(!screen(frame.buffer).contains('\x1b'));
        let mut output = Vec::new();
        app.view.icons.flush(&mut output).unwrap();
        String::from_utf8(output).unwrap()
    };
    let images = render(&mut app, 160, 48);
    assert_eq!(images.matches("\x1bP0;0;0q").count(), 2);
    assert!(images.starts_with("\x1b7") && images.ends_with("\x1b8"));
    assert!(render(&mut app, 160, 48).is_empty());
    app.handle_event(&Event::Resize(80, 24));
    app.handle_event(&Event::Resize(160, 48));
    assert_eq!(render(&mut app, 160, 48), images);
    press(&mut app, KeyCode::Down);
    let changed = render(&mut app, 160, 48);
    assert_eq!(changed.matches("\x1bP0;0;0q").count(), 2);
    assert_ne!(changed, images);
    press(&mut app, KeyCode::Down);
    assert!(render(&mut app, 160, 48).is_empty(), "same broker");
    for (open, close) in [
        (KeyCode::Enter, KeyCode::Esc),
        (KeyCode::F(1), KeyCode::Esc),
        (KeyCode::Char('v'), KeyCode::Char('v')),
    ] {
        press(&mut app, open);
        assert!(render(&mut app, 160, 48).is_empty());
        press(&mut app, close);
        assert_eq!(render(&mut app, 160, 48), changed);
    }
    press(&mut app, KeyCode::Char('z'));
    assert!(!render(&mut app, 160, 48).is_empty());
    assert!(render(&mut app, 80, 24).is_empty());
    assert!(!render(&mut app, 160, 48).is_empty());
    ctrl(&mut app, 'l');
    assert!(render(&mut app, 160, 48).is_empty());
}

#[test]
fn grouped_rates_and_horizontal_navigation_preserve_the_raw_eight_columns() {
    let mut data = test_support::cluster_list();
    data.base_rows[1].in_tps = "1234.56(0,0ms)".into();
    data.base_rows[1].out_tps = "12.34".into();
    let mut app = cluster_app(&data);
    let frame = draw_sized(&mut app, 160, 48);
    let text = screen(frame.backend().buffer());
    assert!(text.contains("1,234.56") && text.contains("12.34"));
    press(&mut app, KeyCode::Char('v'));
    for _ in 0..7 {
        press(&mut app, KeyCode::Right);
    }
    let raw = draw_sized(&mut app, 160, 48);
    assert!(screen(raw.backend().buffer()).contains("cols 8-8/8"));
    press(&mut app, KeyCode::Char('v'));
    let map = draw_sized(&mut app, 160, 48);
    assert!(screen(map.backend().buffer()).contains("1,234.56"));
    press(&mut app, KeyCode::Right);
    let panned = draw_sized(&mut app, 160, 48);
    assert!(screen(panned.backend().buffer()).contains("cols 2-6/6"));
    press(&mut app, KeyCode::Char('v'));
    assert_eq!(app.state.result().unwrap().column(), 7);
}

#[test]
fn variation_selectors_cannot_push_a_label_past_its_slot() {
    let mut data = test_support::cluster_list();
    for (index, row) in data.base_rows.iter_mut().enumerate() {
        row.cluster_name = "#\u{fe0f}".repeat(40);
        row.broker_name = format!("{}-{index}", "#\u{fe0f}".repeat(40));
    }
    let mut app = cluster_app(&data);
    press(&mut app, KeyCode::Char('z'));
    for (width, height) in [(74, 19), (96, 28), (160, 48)] {
        let frame = draw_sized(&mut app, width, height);
        let node = locate(&frame, "▸ #0");
        assert!(matches!(
            app.view.target_at(node.0, node.1),
            Some(HitTarget::ChartRow { row: 0, .. })
        ));
    }
}

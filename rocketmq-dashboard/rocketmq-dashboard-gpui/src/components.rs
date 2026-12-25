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

//! Thin dashboard compositions around the official GPUI component library.

#[path = "components/app_shell.rs"]
pub mod app_shell;
pub(crate) mod choice;
#[path = "components/detail_host.rs"]
pub(crate) mod detail_host;
#[path = "components/dialog.rs"]
pub mod dialog;
pub(crate) mod endpoints;
pub(crate) mod figures;
pub(crate) mod focus_button;
pub(crate) mod form_dialog;
pub(crate) mod grid;
pub(crate) mod key_press;
#[path = "components/key_value.rs"]
pub mod key_value;
pub(crate) mod list_panel;
#[path = "components/metric_card.rs"]
pub mod metric_card;
pub(crate) mod outcome;
#[path = "components/page_header.rs"]
pub mod page_header;
pub(crate) mod protected_action;
pub(crate) mod quick_search;
#[path = "components/sidebar.rs"]
pub mod sidebar;
#[path = "components/states.rs"]
pub mod states;
#[path = "components/status_badge.rs"]
pub mod status_badge;
pub(crate) mod table_columns;
pub(crate) mod target_picker;
pub(crate) mod theme_toggle;
#[path = "components/toast.rs"]
pub mod toast;
#[path = "components/topbar.rs"]
pub mod topbar;
#[path = "components/topology_map.rs"]
pub(crate) mod topology_map;
#[path = "components/topology_panels.rs"]
pub(crate) mod topology_panels;
#[path = "components/topology_sphere.rs"]
pub(crate) mod topology_sphere;
#[path = "components/trend.rs"]
pub mod trend;

#[path = "components/topic_picker.rs"]
pub(crate) mod topic_picker;
#[path = "components/trace_timeline.rs"]
pub(crate) mod trace_timeline;

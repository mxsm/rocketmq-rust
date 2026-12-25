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

use rocketmq_dashboard_common::{MonitorRuleStatus, MonitorRuleView, MonitorRulesSnapshot};

use super::dashboard_store::ResourceSlot;

#[derive(Default)]
pub struct MonitorsStore {
    pub rules: ResourceSlot<MonitorRulesSnapshot>,
    pub visible: Vec<MonitorRuleView>,
    filter: String,
}

impl MonitorsStore {
    pub fn search(&mut self, keyword: &str) {
        self.filter = keyword.trim().to_lowercase();
        self.rebuild();
    }

    pub fn is_filtered(&self) -> bool {
        !self.filter.is_empty()
    }

    /// Rules of earlier versions that a person has to complete.
    pub fn incomplete(&self) -> usize {
        self.rules.state.value().map_or(0, |snapshot| {
            snapshot
                .rules
                .iter()
                .chain(&snapshot.unassigned)
                .filter(|rule| rule.status != MonitorRuleStatus::Ready)
                .count()
        })
    }

    pub fn rebuild(&mut self) {
        self.visible = self
            .rules
            .state
            .value()
            .map(|snapshot| {
                snapshot
                    .rules
                    .iter()
                    .chain(&snapshot.unassigned)
                    .filter(|rule| rule.consumer_group.to_lowercase().contains(&self.filter))
                    .cloned()
                    .collect()
            })
            .unwrap_or_default();
    }

    pub fn clear(&mut self) {
        self.rules.clear();
        self.visible.clear();
        self.filter.clear();
    }
}

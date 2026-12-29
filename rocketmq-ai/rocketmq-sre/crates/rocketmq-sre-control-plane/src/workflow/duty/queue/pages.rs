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

//! A page is an index into the frozen order, never an offset against live
//! data. Each populated group and the incident-only view have their own
//! sequence of handles over the same rows. No projection is duplicated.

use super::*;

#[derive(Debug, Deserialize, Serialize)]
pub(super) struct Tally {
    group: Group,
    carry_over: bool,
    total: u64,
    incidents: u64,
}

#[derive(Deserialize, Serialize)]
pub(super) struct FrozenItem {
    pub(super) item: QueueItem,
    // Internal only. Never disclose hidden IDs in the HTTP response.
    pub(super) revision: Option<Uuid>,
}

#[derive(Deserialize, Serialize)]
pub(super) struct Frozen {
    root: View,
    limit: Option<u32>,
    pub(super) observed_at: DateTime<Utc>,
    pub(super) expires_at: DateTime<Utc>,
    window_start: Option<DateTime<Utc>>,
    window_end: Option<DateTime<Utc>>,
    counts: Vec<Tally>,
    pub(super) rows: Vec<FrozenItem>,
    #[serde(skip)]
    bytes: usize,
}

type Partition = (Group, bool);

struct Route {
    view: View,
    partition: Option<Partition>,
    limit: usize,
    first: usize,
    pages: usize,
}

impl Route {
    fn end(&self) -> usize {
        self.first + self.pages
    }
}

pub(super) fn mismatch() -> ControlPlaneRequestFailure {
    ControlPlaneRequestFailure::conflict_code("duty_query_mismatch", "restart with the desired duty filters")
}

pub(super) fn token(raw: &str) -> Result<Uuid, ControlPlaneRequestFailure> {
    raw.strip_prefix("dq1.")
        .and_then(|value| Uuid::parse_str(value).ok())
        .filter(|id| format!("dq1.{id}") == raw)
        .ok_or_else(expired)
}

impl Frozen {
    pub(super) fn new(
        query: &QueueQuery,
        observed_at: DateTime<Utc>,
        window_start: Option<DateTime<Utc>>,
        window_end: Option<DateTime<Utc>>,
        counts: Vec<Tally>,
    ) -> Self {
        Self {
            root: query.view,
            limit: query.limit,
            observed_at,
            expires_at: observed_at + SNAPSHOT_TTL,
            window_start,
            window_end,
            counts,
            rows: Vec::new(),
            bytes: 0,
        }
    }

    pub(super) fn full(&self) -> bool {
        self.rows.len() >= MAX_ROWS
    }

    pub(super) fn push(
        &mut self,
        row: FrozenItem,
        retained_until: Option<DateTime<Utc>>,
    ) -> Result<bool, ControlPlaneRequestFailure> {
        // Reserve two root handles, then at most four handles per row
        // (all rows and one group, each for overview and incidents).
        if self.rows.is_empty() {
            self.bytes = serde_json::to_vec(self)
                .map_err(ControlPlaneRequestFailure::configuration_source)?
                .len()
                + 2 * 16;
        }
        let size = serde_json::to_vec(&row)
            .map_err(ControlPlaneRequestFailure::configuration_source)?
            .len();
        self.bytes += size + 1 + 4 * 16;
        if self.bytes > MAX_BYTES {
            return Ok(false);
        }
        // Never change an existing page when evidence ages out. Require a
        // new snapshot instead of silently switching versions on replay.
        let valid_until = row.item.diagnosis_summary.as_ref().and_then(|s| s.valid_until);
        if let Some(until) = valid_until.filter(|until| *until >= self.observed_at) {
            self.expires_at = self.expires_at.min(until);
        }
        if let Some(until) = retained_until {
            self.expires_at = self.expires_at.min(until);
        }
        self.rows.push(row);
        Ok(true)
    }

    fn matching(&self, view: View, partition: Option<Partition>) -> impl Iterator<Item = &QueueItem> {
        self.rows.iter().map(|row| &row.item).filter(move |item| {
            (view == View::Overview || item.kind == "incident")
                && partition.is_none_or(|p| (item.group, item.carry_over) == p)
        })
    }

    fn routes(&self) -> Vec<Route> {
        let mut routes = Vec::new();
        let mut first = 0;
        for view in [View::Overview, View::Incidents] {
            if view == View::Overview && self.root == View::Incidents {
                continue;
            }
            let limit = self.limit.unwrap_or_else(|| view.default_limit()) as usize;
            let groups = self.counts.iter().map(|c| Some((c.group, c.carry_over)));
            for partition in std::iter::once(None).chain(groups) {
                let count = self.matching(view, partition).count();
                if partition.is_some() && count == 0 {
                    continue;
                }
                let pages = count.div_ceil(limit).max(1);
                routes.push(Route {
                    view,
                    partition,
                    limit,
                    first,
                    pages,
                });
                first += pages;
            }
        }
        routes
    }

    // Compare only the publicly visible projection in this route. The
    // clock, moving window edges, internal revision IDs and other groups
    // cannot by themselves make the indicator change.
    pub(super) fn has_updates(&self, index: usize, current: &Self) -> Result<bool, ControlPlaneRequestFailure> {
        let route = self
            .routes()
            .into_iter()
            .find(|r| (r.first..r.end()).contains(&index))
            .ok_or_else(expired)?;
        let counts = |snapshot: &Self| {
            snapshot
                .counts
                .iter()
                .filter_map(|c| {
                    let total = match route.view {
                        View::Overview => c.total,
                        View::Incidents => c.incidents,
                    };
                    let key = (c.group, c.carry_over);
                    (total > 0 && route.partition.is_none_or(|p| p == key)).then_some((key, total))
                })
                .collect::<Vec<_>>()
        };
        Ok(counts(self) != counts(current)
            || !self
                .matching(route.view, route.partition)
                .eq(current.matching(route.view, route.partition)))
    }

    pub(super) fn source_query(&self, query: &QueueQuery) -> QueueQuery {
        QueueQuery {
            view: self.root,
            limit: self.limit,
            cursor: None,
            compare: false,
            ..query.clone()
        }
    }

    pub(super) fn handles(&self) -> Vec<Uuid> {
        let count = self.routes().last().map_or(0, Route::end);
        (0..count).map(|_| Uuid::new_v4()).collect()
    }

    pub(super) fn page(
        &self,
        query: &QueueQuery,
        handles: &[Uuid],
        index: usize,
    ) -> Result<QueuePage, ControlPlaneRequestFailure> {
        let cursor = |n: usize| handles.get(n).map(|uuid| format!("dq1.{uuid}"));
        let routes = self.routes();
        let route = routes
            .iter()
            .find(|r| (r.first..r.end()).contains(&index))
            .ok_or_else(expired)?;
        if query.view != route.view || query.limit.is_some_and(|limit| limit as usize != route.limit) {
            return Err(mismatch());
        }
        let start_of = |view, partition| {
            routes
                .iter()
                .find(|r| r.view == view && r.partition == partition)
                .and_then(|r| cursor(r.first))
        };
        let counts: Vec<_> = self
            .counts
            .iter()
            .filter_map(|c| {
                let total = match route.view {
                    View::Overview => c.total,
                    View::Incidents => c.incidents,
                };
                (total > 0).then(|| Count {
                    group: c.group,
                    carry_over: c.carry_over,
                    total,
                    first_cursor: start_of(route.view, Some((c.group, c.carry_over))),
                })
            })
            .collect();
        let partial = counts.iter().map(|c| c.total).sum::<u64>() > self.matching(route.view, None).count() as u64;
        let items = self
            .matching(route.view, route.partition)
            .skip((index - route.first) * route.limit)
            .take(route.limit)
            .cloned()
            .collect();
        Ok(QueuePage {
            schema_version: "rocketmq-sre.duty-queue.v1",
            cluster_id: query.cluster_id,
            view: route.view,
            mode: query.mode,
            history: query.history,
            observed_at: self.observed_at,
            expires_at: self.expires_at,
            window_start: self.window_start,
            window_end: self.window_end,
            counts,
            items,
            first_cursor: cursor(route.first).ok_or_else(expired)?,
            incidents_cursor: start_of(View::Incidents, None).ok_or_else(expired)?,
            next_cursor: if index + 1 < route.end() {
                Some(cursor(index + 1).ok_or_else(expired)?)
            } else {
                None
            },
            partial,
            has_updates: None,
            warnings: if partial {
                vec!["duty_snapshot_truncated_narrow_filters"]
            } else {
                Vec::new()
            },
        })
    }
}

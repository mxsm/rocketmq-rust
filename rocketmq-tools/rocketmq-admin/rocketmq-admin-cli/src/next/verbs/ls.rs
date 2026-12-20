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

//! Per-kind inventory, strict filtering and a scoped follow-up.

use super::{brokers, clients, groups, queues, topics};
use crate::next::columns::Kind;
use crate::next::filter::Plan;
use crate::next::reads::{Error, Reads, Scope};
use crate::next::render::{Cell, Report};

pub(in crate::next) async fn run(
    reads: &mut dyn Reads,
    scope: &mut Scope,
    kind: Kind,
    plan: &Plan,
    group: Option<&str>,
) -> Result<Report, Error> {
    let scoped = || group.ok_or(Error::Usage("Select a group with --on group/<name>."));
    let mut report = match kind {
        Kind::Ops => return Err(Error::Usage("The operation log is local.")),
        Kind::Groups => groups::list(reads, scope, plan).await?,
        Kind::Topics => topics::list(reads, scope, plan).await?,
        Kind::Brokers => brokers::list(reads, scope, plan).await?,
        Kind::Clients => clients::list(reads, scope, scoped()?).await?,
        Kind::Queues => queues::list(reads, scope, plan, scoped()?).await?,
    };
    report.select(plan)?;
    if kind == Kind::Queues && !scope.truncated && growing(&report) {
        report.next(vec!["why".into(), format!("group/{}", scoped()?)]);
    } else if let Some(row) = report.rows.iter().find(|row| !row.is_unread()) {
        let mut args = vec!["get".to_owned(), row.address.clone()];
        if kind == Kind::Clients {
            args.extend(["--on".to_owned(), format!("group/{}", scoped()?)]);
        }
        report.next(args);
    }
    Ok(report)
}

fn growing(report: &Report) -> bool {
    !report.has_unknown()
        && report
            .rows
            .iter()
            .any(|row| matches!(row.fields.get("growth"), Some(Cell::Integer(n)) if *n > 0))
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::next::render::Record;

    #[test]
    fn only_positive_growth_in_a_complete_selection_leads_to_diagnosis() {
        let mut report = Report::default();
        assert!(!growing(&report));
        for n in [-7, 0, 1] {
            let mut row = Record::new("queue/orders@a:0");
            row.set("growth", n as i64);
            report.push(row);
            assert_eq!(growing(&report), n > 0);
        }
        report.truncated = true;
        assert!(!growing(&report));
        report.truncated = false;
        let mut partial = Record::new("queue/orders@b:0");
        partial.set("growth", Cell::Unknown);
        report.push(partial);
        assert!(!growing(&report));
    }
}

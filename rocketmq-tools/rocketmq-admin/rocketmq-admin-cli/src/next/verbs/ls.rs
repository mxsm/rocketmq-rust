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

//! Per-kind inventory, strict filtering, and a pasteable link to the first row.

use super::{brokers, clients, groups, queues, topics};
use crate::next::columns::Kind;
use crate::next::filter::Plan;
use crate::next::reads::{Error, Reads, Scope};
use crate::next::render::Report;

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
    if let Some(row) = report.rows.first() {
        let mut args = vec!["get".to_owned(), row.address.clone()];
        if kind == Kind::Clients {
            args.extend(["--on".to_owned(), format!("group/{}", scoped()?)]);
        }
        report.next(args);
    }
    Ok(report)
}

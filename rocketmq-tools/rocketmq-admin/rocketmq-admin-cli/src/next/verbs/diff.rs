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

//! Compare two observations through the ordinary read-only session traits.
//! The input syntax is explicit so a missing file can never select a context.

pub(in crate::next) mod group;
mod model;
mod output;
mod source;
#[cfg(test)]
mod tests;

use std::collections::BTreeMap;

use clap::Args;
use rocketmq_runtime::RuntimeConfig;

use self::model::{Comparison, Fields};
use self::source::{Input, Source};
use super::get;
use crate::next::Address;
use crate::next::address::Object;
use crate::next::filter::DEFAULT_MAX_CALLS;
use crate::next::reads::{Error, Reads, Scope};
use crate::next::render::{self, Format, Identity};
use crate::next::target::TargetOptions;
use crate::rocketmq_cli::{with_local_runtime, with_preview_client};

const RUNTIME: Error = Error::Unavailable("Comparison runtime unavailable.");

#[derive(Args)]
pub(in crate::next) struct Diff {
    /// Compare the fields of one get address. A prefix selects the right context.
    address: Address,
    /// Left side: live, context:NAME, NAME: or a recording path with optional @TIME.
    #[arg(long, value_name = "SOURCE")]
    from: String,
    /// Right side, using the same source syntax. Defaults to live.
    #[arg(long, value_name = "SOURCE", conflicts_with = "at")]
    to: Option<String>,
    /// Select a recording on the right, even for a file called live.
    #[arg(long, value_name = "RECORDING[@TIME]")]
    at: Option<String>,
    /// Maximum total read calls for the two endpoints.
    #[arg(long, value_name = "N", default_value_t = DEFAULT_MAX_CALLS)]
    max_calls: usize,
    /// Render the comparison as a table or one JSON document.
    #[arg(long, value_enum, default_value = "table")]
    pub(in crate::next) output: Format,
    #[command(flatten)]
    target: TargetOptions,
}

struct Observation {
    identity: Identity,
    // Kept only to verify a common history. Endpoint addresses are not rendered.
    masters: BTreeMap<String, String>,
    single_round: bool,
    recorded: bool,
    time: i64,
    fields: Fields,
    truncated: bool,
}

impl Observation {
    fn same_cluster(&self, other: &Self) -> bool {
        self.identity.cluster == other.identity.cluster
            && self.masters == other.masters
            && !matches!((&self.identity.context,&other.identity.context),(Some(a),Some(b)) if a!=b)
    }
}

struct ResultSet {
    left: Observation,
    right: Observation,
    changes: Comparison,
}

impl Diff {
    pub(in crate::next) fn run(&self, runtime: RuntimeConfig) -> Result<i32, Error> {
        match self.compare(runtime) {
            Ok(result) => output::write(self, result),
            Err(error @ (Error::Missing(_) | Error::Unavailable(_) | Error::NotRecorded(_))) => Ok(render::failure(
                "diff",
                self.output,
                70,
                format!("cannot compare: {error}"),
            )),
            Err(error) => Err(error),
        }
    }

    fn compare(&self, runtime: RuntimeConfig) -> Result<ResultSet, Error> {
        get::validate(&self.address, None)?;
        if self.max_calls == 0 {
            return Err(Error::Budget);
        }
        let left = Source::parse(&self.from)?;
        let right = match &self.at {
            Some(value) => Source::Recording(crate::next::recording::time::At::parse(value)?),
            None => Source::parse(self.to.as_deref().unwrap_or("live"))?,
        };
        self.target
            .check_diff(
                matches!(left, Source::Live) || matches!(right, Source::Live),
                matches!(left, Source::Named(_)) || matches!(right, Source::Named(_)),
            )
            .map_err(Error::Target)?;
        let from = left.resolve(&self.target, None)?;
        let to = right.resolve(&self.target, Some(&self.address))?;
        if matches!((&from, &to), (Input::Recording(_), Input::Recording(_))) {
            with_local_runtime(runtime, |service| async move {
                source::compare(self, &service, None, from, to).await
            })
        } else {
            with_preview_client(runtime, |client| async move {
                source::compare(self, client.service_context(), Some(&client), from, to).await
            })
        }
        .map_err(|_| RUNTIME)?
    }

    /// An object confirmed as absent is an observation like any other. A read
    /// that failed is not, and stays an error.
    async fn observe(&self, reads: &mut dyn Reads, scope: &mut Scope) -> Result<Fields, Error> {
        match self.present(reads, scope).await {
            Err(Error::Missing(reason)) => Ok(Fields::absent(reason)),
            result => result,
        }
    }

    async fn present(&self, reads: &mut dyn Reads, scope: &mut Scope) -> Result<Fields, Error> {
        let mut fields = match self.address.object() {
            Object::Group(name) => {
                Fields::from_rows(group::observe(reads, scope, name, self.address.has_facet()).await?)
            }
            Object::Topic(name) => Fields::from_rows(get::topic_rows(reads, scope, name).await?),
            _ => {
                let report = get::run(reads, scope, &self.address, None).await?;
                let incomplete = report.has_unknown();
                let mut fields = Fields::from_rows(report.rows);
                if incomplete {
                    fields.incomplete();
                }
                fields
            }
        };
        if scope.truncated {
            fields.incomplete();
        }
        Ok(fields)
    }
}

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

//! Show the scope of the full replacement before asking for confirmation.
//! Omit the original filter, remote operator ID and credential material.

use std::fmt::{self, Write};

use chrono::{DateTime, SecondsFormat, Utc};
use serde::Serialize;
use serde_json::json;

use super::{Change, Error, Execution, NamedContext, Outcome, Recorded, Review};
use crate::next::render::{self, Format, Identity, Report};
use crate::next::target::write_result;

const NOTICE: &str = "Temporarily replace the whole filter. The prefix includes child modules. \
    Unmatched targets use info until the Broker restores its startup filter. \
    Coordinate writers because the active check and write are separate.";

#[derive(Serialize)]
#[serde(rename_all = "camelCase")]
struct Description<'a> {
    object: &'a str,
    field: &'static str,
    logger: &'a str,
    current: Option<&'static str>,
    level: &'static str,
    ttl_seconds: u32,
    digest: &'a str,
    undo: &'static str,
    notice: &'static str,
}

#[derive(Serialize)]
#[serde(rename_all = "camelCase")]
pub(super) struct Preview<'a> {
    #[serde(skip)]
    scope: Identity,
    #[serde(flatten)]
    change: Description<'a>,
    apply_available: bool,
    reason: Option<String>,
}

impl fmt::Display for Preview<'_> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        let change = &self.change;
        writeln!(
            f,
            "PLAN  {}  {}  cluster {}  nothing has been written",
            change.digest,
            self.scope.context.as_deref().unwrap_or_default(),
            self.scope.cluster
        )?;
        writeln!(
            f,
            "  {}  {}  {} -> {} for {}s",
            change.object,
            change.logger,
            change.current.unwrap_or("unknown"),
            change.level,
            change.ttl_seconds
        )?;
        writeln!(f, "  Filter  info,{}={}", change.logger, change.level)?;
        writeln!(f, "  {}", change.notice)?;
        if let Some(reason) = &self.reason {
            writeln!(f, "BLOCKED  {reason}")?;
        }
        Ok(())
    }
}

impl<'a> Preview<'a> {
    pub(super) fn new(change: &'a Change<'_>, review: &'a Review, context: &NamedContext) -> Self {
        let reason = review.blocker().map(|error| error.to_string()).or_else(|| {
            std::env::var_os("ROCKETMQ_ADMIN_CEILING").map(|_| "The read ceiling prevents applying changes.".to_owned())
        });
        Self {
            scope: Identity {
                context: Some(context.name().to_owned()),
                cluster: context.request().cluster().to_owned(),
                registered: true,
            },
            change: Description {
                object: &review.plan.review.object,
                field: "log-level",
                logger: change.requested.logger(),
                current: review.state.current.map(|level| level.as_filter_value()),
                level: change.requested.level().as_filter_value(),
                ttl_seconds: change.requested.ttl_seconds(),
                digest: &review.plan.digest()[..6],
                undo: "unavailable",
                notice: NOTICE,
            },
            apply_available: reason.is_none(),
            reason,
        }
    }

    pub(super) fn render(&self, format: Format) -> Result<i32, Error> {
        let text = match format {
            Format::Table => self.to_string(),
            Format::Json => render::poll("set", "complete", 0, Some(&self.scope), &Report::default(), self)?,
        };
        Ok(write_result(&text, 0))
    }

    pub(super) fn cancelled(&self, format: Format) -> Result<i32, Error> {
        let text = match format {
            Format::Table => "Cancelled. Nothing has been written.\n".to_owned(),
            Format::Json => render::poll(
                "set",
                "cancelled",
                130,
                Some(&self.scope),
                &Report::default(),
                json!({"object":self.change.object, "digest":self.change.digest}),
            )?,
        };
        Ok(write_result(&text, 130))
    }

    pub(super) fn applied(&self, format: Format, record: Recorded<Execution>, clean: bool) -> Result<i32, Error> {
        let result = &record.output;
        let denied = matches!(result.error, Some(Error::Permission(_)));
        let code = if denied {
            77
        } else if result.outcome == Outcome::Verified && record.saved && clean {
            0
        } else {
            70
        };
        let reason = result.error.as_ref().map(ToString::to_string);
        let text = match format {
            Format::Table => {
                let mut text = format!("{}  op/{}  {}\n", self.change.object, record.id, result.outcome.label());
                if let Some(millis) = result.expiry
                    && let Some(time) = i64::try_from(millis)
                        .ok()
                        .and_then(DateTime::<Utc>::from_timestamp_millis)
                {
                    let _ = writeln!(
                        text,
                        "  Broker restores its startup filter at {} ({millis} ms).",
                        time.to_rfc3339_opts(SecondsFormat::Millis, true)
                    );
                }
                if let Some(reason) = reason {
                    let _ = writeln!(text, "STOPPED  {reason}");
                }
                if !record.saved {
                    text.push_str("WARNING  Result not saved reliably. Check the Broker before retrying.\n");
                }
                if !clean {
                    text.push_str("WARNING  The runtime did not shut down cleanly.\n");
                }
                text
            }
            Format::Json => {
                let mut report = Report::default();
                if result.outcome == Outcome::Unknown {
                    report.unresolved(
                        self.change.object,
                        "The temporary log filter could not be verified.".into(),
                    );
                }
                let data = Receipt {
                    change: &self.change,
                    operation_id: &record.id,
                    result: result.outcome.label(),
                    expires_at_millis: result.expiry.map(|v| v.to_string()),
                    reason: reason.as_deref(),
                    receipt_saved: record.saved,
                    shutdown_clean: clean,
                };
                if denied {
                    return Ok(render::denied_change(
                        &self.scope,
                        &data,
                        reason.as_deref().unwrap_or(super::DENIED),
                    ));
                }
                let status = if code == 0 { "complete" } else { "partial" };
                render::poll("set", status, code, Some(&self.scope), &report, data)?
            }
        };
        Ok(write_result(&text, code))
    }
}

#[derive(Serialize)]
#[serde(rename_all = "camelCase")]
struct Receipt<'a> {
    #[serde(flatten)]
    change: &'a Description<'a>,
    operation_id: &'a str,
    result: &'static str,
    expires_at_millis: Option<String>,
    reason: Option<&'a str>,
    receipt_saved: bool,
    shutdown_clean: bool,
}

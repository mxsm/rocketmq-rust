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

//! Local listing and explicit pruning never resolve a target. A missing
//! receipt is the only reason to read live state and never gets "repaired".

use std::fmt::Write;
use std::num::NonZeroU32;

use chrono::Days;
use rocketmq_admin_core::named_context::NamedContext;
use rocketmq_admin_core::read_client_adapter::offset_plan::OffsetPositions;
use rocketmq_runtime::RuntimeConfig;
use serde_json::json;

use super::*;
use crate::next::Address;
use crate::next::address::Object;
use crate::next::filter;
use crate::next::plan::operation::Action;
use crate::next::plan::{Plan, Value};
use crate::next::query::Options;
use crate::next::render::{self, Cell, Format, Identity, Record, Report};
use crate::next::target::{Target, write_result};
use crate::rocketmq_cli::{with_local_runtime, with_preview_client};

mod history;
mod offset;

#[derive(clap::Subcommand)]
pub(in crate::next) enum Run {
    /// Delete local operation records older than the retention period.
    CleanOps {
        /// Private contexts.toml path. The operation log is in the adjacent ops directory.
        #[arg(long, value_name = "PATH")]
        context_file: Option<PathBuf>,
        /// Keep entries for this many days from the intent.
        #[arg(long, value_name = "N", default_value = "90")]
        keep_days: NonZeroU32,
        #[arg(long, value_enum, default_value = "table")]
        output: Format,
    },
}

fn local<T: Send + 'static>(
    runtime: RuntimeConfig,
    job: impl FnOnce() -> Result<T, Error> + Send + 'static,
) -> Result<T, QueryError> {
    with_local_runtime(runtime, |service| async move {
        service.storage_io().spawn_io("admin-operations", job).await
    })
    .map_err(|_| Error::Storage)?
    .map_err(|_| Error::Storage)?
    .map_err(Into::into)
}

impl Run {
    pub(in crate::next) fn output(&self) -> Format {
        match self {
            Self::CleanOps { output, .. } => *output,
        }
    }

    pub(in crate::next) fn run(&self, runtime: RuntimeConfig) -> Result<i32, QueryError> {
        let Self::CleanOps {
            context_file,
            keep_days,
            output,
        } = self;
        let path = context_path(context_file.as_deref())?;
        let cutoff = Utc::now()
            .checked_sub_days(Days::new(keep_days.get().into()))
            .ok_or(QueryError::Usage("Retention is out of range."))?;
        let removed = local(runtime, move || clean(&path, cutoff))?;
        Ok(match output {
            Format::Table => write_result(
                &format!("Removed {removed} local operation(s) older than {keep_days} days.\n"),
                0,
            ),
            Format::Json => render::local("run", json!({"removed":removed, "keepDays":keep_days.get()})),
        })
    }
}

fn selector(address: &Address) -> Result<String, QueryError> {
    if address.facet().is_none_or(|facet| facet == "config") {
        match address.object() {
            Object::Topic(_) | Object::Group(_) | Object::Cluster(_) => return Ok(address.object().to_string()),
            Object::Broker { id: Some(id), .. } if *id != 0 => return Ok(address.object().to_string()),
            Object::Broker {
                name,
                id: None | Some(0),
            } => return Ok(format!("broker/{name}/config")),
            _ => {}
        }
    }
    Err(QueryError::Usage("Scope ls ops to a Topic, group, cluster or Broker."))
}

impl Entry {
    fn log_level_fields(&self, row: &mut Record) {
        let Some(change) = self.intent.plan.log_level_action() else {
            return;
        };
        row.set("runtime_only", true);
        row.set("field", "log-level");
        row.set("logger", change.logger.as_str());
        row.set(
            "before",
            change
                .current
                .map_or(Cell::Null, |level| level.as_filter_value().into()),
        );
        row.set("level", change.level.as_filter_value());
        row.set("ttl_seconds", change.ttl_seconds);
        if let Some(expiry) = self.log_level_expiry() {
            row.set("expires_at_millis", expiry.timestamp_millis());
            row.set(
                "expires_at",
                expiry.to_rfc3339_opts(chrono::SecondsFormat::Millis, true),
            );
        }
    }

    pub(super) fn summary(&self, short: &str) -> Record {
        let review = &self.intent.plan.review;
        let mut row = Record::new(format!("op/{short}"));
        row.set("context", review.environment.as_str());
        row.set("cluster", review.cluster.as_str());
        row.set("started", self.intent.started.to_rfc3339());
        row.set("object", review.object.as_str());
        row.set("brokers", review.brokers.len() as u64);
        // Keep implicit per-Broker defaults attached to their actual scope.
        let mut groups = BTreeMap::<String, Vec<&str>>::new();
        for (name, change) in &review.brokers {
            let fields = change
                .fields
                .iter()
                .map(|(key, value)| format!("{key}={}", value.target))
                .collect::<Vec<_>>()
                .join(" ");
            groups.entry(fields).or_default().push(name);
        }
        let mut summary = groups
            .into_iter()
            .map(|(fields, names)| format!("{fields} on {}", names.join(",")))
            .collect::<Vec<_>>()
            .join(" / ");
        if let Some(topic) = &review.mode_topic {
            let _ = write!(summary, " for topic/{topic}");
        }
        if let Some(change) = self.intent.plan.offset_action() {
            let origin = change.source.as_ref().map(|id| format!("op/{id}"));
            let value = origin.as_ref().or(change.requested.as_ref()).map_or("", String::as_str);
            summary = format!("offset={value} for topic/{}{}", change.topic, summary);
        }
        if let Some(change) = self.intent.plan.log_level_action() {
            self.log_level_fields(&mut row);
            summary = format!(
                "log-level={} for {} on {} for {}s",
                change.level.as_filter_value(),
                change.logger,
                change.broker,
                change.ttl_seconds
            );
            if let Some(expiry) = row.fields.get("expires_at") {
                let _ = write!(summary, " expires {expiry}");
            }
        }
        if let Some(action) = &review.action {
            summary = format!("{} {}", action.label(), summary.trim_start());
            row.set("action", action.label());
            row.set("undo", review.undo.label());
        }
        row.set("change", summary);
        row.set("result", self.status());
        row.set("note", self.intent.note.as_deref().unwrap_or_default());
        row
    }
}

pub(in crate::next) fn list(
    runtime: RuntimeConfig,
    options: &Options,
    on: Option<&Address>,
    plan: &filter::Plan,
) -> Result<i32, QueryError> {
    let explicit_file = options.log_file()?;
    let file = context_path(explicit_file)?;
    let environment = on.and_then(Address::environment).map(str::to_owned);
    let scoped_group = environment.is_some() && on.is_some_and(|address| matches!(address.object(), Object::Group(_)));
    let whole_broker = on.is_some_and(|address| !address.has_facet());
    let object = on.map(selector).transpose()?;
    let entries = local(runtime, move || {
        let storage = Storage::open(&file, Access::Inspect)?;
        let ids = storage.ids()?;
        // Context files in the same directory share a journal. Listing stays
        // local and usable even if the original registration has changed.
        let context = environment
            .as_deref()
            .filter(|_| scoped_group)
            .and_then(|name| NamedContext::load(name, Some(&file)).ok());
        let mut rows = Vec::new();
        for (index, id) in ids.iter().enumerate() {
            let entry = Entry::read(&storage, id)?;
            let review = &entry.intent.plan.review;
            if environment.as_ref().is_none_or(|name| name == &review.environment)
                && object.as_ref().is_none_or(|key| {
                    key == &review.object
                        || (key.strip_suffix("/config") == Some(&review.object)
                            && (matches!(review.action, Some(Action::Run { .. }))
                                || (whole_broker && entry.intent.plan.log_level_action().is_some())))
                })
            {
                let pinned = context.as_ref().is_some_and(|ctx| entry.intent.plan.matches(ctx));
                rows.push(history::Row::new(entry, prefix(&ids, index), pinned));
            }
        }
        Ok(rows)
    })?;
    let total = entries.len();
    let (rows, hint) = history::select(entries, plan, explicit_file)?;
    Ok(match options.output {
        Format::Json => render::local_with_hint(
            "ls",
            json!({"rows":rows, "matched":rows.len(), "unmatched":total-rows.len()}),
            hint,
        ),
        Format::Table => {
            let mut text = String::from("OPERATION  STARTED  CONTEXT:OBJECT  CLUSTER  CHANGE  RESULT  NOTE\n");
            for row in &rows {
                let fields = &row.fields;
                let _ = writeln!(
                    text,
                    "{}  {}  {}:{}  {}  {}  {}  {}",
                    row.address,
                    fields["started"],
                    fields["context"],
                    fields["object"],
                    fields["cluster"],
                    fields["change"],
                    fields["result"],
                    fields["note"]
                );
            }
            let _ = writeln!(text, "{} matched, {} unmatched", rows.len(), total - rows.len());
            if let Some(hint) = hint {
                hint.write_next(&mut text);
            }
            write_result(&text, 0)
        }
    })
}

/// Read the exact durable pair together. A lone intent or a later read of
/// the desired value cannot prove this operator performed the change.
pub(in crate::next) fn for_undo(
    runtime: RuntimeConfig,
    file: PathBuf,
    input: String,
) -> Result<(String, RecordedPlan, Results, Vec<OffsetResetTargetReport>), QueryError> {
    let entry = local(runtime, move || {
        let storage = Storage::open(&file, Access::Inspect)?;
        let ids = storage.ids()?;
        let index = resolve(&ids, &input)?;
        Entry::read(&storage, &ids[index])
    })?;
    let receipt = entry.result.ok_or(QueryError::Unavailable(
        "No verified receipt. Inspect the interrupted operation with get op/ID.",
    ))?;
    if entry.intent.plan.log_level_action().is_some() {
        return Err(QueryError::Usage(
            "Temporary log levels expire on the Broker. Undo is unavailable.",
        ));
    }
    Ok((entry.intent.id, entry.intent.plan, receipt.brokers, receipt.queues))
}

pub(in crate::next) fn get(runtime: RuntimeConfig, options: &Options, input: &str) -> Result<i32, QueryError> {
    let file = context_path(options.log_file()?)?;
    let input = input.to_owned();
    let (entry, address, target) = local(runtime.clone(), move || {
        let storage = Storage::open(&file, Access::Inspect)?;
        let ids = storage.ids()?;
        let index = resolve(&ids, &input)?;
        let entry = Entry::read(&storage, &ids[index])?;
        let target = if entry.result.is_none()
            && !matches!(
                entry.intent.plan.review.action,
                Some(Action::Run { .. } | Action::LogLevel(_))
            ) {
            let saved = &entry.intent.plan;
            NamedContext::load(&saved.review.environment, Some(&file))
                .ok()
                .filter(|ctx| saved.matches(ctx))
                .map(Target::Registered)
        } else {
            None
        };
        Ok((entry, format!("op/{}", prefix(&ids, index)), target))
    })?;
    let mut positions = None;
    let observed = if let (Some(target), Some(action)) = (&target, entry.intent.plan.offset_action()) {
        positions = offset::observe(runtime, target, action, options.max_calls)?;
        None
    } else if let Some(target) = target {
        let request = entry.intent.plan.request().ok_or(Error::Corrupt)?;
        match with_preview_client(runtime, |client| {
            Plan::preview(client, &target, &request, options.max_calls)
        }) {
            Ok(Ok(now)) => Some(now),
            Ok(Err(QueryError::Budget)) => return Err(QueryError::Budget),
            // Missing credentials, a changed inventory and unreachable peers
            // must not erase the original intent or imply a successful change.
            Err(_) | Ok(Err(_)) => None,
        }
    } else {
        None
    };
    let (mut report, text) = detail(&entry, &address, observed.as_ref(), positions.as_ref());
    report.finish(None)?;
    let review = &entry.intent.plan.review;
    let identity = Identity {
        context: Some(review.environment.clone()),
        cluster: review.cluster.clone(),
        registered: true,
    };
    Ok(match options.output {
        Format::Table => write_result(&text, report.exit_code(options.allow_unknown)),
        Format::Json => render::output("get", Format::Json, &identity, report, options.allow_unknown),
    })
}

fn cell(value: Option<Value>) -> Cell {
    match value {
        None | Some(Value::Absent) => Cell::Null,
        Some(Value::Toggle(b)) => b.into(),
        Some(Value::Number(n)) => n.into(),
        Some(Value::Negative(n)) => n.into(),
        Some(v @ (Value::Message(_) | Value::Mode(_))) => v.to_string().into(),
    }
}

pub(super) fn detail(
    entry: &Entry,
    address: &str,
    observed: Option<&Plan>,
    positions: Option<&OffsetPositions>,
) -> (Report, String) {
    let mut report = Report::default();
    let intent = &entry.intent;
    let plan = &intent.plan;
    let review = &plan.review;
    let status = entry.status();
    let mut text = format!(
        "{}  {}  {}  {}:{}  cluster {}\n",
        address,
        status,
        intent.started.to_rfc3339(),
        review.environment,
        review.object,
        review.cluster
    );
    let notice = review.action_notice();
    if let Some(action) = &review.action {
        let _ = writeln!(text, "  Action  {}  Undo {}", action.label(), review.undo.label());
    }
    if let Some(text_notice) = &notice {
        let _ = writeln!(text, "  {text_notice}");
    }
    if let Some(topic) = &review.mode_topic {
        let _ = writeln!(text, "  Mode topic  {topic}");
    }
    if let Some(notice) = review.runtime_notice() {
        let _ = writeln!(text, "  {notice}");
    }
    if let Some(note) = &intent.note {
        let _ = writeln!(text, "  Note  {note}");
    }
    if let Some(receipt) = &entry.result {
        let _ = writeln!(text, "  Finished  {}", receipt.finished.to_rfc3339());
        if let Some(expiry) = entry.log_level_expiry() {
            let _ = writeln!(
                text,
                "  Expires  {}",
                expiry.to_rfc3339_opts(chrono::SecondsFormat::Millis, true)
            );
        }
    } else {
        let reason = if plan.log_level_action().is_some() {
            "No verified expiry. The current log level cannot identify a previous override."
        } else if matches!(review.action, Some(Action::Run { .. })) {
            "A one-off action cannot be reconstructed from the current configuration. Do not retry blindly."
        } else if observed.is_some() || positions.is_some() {
            "Current values cannot establish who changed a Broker."
        } else {
            "Cannot verify the original context and cluster. Check the registration, credentials and connectivity."
        };
        report.unresolved(address, format!("result unknown. {reason}"));
        let _ = writeln!(text, "  {reason}");
    }
    let make_row = |broker: &str, state: &str| {
        let mut row = Record::new(address).broker(broker);
        if let Some(action) = &review.action {
            row.set("action", action.label());
            row.set("undo", review.undo.label());
        }
        if let Some(text_notice) = &notice {
            row.set("notice", text_notice.as_str());
        }
        row.set("object", review.object.as_str());
        row.set("started", intent.started.to_rfc3339());
        row.set("digest", plan.digest());
        if review.runtime_notice().is_some() {
            row.set("runtime_only", true);
        }
        row.set("note", intent.note.as_deref().unwrap_or_default());
        row.set("result", status);
        row.set("state", state);
        if let Some(receipt) = &entry.result {
            row.set("finished", receipt.finished.to_rfc3339());
        }
        entry.log_level_fields(&mut row);
        row
    };
    if let Some(action) = plan.offset_action() {
        offset::rows(entry, action, positions, make_row, &mut report, &mut text);
        return (report, text);
    }
    for (broker, before) in &review.brokers {
        let result = entry.result.as_ref().and_then(|r| r.brokers.get(broker));
        let now = observed.and_then(|p| p.observed(broker));
        let absent = observed.is_some_and(|p| p.absent(broker))
            && matches!(review.action, Some(Action::New { .. } | Action::Rm { .. }));
        let after_version = result.and_then(|r| r.version).or_else(|| now.and_then(|(_, v)| v));
        let state = if let Some(result) = result {
            if result.outcome == Outcome::Unknown {
                report.unresolved(broker, "The recorded outcome is unknown.".into());
            }
            if plan.log_level_action().is_some() {
                status
            } else {
                result.outcome.label()
            }
        } else if absent {
            if matches!(review.action, Some(Action::Rm { .. })) {
                "changed"
            } else {
                "unchanged"
            }
        } else if before.fields.is_empty() {
            "unknown"
        } else {
            compare(before, now.map(|(row, _)| row))
        };
        let _ = write!(text, "  {broker}  {state}");
        if let Some(before_version) = plan.versions.get(broker) {
            let _ = write!(text, "  version {before_version}");
            if let Some(current_version) = after_version {
                let _ = write!(text, " -> {current_version}");
            }
        }
        text.push('\n');
        if before.fields.is_empty() {
            report.push(make_row(broker, state));
        }
        for (key, change) in &before.fields {
            let mut row = make_row(broker, state);
            row.set("field", key.as_str());
            row.set("before", cell(change.current));
            row.set("target", cell(Some(change.target)));
            if let Some(topic) = &review.mode_topic {
                row.set("mode_topic", topic.as_str());
            }
            if let Some(keys) = plan.group_attribute_keys.get(broker) {
                row.set("attribute_keys", keys.clone());
            }
            if let Some(version) = plan.versions.get(broker) {
                row.set("version_before", *version);
            }
            if let Some(version) = after_version {
                row.set("version_observed", version);
            }
            let _ = write!(text, "    {key}  {} -> {}", cell(change.current), change.target);
            if entry.result.is_none() {
                let live = now
                    .and_then(|(row, _)| row.fields.get(key))
                    .map_or(if absent { Cell::Null } else { Cell::Unknown }, |f| cell(f.current));
                let _ = write!(text, "  now {live}");
                row.set("now", live);
            }
            text.push('\n');
            report.push(row);
        }
    }
    (report, text)
}

fn compare(before: &crate::next::plan::BrokerChange, now: Option<&crate::next::plan::BrokerChange>) -> &'static str {
    let mut changed = false;
    let mut unchanged = false;
    for (key, change) in &before.fields {
        let Some(live) = now.and_then(|row| row.fields.get(key)) else {
            return "unknown";
        };
        if live.current == change.current {
            unchanged |= change.current != Some(change.target);
        } else if live.current == Some(change.target) {
            changed = true;
        } else {
            return "diverged";
        }
    }
    match (changed, unchanged) {
        (true, true) => "partially changed",
        (true, false) => "changed",
        (false, true) => "unchanged",
        (false, false) => "no change needed",
    }
}

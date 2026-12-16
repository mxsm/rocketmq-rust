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

//! English presentation only. Width never changes the collected evidence.
use dialoguer::console::Term;
use rocketmq_admin_core::read_client_adapter::DoctorStatus;

use super::report::*;

mod lag;
mod message;
mod plan;
pub(in crate::commands) use message::picker;
mod snapshot;
mod watch;

pub(super) fn render(report: &Report, why: bool) -> String {
    let mut table = Table::new(why);
    let context = report.scope.context.as_deref().unwrap_or_default();
    match &report.data {
        Data::Plan(output) => table.plan(report, output),
        Data::Message(message) => table.message(report, message),
        Data::Find(search) => table.find(search),
        Data::Explain(inspection) => table.explain(report.scope.command.as_deref().unwrap_or_default(), inspection),
        Data::Context(config) => table.context(context, config),
        Data::Doctor(output) => table.doctor(context, report, output),
        Data::Lag(output) if output.window_ids.is_some() => table.snapshot(report, output),
        Data::Lag(output) => {
            table.lag(report, output);
            if let Some(id) = &output.saved_window_id {
                table.row("Saved snapshot", id);
            }
        }
        Data::Watch(output) => table.watch(report, output),
        Data::Empty if matches!(report.operation, Operation::PlanOffset) => table.plan_error(report),
        Data::Empty => {}
    }
    table.snapshot_problem(report);
    table.text
}

fn display_source(context: &ContextReport) -> &'static str {
    match context.source {
        "explicit" => "Explicit --context-file (path hidden)",
        "profile" if cfg!(windows) => r"%USERPROFILE%\.config\rocketmq\contexts.toml",
        "profile" => "~/.config/rocketmq/contexts.toml",
        _ => "Verified at startup",
    }
}

struct Table {
    width: usize,
    why: bool,
    text: String,
}

impl Table {
    fn new(why: bool) -> Self {
        let width = std::env::var("COLUMNS")
            .ok()
            .and_then(|value| value.parse::<u16>().ok())
            .filter(|width| *width > 0)
            .or_else(|| Term::stdout().size_checked().map(|(_, columns)| columns))
            .unwrap_or(180)
            .clamp(16, 240);
        Self {
            width: usize::from(width),
            why,
            text: String::new(),
        }
    }

    fn line(&mut self, text: impl AsRef<str>) {
        // Only catalog labels and bounded ASCII identifiers reach these rows.
        // Preserve complete words when possible, even for a long hostname.
        let mut line = text.as_ref().trim_end();
        while line.len() > self.width {
            let limit = line.floor_char_boundary(self.width);
            let end = line[..limit].rfind(' ').filter(|&i| i > 0).unwrap_or(limit);
            self.text.push_str(line[..end].trim_end());
            self.text.push('\n');
            line = line[end..].trim_start();
        }
        self.text.push_str(line);
        self.text.push('\n');
    }

    fn row(&mut self, label: &str, value: impl AsRef<str>) {
        if self.width < 80 {
            self.line(label);
            self.line(format!("  {}", value.as_ref()));
        } else {
            self.line(format!("{label:<18}{}", value.as_ref()));
        }
    }

    fn help(&mut self, path: &str) {
        self.line(format!("Help  rocketmq-admin-cli {} --help", path.replace('.', " ")));
    }

    fn find(&mut self, search: &Search) {
        let count = search.match_count;
        let noun = if count == 1 { "match" } else { "matches" };
        self.line(format!(
            "Local catalog | {count} {noun} across {} commands | No network access",
            search.catalog_size
        ));
        if count == 0 {
            self.line("Try a command name or task. Use rocketmq-admin-cli show for all commands.");
        }
        if count > 3 {
            self.line("Showing the first 3 results.");
        }
        if count > 0 && self.width >= 80 {
            self.line(if self.width >= 110 {
                format!("{:<36} {:<26} Effect", "Command", "Use it to")
            } else {
                format!("{:<34} Effect", "Command")
            });
        }
        for item in &search.matches {
            let name = item.command.replace('.', " ");
            let risk = item.risk;
            if self.width < 80 {
                self.row("Command", name);
                self.row("Effect", risk);
                self.row("Scope", &item.scope);
                self.row("Use it to", &item.purpose);
            } else if self.width < 110 {
                self.line(format!("{name:<34} {risk:<6} {}", item.scope));
            } else {
                self.line(format!("{name:<36} {:<26} {risk:<6} {}", item.purpose, item.scope));
            }
        }
        if let Some(first) = search.matches.first() {
            self.help(&first.command);
        }
        if search
            .matches
            .iter()
            .any(|item| item.command == "consumer.consumerProgress")
        {
            self.line("For consumerProgress, a blank or omitted -g can scan groups.");
        }
        if self.why {
            self.row("Why", "Local matches only. No command ran or checked a cluster.");
            for item in &search.matches {
                self.row(
                    "Matched by",
                    format!("{}  {}  {}", item.matched_by, item.command, item.purpose),
                );
            }
        }
    }

    fn explain(&mut self, path: &str, inspection: &Inspection) {
        self.line("Local inspection | Option names only | No requests sent");
        self.line(path.replace('.', " "));
        let matrix = inspection.effects.iter().any(|effect| effect.options.is_some());
        if matrix {
            if inspection
                .effects
                .iter()
                .any(|effect| effect.selected && effect.risk == "DIRECT DELIVERY")
            {
                self.line("[Caution] These options can trigger direct consumption.");
            }
            if self.width >= 80 {
                self.line(format!("  {:<14} {:<17} Behavior", "Options", "Effect"));
            }
        }
        for effect in &inspection.effects {
            if let Some(options) = effect.options {
                let marker = if effect.selected { '>' } else { ' ' };
                if self.width < 80 {
                    self.row("Options", format!("{marker} {options}"));
                    self.row("Effect", effect.risk);
                    self.row("Behavior", effect.behavior);
                } else {
                    self.line(format!(
                        "{marker} {options:<14} {:<17} {}",
                        effect.risk, effect.behavior
                    ));
                }
            } else {
                self.line(format!("{}  {}", effect.risk, effect.behavior));
            }
        }
        if matrix {
            self.line("The arrow marks the selected option names.");
        }
        for note in &inspection.notes {
            self.line(note);
        }
        for rule in &inspection.rules {
            self.line(rule);
        }
        self.help(path);
        if self.why {
            self.row("Why", "Checked option names and conflicts. Execution values skipped.");
            if !inspection.selected_flags.is_empty() {
                self.row("Selected options", inspection.selected_flags.join(", "));
            }
        }
    }

    fn context(&mut self, name: &str, config: &ContextReport) {
        self.line("Local configuration | Explicit context | No network access");
        self.line(format!("[Selected] {name}"));
        self.row("Config file", display_source(config));
        self.row("Source", "Explicit --context argument");
        self.row("Cluster", format!("{} (expected)", config.expected_cluster));
        self.row("NameServer", &config.nameserver);
        self.row("Route topic", &config.route_topic);
        self.row("Masters", format!("{} (expected)", config.expected_masters.join(", ")));
        self.row(
            "TLS",
            if config.tls == "required" {
                "Required"
            } else {
                "Disabled"
            },
        );
        self.row(
            "Credentials",
            if config.environment_references_configured {
                "Environment references configured. Values not checked."
            } else {
                "No references configured. Anonymous reads only."
            },
        );
        self.row("Doctor budget", format!("Up to {} read requests", config.request_limit));
        if config.source == "profile" {
            self.row("Next", format!("rocketmq-admin-cli doctor --context {name}"));
        } else {
            self.row("Next", "Run doctor with the same --context and --context-file.");
        }
        if self.why {
            self.row("Why", "Local file only. Credentials and remote checks skipped.");
        }
    }

    fn doctor(&mut self, name: &str, report: &Report, output: &DoctorOutput) {
        self.line(format!("Read-only checks | {name} | No probe messages"));
        if report.status == Status::Complete {
            self.line("[Matched] The observed cluster matches the selected context.");
        } else if report.status == Status::Cancelled {
            self.line("[Cancelled] Checks interrupted. Do not proceed with changes.");
        } else {
            self.line("[Incomplete] Do not proceed with changes.");
        }
        self.row("Expected cluster", &output.context.expected_cluster);
        self.row("Cluster identity", label(output.identity));
        if output.identity == DoctorStatus::Passed {
            self.row("Observed cluster", &output.context.expected_cluster);
        }
        self.row(
            "NameServer route",
            format!("{}  {}", label(output.route), output.context.route_topic),
        );
        if let Some(observed) = report.coverage.observed_sources {
            self.row(
                "Broker metadata",
                format!("{observed} of {} expected masters verified.", output.masters.len()),
            );
        } else {
            self.row("Broker metadata", "Coverage unknown");
        }
        for (name, status) in &output.masters {
            if *status != DoctorStatus::Passed {
                self.row("Missing coverage", format!("{name}  {}", label(*status)));
            }
        }
        if report.warnings.contains(&"shutdown_failed") {
            self.row("Shutdown", "Runtime did not shut down cleanly.");
        }
        self.row("Config file", display_source(&output.context));
        let limit = output.context.request_limit;
        let budget = match (output.attempted, output.succeeded, output.deadline_ms) {
            (Some(attempted), Some(succeeded), Some(ms)) => {
                format!("{attempted} of {limit} attempted, {succeeded} successful, {ms} ms total limit")
            }
            (Some(attempted), _, _) => format!("{attempted} of {limit} attempted"),
            _ => format!("Up to {limit}. Attempt count unknown."),
        };
        self.row("Read budget", budget);
        match output.setup {
            Setup::Anonymous => self.row("Credentials", "Anonymous read"),
            Setup::ReferencesResolved => self.row("Credentials", "Environment references resolved. Values hidden."),
            Setup::MissingCredential => self.row("Credentials", "A referenced value is missing, blank or invalid."),
            Setup::TlsUnavailable => self.row("TLS", "Required but unavailable. Build the CLI with --features tls."),
            Setup::SessionFailed => self.row("Session", "Read-only session unavailable."),
            Setup::RuntimeFailed => self.row("Runtime", "Check the client runtime and remoting configuration."),
            Setup::Cancelled => {}
        }
        self.row("Write access", "NOT TESTED. No mutation was attempted.");
        self.line(format!(
            "A successful read does not prove write permission. Probe messages sent  {}",
            output.probe_messages_sent.0
        ));
        if report.status == Status::Complete {
            self.row("Next", "rocketmq-admin-cli consumer consumerProgress --help");
        } else if report.status != Status::Cancelled {
            self.row("Next", "Review the local target with context show --help.");
        }
        if self.why {
            self.row("Why", "Broker reads require matching identity and route evidence.");
            if output.route != DoctorStatus::Passed {
                self.row(
                    "Skipped",
                    "Runtime metadata requires a verified cluster and topic route.",
                );
            }
            for (name, status) in &output.masters {
                self.row("Master evidence", format!("{name}  {}", label(*status)));
            }
            self.row(
                "Skipped",
                "Write access and probe messages are outside a read-only check.",
            );
        }
    }
}

fn label(status: DoctorStatus) -> &'static str {
    match status {
        DoctorStatus::Passed => "PASS",
        DoctorStatus::NotChecked => "NOT CHECKED",
        DoctorStatus::Interrupted => "INTERRUPTED",
        DoctorStatus::ClusterMismatch => "CLUSTER MISMATCH",
        DoctorStatus::MasterMissing => "MISSING MASTER",
        DoctorStatus::UnexpectedMaster => "UNEXPECTED MASTER",
        DoctorStatus::Duplicate => "DUPLICATE IDENTITY",
        DoctorStatus::InvalidEvidence => "INVALID EVIDENCE",
        DoctorStatus::RouteMissing => "ROUTE MISSING",
        DoctorStatus::RouteMismatch => "ROUTE MISMATCH",
        DoctorStatus::Denied => "PERMISSION DENIED",
        DoctorStatus::Timeout => "TIMED OUT",
        DoctorStatus::DeadlineSkipped => "NOT CHECKED (deadline reached)",
        DoctorStatus::Unavailable => "UNAVAILABLE",
        DoctorStatus::BudgetExhausted => "NOT CHECKED (budget exhausted)",
    }
}

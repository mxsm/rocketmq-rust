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

use crate::state::CommandFormState;

#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord)]
pub enum CommandCategory {
    Topic,
    NameServer,
    Auth,
    Broker,
    Cluster,
    Controller,
    Connection,
    Consumer,
    Offset,
    Queue,
    Ha,
    Stats,
    Producer,
    Lite,
    Message,
    Export,
    StaticTopic,
    Diagnostics,
}

impl CommandCategory {
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Topic => "Topic",
            Self::NameServer => "NameServer",
            Self::Auth => "Auth",
            Self::Broker => "Broker",
            Self::Cluster => "Cluster",
            Self::Controller => "Controller",
            Self::Connection => "Connection",
            Self::Consumer => "Consumer",
            Self::Offset => "Offset",
            Self::Queue => "Queue",
            Self::Ha => "HA",
            Self::Stats => "Stats",
            Self::Producer => "Producer",
            Self::Lite => "Lite",
            Self::Message => "Message",
            Self::Export => "Export",
            Self::StaticTopic => "Static Topic",
            Self::Diagnostics => "Diagnostics",
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum RiskLevel {
    Safe,
    Mutating,
    Dangerous,
}

impl RiskLevel {
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Safe => "safe",
            Self::Mutating => "mutating",
            Self::Dangerous => "dangerous",
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ResultViewKind {
    Table,
    KeyValue,
    Json,
    Text,
    OperationSummary,
}

impl ResultViewKind {
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Table => "table",
            Self::KeyValue => "key-value",
            Self::Json => "json",
            Self::Text => "text",
            Self::OperationSummary => "operation-summary",
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum CommandExecutor {
    Facade,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum ArgKind {
    String {
        placeholder: &'static str,
    },
    OptionalString {
        placeholder: &'static str,
    },
    Number {
        default: Option<i64>,
        min: Option<i64>,
    },
    Bool {
        default: bool,
    },
    Enum {
        values: &'static [&'static str],
        default: &'static str,
    },
    KeyValueMap,
    TimestampMillis,
}

impl ArgKind {
    /// Returns the fixed values of an argument that is chosen rather than typed.
    pub fn choices(&self) -> Option<&'static [&'static str]> {
        match self {
            Self::Bool { .. } => Some(&["false", "true"]),
            Self::Enum { values, .. } => Some(values),
            Self::String { .. }
            | Self::OptionalString { .. }
            | Self::Number { .. }
            | Self::KeyValueMap
            | Self::TimestampMillis => None,
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ArgSpec {
    pub name: &'static str,
    pub label: &'static str,
    pub help: &'static str,
    pub required: bool,
    pub kind: ArgKind,
}

impl ArgSpec {
    /// Returns whether the value is a credential that must never be drawn on screen.
    pub fn is_secret(&self) -> bool {
        self.name.contains("password") || self.name.contains("secret")
    }

    pub fn default_value(&self) -> String {
        match &self.kind {
            ArgKind::String { .. } | ArgKind::OptionalString { .. } | ArgKind::KeyValueMap => String::new(),
            ArgKind::Number { default, .. } => default.map(|value| value.to_string()).unwrap_or_default(),
            ArgKind::Bool { default } => default.to_string(),
            ArgKind::Enum { default, .. } => (*default).to_string(),
            ArgKind::TimestampMillis => String::new(),
        }
    }

    pub fn placeholder(&self) -> &'static str {
        match &self.kind {
            ArgKind::String { placeholder } | ArgKind::OptionalString { placeholder } => placeholder,
            ArgKind::Number { .. } => "number",
            ArgKind::Bool { .. } => "true/false",
            ArgKind::Enum { values, .. } => values.first().copied().unwrap_or("value"),
            ArgKind::KeyValueMap => "key=value, one per line",
            ArgKind::TimestampMillis => "timestamp millis",
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct CommandSpec {
    pub id: &'static str,
    pub category: CommandCategory,
    pub title: &'static str,
    pub description: &'static str,
    pub risk_level: RiskLevel,
    pub args: Vec<ArgSpec>,
    pub executor: CommandExecutor,
    pub result_view_kind: ResultViewKind,
    pub confirmation_field: Option<&'static str>,
}

impl CommandSpec {
    pub fn matches_query(&self, query: &str) -> bool {
        let query = query.trim().to_ascii_lowercase();
        if query.is_empty() {
            return true;
        }
        self.id.to_ascii_lowercase().contains(&query)
            || self.title.to_ascii_lowercase().contains(&query)
            || self.description.to_ascii_lowercase().contains(&query)
            || self.category.as_str().to_ascii_lowercase().contains(&query)
    }

    pub fn expected_confirmation(&self, form: &CommandFormState) -> Option<String> {
        match self.risk_level {
            RiskLevel::Safe => None,
            RiskLevel::Mutating => Some("confirm".to_string()),
            RiskLevel::Dangerous => self
                .confirmation_field
                .and_then(|field| form.raw_value(field))
                .map(str::trim)
                .filter(|value| !value.is_empty())
                .map(ToOwned::to_owned)
                .or_else(|| Some("confirm".to_string())),
        }
    }
}

/// These tools operate entirely on local input and never contact a server.
pub(crate) fn is_local_command(id: &str) -> bool {
    matches!(
        id,
        "message.decode_id" | "message.dump_compaction_log" | "export.metadata_rocksdb"
    )
}

pub(crate) fn is_diagnostic(id: &str) -> bool {
    matches!(
        id,
        "doctor" | "diagnose.lag" | "watch.lag" | "plan.offset" | "inspect.message"
    )
}

mod catalog;
mod executor;
mod output;

pub use catalog::command_catalog;
#[cfg(feature = "agent-control")]
pub(crate) use executor::execute_agent_query;
pub(crate) use executor::execute_command_with_progress;
pub(crate) use output::CommandOutput;

#[cfg(test)]
mod tests;

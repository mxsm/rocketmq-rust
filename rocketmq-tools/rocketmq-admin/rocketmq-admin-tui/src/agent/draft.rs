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

//! The editor owns the only copy of local inputs outside the short-lived
//! review worker. The ledger receives a public projection, never a form.
use crate::commands::{ArgKind, CommandSpec, RiskLevel};
use crate::state::CommandFormState;
use rocketmq_admin_core::read_client_adapter::DoctorRequest;
use rocketmq_model::common::topic::TopicValidator;
use rocketmq_tui_protocol::{ErrorCode, ProposalCommand, ProposalParams, ProposalTargetResult};

#[cfg(test)]
mod tests;

#[derive(Clone, PartialEq, Eq)]
pub(crate) struct Field {
    pub(crate) name: &'static str,
    pub(crate) hint: String,
    pub(crate) value: String,
    pub(crate) required: bool,
    pub(crate) masked: bool,
    pub(crate) local: bool,
    pub(crate) defaulted: bool,
    // What the operator was first shown: the agent's value or the form default.
    original: String,
    // The form uses broker_addr even though only a logical name may cross IPC.
    arg: &'static str,
}

#[derive(Clone, PartialEq, Eq)]
pub(crate) struct Draft {
    pub(crate) spec: CommandSpec,
    fields: Vec<Field>,
}

pub(crate) struct Approval {
    pub(crate) params: ProposalParams,
    pub(crate) user_fields: Vec<String>,
    pub(crate) changed: bool,
}

const TOPIC: &str = "topic.update";

impl Draft {
    pub(crate) fn new(spec: &CommandSpec, params: &ProposalParams) -> Self {
        let fields = if spec.id == TOPIC {
            // The topic patch has no implicit defaults. The manual creation
            // form, in contrast, would overwrite every omitted value.
            [
                ("topic", "Topic name", true),
                ("target_type", "broker / cluster", true),
                ("target", "Broker or cluster name", true),
                ("read_queue_nums", "1–128", false),
                ("write_queue_nums", "1–128", false),
                ("perm", "2–7", false),
                ("order", "true / false", false),
                ("message_type", "normal fifo delay transaction unspecified", false),
            ]
            .into_iter()
            .map(|(name, hint, required)| Field {
                name,
                arg: name,
                hint: hint.into(),
                required,
                masked: false,
                local: false,
                defaulted: false,
                original: params.get(name).unwrap_or_default().into(),
                value: params.get(name).unwrap_or_default().into(),
            })
            .collect()
        } else {
            let command = spec.id.parse::<ProposalCommand>().ok();
            spec.args
                .iter()
                .map(|arg| {
                    let name = match arg.name {
                        "broker_addr" if spec.id != "broker.reset_master_flush_offset" => "broker_name",
                        name => name,
                    };
                    let local = !command.is_some_and(|c| c.fields().any(|key| key == name));
                    let supplied = if local { None } else { params.get(name) };
                    let value = supplied.map_or_else(|| arg.default_value(), String::from);
                    let hint = match name {
                        "broker_name" | "from_broker" | "to_broker" => "Broker name in this context".into(),
                        "target" => "Broker or cluster name".into(),
                        _ => arg
                            .kind
                            .choices()
                            .map_or_else(|| arg.help.to_owned(), |v| v.join(" / ")),
                    };
                    Field {
                        name,
                        arg: arg.name,
                        required: arg.required,
                        local,
                        hint,
                        masked: arg.is_secret() || matches!(name, "body" | "value"),
                        defaulted: supplied.is_none() && !value.is_empty(),
                        original: value.clone(),
                        value,
                    }
                })
                .collect()
        };
        Self {
            spec: spec.clone(),
            fields,
        }
    }

    pub(crate) fn fields(&self) -> &[Field] {
        &self.fields
    }
    pub(crate) fn command(&self) -> &'static str {
        self.spec.id
    }
    pub(crate) fn dangerous(&self) -> bool {
        self.spec.risk_level == RiskLevel::Dangerous
    }

    fn value(&self, name: &str) -> Option<&str> {
        self.fields
            .iter()
            .find(|f| f.name == name)
            .map(|f| f.value.trim())
            .filter(|s| !s.is_empty())
    }

    fn broker_or_cluster(&self) -> bool {
        self.fields.iter().any(|f| f.arg == "broker_addr") && self.fields.iter().any(|f| f.arg == "cluster_name")
    }

    pub(crate) fn conflicting_targets(&self) -> bool {
        self.broker_or_cluster() && self.value("broker_name").is_some() && self.value("cluster_name").is_some()
    }

    pub(crate) fn user_fields(&self) -> Vec<String> {
        let mut missing: Vec<_> = self
            .fields
            .iter()
            .filter(|f| f.required && f.value.trim().is_empty())
            .map(|f| f.name.to_owned())
            .collect();
        if self.broker_or_cluster() && self.value("broker_name").is_none() && self.value("cluster_name").is_none() {
            missing.extend(["broker_name".into(), "cluster_name".into()]);
        }
        if self.command() == "topic.order_conf"
            && self.value("method") == Some("put")
            && self.value("order_conf").is_none()
        {
            missing.push("order_conf".into());
        }
        missing
    }

    pub(crate) fn public(&self) -> Result<ProposalParams, ErrorCode> {
        ProposalParams::from_fields(
            self.command().parse()?,
            self.fields
                .iter()
                .filter(|f| !f.local && !f.value.trim().is_empty())
                .map(|f| (f.name.to_owned(), f.value.trim().to_owned())),
        )
    }

    pub(crate) fn approval(&self) -> Result<Approval, ErrorCode> {
        Ok(Approval {
            params: self.public()?,
            user_fields: self
                .fields
                .iter()
                .filter(|f| f.local && !f.value.trim().is_empty())
                .map(|f| f.name.to_owned())
                .collect(),
            // Only an operator edit of a value the agent could see counts.
            // Filling a local field or keeping a form default does not.
            changed: self
                .fields
                .iter()
                .any(|f| !f.local && f.value.trim() != f.original.trim()),
        })
    }

    pub(crate) fn edit(&mut self, index: usize, value: &str) -> Result<(), &'static str> {
        let field = self.fields.get_mut(index).ok_or("Unknown field")?;
        if value.len() > 16384
            || value
                .chars()
                .any(|c| c.is_control() && !(c == '\n' && field.name == "entries"))
        {
            return Err("Invalid characters or field too long");
        }
        let previous = std::mem::replace(&mut field.value, value.to_owned());
        if self.public().is_err() {
            self.fields[index].value = previous;
            return Err("Invalid field value");
        }
        if self.fields[index].value != previous {
            self.fields[index].defaulted = false;
        }
        Ok(())
    }

    pub(crate) fn confirmation(&self, context: &str) -> String {
        let name = match self.command() {
            "auth.user.copy"
            | "auth.acl.copy"
            | "consumer.update_subscription_group_list"
            | "message.dump_compaction_log"
            | "export.metadata_rocksdb"
            | "broker.reset_master_flush_offset" => None,
            "offset.clone_group" => self.value("dest_group"),
            "consumer.set_consume_mode" => self.value("group_name"),
            "lite.trigger_dispatch" => self.value("parent_topic"),
            _ => [
                "username",
                "subject",
                "group_name",
                "group",
                "topic",
                "consumer_group",
                "key",
                "broker_name",
                "cluster_name",
            ]
            .iter()
            .find_map(|name| self.value(name)),
        };
        name.unwrap_or(context).to_owned()
    }

    fn form(&self) -> CommandFormState {
        let mut form = CommandFormState::for_command(&self.spec);
        for field in &self.fields {
            form.set_value(field.arg, field.value.clone());
        }
        form
    }

    pub(crate) fn validate(&self) -> Result<(), String> {
        self.public().map_err(|_| "Check the proposed values")?;
        if self.broker_or_cluster() && self.value("broker_name").is_some() == self.value("cluster_name").is_some() {
            return Err("Choose exactly one broker name or cluster name".into());
        }
        if let Some(name) = self.user_fields().first() {
            return Err(format!("Complete {name} before preflight"));
        }
        if self.command() == TOPIC {
            return Ok(());
        }
        let mut form = self.form();
        if !form.validate_for(&self.spec) {
            let key = form
                .validation_errors()
                .keys()
                .next()
                .map_or("parameters", String::as_str);
            return Err(format!("Check {key} before preflight"));
        }
        for arg in &self.spec.args {
            if matches!(arg.kind, ArgKind::KeyValueMap) {
                let raw = form.raw_value(arg.name).unwrap_or_default();
                let count = raw.split([';', '\n']).filter(|kv| !kv.trim().is_empty()).count();
                if count > 64 || !form.key_value_map(arg.name).is_ok_and(|v| v.len() == count) {
                    return Err("Use up to 64 distinct configuration keys".into());
                }
            }
        }
        Ok(())
    }

    /// Validate only the fields that the agent supplied. Never let a form
    /// default decide an incomplete draft's target type during admission.
    pub(crate) fn check_scope(params: &ProposalParams, scope: &DoctorRequest) -> Result<(), ErrorCode> {
        if !scope.masters().all(ProposalTargetResult::valid_broker_name) {
            return Err(ErrorCode::OutOfScope);
        }
        let broker = |name: &str| scope.master_address(name).is_some();
        let cluster = |name: &str| scope.cluster() == name;
        for (key, value) in params.iter() {
            let allowed = match key {
                "topic" | "topic_name" | "parent_topic" | "lmq_parent_topic" => {
                    if TopicValidator::is_system_topic(value) {
                        return Err(ErrorCode::NotAllowed);
                    }
                    true
                }
                "target" => match params.get("target_type") {
                    Some("broker") => broker(value),
                    Some("cluster") => cluster(value),
                    None => broker(value) || cluster(value),
                    _ => false,
                },
                "broker_name" | "from_broker" | "to_broker" => broker(value),
                "cluster" | "cluster_name" => cluster(value),
                "broker_names" => value.split(',').all(broker),
                "cluster_names" => value.split(',').all(cluster),
                "order_conf" => value
                    .split(';')
                    .all(|pair| pair.split_once(':').is_some_and(|(name, _)| broker(name))),
                _ => true,
            };
            if !allowed {
                return Err(ErrorCode::OutOfScope);
            }
        }
        Ok(())
    }

    pub(crate) fn resolved(&self, scope: &DoctorRequest) -> Result<CommandFormState, &'static str> {
        self.validate().map_err(|_| "Invalid or incomplete form.")?;
        let params = self.public().map_err(|_| "Invalid public fields.")?;
        Self::check_scope(&params, scope).map_err(|_| "Target is outside this context.")?;
        let mut form = self.form();
        for field in &self.fields {
            if field.value.is_empty() || field.local {
                continue;
            }
            let endpoint = match field.arg {
                "broker_addr" | "from_broker" | "to_broker" => true,
                "target" => self.value("target_type") == Some("broker"),
                _ => false,
            };
            if endpoint {
                let address = scope
                    .master_address(field.value.trim())
                    .ok_or("Broker is not pinned in this context.")?;
                form.set_value(field.arg, address.to_owned());
            }
        }
        Ok(form)
    }
}

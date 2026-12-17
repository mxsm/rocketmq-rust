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

//! Operator-only proposals use the same catalog executor as manual commands.
//! Hold the reviewed forms locally, never serialize a form or command output.

mod targets;

use super::TuiAdminFacade;
use crate::commands::{execute_command_with_progress, CommandOutput, CommandSpec};
use crate::state::CommandFormState;
use rocketmq_admin_core::client_adapter::services::operator::{
    OperatorBatch, OperatorMode, OperatorScope, OperatorStep, OperatorTarget,
};
use rocketmq_admin_core::client_adapter::services::topic::TopicUpdateTracker;
use rocketmq_admin_core::client_adapter::services::with_verified_tls;
use rocketmq_admin_core::core::topic::TopicUpdateReport;
use rocketmq_admin_core::read_client_adapter::DoctorRequest;

const INVALID: &str = "Check the command parameters and user-supplied fields.";
const OUTSIDE: &str = "OUT_OF_SCOPE · Check the cluster, topic route and pinned brokers.";
const COPY: &str = "Cannot verify copy targets. Enter an explicit list of users or subjects.";
type Check<T> = Result<T, &'static str>;

pub(crate) struct DomainReview {
    facade: TuiAdminFacade,
    spec: CommandSpec,
    forms: Vec<CommandFormState>,
    batch: OperatorBatch,
    route: Option<String>,
    controllers: Vec<String>,
    details: Vec<String>,
    keep_output: bool,
}

impl TuiAdminFacade {
    pub(crate) async fn review_domain(&self, spec: &CommandSpec, form: &CommandFormState) -> Check<DomainReview> {
        let pins = self.context_scope().ok_or(OUTSIDE)?;
        let mut form = form.clone();
        if spec.id != form.command_id() || !form.validate_for(spec) {
            return Err(INVALID);
        }
        targets::validate(pins, spec.id, &form)?;
        let route = targets::route(spec.id, &form)?;
        let controllers = targets::controllers(spec.id, &form)?;
        let scope = self
            .admin_builder()
            .operator_scope(pins, route.as_deref(), &controllers)
            .await
            .ok_or(OUTSIDE)?;
        if route.is_some() && scope.route().next().is_none() && spec.id != "static_topic.update" {
            return Err(OUTSIDE);
        }
        if matches!(spec.id, "auth.user.copy" | "auth.acl.copy") {
            self.freeze_copy(pins, &scope, spec.id, &mut form).await?;
        }
        let selection = targets::select(pins, &scope, spec.id, &form, &controllers)?;
        let batch = scope.batch(spec.id, selection.steps).ok_or(OUTSIDE)?;
        let mut details = vec!["No before/after comparison. Supplied defaults may replace existing values.".into()];
        details.extend(batch.destinations().map(|name| format!("Target  {name}")));
        targets::items(spec.id, &form, &mut details)?;
        Ok(DomainReview {
            facade: self.clone(),
            spec: spec.clone(),
            forms: selection.forms,
            batch,
            route,
            controllers,
            details,
            keep_output: selection.keep_output,
        })
    }

    // An omitted list means "all" to the manual copy service. Resolve that
    // list now and bind the command to it. Later additions cannot join it.
    async fn freeze_copy(
        &self,
        pins: &DoctorRequest,
        scope: &OperatorScope,
        id: &str,
        form: &mut CommandFormState,
    ) -> Check<()> {
        let users = id == "auth.user.copy";
        let field = if users { "usernames" } else { "subjects" };
        let source = form.required_string("from_broker").map_err(|_| INVALID)?;
        let dest = form.required_string("to_broker").map_err(|_| INVALID)?;
        let source_name = pins.master_name(&source).ok_or(OUTSIDE)?;
        if pins.master_name(&dest).is_none_or(|name| name == source_name) {
            return Err(OUTSIDE);
        }
        if form.optional_string(field).is_some() {
            return Ok(());
        }
        let lookup = scope
            .clone()
            .batch(
                id,
                vec![OperatorStep {
                    targets: vec![OperatorTarget::Master(source_name.into())],
                    mode: OperatorMode::Observe,
                }],
            )
            .ok_or(OUTSIDE)?;
        let read = async {
            let entries = if users {
                let result = self.list_auth_users(Some(source), None, None).await?;
                if !result.failed_broker_addrs.is_empty() {
                    return Err(crate::errors::argument_invalid("incomplete user list"));
                }
                result.users.into_iter().map(|u| u.username).collect::<Option<Vec<_>>>()
            } else {
                let result = self.list_auth_acl(Some(source), None, None, None).await?;
                if !result.failed_broker_addrs.is_empty() {
                    return Err(crate::errors::argument_invalid("incomplete ACL list"));
                }
                result
                    .acl_infos
                    .into_iter()
                    .map(|a| a.subject)
                    .collect::<Option<Vec<_>>>()
            };
            Ok(entries)
        };
        let entries = lookup
            .execute(scope, 0, async {
                if self.requires_tls() {
                    with_verified_tls(read).await
                } else {
                    read.await
                }
            })
            .await
            .flatten()
            .ok_or(COPY)?;
        if entries.is_empty()
            || entries.len() > 64
            || entries.iter().any(|entry| {
                entry.trim().is_empty()
                    || entry.contains(',')
                    || entry.as_str() == "<redacted>"
                    || entry.chars().any(char::is_control)
            })
        {
            return Err(COPY);
        }
        form.set_value(
            field,
            entries
                .into_iter()
                .map(|item| item.to_string())
                .collect::<Vec<_>>()
                .join(","),
        );
        Ok(())
    }
}

impl DomainReview {
    pub(crate) fn lines(&self) -> Vec<String> {
        self.details.clone()
    }
    pub(crate) fn tracker(&self) -> TopicUpdateTracker {
        self.batch.tracker()
    }

    // Discovery is drained during review. The pending object owns only
    // frozen inputs and the operator's runtime handle.
    pub(crate) async fn close(self) {
        drop(self);
    }

    pub(crate) async fn commit(self) -> (TopicUpdateReport, Option<CommandOutput>) {
        let Some(scope) = self.discover().await else {
            return (self.batch.reject(), None);
        };
        let mut local = None;
        for (index, form) in self.forms.iter().enumerate() {
            let operation = execute_command_with_progress(&self.facade, &self.spec, form, None, |_| {});
            let result = self.batch.execute(&scope, index, operation).await;
            if self.keep_output {
                local = result;
            }
        }
        (self.batch.finish(), local)
    }

    async fn discover(&self) -> Option<OperatorScope> {
        self.facade
            .admin_builder()
            .operator_scope(self.facade.context_scope()?, self.route.as_deref(), &self.controllers)
            .await
    }
}

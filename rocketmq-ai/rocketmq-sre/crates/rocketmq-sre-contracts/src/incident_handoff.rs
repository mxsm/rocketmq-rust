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

use chrono::DateTime;
use chrono::Utc;
use schemars::JsonSchema;
use serde::Deserialize;
use serde::Serialize;
use uuid::Uuid;

use crate::ClusterId;
use crate::EvidenceId;
use crate::IncidentId;
use crate::InvestigationId;
use crate::InvestigationRunId;
use crate::NotificationDeliveryId;
use crate::NotificationTargetId;
use crate::TenantId;

/// Origin of the latest saved diagnosis available for this incident.
#[derive(Clone, Copy, Debug, Eq, JsonSchema, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum HandoffRevisionKind {
    Incident,
    Conversation,
    Run,
}

#[derive(Clone, Debug, Eq, JsonSchema, PartialEq, Serialize, Deserialize)]
pub struct HandoffRevision {
    pub kind: HandoffRevisionKind,
    pub revision_id: Uuid,
    pub investigation_id: Option<InvestigationId>,
    pub run_id: Option<InvestigationRunId>,
    pub recorded_at: DateTime<Utc>,
    /// Scoped identifiers only. Evidence contents require a fresh authorized read.
    pub evidence_ids: Vec<EvidenceId>,
    pub evidence_partial: bool,
}

/// Bounded internal notes supplied by the human preparing or correcting a handoff.
#[derive(Clone, Debug, Eq, JsonSchema, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct HandoffNotes {
    pub owner: String,
    pub next_check_at: DateTime<Utc>,
    pub open_questions: String,
    pub ruled_out: String,
}

#[derive(Clone, Copy, Debug, Eq, JsonSchema, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum HandoffEventKind {
    Created,
    Accepted,
    Corrected,
}

/// Immutable version in an incident's handoff history.
#[derive(Clone, Debug, Eq, JsonSchema, PartialEq, Serialize, Deserialize)]
pub struct IncidentHandoffVersion {
    pub handoff_id: Uuid,
    pub event_id: Uuid,
    pub version: i32,
    pub kind: HandoffEventKind,
    pub actor: String,
    pub occurred_at: DateTime<Utc>,
    pub notes: HandoffNotes,
    /// A missing revision records that the incident had no saved diagnosis at handoff.
    pub basis: Option<HandoffRevision>,
    pub correction_reason: Option<String>,
    pub accepted_by: Option<String>,
    pub accepted_at: Option<DateTime<Utc>>,
    /// A queued notification reference. Transport and receiver receipts are read independently.
    pub delivery_id: Option<NotificationDeliveryId>,
}

#[derive(Clone, Debug, Eq, JsonSchema, PartialEq, Serialize, Deserialize)]
pub struct HandoffNotificationTarget {
    pub id: NotificationTargetId,
    pub name: String,
}

#[derive(Clone, Debug, Eq, JsonSchema, PartialEq, Serialize, Deserialize)]
pub struct IncidentHandoffPage {
    pub tenant_id: TenantId,
    pub cluster_id: ClusterId,
    pub incident_id: IncidentId,
    pub current_basis: Option<HandoffRevision>,
    pub versions: Vec<IncidentHandoffVersion>,
    /// Older versions can be read using the event ID as an exclusive cursor.
    pub next_before: Option<Uuid>,
    pub notification_targets: Vec<HandoffNotificationTarget>,
    pub targets_truncated: bool,
}

#[derive(Clone, Debug, Eq, JsonSchema, PartialEq, Serialize, Deserialize)]
#[serde(tag = "action", rename_all = "snake_case", deny_unknown_fields)]
pub enum IncidentHandoffCommand {
    Create {
        event_id: Uuid,
        expected_revision_id: Option<Uuid>,
        notes: HandoffNotes,
        notification_target_id: Option<NotificationTargetId>,
    },
    Accept {
        event_id: Uuid,
        handoff_id: Uuid,
        expected_version: i32,
    },
    Correct {
        event_id: Uuid,
        handoff_id: Uuid,
        expected_version: i32,
        notes: HandoffNotes,
        reason: String,
    },
}

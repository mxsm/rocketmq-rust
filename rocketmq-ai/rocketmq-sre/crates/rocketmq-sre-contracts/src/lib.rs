// Copyright 2023 The RocketMQ Rust Authors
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

//! Stable, serializable contracts shared by RocketMQ AI SRE components.
//!
//! This crate intentionally contains no networking, async runtime, database,
//! model SDK, or RocketMQ implementation dependency.

mod action;
mod action_readiness;
mod agent;
mod alert;
mod api;
mod approval;
mod audit;
mod automation;
mod autonomy;
mod canonical;
mod capability_quality;
mod capability_verification;
mod connector;
mod correlation;
mod critic;
mod descriptor;
mod dr;
mod error;
mod evidence;
mod execution;
mod execution_observation;
mod fencing;
mod finops;
mod fleet;
mod governance;
mod hypothesis_assessment;
mod ids;
mod incident;
mod incident_handoff;
mod integration;
mod investigation_command;
mod investigation_counter;
mod investigation_event;
mod investigation_progress;
mod investigation_run;
mod investigation_run_error;
mod investigation_run_view;
mod investigation_step;
mod knowledge;
mod notification;
mod operations;
mod operator_workbench;
mod plan;
mod policy;
mod postmortem;
mod prediction;
mod readiness;
mod release;
mod resource;
mod runbook;
mod simulation;
mod slo;
mod topology;
mod verification;
mod verification_window;
mod version;

pub use action::CompensationMode;
pub use action::CompensationSpec;
pub use action::ExecutionAction;
pub use action::ImpactScope;
pub use action::VerificationSpec;
pub use action_readiness::ACTION_PREPARATION_SCHEMA_VERSION;
pub use action_readiness::ACTION_READINESS_SCHEMA_VERSION;
pub use action_readiness::ActionExecutionReadiness;
pub use action_readiness::ActionPreparationBinding;
pub use action_readiness::ActionPreparationEvidence;
pub use action_readiness::ActionReadinessBinding;
pub use action_readiness::ActionReadinessDiagnosis;
pub use action_readiness::ActionReadinessEvidenceBinding;
pub use action_readiness::ActionReadinessFact;
pub use action_readiness::ActionReadinessOperation;
pub use action_readiness::ActionReadinessOperations;
pub use action_readiness::ActionReadinessReason;
pub use action_readiness::ActionReadinessRequest;
pub use action_readiness::ActionReadinessSource;
pub use action_readiness::ActionReadinessStages;
pub use action_readiness::ActionReadinessState;
pub use action_readiness::ActionReadinessView;
pub use action_readiness::action_evidence_valid_until;
pub use alert::AlertEvent;
pub use alert::AlertSeverity;
pub use alert::AlertSource;
pub use alert::AlertStatus;
pub use alert::CorrelationKey;
pub use alert::ResourceKind;
pub use alert::ResourceRef;
pub use alert::SymptomFamily;
pub use api::v1::ApiPage;
pub use api::v1::Phase2ContractManifest;
pub use api::v1::ReadOnlyOperation;
pub use approval::ApprovalDecision;
pub use approval::ApprovalGrant;
pub use approval::ApprovalRecord;
pub use audit::AuditEvent;
pub use audit::AuditEventKind;
pub use automation::AUTOMATION_SCHEMA_VERSION;
pub use automation::AutomationArtifact;
pub use automation::AutomationBudget;
pub use automation::AutomationFeedbackSubject;
pub use automation::AutomationFeedbackVerdict;
pub use automation::AutomationOperatorFeedback;
pub use automation::AutomationRunStatus;
pub use automation::NoSideEffectAutomationKind;
pub use automation::NoSideEffectAutomationRequest;
pub use automation::NoSideEffectAutomationRun;
pub use automation::PreventiveAutomationRequest;
pub use automation::PreventiveAutomationRun;
pub use automation::PreventiveRiskFamily;
pub use autonomy::AUTONOMY_SCHEMA_VERSION;
pub use autonomy::AutonomousExecutionFailure;
pub use autonomy::AutonomyGrant;
pub use autonomy::AutonomyLifecycleState;
pub use autonomy::AutonomyMode;
pub use autonomy::AutonomyOutcome;
pub use autonomy::AutonomyOutcomeClass;
pub use autonomy::AutonomyPolicyDefinition;
pub use autonomy::AutonomyQualificationCohort;
pub use autonomy::AutonomyQualificationLevel;
pub use autonomy::AutonomyQualificationSample;
pub use autonomy::AutonomySampleKind;
pub use autonomy::DynamicSafetyDecision;
pub use autonomy::DynamicSafetyEvaluationRequest;
pub use autonomy::DynamicSafetyVerification;
pub use autonomy::EligibilityDecision;
pub use autonomy::EligibilityPhase;
pub use autonomy::VerifyDynamicSafetyDecisionRequest;
pub use canonical::canonical_evidence_hash;
pub use canonical::canonical_precondition_hash;
pub use canonical::canonical_sha256;
pub use canonical::encode_lower_hex;
pub use canonical::is_sha256_digest;
pub use capability_quality::{
    CapabilityFact, CapabilityFactStatus, CapabilityLayers, CapabilityQualityProjection, DiagnosticEvidenceQuality,
    DiagnosticPackQuality, DiagnosticRequirementQuality, DiagnosticScenarioCoverage, EvidenceFieldContract,
    EvidenceFieldKind,
};
pub use capability_verification::{
    CAPABILITY_VERIFICATION_SCHEMA_VERSION, CapabilityVerificationLevel, CapabilityVerificationMethod,
    CapabilityVerificationOutcome, CapabilityVerificationRecord, CapabilityVerificationRequest,
};
pub use connector::CONNECTOR_RESPONSE_MAX_BYTES;
pub use connector::ConnectorCapabilityState;
pub use connector::ConnectorHeartbeat;
pub use connector::ConnectorQueryEnvelope;
pub use connector::ConnectorRegister;
pub use connector::ConnectorResponseEnvelope;
pub use connector::ConnectorSourceCapability;
pub use connector::ConnectorSourceStatus;
pub use connector::HaStatusProjection;
pub use connector::REQUIRED_SIGNALS_EVIDENCE_SCHEMA_VERSION;
pub use connector::RequiredSignalObservation;
pub use connector::RequiredSignalStatus;
pub use connector::RequiredSignalType;
pub use connector::RequiredSignalsEvidenceV1;
pub use critic::CriticAssessment;
pub use critic::CriticConclusion;
pub use critic::CriticFinding;
pub use critic::CriticFindingCode;
pub use critic::CriticGateState;
pub use critic::CriticReview;
pub use critic::CriticReviewStatus;
pub use descriptor::ActionDescriptor;
pub use descriptor::ActionRisk;
pub use descriptor::Deprecation;
pub use descriptor::Descriptor;
pub use descriptor::DescriptorKind;
pub use descriptor::DescriptorStatus;
pub use descriptor::DiagnosticPackDescriptor;
pub use descriptor::EvidenceSourceDescriptor;
pub use descriptor::IntegrationDescriptor;
pub use descriptor::ProviderDescriptor;
pub use dr::DR_SCHEMA_VERSION;
pub use dr::DrActionItem;
pub use dr::DrBackupAsset;
pub use dr::DrBackupAssetKind;
pub use dr::DrExecutionBoundary;
pub use dr::DrExercise;
pub use dr::DrExerciseMode;
pub use dr::DrExerciseState;
pub use dr::DrFinding;
pub use dr::DrFindingSeverity;
pub use dr::DrFindingStatus;
pub use dr::DrPlan;
pub use dr::DrSubject;
pub use dr::RecoveryCheckpoint;
pub use dr::RecoveryCheckpointDefinition;
pub use dr::RecoveryCheckpointStatus;
pub use dr::RtoRpoTarget;
pub use error::PublicErrorCode;
pub use error::PublicErrorView;
pub use error::SreContractError;
pub use evidence::CoverageStatus;
pub use evidence::DiagnosticEvidence;
pub use evidence::EvidenceContent;
pub use evidence::EvidenceExposure;
pub use evidence::EvidenceQuery;
pub use evidence::EvidenceReference;
pub use evidence::EvidenceRelation;
pub use evidence::EvidenceSnapshot;
pub use evidence::Hypothesis;
pub use evidence::HypothesisStatus;
pub use evidence::Sensitivity;
pub use evidence::TimeRange;
pub use execution::AgentStepRequest;
pub use execution::AgentStepResult;
pub use execution::EffectState;
pub use execution::ExecutionRequest;
pub use execution::ExecutionResult;
pub use execution::ExecutionState;
pub use execution::ExecutionTransition;
pub use execution::StepIntent;
pub use execution::StepResult;
pub use execution_observation::{
    EXECUTION_OBSERVATION_SCHEMA_VERSION, ExecutionAttemptObservation, ExecutionLookupRequest, ExecutionLookupStatus,
    ExecutionLookupView, ExecutionObservationEvent, ExecutionObservationEventKind, ExecutionObservationFact,
    ExecutionObservationReason, ExecutionObservationSource, ExecutionObservationState, ExecutionObservationView,
    ExecutionReceiptReference, ExecutionStepObservation, ExecutionVerificationObservation, ExecutionWindowProofState,
    ExecutionWorkloadEvidence, ExecutionWorkloadPhase, MAX_EXECUTION_OBSERVATION_ATTEMPTS,
    MAX_EXECUTION_OBSERVATION_STEPS, MAX_EXECUTION_OBSERVATION_TIMELINE, MAX_EXECUTION_OBSERVATION_VERIFICATIONS,
    MAX_PLAN_EXECUTION_RECEIPTS, PlanExecutionPage, VerificationProofOrigin,
};
pub use fencing::ActivateLeaseRequest;
pub use fencing::BeginLeaseTakeoverRequest;
pub use fencing::BeginLeaseTakeoverResponse;
pub use fencing::ExecutorLease;
pub use fencing::FenceAck;
pub use fencing::GrantVerification;
pub use fencing::IssueFenceGrantRequest;
pub use fencing::LEASE_AUTHORITY_SCHEMA_VERSION;
pub use fencing::LeaseEpoch;
pub use fencing::LeaseFenceGrant;
pub use fencing::LeaseState;
pub use fencing::ReconcileGrant;
pub use fencing::VerifyExecutionRequest;
pub use fencing::VerifyFenceGrantRequest;
pub use fencing::VerifyReconcileGrantRequest;
pub use finops::FINOPS_SCHEMA_VERSION;
pub use finops::FinOpsAllocationMode;
pub use finops::FinOpsAllocationPolicy;
pub use finops::FinOpsAnomaly;
pub use finops::FinOpsBudget;
pub use finops::FinOpsBudgetDecision;
pub use finops::FinOpsBudgetPeriod;
pub use finops::FinOpsBudgetScopeKind;
pub use finops::FinOpsCostEntry;
pub use finops::FinOpsCostSource;
pub use finops::FinOpsDegradation;
pub use finops::FinOpsForecast;
pub use finops::FinOpsReport;
pub use finops::FinOpsShowbackRow;
pub use finops::FinOpsWorkClass;
pub use finops::FinOpsWorkloadKind;
pub use fleet::ClusterRegistration;
pub use fleet::ClusterRegistrationState;
pub use fleet::ComplianceFinding;
pub use fleet::ComplianceFindingState;
pub use fleet::ComplianceSeverity;
pub use fleet::CostAllocationKey;
pub use fleet::DataResidencyClass;
pub use fleet::FLEET_SCHEMA_VERSION;
pub use fleet::Fleet;
pub use fleet::FleetAccessProfile;
pub use fleet::FleetAssetIndex;
pub use fleet::FleetEnvironment;
pub use fleet::FleetInspectionRun;
pub use fleet::FleetInspectionState;
pub use fleet::FleetOnboardingAssessment;
pub use fleet::FleetQuotaDecisionRecord;
pub use fleet::FleetQuotaResource;
pub use fleet::FleetQuotaWorkKind;
pub use fleet::FleetRegion;
pub use fleet::FleetTenant;
pub use fleet::QuotaLimits;
pub use fleet::QuotaPolicy;
pub use fleet::QuotaUsage;
pub use fleet::RegionalEndpoint;
pub use fleet::RegionalEndpointHealth;
pub use fleet::RegionalEndpointKind;
pub use governance::GOVERNANCE_SCHEMA_VERSION;
pub use governance::GovernanceAccessPath;
pub use governance::GovernanceActorKind;
pub use governance::GovernanceAdmission;
pub use governance::GovernanceArtifact;
pub use governance::GovernanceDependency;
pub use governance::GovernanceEvent;
pub use governance::GovernanceImpact;
pub use governance::GovernanceImpactKind;
pub use governance::GovernanceLifecycleState;
pub use governance::GovernanceObjectKind;
pub use governance::GovernanceSignature;
pub use governance::GovernanceSignaturePayload;
pub use governance::GovernanceVersion;
pub use hypothesis_assessment::{HypothesisAssessment, HypothesisAssessmentConclusion, InvestigationStopReason};
pub use ids::ActionItemId;
pub use ids::ActionPlanId;
pub use ids::AlertEventId;
pub use ids::ApprovalId;
pub use ids::AssetSnapshotId;
pub use ids::AuditEventId;
pub use ids::AutomationFeedbackId;
pub use ids::AutomationRunId;
pub use ids::AutonomyCohortId;
pub use ids::AutonomyOutcomeId;
pub use ids::AutonomyPolicyId;
pub use ids::AutonomySampleId;
pub use ids::BaselineId;
pub use ids::CapabilityVerificationId;
pub use ids::ChangePointId;
pub use ids::ChangeScheduleId;
pub use ids::ChangeWindowId;
pub use ids::ClusterId;
pub use ids::ComplianceFindingId;
pub use ids::ConnectorSessionId;
pub use ids::ConversationAnswerRevisionId;
pub use ids::ConversationId;
pub use ids::ConversationTurnId;
pub use ids::CorrelationId;
pub use ids::CriticReviewId;
pub use ids::DiagnosisRevisionId;
pub use ids::DrActionItemId;
pub use ids::DrBackupAssetId;
pub use ids::DrExerciseId;
pub use ids::DrFindingId;
pub use ids::DrPlanId;
pub use ids::DynamicSafetyDecisionId;
pub use ids::EnterpriseIntegrationEventId;
pub use ids::EvidenceId;
pub use ids::ExecutionId;
pub use ids::ExecutionStepId;
pub use ids::FinOpsAllocationPolicyId;
pub use ids::FinOpsBudgetId;
pub use ids::FinOpsCostEntryId;
pub use ids::FinOpsDecisionId;
pub use ids::FleetId;
pub use ids::FleetInspectionRunId;
pub use ids::FleetOnboardingAssessmentId;
pub use ids::FleetQuotaDecisionId;
pub use ids::FleetReleaseId;
pub use ids::ForecastId;
pub use ids::GovernanceAdmissionId;
pub use ids::GovernanceArtifactId;
pub use ids::GovernanceEventId;
pub use ids::GovernanceVersionId;
pub use ids::HealthSnapshotId;
pub use ids::IncidentId;
pub use ids::IncidentRelationId;
pub use ids::InspectionRunId;
pub use ids::IntegrationDeliveryId;
pub use ids::IntegrationTargetId;
pub use ids::InvestigationId;
pub use ids::KnowledgeChunkId;
pub use ids::KnowledgeItemId;
pub use ids::LeaseId;
pub use ids::ModelInvocationId;
pub use ids::ModelProfileId;
pub use ids::NotificationDeliveryId;
pub use ids::NotificationTargetId;
pub use ids::OnCallOwnerId;
pub use ids::PlanStepId;
pub use ids::PolicyDecisionId;
pub use ids::PostmortemId;
pub use ids::PostmortemRevisionId;
pub use ids::QueryId;
pub use ids::QuotaPolicyId;
pub use ids::ReadinessReportId;
pub use ids::RecommendationId;
pub use ids::RecoveryCheckpointId;
pub use ids::RegionId;
pub use ids::ReleaseId;
pub use ids::ReleaseReportId;
pub use ids::ResourceLockId;
pub use ids::ResourceQuarantineId;
pub use ids::RunbookId;
pub use ids::RunbookStepId;
pub use ids::SimulationId;
pub use ids::TenantId;
pub use ids::TimelineEventId;
pub use ids::TopologyEdgeId;
pub use ids::TopologySnapshotId;
pub use ids::{
    HypothesisAssessmentId, InvestigationCommandId, InvestigationRunId, InvestigationRunRevisionId,
    InvestigationStepId, StepAttemptId,
};
pub use incident::Incident;
pub use incident::IncidentStatus;
pub use incident::IncidentTransition;
pub use incident_handoff::{
    HandoffEventKind, HandoffNotes, HandoffNotificationTarget, HandoffRevision, HandoffRevisionKind,
    IncidentHandoffCommand, IncidentHandoffPage, IncidentHandoffVersion,
};
pub use integration::CmdbSnapshot;
pub use integration::ENTERPRISE_INTEGRATION_EVENT_SCHEMA_VERSION;
pub use integration::EnterpriseIntegrationEvent;
pub use integration::EnterpriseIntegrationEventKind;
pub use integration::EnterpriseIntegrationPayload;
pub use integration::ExternalApprovalInput;
pub use integration::GitOpsSnapshot;
pub use integration::INTEGRATION_DELIVERY_SCHEMA_VERSION;
pub use integration::IntegrationAdapterKind;
pub use integration::IntegrationDataClass;
pub use integration::IntegrationDelivery;
pub use integration::IntegrationDeliveryStatus;
pub use integration::IntegrationEventKind;
pub use integration::IntegrationHealth;
pub use integration::IntegrationHealthStatus;
pub use integration::IntegrationOperationalPolicy;
pub use integration::IntegrationSpiCapability;
pub use integration::IntegrationTarget;
pub use integration::ItsmTicketLink;
pub use integration::ReleasePipelineEvent;
pub use investigation_command::{
    CreateInvestigationRunRequest, CreateInvestigationRunResponse, InvestigationAnswerSource, InvestigationCommand,
    InvestigationCommandClassification, InvestigationCommandReceipt, InvestigationCommandRequest,
    InvestigationRefinement,
};
pub use investigation_counter::{InvestigationControlEpoch, InvestigationEventSequence, InvestigationRevision};
pub use investigation_event::{
    INVESTIGATION_RUN_EVENT_PAGE_SCHEMA_VERSION, INVESTIGATION_RUN_EVENT_SCHEMA_VERSION, InvestigationCursorRecovery,
    InvestigationRunEvent, InvestigationRunEventKind, InvestigationRunEventPage,
};
pub use investigation_progress::{
    INVESTIGATION_RUN_REVISION_SCHEMA_VERSION, InvestigationPackResult, InvestigationProgressAcceptance,
    InvestigationRunFinding, SavedInvestigationRunRevision,
};
pub use investigation_run::{
    INVESTIGATION_RUN_SCHEMA_VERSION, InvestigationBudget, InvestigationBudgetCost, InvestigationEvidenceContext,
    InvestigationPackRef, InvestigationRequirementRef, InvestigationResource, InvestigationRun,
    InvestigationRunContext, InvestigationRunPermission, InvestigationRunScope, InvestigationRunStatus,
};
pub use investigation_run_error::InvestigationRunFailure;
pub use investigation_run_view::{
    InvestigationRunBudgetUsage, InvestigationRunCommandAvailability, InvestigationRunCommandKind,
    InvestigationRunControlBlockReason, InvestigationRunControls, InvestigationRunCreationOptions,
    InvestigationRunListPage, InvestigationRunSummary,
};
pub use investigation_step::{
    InvestigationInterruptAttemptRequest, InvestigationInterruptionAcceptance, InvestigationInterruptionReason,
    InvestigationResultAcceptance, InvestigationResultDisposition, InvestigationStep, InvestigationStepAdmission,
    InvestigationStepAttempt, InvestigationStepFailure, InvestigationStepInterruption, InvestigationStepKind,
    InvestigationStepOutcome, InvestigationStepResult, InvestigationStepSpec,
};
pub use knowledge::{
    ImportKnowledgeRequest, KnowledgeChunkView, KnowledgeFeedbackRecord, KnowledgeFeedbackRequest,
    KnowledgeHistoryPage, KnowledgeImportResult, KnowledgePage, KnowledgePostmortemLineage, KnowledgeReviewEventKind,
    KnowledgeReviewRecord, KnowledgeReviewRequest, KnowledgeSearchBinding, KnowledgeSearchBounds, KnowledgeSearchPage,
    KnowledgeValidity,
};
pub use notification::NotificationChannel;
pub use notification::NotificationDelivery;
pub use notification::NotificationDeliveryStatus;
pub use notification::NotificationTarget;
pub use notification::OnCallOwner;
pub use operations::AssetKind;
pub use operations::AssetSnapshot;
pub use operations::Conversation;
pub use operations::ConversationAnswerMode;
pub use operations::ConversationAnswerRevision;
pub use operations::ConversationCitation;
pub use operations::ConversationQueryIntent;
pub use operations::ConversationQueryKind;
pub use operations::ConversationStatus;
pub use operations::ConversationTurn;
pub use operations::ConversationTurnStatus;
pub use operations::DiagnosisRevision;
pub use operations::InspectionRun;
pub use operations::InspectionStatus;
pub use operations::InspectionTemplate;
pub use operations::Investigation;
pub use operations::InvestigationDiagnosisRevision;
pub use operations::InvestigationDiagnosisStatus;
pub use operations::InvestigationStatus;
pub use operations::KnowledgeFeedbackKind;
pub use operations::KnowledgeItem;
pub use operations::KnowledgeReviewStatus;
pub use operations::ModelInvocationPurpose;
pub use operations::ModelInvocationRecord;
pub use operations::Recommendation;
pub use operations::RecommendationStatus;
pub use operations::TimelineEvent;
pub use operations::TopologyEdge;
pub use operations::TopologyRelation;
pub use operations::WorkflowActor;
pub use operations::{CitedModelAnswer, contains_sensitive_model_output};
pub use operator_workbench::IncidentOperationRequest;
pub use operator_workbench::IncidentOperationResult;
pub use operator_workbench::IncidentOperationsState;
pub use operator_workbench::IncidentSlaState;
pub use operator_workbench::OperationsFinding;
pub use operator_workbench::OperationsReport;
pub use operator_workbench::OperationsReportWindow;
pub use operator_workbench::ShiftHandoffSummary;
pub use operator_workbench::ShiftIncidentActivity;
pub use operator_workbench::ShiftIncidentGroup;
pub use plan::ActionPlan;
pub use plan::ActionPlanDraft;
pub use plan::ManualRunbookDraft;
pub use plan::PlanStatus;
pub use plan::PlanStep;
pub use policy::PolicyDecision;
pub use policy::PolicyEffect;
pub use postmortem::ActionItem;
pub use postmortem::ActionItemStatus;
pub use postmortem::PostmortemConclusion;
pub use postmortem::PostmortemDraft;
pub use postmortem::PostmortemRevision;
pub use postmortem::PostmortemStatus;
pub use prediction::AnomalyAssessment;
pub use prediction::AnomalyBaseline;
pub use prediction::BacklogEta;
pub use prediction::CapacityForecast;
pub use prediction::ChangePoint;
pub use prediction::ClusterForecastReport;
pub use prediction::ForecastAccuracy;
pub use prediction::ForecastPoint;
pub use prediction::ForecastQuality;
pub use prediction::ForecastStatus;
pub use prediction::ForecastTrend;
pub use prediction::ForecastWindow;
pub use prediction::Seasonality;
pub use prediction::{
    ForecastBacktest, ForecastRegime, ForecastRegimeScore, ForecastWarningGate, WorkloadForecastGate,
};
pub use prediction::{ForecastInput, ForecastInputOrigin};
pub use readiness::DrReadinessReport;
pub use readiness::ReadinessFinding;
pub use readiness::ReadinessFindingSeverity;
pub use readiness::ReadinessStatus;
pub use readiness::UpgradeReadinessReport;
pub use release::FleetRelease;
pub use release::FleetReleaseBatch;
pub use release::FleetReleaseReport;
pub use release::FleetReleaseStatus;
pub use release::FleetReleaseTarget;
pub use release::FleetReleaseTargetState;
pub use release::ReleaseObservation;
pub use release::ReleaseObservationPhase;
pub use release::ReleaseReadinessSnapshot;
pub use release::ReleaseReport;
pub use release::ReleaseStatus;
pub use release::ReleaseWorkflow;
pub use resource::ConsumerLagTarget;
pub use resource::ResourceQuarantine;
pub use runbook::ChangeConflict;
pub use runbook::ChangeConflictCode;
pub use runbook::ChangeSchedule;
pub use runbook::ChangeScheduleStatus;
pub use runbook::ChangeWindow;
pub use runbook::ChangeWindowKind;
pub use runbook::CompensationEdge;
pub use runbook::CompensationTrigger;
pub use runbook::ManualGate;
pub use runbook::RunbookCondition;
pub use runbook::RunbookConditionOperator;
pub use runbook::RunbookDefinition;
pub use runbook::RunbookStep;
pub use runbook::RunbookStepBody;
pub use runbook::RunbookStepPlanBinding;
/// Parsed semantic version used to order descriptor revisions.
pub use semver::Version as DescriptorVersion;
pub use simulation::SimulationKind;
pub use simulation::SimulationStatus;
pub use simulation::WhatIfSimulation;
pub use simulation::WhatIfSimulationRequest;
pub use slo::BurnRateSeverity;
pub use slo::BurnRateWindowResult;
pub use slo::ClusterHealthReport;
pub use slo::FleetClusterHealth;
pub use slo::FleetHealthReport;
pub use slo::HealthDataQuality;
pub use slo::HealthDimensionScore;
pub use slo::HealthOperationalState;
pub use slo::HealthRecentChange;
pub use slo::HealthStatus;
pub use slo::IncidentHealthSummary;
pub use slo::SliHealth;
pub use slo::SloDimension;
pub use topology::TopologyNode;
pub use topology::TopologySnapshot;
pub use verification::EXECUTION_VERIFICATION_SCHEMA_VERSION;
pub use verification::ExecutionSliBinding;
pub use verification::ExecutionSliObservation;
pub use verification::ExecutionSliQuery;
pub use verification::ExecutionSliSourceFacts;
pub use verification::VerificationOutcome;
pub use verification::VerificationResult;
pub use verification_window::{
    VERIFICATION_WINDOW_PROOF_SCHEMA_VERSION, VerificationWindowPolicy, VerificationWindowProof,
    VerificationWindowSample,
};
pub use version::SchemaVersion;

/// UTC timestamp type used by cross-crate SRE contracts.
pub type SreTimestamp = chrono::DateTime<chrono::Utc>;

/// JSON value type used by closed, schema-validated contract fields.
pub type ContractJsonValue = serde_json::Value;

/// Business schema family for canonical evidence.
pub const EVIDENCE_SCHEMA_FAMILY: &str = "rocketmq-sre.evidence";

/// Current canonical evidence schema major.
pub const EVIDENCE_SCHEMA_MAJOR: u16 = 1;

/// Current canonical evidence schema minor.
pub const EVIDENCE_SCHEMA_MINOR: u16 = 0;

/// Returns the schema version emitted by Phase 00 evidence producers.
#[must_use]
pub fn current_evidence_schema() -> SchemaVersion {
    SchemaVersion::new(EVIDENCE_SCHEMA_FAMILY, EVIDENCE_SCHEMA_MAJOR, EVIDENCE_SCHEMA_MINOR)
}
pub use agent::AdvanceFenceRequest;
pub use agent::AdvanceFenceResponse;
pub use agent::AgentDispatchAuthorization;
pub use agent::AgentDispatchRequest;
pub use agent::AgentDispatchResponse;
pub use agent::AgentReadRequest;
pub use agent::AgentReadResult;
pub use agent::EXECUTION_AGENT_AUDIENCE;
pub use agent::EXECUTION_AGENT_RECONCILE_AUDIENCE;
pub use agent::EXECUTION_AGENT_SCHEMA_VERSION;
pub use agent::ExecutionAgentCapabilities;
pub use agent::LoggerTargetIdentity;
pub use agent::ReconcileEffectRequest;
pub use agent::ReconcileEffectResponse;
pub use agent::ReconcileEffectState;
pub use correlation::IncidentRelation;
pub use correlation::IncidentRelationKind;
pub use correlation::TimelineEventKind;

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

use std::backtrace::Backtrace;
use std::error::Error;
use std::fmt;
use std::panic::Location;
use std::path::Path;
use std::sync::Arc;

use rocketmq_error::CanonicalCondition;
use rocketmq_error::DiagnosticView;
use rocketmq_error::Error as CanonicalError;
use rocketmq_error::ErrorCode;
use rocketmq_error::ErrorContext;
use rocketmq_error::ErrorDescriptor;
use rocketmq_error::PublicErrorView;
use rocketmq_error::RecognizedError;
use rocketmq_error::RecoveryHint;
use rocketmq_error::SharedError;

use crate::resource_budget::BudgetDimension;

/// Alias for an operational runtime result.
pub type RuntimeResult<T> = Result<T, RuntimeError>;

/// A closed, low-cardinality runtime operation identifier.
///
/// Runtime failures carry this value instead of caller-provided text so that
/// diagnostics remain aggregatable and cannot disclose request, path, or
/// configuration values. The named variants are operations this crate
/// performs. A crate built on the runtime labels its own operations with
/// [`Self::External`] instead of adding variants here.
///
/// New runtime operations may be added in a minor release, so a `match`
/// outside this crate needs a wildcard arm.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
#[non_exhaustive]
pub enum RuntimeOperation {
    /// Builds an owned Tokio runtime.
    BuildTokioRuntime,
    /// Loads a runtime configuration file.
    LoadConfigFile,
    /// Deserializes a runtime configuration file.
    DeserializeConfigFile,
    /// Detects the process memory limit.
    DetectProcessMemoryLimit,
    /// Resolves the managed memory budget from the effective limit.
    ResolveManagedMemoryBudget,
    /// Reads a file.
    ReadFile,
    /// Reads a file before creating a backup.
    ReadFileBackup,
    /// Renames a damaged file so that its content is kept.
    SetAsideFile,
    /// Persists metadata through a compatibility filesystem path.
    PersistMetadata,
    /// Creates a metadata parent directory.
    MetadataCreateParent,
    /// Creates a metadata temporary file.
    MetadataCreateTemporary,
    /// Writes a metadata temporary file.
    MetadataWriteTemporary,
    /// Synchronizes a metadata temporary file.
    MetadataSyncTemporary,
    /// Replaces a metadata target file.
    MetadataReplaceTarget,
    /// Synchronizes a metadata parent directory.
    MetadataSyncParent,
    /// Removes a metadata temporary file.
    MetadataRemoveTemporary,
    /// Waits for metadata durability.
    WaitForDurableMetadata,
    /// Admits a metadata snapshot.
    AdmitMetadataSnapshot,
    /// Admits metadata work.
    AdmitMetadataOperation,
    /// Admits metadata bytes.
    AdmitMetadataBytes,
    /// Uses a stopped metadata worker.
    MetadataWorkerStopped,
    /// Uses a closed metadata actor.
    MetadataIoClosed,
    /// Registers the SIGTERM handler.
    RegisterSigtermHandler,
    /// Registers the SIGINT handler.
    RegisterSigintHandler,
    /// Waits for an operating-system signal.
    WaitForSignal,
    /// Creates a task-group child.
    CreateTaskGroupChild,
    /// Spawns a task-group task.
    SpawnTaskGroupTask,
    /// Spawns a service task.
    SpawnServiceTask,
    /// Spawns a scheduler task.
    SpawnSchedulerTask,
    /// Uses the ambient runtime context.
    RuntimeContext,
    /// Starts a service lifecycle.
    StartServiceLifecycle,
    /// Uses a service lifecycle task group.
    ServiceLifecycleTaskGroup,
    /// Binds a service health probe.
    BindServiceHealthProbe,
    /// Inspects a service health probe.
    InspectServiceHealthProbe,
    /// Marks a service ready.
    MarkServiceReady,
    /// Suspends service readiness.
    SuspendServiceReadiness,
    /// Restores service readiness.
    RestoreServiceReadiness,
    /// Shuts down an owned runtime from a blocking caller.
    ShutdownRuntimeBlocking,
    /// Performs blocking executor admission.
    BlockingQueueAdmission,
    /// Runs a blocking task.
    RunBlockingTask,
    /// Waits for a blocking task deadline.
    BlockingTaskDeadline,
    /// Waits for a blocking task.
    BlockingTask,
    /// Uses an unsupported blocking executor kind.
    BlockingExecutorKind,
    /// Waiting for an isolated blocking executor to release its work.
    ShutdownBlockingExecutor,
    /// Clears completed scheduled registrations.
    ClearCompletedSchedules,
    /// Registers a scheduled task.
    RegisterScheduledTask,
    /// Spawns an operation.
    SpawnOperation,
    /// Validates an operation owner.
    OperationOwner,
    /// Performs metadata I/O through an adapter.
    MetadataIo,
    /// Reads service lifecycle environment configuration.
    ServiceLifecycleEnvironment,
    /// Parses a service lifecycle probe address.
    ServiceLifecycleProbeAddress,
    /// Parses a service lifecycle duration.
    ServiceLifecycleDuration,
    /// Validates a service lifecycle duration range.
    ServiceLifecycleDurationRange,
    /// Parses the HTTP methods accepted by the drain probe.
    ServiceLifecycleDrainMethods,
    /// Validates metadata resource targeting.
    MetadataResourceTarget,
    /// An operation owned by a crate that builds on the runtime.
    External(ExternalOperation),
}

impl RuntimeOperation {
    /// Labels an operation owned outside this crate.
    ///
    /// Define the result as a constant so an invalid label fails compilation;
    /// see [`ExternalOperation::new`] for the accepted form.
    ///
    /// # Panics
    ///
    /// Panics when `label` violates the [`ExternalOperation::new`] contract.
    #[must_use]
    pub const fn external(label: &'static str) -> Self {
        Self::External(ExternalOperation::new(label))
    }

    const fn diagnostic_label(self) -> &'static str {
        match self {
            Self::BuildTokioRuntime => "build-tokio-runtime",
            Self::LoadConfigFile => "load-config-file",
            Self::DeserializeConfigFile => "deserialize-config-file",
            Self::DetectProcessMemoryLimit => "detect-process-memory-limit",
            Self::ResolveManagedMemoryBudget => "resolve-managed-memory-budget",
            Self::ReadFile => "read-file",
            Self::ReadFileBackup => "read-file-backup",
            Self::SetAsideFile => "set-aside-file",
            Self::PersistMetadata => "metadata-persistence",
            Self::MetadataCreateParent => "metadata-create-parent",
            Self::MetadataCreateTemporary => "metadata-create-temporary",
            Self::MetadataWriteTemporary => "metadata-write-temporary",
            Self::MetadataSyncTemporary => "metadata-sync-temporary",
            Self::MetadataReplaceTarget => "metadata-replace-target",
            Self::MetadataSyncParent => "metadata-sync-parent",
            Self::MetadataRemoveTemporary => "metadata-remove-temporary",
            Self::WaitForDurableMetadata => "wait-for-durable-metadata",
            Self::AdmitMetadataSnapshot => "admit-metadata-snapshot",
            Self::AdmitMetadataOperation => "admit-metadata-operation",
            Self::AdmitMetadataBytes => "admit-metadata-bytes",
            Self::MetadataWorkerStopped => "metadata-worker-stopped",
            Self::MetadataIoClosed => "metadata-io-closed",
            Self::RegisterSigtermHandler => "register-sigterm-handler",
            Self::RegisterSigintHandler => "register-sigint-handler",
            Self::WaitForSignal => "wait-for-signal",
            Self::CreateTaskGroupChild => "create-task-group-child",
            Self::SpawnTaskGroupTask => "spawn-task-group-task",
            Self::SpawnServiceTask => "spawn-service-task",
            Self::SpawnSchedulerTask => "spawn-scheduler-task",
            Self::RuntimeContext => "runtime-context",
            Self::StartServiceLifecycle => "start-service-lifecycle",
            Self::ServiceLifecycleTaskGroup => "service-lifecycle-task-group",
            Self::BindServiceHealthProbe => "bind-service-health-probe",
            Self::InspectServiceHealthProbe => "inspect-service-health-probe",
            Self::MarkServiceReady => "mark-service-ready",
            Self::SuspendServiceReadiness => "suspend-service-readiness",
            Self::RestoreServiceReadiness => "restore-service-readiness",
            Self::ShutdownRuntimeBlocking => "shutdown-runtime-blocking",
            Self::BlockingQueueAdmission => "blocking-queue-admission",
            Self::RunBlockingTask => "run-blocking-task",
            Self::BlockingTaskDeadline => "blocking-task-deadline",
            Self::BlockingTask => "blocking-task",
            Self::BlockingExecutorKind => "blocking-executor-kind",
            Self::ShutdownBlockingExecutor => "shutdown-blocking-executor",
            Self::ClearCompletedSchedules => "clear-completed-schedules",
            Self::RegisterScheduledTask => "register-scheduled-task",
            Self::SpawnOperation => "spawn-operation",
            Self::OperationOwner => "operation-owner",
            Self::MetadataIo => "metadata-io",
            Self::ServiceLifecycleEnvironment => "service-lifecycle-environment",
            Self::ServiceLifecycleProbeAddress => "service-lifecycle-probe-address",
            Self::ServiceLifecycleDuration => "service-lifecycle-duration",
            Self::ServiceLifecycleDurationRange => "service-lifecycle-duration-range",
            Self::ServiceLifecycleDrainMethods => "service-lifecycle-drain-methods",
            Self::MetadataResourceTarget => "metadata-resource-target",
            Self::External(operation) => operation.label(),
        }
    }
}

impl fmt::Display for RuntimeOperation {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter.write_str(self.diagnostic_label())
    }
}

/// A static, low-cardinality label for an operation owned outside this crate.
///
/// A crate built on the runtime reports failures of its own operations with
/// [`RuntimeOperation::External`], so this crate does not need a variant for
/// every consumer. A label is a string literal in lowercase kebab case: it stays
/// aggregatable and cannot carry request, path, or configuration text.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub struct ExternalOperation(&'static str);

impl ExternalOperation {
    /// The longest accepted label, in bytes.
    pub const MAX_LABEL_BYTES: usize = 64;

    /// Creates a label for an operation owned outside this crate.
    ///
    /// Define the result as a constant so an invalid label fails compilation
    /// instead of panicking at run time.
    ///
    /// # Panics
    ///
    /// Panics when `label` is empty, longer than [`Self::MAX_LABEL_BYTES`],
    /// starts or ends with a hyphen, or contains anything other than lowercase
    /// ASCII letters, digits, and hyphens. Labels are programmer-owned static
    /// identifiers, not runtime input.
    #[must_use]
    pub const fn new(label: &'static str) -> Self {
        assert!(
            is_valid_external_label(label),
            "external operation labels are 1-64 bytes of lowercase ASCII letters, digits, and inner hyphens"
        );
        Self(label)
    }

    /// Returns the label reported in diagnostics.
    #[must_use]
    pub const fn label(self) -> &'static str {
        self.0
    }
}

const fn is_valid_external_label(label: &str) -> bool {
    let bytes = label.as_bytes();
    if bytes.is_empty() || bytes.len() > ExternalOperation::MAX_LABEL_BYTES {
        return false;
    }
    if bytes[0] == b'-' || bytes[bytes.len() - 1] == b'-' {
        return false;
    }
    let mut index = 0;
    while index < bytes.len() {
        let byte = bytes[index];
        if !(byte.is_ascii_lowercase() || byte.is_ascii_digit() || byte == b'-') {
            return false;
        }
        index += 1;
    }
    true
}

/// A closed identifier for a deterministic runtime contract rule.
///
/// New rules may be added in a minor release, so a `match` outside this crate
/// needs a wildcard arm.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
#[non_exhaustive]
pub enum RuntimeContractPolicy {
    /// The configured maximum blocking threads is outside its supported range.
    MaxBlockingThreadsWithinSupportedRange,
    /// The configured worker-thread count must be positive.
    WorkerThreadsPositive,
    /// The configured maximum blocking-thread count must be positive.
    MaxBlockingThreadsPositive,
    /// The configured runtime thread name must not be blank.
    ThreadNameNotBlank,
    /// The configured runtime thread-stack size must be positive.
    ThreadStackSizePositive,
    /// The configured scheduler event interval must be positive.
    EventIntervalPositive,
    /// The blocking lane concurrency must be positive.
    BlockingMaxConcurrencyPositive,
    /// The blocking lane queue depth must be positive.
    BlockingMaxQueueDepthPositive,
    /// The combined blocking timeout must be representable.
    BlockingTimeoutRepresentable,
    /// The global blocking capacity must cover every lane.
    BlockingGlobalCapacityCoversLanes,
    /// A service-context scope must not be blank.
    ServiceContextScopeNotBlank,
    /// An explicitly configured process memory limit must be positive.
    ConfiguredMemoryLimitPositive,
    /// A process-memory fraction must be positive and bounded.
    MemoryFractionPositiveAndBounded,
    /// A managed-memory ratio must be positive and bounded.
    ManagedMemoryRatioPositiveAndBounded,
    /// Managed-memory headroom must leave a positive effective limit.
    ManagedMemoryHeadroomBelowEffectiveLimit,
    /// The managed memory budget must be positive.
    ManagedMemoryBudgetPositive,
    /// A critical failure subscription capacity must be positive.
    CriticalFailureSubscriptionCapacityPositive,
    /// The metadata I/O operation count must be positive.
    MetadataMaxPendingOperationsPositive,
    /// The metadata I/O byte capacity must be positive.
    MetadataMaxPendingBytesPositive,
    /// The metadata I/O blocking timeout must be positive.
    MetadataBlockingTaskTimeoutPositive,
}

impl RuntimeContractPolicy {
    const fn diagnostic_label(self) -> &'static str {
        match self {
            Self::MaxBlockingThreadsWithinSupportedRange => "max-blocking-threads-within-supported-range",
            Self::WorkerThreadsPositive => "worker-threads-positive",
            Self::MaxBlockingThreadsPositive => "max-blocking-threads-positive",
            Self::ThreadNameNotBlank => "thread-name-not-blank",
            Self::ThreadStackSizePositive => "thread-stack-size-positive",
            Self::EventIntervalPositive => "event-interval-positive",
            Self::BlockingMaxConcurrencyPositive => "blocking-max-concurrency-positive",
            Self::BlockingMaxQueueDepthPositive => "blocking-max-queue-depth-positive",
            Self::BlockingTimeoutRepresentable => "blocking-timeout-representable",
            Self::BlockingGlobalCapacityCoversLanes => "blocking-global-capacity-covers-lanes",
            Self::ServiceContextScopeNotBlank => "service-context-scope-not-blank",
            Self::ConfiguredMemoryLimitPositive => "configured-limit-must-be-positive",
            Self::MemoryFractionPositiveAndBounded => "fraction-must-be-positive-and-bounded",
            Self::ManagedMemoryRatioPositiveAndBounded => "managed-memory-ratio-positive-and-bounded",
            Self::ManagedMemoryHeadroomBelowEffectiveLimit => "managed-memory-headroom-below-effective-limit",
            Self::ManagedMemoryBudgetPositive => "managed-memory-budget-positive",
            Self::CriticalFailureSubscriptionCapacityPositive => "critical-failure-subscription-capacity-positive",
            Self::MetadataMaxPendingOperationsPositive => "max-pending-operations-positive",
            Self::MetadataMaxPendingBytesPositive => "max-pending-bytes-positive",
            Self::MetadataBlockingTaskTimeoutPositive => "blocking-task-timeout-positive",
        }
    }
}

impl fmt::Display for RuntimeContractPolicy {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter.write_str(self.diagnostic_label())
    }
}

/// A deterministic caller configuration or invariant violation.
///
/// This type deliberately has no operational source or retry metadata. Its
/// fields identify only bounded policy and invariant names; callers must not
/// use it to carry configuration contents.
#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
pub enum RuntimeContractViolation {
    /// A runtime configuration field violated its documented invariant.
    #[error("runtime configuration violates {policy}")]
    InvalidConfiguration {
        /// The closed policy identifier.
        policy: RuntimeContractPolicy,
    },
    /// A resource-budget name is blank.
    #[error("resource budget name must not be blank")]
    EmptyBudgetName,
    /// A resource-budget name is structurally invalid.
    #[error("resource budget name must not contain '/'")]
    InvalidBudgetName,
    /// A budget capacity is zero.
    #[error("resource budget capacity is zero")]
    ZeroBudgetCapacity {
        /// The affected budget dimension.
        dimension: BudgetDimension,
    },
    /// A configured rate has a zero limit or burst.
    #[error("resource budget rate must be positive")]
    ZeroBudgetRate,
    /// A configured budget maximum age is zero.
    #[error("resource budget maximum age must be positive")]
    ZeroBudgetMaxAge,
    /// A reserve exceeds its own capacity.
    #[error("resource budget reserve exceeds capacity")]
    ReserveExceedsBudgetCapacity {
        /// The affected budget dimension.
        dimension: BudgetDimension,
    },
    /// A reserve was configured without the corresponding capacity.
    #[error("resource budget reserve requires capacity")]
    ReserveWithoutBudgetCapacity {
        /// The affected budget dimension.
        dimension: BudgetDimension,
    },
    /// A child limit exceeds its parent limit.
    #[error("resource budget child limit exceeds parent")]
    ChildBudgetExceedsParent {
        /// The affected budget dimension.
        dimension: BudgetDimension,
    },
    /// A child maximum age exceeds its parent maximum age.
    #[error("resource budget child maximum age exceeds parent")]
    ChildBudgetMaxAgeExceedsParent,
    /// A permit was asked to move across unrelated budget trees.
    #[error("resource permit target belongs to a different budget tree")]
    PermitTargetInDifferentTree,
    /// A memory limit input is not a positive finite value.
    #[error("process memory limit violates {policy}")]
    InvalidMemoryLimit {
        /// The closed memory-limit policy identifier.
        policy: RuntimeContractPolicy,
    },
    /// A scheduler definition is invalid.
    #[error("schedule definition violates {policy}")]
    InvalidSchedule {
        /// The closed schedule policy identifier.
        policy: RuntimeContractPolicy,
    },
    /// Metadata actor configuration is invalid.
    #[error("metadata I/O configuration violates {policy}")]
    InvalidMetadataConfiguration {
        /// The closed metadata policy identifier.
        policy: RuntimeContractPolicy,
    },
}

impl RuntimeContractViolation {
    /// Returns a stable contract condition for this deterministic violation.
    #[must_use]
    pub const fn condition(&self) -> CanonicalCondition {
        CanonicalCondition::InvalidArgument
    }
}

/// Why a runtime operation failed, for callers that branch on the reason.
///
/// [`RuntimeError::operation`] names what was attempted; the kind says why it
/// failed. Several kinds share one catalog descriptor: a closed or poisoned
/// owner and a missing runtime context all report
/// `runtime.context.unavailable`, so only the kind tells them apart.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
#[non_exhaustive]
pub enum RuntimeErrorKind {
    /// The owner, operation, lane or worker no longer admits work: it is
    /// shutting down, closed its admission, was cancelled or passed its
    /// deadline.
    Closed,
    /// The owning task group was poisoned by a task panic and rejects new work.
    Poisoned,
    /// A timeout or deadline elapsed while waiting.
    TimedOut,
    /// A bounded queue, budget or capacity is full.
    CapacityExhausted,
    /// The request is not supported, for example a schedule whose policy
    /// contradicts its configuration.
    Unsupported,
    /// A required context is missing or in the wrong state, for example no
    /// current Tokio runtime.
    ContextUnavailable,
    /// The configuration is invalid or could not be loaded.
    Configuration,
    /// An I/O operation failed, including building the Tokio runtime.
    Io,
    /// An unexpected internal failure, including a failed task join.
    Internal,
}

/// Stable, catalog-backed operational runtime failure.
///
/// The facade exposes descriptor identity, a matchable [`RuntimeErrorKind`],
/// closed operation/component labels, a bounded context and an optional
/// typed source. It intentionally does not expose implementation variants.
#[derive(Clone)]
pub struct RuntimeError {
    error: SharedError,
    kind: RuntimeErrorKind,
    operation: RuntimeOperation,
    component: &'static str,
}

impl RuntimeError {
    /// Creates a source-free operational failure.
    #[must_use]
    #[track_caller]
    fn new(
        descriptor: &'static ErrorDescriptor,
        kind: RuntimeErrorKind,
        operation: RuntimeOperation,
        component: &'static str,
    ) -> Self {
        let error = CanonicalError::new(descriptor).with_context(runtime_context(operation, false));
        Self {
            error: Arc::new(error),
            kind,
            operation,
            component,
        }
    }

    /// Creates an operational failure while retaining its typed cause.
    #[must_use]
    #[track_caller]
    fn caused_by(
        descriptor: &'static ErrorDescriptor,
        kind: RuntimeErrorKind,
        operation: RuntimeOperation,
        component: &'static str,
        source: impl Error + Send + Sync + 'static,
    ) -> Self {
        let error = CanonicalError::caused_by(descriptor, source).with_context(runtime_context(operation, true));
        Self {
            error: Arc::new(error),
            kind,
            operation,
            component,
        }
    }

    #[track_caller]
    fn caused_by_file(
        descriptor: &'static ErrorDescriptor,
        kind: RuntimeErrorKind,
        operation: RuntimeOperation,
        path: &Path,
        source: impl Error + Send + Sync + 'static,
    ) -> Self {
        let context =
            runtime_context(operation, true).with_text(rocketmq_error::fields::PATH, path.display().to_string());
        Self {
            error: Arc::new(CanonicalError::caused_by(descriptor, source).with_context(context)),
            kind,
            operation,
            component: "runtime",
        }
    }

    /// Reports `source` as a failure of `operation`.
    ///
    /// The result keeps the descriptor, kind and component of `source` and
    /// retains it as the typed cause.
    #[must_use]
    #[track_caller]
    pub(crate) fn within(operation: RuntimeOperation, source: RuntimeError) -> Self {
        Self::caused_by(source.descriptor(), source.kind, operation, source.component, source)
    }

    /// Returns the catalog descriptor.
    #[must_use]
    pub fn descriptor(&self) -> &'static ErrorDescriptor {
        self.error.descriptor()
    }

    /// Returns the stable catalog code.
    #[must_use]
    pub fn code(&self) -> ErrorCode {
        self.error.code()
    }

    /// Returns the descriptor-owned canonical condition.
    #[must_use]
    pub fn condition(&self) -> CanonicalCondition {
        self.error.condition()
    }

    /// Returns the descriptor-owned recovery hint.
    #[must_use]
    pub fn recovery_hint(&self) -> RecoveryHint {
        self.error.recovery_hint()
    }

    /// Returns why the operation failed.
    #[must_use]
    pub const fn kind(&self) -> RuntimeErrorKind {
        self.kind
    }

    /// Returns the closed operation label.
    #[must_use]
    pub const fn operation(&self) -> RuntimeOperation {
        self.operation
    }

    /// Returns the closed runtime component label.
    #[must_use]
    pub fn component(&self) -> &str {
        self.component
    }

    /// Returns bounded descriptor context.
    #[must_use]
    pub fn context(&self) -> &ErrorContext {
        self.error.context()
    }

    /// Returns the first-promotion caller location.
    #[must_use]
    pub fn location(&self) -> &'static Location<'static> {
        self.error.location()
    }

    /// Returns the catalog-controlled captured backtrace, when enabled.
    #[must_use]
    pub fn backtrace(&self) -> Option<&Backtrace> {
        self.error.backtrace()
    }

    /// Creates a safe public projection when the context matches the descriptor.
    ///
    /// # Errors
    ///
    /// Returns an error only if an internal descriptor/context invariant has
    /// been violated.
    pub fn public_view(&self) -> Result<PublicErrorView<'_>, rocketmq_error::ViewContextViolation> {
        self.error.public_view()
    }

    /// Creates a controlled diagnostic projection when the context matches the descriptor.
    ///
    /// # Errors
    ///
    /// Returns an error only if an internal descriptor/context invariant has
    /// been violated.
    pub fn diagnostic_view(&self) -> Result<DiagnosticView<'_>, rocketmq_error::ViewContextViolation> {
        self.error.diagnostic_view()
    }

    /// Creates an external configuration failure.
    #[must_use]
    #[track_caller]
    pub fn configuration(operation: RuntimeOperation) -> Self {
        Self::new(
            &rocketmq_error::RUNTIME_CONFIGURATION_FAILED,
            RuntimeErrorKind::Configuration,
            operation,
            "runtime",
        )
    }

    /// Creates a configuration-loading failure while retaining its typed source.
    #[must_use]
    #[track_caller]
    pub fn configuration_failure(operation: RuntimeOperation, source: impl Error + Send + Sync + 'static) -> Self {
        Self::caused_by(
            &rocketmq_error::RUNTIME_CONFIGURATION_FAILED,
            RuntimeErrorKind::Configuration,
            operation,
            "runtime",
            source,
        )
    }

    /// Creates a runtime-build failure while retaining the build source.
    #[must_use]
    #[track_caller]
    pub fn build(operation: RuntimeOperation, source: std::io::Error) -> Self {
        Self::caused_by(
            &rocketmq_error::RUNTIME_BUILD_FAILED,
            RuntimeErrorKind::Io,
            operation,
            "runtime",
            source,
        )
    }

    /// Creates an I/O failure while retaining the I/O source.
    #[must_use]
    #[track_caller]
    pub fn io(operation: RuntimeOperation, source: std::io::Error) -> Self {
        Self::caused_by(
            &rocketmq_error::RUNTIME_IO_FAILED,
            RuntimeErrorKind::Io,
            operation,
            "runtime",
            source,
        )
    }

    /// Creates an I/O failure of a file or directory while retaining the I/O source.
    ///
    /// The path is visible in diagnostics only.
    #[must_use]
    #[track_caller]
    pub fn file_io(operation: RuntimeOperation, path: &Path, source: std::io::Error) -> Self {
        Self::caused_by_file(
            &rocketmq_error::RUNTIME_IO_FAILED,
            RuntimeErrorKind::Io,
            operation,
            path,
            source,
        )
    }

    /// Creates a configuration-loading failure of a file while retaining its typed source.
    #[cfg(feature = "config-file")]
    #[track_caller]
    pub(crate) fn configuration_file(
        operation: RuntimeOperation,
        path: &Path,
        source: impl Error + Send + Sync + 'static,
    ) -> Self {
        Self::caused_by_file(
            &rocketmq_error::RUNTIME_CONFIGURATION_FAILED,
            RuntimeErrorKind::Configuration,
            operation,
            path,
            source,
        )
    }

    /// Creates a runtime-context-unavailable failure.
    #[must_use]
    #[track_caller]
    pub fn context_unavailable(operation: RuntimeOperation) -> Self {
        Self::new(
            &rocketmq_error::RUNTIME_CONTEXT_UNAVAILABLE,
            RuntimeErrorKind::ContextUnavailable,
            operation,
            "runtime",
        )
    }

    /// Creates a failure for an owner, operation or worker that no longer
    /// admits work.
    ///
    /// It shares the `runtime.context.unavailable` descriptor with
    /// [`Self::context_unavailable`]; [`Self::kind`] reports
    /// [`RuntimeErrorKind::Closed`].
    #[must_use]
    #[track_caller]
    pub fn closed(operation: RuntimeOperation) -> Self {
        Self::new(
            &rocketmq_error::RUNTIME_CONTEXT_UNAVAILABLE,
            RuntimeErrorKind::Closed,
            operation,
            "runtime",
        )
    }

    /// Creates a failure for a task group poisoned by a task panic.
    #[must_use]
    #[track_caller]
    pub(crate) fn poisoned(operation: RuntimeOperation) -> Self {
        Self::new(
            &rocketmq_error::RUNTIME_CONTEXT_UNAVAILABLE,
            RuntimeErrorKind::Poisoned,
            operation,
            "runtime",
        )
    }

    /// Creates an operational capacity-exhausted failure.
    #[must_use]
    #[track_caller]
    pub fn capacity(operation: RuntimeOperation) -> Self {
        Self::new(
            &rocketmq_error::RUNTIME_CAPACITY_EXHAUSTED,
            RuntimeErrorKind::CapacityExhausted,
            operation,
            "runtime",
        )
    }

    /// Creates an operation timeout failure.
    #[must_use]
    #[track_caller]
    pub fn timed_out(operation: RuntimeOperation) -> Self {
        Self::new(
            &rocketmq_error::RUNTIME_OPERATION_TIMED_OUT,
            RuntimeErrorKind::TimedOut,
            operation,
            "runtime",
        )
    }

    /// Creates an unsupported-operation failure.
    #[must_use]
    #[track_caller]
    pub fn unsupported(operation: RuntimeOperation) -> Self {
        Self::new(
            &rocketmq_error::RUNTIME_OPERATION_UNSUPPORTED,
            RuntimeErrorKind::Unsupported,
            operation,
            "runtime",
        )
    }

    /// Creates a task join failure while retaining the join source.
    #[must_use]
    #[track_caller]
    pub fn join(operation: RuntimeOperation, source: tokio::task::JoinError) -> Self {
        Self::caused_by(
            &rocketmq_error::RUNTIME_TASK_JOIN_FAILED,
            RuntimeErrorKind::Internal,
            operation,
            "task",
            source,
        )
    }

    /// Creates the failure of a task whose closure panicked, as [`Self::join`] reports a panicked
    /// Tokio task, keeping the panic message when it is a string.
    #[must_use]
    #[track_caller]
    pub(crate) fn task_panicked(operation: RuntimeOperation, payload: &(dyn std::any::Any + Send)) -> Self {
        let message = payload
            .downcast_ref::<&'static str>()
            .map(|message| (*message).to_string())
            .or_else(|| payload.downcast_ref::<String>().cloned())
            .unwrap_or_else(|| "non-string panic payload".to_string());
        Self::caused_by(
            &rocketmq_error::RUNTIME_TASK_JOIN_FAILED,
            RuntimeErrorKind::Internal,
            operation,
            "task",
            TaskPanicked(message),
        )
    }

    /// Creates an internal runtime failure while retaining a typed source.
    #[must_use]
    #[track_caller]
    pub fn internal(operation: RuntimeOperation, source: impl Error + Send + Sync + 'static) -> Self {
        Self::caused_by(
            &rocketmq_error::RUNTIME_INTERNAL_FAILURE,
            RuntimeErrorKind::Internal,
            operation,
            "runtime",
            source,
        )
    }

    /// Creates a source-free internal runtime failure.
    #[must_use]
    #[track_caller]
    pub fn internal_failure(operation: RuntimeOperation) -> Self {
        Self::new(
            &rocketmq_error::RUNTIME_INTERNAL_FAILURE,
            RuntimeErrorKind::Internal,
            operation,
            "runtime",
        )
    }
}

fn runtime_context(operation: RuntimeOperation, source_present: bool) -> ErrorContext {
    let context = ErrorContext::new().with_text(
        rocketmq_error::fields::OPERATION_DIAGNOSTIC,
        operation.diagnostic_label(),
    );
    if source_present {
        context.with_secret_presence(rocketmq_error::fields::SOURCE_PRESENT)
    } else {
        context
    }
}

impl fmt::Display for RuntimeError {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        fmt::Display::fmt(self.error.as_ref(), formatter)
    }
}

impl fmt::Debug for RuntimeError {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter
            .debug_struct("RuntimeError")
            .field("code", &self.code())
            .field("condition", &self.condition())
            .field("kind", &self.kind)
            .field("operation", &self.operation)
            .field("component", &self.component)
            .field("has_source", &self.error.source().is_some())
            .finish()
    }
}

impl Error for RuntimeError {
    fn source(&self) -> Option<&(dyn Error + 'static)> {
        self.error.source()
    }
}

impl From<std::io::Error> for RuntimeError {
    #[track_caller]
    fn from(source: std::io::Error) -> Self {
        Self::io(RuntimeOperation::ReadFile, source)
    }
}

/// The panic of a task closure, kept as the source of its failure.
#[derive(Debug)]
struct TaskPanicked(String);

impl fmt::Display for TaskPanicked {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(formatter, "task panicked: {}", self.0)
    }
}

impl Error for TaskPanicked {}

/// Recognizes the errors of this crate and of the libraries that it uses for an
/// [`ErrorReport`](rocketmq_error::ErrorReport).
///
/// It knows [`RuntimeError`], failed Tokio tasks, elapsed Tokio timeouts, JSON errors and, with the
/// feature `config-file`, configuration errors. None of them shows the text of the input.
#[must_use]
pub fn recognize_error<'a>(error: &'a (dyn Error + 'static)) -> Option<RecognizedError<'a>> {
    if let Some(error) = error.downcast_ref::<RuntimeError>() {
        return Some(RecognizedError::Canonical(&error.error));
    }
    if let Some(error) = error.downcast_ref::<serde_json::Error>() {
        return Some(RecognizedError::Described(describe_json_error(error).into()));
    }
    if let Some(error) = error.downcast_ref::<tokio::task::JoinError>() {
        let outcome = if error.is_panic() {
            "task panicked"
        } else {
            "task was cancelled"
        };
        return Some(RecognizedError::Described(outcome.into()));
    }
    if error.is::<TaskPanicked>() {
        return Some(RecognizedError::Described("task panicked".into()));
    }
    if error.is::<tokio::time::error::Elapsed>() {
        return Some(RecognizedError::Described("deadline has elapsed".into()));
    }
    #[cfg(feature = "config-file")]
    if let Some(error) = error.downcast_ref::<config::ConfigError>() {
        let description = crate::common::parse_config_file::render_safe_config_error(error);
        return Some(RecognizedError::Described(description.into()));
    }
    None
}

fn describe_json_error(error: &serde_json::Error) -> String {
    let problem = match error.classify() {
        serde_json::error::Category::Io => {
            return match error.io_error_kind() {
                Some(kind) => format!("JSON I/O error: {kind:?}"),
                None => "JSON I/O error".to_owned(),
            };
        }
        serde_json::error::Category::Syntax => "syntax error",
        serde_json::error::Category::Data => "unexpected data",
        serde_json::error::Category::Eof => "unexpected end of input",
    };
    match (error.line(), error.column()) {
        // A value that was not read from text has no position.
        (0, _) => format!("JSON {problem}"),
        (line, column) => format!("JSON {problem} at line {line} column {column}"),
    }
}

#[cfg(test)]
mod tests {
    use std::error::Error as _;
    use std::io;

    use rocketmq_error::CanonicalCondition;
    use rocketmq_error::RecoveryHint;

    use super::*;

    const PERSIST_TEST_METADATA: RuntimeOperation = RuntimeOperation::external("persist-runtime-metadata");
    const TEST_FAILURE: RuntimeOperation = RuntimeOperation::external("test-runtime-failure");

    #[test]
    fn operational_runtime_error_preserves_source_and_catalog_metadata_without_rendering_it() {
        const SENTINEL: &str = "runtime-source-secret";
        let error = RuntimeError::io(PERSIST_TEST_METADATA, io::Error::other(SENTINEL));

        assert_eq!(error.code(), rocketmq_error::RUNTIME_IO_FAILED.code());
        assert_eq!(error.condition(), CanonicalCondition::Internal);
        assert_eq!(error.recovery_hint(), RecoveryHint::OperatorAction);
        assert_eq!(error.operation(), PERSIST_TEST_METADATA);
        assert_eq!(error.component(), "runtime");
        assert!(error
            .source()
            .and_then(|source| source.downcast_ref::<io::Error>())
            .is_some());
        assert!(!error.to_string().contains(SENTINEL));
        assert!(!format!("{error:?}").contains(SENTINEL));
        assert!(error.public_view().is_ok());
        assert!(error.diagnostic_view().is_ok());
    }

    #[test]
    fn runtime_configuration_facade_uses_corrected_boundary_projection() {
        let error = RuntimeError::configuration(RuntimeOperation::LoadConfigFile);
        let public = error.public_view().expect("valid runtime public view");
        let projection = public.projection();

        assert_eq!("runtime.configuration.failed", public.code().as_str());
        assert_eq!(rocketmq_error::HttpStatusCode::BAD_REQUEST, projection.http().status);
        assert_eq!(rocketmq_error::CliExitCode::CONFIG, projection.cli().exit_code);
    }

    #[test]
    fn runtime_clone_shares_source_location_and_backtrace() {
        let caller_line = line!() + 1;
        let error = RuntimeError::internal(PERSIST_TEST_METADATA, io::Error::other("typed leaf"));
        let cloned = error.clone();

        assert!(Arc::ptr_eq(&error.error, &cloned.error));
        assert!(std::ptr::eq(
            error.source().expect("runtime source"),
            cloned.source().expect("cloned runtime source")
        ));
        assert!(error
            .source()
            .and_then(|source| source.downcast_ref::<io::Error>())
            .is_some());
        assert_eq!(error.location().file(), file!());
        assert_eq!(error.location().line(), caller_line);

        match (error.backtrace(), cloned.backtrace()) {
            (Some(left), Some(right)) => assert!(std::ptr::eq(left, right)),
            (None, None) => {}
            _ => panic!("a clone must share the canonical backtrace state"),
        }
    }

    #[test]
    fn operation_debug_output_is_closed_for_sentinel_control_and_unbounded_text() {
        let error = RuntimeError::internal_failure(TEST_FAILURE);
        let debug = format!("{error:?}");
        let control = "\u{0000}\u{001b}[31m";
        let unbounded = "unbounded-operation-".repeat(4096);

        assert!(debug.contains("test-runtime-failure"));
        assert!(!debug.contains("runtime-source-secret"));
        assert!(!debug.contains("operation_diagnostic"));
        assert!(!debug.contains(control));
        assert!(!debug.contains(&unbounded));

        let constructor: fn(RuntimeOperation) -> RuntimeError = RuntimeError::internal_failure;
        assert_eq!(constructor(TEST_FAILURE).operation(), TEST_FAILURE);
    }

    #[test]
    fn an_external_operation_reports_its_own_label() {
        const INITIALIZE_COMPONENT: RuntimeOperation = RuntimeOperation::external("initialize-component-2");

        assert_eq!(INITIALIZE_COMPONENT.to_string(), "initialize-component-2");
        assert_eq!(
            INITIALIZE_COMPONENT,
            RuntimeOperation::External(ExternalOperation::new("initialize-component-2"))
        );
        assert_ne!(INITIALIZE_COMPONENT, RuntimeOperation::external("start-component"));
        let error = RuntimeError::closed(INITIALIZE_COMPONENT);
        assert_eq!(error.operation(), INITIALIZE_COMPONENT);
        assert_eq!(error.kind(), RuntimeErrorKind::Closed);
    }

    fn report(error: &(dyn Error + 'static)) -> String {
        rocketmq_error::register_error_recognizer(recognize_error);
        rocketmq_error::ErrorReport::new(error).to_string()
    }

    #[test]
    fn a_report_shows_the_position_in_json_and_not_its_text() {
        let unexpected = serde_json::from_str::<Vec<u32>>("[1,\n\"JSON_REPORT_CANARY\"]").unwrap_err();
        assert!(unexpected.to_string().contains("JSON_REPORT_CANARY"));
        let error = RuntimeError::internal(PERSIST_TEST_METADATA, unexpected);
        let text = report(&error);
        assert!(
            text.contains(" [operation=persist-runtime-metadata] at error.rs:"),
            "{text}"
        );
        assert!(text.ends_with(" <- JSON unexpected data at line 2 column 20"), "{text}");

        let cut = serde_json::from_str::<Vec<u32>>("[1,").unwrap_err();
        assert_eq!(report(&cut), "JSON unexpected end of input at line 1 column 3");
        let syntax = serde_json::from_str::<Vec<u32>>("[1;").unwrap_err();
        assert_eq!(report(&syntax), "JSON syntax error at line 1 column 3");
        let read = serde_json::Error::io(io::Error::from(io::ErrorKind::BrokenPipe));
        assert_eq!(report(&read), "JSON I/O error: BrokenPipe");
    }

    #[tokio::test]
    async fn a_report_tells_how_a_task_ended_and_not_its_panic_message() {
        let handle = tokio::spawn(async { panic!("TASK_REPORT_CANARY") });
        let panicked: tokio::task::JoinError = handle.await.map(|(): ()| ()).unwrap_err();
        let text = report(&RuntimeError::join(TEST_FAILURE, panicked));
        assert!(text.ends_with(" <- task panicked"), "{text}");

        let text = report(&RuntimeError::task_panicked(TEST_FAILURE, &"TASK_REPORT_CANARY"));
        assert!(text.ends_with(" <- task panicked"), "{text}");

        let handle = tokio::spawn(std::future::pending::<()>());
        handle.abort();
        assert_eq!(report(&handle.await.unwrap_err()), "task was cancelled");

        let elapsed = tokio::time::timeout(std::time::Duration::ZERO, std::future::pending::<()>()).await;
        assert_eq!(report(&elapsed.unwrap_err()), "deadline has elapsed");
    }

    #[test]
    fn external_operation_labels_accept_only_bounded_kebab_case() {
        let longest = "a".repeat(ExternalOperation::MAX_LABEL_BYTES);
        assert!(is_valid_external_label(&longest));
        assert!(is_valid_external_label("admit-kv-mutation-bytes"));
        assert!(is_valid_external_label("ha-runtime"));

        let too_long = "a".repeat(ExternalOperation::MAX_LABEL_BYTES + 1);
        for invalid in [
            "",
            too_long.as_str(),
            "-leading",
            "trailing-",
            "Upper-case",
            "under_score",
            "white space",
            "control\u{001b}",
            "path/segment",
            "non-ascii-é",
        ] {
            assert!(!is_valid_external_label(invalid), "{invalid:?} must be rejected");
        }
    }

    #[test]
    #[should_panic(expected = "external operation labels")]
    fn a_runtime_constructed_invalid_label_is_rejected() {
        let _ = ExternalOperation::new("Invalid Label");
    }

    #[test]
    fn each_constructor_reports_a_matchable_kind() {
        let cases = [
            (
                RuntimeError::configuration(RuntimeOperation::LoadConfigFile),
                RuntimeErrorKind::Configuration,
            ),
            (
                RuntimeError::build(RuntimeOperation::BuildTokioRuntime, io::Error::other("build")),
                RuntimeErrorKind::Io,
            ),
            (
                RuntimeError::io(RuntimeOperation::ReadFile, io::Error::other("read")),
                RuntimeErrorKind::Io,
            ),
            (
                RuntimeError::context_unavailable(RuntimeOperation::RuntimeContext),
                RuntimeErrorKind::ContextUnavailable,
            ),
            (
                RuntimeError::closed(RuntimeOperation::SpawnTaskGroupTask),
                RuntimeErrorKind::Closed,
            ),
            (
                RuntimeError::poisoned(RuntimeOperation::SpawnTaskGroupTask),
                RuntimeErrorKind::Poisoned,
            ),
            (
                RuntimeError::capacity(RuntimeOperation::BlockingQueueAdmission),
                RuntimeErrorKind::CapacityExhausted,
            ),
            (
                RuntimeError::timed_out(RuntimeOperation::BlockingTask),
                RuntimeErrorKind::TimedOut,
            ),
            (
                RuntimeError::unsupported(RuntimeOperation::RegisterScheduledTask),
                RuntimeErrorKind::Unsupported,
            ),
            (RuntimeError::internal_failure(TEST_FAILURE), RuntimeErrorKind::Internal),
        ];
        for (error, kind) in cases {
            assert_eq!(error.kind(), kind, "{error:?}");
        }
    }

    #[test]
    fn closed_and_poisoned_keep_the_unavailable_descriptor() {
        let unavailable = RuntimeError::context_unavailable(RuntimeOperation::SpawnTaskGroupTask);
        for error in [
            RuntimeError::closed(RuntimeOperation::SpawnTaskGroupTask),
            RuntimeError::poisoned(RuntimeOperation::SpawnTaskGroupTask),
        ] {
            assert_eq!(error.code(), unavailable.code());
            assert_eq!(error.condition(), unavailable.condition());
            assert_ne!(error.kind(), unavailable.kind());
        }
    }

    #[test]
    fn a_relabelled_failure_keeps_its_kind_and_cause() {
        let closed = RuntimeError::closed(RuntimeOperation::SpawnTaskGroupTask);
        let error = RuntimeError::within(RuntimeOperation::SpawnServiceTask, closed.clone());

        assert_eq!(error.kind(), RuntimeErrorKind::Closed);
        assert_eq!(error.operation(), RuntimeOperation::SpawnServiceTask);
        assert_eq!(error.code(), closed.code());
        assert_eq!(error.component(), closed.component());
        let source = error
            .source()
            .and_then(|source| source.downcast_ref::<RuntimeError>())
            .expect("the original failure is the typed cause");
        assert_eq!(source.operation(), RuntimeOperation::SpawnTaskGroupTask);
    }

    #[test]
    fn contract_violations_stay_outside_the_operational_runtime_error_channel() {
        let violation = RuntimeContractViolation::PermitTargetInDifferentTree;

        assert_eq!(violation.condition(), CanonicalCondition::InvalidArgument);
        assert_eq!(
            violation.to_string(),
            "resource permit target belongs to a different budget tree"
        );

        let closed_policy = RuntimeContractViolation::InvalidConfiguration {
            policy: RuntimeContractPolicy::WorkerThreadsPositive,
        };
        assert_eq!(
            closed_policy.to_string(),
            "runtime configuration violates worker-threads-positive"
        );
    }
}

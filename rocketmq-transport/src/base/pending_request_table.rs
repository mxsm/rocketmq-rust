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

use std::sync::atomic::AtomicBool;
use std::sync::atomic::AtomicU64;
use std::sync::atomic::AtomicUsize;
use std::sync::atomic::Ordering;
use std::sync::Arc;
use std::time::Duration;
use std::time::Instant;

use dashmap::mapref::entry::Entry;
use dashmap::DashMap;
use rocketmq_error::SharedError;
use rocketmq_runtime::BudgetDimension;
use rocketmq_runtime::BudgetLimit;
use rocketmq_runtime::FullPolicy;
use rocketmq_runtime::RateLimit;
use rocketmq_runtime::ResourceBudget;
use rocketmq_runtime::ResourceBudgetTree;
use rocketmq_runtime::ResourcePermit;

use rocketmq_protocol::protocol::remoting_command::RemotingCommand;
use rocketmq_protocol::protocol::HeaderEncodeCapability;

use crate::deadline::RequestDeadline;
use crate::error_helpers::configuration_invalid_caused_by;
use crate::error_helpers::connection_failed_without_source;
use crate::error_helpers::TransportStage;
use crate::write_result::WriterFailure;

static NEXT_TABLE_ID: AtomicU64 = AtomicU64::new(1);

/// Estimates the heap and inline memory retained while a remoting command is
/// in flight.
///
/// The estimate deliberately includes metadata as well as the body so
/// header-heavy requests cannot bypass byte admission with an empty body.
pub(crate) fn materialize_and_estimate_remoting_command_retained_bytes(command: &mut RemotingCommand) -> usize {
    command.materialize_custom_header_to_ext_fields();
    retained_bytes_of(command)
}

/// Estimates the retained bytes of a request that is encoded to a connection.
///
/// A typed header with a direct encoder is counted through its encoded-length hint and stays
/// unmaterialized, so the frame encoder can write it without first building a field map. Other
/// headers are materialized here, as the encoder would materialize them anyway. Requests handed
/// to an in-process receiver must use [`materialize_and_estimate_remoting_command_retained_bytes`]
/// instead, because that receiver decodes headers from the extension fields.
pub(crate) fn estimate_wire_remoting_command_retained_bytes(command: &mut RemotingCommand) -> usize {
    let typed_header_bytes = match command.command_custom_header_ref() {
        Some(header)
            if header.supports_direct_json_fields()
                || header.encode_capability() == HeaderEncodeCapability::DirectBinary =>
        {
            header.encoded_len_hint()
        }
        Some(_) => {
            command.materialize_custom_header_to_ext_fields();
            0
        }
        None => 0,
    };
    retained_bytes_of(command).saturating_add(typed_header_bytes)
}

fn retained_bytes_of(command: &RemotingCommand) -> usize {
    let remark_bytes = command.remark().map_or(0, cheetah_string::CheetahString::len);
    let ext_field_bytes = command.ext_fields().map_or(0, |fields| {
        fields
            .capacity()
            .saturating_mul(std::mem::size_of::<(
                cheetah_string::CheetahString,
                cheetah_string::CheetahString,
            )>())
            .saturating_add(
                fields
                    .iter()
                    .map(|(key, value)| key.len().saturating_add(value.len()))
                    .sum::<usize>(),
            )
    });
    let body_bytes = command.body().map_or(0, bytes::Bytes::len);

    std::mem::size_of::<RemotingCommand>()
        .saturating_add(remark_bytes)
        .saturating_add(ext_field_bytes)
        .saturating_add(body_bytes)
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
struct PendingRequestKey {
    owner_id: u64,
    opaque: i32,
}

#[doc(hidden)]
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct PendingRequestToken {
    key: PendingRequestKey,
    reservation: u64,
}

/// A single physical connection's request-correlation generation.
///
/// Owners are never reused within a table. Once an owner is retired, callers
/// must create a new connection and owner before registering more requests, so
/// a late response on the old connection cannot complete a request on its
/// replacement.
///
/// A request timeout does not retire its owner. Its entry leaves the table, so a
/// late response for it finds nothing to complete. It could only complete a
/// newer request that reused its opaque. Opaques come from one process-wide
/// 32-bit counter and each retry takes a new one, so reuse within the table's
/// 300 s maximum request age would take over ten million requests per second. The
/// transport retires a connection after a timeout only when it has stopped
/// responding.
#[derive(Debug, Clone)]
pub struct PendingRequestOwner {
    table_id: u64,
    id: u64,
    accepting: Arc<AtomicBool>,
    completion: Arc<tokio::sync::Notify>,
    responses: Arc<ResponseClock>,
}

impl PendingRequestOwner {
    fn new(table_id: u64, id: u64) -> Self {
        Self {
            table_id,
            id,
            accepting: Arc::new(AtomicBool::new(true)),
            completion: Arc::new(tokio::sync::Notify::new()),
            responses: Arc::new(ResponseClock::new()),
        }
    }

    fn retire(&self) {
        self.accepting.store(false, Ordering::Release);
    }

    pub(crate) fn is_accepting(&self) -> bool {
        self.accepting.load(Ordering::Acquire)
    }

    /// Whether the connection delivered any response at or after `instant`, including a late one
    /// for a request that already settled.
    ///
    /// A request that times out on a connection still delivering responses was slow, not stranded
    /// on a dead connection.
    pub(crate) fn responded_since(&self, instant: tokio::time::Instant) -> bool {
        self.responses.since(instant)
    }
}

/// When a connection last delivered a response.
#[derive(Debug)]
struct ResponseClock {
    origin: tokio::time::Instant,
    /// Microseconds after `origin` of the latest response, plus one; zero until the first.
    latest: AtomicU64,
}

impl ResponseClock {
    fn new() -> Self {
        Self {
            origin: tokio::time::Instant::now(),
            latest: AtomicU64::new(0),
        }
    }

    fn record(&self) {
        let micros = u64::try_from(self.origin.elapsed().as_micros()).unwrap_or(u64::MAX - 1);
        self.latest.fetch_max(micros.saturating_add(1), Ordering::AcqRel);
    }

    fn since(&self, instant: tokio::time::Instant) -> bool {
        match self.latest.load(Ordering::Acquire) {
            0 => false,
            latest => self.origin + Duration::from_micros(latest - 1) >= instant,
        }
    }
}

struct PendingRequest {
    reservation: u64,
    owner: PendingRequestOwner,
    created_at: Instant,
    deadline: RequestDeadline,
    _permit: CapacityPermit,
    completion: PendingCompletion,
}

/// Wakes registrations that wait for table capacity.
///
/// A release signals only while a registration waits, so the unsaturated path pays one atomic
/// load per release. Both sides follow the store-fence-load pattern: a waiter counts itself
/// before it retries, and a release frees its capacity before it reads the count. Either the
/// retry sees the freed capacity or the release sees the waiter, so a wake-up is never lost.
#[derive(Default)]
struct CapacitySignal {
    notify: tokio::sync::Notify,
    waiters: AtomicUsize,
}

impl CapacitySignal {
    fn released(&self) {
        std::sync::atomic::fence(Ordering::SeqCst);
        if self.waiters.load(Ordering::SeqCst) > 0 {
            self.notify.notify_one();
        }
    }
}

/// Counts one registration as waiting for capacity while it is alive.
struct CapacityWaiter<'a> {
    signal: &'a CapacitySignal,
}

impl<'a> CapacityWaiter<'a> {
    fn enter(signal: &'a CapacitySignal) -> Self {
        signal.waiters.fetch_add(1, Ordering::SeqCst);
        std::sync::atomic::fence(Ordering::SeqCst);
        Self { signal }
    }
}

impl Drop for CapacityWaiter<'_> {
    fn drop(&mut self) {
        self.signal.waiters.fetch_sub(1, Ordering::SeqCst);
    }
}

/// A pending request's budget permit; it wakes one capacity waiter once the permit is released.
struct CapacityPermit {
    permit: Option<ResourcePermit>,
    signal: Arc<CapacitySignal>,
}

impl Drop for CapacityPermit {
    fn drop(&mut self) {
        drop(self.permit.take());
        self.signal.released();
    }
}

/// One registration attempt: a final result, or a budget saturated in `BudgetDimension`.
enum RegistrationAttempt {
    Done(PendingRequestRegistrationResult),
    Saturated(BudgetDimension),
}

enum PendingCompletion {
    OneShot(tokio::sync::oneshot::Sender<PendingRequestCompletion>),
}

impl PendingCompletion {
    fn complete(self, result: PendingRequestCompletion) {
        match self {
            Self::OneShot(sender) => {
                let _ = sender.send(result);
            }
        }
    }
}

struct PendingRequestTableInner {
    table_id: u64,
    entries: DashMap<PendingRequestKey, PendingRequest>,
    next_owner: AtomicU64,
    next_reservation: AtomicU64,
    #[cfg(test)]
    default_owner: PendingRequestOwner,
    budget: ResourceBudget,
    capacity: Arc<CapacitySignal>,
    max_request_age: Duration,
    rejected_count: AtomicUsize,
    rejected_bytes: AtomicUsize,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct PendingRequestLimits {
    pub max_count: usize,
    pub max_bytes: usize,
    /// Registrations admitted per second, or `None` (the default) for no rate limit. The table
    /// is always bounded by `max_count`, `max_bytes` and `max_request_age`.
    pub admission_rate_per_second: Option<u64>,
    pub max_request_age: Duration,
}

impl Default for PendingRequestLimits {
    fn default() -> Self {
        Self {
            max_count: PendingRequestTable::DEFAULT_CAPACITY,
            max_bytes: PendingRequestTable::DEFAULT_MAX_BYTES,
            admission_rate_per_second: None,
            max_request_age: Duration::from_secs(300),
        }
    }
}

#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct PendingRequestUsage {
    pub count: usize,
    pub bytes: usize,
    pub rejected_count: usize,
    pub rejected_bytes: usize,
}

pub(crate) enum PendingRequestRegistrationResult {
    Registered(PendingRequestGuard),
    DeadlineExpired,
    SessionClosed,
    QueueSaturated,
    OperationalFailure(SharedError),
}

pub(crate) enum PendingRequestCompletion {
    Response(RemotingCommand),
    DeadlineExpired,
    Cancelled,
    SessionClosed,
    OperationalFailure(SharedError),
    /// The session writer did not write the request; its caller classifies the failure as if it
    /// had waited for the write.
    WriteFailed(WriterFailure),
}

impl PendingRequestCompletion {
    /// The error for callers that never hand a request to the writer through
    /// [`PendingRequestWriteSink`] and so do not expect [`Self::WriteFailed`].
    pub(crate) fn write_failure_error(failure: WriterFailure) -> SharedError {
        failure
            .into_shared_error()
            .unwrap_or_else(|_| connection_failed_without_source(TransportStage::Closed))
    }
}

/// Lets the session writer fail a pending request it could not write, so the request's caller
/// waits only for the response: a successful write reports nothing and wakes nobody.
pub(crate) struct PendingRequestWriteSink {
    table: PendingRequestTable,
    token: PendingRequestToken,
}

impl PendingRequestWriteSink {
    /// Completes the request with `failure` unless it already completed.
    pub(crate) fn fail(self, failure: WriterFailure) {
        self.table
            .complete_token(self.token, PendingRequestCompletion::WriteFailed(failure));
    }
}

/// What became of a response that arrived for one pending-request owner.
///
/// A response can legitimately arrive after its request already settled: the
/// caller stopped waiting, the request deadline elapsed, or the owning session
/// started draining and retired the owner. Those cases are reported separately
/// from a response that does not belong to this table at all, which indicates a
/// routing or generation mistake rather than ordinary cancellation.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum PendingResponseDisposition {
    /// The response matched a registered request and completed it.
    Completed,
    /// No request is registered for the opaque: it already settled.
    Late,
    /// The owner belongs to a different pending-request table generation.
    ForeignOwner,
}

impl PendingRequestCompletion {
    #[track_caller]
    pub(crate) fn operational(error: SharedError) -> Self {
        Self::OperationalFailure(error)
    }
}

/// Concurrent pending request registry with connection-aware, exactly-once completion.
#[derive(Clone)]
pub struct PendingRequestTable {
    inner: Arc<PendingRequestTableInner>,
}

/// RAII ownership of one pending request reservation.
pub struct PendingRequestGuard {
    table: PendingRequestTable,
    token: Option<PendingRequestToken>,
    #[cfg(test)]
    deadline: RequestDeadline,
}

impl Default for PendingRequestTable {
    fn default() -> Self {
        Self::new()
    }
}

impl PendingRequestTable {
    const DEFAULT_CAPACITY: usize = 65_536;
    const DEFAULT_MAX_BYTES: usize = 256 * 1024 * 1024;
    const INITIAL_ENTRY_CAPACITY: usize = 1_024;
    const RATE_RETRY_INTERVAL: Duration = Duration::from_millis(1);

    pub fn new() -> Self {
        Self::with_limits(PendingRequestLimits::default())
    }

    pub fn with_capacity(capacity: usize) -> Self {
        Self::with_limits(PendingRequestLimits {
            max_count: capacity,
            ..PendingRequestLimits::default()
        })
    }

    /// Builds a table from explicit count, byte, rate, and age limits.
    ///
    /// # Errors
    ///
    /// Returns a typed configuration error when budget validation fails.
    pub fn try_with_limits(limits: PendingRequestLimits) -> Result<Self, rocketmq_error::SharedError> {
        let process_budget = ResourceBudgetTree::new(
            "standalone-pending-request-process",
            BudgetLimit::new(limits.max_count.max(1), limits.max_bytes.max(1), FullPolicy::Reject),
        )
        .map_err(|error| configuration_invalid_caused_by("transport.pendingRequest.standalone", error))?
        .root();
        Self::try_with_limits_and_budget(limits, &process_budget)
    }

    /// Builds a table below an injected process resource root.
    ///
    /// # Errors
    ///
    /// Returns a typed configuration error when the derived budget is invalid.
    pub fn try_with_limits_and_budget(
        limits: PendingRequestLimits,
        process_budget: &ResourceBudget,
    ) -> Result<Self, rocketmq_error::SharedError> {
        let process_capacity = process_budget.limit().capacity;
        let max_count = limits.max_count.max(1).min(process_capacity.count);
        let max_bytes = limits.max_bytes.max(1).min(process_capacity.bytes);
        let max_request_age = limits.max_request_age;
        let table_id = NEXT_TABLE_ID.fetch_add(1, Ordering::Relaxed);
        let mut limit = BudgetLimit::new(max_count, max_bytes, FullPolicy::Reject).with_max_age(max_request_age);
        if let Some(rate) = limits.admission_rate_per_second {
            let rate = rate.max(1);
            limit = limit.with_rate(RateLimit::new(rate, rate));
        }
        let budget = process_budget
            .child(format!("pending-request-table-{table_id}"), limit)
            .map_err(|error| configuration_invalid_caused_by("transport.pendingRequest", error))?;
        Ok(Self {
            inner: Arc::new(PendingRequestTableInner {
                table_id,
                // A table sized for tens of thousands of requests usually holds a few; the map
                // grows on demand instead of reserving every slot up front.
                entries: DashMap::with_capacity(max_count.min(Self::INITIAL_ENTRY_CAPACITY)),
                next_owner: AtomicU64::new(2),
                next_reservation: AtomicU64::new(1),
                #[cfg(test)]
                default_owner: PendingRequestOwner::new(table_id, 1),
                budget,
                capacity: Arc::new(CapacitySignal::default()),
                max_request_age,
                rejected_count: AtomicUsize::new(0),
                rejected_bytes: AtomicUsize::new(0),
            }),
        })
    }

    /// Compatibility constructor for callers that cannot return startup
    /// configuration errors.
    ///
    /// # Panics
    ///
    /// Panics when process-memory detection or budget validation fails. New
    /// production composition should use [`Self::try_with_limits`].
    pub fn with_limits(limits: PendingRequestLimits) -> Self {
        Self::try_with_limits(limits).unwrap_or_else(|error| panic!("invalid pending request resource limits: {error}"))
    }

    /// Creates a correlation owner for one physical connection.
    pub fn new_owner(&self) -> PendingRequestOwner {
        PendingRequestOwner::new(
            self.inner.table_id,
            self.inner.next_owner.fetch_add(1, Ordering::Relaxed),
        )
    }

    #[cfg(test)]
    pub(crate) fn register(
        &self,
        opaque: i32,
        deadline: RequestDeadline,
        sender: tokio::sync::oneshot::Sender<PendingRequestCompletion>,
    ) -> PendingRequestRegistrationResult {
        self.register_with_bytes(opaque, deadline, 0, sender)
    }

    #[cfg(test)]
    pub(crate) fn register_with_bytes(
        &self,
        opaque: i32,
        deadline: RequestDeadline,
        retained_bytes: usize,
        sender: tokio::sync::oneshot::Sender<PendingRequestCompletion>,
    ) -> PendingRequestRegistrationResult {
        self.register_for_owner_with_bytes(&self.inner.default_owner, opaque, deadline, retained_bytes, sender)
    }

    #[cfg(any(test, feature = "test-support"))]
    pub(crate) fn register_for_owner(
        &self,
        owner: &PendingRequestOwner,
        opaque: i32,
        deadline: RequestDeadline,
        sender: tokio::sync::oneshot::Sender<PendingRequestCompletion>,
    ) -> PendingRequestRegistrationResult {
        self.register_for_owner_with_bytes(owner, opaque, deadline, 0, sender)
    }

    pub(crate) fn register_for_owner_with_bytes(
        &self,
        owner: &PendingRequestOwner,
        opaque: i32,
        deadline: RequestDeadline,
        retained_bytes: usize,
        sender: tokio::sync::oneshot::Sender<PendingRequestCompletion>,
    ) -> PendingRequestRegistrationResult {
        match self.try_register(owner, opaque, deadline, retained_bytes, sender) {
            RegistrationAttempt::Done(result) => result,
            RegistrationAttempt::Saturated(dimension) => self.reject_saturated(dimension),
        }
    }

    /// Registers like [`Self::register_for_owner_with_bytes`], waiting up to `deadline`
    /// when a limit is reached. Count and byte limits wait for capacity to be released.
    /// A rate-limited request also retries after a short interval because the rate
    /// budget can refill without a request completing.
    ///
    /// A wait that reaches the deadline reports
    /// [`PendingRequestRegistrationResult::QueueSaturated`], the result an immediate rejection
    /// has, and counts one rejection. The receiver belongs to the returned registration.
    pub(crate) async fn register_for_owner_waiting(
        &self,
        owner: &PendingRequestOwner,
        opaque: i32,
        deadline: RequestDeadline,
        retained_bytes: usize,
    ) -> (
        PendingRequestRegistrationResult,
        tokio::sync::oneshot::Receiver<PendingRequestCompletion>,
    ) {
        let (sender, receiver) = tokio::sync::oneshot::channel();
        if let RegistrationAttempt::Done(result) = self.try_register(owner, opaque, deadline, retained_bytes, sender) {
            return (result, receiver);
        }
        let signal = Arc::clone(&self.inner.capacity);
        loop {
            let released = signal.notify.notified();
            tokio::pin!(released);
            released.as_mut().enable();
            let _waiter = CapacityWaiter::enter(&signal);
            let (sender, receiver) = tokio::sync::oneshot::channel();
            let dimension = match self.try_register(owner, opaque, deadline, retained_bytes, sender) {
                RegistrationAttempt::Done(result) => return (result, receiver),
                RegistrationAttempt::Saturated(dimension) => dimension,
            };
            // The admission rate refills with time rather than on a release, so a rate-limited
            // registration also retries after a short pause.
            let wait = async {
                match dimension {
                    BudgetDimension::Rate => {
                        let _ = tokio::time::timeout(Self::RATE_RETRY_INTERVAL, released).await;
                    }
                    BudgetDimension::Count | BudgetDimension::Bytes => released.await,
                }
            };
            if deadline.timeout(wait).await.is_err() {
                return (self.reject_saturated(dimension), receiver);
            }
        }
    }

    fn reject_saturated(&self, dimension: BudgetDimension) -> PendingRequestRegistrationResult {
        match dimension {
            BudgetDimension::Bytes => self.inner.rejected_bytes.fetch_add(1, Ordering::Relaxed),
            BudgetDimension::Count | BudgetDimension::Rate => self.inner.rejected_count.fetch_add(1, Ordering::Relaxed),
        };
        PendingRequestRegistrationResult::QueueSaturated
    }

    fn try_register(
        &self,
        owner: &PendingRequestOwner,
        opaque: i32,
        deadline: RequestDeadline,
        retained_bytes: usize,
        sender: tokio::sync::oneshot::Sender<PendingRequestCompletion>,
    ) -> RegistrationAttempt {
        let deadline = deadline.capped(self.inner.max_request_age);
        if deadline.is_expired() {
            return RegistrationAttempt::Done(PendingRequestRegistrationResult::DeadlineExpired);
        }
        if owner.table_id != self.inner.table_id {
            return RegistrationAttempt::Done(PendingRequestRegistrationResult::OperationalFailure(
                connection_failed_without_source(TransportStage::Closed),
            ));
        }
        if !owner.accepting.load(Ordering::Acquire) {
            return RegistrationAttempt::Done(PendingRequestRegistrationResult::SessionClosed);
        }
        let permit = match self.inner.budget.try_acquire_data(retained_bytes) {
            Ok(permit) => CapacityPermit {
                permit: Some(permit),
                signal: Arc::clone(&self.inner.capacity),
            },
            Err(error) => {
                return match error.dimension() {
                    Some(dimension) => RegistrationAttempt::Saturated(dimension),
                    None => RegistrationAttempt::Done(PendingRequestRegistrationResult::SessionClosed),
                };
            }
        };
        let reservation = self.inner.next_reservation.fetch_add(1, Ordering::Relaxed);
        let key = PendingRequestKey {
            owner_id: owner.id,
            opaque,
        };
        let token = PendingRequestToken { key, reservation };
        let created_at = Instant::now();
        let pending = PendingRequest {
            reservation,
            owner: owner.clone(),
            created_at,
            deadline,
            _permit: permit,
            completion: PendingCompletion::OneShot(sender),
        };

        let result = match self.inner.entries.entry(key) {
            Entry::Vacant(entry) => {
                entry.insert(pending);
                PendingRequestRegistrationResult::Registered(PendingRequestGuard {
                    table: self.clone(),
                    token: Some(token),
                    #[cfg(test)]
                    deadline,
                })
            }
            Entry::Occupied(_) => PendingRequestRegistrationResult::OperationalFailure(
                connection_failed_without_source(TransportStage::Closed),
            ),
        };
        if matches!(&result, PendingRequestRegistrationResult::Registered(_))
            && !owner.accepting.load(Ordering::Acquire)
        {
            if let Some(pending) = self.take_token(token) {
                pending.complete(PendingRequestCompletion::SessionClosed);
            }
            return RegistrationAttempt::Done(PendingRequestRegistrationResult::SessionClosed);
        }
        RegistrationAttempt::Done(result)
    }

    #[cfg(test)]
    pub(crate) fn complete_response(&self, opaque: i32, response: RemotingCommand) -> PendingResponseDisposition {
        self.complete_response_for_owner(&self.inner.default_owner, opaque, response)
    }

    pub(crate) fn complete_response_for_owner(
        &self,
        owner: &PendingRequestOwner,
        opaque: i32,
        response: RemotingCommand,
    ) -> PendingResponseDisposition {
        if owner.table_id != self.inner.table_id {
            return PendingResponseDisposition::ForeignOwner;
        }
        owner.responses.record();
        let Some(pending) = self.take_key(PendingRequestKey {
            owner_id: owner.id,
            opaque,
        }) else {
            return PendingResponseDisposition::Late;
        };
        pending.complete(PendingRequestCompletion::Response(response));
        PendingResponseDisposition::Completed
    }

    pub fn len(&self) -> usize {
        self.inner.entries.len()
    }

    pub fn is_empty(&self) -> bool {
        self.inner.entries.is_empty()
    }

    pub fn usage(&self) -> PendingRequestUsage {
        let snapshot = self.inner.budget.snapshot();
        PendingRequestUsage {
            count: snapshot.current_count,
            bytes: snapshot.current_bytes,
            rejected_count: self.inner.rejected_count.load(Ordering::Relaxed),
            rejected_bytes: self.inner.rejected_bytes.load(Ordering::Relaxed),
        }
    }

    pub(crate) fn max_request_age(&self) -> Duration {
        self.inner.max_request_age
    }

    /// Returns the age of the oldest pending request for low-cardinality diagnostics.
    pub fn oldest_age(&self, now: Instant) -> Option<Duration> {
        self.inner.entries.iter().map(|entry| entry.age(now)).max()
    }

    pub(crate) fn close_owner<F>(&self, owner: &PendingRequestOwner, mut cause: F) -> usize
    where
        F: FnMut() -> PendingRequestCompletion,
    {
        if owner.table_id != self.inner.table_id {
            return 0;
        }
        owner.accepting.store(false, Ordering::Release);
        let tokens = self.tokens_for_owner(owner.id);
        let mut completed = 0;
        for token in tokens {
            let Some(pending) = self.take_token(token) else {
                continue;
            };
            pending.complete(cause());
            completed += 1;
        }
        completed
    }

    /// Stops one connection owner from registering new requests without completing in-flight work.
    pub(crate) fn retire_owner(&self, owner: &PendingRequestOwner) {
        if owner.table_id == self.inner.table_id {
            owner.retire();
        }
    }

    /// Returns the current in-flight request count for one connection owner.
    pub(crate) fn owner_len(&self, owner: &PendingRequestOwner) -> usize {
        if owner.table_id != self.inner.table_id {
            return 0;
        }
        self.inner
            .entries
            .iter()
            .filter(|entry| entry.key().owner_id == owner.id)
            .count()
    }

    /// Waits until an owner's already-registered requests finish or the deadline expires.
    pub(crate) async fn wait_owner_empty(&self, owner: &PendingRequestOwner, timeout: Duration) -> bool {
        if owner.table_id != self.inner.table_id {
            return true;
        }
        let deadline = tokio::time::Instant::now() + timeout;
        loop {
            let notified = owner.completion.notified();
            if self.owner_len(owner) == 0 {
                return true;
            }
            if tokio::time::timeout_at(deadline, notified).await.is_err() {
                return self.owner_len(owner) == 0;
            }
        }
    }

    #[cfg(test)]
    pub(crate) fn close_all<F>(&self, mut cause: F) -> usize
    where
        F: FnMut() -> PendingRequestCompletion,
    {
        let tokens: Vec<PendingRequestToken> = self
            .inner
            .entries
            .iter()
            .map(|entry| PendingRequestToken {
                key: *entry.key(),
                reservation: entry.reservation,
            })
            .collect();
        self.inner.default_owner.retire();
        let mut completed = 0;
        for token in tokens {
            let Some(pending) = self.take_token(token) else {
                continue;
            };
            pending.owner.retire();
            pending.complete(cause());
            completed += 1;
        }
        completed
    }

    /// Completes every request whose registered absolute response deadline has elapsed.
    pub fn expire_due(&self, now: tokio::time::Instant) -> usize {
        let expired: Vec<PendingRequestToken> = self
            .inner
            .entries
            .iter()
            .filter(|entry| entry.is_expired(now))
            .map(|entry| PendingRequestToken {
                key: *entry.key(),
                reservation: entry.reservation,
            })
            .collect();
        let mut completed = 0;
        for token in expired {
            if self.complete_token(token, PendingRequestCompletion::DeadlineExpired) {
                completed += 1;
            }
        }
        completed
    }

    pub(crate) fn complete_token(&self, token: PendingRequestToken, result: PendingRequestCompletion) -> bool {
        let Some(pending) = self.take_token(token) else {
            return false;
        };
        pending.complete(result);
        true
    }

    fn tokens_for_owner(&self, owner_id: u64) -> Vec<PendingRequestToken> {
        self.inner
            .entries
            .iter()
            .filter(|entry| entry.key().owner_id == owner_id)
            .map(|entry| PendingRequestToken {
                key: *entry.key(),
                reservation: entry.reservation,
            })
            .collect()
    }

    fn take_token(&self, token: PendingRequestToken) -> Option<PendingRequest> {
        let pending = match self.inner.entries.entry(token.key) {
            Entry::Occupied(entry) if entry.get().reservation == token.reservation => Some(entry.remove()),
            Entry::Occupied(_) | Entry::Vacant(_) => None,
        };
        if let Some(pending) = &pending {
            pending.owner.completion.notify_one();
        }
        pending
    }

    fn take_key(&self, key: PendingRequestKey) -> Option<PendingRequest> {
        let pending = match self.inner.entries.entry(key) {
            Entry::Occupied(entry) => Some(entry.remove()),
            Entry::Vacant(_) => None,
        };
        if let Some(pending) = &pending {
            pending.owner.completion.notify_one();
        }
        pending
    }
}

impl PendingRequestGuard {
    #[doc(hidden)]
    pub fn token(&self) -> PendingRequestToken {
        self.token.expect("active pending request guard must have a token")
    }

    /// A sink through which the session writer fails this request if it cannot write it.
    pub(crate) fn write_sink(&self) -> PendingRequestWriteSink {
        PendingRequestWriteSink {
            table: self.table.clone(),
            token: self.token(),
        }
    }

    #[cfg(test)]
    pub fn deadline(&self) -> RequestDeadline {
        self.deadline
    }

    pub(crate) fn complete(mut self, result: PendingRequestCompletion) -> bool {
        let token = self
            .token
            .take()
            .expect("active pending request guard must have a token");
        self.table.complete_token(token, result)
    }

    pub(crate) fn expire_with_error(mut self, source: SharedError) -> SharedError {
        let token = self
            .token
            .take()
            .expect("active pending request guard must have a token");
        let error = Arc::clone(&source);
        if let Some(pending) = self.table.take_token(token) {
            pending.complete(PendingRequestCompletion::OperationalFailure(source));
        }
        error
    }
}

impl Drop for PendingRequestGuard {
    fn drop(&mut self) {
        if let Some(token) = self.token.take() {
            self.table.complete_token(token, PendingRequestCompletion::Cancelled);
        }
    }
}

impl PendingRequest {
    fn complete(self, result: PendingRequestCompletion) {
        drop(self._permit);
        self.completion.complete(result);
    }

    fn age(&self, now: Instant) -> Duration {
        now.saturating_duration_since(self.created_at)
    }

    fn is_expired(&self, now: tokio::time::Instant) -> bool {
        now >= self.deadline.instant()
    }
}

#[cfg(test)]
mod owner_epoch_tests {
    use std::collections::HashMap;

    use cheetah_string::CheetahString;

    use super::*;

    #[test]
    fn retained_byte_estimate_includes_body_and_dynamic_metadata() {
        let mut command = RemotingCommand::create_remoting_command(7)
            .set_remark("resource-budget")
            .set_ext_fields(HashMap::from([(
                CheetahString::from_static_str("tenant"),
                CheetahString::from_static_str("tenant-a"),
            )]))
            .set_body(vec![1_u8; 1024]);

        let estimate = materialize_and_estimate_remoting_command_retained_bytes(&mut command);

        assert!(estimate >= std::mem::size_of::<RemotingCommand>() + 1024);
        assert!(estimate > std::mem::size_of::<RemotingCommand>() + 1024 + "resource-budget".len());
    }

    #[test]
    fn wire_estimate_counts_a_direct_header_without_materializing_it() {
        use rocketmq_protocol::code::request_code::RequestCode;
        use rocketmq_protocol::protocol::header::message_operation_header::send_message_request_header::SendMessageRequestHeader;

        let header = SendMessageRequestHeader {
            producer_group: CheetahString::from_static_str("wire-estimate-group"),
            topic: CheetahString::from_static_str("wire-estimate-topic"),
            ..Default::default()
        };
        let header_hint = rocketmq_protocol::protocol::CommandCustomHeader::encoded_len_hint(&header);
        let mut command =
            RemotingCommand::create_request_command(RequestCode::SendMessage, header).set_body(vec![1_u8; 512]);

        let estimate = estimate_wire_remoting_command_retained_bytes(&mut command);

        assert!(header_hint > "wire-estimate-topic".len());
        assert!(
            command.ext_fields().is_none(),
            "the typed header must stay unmaterialized"
        );
        assert_eq!(estimate, std::mem::size_of::<RemotingCommand>() + 512 + header_hint);
    }

    #[test]
    fn wire_estimate_materializes_a_map_only_header() {
        #[derive(Debug)]
        struct MapOnlyHeader;

        impl rocketmq_protocol::protocol::CommandCustomHeader for MapOnlyHeader {
            fn to_map(&self) -> Option<std::collections::HashMap<CheetahString, CheetahString>> {
                Some(HashMap::from([(
                    CheetahString::from_static_str("mapOnly"),
                    CheetahString::from_static_str("value"),
                )]))
            }
        }

        let mut command = RemotingCommand::create_request_command(7, MapOnlyHeader);

        let estimate = estimate_wire_remoting_command_retained_bytes(&mut command);

        assert_eq!(
            command
                .ext_fields()
                .and_then(|fields| fields.get(&CheetahString::from_static_str("mapOnly")))
                .map(CheetahString::as_str),
            Some("value")
        );
        assert!(estimate > std::mem::size_of::<RemotingCommand>() + "mapOnlyvalue".len());
    }

    #[test]
    fn retired_owner_rejects_registration_without_leaking() {
        let table = PendingRequestTable::new();
        let owner = table.new_owner();
        owner.retire();
        let (sender, _receiver) = tokio::sync::oneshot::channel();
        let result = table.register_for_owner(&owner, 7, RequestDeadline::from_timeout_millis(30_000), sender);

        assert!(matches!(result, PendingRequestRegistrationResult::SessionClosed));
        assert!(table.is_empty());
    }
}

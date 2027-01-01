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

use std::collections::BTreeSet;
use std::sync::Arc;
use std::time::Duration;
use std::time::SystemTime;

use dashmap::DashMap;
use rocketmq_model::common::lite::LiteSubscriptionAction as BrokerLiteSubscriptionAction;
use rocketmq_model::common::lite::LiteSubscriptionDTO;
use rocketmq_model::common::lite::OffsetOption as BrokerOffsetOption;
use rocketmq_model::lite::get_parent_and_lite_topic;
use rocketmq_model::lite::to_lmq_name;
use rocketmq_runtime::BudgetedQueue;
use tokio_util::sync::CancellationToken;

use crate::context::ProxyContextWithPrincipal;
use crate::error::ProxyError;
use crate::error::ProxyResult;
use crate::proto::v2;
use crate::receipt_renewal::ReceiptRenewalMetricsSnapshot;
use crate::receipt_renewal::ReceiptRenewalSchedule;
use crate::receipt_renewal::ReceiptRenewalToken;
use crate::retained_message::estimated_protobuf_retained_bytes;
use crate::ResourceIdentity;
use crate::SettingsBackoffPolicy;

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SubscriptionSettingsSnapshot {
    pub group: Option<ResourceIdentity>,
    pub fifo: bool,
    pub receive_batch_size: Option<u32>,
    pub long_polling_timeout: Option<Duration>,
    pub lite_subscription_quota: Option<u32>,
    pub max_lite_topic_size: Option<u32>,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ClientSettingsSnapshot {
    pub policy_generation: u64,
    pub client_type: Option<i32>,
    pub request_timeout: Option<Duration>,
    pub max_body_size: Option<u32>,
    pub validate_message_type: Option<bool>,
    pub retry_max_attempts: Option<u32>,
    pub retry_backoff: Option<SettingsBackoffPolicy>,
    pub subscription: Option<SubscriptionSettingsSnapshot>,
}

impl ClientSettingsSnapshot {
    pub fn from_proto(settings: &v2::Settings) -> Self {
        Self::from_effective(settings, 0)
    }

    pub fn from_effective(settings: &v2::Settings, policy_generation: u64) -> Self {
        let subscription = match settings.pub_sub.as_ref() {
            Some(v2::settings::PubSub::Subscription(subscription)) => Some(SubscriptionSettingsSnapshot {
                group: subscription.group.as_ref().map(resource_identity),
                fifo: subscription.fifo.unwrap_or(false),
                receive_batch_size: subscription
                    .receive_batch_size
                    .and_then(|value| u32::try_from(value).ok())
                    .filter(|value| *value > 0),
                long_polling_timeout: subscription.long_polling_timeout.as_ref().and_then(proto_duration),
                lite_subscription_quota: subscription
                    .lite_subscription_quota
                    .and_then(|value| u32::try_from(value).ok())
                    .filter(|value| *value > 0),
                max_lite_topic_size: subscription
                    .max_lite_topic_size
                    .and_then(|value| u32::try_from(value).ok())
                    .filter(|value| *value > 0),
            }),
            _ => None,
        };
        let (max_body_size, validate_message_type) = match settings.pub_sub.as_ref() {
            Some(v2::settings::PubSub::Publishing(publishing)) => (
                u32::try_from(publishing.max_body_size).ok().filter(|value| *value > 0),
                Some(publishing.validate_message_type),
            ),
            _ => (None, None),
        };
        let (retry_max_attempts, retry_backoff) = settings
            .backoff_policy
            .as_ref()
            .map(|policy| {
                (
                    u32::try_from(policy.max_attempts).ok().filter(|value| *value > 0),
                    policy.strategy.as_ref().and_then(settings_backoff_from_proto),
                )
            })
            .unwrap_or_default();

        Self {
            policy_generation,
            client_type: settings.client_type,
            request_timeout: settings.request_timeout.as_ref().and_then(proto_duration),
            max_body_size,
            validate_message_type,
            retry_max_attempts,
            retry_backoff,
            subscription,
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ClientSession {
    pub client_id: String,
    pub remote_addr: Option<String>,
    pub namespace: Option<String>,
    pub language: Option<String>,
    pub client_version: Option<String>,
    pub connection_id: Option<String>,
    pub client_type: Option<i32>,
    pub producer_groups: BTreeSet<String>,
    pub consumer_groups: BTreeSet<String>,
    pub settings: Option<ClientSettingsSnapshot>,
    pub last_seen: SystemTime,
}

#[derive(Debug, Clone)]
pub struct ReceiptHandleRegistration {
    pub client_id: String,
    pub group: ResourceIdentity,
    pub topic: ResourceIdentity,
    pub message_id: String,
    pub receipt_handle: String,
    pub invisible_duration: Duration,
    pub delivery_attempt: i32,
    pub retry_backoff: SettingsBackoffPolicy,
}

#[derive(Debug, Clone)]
pub struct TrackedReceiptHandle {
    pub client_id: String,
    pub group: ResourceIdentity,
    pub topic: ResourceIdentity,
    pub message_id: String,
    /// The latest handle. Each auto-renewal replaces it with the handle of the Broker's new
    /// checkpoint and acknowledges the previous one.
    pub receipt_handle: String,
    /// The handle the client received. Auto-renewal never tells the client about a new handle, so
    /// the client settles the message with this one.
    pub original_receipt_handle: String,
    pub invisible_duration: Duration,
    pub delivery_attempt: i32,
    pub retry_backoff: SettingsBackoffPolicy,
    pub last_touched: SystemTime,
    pub next_renew_at: SystemTime,
    pub cancellation: CancellationToken,
}

impl TrackedReceiptHandle {
    fn is_referred_to_by(&self, receipt_handle: &str) -> bool {
        self.receipt_handle == receipt_handle || self.original_receipt_handle == receipt_handle
    }
}

/// One generation-aware receipt-handle renewal claimed from the deadline scheduler.
#[derive(Debug, Clone)]
pub struct ClaimedReceiptHandle {
    /// Immutable receipt state captured for this renewal attempt.
    pub tracked: TrackedReceiptHandle,
    key: ReceiptHandleKey,
    token: ReceiptRenewalToken,
    due_at: tokio::time::Instant,
    expires_at: tokio::time::Instant,
}

impl ClaimedReceiptHandle {
    /// Returns how late this claim started relative to its renewal deadline.
    pub fn due_lag(&self) -> Duration {
        tokio::time::Instant::now().saturating_duration_since(self.due_at)
    }

    /// Returns the remaining invisible window at the current monotonic time.
    pub fn remaining_visibility(&self) -> Duration {
        self.expires_at.saturating_duration_since(tokio::time::Instant::now())
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct LiteSubscriptionSyncRequest {
    pub action: v2::LiteSubscriptionAction,
    pub topic: ResourceIdentity,
    pub group: ResourceIdentity,
    pub lite_topic_set: BTreeSet<String>,
    pub version: Option<i64>,
    pub offset_option: Option<v2::OffsetOption>,
}

impl LiteSubscriptionSyncRequest {
    pub fn broker_dto(&self, client_id: &str) -> ProxyResult<LiteSubscriptionDTO> {
        let action = match self.action {
            v2::LiteSubscriptionAction::PartialAdd => BrokerLiteSubscriptionAction::PartialAdd,
            v2::LiteSubscriptionAction::PartialRemove => BrokerLiteSubscriptionAction::PartialRemove,
            v2::LiteSubscriptionAction::CompleteAdd => BrokerLiteSubscriptionAction::CompleteAdd,
            v2::LiteSubscriptionAction::CompleteRemove => BrokerLiteSubscriptionAction::CompleteRemove,
        };
        let mut dto = LiteSubscriptionDTO::new()
            .with_action(action)
            .with_client_id(client_id.into())
            .with_group(self.group.to_string().into())
            .with_topic(self.topic.to_string().into())
            .with_lite_topic_set(self.lite_topic_set.iter().map(|value| value.as_str().into()).collect())
            .with_version(self.version.unwrap_or_default());
        if let Some(option) = self
            .offset_option
            .as_ref()
            .and_then(|option| option.offset_type.as_ref())
        {
            let model = match option {
                v2::offset_option::OffsetType::Policy(policy) => {
                    if !(0..=2).contains(policy) {
                        return Err(ProxyError::illegal_lite_topic(format!(
                            "unknown lite offset policy: {policy}"
                        )));
                    }
                    BrokerOffsetOption::policy(i64::from(*policy))
                }
                v2::offset_option::OffsetType::Offset(offset) => BrokerOffsetOption::offset(*offset),
                v2::offset_option::OffsetType::TailN(tail) => BrokerOffsetOption::tail_n(*tail),
                v2::offset_option::OffsetType::Timestamp(timestamp) => BrokerOffsetOption::timestamp(*timestamp),
            };
            dto.set_offset_option(model);
        }
        Ok(dto)
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct LiteSubscriptionSnapshot {
    pub client_id: String,
    pub topic: ResourceIdentity,
    pub group: ResourceIdentity,
    pub lite_topic_set: BTreeSet<String>,
    pub version: Option<i64>,
    pub offset_option: Option<v2::OffsetOption>,
    pub last_touched: SystemTime,
}

#[derive(Debug, Clone)]
pub struct PreparedTransactionRegistration {
    pub client_id: String,
    pub topic: ResourceIdentity,
    pub message_id: String,
    pub transaction_id: String,
    pub producer_group: String,
    pub transaction_state_table_offset: u64,
    pub commit_log_message_id: String,
    pub message: v2::Message,
    pub orphaned_transaction_recovery_duration: Option<Duration>,
}

#[derive(Debug, Clone, PartialEq)]
pub struct PreparedTransactionHandle {
    pub client_id: String,
    pub topic: ResourceIdentity,
    pub message_id: String,
    pub transaction_id: String,
    pub producer_group: String,
    pub transaction_state_table_offset: u64,
    pub commit_log_message_id: String,
    pub message: v2::Message,
    pub orphaned_transaction_recovery_duration: Option<Duration>,
    pub last_touched: SystemTime,
}

#[derive(Clone)]
pub struct TelemetryLink {
    pub queue: BudgetedQueue<v2::TelemetryCommand>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum TelemetryCommandKind {
    ReconnectEndpoints,
    PrintThreadStackTrace,
    VerifyMessage,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct PendingTelemetryCommand {
    pub client_id: String,
    pub kind: TelemetryCommandKind,
    pub nonce: String,
    pub requested_at: SystemTime,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ThreadStackTraceReport {
    pub client_id: String,
    pub nonce: String,
    pub thread_stack_trace: Option<String>,
    pub reported_at: SystemTime,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct VerifyMessageReport {
    pub client_id: String,
    pub nonce: String,
    pub reported_at: SystemTime,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct PendingLiteUnsubscribeNotice {
    pub client_id: String,
    pub lite_topic: String,
    pub requested_at: SystemTime,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub struct ReapSummary {
    pub removed_sessions: usize,
    pub removed_receipt_handles: usize,
    pub removed_lite_subscriptions: usize,
    pub removed_prepared_transactions: usize,
}

#[derive(Debug, Clone, PartialEq, Eq, Hash)]
struct ReceiptHandleKey {
    client_id: String,
    group: ResourceIdentity,
    topic: ResourceIdentity,
    message_id: String,
}

impl ReceiptHandleKey {
    fn new(
        client_id: impl Into<String>,
        group: ResourceIdentity,
        topic: ResourceIdentity,
        message_id: impl Into<String>,
    ) -> Self {
        Self {
            client_id: client_id.into(),
            group,
            topic,
            message_id: message_id.into(),
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Hash)]
struct LiteSubscriptionKey {
    client_id: String,
    group: ResourceIdentity,
    topic: ResourceIdentity,
}

impl LiteSubscriptionKey {
    fn new(client_id: impl Into<String>, group: ResourceIdentity, topic: ResourceIdentity) -> Self {
        Self {
            client_id: client_id.into(),
            group,
            topic,
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Hash)]
struct PreparedTransactionKey {
    client_id: String,
    transaction_id: String,
}

impl PreparedTransactionKey {
    fn new(client_id: impl Into<String>, transaction_id: impl Into<String>) -> Self {
        Self {
            client_id: client_id.into(),
            transaction_id: transaction_id.into(),
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Hash)]
struct TelemetryCommandKey {
    client_id: String,
    kind: TelemetryCommandKind,
    nonce: String,
}

impl TelemetryCommandKey {
    fn new(client_id: impl Into<String>, kind: TelemetryCommandKind, nonce: impl Into<String>) -> Self {
        Self {
            client_id: client_id.into(),
            kind,
            nonce: nonce.into(),
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Hash)]
struct ThreadStackTraceKey {
    client_id: String,
    nonce: String,
}

impl ThreadStackTraceKey {
    fn new(client_id: impl Into<String>, nonce: impl Into<String>) -> Self {
        Self {
            client_id: client_id.into(),
            nonce: nonce.into(),
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Hash)]
struct LiteUnsubscribeNoticeKey {
    client_id: String,
    lite_topic: String,
}

impl LiteUnsubscribeNoticeKey {
    fn new(client_id: impl Into<String>, lite_topic: impl Into<String>) -> Self {
        Self {
            client_id: client_id.into(),
            lite_topic: lite_topic.into(),
        }
    }
}

impl From<&TrackedReceiptHandle> for ReceiptHandleKey {
    fn from(value: &TrackedReceiptHandle) -> Self {
        Self::new(
            value.client_id.clone(),
            value.group.clone(),
            value.topic.clone(),
            value.message_id.clone(),
        )
    }
}

#[derive(Clone)]
pub struct ClientSessionRegistry<C = ()> {
    sessions: Arc<DashMap<String, ClientSession>>,
    receipt_handles: Arc<DashMap<ReceiptHandleKey, TrackedReceiptHandle>>,
    receipt_renewals: ReceiptRenewalSchedule<ReceiptHandleKey>,
    lite_subscriptions: Arc<DashMap<LiteSubscriptionKey, LiteSubscriptionSnapshot>>,
    prepared_transactions: Arc<DashMap<PreparedTransactionKey, PreparedTransactionHandle>>,
    telemetry_links: Arc<DashMap<String, TelemetryLink>>,
    remoting_channels: Arc<DashMap<String, C>>,
    pending_telemetry_commands: Arc<DashMap<TelemetryCommandKey, PendingTelemetryCommand>>,
    thread_stack_traces: Arc<DashMap<ThreadStackTraceKey, ThreadStackTraceReport>>,
    verify_message_reports: Arc<DashMap<TelemetryCommandKey, VerifyMessageReport>>,
    pending_lite_unsubscribe_notices: Arc<DashMap<LiteUnsubscribeNoticeKey, PendingLiteUnsubscribeNotice>>,
}

impl<C> Default for ClientSessionRegistry<C> {
    fn default() -> Self {
        Self {
            sessions: Arc::default(),
            receipt_handles: Arc::default(),
            receipt_renewals: ReceiptRenewalSchedule::default(),
            lite_subscriptions: Arc::default(),
            prepared_transactions: Arc::default(),
            telemetry_links: Arc::default(),
            remoting_channels: Arc::default(),
            pending_telemetry_commands: Arc::default(),
            thread_stack_traces: Arc::default(),
            verify_message_reports: Arc::default(),
            pending_lite_unsubscribe_notices: Arc::default(),
        }
    }
}

/// Cardinalities of the local session and delivery registries at read time.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct ProxySessionCounts {
    pub sessions: usize,
    pub receipt_handles: usize,
    pub prepared_transactions: usize,
}

impl<C> ClientSessionRegistry<C> {
    /// Samples counts without extending the lifetime of any session or transport.
    pub fn counter_reader(&self) -> impl Fn() -> Option<ProxySessionCounts> + Send + Sync + 'static {
        let sessions = Arc::downgrade(&self.sessions);
        let receipts = Arc::downgrade(&self.receipt_handles);
        let transactions = Arc::downgrade(&self.prepared_transactions);
        move || {
            Some(ProxySessionCounts {
                sessions: sessions.upgrade()?.len(),
                receipt_handles: receipts.upgrade()?.len(),
                prepared_transactions: transactions.upgrade()?.len(),
            })
        }
    }

    pub fn upsert_from_context<P>(&self, context: &ProxyContextWithPrincipal<P>) {
        self.upsert_from_context_with_client_type(context, None);
    }

    pub fn upsert_from_context_with_client_type<P>(
        &self,
        context: &ProxyContextWithPrincipal<P>,
        client_type: Option<i32>,
    ) {
        let Some(client_id) = context.client_id() else {
            return;
        };

        self.upsert_client_identity(client_id, context, client_type);
    }

    pub fn update_membership_from_remoting_heartbeat<P>(
        &self,
        context: &ProxyContextWithPrincipal<P>,
        client_id: &str,
        producer_groups: BTreeSet<String>,
        consumer_groups: BTreeSet<String>,
    ) -> bool {
        self.upsert_client_identity(client_id, context, None);

        let mut changed = false;
        if let Some(mut session) = self.sessions.get_mut(client_id) {
            changed = session.producer_groups != producer_groups || session.consumer_groups != consumer_groups;
            session.producer_groups = producer_groups;
            session.consumer_groups = consumer_groups;
            session.last_seen = SystemTime::now();
        }
        changed
    }

    pub fn unregister_client_groups(
        &self,
        client_id: &str,
        producer_group: Option<&str>,
        consumer_group: Option<&str>,
    ) -> Option<ClientSession> {
        if producer_group.is_none() && consumer_group.is_none() {
            return self.remove_client(client_id);
        }

        let mut snapshot = None;
        if let Some(mut session) = self.sessions.get_mut(client_id) {
            if let Some(producer_group) = producer_group {
                session.producer_groups.remove(producer_group);
            }
            if let Some(consumer_group) = consumer_group {
                session.consumer_groups.remove(consumer_group);
            }
            session.last_seen = SystemTime::now();
            snapshot = Some(session.clone());
        }
        snapshot
    }

    pub fn consumer_client_ids(&self, consumer_group: &str) -> Vec<String> {
        let mut client_ids = self
            .sessions
            .iter()
            .filter(|entry| entry.consumer_groups.contains(consumer_group))
            .map(|entry| entry.client_id.clone())
            .collect::<Vec<_>>();
        client_ids.sort_unstable();
        client_ids
    }

    /// Returns stable snapshots for clients currently registered in a consumer group.
    pub fn consumer_sessions(&self, consumer_group: &str) -> Vec<ClientSession> {
        let mut sessions = self
            .sessions
            .iter()
            .filter(|entry| entry.consumer_groups.contains(consumer_group))
            .map(|entry| entry.clone())
            .collect::<Vec<_>>();
        sessions.sort_unstable_by(|left, right| left.client_id.cmp(&right.client_id));
        sessions
    }

    fn upsert_client_identity<P>(
        &self,
        client_id: &str,
        context: &ProxyContextWithPrincipal<P>,
        client_type: Option<i32>,
    ) {
        let now = SystemTime::now();
        if let Some(mut session) = self.sessions.get_mut(client_id) {
            session.remote_addr = context.remote_addr().map(str::to_owned);
            session.namespace = context.namespace().map(str::to_owned);
            session.language = context.language().map(str::to_owned);
            session.client_version = context.client_version().map(str::to_owned);
            session.connection_id = context.connection_id().map(str::to_owned);
            if let Some(client_type) = client_type {
                session.client_type = Some(client_type);
            }
            session.last_seen = now;
            return;
        }

        self.sessions.insert(
            client_id.to_owned(),
            ClientSession {
                client_id: client_id.to_owned(),
                remote_addr: context.remote_addr().map(str::to_owned),
                namespace: context.namespace().map(str::to_owned),
                language: context.language().map(str::to_owned),
                client_version: context.client_version().map(str::to_owned),
                connection_id: context.connection_id().map(str::to_owned),
                client_type,
                producer_groups: BTreeSet::new(),
                consumer_groups: BTreeSet::new(),
                settings: None,
                last_seen: now,
            },
        );
    }

    pub fn update_settings_from_telemetry<P>(
        &self,
        context: &ProxyContextWithPrincipal<P>,
        settings: &v2::Settings,
    ) -> Option<ClientSettingsSnapshot> {
        let client_id = context.client_id()?;
        let snapshot = ClientSettingsSnapshot::from_proto(settings);
        self.upsert_from_context_with_client_type(context, snapshot.client_type);

        if let Some(mut session) = self.sessions.get_mut(client_id) {
            session.client_type = snapshot.client_type.or(session.client_type);
            session.settings = Some(snapshot.clone());
            session.last_seen = SystemTime::now();
        }

        Some(snapshot)
    }

    pub fn update_effective_settings_from_telemetry<P>(
        &self,
        context: &ProxyContextWithPrincipal<P>,
        settings: &v2::Settings,
        policy_generation: u64,
    ) -> Option<ClientSettingsSnapshot> {
        let client_id = context.client_id()?;
        let snapshot = ClientSettingsSnapshot::from_effective(settings, policy_generation);
        self.upsert_from_context_with_client_type(context, snapshot.client_type);

        if let Some(mut session) = self.sessions.get_mut(client_id) {
            session.client_type = snapshot.client_type.or(session.client_type);
            session.settings = Some(snapshot.clone());
            session.last_seen = SystemTime::now();
        }

        Some(snapshot)
    }

    pub fn settings_for_client(&self, client_id: &str) -> Option<ClientSettingsSnapshot> {
        self.sessions.get(client_id).and_then(|entry| entry.settings.clone())
    }

    pub fn sync_lite_subscription(
        &self,
        client_id: &str,
        request: LiteSubscriptionSyncRequest,
        settings: Option<&ClientSettingsSnapshot>,
    ) -> ProxyResult<LiteSubscriptionSnapshot> {
        self.validate_lite_subscription_sync(client_id, &request, settings)?;

        let key = LiteSubscriptionKey::new(client_id.to_owned(), request.group.clone(), request.topic.clone());
        let mut current = self
            .lite_subscriptions
            .get(&key)
            .map(|entry| entry.clone())
            .unwrap_or_else(|| LiteSubscriptionSnapshot {
                client_id: client_id.to_owned(),
                topic: request.topic.clone(),
                group: request.group.clone(),
                lite_topic_set: BTreeSet::new(),
                version: None,
                offset_option: None,
                last_touched: SystemTime::now(),
            });

        match request.action {
            v2::LiteSubscriptionAction::PartialAdd => {
                let mut merged = current.lite_topic_set.clone();
                merged.extend(request.lite_topic_set.iter().cloned());
                ensure_lite_subscription_quota(merged.len(), settings)?;
                current.lite_topic_set = merged;
            }
            v2::LiteSubscriptionAction::PartialRemove => {
                for lite_topic in &request.lite_topic_set {
                    current.lite_topic_set.remove(lite_topic);
                }
            }
            v2::LiteSubscriptionAction::CompleteAdd => {
                ensure_lite_subscription_quota(request.lite_topic_set.len(), settings)?;
                current.lite_topic_set = request.lite_topic_set.clone();
            }
            v2::LiteSubscriptionAction::CompleteRemove => {
                current.lite_topic_set.clear();
            }
        }

        for lite_topic in &request.lite_topic_set {
            if !current.lite_topic_set.contains(lite_topic) {
                let _ = self.remove_pending_lite_unsubscribe_notice(client_id, lite_topic);
            }
        }

        current.version = request.version;
        current.offset_option = request.offset_option;
        current.last_touched = SystemTime::now();

        if current.lite_topic_set.is_empty() {
            self.lite_subscriptions.remove(&key);
        } else {
            self.lite_subscriptions.insert(key, current.clone());
        }

        Ok(current)
    }

    pub fn validate_lite_subscription_sync(
        &self,
        client_id: &str,
        request: &LiteSubscriptionSyncRequest,
        settings: Option<&ClientSettingsSnapshot>,
    ) -> ProxyResult<()> {
        validate_lite_subscription_request(request, settings)?;
        let key = LiteSubscriptionKey::new(client_id.to_owned(), request.group.clone(), request.topic.clone());
        let current = self
            .lite_subscriptions
            .get(&key)
            .map(|entry| entry.lite_topic_set.clone())
            .unwrap_or_default();
        let resulting_count = match request.action {
            v2::LiteSubscriptionAction::PartialAdd => current.union(&request.lite_topic_set).count(),
            v2::LiteSubscriptionAction::PartialRemove => current.difference(&request.lite_topic_set).count(),
            v2::LiteSubscriptionAction::CompleteAdd => request.lite_topic_set.len(),
            v2::LiteSubscriptionAction::CompleteRemove => 0,
        };
        ensure_lite_subscription_quota(resulting_count, settings)
    }

    pub fn lite_subscription(
        &self,
        client_id: &str,
        group: &ResourceIdentity,
        topic: &ResourceIdentity,
    ) -> Option<LiteSubscriptionSnapshot> {
        self.lite_subscriptions
            .get(&LiteSubscriptionKey::new(
                client_id.to_owned(),
                group.clone(),
                topic.clone(),
            ))
            .map(|entry| entry.clone())
    }

    pub fn lite_subscriptions_for_topic(&self, topic: &ResourceIdentity) -> Vec<LiteSubscriptionSnapshot> {
        self.lite_subscriptions
            .iter()
            .filter(|entry| entry.value().topic == *topic)
            .map(|entry| entry.clone())
            .collect()
    }

    pub fn all_lite_subscriptions(&self) -> Vec<LiteSubscriptionSnapshot> {
        self.lite_subscriptions.iter().map(|entry| entry.clone()).collect()
    }

    pub fn lite_subscriptions_for_topic_and_lite(
        &self,
        topic: &ResourceIdentity,
        lite_topic: &str,
    ) -> Vec<LiteSubscriptionSnapshot> {
        self.lite_subscriptions
            .iter()
            .filter(|entry| {
                let snapshot = entry.value();
                snapshot.topic == *topic && snapshot.lite_topic_set.contains(lite_topic)
            })
            .map(|entry| entry.clone())
            .collect()
    }

    pub fn lite_subscriptions_for_group_and_lite(
        &self,
        group: &ResourceIdentity,
        lite_topic: &str,
    ) -> Vec<LiteSubscriptionSnapshot> {
        self.lite_subscriptions
            .iter()
            .filter(|entry| {
                let snapshot = entry.value();
                snapshot.group == *group && snapshot.lite_topic_set.contains(lite_topic)
            })
            .map(|entry| entry.clone())
            .collect()
    }

    pub fn remove_lite_topic(
        &self,
        client_id: &str,
        group: &ResourceIdentity,
        topic: &ResourceIdentity,
        lite_topic: &str,
    ) -> Option<LiteSubscriptionSnapshot> {
        let key = LiteSubscriptionKey::new(client_id.to_owned(), group.clone(), topic.clone());
        let mut snapshot = self.lite_subscriptions.get_mut(&key)?;
        snapshot.lite_topic_set.remove(lite_topic);
        snapshot.last_touched = SystemTime::now();
        let result = snapshot.clone();
        let remove_entry = snapshot.lite_topic_set.is_empty();
        drop(snapshot);
        let _ = self.remove_pending_lite_unsubscribe_notice(client_id, lite_topic);
        if remove_entry {
            self.lite_subscriptions.remove(&key);
        }
        Some(result)
    }

    pub fn track_prepared_transaction(
        &self,
        registration: PreparedTransactionRegistration,
    ) -> PreparedTransactionHandle {
        let tracked = PreparedTransactionHandle {
            client_id: registration.client_id.clone(),
            topic: registration.topic,
            message_id: registration.message_id,
            transaction_id: registration.transaction_id.clone(),
            producer_group: registration.producer_group,
            transaction_state_table_offset: registration.transaction_state_table_offset,
            commit_log_message_id: registration.commit_log_message_id,
            message: registration.message,
            orphaned_transaction_recovery_duration: registration.orphaned_transaction_recovery_duration,
            last_touched: SystemTime::now(),
        };
        self.prepared_transactions.insert(
            PreparedTransactionKey::new(registration.client_id, registration.transaction_id),
            tracked.clone(),
        );
        tracked
    }

    pub fn bind_telemetry_link(&self, client_id: impl Into<String>, queue: BudgetedQueue<v2::TelemetryCommand>) {
        let client_id = client_id.into();
        self.telemetry_links.insert(client_id.clone(), TelemetryLink { queue });
        self.clear_pending_telemetry_commands_of_kind(client_id.as_str(), TelemetryCommandKind::ReconnectEndpoints);
    }

    pub fn send_telemetry_command(&self, client_id: &str, command: v2::TelemetryCommand) -> bool {
        let Some(link) = self.telemetry_links.get(client_id) else {
            return false;
        };

        let retained_bytes = estimated_protobuf_retained_bytes(&command);
        if !matches!(
            link.queue.try_push_control(command, retained_bytes),
            rocketmq_runtime::QueueEnqueueStatus::Rejected { .. }
        ) {
            true
        } else {
            let failed_queue = link.queue.clone();
            drop(link);
            self.unbind_telemetry_link_if_same(client_id, &failed_queue);
            false
        }
    }

    fn unbind_telemetry_link_if_same(&self, client_id: &str, expected: &BudgetedQueue<v2::TelemetryCommand>) -> bool {
        self.telemetry_links
            .remove_if(client_id, |_, current| current.queue.is_same_queue(expected))
            .is_some()
    }

    pub fn unbind_telemetry_link(&self, client_id: &str) -> bool {
        self.telemetry_links.remove(client_id).is_some()
    }

    pub fn has_telemetry_link(&self, client_id: &str) -> bool {
        self.telemetry_links.contains_key(client_id)
    }

    pub fn bind_remoting_channel(&self, client_id: impl Into<String>, channel: C) {
        self.remoting_channels.insert(client_id.into(), channel);
    }

    pub fn remoting_channel(&self, client_id: &str) -> Option<C>
    where
        C: Clone,
    {
        self.remoting_channels.get(client_id).map(|entry| entry.clone())
    }

    pub fn register_pending_telemetry_command(&self, client_id: &str, kind: TelemetryCommandKind, nonce: &str) -> bool {
        let trimmed_nonce = nonce.trim();
        if trimmed_nonce.is_empty() {
            return false;
        }

        let key = TelemetryCommandKey::new(client_id, kind, trimmed_nonce);
        if self.pending_telemetry_commands.contains_key(&key) {
            return false;
        }

        self.pending_telemetry_commands.insert(
            key,
            PendingTelemetryCommand {
                client_id: client_id.to_owned(),
                kind,
                nonce: trimmed_nonce.to_owned(),
                requested_at: SystemTime::now(),
            },
        );
        true
    }

    pub fn has_pending_telemetry_command(&self, client_id: &str, kind: TelemetryCommandKind, nonce: &str) -> bool {
        self.pending_telemetry_commands
            .contains_key(&TelemetryCommandKey::new(client_id, kind, nonce.trim()))
    }

    pub fn remove_pending_telemetry_command(
        &self,
        client_id: &str,
        kind: TelemetryCommandKind,
        nonce: &str,
    ) -> Option<PendingTelemetryCommand> {
        let trimmed_nonce = nonce.trim();
        if trimmed_nonce.is_empty() {
            return None;
        }
        self.pending_telemetry_commands
            .remove(&TelemetryCommandKey::new(client_id, kind, trimmed_nonce))
            .map(|(_, command)| command)
    }

    pub fn complete_print_thread_stack_trace(
        &self,
        client_id: &str,
        nonce: &str,
        thread_stack_trace: Option<String>,
    ) -> bool {
        let Some(command) =
            self.remove_pending_telemetry_command(client_id, TelemetryCommandKind::PrintThreadStackTrace, nonce)
        else {
            return false;
        };

        self.thread_stack_traces.insert(
            ThreadStackTraceKey::new(client_id, command.nonce.as_str()),
            ThreadStackTraceReport {
                client_id: client_id.to_owned(),
                nonce: command.nonce,
                thread_stack_trace,
                reported_at: SystemTime::now(),
            },
        );
        true
    }

    pub fn complete_verify_message(&self, client_id: &str, nonce: &str) -> bool {
        let Some(command) =
            self.remove_pending_telemetry_command(client_id, TelemetryCommandKind::VerifyMessage, nonce)
        else {
            return false;
        };
        self.verify_message_reports.insert(
            TelemetryCommandKey::new(client_id, TelemetryCommandKind::VerifyMessage, command.nonce.as_str()),
            VerifyMessageReport {
                client_id: client_id.to_owned(),
                nonce: command.nonce,
                reported_at: SystemTime::now(),
            },
        );
        true
    }

    pub fn thread_stack_trace_report(&self, client_id: &str, nonce: &str) -> Option<ThreadStackTraceReport> {
        self.thread_stack_traces
            .get(&ThreadStackTraceKey::new(client_id, nonce.trim()))
            .map(|entry| entry.clone())
    }

    pub fn verify_message_report(&self, client_id: &str, nonce: &str) -> Option<VerifyMessageReport> {
        self.verify_message_reports
            .get(&TelemetryCommandKey::new(
                client_id,
                TelemetryCommandKind::VerifyMessage,
                nonce.trim(),
            ))
            .map(|entry| entry.clone())
    }

    pub fn register_pending_lite_unsubscribe_notice(&self, client_id: &str, lite_topic: &str) -> bool {
        let trimmed_lite_topic = lite_topic.trim();
        if trimmed_lite_topic.is_empty() {
            return false;
        }

        let key = LiteUnsubscribeNoticeKey::new(client_id, trimmed_lite_topic);
        if self.pending_lite_unsubscribe_notices.contains_key(&key) {
            return false;
        }

        self.pending_lite_unsubscribe_notices.insert(
            key,
            PendingLiteUnsubscribeNotice {
                client_id: client_id.to_owned(),
                lite_topic: trimmed_lite_topic.to_owned(),
                requested_at: SystemTime::now(),
            },
        );
        true
    }

    pub fn remove_pending_lite_unsubscribe_notice(
        &self,
        client_id: &str,
        lite_topic: &str,
    ) -> Option<PendingLiteUnsubscribeNotice> {
        let trimmed_lite_topic = lite_topic.trim();
        if trimmed_lite_topic.is_empty() {
            return None;
        }
        self.pending_lite_unsubscribe_notices
            .remove(&LiteUnsubscribeNoticeKey::new(client_id, trimmed_lite_topic))
            .map(|(_, notice)| notice)
    }

    pub fn has_pending_lite_unsubscribe_notice(&self, client_id: &str, lite_topic: &str) -> bool {
        self.pending_lite_unsubscribe_notices
            .contains_key(&LiteUnsubscribeNoticeKey::new(client_id, lite_topic.trim()))
    }

    pub fn prepared_transaction(
        &self,
        client_id: &str,
        transaction_id: &str,
        message_id: &str,
    ) -> Option<PreparedTransactionHandle> {
        let transaction_id = transaction_id.trim();
        if !transaction_id.is_empty() {
            let key = PreparedTransactionKey::new(client_id.to_owned(), transaction_id.to_owned());
            if let Some(mut tracked) = self.prepared_transactions.get_mut(&key) {
                tracked.last_touched = SystemTime::now();
                return Some(tracked.clone());
            }
        }

        let trimmed_message_id = message_id.trim();
        if trimmed_message_id.is_empty() {
            return None;
        }

        let matching_key = self
            .prepared_transactions
            .iter()
            .find(|entry| entry.key().client_id == client_id && entry.value().message_id == trimmed_message_id)
            .map(|entry| entry.key().clone())?;
        let mut tracked = self.prepared_transactions.get_mut(&matching_key)?;
        tracked.last_touched = SystemTime::now();
        Some(tracked.clone())
    }

    pub fn remove_prepared_transaction(
        &self,
        client_id: &str,
        transaction_id: &str,
        message_id: &str,
    ) -> Option<PreparedTransactionHandle> {
        let transaction_id = transaction_id.trim();
        if !transaction_id.is_empty() {
            if let Some((_, tracked)) = self.prepared_transactions.remove(&PreparedTransactionKey::new(
                client_id.to_owned(),
                transaction_id.to_owned(),
            )) {
                return Some(tracked);
            }
        }

        let trimmed_message_id = message_id.trim();
        if trimmed_message_id.is_empty() {
            return None;
        }

        let matching_key = self
            .prepared_transactions
            .iter()
            .find(|entry| entry.key().client_id == client_id && entry.value().message_id == trimmed_message_id)
            .map(|entry| entry.key().clone())?;
        self.prepared_transactions
            .remove(&matching_key)
            .map(|(_, tracked)| tracked)
    }

    pub fn prepared_transactions_due_for_recovery(&self, now: SystemTime) -> Vec<PreparedTransactionHandle> {
        self.prepared_transactions
            .iter()
            .filter_map(|entry| {
                let tracked = entry.value();
                let recovery_duration = tracked.orphaned_transaction_recovery_duration?;
                is_expired(tracked.last_touched, now, recovery_duration).then(|| tracked.clone())
            })
            .collect()
    }

    pub fn track_receipt_handle(&self, registration: ReceiptHandleRegistration) -> TrackedReceiptHandle {
        let now = SystemTime::now();
        let invisible_duration = registration.invisible_duration;
        let tracked = TrackedReceiptHandle {
            client_id: registration.client_id,
            group: registration.group,
            topic: registration.topic,
            message_id: registration.message_id,
            original_receipt_handle: registration.receipt_handle.clone(),
            receipt_handle: registration.receipt_handle,
            invisible_duration,
            delivery_attempt: registration.delivery_attempt,
            retry_backoff: registration.retry_backoff,
            last_touched: now,
            next_renew_at: renew_at(now, invisible_duration),
            cancellation: CancellationToken::new(),
        };
        let key = ReceiptHandleKey::from(&tracked);
        if let Some((_, previous)) = self.receipt_handles.remove(&key) {
            previous.cancellation.cancel();
        }
        let (deadline, expires_at) = renewal_window(tokio::time::Instant::now(), invisible_duration);
        self.receipt_renewals.schedule(key.clone(), deadline, expires_at);
        self.receipt_handles.insert(key, tracked.clone());
        tracked
    }

    pub fn tracked_receipt_handle(
        &self,
        client_id: &str,
        group: &ResourceIdentity,
        topic: &ResourceIdentity,
        message_id: &str,
    ) -> Option<TrackedReceiptHandle> {
        let key = ReceiptHandleKey::new(client_id, group.clone(), topic.clone(), message_id);
        self.receipt_handles.get(&key).map(|entry| entry.clone())
    }

    pub fn update_receipt_handle(
        &self,
        client_id: &str,
        group: &ResourceIdentity,
        topic: &ResourceIdentity,
        message_id: &str,
        new_receipt_handle: &str,
        invisible_duration: Duration,
    ) -> Option<TrackedReceiptHandle> {
        let key = self.resolve_receipt_handle_key(client_id, group, topic, message_id, None)?;
        let mut tracked = self.receipt_handles.get_mut(&key)?;
        let now = SystemTime::now();
        tracked.cancellation.cancel();
        tracked.receipt_handle = new_receipt_handle.to_owned();
        tracked.invisible_duration = invisible_duration;
        tracked.last_touched = now;
        tracked.next_renew_at = renew_at(now, invisible_duration);
        tracked.cancellation = CancellationToken::new();
        let (deadline, expires_at) = renewal_window(tokio::time::Instant::now(), invisible_duration);
        self.receipt_renewals.schedule(key, deadline, expires_at);
        Some(tracked.clone())
    }

    pub fn update_receipt_handle_matching(
        &self,
        client_id: &str,
        group: &ResourceIdentity,
        topic: &ResourceIdentity,
        message_id: &str,
        current_receipt_handle: &str,
        new_receipt_handle: &str,
        invisible_duration: Duration,
    ) -> Option<TrackedReceiptHandle> {
        let key = self.resolve_receipt_handle_key(client_id, group, topic, message_id, Some(current_receipt_handle))?;
        let mut tracked = self.receipt_handles.get_mut(&key)?;
        if tracked.receipt_handle != current_receipt_handle {
            return None;
        }
        let now = SystemTime::now();
        tracked.cancellation.cancel();
        tracked.receipt_handle = new_receipt_handle.to_owned();
        tracked.invisible_duration = invisible_duration;
        tracked.last_touched = now;
        tracked.next_renew_at = renew_at(now, invisible_duration);
        tracked.cancellation = CancellationToken::new();
        let (deadline, expires_at) = renewal_window(tokio::time::Instant::now(), invisible_duration);
        self.receipt_renewals.schedule(key, deadline, expires_at);
        Some(tracked.clone())
    }

    pub fn mark_receipt_handle_renew_attempted(
        &self,
        client_id: &str,
        group: &ResourceIdentity,
        topic: &ResourceIdentity,
        message_id: &str,
        invisible_duration: Duration,
    ) -> Option<TrackedReceiptHandle> {
        let key = self.resolve_receipt_handle_key(client_id, group, topic, message_id, None)?;
        let mut tracked = self.receipt_handles.get_mut(&key)?;
        let now = SystemTime::now();
        tracked.next_renew_at = renew_at(now, invisible_duration);
        let (deadline, expires_at) = renewal_window(tokio::time::Instant::now(), invisible_duration);
        self.receipt_renewals.schedule(key, deadline, expires_at);
        Some(tracked.clone())
    }

    pub fn remove_receipt_handle(
        &self,
        client_id: &str,
        group: &ResourceIdentity,
        topic: &ResourceIdentity,
        message_id: &str,
    ) -> Option<TrackedReceiptHandle> {
        let key = self.resolve_receipt_handle_key(client_id, group, topic, message_id, None)?;
        self.remove_receipt_handle_by_key(&key)
    }

    /// Stops tracking the receipt that `receipt_handle` refers to and returns it.
    ///
    /// `receipt_handle` may be the handle the client received or the latest renewed one. The
    /// returned record's `receipt_handle` is the latest handle: after an auto-renewal only that
    /// handle reaches the Broker's current checkpoint. A handle from an older delivery of the same
    /// message refers to neither, so it never removes a newer delivery.
    pub fn remove_receipt_handle_matching(
        &self,
        client_id: &str,
        group: &ResourceIdentity,
        topic: &ResourceIdentity,
        message_id: &str,
        receipt_handle: &str,
    ) -> Option<TrackedReceiptHandle> {
        let key = self.resolve_receipt_handle_key(client_id, group, topic, message_id, Some(receipt_handle))?;
        let dashmap::mapref::entry::Entry::Occupied(entry) = self.receipt_handles.entry(key.clone()) else {
            return None;
        };
        if !entry.get().is_referred_to_by(receipt_handle) {
            return None;
        }
        // Keep the record locked until its renewal is removed. A replacement
        // delivery of the same message must retain its own new deadline.
        let _ = self.receipt_renewals.remove(&key);
        let tracked = entry.remove();
        tracked.cancellation.cancel();
        Some(tracked)
    }

    pub fn remove(&self, client_id: &str) -> Option<ClientSession> {
        self.remove_client(client_id)
    }

    pub fn remove_client(&self, client_id: &str) -> Option<ClientSession> {
        let session = self.sessions.remove(client_id).map(|(_, session)| session);
        let keys = self
            .receipt_handles
            .iter()
            .filter(|entry| entry.key().client_id == client_id)
            .map(|entry| entry.key().clone())
            .collect::<Vec<_>>();
        for key in keys {
            let _ = self.remove_receipt_handle_by_key(&key);
        }
        let lite_keys = self
            .lite_subscriptions
            .iter()
            .filter(|entry| entry.key().client_id == client_id)
            .map(|entry| entry.key().clone())
            .collect::<Vec<_>>();
        for key in lite_keys {
            let _ = self.lite_subscriptions.remove(&key);
        }
        let prepared_transaction_keys = self
            .prepared_transactions
            .iter()
            .filter(|entry| entry.key().client_id == client_id)
            .map(|entry| entry.key().clone())
            .collect::<Vec<_>>();
        for key in prepared_transaction_keys {
            let _ = self.prepared_transactions.remove(&key);
        }
        self.telemetry_links.remove(client_id);
        self.remoting_channels.remove(client_id);
        let pending_telemetry_keys = self
            .pending_telemetry_commands
            .iter()
            .filter(|entry| entry.key().client_id == client_id)
            .map(|entry| entry.key().clone())
            .collect::<Vec<_>>();
        for key in pending_telemetry_keys {
            let _ = self.pending_telemetry_commands.remove(&key);
        }
        let thread_stack_trace_keys = self
            .thread_stack_traces
            .iter()
            .filter(|entry| entry.key().client_id == client_id)
            .map(|entry| entry.key().clone())
            .collect::<Vec<_>>();
        for key in thread_stack_trace_keys {
            let _ = self.thread_stack_traces.remove(&key);
        }
        let verify_message_report_keys = self
            .verify_message_reports
            .iter()
            .filter(|entry| entry.key().client_id == client_id)
            .map(|entry| entry.key().clone())
            .collect::<Vec<_>>();
        for key in verify_message_report_keys {
            let _ = self.verify_message_reports.remove(&key);
        }
        let pending_lite_unsubscribe_keys = self
            .pending_lite_unsubscribe_notices
            .iter()
            .filter(|entry| entry.key().client_id == client_id)
            .map(|entry| entry.key().clone())
            .collect::<Vec<_>>();
        for key in pending_lite_unsubscribe_keys {
            let _ = self.pending_lite_unsubscribe_notices.remove(&key);
        }
        session
    }

    pub fn get(&self, client_id: &str) -> Option<ClientSession> {
        self.sessions.get(client_id).map(|entry| entry.clone())
    }

    pub fn len(&self) -> usize {
        self.sessions.len()
    }

    pub fn tracked_handle_count(&self) -> usize {
        self.receipt_handles.len()
    }

    pub fn receipt_handles_due_for_renewal(&self, now: SystemTime) -> Vec<TrackedReceiptHandle> {
        self.receipt_handles
            .iter()
            .filter(|entry| entry.next_renew_at <= now)
            .map(|entry| entry.clone())
            .collect()
    }

    /// Waits until the earliest live receipt renewal is due or the schedule changes.
    pub async fn wait_for_receipt_renewal(&self) {
        self.receipt_renewals.wait_until_due().await;
    }

    /// Claims up to `limit` due receipts, treating a limit of zero as one.
    /// Before returning, the registry installs a lease on each claimed receipt.
    /// The lease cannot extend past the receipt's expiry.
    pub fn claim_due_receipt_handles(&self, limit: usize, lease: Duration) -> Vec<ClaimedReceiptHandle> {
        let batch = self
            .receipt_renewals
            .claim_due(tokio::time::Instant::now(), limit.max(1), lease);
        for key in batch.expired {
            if let Some((_, tracked)) = self.receipt_handles.remove(&key) {
                tracked.cancellation.cancel();
            }
        }

        batch
            .claims
            .into_iter()
            .filter_map(|claim| {
                let tracked = self.receipt_handles.get(&claim.key).map(|entry| entry.clone());
                match tracked {
                    Some(tracked) if !tracked.cancellation.is_cancelled() => Some(ClaimedReceiptHandle {
                        tracked,
                        key: claim.key,
                        token: claim.token,
                        due_at: claim.due_at,
                        expires_at: claim.expires_at,
                    }),
                    _ => {
                        let _ = self.receipt_renewals.remove_claim(&claim.key, claim.token, false);
                        None
                    }
                }
            })
            .collect()
    }

    /// Returns whether a claimed renewal still refers to the current receipt generation.
    pub fn receipt_renewal_claim_is_current(&self, claim: &ClaimedReceiptHandle) -> bool {
        if claim.tracked.cancellation.is_cancelled() || !self.receipt_renewals.is_current(&claim.key, claim.token) {
            return false;
        }
        self.receipt_handles
            .get(&claim.key)
            .is_some_and(|tracked| tracked.receipt_handle == claim.tracked.receipt_handle)
    }

    /// Applies a successful renewal only when the claimed generation is still current.
    pub fn complete_receipt_handle_renewal(
        &self,
        claim: &ClaimedReceiptHandle,
        new_receipt_handle: &str,
        invisible_duration: Duration,
    ) -> bool {
        let (deadline, expires_at) = renewal_window(tokio::time::Instant::now(), invisible_duration);
        if !self
            .receipt_renewals
            .reschedule_claim(&claim.key, claim.token, deadline, expires_at, false)
        {
            return false;
        }
        let Some(mut tracked) = self.receipt_handles.get_mut(&claim.key) else {
            let _ = self.receipt_renewals.remove(&claim.key);
            return false;
        };
        if tracked.receipt_handle != claim.tracked.receipt_handle {
            return false;
        }
        tracked.cancellation.cancel();
        let now = SystemTime::now();
        tracked.receipt_handle = new_receipt_handle.to_owned();
        tracked.invisible_duration = invisible_duration;
        tracked.last_touched = now;
        tracked.next_renew_at = renew_at(now, invisible_duration);
        tracked.cancellation = CancellationToken::new();
        true
    }

    /// Reschedules a transient renewal failure if its claim is still current.
    pub fn retry_receipt_handle_renewal(&self, claim: &ClaimedReceiptHandle, delay: Duration) -> bool {
        let now = tokio::time::Instant::now();
        let deadline = now.checked_add(delay).unwrap_or(claim.expires_at).min(claim.expires_at);
        if !self
            .receipt_renewals
            .reschedule_claim(&claim.key, claim.token, deadline, claim.expires_at, true)
        {
            return false;
        }
        if let Some(mut tracked) = self.receipt_handles.get_mut(&claim.key) {
            let wall_now = SystemTime::now();
            tracked.next_renew_at = wall_now.checked_add(delay).unwrap_or(wall_now);
        }
        true
    }

    /// Removes an invalid receipt only when the response matches the claimed generation.
    pub fn invalidate_receipt_handle_renewal(&self, claim: &ClaimedReceiptHandle) -> bool {
        if !self.receipt_renewals.remove_claim(&claim.key, claim.token, true) {
            return false;
        }
        self.receipt_handles.remove(&claim.key).is_some_and(|(_, tracked)| {
            tracked.cancellation.cancel();
            true
        })
    }

    /// Returns current receipt-renewal scheduler counters.
    pub fn receipt_renewal_metrics_snapshot(&self) -> ReceiptRenewalMetricsSnapshot {
        self.receipt_renewals.metrics_snapshot()
    }

    pub fn lite_subscription_count(&self) -> usize {
        self.lite_subscriptions.len()
    }

    pub fn prepared_transaction_count(&self) -> usize {
        self.prepared_transactions.len()
    }

    pub fn telemetry_link_count(&self) -> usize {
        self.telemetry_links.len()
    }

    pub fn remoting_channel_count(&self) -> usize {
        self.remoting_channels.len()
    }

    pub fn pending_telemetry_command_count(&self) -> usize {
        self.pending_telemetry_commands.len()
    }

    pub fn verify_message_report_count(&self) -> usize {
        self.verify_message_reports.len()
    }

    pub fn thread_stack_trace_report_count(&self) -> usize {
        self.thread_stack_traces.len()
    }

    pub fn pending_lite_unsubscribe_notice_count(&self) -> usize {
        self.pending_lite_unsubscribe_notices.len()
    }

    pub fn is_empty(&self) -> bool {
        self.sessions.is_empty()
            && self.receipt_handles.is_empty()
            && self.lite_subscriptions.is_empty()
            && self.prepared_transactions.is_empty()
            && self.telemetry_links.is_empty()
            && self.pending_telemetry_commands.is_empty()
            && self.thread_stack_traces.is_empty()
            && self.verify_message_reports.is_empty()
            && self.pending_lite_unsubscribe_notices.is_empty()
    }

    fn clear_pending_telemetry_commands_of_kind(&self, client_id: &str, kind: TelemetryCommandKind) {
        let keys = self
            .pending_telemetry_commands
            .iter()
            .filter(|entry| entry.key().client_id == client_id && entry.key().kind == kind)
            .map(|entry| entry.key().clone())
            .collect::<Vec<_>>();
        for key in keys {
            let _ = self.pending_telemetry_commands.remove(&key);
        }
    }

    pub fn reap_expired(&self, client_ttl: Duration, receipt_handle_ttl: Duration) -> ReapSummary {
        let now = SystemTime::now();
        let mut summary = ReapSummary::default();

        let expired_sessions = self
            .sessions
            .iter()
            .filter(|entry| is_expired(entry.last_seen, now, client_ttl))
            .map(|entry| entry.key().clone())
            .collect::<Vec<_>>();
        for client_id in expired_sessions {
            if self.remove_client(&client_id).is_some() {
                summary.removed_sessions += 1;
            }
        }

        let expired_receipt_handles = self
            .receipt_handles
            .iter()
            .filter(|entry| is_expired(entry.last_touched, now, receipt_handle_ttl))
            .map(|entry| entry.key().clone())
            .collect::<Vec<_>>();
        for key in expired_receipt_handles {
            if self.remove_receipt_handle_by_key(&key).is_some() {
                summary.removed_receipt_handles += 1;
            }
        }

        let expired_lite_subscriptions = self
            .lite_subscriptions
            .iter()
            .filter(|entry| is_expired(entry.last_touched, now, client_ttl))
            .map(|entry| entry.key().clone())
            .collect::<Vec<_>>();
        for key in expired_lite_subscriptions {
            if self.lite_subscriptions.remove(&key).is_some() {
                summary.removed_lite_subscriptions += 1;
            }
        }

        let expired_prepared_transactions = self
            .prepared_transactions
            .iter()
            .filter(|entry| is_expired(entry.last_touched, now, client_ttl))
            .map(|entry| entry.key().clone())
            .collect::<Vec<_>>();
        for key in expired_prepared_transactions {
            if self.prepared_transactions.remove(&key).is_some() {
                summary.removed_prepared_transactions += 1;
            }
        }

        summary
    }

    /// Returns the key under which the receipt is tracked, if it is tracked.
    ///
    /// Only a request without a message ID searches by its receipt handle. That search reads all
    /// tracked receipts, and a client that renews its receipts itself has none here.
    fn resolve_receipt_handle_key(
        &self,
        client_id: &str,
        group: &ResourceIdentity,
        topic: &ResourceIdentity,
        message_id: &str,
        receipt_handle: Option<&str>,
    ) -> Option<ReceiptHandleKey> {
        let trimmed_message_id = message_id.trim();
        if !trimmed_message_id.is_empty() {
            return Some(ReceiptHandleKey::new(
                client_id,
                group.clone(),
                topic.clone(),
                trimmed_message_id,
            ));
        }

        let receipt_handle = receipt_handle?;
        self.receipt_handles
            .iter()
            .find(|entry| {
                entry.key().client_id == client_id
                    && entry.key().group == *group
                    && entry.key().topic == *topic
                    && entry.value().is_referred_to_by(receipt_handle)
            })
            .map(|entry| entry.key().clone())
    }

    fn remove_receipt_handle_by_key(&self, key: &ReceiptHandleKey) -> Option<TrackedReceiptHandle> {
        let _ = self.receipt_renewals.remove(key);
        self.receipt_handles.remove(key).map(|(_, tracked)| {
            tracked.cancellation.cancel();
            tracked
        })
    }
}

fn resource_identity(resource: &v2::Resource) -> ResourceIdentity {
    ResourceIdentity::new(resource.resource_namespace.clone(), resource.name.clone())
}

pub fn build_lite_subscription_sync_request(
    request: &v2::SyncLiteSubscriptionRequest,
) -> ProxyResult<LiteSubscriptionSyncRequest> {
    let action = v2::LiteSubscriptionAction::try_from(request.action)
        .map_err(|_| ProxyError::illegal_lite_topic(format!("unknown lite subscription action: {}", request.action)))?;
    let topic = resource_identity(
        request
            .topic
            .as_ref()
            .ok_or_else(|| ProxyError::illegal_lite_topic("topic must not be empty"))?,
    );
    let group = resource_identity(
        request
            .group
            .as_ref()
            .ok_or_else(|| ProxyError::illegal_lite_topic("group must not be empty"))?,
    );
    let lite_topic_set = request
        .lite_topic_set
        .iter()
        .map(|lite_topic| lite_topic.trim())
        .filter(|lite_topic| !lite_topic.is_empty())
        .map(ToOwned::to_owned)
        .collect::<BTreeSet<_>>();

    Ok(LiteSubscriptionSyncRequest {
        action,
        topic,
        group,
        lite_topic_set,
        version: request.version,
        offset_option: request.offset_option,
    })
}

fn proto_duration(duration: &prost_types::Duration) -> Option<Duration> {
    if duration.seconds < 0 || duration.nanos < 0 || duration.nanos >= 1_000_000_000 {
        return None;
    }

    let seconds = u64::try_from(duration.seconds).ok()?;
    let nanos = u32::try_from(duration.nanos).ok()?;
    Some(Duration::new(seconds, nanos))
}

fn settings_backoff_from_proto(strategy: &v2::retry_policy::Strategy) -> Option<SettingsBackoffPolicy> {
    match strategy {
        v2::retry_policy::Strategy::ExponentialBackoff(policy) => Some(SettingsBackoffPolicy::Exponential {
            initial: policy.initial.as_ref().and_then(proto_duration)?,
            max: policy.max.as_ref().and_then(proto_duration)?,
            multiplier: policy.multiplier.max(1.0).round() as u64,
        }),
        v2::retry_policy::Strategy::CustomizedBackoff(policy) => Some(SettingsBackoffPolicy::Customized {
            next: policy.next.iter().map(proto_duration).collect::<Option<Vec<_>>>()?,
        }),
    }
}

fn is_expired(instant: SystemTime, now: SystemTime, ttl: Duration) -> bool {
    match now.duration_since(instant) {
        Ok(elapsed) => elapsed >= ttl,
        Err(_) => false,
    }
}

fn renew_at(now: SystemTime, invisible_duration: Duration) -> SystemTime {
    now.checked_add(auto_renew_interval(invisible_duration)).unwrap_or(now)
}

fn renewal_window(
    now: tokio::time::Instant,
    invisible_duration: Duration,
) -> (tokio::time::Instant, tokio::time::Instant) {
    let expires_at = now.checked_add(invisible_duration).unwrap_or(now);
    let deadline = now.checked_add(auto_renew_interval(invisible_duration)).unwrap_or(now);
    (deadline.min(expires_at), expires_at)
}

fn auto_renew_interval(invisible_duration: Duration) -> Duration {
    let half_millis = invisible_duration.as_millis().saturating_div(2).clamp(1_000, 15_000) as u64;
    Duration::from_millis(half_millis)
}

fn validate_lite_subscription_request(
    request: &LiteSubscriptionSyncRequest,
    settings: Option<&ClientSettingsSnapshot>,
) -> ProxyResult<()> {
    if request.topic.name().is_empty() {
        return Err(ProxyError::illegal_lite_topic("topic name must not be empty"));
    }
    if request.group.name().is_empty() {
        return Err(ProxyError::illegal_lite_topic("group name must not be empty"));
    }

    let max_lite_topic_size = settings
        .and_then(|settings| settings.subscription.as_ref())
        .and_then(|subscription| subscription.max_lite_topic_size)
        .unwrap_or(64) as usize;

    for lite_topic in &request.lite_topic_set {
        if lite_topic.is_empty() {
            return Err(ProxyError::illegal_lite_topic("lite topic must not be empty"));
        }
        if lite_topic.len() > max_lite_topic_size {
            return Err(ProxyError::illegal_lite_topic(format!(
                "lite topic '{lite_topic}' exceeds max length {max_lite_topic_size}"
            )));
        }

        let Some(lmq_name) = to_lmq_name(request.topic.name(), lite_topic) else {
            return Err(ProxyError::illegal_lite_topic(format!(
                "failed to compose lite topic '{lite_topic}' for topic '{}'",
                request.topic.name()
            )));
        };
        let Some((parent_topic, parsed_lite_topic)) = get_parent_and_lite_topic(&lmq_name) else {
            return Err(ProxyError::illegal_lite_topic(format!(
                "lite topic '{lite_topic}' cannot be encoded as LMQ name"
            )));
        };
        if parent_topic != request.topic.name() || parsed_lite_topic != *lite_topic {
            return Err(ProxyError::illegal_lite_topic(format!(
                "lite topic '{lite_topic}' contains unsupported characters"
            )));
        }
    }

    Ok(())
}

fn ensure_lite_subscription_quota(size: usize, settings: Option<&ClientSettingsSnapshot>) -> ProxyResult<()> {
    let quota = settings
        .and_then(|settings| settings.subscription.as_ref())
        .and_then(|subscription| subscription.lite_subscription_quota)
        .unwrap_or(1200) as usize;
    if size > quota {
        return Err(ProxyError::lite_subscription_quota_exceeded(format!(
            "lite subscription count {size} exceeds quota {quota}"
        )));
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use std::collections::BTreeSet;
    use std::time::Duration;
    use std::time::SystemTime;

    use rocketmq_runtime::BudgetLimit;
    use rocketmq_runtime::BudgetedQueue;
    use rocketmq_runtime::FullPolicy;
    use rocketmq_runtime::RateLimit;
    use rocketmq_runtime::ResourceBudgetTree;
    use tokio_util::sync::CancellationToken;

    use super::ClientSession;
    type ClientSessionRegistry = super::ClientSessionRegistry<()>;
    use super::ClientSettingsSnapshot;
    use super::LiteSubscriptionSyncRequest;
    use super::PreparedTransactionRegistration;
    use super::ReceiptHandleRegistration;
    use super::SubscriptionSettingsSnapshot;
    use super::TelemetryCommandKind;
    use super::TrackedReceiptHandle;
    use crate::context::ProxyContext;
    use crate::proto::v2;
    use crate::ResourceIdentity;

    fn telemetry_queue(capacity: usize) -> BudgetedQueue<v2::TelemetryCommand> {
        let budget = ResourceBudgetTree::new(
            "telemetry-test",
            BudgetLimit::new(capacity, 1024 * 1024, FullPolicy::CloseSlowConsumer)
                .with_rate(RateLimit::new(1024, 1024))
                .with_max_age(Duration::from_secs(30)),
        )
        .expect("telemetry test budget")
        .root();
        BudgetedQueue::new(budget)
    }

    fn context(client_id: &'static str) -> ProxyContext {
        let context = ProxyContext::for_internal_client("Test", client_id);
        ProxyContext::from_metadata(
            "Test",
            crate::context::ProxyRequestMetadata {
                request_id: context.request_id().to_owned(),
                remote_addr: None,
                local_addr: None,
                client_id: Some(client_id.to_owned()),
                language: None,
                client_version: None,
                namespace: None,
                connection_id: Some("channel-a".to_owned()),
                deadline_at: None,
                received_at: context.received_at(),
            },
        )
    }

    fn tracked_handle(client_id: &str, message_id: &str, receipt_handle: &str) -> ReceiptHandleRegistration {
        ReceiptHandleRegistration {
            client_id: client_id.to_owned(),
            group: ResourceIdentity::new("", "GroupA"),
            topic: ResourceIdentity::new("", "TopicA"),
            message_id: message_id.to_owned(),
            receipt_handle: receipt_handle.to_owned(),
            invisible_duration: Duration::from_secs(30),
            delivery_attempt: 1,
            retry_backoff: crate::SettingsBackoffPolicy::default(),
        }
    }

    fn prepared_transaction(
        client_id: &str,
        message_id: &str,
        transaction_id: &str,
    ) -> PreparedTransactionRegistration {
        PreparedTransactionRegistration {
            client_id: client_id.to_owned(),
            topic: ResourceIdentity::new("", "TopicA"),
            message_id: message_id.to_owned(),
            transaction_id: transaction_id.to_owned(),
            producer_group: format!("PROXY_SEND-{client_id}"),
            transaction_state_table_offset: 7,
            commit_log_message_id: format!("offset-{message_id}"),
            message: v2::Message {
                topic: Some(v2::Resource {
                    resource_namespace: String::new(),
                    name: "TopicA".to_owned(),
                }),
                user_properties: Default::default(),
                system_properties: Some(v2::SystemProperties {
                    message_id: message_id.to_owned(),
                    ..Default::default()
                }),
                body: bytes::Bytes::from_static(b"hello"),
            },
            orphaned_transaction_recovery_duration: None,
        }
    }

    fn lite_sync_request(action: v2::LiteSubscriptionAction, topics: &[&str]) -> LiteSubscriptionSyncRequest {
        LiteSubscriptionSyncRequest {
            action,
            topic: ResourceIdentity::new("", "TopicA"),
            group: ResourceIdentity::new("", "GroupA"),
            lite_topic_set: topics.iter().map(|topic| (*topic).to_owned()).collect(),
            version: Some(1),
            offset_option: None,
        }
    }

    #[test]
    fn process_counter_observers_follow_registered_sessions_receipts_and_transactions() {
        let registry = ClientSessionRegistry::default();
        let counts = registry.counter_reader();
        registry.upsert_from_context(&context("client-a"));
        registry.track_receipt_handle(tracked_handle("client-a", "message-a", "receipt-a"));
        registry.track_receipt_handle(tracked_handle("client-a", "message-b", "receipt-b"));
        registry.track_prepared_transaction(prepared_transaction("client-a", "message-a", "transaction-a"));
        let live = counts().unwrap();
        assert_eq!(
            (live.sessions, live.receipt_handles, live.prepared_transactions),
            (1, 2, 1)
        );
        registry
            .remove_prepared_transaction("client-a", "transaction-a", "message-a")
            .unwrap();
        assert_eq!(counts().unwrap().prepared_transactions, 0);
    }

    #[test]
    fn telemetry_settings_are_snapshotted() {
        let registry = ClientSessionRegistry::default();
        let context = context("client-a");
        let settings = v2::Settings {
            client_type: Some(v2::ClientType::PushConsumer as i32),
            request_timeout: Some(prost_types::Duration { seconds: 3, nanos: 0 }),
            pub_sub: Some(v2::settings::PubSub::Subscription(v2::Subscription {
                group: Some(v2::Resource {
                    resource_namespace: String::new(),
                    name: "GroupA".to_owned(),
                }),
                subscriptions: Vec::new(),
                fifo: Some(true),
                receive_batch_size: Some(32),
                long_polling_timeout: Some(prost_types::Duration { seconds: 15, nanos: 0 }),
                lite_subscription_quota: None,
                max_lite_topic_size: None,
            })),
            user_agent: None,
            access_point: None,
            backoff_policy: None,
            metric: None,
        };

        let snapshot = registry
            .update_settings_from_telemetry(&context, &settings)
            .expect("settings should be stored");

        assert_eq!(snapshot.client_type, Some(v2::ClientType::PushConsumer as i32));
        assert_eq!(snapshot.request_timeout, Some(Duration::from_secs(3)));
        assert_eq!(
            snapshot
                .subscription
                .as_ref()
                .and_then(|subscription| subscription.receive_batch_size),
            Some(32)
        );
        assert!(registry.get("client-a").and_then(|session| session.settings).is_some());
    }

    #[test]
    fn tracked_receipt_handle_can_be_updated_and_removed() {
        let registry = ClientSessionRegistry::default();
        registry.track_receipt_handle(tracked_handle("client-a", "msg-1", "handle-1"));

        let updated = registry
            .update_receipt_handle_matching(
                "client-a",
                &ResourceIdentity::new("", "GroupA"),
                &ResourceIdentity::new("", "TopicA"),
                "msg-1",
                "handle-1",
                "handle-2",
                Duration::from_secs(45),
            )
            .expect("receipt handle should be updated");
        assert_eq!(updated.receipt_handle, "handle-2");
        assert_eq!(updated.invisible_duration, Duration::from_secs(45));

        let removed = registry
            .remove_receipt_handle_matching(
                "client-a",
                &ResourceIdentity::new("", "GroupA"),
                &ResourceIdentity::new("", "TopicA"),
                "msg-1",
                "handle-2",
            )
            .expect("receipt handle should be removed");
        assert_eq!(removed.receipt_handle, "handle-2");
        assert_eq!(registry.tracked_handle_count(), 0);
    }

    #[test]
    fn stale_receipt_cannot_update_or_remove_a_replacement_with_the_same_message_id() {
        let registry = ClientSessionRegistry::default();
        let old = registry.track_receipt_handle(tracked_handle("client-a", "msg-1", "old-handle"));
        let replacement = registry.track_receipt_handle(tracked_handle("client-a", "msg-1", "new-handle"));
        let before = registry.receipt_renewal_metrics_snapshot();
        let group = ResourceIdentity::new("", "GroupA");
        let topic = ResourceIdentity::new("", "TopicA");

        assert!(registry
            .update_receipt_handle_matching(
                "client-a",
                &group,
                &topic,
                "msg-1",
                "old-handle",
                "stale-renewal",
                Duration::from_secs(45),
            )
            .is_none());
        assert!(registry
            .remove_receipt_handle_matching("client-a", &group, &topic, "msg-1", "old-handle")
            .is_none());
        assert!(old.cancellation.is_cancelled());
        assert!(!replacement.cancellation.is_cancelled());
        assert_eq!(registry.receipt_renewal_metrics_snapshot(), before);
        assert_eq!(
            registry
                .tracked_receipt_handle("client-a", &group, &topic, "msg-1")
                .unwrap()
                .receipt_handle,
            "new-handle"
        );
        let removed = registry
            .remove_receipt_handle_matching("client-a", &group, &topic, "msg-1", "new-handle")
            .expect("the current exact receipt remains removable");
        assert!(removed.cancellation.is_cancelled());
        assert_eq!(registry.receipt_renewal_metrics_snapshot().live, 0);
    }

    #[test]
    fn a_receipt_of_another_message_id_is_not_searched_by_its_handle() {
        let registry = ClientSessionRegistry::default();
        registry.track_receipt_handle(tracked_handle("client-a", "msg-1", "handle-1"));
        let group = ResourceIdentity::new("", "GroupA");
        let topic = ResourceIdentity::new("", "TopicA");
        let update = |message_id| {
            let duration = Duration::from_secs(45);
            registry.update_receipt_handle_matching(
                "client-a", &group, &topic, message_id, "handle-1", "handle-2", duration,
            )
        };
        let remove =
            |message_id| registry.remove_receipt_handle_matching("client-a", &group, &topic, message_id, "handle-1");

        assert!(remove("msg-2").is_none());
        assert!(update("msg-2").is_none());
        assert_eq!(registry.tracked_handle_count(), 1);

        // A request that names no message is matched by its handle.
        assert_eq!(update(" ").expect("the handle is tracked").message_id, "msg-1");
        assert_eq!(remove("").expect("the handle is tracked").message_id, "msg-1");
        assert_eq!(registry.tracked_handle_count(), 0);
    }

    #[test]
    fn receipt_handles_due_for_renewal_returns_only_due_entries() {
        let registry = ClientSessionRegistry::default();
        let tracked = registry.track_receipt_handle(tracked_handle("client-a", "msg-1", "handle-1"));
        let key = super::ReceiptHandleKey::from(&tracked);

        if let Some(mut entry) = registry.receipt_handles.get_mut(&key) {
            entry.next_renew_at = SystemTime::UNIX_EPOCH;
        }

        let due = registry.receipt_handles_due_for_renewal(SystemTime::now());
        assert_eq!(due.len(), 1);
        assert_eq!(due[0].message_id, "msg-1");
    }

    #[test]
    fn sync_lite_subscription_tracks_partial_and_complete_actions() {
        let registry = ClientSessionRegistry::default();

        let snapshot = registry
            .sync_lite_subscription(
                "client-a",
                lite_sync_request(v2::LiteSubscriptionAction::PartialAdd, &["lite-a", "lite-b"]),
                None,
            )
            .expect("partial add should succeed");
        assert_eq!(snapshot.lite_topic_set.len(), 2);

        let snapshot = registry
            .sync_lite_subscription(
                "client-a",
                lite_sync_request(v2::LiteSubscriptionAction::PartialRemove, &["lite-a"]),
                None,
            )
            .expect("partial remove should succeed");
        assert_eq!(snapshot.lite_topic_set.len(), 1);
        assert!(snapshot.lite_topic_set.contains("lite-b"));

        let snapshot = registry
            .sync_lite_subscription(
                "client-a",
                lite_sync_request(v2::LiteSubscriptionAction::CompleteAdd, &["lite-c"]),
                None,
            )
            .expect("complete add should replace existing set");
        assert_eq!(snapshot.lite_topic_set.len(), 1);
        assert!(snapshot.lite_topic_set.contains("lite-c"));

        let snapshot = registry
            .sync_lite_subscription(
                "client-a",
                lite_sync_request(v2::LiteSubscriptionAction::CompleteRemove, &[]),
                None,
            )
            .expect("complete remove should succeed");
        assert!(snapshot.lite_topic_set.is_empty());
        assert_eq!(registry.lite_subscription_count(), 0);
    }

    #[test]
    fn sync_lite_subscription_enforces_quota() {
        let registry = ClientSessionRegistry::default();
        let settings = ClientSettingsSnapshot {
            policy_generation: 1,
            client_type: Some(v2::ClientType::LitePushConsumer as i32),
            request_timeout: None,
            max_body_size: None,
            validate_message_type: None,
            retry_max_attempts: Some(17),
            retry_backoff: Some(crate::SettingsBackoffPolicy::default()),
            subscription: Some(SubscriptionSettingsSnapshot {
                group: Some(ResourceIdentity::new("", "GroupA")),
                fifo: false,
                receive_batch_size: None,
                long_polling_timeout: None,
                lite_subscription_quota: Some(1),
                max_lite_topic_size: Some(64),
            }),
        };

        let error = registry
            .sync_lite_subscription(
                "client-a",
                lite_sync_request(v2::LiteSubscriptionAction::CompleteAdd, &["lite-a", "lite-b"]),
                Some(&settings),
            )
            .expect_err("quota should be enforced");

        assert!(matches!(
            error,
            crate::error::ProxyError::LiteSubscriptionQuotaExceeded { .. }
        ));
    }

    #[test]
    fn prepared_transaction_can_be_looked_up_and_removed_by_message_id() {
        let registry = ClientSessionRegistry::default();
        registry.track_prepared_transaction(prepared_transaction("client-a", "msg-1", "tx-1"));

        let tracked = registry
            .prepared_transaction("client-a", "missing", "msg-1")
            .expect("prepared transaction should fall back to message id");
        assert_eq!(tracked.transaction_id, "tx-1");
        assert_eq!(tracked.commit_log_message_id, "offset-msg-1");

        let removed = registry
            .remove_prepared_transaction("client-a", "missing", "msg-1")
            .expect("prepared transaction should be removable by message id");
        assert_eq!(removed.producer_group, "PROXY_SEND-client-a");
        assert_eq!(registry.prepared_transaction_count(), 0);
    }

    #[tokio::test]
    async fn telemetry_link_can_send_and_unbind_commands() {
        let registry = ClientSessionRegistry::default();
        let receiver = telemetry_queue(4);
        registry.bind_telemetry_link("client-a", receiver.clone());

        assert!(registry.send_telemetry_command(
            "client-a",
            v2::TelemetryCommand {
                status: None,
                command: Some(v2::telemetry_command::Command::ReconnectEndpointsCommand(
                    v2::ReconnectEndpointsCommand {
                        nonce: "nonce-a".to_owned(),
                    },
                )),
            },
        ));
        assert!(registry.has_telemetry_link("client-a"));

        let command = receiver.recv().await.expect("telemetry command should be delivered");
        match command.command.expect("command should be present") {
            v2::telemetry_command::Command::ReconnectEndpointsCommand(command) => {
                assert_eq!(command.nonce, "nonce-a");
            }
            other => panic!("unexpected telemetry command: {other:?}"),
        }

        assert!(registry.unbind_telemetry_link("client-a"));
        assert!(!registry.has_telemetry_link("client-a"));
    }

    #[test]
    fn telemetry_overload_closes_the_slow_consumer_instead_of_growing_unbounded() {
        let registry = ClientSessionRegistry::default();
        let queue = telemetry_queue(1);
        registry.bind_telemetry_link("client-a", queue.clone());
        let command = || v2::TelemetryCommand {
            status: None,
            command: Some(v2::telemetry_command::Command::ReconnectEndpointsCommand(
                v2::ReconnectEndpointsCommand {
                    nonce: "nonce-a".to_owned(),
                },
            )),
        };

        assert!(registry.send_telemetry_command("client-a", command()));
        assert!(!registry.send_telemetry_command("client-a", command()));
        assert!(!registry.has_telemetry_link("client-a"));
        let snapshot = queue.snapshot();
        assert!(snapshot.closed);
        assert_eq!(snapshot.closed_slow_consumer_count, 1);
        assert_eq!(snapshot.depth, 0);
    }

    #[test]
    fn stale_telemetry_failure_never_unbinds_a_replacement_link() {
        let registry = ClientSessionRegistry::default();
        let stale = telemetry_queue(1);
        registry.bind_telemetry_link("client-a", stale.clone());
        let replacement = telemetry_queue(4);
        registry.bind_telemetry_link("client-a", replacement.clone());

        assert!(!registry.unbind_telemetry_link_if_same("client-a", &stale));
        assert!(registry.has_telemetry_link("client-a"));
        assert!(registry
            .telemetry_links
            .get("client-a")
            .is_some_and(|link| link.queue.is_same_queue(&replacement)));
    }

    #[test]
    fn pending_telemetry_command_can_be_completed_with_thread_stack_trace_report() {
        let registry = ClientSessionRegistry::default();

        assert!(registry.register_pending_telemetry_command(
            "client-a",
            TelemetryCommandKind::PrintThreadStackTrace,
            "nonce-a",
        ));
        assert!(registry.has_pending_telemetry_command(
            "client-a",
            TelemetryCommandKind::PrintThreadStackTrace,
            "nonce-a",
        ));
        assert!(registry.complete_print_thread_stack_trace("client-a", "nonce-a", Some("trace".to_owned()),));
        assert!(!registry.has_pending_telemetry_command(
            "client-a",
            TelemetryCommandKind::PrintThreadStackTrace,
            "nonce-a",
        ));
        let report = registry
            .thread_stack_trace_report("client-a", "nonce-a")
            .expect("thread stack trace report should be stored");
        assert_eq!(report.thread_stack_trace.as_deref(), Some("trace"));
    }

    #[test]
    fn pending_verify_message_command_requires_matching_nonce() {
        let registry = ClientSessionRegistry::default();

        assert!(registry.register_pending_telemetry_command(
            "client-a",
            TelemetryCommandKind::VerifyMessage,
            "nonce-a",
        ));
        assert!(!registry.complete_verify_message("client-a", "nonce-b"));
        assert!(registry.complete_verify_message("client-a", "nonce-a"));
        assert_eq!(registry.pending_telemetry_command_count(), 0);
        let report = registry
            .verify_message_report("client-a", "nonce-a")
            .expect("verify message report should be stored");
        assert_eq!(report.nonce, "nonce-a");
    }

    #[test]
    fn bind_telemetry_link_clears_pending_reconnect_command() {
        let registry = ClientSessionRegistry::default();

        assert!(registry.register_pending_telemetry_command(
            "client-a",
            TelemetryCommandKind::ReconnectEndpoints,
            "nonce-a",
        ));
        registry.bind_telemetry_link("client-a", telemetry_queue(4));

        assert!(!registry.has_pending_telemetry_command(
            "client-a",
            TelemetryCommandKind::ReconnectEndpoints,
            "nonce-a",
        ));
    }

    #[test]
    fn sync_lite_subscription_clears_pending_unsubscribe_notice_once_removed() {
        let registry = ClientSessionRegistry::default();

        let _ = registry.sync_lite_subscription(
            "client-a",
            lite_sync_request(v2::LiteSubscriptionAction::CompleteAdd, &["lite-a", "lite-b"]),
            None,
        );
        assert!(registry.register_pending_lite_unsubscribe_notice("client-a", "lite-a"));
        assert!(registry.has_pending_lite_unsubscribe_notice("client-a", "lite-a"));

        let _ = registry.sync_lite_subscription(
            "client-a",
            lite_sync_request(v2::LiteSubscriptionAction::PartialRemove, &["lite-a"]),
            None,
        );

        assert!(!registry.has_pending_lite_unsubscribe_notice("client-a", "lite-a"));
        assert_eq!(registry.pending_lite_unsubscribe_notice_count(), 0);
    }

    #[test]
    fn remove_client_clears_receipt_handles() {
        let registry = ClientSessionRegistry::default();
        let context = context("client-a");
        registry.upsert_from_context(&context);
        let tracked = registry.track_receipt_handle(tracked_handle("client-a", "msg-1", "handle-1"));
        registry.track_prepared_transaction(prepared_transaction("client-a", "msg-2", "tx-2"));
        registry.bind_telemetry_link("client-a", telemetry_queue(4));
        assert!(registry.register_pending_telemetry_command(
            "client-a",
            TelemetryCommandKind::VerifyMessage,
            "nonce-a",
        ));
        assert!(registry.register_pending_telemetry_command(
            "client-a",
            TelemetryCommandKind::PrintThreadStackTrace,
            "nonce-b",
        ));
        assert!(registry.complete_print_thread_stack_trace("client-a", "nonce-b", Some("trace".to_owned())));
        let _ = registry.sync_lite_subscription(
            "client-a",
            lite_sync_request(v2::LiteSubscriptionAction::CompleteAdd, &["lite-a"]),
            None,
        );

        registry.remove_client("client-a");

        assert!(tracked.cancellation.is_cancelled());
        assert!(registry.get("client-a").is_none());
        assert_eq!(registry.tracked_handle_count(), 0);
        assert_eq!(registry.lite_subscription_count(), 0);
        assert_eq!(registry.prepared_transaction_count(), 0);
        assert_eq!(registry.telemetry_link_count(), 0);
        assert_eq!(registry.pending_telemetry_command_count(), 0);
        assert!(registry.thread_stack_trace_report("client-a", "nonce-b").is_none());
        assert_eq!(registry.verify_message_report_count(), 0);
        assert_eq!(registry.pending_lite_unsubscribe_notice_count(), 0);
    }

    #[test]
    fn reap_expired_removes_stale_sessions_and_receipt_handles() {
        let registry = ClientSessionRegistry::default();
        registry.sessions.insert(
            "client-a".to_owned(),
            ClientSession {
                client_id: "client-a".to_owned(),
                remote_addr: None,
                namespace: None,
                language: None,
                client_version: None,
                connection_id: None,
                client_type: None,
                producer_groups: BTreeSet::new(),
                consumer_groups: BTreeSet::new(),
                settings: None,
                last_seen: SystemTime::UNIX_EPOCH,
            },
        );
        registry.receipt_handles.insert(
            super::ReceiptHandleKey::new(
                "client-b",
                ResourceIdentity::new("", "GroupA"),
                ResourceIdentity::new("", "TopicA"),
                "msg-1",
            ),
            TrackedReceiptHandle {
                client_id: "client-b".to_owned(),
                group: ResourceIdentity::new("", "GroupA"),
                topic: ResourceIdentity::new("", "TopicA"),
                message_id: "msg-1".to_owned(),
                receipt_handle: "handle-1".to_owned(),
                original_receipt_handle: "handle-1".to_owned(),
                invisible_duration: Duration::from_secs(30),
                delivery_attempt: 1,
                retry_backoff: crate::SettingsBackoffPolicy::default(),
                last_touched: SystemTime::UNIX_EPOCH,
                next_renew_at: SystemTime::UNIX_EPOCH,
                cancellation: CancellationToken::new(),
            },
        );
        registry.track_prepared_transaction(prepared_transaction("client-c", "msg-2", "tx-2"));
        if let Some(mut tracked) = registry
            .prepared_transactions
            .get_mut(&super::PreparedTransactionKey::new("client-c", "tx-2"))
        {
            tracked.last_touched = SystemTime::UNIX_EPOCH;
        }

        let summary = registry.reap_expired(Duration::from_secs(1), Duration::from_secs(1));

        assert_eq!(summary.removed_sessions, 1);
        assert_eq!(summary.removed_receipt_handles, 1);
        assert_eq!(summary.removed_lite_subscriptions, 0);
        assert_eq!(summary.removed_prepared_transactions, 1);
        assert!(registry.is_empty());
        assert_eq!(registry.tracked_handle_count(), 0);
        assert_eq!(registry.prepared_transaction_count(), 0);
    }
}

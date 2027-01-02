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

#![warn(rust_2018_idioms)]
#![warn(clippy::all)]

//! Shared service contracts, protocol bindings, and ingress/session state for RocketMQ Proxy.

pub mod config;
pub mod context;
pub mod contracts;
pub mod drain;
pub mod error;
pub mod identity;
pub mod ingress;
pub mod message;
pub mod processor;
pub mod proto;
pub mod receipt_renewal;
pub mod receipt_source;
pub mod retained_message;
pub mod session;
pub mod settings;
pub mod status;

pub use config::GrpcConfig;
pub use config::GrpcTlsClientAuth;
pub use config::GrpcTlsConfig;
pub use config::ProxyMode;
pub use config::RuntimeConfig;
pub use config::SessionConfig;
pub use context::ProxyContext;
pub use context::ProxyContextWithPrincipal;
pub use context::ResolvedAddressScheme;
pub use context::ResolvedEndpoint;
pub use context::VerifiedTlsIdentity;
pub use contracts::*;
pub use drain::ProxyDrainAdmission;
pub use drain::ProxyDrainController;
pub use drain::ProxyDrainError;
pub use drain::ProxyDrainPending;
pub use drain::ProxyDrainPhase;
pub use drain::ProxyDrainSnapshot;
pub use error::recognize_error;
pub use error::ProxyError;
pub use error::ProxyResult;
pub use identity::ResourceIdentity;
pub use ingress::remoting::classify_remoting_request;
pub use ingress::remoting::ProxyRemotingRequestHandler;
pub use ingress::remoting::RemotingIngressDispatcher;
pub use ingress::remoting::RemotingIngressRoute;
pub use ingress::remoting::RemotingStatusMapper;
pub use message::ProxyMessage;
pub use message::ProxyMessageExt;
pub use processor::*;
pub use receipt_renewal::ReceiptRenewalMetricsSnapshot;
pub use session::build_lite_subscription_sync_request;
pub use session::ClaimedReceiptHandle;
pub use session::ClientSession;
pub use session::ClientSessionRegistry;
pub use session::ClientSettingsSnapshot;
pub use session::LiteSubscriptionSnapshot;
pub use session::LiteSubscriptionSyncRequest;
pub use session::PreparedTransactionHandle;
pub use session::PreparedTransactionRegistration;
pub use session::ReapSummary;
pub use session::ReceiptHandleRegistration;
pub use session::SubscriptionSettingsSnapshot;
pub use session::TrackedReceiptHandle;
pub use settings::default_consumer_backoff;
pub use settings::effective_settings;
pub use settings::ServerSettingsPolicy;
pub use settings::SettingsBackoffPolicy;
pub use settings::SettingsConfig;
pub use settings::SettingsPolicyProvider;
pub use settings::SettingsPolicyValues;
pub use status::ProxyPayloadStatus;

/// Default gRPC port used by the proxy runtime.
pub const DEFAULT_PROXY_GRPC_PORT: u16 = 8081;

/// Default remoting port used by the proxy runtime.
pub const DEFAULT_PROXY_REMOTING_PORT: u16 = 8080;

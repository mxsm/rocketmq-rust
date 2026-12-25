// Copyright 2025 The RocketMQ Rust Authors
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

//! Feature-local state for the first dashboard delivery.

#[path = "features/acl.rs"]
pub mod acl;
#[path = "features/acl_form.rs"]
pub mod acl_form;
#[path = "features/acl_policy_dialog.rs"]
pub mod acl_policy_dialog;
#[path = "features/acl_store.rs"]
pub mod acl_store;
#[path = "features/acl_user_dialog.rs"]
pub mod acl_user_dialog;
#[path = "features/audit.rs"]
pub(crate) mod audit;
#[path = "features/audit_detail.rs"]
mod audit_detail;
#[path = "features/audit_presentation.rs"]
mod audit_presentation;
#[path = "features/audit_query_store.rs"]
mod audit_query_store;
pub(crate) mod sessions;
mod sessions_store;

#[path = "features/login.rs"]
pub mod login;

#[path = "features/ops.rs"]
pub mod ops;
#[path = "features/storage_setup.rs"]
pub(crate) mod storage_setup;

#[path = "features/monitor_dialog.rs"]
pub mod monitor_dialog;
#[path = "features/monitors.rs"]
pub mod monitors;
#[path = "features/monitors_store.rs"]
pub mod monitors_store;
#[path = "features/proxy.rs"]
pub mod proxy;

#[path = "features/dashboard_store.rs"]
pub mod dashboard_store;

#[path = "features/dashboard.rs"]
pub mod dashboard;

#[path = "features/brokers_store.rs"]
pub mod brokers_store;

#[path = "features/brokers.rs"]
pub mod brokers;

#[path = "features/inspector_store.rs"]
pub mod inspector_store;

#[path = "features/broker_inspector.rs"]
pub mod broker_inspector;

#[path = "features/topics_store.rs"]
pub mod topics_store;

#[path = "features/topic_dialogs.rs"]
pub mod topic_dialogs;

#[path = "features/topic_mutations.rs"]
mod topic_mutations;

#[path = "features/topic_detail.rs"]
pub mod topic_detail;

#[path = "features/topics.rs"]
pub mod topics;
#[path = "features/topology.rs"]
pub(crate) mod topology;
#[path = "features/topology_store.rs"]
pub(crate) mod topology_store;

#[path = "features/consumer_dialogs.rs"]
pub mod consumer_dialogs;

#[path = "features/consumers_store.rs"]
pub mod consumers_store;

#[path = "features/consumer_detail.rs"]
pub mod consumer_detail;

#[path = "features/consumers.rs"]
pub mod consumers;

#[path = "features/producers_store.rs"]
pub mod producers_store;

#[path = "features/producers.rs"]
pub mod producers;

#[cfg(test)]
#[path = "features/topics_product_tests.rs"]
mod topics_product_tests;

#[cfg(test)]
#[path = "features/consumers_product_tests.rs"]
mod consumers_product_tests;

#[path = "features/dlq.rs"]
pub(crate) mod dlq;
#[path = "features/dlq_dialogs.rs"]
pub(crate) mod dlq_dialogs;
#[path = "features/dlq_store.rs"]
pub(crate) mod dlq_store;
#[path = "features/message_body.rs"]
mod message_body;
#[path = "features/message_detail.rs"]
pub(crate) mod message_detail;
#[path = "features/message_dialogs.rs"]
pub(crate) mod message_dialogs;
#[path = "features/message_trace.rs"]
pub(crate) mod message_trace;
#[path = "features/message_trace_store.rs"]
pub(crate) mod message_trace_store;
#[path = "features/messages.rs"]
pub(crate) mod messages;
#[path = "features/messages_store.rs"]
pub(crate) mod messages_store;

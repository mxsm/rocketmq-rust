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

//! Mutation sessions are created after capture and restricted to an
//! anonymous worker with a single loopback pin. They have no source handle.

use std::future::pending;
use std::net::{Ipv4Addr, SocketAddrV4};
use std::sync::Arc;

use rocketmq_admin_core::client_adapter::services::topic::{OrderConfRequest, TopicService};
use rocketmq_admin_core::core::config_state::ConfigStateQueryAdmin;
use rocketmq_admin_core::core::supervised_mutation::RequestModeValue;
use rocketmq_admin_core::core::topic::TopicUpdateOutcome;
use rocketmq_admin_core::mutation_client_adapter::{ChangeDiff, MutationAdminBuilder, ReviewChange, ReviewTarget};
use rocketmq_admin_core::read_client_adapter::{ClientRuntime, DoctorStatus, ReadAdminSession};
use uuid::Uuid;

use super::{Error, Metadata, NamedContext, Object, RuntimeConfig, State, context_error};
use crate::next::verbs::lab::BROKER;
use crate::next::verbs::{change, new::create};
use crate::rocketmq_cli::with_change_client;

const INVALID: &str = "Expected the anonymous loopback lab.";
const FAILED: &str = "Could not verify the copied configuration in the lab.";
const ORDER: &str = "Could not verify the lab NameServer order configuration.";

fn local_endpoint(address: &str) -> bool {
    address
        .parse::<SocketAddrV4>()
        .is_ok_and(|addr| addr.ip() == &Ipv4Addr::LOCALHOST && addr.port() != 0)
}

#[test]
fn only_the_private_worker_address_is_eligible() {
    assert!(local_endpoint("127.0.0.1:32100"));
    for endpoint in [
        "127.0.0.1:0",
        "localhost:32100",
        "127.0.0.2:32100",
        "0.0.0.0:32100",
        "127.0.0.1:32100;other:32101",
    ] {
        assert!(!local_endpoint(endpoint));
    }
}

fn with_lab(
    runtime: RuntimeConfig,
    lab: &NamedContext,
    run: impl AsyncFnOnce(Arc<ClientRuntime>, &mut ReadAdminSession, &str) -> Result<(), Error>,
) -> Result<(), Error> {
    let request = lab.request();
    let endpoint = request.master_address(BROKER).ok_or(Error::Usage(INVALID))?;
    if lab.name() != "lab"
        || lab.has_references()
        || lab.requires_tls()
        || request.cluster() != "LabCluster"
        || request.masters().len() != 1
        || !local_endpoint(request.nameserver())
        || !local_endpoint(endpoint)
    {
        return Err(Error::Usage(INVALID));
    }

    let (result, clean) = with_change_client(runtime, |client| async move {
        let (mut reader, _) = Box::pin(lab.open(client.clone())).await.map_err(context_error)?;
        let result = if matches!(reader.check_context_identity(request).await, Ok(DoctorStatus::Passed)) {
            run(client, &mut reader, endpoint).await
        } else {
            Err(Error::InventoryChanged)
        };
        Box::pin(reader.shutdown()).await;
        result
    })
    .map_err(|_| Error::Unavailable("Could not start the lab client."))?;
    result?;
    if !clean {
        return Err(Error::Unavailable("The lab client did not shut down cleanly."));
    }
    Ok(())
}

impl Metadata {
    pub(in crate::next::verbs::lab) fn seed(&self, runtime: RuntimeConfig, lab: &NamedContext) -> Result<(), Error> {
        with_lab(runtime, lab, async |client, reader, endpoint| {
            // A request-mode override depends on both objects, independently
            // of the order in which the caller listed them.
            for (object, desired) in self
                .rows
                .iter()
                .filter(|(o, _)| !matches!(o, Object::RequestMode { .. }))
            {
                if let (Object::Topic(topic), State::Topic { config, .. }) = (object, desired)
                    && config.order
                {
                    order_map(client.clone(), lab, topic, true, config.write_queue_nums).await?;
                }
                if !matches!(object, Object::Broker) {
                    let builder = change::builder(client.clone(), lab, None);
                    let seal = Box::pin(create::preflight(builder, lab, BROKER, object, desired))
                        .await
                        .map_err(Error::Unavailable)?;
                    if Box::pin(seal.commit()).await != TopicUpdateOutcome::Applied {
                        return Err(Error::Unavailable(FAILED));
                    }
                }
                verify(reader, endpoint, object, desired).await?;
            }
            for (object, desired) in &self.rows {
                if let (Object::RequestMode { topic, group }, State::RequestMode(value)) = (object, desired) {
                    if self.find(&Object::Topic(topic.clone())).is_none()
                        || self.find(&Object::Group(group.clone())).is_none()
                    {
                        return Err(Error::Missing("Request mode requires a copied Topic and group."));
                    }
                    if let Some(mode) = value {
                        let builder = change::builder(client.clone(), lab, None);
                        Box::pin(create_mode(builder, lab, topic, group, *mode)).await?;
                    }
                    verify(reader, endpoint, object, desired).await?;
                }
            }
            Ok(())
        })
    }
}

async fn verify(reader: &mut ReadAdminSession, endpoint: &str, object: &Object, desired: &State) -> Result<(), Error> {
    let observed = reader
        .query_conditional_state_at(endpoint, object)
        .await
        .map_err(|_| Error::Unavailable(FAILED))?;
    let matches = match (desired, observed) {
        // The worker starts with the six requested runtime settings.
        // Compare those settings independently of its own policy generation.
        (State::Broker(base), State::Broker(mut current)) => {
            current.generation = 0;
            *base == current
        }
        (State::RequestMode(expected), State::RequestMode(current)) => *expected == current,
        (_, state) => create::matches(desired, &state),
    };
    if !matches {
        return Err(Error::Unavailable(FAILED));
    }
    Ok(())
}

async fn create_mode(
    builder: MutationAdminBuilder,
    lab: &NamedContext,
    topic: &str,
    group: &str,
    mode: RequestModeValue,
) -> Result<(), Error> {
    let id = format!("admin-lab-{}", Uuid::new_v4().simple());
    let change = ReviewChange::Mode {
        topic: topic.to_owned(),
        group: group.to_owned(),
        replacement: mode,
    };
    let target = ReviewTarget::Broker(BROKER.to_owned());
    let builder = builder.admin_group(id.clone()).instance_name(id);
    let review = Box::pin(builder.review_change(Some(lab.request()), target, change, pending()))
        .await
        .map_err(|_| Error::Unavailable(FAILED))?;
    if !matches!(review.targets(), [ChangeDiff::Mode { broker, current: None, desired }] if broker == BROKER && *desired == mode)
    {
        Box::pin(review.close()).await;
        return Err(Error::Unavailable(FAILED));
    }
    let (report, _) = Box::pin(review.commit()).await;
    match report.brokers.as_slice() {
        [row] if row.broker == BROKER && row.result.outcome == TopicUpdateOutcome::Applied => Ok(()),
        _ => Err(Error::Unavailable(FAILED)),
    }
}

/// Prepare the *local* order-map prerequisite. The ordinary set path must
/// still observe an already matching entry and performs no NameServer write.
pub(in crate::next::verbs::lab) fn prepare_order(
    runtime: RuntimeConfig,
    lab: &NamedContext,
    topic: &str,
    order: bool,
    queues: u32,
) -> Result<(), Error> {
    let object = Object::Topic(topic.to_owned());
    object
        .validate()
        .map_err(|_| Error::Usage("Invalid or protected lab Topic."))?;
    if !(1..=128).contains(&queues) {
        return Err(Error::Usage("Expected a queue count between 1 and 128."));
    }
    with_lab(runtime, lab, async |client, reader, endpoint| {
        if !matches!(
            reader.query_conditional_state_at(endpoint, &object).await,
            Ok(State::Topic { .. })
        ) {
            return Err(Error::Unavailable(FAILED));
        }
        order_map(client, lab, topic, order, queues).await
    })
}

async fn order_map(
    client: Arc<ClientRuntime>,
    lab: &NamedContext,
    topic: &str,
    order: bool,
    queues: u32,
) -> Result<(), Error> {
    let request = |method: &str, value: Option<String>| {
        OrderConfRequest::try_new(topic, method, value)
            .map(|request| request.with_optional_namesrv_addr(Some(lab.request().nameserver().to_owned())))
            .map_err(|_| Error::Unavailable(ORDER))
    };
    let expected = order.then(|| format!("{BROKER}:{queues}"));
    let write = request(if order { "put" } else { "delete" }, expected.clone())?;
    Box::pin(TopicService::apply_order_conf_by_request_with_credentials(
        write,
        None,
        client.clone(),
    ))
    .await
    .map_err(|_| Error::Unavailable(ORDER))?;
    let check = request("get", None)?;
    let result = Box::pin(TopicService::apply_order_conf_by_request_with_credentials(
        check, None, client,
    ))
    .await
    .map_err(|_| Error::Unavailable(ORDER))?;
    // The existing GET service represents an absent order key as empty text.
    if result.order_conf.as_deref() != Some(expected.as_deref().unwrap_or_default()) {
        return Err(Error::Unavailable(ORDER));
    }
    Ok(())
}

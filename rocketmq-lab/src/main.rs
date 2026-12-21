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

//! One disposable Broker and NameServer per parent-owned process.
//! The CLI owns the pipe and removes this session only after reaping us.

mod config;
mod session;

use std::env;
use std::ffi::OsString;
use std::future::pending;
use std::io;
use std::process::ExitCode;
use std::time::Duration;

use rocketmq_broker::build_broker_telemetry_bootstrap_config;
use rocketmq_broker::config::validated::ValidatedBrokerConfig;
use rocketmq_model::common::mq_version::CURRENT_VERSION;
use rocketmq_namesrv::bootstrap::Builder as NameServerBuilder;
use rocketmq_observability::{LogFilterInputs, LogFilterResolver, TelemetryHandle};
use rocketmq_protocol::protocol::remoting_command_facade::initialize_remoting_defaults;
use rocketmq_runtime::{ChildServiceContext, RuntimeConfig, RuntimeOwner, ServiceLifecycle, ServiceLifecycleConfig};
use thiserror::Error;
use tokio::io::AsyncReadExt;
use tokio::time::{sleep, timeout};

use crate::config::{LOCAL, Ports, Request};
use crate::session::Session;

// Closed diagnostics keep request values, paths and local credentials private.
#[derive(Debug, Error)]
enum Error {
    #[error("expected a rocketmq-rs lab worker request")]
    Protocol,
    #[error("invalid or reused lab session")]
    Session,
    #[error("lab session I/O failed")]
    Io(#[from] io::Error),
    #[error("invalid local lab credentials")]
    Credentials,
    #[error("could not reserve loopback ports")]
    Ports,
    #[error("invalid lab configuration")]
    Configuration,
    #[error("lab runtime failed")]
    Runtime,
    #[error("lab NameServer failed")]
    NameServer,
    #[error("lab Broker failed")]
    Broker,
}

fn main() -> ExitCode {
    match run() {
        Ok(()) => ExitCode::SUCCESS,
        Err(error) => {
            eprintln!("rocketmq-lab: {error}");
            ExitCode::FAILURE
        }
    }
}

fn run() -> Result<(), Error> {
    if !env::args_os().skip(1).eq([OsString::from("--worker")]) {
        return Err(Error::Protocol);
    }
    let session = Session::open()?;
    let request = Request::read(io::stdin().lock())?;
    if request.signed {
        session.install_acl()?;
    }
    initialize_remoting_defaults(CURRENT_VERSION as i32).map_err(|_| Error::Configuration)?;
    let (ports, [ns_socket, main, fast, ha]) = Ports::reserve()?;
    let config = request.broker(&session.root, ports)?;
    let names = config::nameserver(&session.root)?;
    let owner = RuntimeOwner::plan(RuntimeConfig::broker_default())
        .map_err(|_| Error::Runtime)?
        .build()
        .map_err(|_| Error::Runtime)?;
    let ns_context = owner.root_context().component("namesrv");
    let service = owner.root_context().component("broker");
    let lifecycle = ServiceLifecycle::new(ServiceLifecycleConfig {
        service_name: "lab-namesrv".into(),
        probe_bind_addr: None,
        shutdown_timeout: Duration::from_secs(1),
        liveness_stale_after: Duration::from_secs(30),
        drain_request_methods: Default::default(),
    });
    let ns = NameServerBuilder::new(ns_context.clone(), TelemetryHandle::noop())
        .set_name_server_config(names)
        .set_server_config(config::server(ports.nameserver))
        .build();
    let result = owner.block_on(async move {
        lifecycle.start(&ns_context).await.map_err(|_| Error::Runtime)?;
        drop(ns_socket);
        let mut parent = tokio::io::stdin();
        let mut end = [0; 1];
        tokio::select! {
            biased;
            // There is only one request. EOF (including parent death) or
            // any further input revokes the lease, even during startup.
            _ = parent.read(&mut end) => Ok(()),
            _ = tokio::signal::ctrl_c() => Ok(()),
            _ = Box::pin(ns.boot_with_lifecycle(lifecycle.clone())) => Err(Error::NameServer),
            result = Box::pin(async move {
                // Use the actual bind acknowledgement. A TCP connect could
                // mistake an unrelated listener for this process's service.
                timeout(Duration::from_secs(5), async {
                    while !lifecycle.is_ready() {
                        sleep(Duration::from_millis(5)).await;
                    }
                }).await.map_err(|_| Error::NameServer)?;
                drop((main, fast, ha));
                serve(config, service, ports).await
            }) => result,
        }
    });
    // Only the disposable process may make this bounded shutdown tradeoff.
    // The store is never reopened. The parent reaps us before removing it.
    owner
        .shutdown_runtime_blocking_with_timeout(Duration::from_millis(500))
        .map_err(|_| Error::Runtime)?;
    result
}

async fn serve(config: ValidatedBrokerConfig, service: ChildServiceContext, ports: Ports) -> Result<(), Error> {
    let mut settings = build_broker_telemetry_bootstrap_config(config.broker());
    settings.logging.reload.enabled = config.broker().authentication_enabled;
    let filter = LogFilterResolver::resolve(LogFilterInputs {
        config: Some("info"),
        ..LogFilterInputs::default()
    })
    .map_err(|_| Error::Configuration)?;
    let guard = rocketmq_observability::install_global_with_filter_and_service_context(&settings, filter, &service)
        .await
        .map_err(|_| Error::Runtime)?;
    if settings.logging.reload.enabled && guard.log_filter_handle().is_none() {
        return Err(Error::Configuration);
    }
    // Builder retains the guard's reload control for authenticated log-level changes.
    let broker = rocketmq_broker::Builder::new(service.clone(), guard)
        .with_validated_config(config)
        .build();
    let initialized = Box::pin(broker.initialize()).await.map_err(|_| Error::Broker)?;
    let running = Box::pin(initialized.start()).await.map_err(|_| Error::Broker)?;
    let ready = running.readiness();
    if !ready.store_writable()
        || !ready.registration_ready()
        || !ready.security_ready()
        || ready.normal_listener() != Some((LOCAL, ports.broker).into())
        || ready.fast_listener() != Some((LOCAL, ports.broker - 2).into())
    {
        return Err(Error::Broker);
    }
    service
        .storage_io()
        .spawn_io("lab-ready", move || session::publish(ports))
        .await
        .map_err(|_| Error::Runtime)??;
    pending().await
}

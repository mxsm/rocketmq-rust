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

//! Single-use S5-1 worker. Only the measurement harness launches it.
//! It owns both services. Discard the entire process after the result,
//! including its in-memory state. Never open a persistent Broker directory.

use std::future::pending;
use std::net::{IpAddr, Ipv4Addr};
use std::path::Path;
use std::time::Duration;

use anyhow::{Context, Result, bail, ensure};
use rocketmq_broker::config::raw::RawBrokerConfig;
use rocketmq_broker::config::validated::ValidatedBrokerConfig;
use rocketmq_broker::{EmbeddedBroker, build_broker_telemetry_bootstrap_config};
use rocketmq_model::common::mq_version::CURRENT_VERSION;
use rocketmq_namesrv::bootstrap::Builder as NameServerBuilder;
use rocketmq_observability::{LogFilterInputs, LogFilterResolver, TelemetryHandle};
use rocketmq_protocol::protocol::remoting_command_facade::initialize_remoting_defaults;
use rocketmq_runtime::{ChildServiceContext, RuntimeConfig, RuntimeOwner};
use rocketmq_transport::api::ServerConfig;
use tokio::net::TcpStream;
use tokio::time::{sleep, timeout};

const LOCAL: Ipv4Addr = Ipv4Addr::LOCALHOST;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Layout {
    Builder,
    Embedded,
}

impl Layout {
    fn parse(name: &str) -> Result<Self> {
        match name {
            "builder" => Ok(Self::Builder),
            "embedded" => Ok(Self::Embedded),
            _ => bail!("expected builder or embedded"),
        }
    }
}

fn check_ports(ns: u16, main: u32, ha: usize) -> Result<()> {
    let main = u16::try_from(main)?;
    let ha = u16::try_from(ha)?;
    ensure!(
        main > 1026 && ns > 1024 && ha > 1024 && ha != 10912,
        "invalid lab ports"
    );
    ensure!(
        ns != ha && ![main, main - 2].iter().any(|p| [ns, ha].contains(p)),
        "overlapping ports"
    );
    Ok(())
}

fn main() -> Result<()> {
    ensure!(
        std::fs::read(".s51-lease")? == b"rocketmq-lab-prototype-v1",
        "missing lab lease"
    );
    initialize_remoting_defaults(CURRENT_VERSION as i32)?;
    let mut args = std::env::args_os().skip(1);
    let port = args
        .next()
        .and_then(|s| s.into_string().ok())
        .context("missing NameServer port")?
        .parse::<u16>()?;
    let layout = Layout::parse(
        args.next()
            .and_then(|s| s.into_string().ok())
            .context("missing lab layout")?
            .as_str(),
    )?;
    ensure!(args.next().is_none(), "unexpected lab arguments");
    let config = ValidatedBrokerConfig::try_from(RawBrokerConfig::load("broker.toml")?)?;
    let broker = config.broker();
    let store = config.store();
    let root = std::env::current_dir()?;
    check_ports(port, broker.listen_port, store.ha_listen_port)?;
    ensure!(
        !root.to_string_lossy().contains(',')
            && Path::new(&store.get_store_path_commit_log()) == root.join("store/commitlog")
            && store
                .read_only_commit_log_store_paths
                .as_ref()
                .is_none_or(|s| s.is_empty()),
        "expected a single private CommitLog directory"
    );
    ensure!(
        broker.broker_server_config.bind_address == "127.0.0.1"
            && broker.broker_server_config.listen_port == broker.listen_port
            && broker
                .namesrv_addr
                .as_ref()
                .is_some_and(|s| s.as_str() == format!("{LOCAL}:{port}"))
            && store.ha_listen_address == IpAddr::V4(LOCAL)
            && broker.broker_ip1.as_str() == "127.0.0.1"
            && broker.broker_ip2.as_ref().is_some_and(|ip| ip.as_str() == "127.0.0.1")
            && Path::new(store.store_path_root_dir.as_str()) == root.join("store")
            && broker.store_path_root_dir == store.store_path_root_dir
            && !root.join("store").try_exists()?,
        "expected the private loopback lab configuration"
    );
    let names = rocketmq_namesrv::parse_command_and_config_file("namesrv.toml".into())?;
    ensure!(
        !names.enable_controller_in_namesrv
            && Path::new(&names.kv_config_path) == root.join("kv.json")
            && Path::new(&names.config_store_path) == root.join("namesrv.properties"),
        "unexpected NameServer configuration"
    );
    let server = ServerConfig {
        listen_port: u32::from(port),
        bind_address: LOCAL.to_string(),
        ..ServerConfig::default()
    };
    let owner = RuntimeOwner::plan(RuntimeConfig::broker_default())?.build()?;
    let ns = NameServerBuilder::new(owner.root_context().component("namesrv"), TelemetryHandle::noop())
        .set_name_server_config(names)
        .set_server_config(server)
        .build();
    let service = owner.root_context().component("broker");
    let result = owner.block_on(async move {
        tokio::select! {
            result = Box::pin(ns.boot_with_shutdown(pending())) => result.context("NameServer stopped"),
            result = Box::pin(serve(config, service, port, layout)) => result,
        }
    });
    // Only initialization failures return. The harness will also reap the
    // worker on timeout or if any of the external client checks fail.
    owner.shutdown_runtime_blocking_with_timeout(Duration::from_secs(3))?;
    result
}

async fn serve(
    config: ValidatedBrokerConfig,
    context: ChildServiceContext,
    ns_port: u16,
    layout: Layout,
) -> Result<()> {
    let mut settings = build_broker_telemetry_bootstrap_config(config.broker());
    settings.logging.reload = config.logging().logging.reload;
    let filter = LogFilterResolver::resolve(LogFilterInputs {
        config: config.logging().logging.filter.as_deref(),
        ..LogFilterInputs::default()
    })?;
    let guard =
        rocketmq_observability::install_global_with_filter_and_service_context(&settings, filter, &context).await?;
    if settings.logging.reload.enabled {
        ensure!(guard.log_filter_handle().is_some(), "log reload was not installed");
    }
    timeout(Duration::from_secs(5), async {
        while TcpStream::connect((LOCAL, ns_port)).await.is_err() {
            sleep(Duration::from_millis(5)).await;
        }
    })
    .await
    .context("NameServer did not listen")?;
    match layout {
        Layout::Builder => {
            // The public bootstrap installs the guard's filter control in the Broker.
            let broker = rocketmq_broker::Builder::new(context, guard)
                .with_validated_config(config)
                .build();
            let initialized = Box::pin(broker.initialize()).await?;
            let running = Box::pin(initialized.start()).await?;
            ensure!(running.readiness().store_writable(), "Broker store is not writable");
            wait_for_parent("builder").await
        }
        Layout::Embedded => {
            // Keep the original handle-only path as a control in the same binary.
            let mut broker = EmbeddedBroker::from_validated_config(config, context, guard.handle());
            Box::pin(broker.initialize()).await?;
            Box::pin(broker.start()).await?;
            ensure!(broker.is_ready(), "Broker did not become ready");
            wait_for_parent("embedded").await
        }
    }
}

async fn wait_for_parent(layout: &str) -> Result<()> {
    // The parent uses real admin RPCs for readiness and prints its measurements
    // before sending this signal. This tests process exit, not orderly shutdown.
    println!("LAB_READY {layout}");
    tokio::signal::ctrl_c().await?;
    std::process::exit(0)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn distinguish_the_two_in_process_paths() {
        assert_eq!(Layout::parse("builder").unwrap(), Layout::Builder);
        assert_eq!(Layout::parse("embedded").unwrap(), Layout::Embedded);
        assert!(Layout::parse("separate").is_err());
        assert!(Layout::parse("").is_err());
    }

    #[test]
    fn reject_collisions_including_the_implicit_fast_listener() {
        check_ports(21001, 21000, 21002).unwrap();
        for ns in [21000, 20998, 21002] {
            assert!(check_ports(ns, 21000, 21002).is_err());
        }
        for ha in [21000, 20998, 10912, 65536] {
            assert!(check_ports(21001, 21000, ha).is_err());
        }
        assert!(check_ports(21001, 1, 21002).is_err());
    }
}

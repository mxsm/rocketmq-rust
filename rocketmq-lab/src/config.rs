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

//! The parent can supply only the six mutable Broker fields. All paths,
//! identities and addresses are constructed here, including the HA listener.
use std::io::BufRead;
use std::net::{IpAddr, Ipv4Addr, TcpListener};
use std::path::Path;

use rocketmq_broker::config::broker_config::{BrokerConfig, TopicQueueConfig};
use rocketmq_broker::config::validated::ValidatedBrokerConfig;
use rocketmq_model::common::broker::broker_identity::BrokerIdentity;
use rocketmq_model::common::broker::broker_role::BrokerRole;
use rocketmq_namesrv::NamesrvConfig;
use rocketmq_store::{FlushDiskType, MessageStoreConfig};
use rocketmq_transport::api::ServerConfig;
use serde::{Deserialize, Serialize};

use crate::Error;

pub(crate) const LOCAL: Ipv4Addr = Ipv4Addr::LOCALHOST;
const MAX_LINE: u64 = 4096;
const VERSION: u8 = 1;

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct Request {
    version: u8,
    pub(crate) signed: bool,
    #[serde(deserialize_with = "Option::deserialize")]
    broker: Option<Settings>,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Settings {
    auto_create_topic_enable: bool,
    auto_create_subscription_group: bool,
    broker_permission: u32,
    default_topic_queue_nums: u32,
    message_index_enable: bool,
    trace_topic_enable: bool,
}

impl Default for Settings {
    fn default() -> Self {
        Self {
            auto_create_topic_enable: true,
            auto_create_subscription_group: true,
            broker_permission: 6,
            default_topic_queue_nums: 4,
            message_index_enable: true,
            trace_topic_enable: false,
        }
    }
}

impl Request {
    pub(crate) fn read(input: impl BufRead) -> Result<Self, Error> {
        let mut line = Vec::new();
        input.take(MAX_LINE + 1).read_until(b'\n', &mut line)?;
        if line.last() != Some(&b'\n') || line.len() as u64 > MAX_LINE {
            return Err(Error::Protocol);
        }
        let request: Self = serde_json::from_slice(&line).map_err(|_| Error::Protocol)?;
        if request.version != VERSION
            || request.broker.as_ref().is_some_and(|b| {
                !(2..=7).contains(&b.broker_permission) || !(1..=128).contains(&b.default_topic_queue_nums)
            })
        {
            return Err(Error::Protocol);
        }
        Ok(request)
    }

    pub(crate) fn broker(self, root: &Path, ports: Ports) -> Result<ValidatedBrokerConfig, Error> {
        let fields = self.broker.unwrap_or_default();
        let store_root = root.join("store");
        let broker = BrokerConfig {
            broker_identity: BrokerIdentity {
                broker_name: "lab-broker".into(),
                broker_cluster_name: "LabCluster".into(),
                broker_id: 0,
                ..BrokerIdentity::default()
            },
            broker_ip1: LOCAL.to_string().into(),
            broker_ip2: Some(LOCAL.to_string().into()),
            listen_port: u32::from(ports.broker),
            broker_server_config: server(ports.broker),
            namesrv_addr: Some(format!("{LOCAL}:{}", ports.nameserver).into()),
            store_path_root_dir: path(&store_root)?.into(),
            topic_queue_config: TopicQueueConfig {
                default_topic_queue_nums: fields.default_topic_queue_nums,
            },
            auto_create_topic_enable: fields.auto_create_topic_enable,
            auto_create_subscription_group: fields.auto_create_subscription_group,
            broker_permission: fields.broker_permission,
            trace_topic_enable: fields.trace_topic_enable,
            authentication_enabled: self.signed,
            authorization_enabled: self.signed,
            signature_algorithm: "HmacSHA256".into(),
            auth_config_path: path(&root.join("auth"))?.into(),
            acl_file: path(&root.join("plain_acl.yml"))?.into(),
            enable_controller_mode: false,
            ..BrokerConfig::default()
        };
        let store = MessageStoreConfig {
            store_path_root_dir: broker.store_path_root_dir.clone(),
            store_path_broker_identity: Some(path(&store_root.join("brokerIdentity"))?.into()),
            ha_listen_address: IpAddr::V4(LOCAL),
            ha_listen_port: usize::from(ports.ha),
            broker_role: BrokerRole::AsyncMaster,
            flush_disk_type: FlushDiskType::AsyncFlush,
            mapped_file_size_commit_log: 64 * 1024 * 1024,
            message_index_enable: fields.message_index_enable,
            ..MessageStoreConfig::default()
        };
        let config = ValidatedBrokerConfig::try_from_parts(broker, store).map_err(|_| Error::Configuration)?;
        if config.sections().storage().commit_log_paths() != [store_root.join("commitlog")] {
            return Err(Error::Session);
        }
        Ok(config)
    }
}

fn path(value: &Path) -> Result<&str, Error> {
    value.to_str().ok_or(Error::Session)
}

pub(crate) fn nameserver(root: &Path) -> Result<NamesrvConfig, Error> {
    Ok(NamesrvConfig {
        rocketmq_home: path(root)?.to_owned(),
        kv_config_path: path(&root.join("kv.json"))?.to_owned(),
        config_store_path: path(&root.join("namesrv.properties"))?.to_owned(),
        enable_controller_in_namesrv: false,
        need_wait_for_service: false,
        allow_insecure_public_listener: false,
        return_order_topic_config_to_broker: false,
        ..NamesrvConfig::default()
    })
}

pub(crate) fn server(port: u16) -> ServerConfig {
    ServerConfig {
        bind_address: LOCAL.to_string(),
        listen_port: u32::from(port),
        ..ServerConfig::default()
    }
}

#[derive(Clone, Copy, Serialize)]
pub(crate) struct Ports {
    version: u8,
    pub(crate) nameserver: u16,
    pub(crate) broker: u16,
    pub(crate) ha: u16,
}

impl Ports {
    // Reserve all four at once. The Broker implicitly binds a second
    // remoting socket at its configured port minus two.
    pub(crate) fn reserve() -> Result<(Self, [TcpListener; 4]), Error> {
        for _ in 0..64 {
            let main = TcpListener::bind((LOCAL, 0))?;
            let broker = main.local_addr()?.port();
            if broker <= 1026 {
                continue;
            }
            let Ok(fast) = TcpListener::bind((LOCAL, broker - 2)) else {
                continue;
            };
            let ns = TcpListener::bind((LOCAL, 0))?;
            let replication = TcpListener::bind((LOCAL, 0))?;
            let nameserver = ns.local_addr()?.port();
            let ha = replication.local_addr()?.port();
            if nameserver > 1024 && ha > 1024 && ha != 10912 {
                return Ok((
                    Self {
                        version: VERSION,
                        nameserver,
                        broker,
                        ha,
                    },
                    [ns, main, fast, replication],
                ));
            }
        }
        Err(Error::Ports)
    }
}

#[cfg(test)]
mod tests {
    use std::collections::HashSet;

    use super::*;

    #[test]
    fn reservations_cover_both_broker_listeners_and_isolate_concurrent_sessions() {
        let mut bound = HashSet::new();
        let mut reservations = Vec::new();
        for _ in 0..2 {
            let (ports, sockets) = Ports::reserve().unwrap();
            for (port, socket) in [ports.nameserver, ports.broker, ports.broker - 2, ports.ha]
                .into_iter()
                .zip(&sockets)
            {
                assert!(port > 1024 && bound.insert(port));
                assert_eq!(socket.local_addr().unwrap(), (LOCAL, port).into());
            }
            assert_ne!(ports.ha, 10912);
            reservations.push(sockets);
        }
    }

    #[test]
    fn request_is_bounded_versioned_and_closed_to_source_endpoints() {
        let valid = r#"{"version":1,"signed":false,"broker":null}"#;
        let input = format!("{valid}\ntrailing").into_bytes();
        let mut reader = input.as_slice();
        assert!(Request::read(&mut reader).is_ok());
        assert_eq!(reader, b"trailing");
        let input = format!("{valid}{}\n", " ".repeat(MAX_LINE as usize)).into_bytes();
        for bad in [
            input.as_slice(),
            valid.as_bytes(),
            b"{\"version\":2,\"signed\":false,\"broker\":null}\n",
            b"{\"version\":1,\"signed\":false}\n",
            b"{\"version\":1,\"signed\":false,\"broker\":null,\"endpoint\":\"other\"}\n",
            b"{\"version\":1,\"signed\":false,\"broker\":{\"store_path_root_dir\":\"..\"}}\n",
        ] {
            assert!(matches!(Request::read(bad), Err(Error::Protocol)));
        }
    }

    #[test]
    fn typed_configuration_keeps_local_identity_and_imports_only_supported_values() {
        let dir = tempfile::tempdir().unwrap();
        let (ports, _sockets) = Ports::reserve().unwrap();
        let root = dir.path();
        let names = nameserver(root).unwrap();
        assert!(!names.allow_insecure_public_listener && !names.return_order_topic_config_to_broker);
        assert_eq!(Path::new(&names.kv_config_path), root.join("kv.json"));
        let fields = r#"{"version":1,"signed":true,"broker":{
            "auto_create_topic_enable":false,"auto_create_subscription_group":false,
            "broker_permission":4,"default_topic_queue_nums":12,
            "message_index_enable":false,"trace_topic_enable":true}}"#
            .replace('\n', "")
            + "\n";
        for invalid in [fields.replace(":4,", ":8,"), fields.replace(":12,", ":0,")] {
            assert!(matches!(Request::read(invalid.as_bytes()), Err(Error::Protocol)));
        }
        let config = Request::read(fields.as_bytes()).unwrap().broker(root, ports).unwrap();
        let broker = config.broker();
        assert_eq!(broker.broker_identity.broker_cluster_name.as_str(), "LabCluster");
        assert_eq!(broker.broker_identity.broker_name.as_str(), "lab-broker");
        assert!(broker.authentication_enabled && broker.authorization_enabled);
        assert!(!broker.auto_create_topic_enable && !broker.auto_create_subscription_group);
        assert_eq!(broker.broker_permission, 4);
        assert_eq!(broker.topic_queue_config.default_topic_queue_nums, 12);
        assert!(!config.store().message_index_enable && broker.trace_topic_enable);
        assert_eq!(broker.broker_server_config.bind_address, LOCAL.to_string());
        assert_eq!(config.store().ha_listen_address, IpAddr::V4(LOCAL));
        assert_eq!(
            config.sections().storage().commit_log_paths(),
            [root.join("store/commitlog")]
        );
    }
}

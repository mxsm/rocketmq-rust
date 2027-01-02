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

//! Match the destructive command inventory against Clap and test each actual process path.

use std::collections::BTreeSet;

use clap::CommandFactory;
use rocketmq_admin_cli::rocketmq_cli::RocketMQCli;

#[cfg(any(target_os = "linux", target_os = "macos", target_os = "freebsd"))]
#[path = "support/confirmation.rs"]
mod confirmation;

struct Case {
    args: &'static [&'static str],
    details: &'static [&'static str],
}

// Replace ADDR with the test's own loopback listener at runtime.
const CASES: &[Case] = &[
    Case {
        args: &[
            "auth",
            "deleteAcl",
            "-b",
            "ADDR",
            "-s",
            "User:alice",
            "-r",
            "Topic:Orders",
        ],
        details: &["User:alice", "Topic:Orders", "ADDR"],
    },
    Case {
        args: &["auth", "deleteUser", "-c", "east", "-u", "alice"],
        details: &["alice", "ACL", "east"],
    },
    Case {
        args: &[
            "auth",
            "reconcile",
            "-f",
            "ADDR",
            "-t",
            "target.example:10911",
            "-u",
            "alice",
            "--apply",
            "--prune",
        ],
        details: &["prune", "alice", "ACL", "ADDR", "target.example:10911"],
    },
    Case {
        args: &["broker", "cleanExpiredCQ", "-c", "east", "-t", "Orders"],
        details: &["all topics", "east", "Orders"],
    },
    Case {
        args: &["broker", "cleanUnusedTopic"],
        details: &["unused topics", "all discovered Brokers"],
    },
    Case {
        args: &["broker", "deleteExpiredCommitLog", "-b", "ADDR"],
        details: &["expired", "ADDR"],
    },
    Case {
        args: &[
            "broker",
            "removeColdDataFlowCtrGroupConfig",
            "-g",
            "workers",
            "-c",
            "east",
        ],
        details: &["workers", "east"],
    },
    Case {
        args: &["broker", "resetMasterFlushOffset", "-b", "ADDR", "-o", "42"],
        details: &["42", "ADDR"],
    },
    Case {
        args: &["consumer", "deleteSubGroup", "-g", "workers", "-c", "east", "-r"],
        details: &["workers", "east", "offsets", "retry", "DLQ"],
    },
    Case {
        args: &[
            "controller",
            "cleanBrokerMetadata",
            "-a",
            "ADDR",
            "--brokerName",
            "broker-a",
            "-c",
            "east",
            "-b",
            "12",
        ],
        details: &["broker-a", "east", "ADDR", "12"],
    },
    Case {
        args: &["nameserver", "deleteKvConfig", "-s", "settings", "-k", "jobLimit"],
        details: &["settings", "jobLimit", "NameServer"],
    },
    Case {
        args: &[
            "offset",
            "resetOffsetByTime",
            "-g",
            "workers",
            "-t",
            "Orders",
            "-s",
            "1740000000000",
        ],
        details: &["workers", "Orders", "1740000000000"],
    },
    Case {
        args: &[
            "offset",
            "resetOffsetByTimeOld",
            "-g",
            "workers",
            "-t",
            "Orders",
            "-s",
            "1740000000000",
            "-c",
            "east",
        ],
        details: &["workers", "Orders", "1740000000000", "east"],
    },
    Case {
        args: &[
            "offset",
            "skipAccumulatedMessage",
            "-g",
            "workers",
            "-t",
            "Orders",
            "-c",
            "east",
        ],
        details: &["workers", "Orders", "east"],
    },
    Case {
        args: &["topic", "deleteTopic", "-t", "Orders", "-c", "east"],
        details: &["Orders", "east"],
    },
];

#[test]
fn every_destructive_command_has_a_confirmation_case_and_yes_flag() {
    let root = RocketMQCli::command();
    let mut found = BTreeSet::new();
    for domain in root.get_subcommands() {
        for leaf in domain.get_subcommands() {
            if ["delete", "clean", "remove", "reset", "skip", "reconcile"]
                .iter()
                .any(|prefix| leaf.get_name().starts_with(prefix))
            {
                let path = (domain.get_name(), leaf.get_name());
                assert!(
                    leaf.get_arguments()
                        .any(|arg| arg.get_short() == Some('y') && arg.get_long() == Some("yes")),
                    "{path:?} needs -y/--yes"
                );
                found.insert(path);
            }
        }
    }
    let expected = CASES
        .iter()
        .map(|case| {
            assert!(!case.details.is_empty());
            (case.args[0], case.args[1])
        })
        .collect::<BTreeSet<_>>();
    assert_eq!(expected.len(), CASES.len());
    assert_eq!(found, expected);
}

#[cfg(any(target_os = "linux", target_os = "macos", target_os = "freebsd"))]
mod interactive {
    use super::CASES;
    use super::confirmation;

    async fn enter(args: &[&str]) -> (String, String) {
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let address = listener.local_addr().unwrap().to_string();
        let mut command = tokio::process::Command::new(env!("CARGO_BIN_EXE_rocketmq-admin-cli"));
        command
            .args(
                args.iter()
                    .map(|arg| if *arg == "ADDR" { address.as_str() } else { *arg }),
            )
            .env("NAMESRV_ADDR", &address)
            .env_remove("rocketmq.namesrv.addr")
            .env_remove("rocketmq.rocketmq-namesrv.addr")
            .env_remove("ROCKETMQ_ACL_ACCESS_KEY")
            .env_remove("ROCKETMQ_ACL_SECRET_KEY")
            .env_remove("ROCKETMQ_ACL_SECURITY_TOKEN")
            .env_remove("rocketmq.serialize.type")
            .env_remove("ROCKETMQ_SERIALIZE_TYPE");
        let (status, stderr) = tokio::select! {
            result = confirmation::run_in_terminal(command, b"\n") => result,
            _ = listener.accept() => panic!("{} contacted an endpoint before confirmation", args[1]),
        };
        assert!(status.success(), "{}: {status} {stderr:?}", args[1]);
        (stderr, address)
    }

    #[tokio::test]
    async fn enter_cancels_every_destructive_command_before_any_network_access() {
        for case in CASES {
            let (stderr, address) = enter(case.args).await;
            assert!(stderr.ends_with("? [y/N] "), "{}: {stderr:?}", case.args[1]);
            for detail in case.details {
                let value = if *detail == "ADDR" { address.as_str() } else { *detail };
                assert!(
                    stderr.contains(value),
                    "{}: {value:?} missing from {stderr:?}",
                    case.args[1]
                );
            }
        }
    }

    #[tokio::test]
    async fn group_cleanup_distinguishes_cluster_and_broker_scope_from_offset_removal() {
        let (cluster, _) = enter(&["consumer", "deleteSubGroup", "-c", "east", "-g", "workers"]).await;
        assert!(
            cluster.contains("retry") && cluster.contains("DLQ") && cluster.contains("offsets for Lite groups"),
            "{cluster}"
        );
        let (broker, address) = enter(&["consumer", "deleteSubGroup", "-b", "ADDR", "-g", "workers", "-r"]).await;
        assert!(broker.contains(&address) && broker.contains("offsets"), "{broker}");
        assert!(!broker.contains("retry") && !broker.contains("DLQ"), "{broker}");
    }

    #[tokio::test]
    async fn cleaning_live_replicas_warns_that_cluster_and_replica_ids_do_not_limit_the_operation() {
        let (question, _) = enter(&[
            "controller",
            "cleanBrokerMetadata",
            "-a",
            "ADDR",
            "--brokerName",
            "broker-a",
            "-b",
            "12",
            "-c",
            "east",
            "-l",
        ])
        .await;
        assert!(
            question.contains("all replicas, including live replicas")
                && question.contains("replica ID filter ignored")
                && question.contains("cluster argument east does not limit cleanup"),
            "{question}"
        );
    }

    #[tokio::test]
    async fn local_cleanup_preview_has_no_question() {
        let (stderr, _) = enter(&["broker", "cleanExpiredCQ", "-b", "ADDR", "--dry-run"]).await;
        assert!(!stderr.contains("[y/N]"), "{stderr}");
    }
}

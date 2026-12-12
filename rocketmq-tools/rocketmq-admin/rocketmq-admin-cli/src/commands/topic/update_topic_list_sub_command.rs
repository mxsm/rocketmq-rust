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

use std::collections::HashSet;
use std::path::PathBuf;

use cheetah_string::CheetahString;
use clap::Parser;
use rocketmq_error::Result as CanonicalResult;
use rocketmq_model::common::config::TopicConfig;
use rocketmq_model::common::topic::TopicValidator;
use tokio::fs::File;
use tokio::io::AsyncReadExt;

use crate::commands::CommandExecute;
use rocketmq_admin_core::client_adapter::services::topic::TopicService;
use rocketmq_admin_core::client_adapter::services::topic::TopicTarget;
use rocketmq_admin_core::client_adapter::services::topic::UpdateTopicListRequest;
use rocketmq_admin_core::client_adapter::services::topic::UpdateTopicListResult;

#[derive(Parser)]
pub struct UpdateTopicListSubCommand {
    /// Config file path (JSON or YAML)
    #[arg(short = 'f', long)]
    file: PathBuf,

    /// Broker address (mutually exclusive with -c)
    #[arg(short = 'b', long, conflicts_with = "cluster")]
    broker_addr: Option<String>,

    /// Cluster name (mutually exclusive with -b)
    #[arg(short = 'c', long, conflicts_with = "broker_addr")]
    cluster: Option<String>,

    /// Validate the batch locally without connecting to the cluster
    #[arg(long)]
    dry_run: bool,
}

impl UpdateTopicListSubCommand {
    fn target(&self) -> CanonicalResult<TopicTarget> {
        if let Some(broker) = &self.broker_addr {
            return Ok(TopicTarget::Broker(CheetahString::from(broker.trim())));
        }
        if let Some(cluster) = &self.cluster {
            return Ok(TopicTarget::Cluster(CheetahString::from(cluster.trim())));
        }

        Err(crate::errors::argument_invalid(
            "a broker or cluster is required for command UpdateTopicList",
        ))
    }

    fn request(&self, topic_configs: Vec<TopicConfig>) -> CanonicalResult<UpdateTopicListRequest> {
        UpdateTopicListRequest::try_new(self.target()?, topic_configs)
    }

    fn validate_preview(request: &UpdateTopicListRequest) -> CanonicalResult<()> {
        let (TopicTarget::Broker(target) | TopicTarget::Cluster(target)) = request.target();
        if target.is_empty() {
            return Err(crate::errors::argument_invalid(
                "broker address or cluster name cannot be blank",
            ));
        }

        let mut names = HashSet::with_capacity(request.topic_configs().len());
        for config in request.topic_configs() {
            let name = config.topic_name.as_deref().unwrap_or_default();
            if !TopicValidator::validate_topic(name).valid() || !names.insert(name) {
                return Err(crate::errors::argument_invalid("topic names must be valid and unique"));
            }
            if !matches!(config.perm, 2 | 4 | 6) {
                return Err(crate::errors::argument_invalid("topic permission must be 2, 4, or 6"));
            }
            if !(1..=65_535).contains(&config.read_queue_nums) || !(1..=65_535).contains(&config.write_queue_nums) {
                return Err(crate::errors::argument_invalid(
                    "read and write queue counts must be between 1 and 65535",
                ));
            }
        }
        Ok(())
    }

    fn print_result(result: &UpdateTopicListResult) {
        for broker_addr in &result.broker_addrs {
            println!(
                "submit batch of topic config to {} success, please check the result later",
                broker_addr
            );
        }
    }

    pub(in crate::commands) fn is_dry_run(&self) -> bool {
        self.dry_run
    }

    pub(in crate::commands) async fn preview(&self) -> CanonicalResult<()> {
        Self::validate_preview(&self.read_request().await?)?;
        println!("Validated locally. Cluster not checked.");
        Ok(())
    }

    async fn read_request(&self) -> CanonicalResult<UpdateTopicListRequest> {
        if !tokio::fs::metadata(&self.file)
            .await
            .is_ok_and(|metadata| metadata.is_file())
        {
            return Err(crate::errors::argument_invalid(
                "the file path doesn't point to a valid file",
            ));
        }

        let mut topic_config_list_bytes = vec![];
        File::open(&self.file)
            .await
            .map_err(|source| crate::errors::io_failed_by("open_topic_config_list", source))?
            .read_to_end(&mut topic_config_list_bytes)
            .await
            .map_err(|source| crate::errors::io_failed_by("read_topic_config_list", source))?;
        let topic_configs =
            if let Ok(topic_configs) = serde_json::from_slice::<Vec<TopicConfig>>(&topic_config_list_bytes) {
                topic_configs
            } else if let Ok(topic_configs) = serde_yaml::from_slice::<Vec<TopicConfig>>(&topic_config_list_bytes) {
                topic_configs
            } else {
                return Err(crate::errors::argument_invalid("the file isn't in json or yaml format"));
            };

        self.request(topic_configs)
    }

    async fn execute_with<F>(&self, submit: impl FnOnce(UpdateTopicListRequest) -> F) -> CanonicalResult<()>
    where
        F: Future<Output = CanonicalResult<UpdateTopicListResult>>,
    {
        if self.is_dry_run() {
            return self.preview().await;
        }
        let request = self.read_request().await?;
        let result = submit(request).await?;
        Self::print_result(&result);
        Ok(())
    }
}

impl CommandExecute for UpdateTopicListSubCommand {
    async fn execute(
        &self,
        credentials: Option<rocketmq_admin_core::core::security::AdminCredentials>,
        client_runtime: std::sync::Arc<rocketmq_admin_core::client_adapter::ClientRuntime>,
    ) -> CanonicalResult<()> {
        self.execute_with(|request| {
            TopicService::update_topic_config_list_by_request_with_credentials(request, credentials, client_runtime)
        })
        .await
    }
}

#[cfg(test)]
mod tests {
    use std::io::Write;
    use std::sync::atomic::AtomicUsize;
    use std::sync::atomic::Ordering;

    use super::*;

    async fn run_with_recorder(input: &str, args: &[&str]) -> (CanonicalResult<()>, Vec<UpdateTopicListRequest>) {
        static NEXT_ID: AtomicUsize = AtomicUsize::new(0);
        let path = std::env::temp_dir().join(format!(
            "rocketmq-admin-topic-list-{}-{}",
            std::process::id(),
            NEXT_ID.fetch_add(1, Ordering::Relaxed)
        ));
        let command = UpdateTopicListSubCommand::try_parse_from(
            ["updateTopicList", "-f", path.to_str().unwrap()]
                .into_iter()
                .chain(args.iter().copied()),
        )
        .unwrap();
        std::fs::File::create_new(&path)
            .unwrap()
            .write_all(input.as_bytes())
            .unwrap();

        let mut service_calls = 0;
        let mut writes = Vec::new();
        let result = command
            .execute_with(|request| {
                service_calls += 1;
                let writes = &mut writes;
                async move {
                    let target = request.target().clone();
                    writes.push(request);
                    Ok(UpdateTopicListResult {
                        target,
                        broker_addrs: Vec::new(),
                    })
                }
            })
            .await;
        std::fs::remove_file(path).unwrap();
        assert_eq!(service_calls, writes.len());
        (result, writes)
    }

    #[tokio::test]
    async fn dry_run_validates_json_and_yaml_without_calling_the_service() {
        let configs = [
            TopicConfig::with_perm("Orders", 1, 65_535, 2),
            TopicConfig::with_perm("Returns", 65_535, 1, 4),
            TopicConfig::with_perm("Payments", 8, 8, 6),
        ];
        for (input, args) in [
            (
                serde_json::to_string(&configs).unwrap(),
                ["-c", "DefaultCluster", "--dry-run"],
            ),
            (
                serde_yaml::to_string(&configs).unwrap(),
                ["-b", "127.0.0.1:10911", "--dry-run"],
            ),
        ] {
            let (result, writes) = run_with_recorder(&input, &args).await;
            result.unwrap();
            assert!(writes.is_empty(), "dry-run submitted {} batch(es)", writes.len());
        }
    }

    #[tokio::test]
    async fn dry_run_rejects_invalid_batches_before_calling_the_service() {
        let args = ["-c", "DefaultCluster", "--dry-run"];
        for input in ["[]", "[broken"] {
            let (result, writes) = run_with_recorder(input, &args).await;
            assert!(result.is_err());
            assert!(writes.is_empty());
        }

        for invalid in [
            TopicConfig::default(),
            TopicConfig::new(" "),
            TopicConfig::new("bad topic"),
            TopicConfig::new("Orders"),
            TopicConfig::with_perm("Returns", 1, 1, 7),
            TopicConfig::with_queues("Returns", 0, 1),
            TopicConfig::with_queues("Returns", 1, 0),
            TopicConfig::with_queues("Returns", 65_536, 1),
            TopicConfig::with_queues("Returns", 1, 65_536),
        ] {
            let input = serde_json::to_string(&[TopicConfig::new("Orders"), invalid]).unwrap();
            let (result, writes) = run_with_recorder(&input, &args).await;
            assert_eq!(result.unwrap_err().descriptor(), &rocketmq_error::CORE_ARGUMENT_INVALID);
            assert!(writes.is_empty());
        }
    }

    #[tokio::test]
    async fn dry_run_rejects_missing_or_blank_targets_before_calling_the_service() {
        let input = serde_yaml::to_string(&[TopicConfig::new("Orders")]).unwrap();
        for args in [&["--dry-run"][..], &["--dry-run", "-b", " "], &["--dry-run", "-c", " "]] {
            let (result, writes) = run_with_recorder(&input, args).await;
            assert!(result.is_err());
            assert!(writes.is_empty());
        }
    }

    #[test]
    fn dry_run_rejects_conflicting_targets_at_parse_time() {
        let result = UpdateTopicListSubCommand::try_parse_from([
            "updateTopicList",
            "--dry-run",
            "-f",
            "topics.json",
            "-c",
            "DefaultCluster",
            "-b",
            "127.0.0.1:10911",
        ]);
        assert_eq!(result.err().unwrap().kind(), clap::error::ErrorKind::ArgumentConflict);
    }

    #[tokio::test]
    async fn non_preview_submits_the_entire_batch_once() {
        let configs = [TopicConfig::new("Orders"), TopicConfig::new("Returns")];
        let input = serde_json::to_string(&configs).unwrap();
        let (result, writes) = run_with_recorder(&input, &["-c", "DefaultCluster"]).await;
        result.unwrap();
        assert_eq!(writes.len(), 1);
        assert_eq!(writes[0].target(), &TopicTarget::Cluster("DefaultCluster".into()));
        assert_eq!(writes[0].topic_configs(), configs);
    }

    #[test]
    fn update_topic_list_sub_command_builds_broker_request() {
        let command = UpdateTopicListSubCommand::try_parse_from([
            "updateTopicList",
            "-f",
            "topics.json",
            "-b",
            " 127.0.0.1:10911 ",
        ])
        .unwrap();

        let request = command.request(vec![TopicConfig::default()]).unwrap();

        assert_eq!(
            request.target(),
            &TopicTarget::Broker(CheetahString::from_static_str("127.0.0.1:10911"))
        );
        assert_eq!(request.topic_configs().len(), 1);
    }

    #[test]
    fn update_topic_list_sub_command_builds_cluster_request() {
        let command = UpdateTopicListSubCommand::try_parse_from([
            "updateTopicList",
            "-f",
            "topics.json",
            "-c",
            " DefaultCluster ",
        ])
        .unwrap();

        let request = command.request(vec![TopicConfig::default()]).unwrap();

        assert_eq!(
            request.target(),
            &TopicTarget::Cluster(CheetahString::from_static_str("DefaultCluster"))
        );
        assert_eq!(request.topic_configs().len(), 1);
    }

    #[test]
    fn update_topic_list_sub_command_rejects_missing_target() {
        let command = UpdateTopicListSubCommand::try_parse_from(["updateTopicList", "-f", "topics.json"]).unwrap();

        assert!(command.request(vec![TopicConfig::default()]).is_err());
    }
}

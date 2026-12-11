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

use std::path::PathBuf;

use rocketmq_client_rust::ClientError;
use rocketmq_client_rust::ClientResult;

use super::consume::{ConsumeMode, ConsumeOptions, ConsumeRole};
use super::{env_flag, env_non_empty, env_or, unique_group, unique_run_id, Config, Scenario, DEFAULT_ASYNC_INFLIGHT};

impl Config {
    pub(super) fn parse_from(mut args: impl Iterator<Item = String>) -> ClientResult<Self> {
        let mut config = Self {
            namesrv_addr: env_or("ROCKETMQ_NAMESRV_ADDR", "127.0.0.1:9876"),
            topic: env_or("ROCKETMQ_TEST_TOPIC", "TopicTest"),
            producer_group: unique_group(),
            scenario: Scenario::Sync,
            message_count: 100,
            message_size: 128,
            batch_size: 16,
            inflight: DEFAULT_ASYNC_INFLIGHT,
            consume: ConsumeOptions::default(),
            timeout_ms: 30_000,
            use_tls: env_flag("ROCKETMQ_ENABLE_TLS_SMOKE"),
            access_key: env_non_empty("ROCKETMQ_ACL_ACCESS_KEY"),
            secret_key: env_non_empty("ROCKETMQ_ACL_SECRET_KEY"),
            security_token: env_non_empty("ROCKETMQ_ACL_SECURITY_TOKEN"),
            output_json: None,
            run_id: unique_run_id(),
        };

        let mut has_consume_options = false;
        while let Some(arg) = args.next() {
            match arg.as_str() {
                "--namesrv" => config.namesrv_addr = next_arg(&mut args, "--namesrv")?,
                "--topic" => config.topic = next_arg(&mut args, "--topic")?,
                "--producer-group" => config.producer_group = next_arg(&mut args, "--producer-group")?,
                "--scenario" => config.scenario = Scenario::parse(next_arg(&mut args, "--scenario")?.as_str())?,
                "--message-count" => {
                    config.message_count =
                        parse_positive_usize(next_arg(&mut args, "--message-count")?, "--message-count")?;
                }
                "--message-size" => {
                    config.message_size =
                        parse_positive_usize(next_arg(&mut args, "--message-size")?, "--message-size")?;
                }
                "--batch-size" => {
                    config.batch_size = parse_positive_usize(next_arg(&mut args, "--batch-size")?, "--batch-size")?;
                }
                "--inflight" => {
                    config.inflight = parse_positive_usize(next_arg(&mut args, "--inflight")?, "--inflight")?;
                }
                "--timeout-ms" => {
                    config.timeout_ms = parse_positive_u64(next_arg(&mut args, "--timeout-ms")?, "--timeout-ms")?;
                }
                "--consume-mode" => {
                    has_consume_options = true;
                    config.consume.mode = ConsumeMode::parse(&next_arg(&mut args, &arg)?)?;
                }
                "--consume-role" => {
                    has_consume_options = true;
                    config.consume.role = ConsumeRole::parse(&next_arg(&mut args, &arg)?)?;
                }
                "--consumer-group" => {
                    has_consume_options = true;
                    config.consume.group = Some(next_arg(&mut args, &arg)?);
                }
                "--follow-rate" => {
                    has_consume_options = true;
                    config.consume.follow_rate = parse_positive_u64(next_arg(&mut args, &arg)?, &arg)?;
                }
                "--tls" => config.use_tls = true,
                "--acl" => {
                    let access_key = config.access_key.take().ok_or_else(|| {
                        ClientError::illegal_argument("--acl requires --access-key or ROCKETMQ_ACL_ACCESS_KEY")
                    })?;
                    let secret_key = config.secret_key.take().ok_or_else(|| {
                        ClientError::illegal_argument("--acl requires --secret-key or ROCKETMQ_ACL_SECRET_KEY")
                    })?;
                    config.access_key = Some(access_key);
                    config.secret_key = Some(secret_key);
                }
                "--access-key" => config.access_key = Some(next_arg(&mut args, "--access-key")?),
                "--secret-key" => config.secret_key = Some(next_arg(&mut args, "--secret-key")?),
                "--security-token" => config.security_token = Some(next_arg(&mut args, "--security-token")?),
                "--output-json" => {
                    config.output_json = Some(PathBuf::from(next_arg(&mut args, "--output-json")?));
                }
                "--run-id" => config.run_id = next_arg(&mut args, "--run-id")?,
                other => return Err(ClientError::illegal_argument(format!("unknown argument: {other}"))),
            }
        }

        if config.namesrv_addr.trim().is_empty() {
            return Err(ClientError::illegal_argument("--namesrv must not be blank"));
        }
        if config.topic.trim().is_empty() {
            return Err(ClientError::illegal_argument("--topic must not be blank"));
        }
        if config.run_id.trim().is_empty() {
            return Err(ClientError::illegal_argument("--run-id must not be blank"));
        }
        if config
            .output_json
            .as_ref()
            .is_some_and(|path| path.as_os_str().is_empty())
        {
            return Err(ClientError::illegal_argument("--output-json must not be blank"));
        }
        if config.access_key.is_some() != config.secret_key.is_some() {
            return Err(ClientError::illegal_argument(
                "ACL benchmark requires both access key and secret key",
            ));
        }

        if has_consume_options && !matches!(config.scenario, Scenario::Push(_)) {
            return Err(ClientError::illegal_argument(
                "consume options require a push or POP scenario",
            ));
        }
        if config
            .consume
            .group
            .as_ref()
            .is_some_and(|group| group.trim().is_empty())
        {
            return Err(ClientError::illegal_argument("--consumer-group must not be blank"));
        }
        Ok(config)
    }
}

fn next_arg(args: &mut impl Iterator<Item = String>, option: &str) -> ClientResult<String> {
    args.next()
        .filter(|value| !value.starts_with("--"))
        .ok_or_else(|| ClientError::illegal_argument(format!("{option} requires a value")))
}

fn parse_positive_usize(value: String, option: &str) -> ClientResult<usize> {
    value
        .parse::<usize>()
        .ok()
        .filter(|parsed| *parsed > 0)
        .ok_or_else(|| ClientError::illegal_argument(format!("{option} must be a positive integer")))
}

fn parse_positive_u64(value: String, option: &str) -> ClientResult<u64> {
    value
        .parse::<u64>()
        .ok()
        .filter(|parsed| *parsed > 0)
        .ok_or_else(|| ClientError::illegal_argument(format!("{option} must be a positive integer")))
}

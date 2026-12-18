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

mod clone_group_offset_sub_command;
mod get_consumer_status_sub_command;
mod reset_offset_by_time_old_sub_command;
mod reset_offset_by_time_sub_command;
mod skip_accumulated_message_sub_command;

use clap::Subcommand;
use rocketmq_error::Result as CanonicalResult;

use crate::commands::CommandExecute;
use crate::commands::offset::clone_group_offset_sub_command::CloneGroupOffsetSubCommand;
use crate::commands::offset::get_consumer_status_sub_command::GetConsumerStatusSubCommand;
use crate::commands::offset::reset_offset_by_time_old_sub_command::ResetOffsetByTimeOldSubCommand;
use crate::commands::offset::reset_offset_by_time_sub_command::ResetOffsetByTimeSubCommand;
use crate::commands::offset::skip_accumulated_message_sub_command::SkipAccumulatedMessageSubCommand;

fn consumer_scope(group: &str, topic: &str, route: Option<&str>) -> String {
    use crate::ui::prompt::prompt_label;
    let mut scope = format!("group {} on topic {}", prompt_label(group), prompt_label(topic));
    if let Some(route) = route {
        scope.push_str(&format!(" via {}", prompt_label(route)));
    }
    scope
}

#[derive(Subcommand)]
pub enum OffsetCommands {
    #[command(
        name = "cloneGroupOffset",
        about = "Clone offset from other group.",
        long_about = None,
    )]
    CloneGroupOffset(CloneGroupOffsetSubCommand),

    #[command(
        name = "getConsumerStatus",
        about = "Get consumer status from client.",
        long_about = None
    )]
    GetConsumerStatus(GetConsumerStatusSubCommand),

    #[command(
        name = "resetOffsetByTime",
        about = "Reset consumer group offsets to a specific timestamp.",
        long_about = r#"Reset consumer group offsets to a specific timestamp.

Use -b ADDR and -q ID together to reset just one queue. Supply -o OFFSET
to skip the time lookup, or -s TIMESTAMP to search on that Broker first.
The CLI requires useServerSideResetOffset=true, rejects a reported SLAVE,
and checks the physical queue before any search. It verifies the position
against that Broker's topic statistics before writing. After the commit,
the Broker must acknowledge the exact queue and offset. A failed reset
may already have committed the offset. Verify before retrying. There is
no topic-wide fallback. The -c and -f options apply only to topic-wide resets.

For a topic-wide reset, -c CLUSTER limits both attempts to that cluster.
A missing topic or cluster exits 66. Both paths check all broker names and queue owners.
Each broker needs a unique ID-zero master address that no replica claims.
An empty or inconsistent route exits 70 before dispatch. A successful
broker may report zero queues.

Only a broker response of ConsumerNotOnline (206) triggers a legacy reset.
The fallback refreshes the route and also requires a positive read queue
count for each selected broker.

The 206 response describes one broker. Other brokers may already have applied
the reset. A legacy reset requires a consumer restart. Both paths default to
force=false and may retain existing offsets, even with "now". Use -f true to
request a forced reset. Server-side mode may ignore the force flag. Verify
queue offsets before retrying after a timeout or denial.

TIMESTAMP FORMATS:
  now                           - current system time
  <millis>                      - milliseconds since epoch  (e.g. 1708330800000)
  yyyy-MM-dd#HH:mm:ss:SSS       - formatted datetime        (e.g. 2024-02-19#10:00:00:000)

EXAMPLES:
  # Reset one queue to an explicit position
  resetOffsetByTime -g orderGroup -t orderTopic -b broker.example:10911 -q 3 -o 42

  # Replay from a specific date
  resetOffsetByTime -g orderGroup -t orderTopic -s "2024-02-19#10:00:00:000"

  # Request the current time as the target timestamp
  resetOffsetByTime -g orderGroup -t orderTopic -s now

  # Reset using epoch milliseconds
  resetOffsetByTime -g orderGroup -t orderTopic -s 1708330800000"#
    )]
    ResetOffsetByTime(ResetOffsetByTimeSubCommand),

    #[command(
        name = "resetOffsetByTimeOld",
        about = "Reset consumer offset by timestamp(execute this command required client restart).",
        long_about = None,
    )]
    ResetOffsetByTimeOld(ResetOffsetByTimeOldSubCommand),

    #[command(
        name = "skipAccumulatedMessage",
        about = "Skip all messages that are accumulated (not consumed) currently.",
        long_about = None
    )]
    SkipAccumulatedMessage(SkipAccumulatedMessageSubCommand),
}

impl CommandExecute for OffsetCommands {
    async fn execute(
        &self,
        credentials: Option<rocketmq_admin_core::core::security::AdminCredentials>,
        client_runtime: std::sync::Arc<rocketmq_admin_core::client_adapter::ClientRuntime>,
    ) -> CanonicalResult<()> {
        match self {
            OffsetCommands::CloneGroupOffset(cmd) => cmd.execute(credentials, client_runtime.clone()).await,
            OffsetCommands::GetConsumerStatus(cmd) => cmd.execute(credentials, client_runtime.clone()).await,
            OffsetCommands::ResetOffsetByTime(cmd) => cmd.execute(credentials, client_runtime.clone()).await,
            OffsetCommands::ResetOffsetByTimeOld(cmd) => cmd.execute(credentials, client_runtime.clone()).await,
            OffsetCommands::SkipAccumulatedMessage(cmd) => cmd.execute(credentials, client_runtime.clone()).await,
        }
    }
}

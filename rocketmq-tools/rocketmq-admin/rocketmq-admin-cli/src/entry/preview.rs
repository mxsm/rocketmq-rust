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

//! Only explicit task and compatibility entry points can enter the existing CLI.
//! Migration examples are display text, never arguments to execute.

use std::ffi::OsString;
use std::io::Write;

use clap::CommandFactory;
use rocketmq_error::CliExitCode;

use crate::commands::domain_commands;
use crate::next::Address;
use crate::rocketmq_cli::{RocketMQCli, flat};

const HELP: &str = "\
RocketMQ administration (preview)

Usage: rocketmq-rs <COMMAND> [OPTIONS]
       rocketmq-rs ls <KIND> --columns
       rocketmq-rs ls <KIND> --explain [--where SQL92] [--max-calls N]
       rocketmq-rs ls <KIND> [--on ADDRESS] [--where SQL92] [--output json]
       rocketmq-rs ls ops [--on ADDRESS] [--context-file PATH]
       rocketmq-rs get op/ID [--context-file PATH]
       rocketmq-rs undo op/ID [--step 1|3] [--apply --expect DIGEST] [--context-file PATH]
       rocketmq-rs new <ADDRESS> [FIELD=VALUE]... [--like ADDRESS] [--apply --expect DIGEST]
       rocketmq-rs new -f PATH [--context NAME] [--apply --expect DIGEST]
       rocketmq-rs rm <ADDRESS> [--even-if-in-use] [--apply --expect DIGEST]
       rocketmq-rs run <OPERATION> <ADDRESS> [OPTIONS] [--apply --expect DIGEST]
       rocketmq-rs run clean-ops [--keep-days N] [--context-file PATH]
       rocketmq-rs set broker/NAME log-level=info|debug --logger MODULE --for DURATION
                       [--apply [--expect DIGEST] [--note TEXT]] [--output json]
       rocketmq-rs set group/NAME offset=TIME --topic NAME [--review PATH] [--apply]
       rocketmq-rs set <ADDRESS> <FIELD=VALUE>... [--broker NAME]... [--topic NAME]
                       [--apply [--expect DIGEST] [--note TEXT]] [--output json]
       rocketmq-rs set <ADDRESS> <FIELD=VALUE>... --rehearse [--broker NAME] [--output json]
       rocketmq-rs lab --from prod:topic/Orders,prod:group/orders [--broker NAME]
                       [--context NAME] [--context-file FILE] [--cluster NAME] [--max-calls N] [--output json]
       rocketmq-rs get <ADDRESS> [--on group/NAME] [--output json]
       rocketmq-rs refs <ADDRESS> [--output json]
       rocketmq-rs why group/NAME [--topic TOPIC] [--all] [--fail-on cause] [--output json]
       rocketmq-rs why broker/NAME [--all] [--fail-on cause] [--at RECORDING[@TIME]] [--output json]
       rocketmq-rs why cluster/NAME [--all] [--fail-on cause] [--at RECORDING[@TIME]] [--output json]
       rocketmq-rs why msg/ID --group NAME [--all] [--fail-on cause] [--at RECORDING[@TIME]] [--output json]
       rocketmq-rs why msg/TOPIC@BROKER:QUEUE#OFFSET --group NAME [OPTIONS]
       rocketmq-rs diff <ADDRESS> --from SOURCE [--to SOURCE | --at RECORDING[@TIME]] [--output json]
       rocketmq-rs wait <ADDRESS> --until SQL92 [--hold DURATION] --timeout DURATION
                        [--interval DURATION] [--output json]
       rocketmq-rs watch <ADDRESS> [--interval DURATION] [--output json]
       rocketmq-rs record <ADDRESS>... -o DIR [--every DURATION] [--keep DURATION]
                          [--max-size SIZE] [--once] [--group NAME]
       rocketmq-rs record pack <DIR> -o <FILE> [--from TIME] [--to TIME] [--redact]
       rocketmq-rs tail topic/NAME [--broker NAME] [--queue ID] [--limit 1..32]
                        [--offset OFFSET] [--from TIME] [--to TIME]
                        [--body] [--max-calls N] [--output table|json]
       rocketmq-rs tail queue/NAME@BROKER:ID [OPTIONS]
       rocketmq-rs --show-target [ADDRESS] [--context NAME | -n ADDR] [--cluster NAME]

  ls                      List objects, show columns or explain a query
  get                     Read one object by address
  set                     Preview changes or apply them with preflight checks and read-back
  lab                     Copy selected configuration into a temporary local cluster
  undo                    Compare recorded fields with each Broker before restoring them
  new                     Create only where absent on every selected Broker
  rm                      Check references and recent writes before deleting
  run                     Preview or perform an irreversible one-off operation
  run clean-ops           Remove local operations older than 90 days by default
  refs                    Show the clients and topics of a group or the groups using a topic
  why                     Explain consumer lag, broker or cluster health, or message delivery
  diff                    Compare object values across observations or environments
  wait                    Wait for a condition to stay true
  watch                   Refresh an object in a terminal or stream NDJSON to a pipe
  record                  Save read observations in a private, rotating directory
  record pack             Export a time range from a local recording
  tail                    Read message metadata without committing offsets (add --body for content)
  catalog                 List verbs, arguments, columns and costs (--output json)
  completion <shell>      Generate Bash or PowerShell completion (--generate-completion <shell>)
  mqadmin-rs <command>    Run an existing admin command
  diagnose, watch lag     Diagnose or monitor consumer lag
  inspect, plan, snapshot Inspect messages, preview changes or compare evidence
  find, explain           Search or explain existing commands
  context, doctor         Check a named environment

Use --at RECORDING[@TIME] with get, ls, refs or why to replay without connecting.
Omit --at for operation records. get op/ID checks the cluster only for a missing result.
undo op/ID checks the original registered cluster before any change.
The read ceiling blocks lab, set --rehearse, run clean-ops and all --apply requests.
Remote new, rm and run commands default to previews and require a registered context.
For set, select a registered context, for example 'rocketmq-rs set prod:topic/Orders perm=4'.
To try the change in a temporary local lab, use 'rocketmq-rs set prod:topic/Orders perm=4 --rehearse'.
While lab is running, use 'rocketmq-rs ls topics --on lab:' in another terminal.
Offsets and their undo require --apply in a terminal. Type the group and the plan digest.
For other fields, confirm by name or supply --apply --expect DIGEST in a script.
For why broker/NAME, use a logical name without an ID or facet to check all broker IDs.
For why cluster/NAME, use the exact cluster name without a facet. If supplied,
--cluster must match that name. Capture a sample with 'rocketmq-rs record cluster/prod-a -o flight.rmqrec --once'.
The --topic filter applies only to why group/NAME.
For why msg/ID, use a physical message ID or a queue position without a facet.
Pass the consumer group name directly, as in --group orders. To capture delivery
evidence, use 'rocketmq-rs record msg/ID --group NAME -o DIR'. The group applies
to all message targets, even when recording other groups alongside them.
For diff, SOURCE can be live, context:NAME, NAME: or RECORDING[@TIME]. The right side
defaults to live. Use --at to select a recording for the right side.
For tail, use either --offset or a time range with --from, --to or both.
Use --show-target to inspect selection without querying the object.
An address prefix selects a context. Otherwise use --context or -n,
then ROCKETMQ_ADMIN_CONTEXT, then NAMESRV_ADDR. Ad-hoc targets are read-only.

Partial results exit 70. Use --allow-unknown with ls, get, refs or why to keep the evidence and exit 0.
With --fail-on cause, why exits 1 on a confirmed cause even if some evidence is missing.
diff exits 0 for equal values, 1 for differences and 70 when it cannot compare both sides.
wait and watch poll every 10s by default (minimum 2s). At timeout, wait exits 70 for an
unknown result or 75 if the condition did not hold long enough. Ctrl+C exits 130.
ROCKETMQ_ADMIN_CEILING=read blocks compatibility commands and cluster writes before connecting.
Run 'rocketmq-rs mqadmin-rs help <command>' for command options.
Use --version or --verbose --version for release information.
New forms in migration hints describe the planned syntax.";

const ADDRESS_EXAMPLES: &str = "
  prod:                             Entire named environment
  prod:group/order-service/config   Consumer group configuration
  topic/OrderCreated                Topic (quote names containing '|')
  queue/OrderCreated@broker-b:4     Queue 4 on broker-b
  msg/OrderCreated@broker-b:4#3201  Message at queue offset 3201
  prod:msg/7F00000100002A9F000000000000002A  Physical message ID in prod
  msg/7F00ABCD/trace                Trace by message ID
  prod:broker/broker-a              Logical broker in prod
  prod:cluster/prod-a               Cluster prod-a in the prod context
  broker/broker-b:1                 Broker replica 1
  op/7e91                           Local operation by unique ID prefix
  lite/Orders/eu                    Lite topic under Orders

Use /facet as in group/order-service/retry or broker/broker-b/replicas.
Use 'rocketmq-rs ls --help' for queries and offline plans.";

pub(super) fn run(args: &[OsString]) -> i32 {
    match args.first().and_then(|arg| arg.to_str()) {
        Some(
            "ls" | "get" | "set" | "undo" | "new" | "rm" | "refs" | "why" | "diff" | "wait" | "watch" | "record"
            | "tail" | "catalog" | "completion" | "run" | "lab",
        ) => {
            return crate::next::query(args, super::admin_cli_runtime_config());
        }
        Some("--show-target") => return crate::next::show_target(args, super::admin_cli_runtime_config()),
        Some("__complete") => return crate::next::complete(&args[1..], super::admin_cli_runtime_config()),
        Some(arg) if arg == "--generate-completion" || arg.starts_with("--generate-completion=") => {
            let mut command = vec![OsString::from("completion")];
            if let Some(shell) = arg.strip_prefix("--generate-completion=") {
                command.push(shell.into());
            }
            command.extend_from_slice(&args[1..]);
            return crate::next::query(&command, super::admin_cli_runtime_config());
        }
        _ => {}
    }
    if args.is_empty() || matches!(args[0].to_str(), Some("-h" | "--help" | "help")) {
        println!("{HELP}\n\nObject addresses  {}{ADDRESS_EXAMPLES}", Address::SYNTAX);
        return 0;
    }
    if crate::next::wants_json(args) {
        return crate::next::denied(CliExitCode::USAGE.as_i32(), "Unknown verb. Run 'rocketmq-rs --help'.");
    }
    let message = guidance(args).unwrap_or_else(|| "ERROR  unknown verb. Run 'rocketmq-rs --help'.".to_owned());
    let _ = writeln!(std::io::stderr().lock(), "{message}");
    CliExitCode::USAGE.as_i32()
}

fn guidance(args: &[OsString]) -> Option<String> {
    let first = args.first()?.to_str()?;
    if let Some(message) = flat::unavailable_command(first) {
        return Some(message);
    }

    let root = RocketMQCli::command();
    let next = args.get(1);
    let route = if first.eq_ignore_ascii_case("mqadmin") {
        next.and_then(|value| value.to_str())
            .and_then(|name| flat::command(&root, name))
    } else {
        flat::child(&root, first, next).or_else(|| flat::command(&root, first))
    };

    // Never interpolate an input token. Even a positional value may be secret.
    if let Some((_, name)) = route {
        let mut message = format!(
            "ERROR  {name} is a mqadmin-rs command, not a rocketmq-rs verb.\n\
             Use    rocketmq-rs mqadmin-rs {name} <same options>"
        );
        if let Some((_, form)) = FORMS.iter().find(|(command, _)| *command == name) {
            message.push_str("\nNew    rocketmq-rs ");
            message.push_str(form);
        }
        return Some(message);
    }
    if first.eq_ignore_ascii_case("mqadmin") {
        return Some("ERROR  unknown verb mqadmin.\nUse    rocketmq-rs mqadmin-rs <command> <same options>".into());
    }
    let (domain, _) = domain_commands(&root).find(|(domain, _)| domain.get_name().eq_ignore_ascii_case(first))?;
    let domain = domain.get_name();
    Some(format!(
        "ERROR  {domain} is an admin command group.\n\
         Use    rocketmq-rs mqadmin-rs {domain} <command> <same options>"
    ))
}

// Keyed by canonical leaf name. Compatibility-only commands have no new form.
const FORMS: &[(&str, &str)] = &[
    ("copyAcl", "new acl/<subject> --like <env>:acl/<subject>"),
    ("copyUser", "new user/<user> --like <env>:user/<user>"),
    ("createAcl", "new acl/<subject>"),
    ("createUser", "new user/<user>"),
    ("deleteAcl", "rm acl/<subject>"),
    ("deleteUser", "rm user/<user>"),
    ("getAcl", "get acl/<subject>"),
    ("getUser", "get user/<user>"),
    ("listAcl", "ls acls"),
    ("listUser", "ls users"),
    ("updateAcl", "set acl/<subject>"),
    ("updateUser", "set user/<user>"),
    ("brokerConsumeStats", "ls queues --on broker/<name>"),
    ("brokerStatus", "get broker/<name>"),
    ("cleanExpiredCQ", "run clean-cq broker/<name>"),
    ("cleanUnusedTopic", "run clean-topics broker/<name>"),
    ("deleteExpiredCommitLog", "run clean-log broker/<name>"),
    ("getBrokerConfig", "get broker/<name>/config"),
    ("getBrokerEpoch", "get broker/<name>/epoch"),
    ("getColdDataFlowCtrInfo", "get broker/<name>/cold-flow"),
    (
        "removeColdDataFlowCtrGroupConfig",
        "rm broker/<name>/cold-flow --group <group>",
    ),
    ("resetMasterFlushOffset", "run reset-flush-offset broker/<name>"),
    ("sendMsgStatus", "run send-check broker/<name>"),
    ("switchTimerEngine", "run switch-timer broker/<name>"),
    (
        "updateColdDataFlowCtrGroupConfig",
        "set broker/<name>/cold-flow --group <group>",
    ),
    ("updateBrokerConfig", "set broker/<name>/config"),
    ("setCommitLogReadAheadMode", "set broker/<name>/read-ahead"),
    ("clusterList", "ls brokers"),
    ("clusterRT", "run send-check cluster/<name>"),
    ("consumerConnection", "ls clients --on group/<group>"),
    ("producerConnection", "ls clients --on topic/<name> --role producer"),
    ("consumerStatus", "why group/<group>"),
    ("consumer", "get client/<id>"),
    ("deleteSubGroup", "rm group/<group>"),
    ("getConsumerConfig", "get group/<group>/config"),
    ("setConsumeMode", "set group/<group> mode=pop --topic <name>"),
    ("startMonitoring", "watch groups"),
    ("updateSubGroupList", "new -f groups.yaml"),
    ("updateSubGroup", "new group/<group> or rocketmq-rs set group/<group>"),
    ("consumerProgress", "ls queues --on group/<group>"),
    ("cleanBrokerMetadata", "run clean-metadata controller/<name>"),
    ("electMaster", "run elect broker/<name>"),
    ("getControllerConfig", "get controller/<name>/config"),
    ("getControllerMetaData", "get controller/<name>"),
    ("updateControllerConfig", "set controller/<name>/config"),
    ("exportConfigs", "record cluster/<name> --only config --once"),
    ("exportMetrics", "record cluster/<name> --only metrics --once"),
    ("exportMetadata", "record cluster/<name> --only metadata --once"),
    ("getSyncStateSet", "get broker/<name>/replicas"),
    ("haStatus", "get broker/<name>/replicas"),
    ("getBrokerLiteInfo", "get broker/<name>/lite"),
    ("getLiteClientInfo", "get client/<id>/lite"),
    ("getLiteGroupInfo", "get group/<group>/lite"),
    ("getLiteTopicInfo", "get topic/<name>/lite"),
    ("getParentTopicInfo", "get topic/<name>/lite"),
    ("triggerLiteDispatch", "run lite-dispatch broker/<name>"),
    ("checkMsgSendRT", "run send-check topic/<name>"),
    ("consumeMessage", "tail topic/<name>"),
    ("decodeMessageId", "get msg/<id> --offline"),
    ("printMsg", "tail topic/<name> --from <time> --to <time>"),
    ("printMsgByQueue", "tail queue/<name>@<broker>:<queue>"),
    ("queryMsgById", "get msg/<id>"),
    ("queryMsgByKey", "ls msgs --on topic/<name> --key <key>"),
    ("queryMsgByOffset", "get msg/<name>@<broker>:<queue>#<offset>"),
    ("queryMsgByUniqueKey", "get msg/<unique-id> or rocketmq-rs run deliver"),
    ("queryMsgTraceById", "get msg/<id>/trace"),
    ("sendMessage", "run send topic/<name>"),
    ("addWritePerm", "set broker/<name> writable=true"),
    ("deleteKvConfig", "rm ns/kv/<namespace>/<key>"),
    ("getNamesrvConfig", "get ns/config"),
    ("updateKvConfig", "set ns/kv/<namespace>/<key>"),
    ("updateNamesrvConfig", "set ns/config"),
    ("wipeWritePerm", "set broker/<name> writable=false"),
    ("cloneGroupOffset", "set group/<target> offset=@group/<source>"),
    ("getConsumerStatus", "get client/<id>/offsets"),
    ("resetOffsetByTime", "set group/<group> offset=<time> --topic <name>"),
    (
        "skipAccumulatedMessage",
        "set group/<group> offset=latest --topic <name>",
    ),
    ("producer", "ls clients --on broker/<name> --role producer"),
    ("checkRocksdbCqWriteProgress", "get broker/<name>/cq-progress"),
    ("queryCq", "get queue/<name>@<broker>:<queue>/cq"),
    ("statsAll", "ls topics --cols tps"),
    ("allocateMQ", "get topic/<name>/assignment"),
    ("deleteTopic", "rm topic/<name>"),
    ("remappingStaticTopic", "set topic/<name>/mapping"),
    ("topicClusterList", "get topic/<name>"),
    ("topicList", "ls topics"),
    ("topicRoute", "get topic/<name>/route"),
    ("topicStatus", "ls queues --on topic/<name>"),
    ("updateOrderConf", "set topic/<name>/order"),
    ("updateStaticTopic", "set topic/<name>/mapping"),
    ("updateTopicList", "new -f topics.yaml"),
    ("updateTopicPerm", "set topic/<name> perm=<value>"),
    ("updateTopic", "new topic/<name> or rocketmq-rs set topic/<name>"),
];

#[cfg(test)]
mod tests {
    use std::collections::BTreeSet;

    use super::*;

    #[test]
    fn every_domain_command_has_one_form_or_is_compatibility_only() {
        let root = RocketMQCli::command();
        let mut commands: BTreeSet<_> = domain_commands(&root).map(|(_, leaf)| leaf.get_name()).collect();
        for &(name, form) in FORMS {
            assert!(commands.remove(name), "duplicate or stale migration hint: {name}");
            assert!(!form.is_empty());
        }
        assert_eq!(
            commands,
            BTreeSet::from([
                "capabilities",
                "create-set",
                "dumpCompactionLog",
                "exportMetadataInRocksDB",
                "exportPopRecord",
                "reconcile",
                "resetOffsetByTimeOld",
                "restore-verify",
                "rocksDBConfigToJson",
                "verify-set",
            ])
        );
    }
}

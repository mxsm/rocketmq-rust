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

//! Exercise the shell protocol against a real preview process. Only the
//! NameServer and Broker inventory requests are permitted on the loopback socket.

use std::cell::RefCell;
use std::io::ErrorKind;
use std::process::{Command, Output, Stdio};
use std::time::Duration;

use rocketmq_protocol::protocol::RemotingCommand;
use serde_json::json;
use tokio::net::TcpListener;
use tokio::time::timeout;

#[path = "support/loopback.rs"]
#[expect(dead_code, reason = "the shared command builder targets the other binary")]
mod loopback;

const RS: &str = env!("CARGO_BIN_EXE_rocketmq-rs");

fn command(program: &str, args: &[&str]) -> Command {
    let mut cli = Command::new(program);
    cli.args(args)
        .env("ROCKETMQ_ADMIN_CEILING", "read")
        .env_remove("ROCKETMQ_ADMIN_CONTEXT")
        .env_remove("NAMESRV_ADDR")
        .env_remove("rocketmq.serialize.type")
        .env_remove("ROCKETMQ_SERIALIZE_TYPE")
        .env_remove("ROCKETMQ_ACL_ACCESS_KEY")
        .env_remove("ROCKETMQ_ACL_SECRET_KEY")
        .env_remove("ROCKETMQ_ACL_SECURITY_TOKEN");
    cli
}

fn stdout(output: Output) -> String {
    assert!(output.status.success(), "{output:?}");
    assert!(output.stderr.is_empty(), "{output:?}");
    String::from_utf8(output.stdout).unwrap().replace("\r\n", "\n")
}

#[test]
fn generation_and_invalid_prefixes_never_contact_the_cluster() {
    let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
    listener.set_nonblocking(true).unwrap();
    let offline = |args: &[&str]| {
        let mut cli = command(RS, args);
        cli.env("NAMESRV_ADDR", listener.local_addr().unwrap().to_string());
        let result = stdout(cli.output().unwrap());
        assert_eq!(listener.accept().unwrap_err().kind(), ErrorKind::WouldBlock);
        result
    };
    for shell in ["bash", "powershell"] {
        let text = offline(&["completion", shell]);
        for token in [
            "--where",
            "--at",
            "groups",
            "catalog",
            "lab",
            "--rehearse",
            "refs",
            "why",
            "diff",
            "--from",
            "--to",
            "wait",
            "watch",
            "record",
            "pack",
            "--redact",
            "tail",
            "--limit",
            "--body",
            "--every",
            "--keep",
            "--max-size",
            "--once",
            "--directory",
            "--until",
            "--hold",
            "--rounds",
            "--fail-on",
            "cluster/",
            "msg/",
            "--group",
            "cause",
            "--context-file",
            "rocketmq-rs __complete",
        ] {
            assert!(text.contains(token), "missing {token} in {shell}");
        }
    }
    for args in [
        &["__complete"][..],
        &["__complete", "group/private/config"],
        &["__complete", "broker/private:0"],
        &["__complete", "prod:broker/private/replicas"],
        &["__complete", "cluster/prod"],
        &["__complete", "prod:cluster/prod-a"],
        &["__complete", "cluster/prod", "--at", "flight.rmqrec"],
        &["__complete", "msg/7F00000100002A9F000000000000002A"],
        &["__complete", "east:msg/Orders@broker-a:0#1"],
        &["__complete", "group/ord", "--group", "orders"],
        &["__complete", "topic/private\nvalue"],
        &["__complete", "group/ord", "--where", "private"],
        &["__complete", "group/ord", "--at", "flight.rmqrec"],
        &["__complete", "prod:group/ord", "--context", "other"],
        &["__complete", "topic/ord", "-n", "invalid"],
    ] {
        assert!(offline(args).is_empty());
    }
}

async fn run(listener: &TcpListener, cli: Command, expected: &[i32]) -> String {
    let addr = listener.local_addr().unwrap().to_string();
    let seen = RefCell::new(Vec::new());
    let reply = |request: RemotingCommand| {
        seen.borrow_mut().push(request.code());
        let body = match request.code() {
            106 => json!({
                "clusterAddrTable":{"East":["broker-a"]},
                "brokerAddrTable":{"broker-a":{
                    "cluster":"East","brokerName":"broker-a","brokerAddrs":{"0":addr},"enableActingMaster":false
                }}
            }),
            201 => json!({
                "subscriptionGroupTable":{
                    "orders":{"groupName":"orders","consumeEnable":true},
                    "fresh":{"groupName":"fresh","consumeEnable":false}
                },
                "forbiddenTable":{}, "dataVersion":{"counter":1,"timestamp":1,"stateVersion":0}
            }),
            224 => {
                assert_eq!(request.ext_field("cluster"), Some("East"));
                json!({"topicList":["Orders", "Order|New", "Other", "%RETRY%orders", "Orders"]})
            }
            code => panic!("unexpected completion request {code}"),
        };
        RemotingCommand::create_success_response_command().set_body(serde_json::to_vec(&body).unwrap())
    };
    let mut child = tokio::process::Command::from(cli);
    child.kill_on_drop(true);
    let output = tokio::select! {
        output = child.output() => output.unwrap(),
        _ = loopback::serve(listener, reply) => unreachable!(),
        _ = tokio::time::sleep(Duration::from_secs(10)) => panic!("completion did not finish"),
    };
    let text = stdout(output);
    assert_eq!(seen.into_inner(), expected);
    text
}

#[tokio::test]
async fn one_cluster_inventory_supplies_only_matching_addresses() {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap().to_string();
    for (prefix, text, requests) in [
        ("broker/b", "broker/broker-a\n", &[106][..]),
        ("group/ord", "group/orders\n", &[106, 201]),
        ("group/fre", "group/fresh\n", &[106, 201]),
        ("topic/Ord", "topic/Orders\ntopic/Order|New\n", &[106, 224]),
        ("topic/ord", "", &[106, 224]),
    ] {
        let cli = command(RS, &["__complete", prefix, "-n", &addr, "--cluster", "East"]);
        assert_eq!(run(&listener, cli, requests).await, text);
    }
}

#[cfg(unix)]
#[tokio::test]
async fn a_prefixed_address_selects_the_pinned_broker_and_keeps_the_prefix() {
    use std::io::Write;
    use std::os::unix::fs::OpenOptionsExt;

    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let ns = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let path = std::env::temp_dir().join(format!("rocketmq completion {}.toml", uuid::Uuid::new_v4()));
    let mut file = std::fs::OpenOptions::new()
        .write(true)
        .create_new(true)
        .mode(0o600)
        .open(&path)
        .unwrap();
    write!(
        file,
        r#"[contexts.east]
expected_cluster = "East"
nameserver = "{}"
route_topic = "Orders"
tls = "disabled"
expected_masters = {{ broker-a = "{}" }}
"#,
        ns.local_addr().unwrap(),
        listener.local_addr().unwrap()
    )
    .unwrap();
    drop(file);
    let mut cli = command(RS, &["__complete", "east:group/ord", "--context-file"]);
    cli.arg(&path).env("ROCKETMQ_ADMIN_CONTEXT", "wrong-default");
    let result = run(&listener, cli, &[201]).await;
    std::fs::remove_file(path).unwrap();
    assert_eq!(result, "east:group/orders\n");
}

#[tokio::test]
async fn a_silent_nameserver_has_no_candidates_or_diagnostics() {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let mut cli = command(RS, &["__complete", "group/ord"]);
    cli.env("NAMESRV_ADDR", listener.local_addr().unwrap().to_string());
    let child = tokio::process::Command::from(cli)
        .kill_on_drop(true)
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .spawn()
        .unwrap();
    let (_socket, _) = timeout(Duration::from_secs(3), listener.accept())
        .await
        .unwrap()
        .unwrap();
    // Leave scheduling headroom around 300 ms, well below the normal 2 s RPC.
    let result = timeout(Duration::from_millis(500), child.wait_with_output())
        .await
        .unwrap()
        .unwrap();
    assert!(stdout(result).is_empty());
}

async fn exercise_shell(shell: &str, args: &[&str], expected: &str) {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let mut paths = vec![std::path::Path::new(RS).parent().unwrap().to_path_buf()];
    paths.extend(std::env::split_paths(&std::env::var_os("PATH").unwrap_or_default()));
    let mut cli = command(shell, args);
    cli.env("PATH", std::env::join_paths(paths).unwrap())
        .env("TEST_NS", listener.local_addr().unwrap().to_string())
        .env("POWERSHELL_TELEMETRY_OPTOUT", "1");
    let requests = &[106, 224, 106, 201, 106, 201, 106, 106, 201, 106, 106, 201];
    assert_eq!(run(&listener, cli, requests).await, expected);
}

#[cfg(unix)]
#[tokio::test]
async fn bash_completes_static_choices_and_a_split_endpoint() {
    let script = r#"
        source <(rocketmq-rs completion bash)
        COMP_WORDS=(rocketmq-rs set topic/Orders perm=4 --bro)
        COMP_CWORD=4
        _rocketmq__rs rocketmq-rs --bro perm=4
        [[ ${COMPREPLY[*]} == --broker ]] || exit 1
        COMP_WORDS=(rocketmq-rs set topic/Orders perm=4 --reh)
        _rocketmq__rs rocketmq-rs --reh perm=4
        [[ ${COMPREPLY[*]} == --rehearse ]] || exit 1
        COMP_WORDS=(rocketmq-rs set topic/Orders perm=4 --rehearse --app)
        COMP_CWORD=5
        _rocketmq__rs rocketmq-rs --app --rehearse
        [[ ${COMPREPLY[*]} != *--apply* ]] || exit 1
        COMP_WORDS=(rocketmq-rs ls topics --on la)
        COMP_CWORD=4
        _rocketmq__rs rocketmq-rs la --on
        [[ ${COMPREPLY[*]} == lab: ]] || exit 1
        COMP_WORDS=(rocketmq-rs lab --from prod:topic/Orders --bro)
        _rocketmq__rs rocketmq-rs --bro prod:topic/Orders
        [[ ${COMPREPLY[*]} == --broker ]] || exit 1
        COMP_WORDS=(rocketmq-rs lab --fro)
        COMP_CWORD=2
        _rocketmq__rs rocketmq-rs --fro lab
        [[ ${COMPREPLY[*]} == --from ]] || exit 1
        COMP_WORDS=(rocketmq-rs ls gro)
        COMP_CWORD=2
        _rocketmq__rs rocketmq-rs gro ls
        printf '%s\n' "${COMPREPLY[@]}"
        COMP_WORDS=(rocketmq-rs get -n "${TEST_NS%:*}" : "${TEST_NS#*:}" topic/Ord)
        COMP_CWORD=6
        _rocketmq__rs rocketmq-rs topic/Ord "${TEST_NS#*:}"
        printf '%s\n' "${COMPREPLY[@]}"
        COMP_WORDS=(rocketmq-rs get "-n${TEST_NS%:*}" : "${TEST_NS#*:}" group/ord)
        COMP_CWORD=5
        _rocketmq__rs rocketmq-rs group/ord "${TEST_NS#*:}"
        printf '%s\n' "${COMPREPLY[@]}"
        COMP_WORDS=(rocketmq-rs why -n "$TEST_NS" group/f)
        COMP_CWORD=4
        _rocketmq__rs rocketmq-rs group/f "$TEST_NS"
        printf '%s\n' "${COMPREPLY[@]}"
        COMP_WORDS=(rocketmq-rs why -n "$TEST_NS" broker/b)
        COMP_CWORD=4
        _rocketmq__rs rocketmq-rs broker/b "$TEST_NS"
        printf '%s\n' "${COMPREPLY[@]}"
        COMP_WORDS=(rocketmq-rs why group/orders --at flight.rmqrec --fail-on c)
        COMP_CWORD=6
        _rocketmq__rs rocketmq-rs c --fail-on
        [[ ${COMPREPLY[*]} == cause ]] || exit 1
        for address in broker/broker-a cluster/prod-a msg/7F00000100002A9F000000000000002A; do
            COMP_WORDS=(rocketmq-rs why east : "$address" --to)
            COMP_CWORD=5
            _rocketmq__rs rocketmq-rs --to "$address"
            [[ ${#COMPREPLY[@]} -eq 0 ]] || exit 1
        done
        for verb in why record; do
            COMP_WORDS=(rocketmq-rs "$verb" east : clu)
            COMP_CWORD=4
            _rocketmq__rs rocketmq-rs clu :
            [[ ${COMPREPLY[*]} == cluster/ ]] || exit 1
            COMP_WORDS=(rocketmq-rs "$verb" east : ms)
            _rocketmq__rs rocketmq-rs ms :
            [[ ${COMPREPLY[*]} == msg/ ]] || exit 1
            COMP_WORDS=(rocketmq-rs "$verb" east : msg/Orders@broker-a : '0#1' --gro)
            COMP_CWORD=7
            _rocketmq__rs rocketmq-rs --gro '0#1'
            [[ ${COMPREPLY[*]} == --group ]] || exit 1
            COMP_WORDS=(rocketmq-rs "$verb" group/orders --gro)
            COMP_CWORD=3
            _rocketmq__rs rocketmq-rs --gro group/orders
            [[ ${#COMPREPLY[@]} -eq 0 ]] || exit 1
        done
        COMP_WORDS=(rocketmq-rs record msg/7F00000100002A9F000000000000002A group/orders --gro)
        COMP_CWORD=4
        _rocketmq__rs rocketmq-rs --gro group/orders
        [[ ${COMPREPLY[*]} == --group ]] || exit 1
        COMP_WORDS=(rocketmq-rs record group/orders -o msg/path --gro)
        COMP_CWORD=5
        _rocketmq__rs rocketmq-rs --gro msg/path
        [[ ${#COMPREPLY[@]} -eq 0 ]] || exit 1
        COMP_WORDS=(rocketmq-rs why msg/7F00000100002A9F000000000000002A --at flight.rmqrec --gro)
        COMP_CWORD=5
        _rocketmq__rs rocketmq-rs --gro flight.rmqrec
        [[ ${COMPREPLY[*]} == --group ]] || exit 1
        COMP_WORDS=(rocketmq-rs why cluster/prod-a --at flight.rmqrec --fail-on c)
        COMP_CWORD=6
        _rocketmq__rs rocketmq-rs c --fail-on
        [[ ${COMPREPLY[*]} == cause ]] || exit 1
        COMP_WORDS=(rocketmq-rs why cluster/prod-a --al)
        COMP_CWORD=3
        _rocketmq__rs rocketmq-rs --al cluster/prod-a
        [[ " ${COMPREPLY[*]} " == *" --all "* ]] || exit 1
        COMP_WORDS=(rocketmq-rs why group/orders --to)
        COMP_CWORD=3
        _rocketmq__rs rocketmq-rs --to group/orders
        [[ ${COMPREPLY[*]} == --topic ]] || exit 1
        COMP_WORDS=(rocketmq-rs why broker/broker-a --at flight.rmqrec --fail-on c)
        COMP_CWORD=6
        _rocketmq__rs rocketmq-rs c --fail-on
        printf '%s\n' "${COMPREPLY[@]}"
        COMP_WORDS=(rocketmq-rs diff group/orders --fro)
        COMP_CWORD=3
        _rocketmq__rs rocketmq-rs --fro group/orders
        printf '%s\n' "${COMPREPLY[@]}"
        COMP_WORDS=(rocketmq-rs record pack group/ord --red)
        COMP_CWORD=4
        _rocketmq__rs rocketmq-rs --red group/ord
        printf '%s\n' "${COMPREPLY[@]}"
        COMP_WORDS=(rocketmq-rs tail topic/Orders --lim)
        COMP_CWORD=3
        _rocketmq__rs rocketmq-rs --lim topic/Orders
        printf '%s\n' "${COMPREPLY[@]}"
        COMP_WORDS=(rocketmq-rs wait -n "$TEST_NS" group/ord)
        COMP_CWORD=4
        _rocketmq__rs rocketmq-rs group/ord "$TEST_NS"
        printf '%s\n' "${COMPREPLY[@]}"
        COMP_WORDS=(rocketmq-rs watch -n "$TEST_NS" broker/b)
        COMP_CWORD=4
        _rocketmq__rs rocketmq-rs broker/b "$TEST_NS"
        printf '%s\n' "${COMPREPLY[@]}"
        COMP_WORDS=(rocketmq-rs watch lag --rou)
        COMP_CWORD=3
        _rocketmq__rs rocketmq-rs --rou lag
        printf '%s\n' "${COMPREPLY[@]}"
        COMP_WORDS=(rocketmq-rs record -n "$TEST_NS" -o east:group/path topic/Orders group/ord)
        COMP_CWORD=7
        _rocketmq__rs rocketmq-rs group/ord topic/Orders
        printf '%s\n' "${COMPREPLY[@]}"
        for flag in -o --directory --every --keep --max-size; do
            COMP_WORDS=(rocketmq-rs record group/orders -n "$TEST_NS" "$flag" group/ord)
            COMP_CWORD=6
            _rocketmq_rs_online && exit 1
        done
        COMP_WORDS=(rocketmq-rs record group/orders --directory = east : group/ord)
        COMP_CWORD=7
        _rocketmq_rs_online && exit 1
        COMP_WORDS=(rocketmq-rs record group/orders --directory=east:group/ord)
        COMP_CWORD=3
        _rocketmq_rs_online && exit 1
        COMP_WORDS=(rocketmq-rs record -n "$TEST_NS" east : topic/Orders group/ord)
        COMP_CWORD=7
        COMPREPLY=()
        _rocketmq_rs_online
        [[ ${#COMPREPLY[@]} -eq 0 ]] || exit 1
        COMP_WORDS=(rocketmq-rs wait -n "$TEST_NS" --until group/ord)
        COMP_CWORD=5
        _rocketmq_rs_online && exit 1
        COMP_WORDS=(rocketmq-rs watch lag -n "$TEST_NS" group/ord)
        COMP_CWORD=5
        _rocketmq_rs_online && exit 1
        # Replay never asks a configured live target for completion, even
        # while completing a path or editing an address before the option.
        export NAMESRV_ADDR="$TEST_NS"
        COMP_WORDS=(rocketmq-rs record cluster/prod-a --cluster Prod-a group/ord)
        COMP_CWORD=5
        COMPREPLY=()
        _rocketmq_rs_online
        [[ ${#COMPREPLY[@]} -eq 0 ]] || exit 1
        for verb in why record; do
            COMP_WORDS=(rocketmq-rs "$verb" cluster/prod)
            COMP_CWORD=2
            _rocketmq_rs_online && exit 1
            COMP_WORDS=(rocketmq-rs "$verb" msg/7F00)
            _rocketmq_rs_online && exit 1
            COMP_WORDS=(rocketmq-rs "$verb" msg/7F00 --group group/ord)
            COMP_CWORD=4
            _rocketmq_rs_online && exit 1
            COMP_WORDS=(rocketmq-rs "$verb" msg/7F00 --group = east : group/ord)
            COMP_CWORD=7
            _rocketmq_rs_online && exit 1
            COMP_WORDS=(rocketmq-rs "$verb" msg/7F00 --group=east:group/ord)
            COMP_CWORD=3
            _rocketmq_rs_online && exit 1
        done
        COMP_WORDS=(rocketmq-rs why msg/7F00 --group orders --at broker/b)
        COMP_CWORD=6
        _rocketmq_rs_online && exit 1
        COMP_WORDS=(rocketmq-rs why east : cluster/prod --at=flight.rmqrec)
        COMP_CWORD=4
        _rocketmq_rs_online && exit 1
        COMP_WORDS=(rocketmq-rs why cluster/prod-a --at broker/b)
        COMP_CWORD=4
        _rocketmq_rs_online && exit 1
        COMP_WORDS=(rocketmq-rs why east : broker/b --at=flight.rmqrec)
        COMP_CWORD=4
        _rocketmq_rs_online && exit 1
        COMP_WORDS=(rocketmq-rs why --at flight.rmqrec broker/b)
        COMP_CWORD=4
        _rocketmq_rs_online && exit 1
        COMP_WORDS=(rocketmq-rs why --topic Orders broker/b)
        COMP_CWORD=4
        _rocketmq_rs_online && exit 1
        COMP_WORDS=(rocketmq-rs why topic/Ord)
        COMP_CWORD=2
        _rocketmq_rs_online && exit 1
        COMP_WORDS=(rocketmq-rs record pack group/ord)
        COMP_CWORD=3
        _rocketmq_rs_online && exit 1
        COMP_WORDS=(rocketmq-rs record '"pack"' topic/path)
        COMP_CWORD=3
        _rocketmq_rs_online && exit 1
        COMP_WORDS=(rocketmq-rs record pack flight.rmqrec --from group/ord)
        COMP_CWORD=5
        _rocketmq_rs_online && exit 1
        COMP_WORDS=(rocketmq-rs tail topic/Orders --from group/ord)
        COMP_CWORD=4
        _rocketmq_rs_online && exit 1
        for verb in get refs why; do
            COMP_WORDS=(rocketmq-rs "$verb" --at flight.rmqrec group/ord)
            COMP_CWORD=4
            _rocketmq_rs_online && exit 1
            COMP_WORDS=(rocketmq-rs "$verb" group/ord --at=flight.rmqrec@-10m)
            COMP_CWORD=2
            _rocketmq_rs_online && exit 1
        done
        COMP_WORDS=(rocketmq-rs ls queues --at = flight.rmqrec@10 : 42 --on group/ord)
        COMP_CWORD=9
        _rocketmq_rs_online && exit 1
        COMP_WORDS=(rocketmq-rs diff --from flight.rmqrec --to context:west group/ord)
        COMP_CWORD=6
        _rocketmq_rs_online && exit 1
        COMP_WORDS=(rocketmq-rs diff topic/Orders --from group/ord)
        COMP_CWORD=4
        _rocketmq_rs_online && exit 1
        COMP_WORDS=(rocketmq-rs why group/orders --at group/ord)
        COMP_CWORD=4
        _rocketmq_rs_online && exit 1
        COMP_WORDS=(rocketmq-rs get '"--at=flight.rmqrec"' group/ord)
        COMP_CWORD=3
        _rocketmq_rs_online && exit 1
        exit 0
    "#;
    exercise_shell(
        "bash",
        &["--noprofile", "--norc", "-c", script],
        "groups\ntopic/Orders\ntopic/Order\\|New\ngroup/orders\ngroup/fresh\nbroker/broker-a\ncause\n--from\n--redact\n--limit\ngroup/orders\nbroker/broker-a\n--rounds\ngroup/orders\n",
    )
    .await;
}

#[tokio::test]
async fn powershell_completes_static_choices_and_quoted_addresses_when_installed() {
    let script = r#"
        $ErrorActionPreference = 'Stop'
        . ([scriptblock]::Create((rocketmq-rs completion powershell | Out-String)))
        $line = 'rocketmq-rs set topic/Orders perm=4 --bro'
        if ((TabExpansion2 $line $line.Length).CompletionMatches.CompletionText -cne '--broker') {
            throw 'Missing the Broker selector for set'
        }
        $line = 'rocketmq-rs set topic/Orders perm=4 --reh'
        if ((TabExpansion2 $line $line.Length).CompletionMatches.CompletionText -cnotcontains '--rehearse') {
            throw 'Missing set rehearsal'
        }
        $line = 'rocketmq-rs set topic/Orders perm=4 --rehearse --app'
        if ((TabExpansion2 $line $line.Length).CompletionMatches.CompletionText -ccontains '--apply') {
            throw 'Unexpected live write flag in a rehearsal'
        }
        $line = 'rocketmq-rs ls topics --on la'
        if ((TabExpansion2 $line $line.Length).CompletionMatches.CompletionText -cnotcontains 'lab:') {
            throw 'Missing local lab context'
        }
        $line = 'rocketmq-rs lab --from prod:topic/Orders --bro'
        if ((TabExpansion2 $line $line.Length).CompletionMatches.CompletionText -cnotcontains '--broker') {
            throw 'Missing the source Broker selector for lab'
        }
        foreach ($line in 'rocketmq-rs ls gro','rocketmq-rs ls groups --output j',
                "rocketmq-rs refs -n $env:TEST_NS topic/Ord","rocketmq-rs ls clients -n$env:TEST_NS --on group/ord",
                "rocketmq-rs why -n $env:TEST_NS group/f","rocketmq-rs why -n $env:TEST_NS broker/b",
                'rocketmq-rs why broker/broker-a --at flight.rmqrec --fail-on c',
                'rocketmq-rs diff group/orders --fro',
                'rocketmq-rs record pack group/ord --red','rocketmq-rs tail topic/Orders --lim',
                "rocketmq-rs wait -n $env:TEST_NS group/ord","rocketmq-rs watch -n $env:TEST_NS broker/b",
                'rocketmq-rs watch lag --rou',"rocketmq-rs record -n $env:TEST_NS -o east:group/path topic/Orders group/ord") {
            (TabExpansion2 $line $line.Length).CompletionMatches.CompletionText
        }
        $line = 'rocketmq-rs why group/orders --at flight.rmqrec --fail-on c'
        if ((TabExpansion2 $line $line.Length).CompletionMatches.CompletionText -cne 'cause') {
            throw 'Group replay lost the static failure condition'
        }
        foreach ($line in 'rocketmq-rs why east:broker/broker-a --to','rocketmq-rs why east:cluster/prod-a --to',
                'rocketmq-rs why msg/7F00000100002A9F000000000000002A --to') {
            if ((TabExpansion2 $line $line.Length).CompletionMatches.CompletionText -ccontains '--topic') {
                throw "A group-only option was advertised for $line"
            }
        }
        foreach ($verb in 'why','record') {
            $line = "rocketmq-rs $verb east:clu"
            if ((TabExpansion2 $line $line.Length).CompletionMatches.CompletionText -cne 'east:cluster/') {
                throw "Missing static cluster prefix for $verb"
            }
            $line = "rocketmq-rs $verb east:ms"
            if ((TabExpansion2 $line $line.Length).CompletionMatches.CompletionText -cne 'east:msg/') {
                throw "Missing static message prefix for $verb"
            }
            $line = "rocketmq-rs $verb 'east:msg/Orders@broker-a:0#1' --gro"
            if ((TabExpansion2 $line $line.Length).CompletionMatches.CompletionText -cne '--group') {
                throw "Missing --group for $verb"
            }
        }
        foreach ($line in 'rocketmq-rs why group/orders --gro','rocketmq-rs why broker/broker-a --gro',
                'rocketmq-rs why cluster/prod-a --gro','rocketmq-rs record group/orders -o msg/path --gro') {
            if ((TabExpansion2 $line $line.Length).CompletionMatches.CompletionText -ccontains '--group') {
                throw "Unexpected --group for $line"
            }
        }
        foreach ($line in 'rocketmq-rs record msg/7F00000100002A9F000000000000002A group/orders --gro',
                'rocketmq-rs why msg/7F00000100002A9F000000000000002A --at flight.rmqrec --gro') {
            if ((TabExpansion2 $line $line.Length).CompletionMatches.CompletionText -cne '--group') {
                throw "Missing --group for $line"
            }
        }
        $line = 'rocketmq-rs why cluster/prod-a --at flight.rmqrec --fail-on c'
        if ((TabExpansion2 $line $line.Length).CompletionMatches.CompletionText -cne 'cause') {
            throw 'Cluster replay lost the static failure condition'
        }
        $line = 'rocketmq-rs why cluster/prod-a --al'
        if ((TabExpansion2 $line $line.Length).CompletionMatches.CompletionText -cnotcontains '--all') {
            throw 'Cluster diagnosis lost --all'
        }
        $line = 'rocketmq-rs why group/orders --to'
        if ((TabExpansion2 $line $line.Length).CompletionMatches.CompletionText -cne '--topic') {
            throw 'Group diagnosis lost its topic filter'
        }
        # Probe the completer separately from the restricted broker name parser.
        $script:lookups = 0
        function rocketmq-rs {
            $script:lookups++
            if ($args[1] -cin 'topic/NoMatch','group/') { return }
            if ($args[1] -ceq 'east:group/ord') { return 'east:group/orders' }
            if ($args[1] -ceq 'east:group/pro' -and $args[2] -ceq '--cluster=prod-a') { return 'east:group/process' }
            'broker/quote' + [char]0x201a + [char]0x201b
        }
        $line = 'rocketmq-rs record east:topic/Orders group/ord'
        if ((TabExpansion2 $line $line.Length).CompletionMatches.CompletionText -cne 'group/orders') {
            throw 'Recording completion used the wrong context'
        }
        $line = 'rocketmq-rs record east:cluster/prod-a group/pro'
        if ((TabExpansion2 $line $line.Length).CompletionMatches.CompletionText -cne 'group/process') {
            throw 'Recording completion lost the cluster or context'
        }
        $line = 'rocketmq-rs get broker/quote'
        $text = (TabExpansion2 $line $line.Length).CompletionMatches.CompletionText
        if ($text -cne ("'broker/quote" + [char]0x201a + [char]0x201a + [char]0x201b + [char]0x201b + "'")) {
            throw 'Unescaped quote in broker name'
        }
        $before = $script:lookups
        foreach ($line in 'rocketmq-rs get --at flight.rmqrec group/ord',
                'rocketmq-rs refs --at=flight.rmqrec@-10m topic/Ord',
                'rocketmq-rs get "--at=flight.rmqrec" group/ord',
                'rocketmq-rs diff --from flight.rmqrec --to context:west group/ord',
                'rocketmq-rs diff topic/Orders --from group/ord',
                'rocketmq-rs record pack group/ord',
                'rocketmq-rs record "pack" topic/path',
                'rocketmq-rs record pack flight.rmqrec --from group/ord',
                'rocketmq-rs tail topic/Orders --from group/ord',
                'rocketmq-rs why group/orders --at group/ord',
                'rocketmq-rs why --at flight.rmqrec broker/b',
                'rocketmq-rs why cluster/prod',
                'rocketmq-rs record east:cluster/prod',
                'rocketmq-rs record cluster/prod-a --cluster=Prod-a group/pro',
                'rocketmq-rs why cluster/prod-a --at broker/b',
                'rocketmq-rs why --at flight.rmqrec cluster/prod',
                'rocketmq-rs why msg/7F00',
                'rocketmq-rs why msg/7F00 --group group/ord',
                'rocketmq-rs record msg/7F00 --group group/ord',
                'rocketmq-rs why msg/7F00 --group=east:group/ord',
                'rocketmq-rs record msg/7F00 --group=east:group/ord',
                'rocketmq-rs why msg/7F00 --group orders --at broker/b',
                'rocketmq-rs why --topic=Orders broker/b',
                'rocketmq-rs why topic/Ord',
                'rocketmq-rs ls queues --at flight.rmqrec@10:42 --on group/ord') {
            $null = TabExpansion2 $line $line.Length
        }
        $line = 'rocketmq-rs why group/ord --at flight.rmqrec'
        $null = TabExpansion2 $line $line.IndexOf(' --at')
        $line = 'rocketmq-rs why east:broker/b --at=flight.rmqrec'
        $null = TabExpansion2 $line $line.IndexOf(' --at')
        $line = 'rocketmq-rs why east:cluster/prod --at=flight.rmqrec'
        $null = TabExpansion2 $line $line.IndexOf(' --at')
        if ($script:lookups -ne $before) { throw 'Replay completion attempted a live lookup' }
        $emptyCases = @(
            'rocketmq-rs get topic/NoMatch'
            'rocketmq-rs refs -n $env:TEST_NS topic/Ord'
            'rocketmq-rs get east:client/id --on west:group/ord'
            'rocketmq-rs wait --until group/ord'
            'rocketmq-rs record group/orders -o group/ord'
            'rocketmq-rs record group/orders -oeast:group/ord'
            'rocketmq-rs record group/orders --directory east:topic/ord'
            'rocketmq-rs record group/orders --every group/ord'
            'rocketmq-rs record group/orders --keep group/ord'
            'rocketmq-rs record group/orders --max-size group/ord'
            'rocketmq-rs record east:topic/Orders west:group/ord'
            'rocketmq-rs watch lag group/ord'
            # With an empty word, filename fallback would list the working directory.
            if ($PSVersionTable.PSVersion -ge [version]'7.7') { 'rocketmq-rs ls clients --on ' }
        )
        foreach ($line in $emptyCases) {
            if ((TabExpansion2 $line $line.Length).CompletionMatches.Count -ne 0) {
                throw "Unexpected completion for $line"
            }
        }
    "#;
    let args = ["-NoProfile", "-NonInteractive", "-Command"];
    if command("pwsh", &args)
        .arg("exit")
        .output()
        .is_err_and(|error| error.kind() == ErrorKind::NotFound)
    {
        return;
    }
    exercise_shell(
        "pwsh",
        &[args[0], args[1], args[2], script],
        "groups\njson\ntopic/Orders\n'topic/Order|New'\ngroup/orders\ngroup/fresh\nbroker/broker-a\ncause\n--from\n--redact\n--limit\ngroup/orders\nbroker/broker-a\n--rounds\ngroup/orders\n",
    )
    .await;
}

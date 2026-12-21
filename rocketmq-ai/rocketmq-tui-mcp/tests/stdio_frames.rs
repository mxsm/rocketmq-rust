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

//! Verify the raw pipe as well as the SDK client's interpretation of it.

use std::process::Stdio;
use std::time::Duration;

use rocketmq_tui_protocol::{Connection, Permission, Reply, Request, Response, MCP_PROTOCOL_VERSION};
use rocketmq_tui_transport::Listener;
use serde_json::{json, Value};
use tokio::io::{AsyncBufReadExt, AsyncWriteExt, BufReader};
use tokio::process::{Child, Command};
use tokio::time::timeout;

const ADAPTER: &str = env!("CARGO_BIN_EXE_rocketmq-tui-mcp");

fn adapter() -> Child {
    Command::new(ADAPTER)
        .arg("--stdio")
        .stdin(Stdio::piped())
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .kill_on_drop(true)
        .spawn()
        .unwrap()
}

fn initialization() -> [Value; 2] {
    [
        json!({"jsonrpc":"2.0","id":1,"method":"initialize","params":{
            "protocolVersion":MCP_PROTOCOL_VERSION, "capabilities":{},
            "clientInfo":{"name":"pipe-test","version":"1"}
        }}),
        json!({"jsonrpc":"2.0","method":"notifications/initialized"}),
    ]
}

#[tokio::test]
async fn stdout_contains_only_json_rpc_and_invalid_input_is_not_echoed() {
    timeout(Duration::from_secs(15), async {
        let mut child = adapter();
        let mut input = child.stdin.take().unwrap();
        let mut lines = BufReader::new(child.stdout.take().unwrap()).lines();

        let [start, ready] = initialization();
        let frames = [
            start,
            ready,
            json!({"jsonrpc":"2.0","id":2,"method":"tools/call","params":{
                "name":"tui_connect","arguments":{"session_id":"do-not-echo"}
            }}),
            json!({"jsonrpc":"2.0","id":3,"method":"tools/call","params":{"name":"do-not-echo"}}),
        ];
        for frame in frames {
            input.write_all(format!("{frame}\n").as_bytes()).await.unwrap();
            if frame.get("id").is_none() {
                continue;
            }
            let line = lines.next_line().await.unwrap().unwrap();
            assert!(!line.contains("do-not-echo"));
            let response: Value = serde_json::from_str(&line).unwrap();
            assert_eq!(response["jsonrpc"], "2.0");
            assert_eq!(response["id"], frame["id"]);
            match response["id"].as_u64().unwrap() {
                1 => assert_eq!(response["result"]["protocolVersion"], MCP_PROTOCOL_VERSION),
                2 => {
                    assert_eq!(response["result"]["isError"], true);
                    assert_eq!(
                        response["result"]["structuredContent"],
                        json!({"code":"INVALID_ARGUMENT"})
                    );
                }
                3 => assert_eq!(response["error"]["code"], -32602),
                _ => unreachable!(),
            }
        }
        drop(input);
        assert!(lines.next_line().await.unwrap().is_none());
        let output = child.wait_with_output().await.unwrap();
        assert!(output.status.success());
        assert!(output.stderr.is_empty());
    })
    .await
    .unwrap();
}

#[tokio::test]
async fn host_exit_with_an_unanswered_execute_drains_the_adapter_and_closes_ipc() {
    timeout(Duration::from_secs(20), async {
        let listener = Listener::bind("stdio-host-exit").unwrap();
        listener.set_pairable(true).unwrap();
        let id = &listener.info().session_id;
        let mut child = adapter();
        let mut input = child.stdin.take().unwrap();
        let mut lines = BufReader::new(child.stdout.take().unwrap()).lines();
        let [start, ready] = initialization();
        input.write_all(format!("{start}\n").as_bytes()).await.unwrap();
        let line = lines.next_line().await.unwrap().unwrap();
        assert_eq!(serde_json::from_str::<Value>(&line).unwrap()["id"], 1);
        let connect = json!({"jsonrpc":"2.0","id":2,"method":"tools/call","params":{
            "name":"tui_connect","arguments":{"session_id":id}
        }});
        input
            .write_all(format!("{ready}\n{connect}\n").as_bytes())
            .await
            .unwrap();
        let mut window = listener.accept().await.unwrap().handshake().await.unwrap();
        let request = window.receive().await.unwrap();
        assert!(matches!(request.request, Request::TuiConnect(c) if c.session_id == *id));
        window
            .send(&Response {
                call_id: request.call_id,
                reply: Reply::TuiConnect(Connection::Paired {
                    context: "test".into(),
                    permission: Permission::QueryOnly,
                    expires_in_ms: 60000,
                }),
            })
            .await
            .unwrap();
        let line = lines.next_line().await.unwrap().unwrap();
        assert_eq!(
            serde_json::from_str::<Value>(&line).unwrap()["result"]["structuredContent"]["status"],
            "paired"
        );
        let execute = json!({"jsonrpc":"2.0","id":3,"method":"tools/call","params":{
            "name":"tui_execute","arguments":{
                "session_id":id,"request_key":"do-not-log","command":"cluster.list","wait_ms":20000,"params":{}
            }
        }});
        input.write_all(format!("{execute}\n").as_bytes()).await.unwrap();
        assert!(matches!(
            window.receive().await.unwrap().request,
            Request::TuiExecute(_)
        ));

        // The host vanishes without a cancellation or a protocol shutdown.
        // The adapter must release the selected window without replaying the call.
        drop(lines);
        drop(input);
        let (exit, next) = tokio::join!(child.wait_with_output(), window.receive());
        let exit = exit.unwrap();
        assert!(exit.status.success());
        assert!(exit.stderr.is_empty());
        assert!(next.is_err());
    })
    .await
    .expect("adapter survived host EOF");
}

#[tokio::test]
async fn startup_diagnostics_stay_on_stderr() {
    for (arg, ok) in [("--help", true), ("--do-not-echo", false)] {
        let output = Command::new(ADAPTER).arg(arg).output().await.unwrap();
        assert_eq!(output.status.success(), ok);
        assert!(output.stdout.is_empty());
        assert_eq!(
            String::from_utf8(output.stderr).unwrap().trim(),
            "Usage: rocketmq-tui-mcp --stdio"
        );
    }
}

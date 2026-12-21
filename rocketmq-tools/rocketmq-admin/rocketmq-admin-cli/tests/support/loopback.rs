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

//! A CLI process and loopback RPC listener scoped to the same test.

use bytes::BytesMut;
use futures::stream::{FuturesUnordered, StreamExt};
use rocketmq_protocol::protocol::{EncodedFrame, RemotingCommand};
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::TcpListener;
use tokio::process::Command;

pub(crate) fn command(args: &[&str], nameserver: &str) -> Command {
    let mut command = Command::new(env!("CARGO_BIN_EXE_rocketmq-admin-cli"));
    command
        .kill_on_drop(true)
        .args(args)
        .env("NAMESRV_ADDR", nameserver)
        .env_remove("rocketmq.namesrv.addr")
        .env_remove("rocketmq.rocketmq-namesrv.addr")
        .env_remove("ROCKETMQ_ACL_ACCESS_KEY")
        .env_remove("ROCKETMQ_ACL_SECRET_KEY")
        .env_remove("ROCKETMQ_ACL_SECURITY_TOKEN")
        .env_remove("rocketmq.serialize.type")
        .env_remove("ROCKETMQ_SERIALIZE_TYPE");
    command
}

pub(crate) async fn serve(listener: &TcpListener, respond: impl Fn(RemotingCommand) -> RemotingCommand) {
    let respond = &respond;
    let mut sockets = FuturesUnordered::new();
    loop {
        tokio::select! {
            accepted = listener.accept() => {
                let (mut stream, _) = accepted.unwrap();
                sockets.push(async move {
                    let mut input = BytesMut::new();
                    while stream.read_buf(&mut input).await.unwrap() != 0 {
                        while let Some(request) = RemotingCommand::decode_with_max_frame_bytes(&mut input, 64 * 1024).unwrap() {
                            let opaque = request.opaque();
                            let reply = respond(request).set_opaque(opaque).set_remark("sensitive-remote-detail");
                            stream.write_all(&EncodedFrame::from_command(reply).unwrap().into_bytes()).await.unwrap();
                        }
                    }
                });
            }
            _ = sockets.next(), if !sockets.is_empty() => {}
        }
    }
}

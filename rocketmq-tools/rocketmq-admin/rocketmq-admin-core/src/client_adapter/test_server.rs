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

//! Scoped remoting server for loopback tests of the production admin client.

use std::cell::RefCell;

use bytes::BytesMut;
use rocketmq_protocol::protocol::{EncodedFrame, RemotingCommand};
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::TcpListener;

pub(crate) async fn serve(listener: &TcpListener, mut respond: impl FnMut(&RemotingCommand) -> RemotingCommand) {
    serve_optional(listener, |command| Some(respond(command))).await;
}

/// Returning None simulates a lost reply while the peer stays connected.
pub(crate) async fn serve_optional(
    listener: &TcpListener,
    mut respond: impl FnMut(&RemotingCommand) -> Option<RemotingCommand>,
) {
    serve_frames(listener, |command| {
        let response = respond(command)?
            .set_opaque(command.opaque())
            .set_remark("remote-secret-marker");
        Some(EncodedFrame::from_command(response).unwrap().into_bytes())
    })
    .await
}

/// Exercise transport rejection paths that cannot be encoded as a valid command.
pub(crate) async fn serve_frames(
    listener: &TcpListener,
    respond: impl FnMut(&RemotingCommand) -> Option<bytes::Bytes>,
) {
    use futures::stream::{FuturesUnordered, StreamExt};
    // The SDK may connect an idle channel before opening the request channel.
    // Scope both connections to this future, including when the test is cancelled.
    let responder = &RefCell::new(respond);
    let mut sockets = FuturesUnordered::new();
    loop {
        tokio::select! {
            accepted = listener.accept() => {
                assert!(sockets.len() < 4);
                let (mut stream, _) = accepted.unwrap();
                sockets.push(async move {
                    let mut input = BytesMut::new();
                    while stream.read_buf(&mut input).await.unwrap() != 0 {
                        while let Some(command) = RemotingCommand::decode_with_max_frame_bytes(&mut input, 64 * 1024).unwrap() {
                            let Some(response) = responder.borrow_mut()(&command) else {continue};
                            stream.write_all(&response).await.unwrap();
                        }
                    }
                });
            }
            _ = sockets.next(), if !sockets.is_empty() => {}
        }
    }
}

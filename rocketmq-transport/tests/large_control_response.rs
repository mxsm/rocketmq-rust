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

use std::sync::Arc;
use std::time::Duration;

use bytes::Bytes;
use bytes::BytesMut;
use rocketmq_protocol::code::request_code::RequestCode;
use rocketmq_protocol::code::response_code::ResponseCode;
use rocketmq_protocol::protocol::remoting_command::RemotingCommand;
use rocketmq_protocol::protocol::EncodedFrame;
use rocketmq_runtime::RuntimeContext;
use rocketmq_transport::api::RemotingRequest;
use rocketmq_transport::api::RemotingResponse;
use rocketmq_transport::api::RequestProcessor;
use rocketmq_transport::api::ResponseAction;
use rocketmq_transport::api::ServerConfig;
use rocketmq_transport::api::TransportServer;
use tokio::io::AsyncReadExt;
use tokio::io::AsyncWriteExt;
use tokio::net::TcpStream;
use tokio::sync::oneshot;

const BODY_BYTES: usize = 2 * 1024 * 1024;

#[derive(Clone)]
struct ClusterInfoProcessor;

impl RequestProcessor for ClusterInfoProcessor {
    async fn process(&mut self, request: &mut RemotingRequest) -> Result<ResponseAction, rocketmq_error::SharedError> {
        assert_eq!(request.command().code(), RequestCode::GetBrokerClusterInfo.to_i32());
        let marker = u8::try_from(request.command().opaque()).unwrap();
        let head = RemotingCommand::create_response_command_with_code(ResponseCode::Success);
        let response = RemotingResponse::bytes(head, Bytes::from(vec![marker; BODY_BYTES])).unwrap();
        Ok(ResponseAction::Reply(response))
    }
}

async fn request(socket: &mut TcpStream, marker: u8) {
    let request = RemotingCommand::create_remoting_command(RequestCode::GetBrokerClusterInfo).set_opaque(marker.into());
    let wire = EncodedFrame::from_command(request).unwrap().into_bytes();
    socket.write_all(&wire).await.unwrap();
}

async fn check_response(socket: &mut TcpStream, buffer: &mut BytesMut, marker: u8) {
    let response = loop {
        if let Some(response) = RemotingCommand::decode(buffer).unwrap() {
            break response;
        }
        assert_ne!(
            socket.read_buf(buffer).await.unwrap(),
            0,
            "EOF before the full response"
        );
    };
    assert!(response.is_response_type());
    assert_eq!(response.code(), ResponseCode::Success.to_i32());
    assert_eq!(response.opaque(), i32::from(marker));
    let body = response.body().expect("cluster info response body");
    assert_eq!(body.len(), BODY_BYTES);
    assert!(body.iter().all(|&byte| byte == marker), "incorrect response body");
}

#[tokio::test]
async fn oversized_control_responses_share_one_tcp_connection() {
    let runtime = RuntimeContext::from_current("large-control-response-test");
    let server = TransportServer::new(
        Arc::new(ServerConfig {
            bind_address: "127.0.0.1".to_owned(),
            listen_port: 0,
            ..ServerConfig::default()
        }),
        runtime.service_context("server"),
        ClusterInfoProcessor,
    );
    let (started, address) = oneshot::channel();
    let (stop, shutdown) = oneshot::channel();
    let serve = server.try_run_with_shutdown_report_and_startup(shutdown, started);
    let exercise = async {
        let mut socket = TcpStream::connect(address.await.unwrap().unwrap()).await.unwrap();
        let mut buffer = BytesMut::new();

        request(&mut socket, 1).await;
        check_response(&mut socket, &mut buffer, 1).await;

        request(&mut socket, 2).await;
        // The first byte proves the writer dequeued this oversized frame and released its
        // queue budget. Send the next request before reading the rest of the preceding reply.
        buffer.extend_from_slice(&[socket.read_u8().await.unwrap()]);
        request(&mut socket, 3).await;
        check_response(&mut socket, &mut buffer, 2).await;
        check_response(&mut socket, &mut buffer, 3).await;

        drop(socket);
        stop.send(()).unwrap();
    };
    let (report, ()) = tokio::time::timeout(Duration::from_secs(10), async { tokio::join!(serve, exercise) })
        .await
        .expect("oversized Control responses and server shutdown must finish");
    report.unwrap().assert_no_task_leak().unwrap();
}

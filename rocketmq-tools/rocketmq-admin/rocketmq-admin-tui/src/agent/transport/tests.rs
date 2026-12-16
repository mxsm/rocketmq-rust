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

use rocketmq_tui_protocol::{Call, ClusterListParams, Execute, Request};
use rocketmq_tui_transport::{discover, Target};

use super::*;
use crate::admin_facade::test_client_runtime;

#[tokio::test]
async fn a_verified_handshake_cannot_execute_and_ui_failure_drains_all_peers() {
    let runtime = test_client_runtime();
    let alias = format!("test-transport-{}", std::process::id());
    let mut connections = Vec::new();
    let mut instance = None;
    let result = with_session(Some(&alias), Some("east"), runtime.service_context(), |_| async {
        let info = discover()?.into_iter().find(|s| s.alias == alias).unwrap();
        assert!(info.pairable);
        let target = Target::select(&info.session_id)?;
        instance = Some(info.session_id.clone());
        let idle = target.connect().await?;
        let mut active = target.connect().await?;
        active
            .send(&Call {
                call_id: 82,
                request: Request::TuiExecute(Execute::ClusterList {
                    session_id: info.session_id,
                    request_key: "test".to_owned().try_into().unwrap(),
                    params: ClusterListParams::default(),
                    wait_ms: Default::default(),
                }),
            })
            .await?;
        let response = active.receive().await?;
        assert_eq!(response.call_id, 82);
        assert_eq!(
            response.reply,
            Reply::Error(Failure {
                code: ErrorCode::NotPaired,
                retry_after_ms: None
            })
        );
        connections.extend([idle, active]);
        Err(io::Error::other("terminal failed"))
    })
    .await;
    assert_eq!(result.unwrap_err().to_string(), "terminal failed");
    let id = instance.unwrap();
    assert!(!discover().unwrap().iter().any(|s| s.session_id == id));
    assert!(Target::select(&id).is_err());
    for mut peer in connections {
        assert!(tokio::time::timeout(Duration::from_secs(2), peer.receive())
            .await
            .unwrap()
            .is_err());
    }
    assert!(runtime.shutdown().await.is_healthy());
}

#[tokio::test]
async fn no_session_runs_the_ui_without_a_transport_component() {
    let runtime = test_client_runtime();
    let parent = runtime.service_context();
    let children = parent.task_group().component_count();
    with_session(None, None, parent, |_| async {
        assert_eq!(parent.task_group().component_count(), children);
        Ok::<_, io::Error>(())
    })
    .await
    .unwrap();
    assert!(runtime.shutdown().await.is_healthy());
}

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

use std::fs;
use std::io::Read;
use std::io::Seek;

use cheetah_string::CheetahString;
use rocketmq_auth::cal_signature;
use rocketmq_auth::AuthConfig;
use rocketmq_auth::AuthRuntimeBuilder;
use rocketmq_auth::RemotingAuthContext;
use rocketmq_protocol::code::request_code::RequestCode;
use rocketmq_protocol::protocol::remoting_command::RemotingCommand;
use rocketmq_runtime::RuntimeContext;
use tempfile::TempDir;

#[tokio::test]
async fn acl_import_and_admin_authentication_logs_do_not_disclose_credentials() {
    let mut log = tempfile::tempfile().unwrap();
    let subscriber = tracing_subscriber::fmt()
        .with_writer(log.try_clone().unwrap())
        .without_time()
        .with_ansi(false)
        .with_max_level(tracing::Level::DEBUG)
        .finish();
    // Capture events from worker threads as well. This test has its own process.
    tracing::subscriber::set_global_default(subscriber).unwrap();
    let temp = TempDir::new().unwrap();
    let acl_file = temp.path().join("plain_acl.yml");
    fs::write(
        &acl_file,
        "accounts:\n  - accessKey: acl-user-canary\n    secretKey: acl-secret-canary\n    clusterPerm: GET\n",
    )
    .unwrap();
    let context = RuntimeContext::from_current("admin-acl-log-test");
    let config = AuthConfig {
        auth_config_path: CheetahString::from(temp.path().join("auth").to_string_lossy().as_ref()),
        cluster_name: "test".into(),
        acl_file: CheetahString::from(acl_file.to_string_lossy().as_ref()),
        authentication_enabled: true,
        authorization_enabled: true,
        ..AuthConfig::default()
    };
    let runtime = AuthRuntimeBuilder::new(config, context.service_context("auth"))
        .build()
        .await
        .unwrap();
    let ctx = RemotingAuthContext::network("192.0.2.1", "test-session");
    let mut request = RemotingCommand::create_remoting_command(RequestCode::GetBrokerRuntimeInfo.to_i32());
    request.add_ext_field("AccessKey", "acl-user-canary");
    let signature = cal_signature(b"acl-user-canary", "acl-secret-canary").unwrap();
    request.add_ext_field("Signature", signature);
    runtime.check_remoting(&ctx, &request).await.unwrap();
    request.add_ext_field("Signature", "acl-signature-canary");
    assert!(runtime.check_remoting(&ctx, &request).await.is_err());
    runtime.shutdown().await.unwrap();
    log.rewind().unwrap();
    let mut events = String::new();
    log.read_to_string(&mut events).unwrap();
    assert!(events.contains("ACL account(s)"));
    assert!(!events.contains("acl-user-canary"));
    assert!(!events.contains("acl-secret-canary"));
    assert!(!events.contains("acl-signature-canary"));
}

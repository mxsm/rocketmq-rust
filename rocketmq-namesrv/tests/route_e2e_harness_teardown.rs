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

#[allow(
    dead_code,
    reason = "this test drives only the network half of the shared benchmark harness"
)]
#[path = "../benches/support/namesrv_harness.rs"]
mod namesrv_harness;

use namesrv_harness::network::OwnedNameServer;
use namesrv_harness::network::RouteBenchHarness;

// A current-thread runtime cannot poll an aborted client task while a
// synchronous shutdown records its report, so a teardown that only requests
// immediate client shutdown reports the scan tasks as leaked on every run
// instead of only when a multi-threaded runtime loses the race.
#[tokio::test(flavor = "current_thread")]
async fn route_harness_teardown_confirms_client_background_tasks() {
    let server = OwnedNameServer::start()
        .await
        .expect("benchmark NameServer should start");

    let harness = RouteBenchHarness::connect(server.endpoint.clone(), 2)
        .await
        .expect("benchmark clients should connect");
    harness
        .shutdown()
        .await
        .expect("client teardown should confirm every client task before checking for leaks");

    server
        .shutdown()
        .await
        .expect("benchmark NameServer should stop cleanly");
}

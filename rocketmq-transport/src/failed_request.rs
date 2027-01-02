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

//! Answers requests that failed and logs the cause.

use std::collections::BTreeMap;
use std::fmt;
use std::net::SocketAddr;
use std::time::Duration;
use std::time::Instant;

use parking_lot::Mutex;
use rocketmq_error::Error;
use rocketmq_error::ErrorReport;
use rocketmq_error::ErrorSeverity;
use rocketmq_error::PublicErrorView;
use rocketmq_protocol::code::request_code::RequestCode;
use rocketmq_protocol::protocol::remoting_command::RemotingCommand;

use crate::dispatch::RemotingRequest;
use crate::dispatch::RequestOrigin;
use crate::error_response::error_response;
use crate::error_response::RemotingErrorTarget;

/// The time in which a pair of request code and error code may write [`LINES_PER_WINDOW`] lines.
const WINDOW: Duration = Duration::from_secs(60);

const LINES_PER_WINDOW: u32 = 10;

static LOG_GATE: FailureLogGate = FailureLogGate::new();

/// What the log says about a request that failed.
///
/// It holds no header value and no part of the message body.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct RequestSummary {
    code: i32,
    peer: Option<SocketAddr>,
    one_way: bool,
}

impl RequestSummary {
    /// Creates the summary of a request that no [`RemotingRequest`] holds.
    ///
    /// `code` is the code that arrived, also if no processor knows it. `peer` is the client, if
    /// there is one.
    #[must_use]
    pub const fn new(code: i32, peer: Option<SocketAddr>, one_way: bool) -> Self {
        Self { code, peer, one_way }
    }

    /// Returns the request code.
    #[must_use]
    pub const fn code(self) -> i32 {
        self.code
    }

    /// Returns whether the client expects no response.
    #[must_use]
    pub const fn is_one_way(self) -> bool {
        self.one_way
    }
}

impl From<&RemotingRequest> for RequestSummary {
    fn from(request: &RemotingRequest) -> Self {
        let original = request.original_identity();
        Self::new(
            original.original_code(),
            client_address(request.origin()),
            original.is_one_way(),
        )
    }
}

/// Returns the address of the client that sent a request, also if an embedded Proxy passed it on.
pub(crate) fn client_address(origin: &RequestOrigin) -> Option<SocketAddr> {
    match origin {
        RequestOrigin::Network { peer } => Some(peer.address()),
        RequestOrigin::Embedded { client_addr, .. } => *client_addr,
    }
}

/// Builds the response for a request that failed and logs the cause.
///
/// The client gets only the response code and the public message of the error. The log line holds
/// the request code, the peer and the [`ErrorReport`]. Its level follows the severity of the error.
///
/// Each failure must reach this function once: a handler either returns its error, and the
/// transport calls this function, or it calls this function itself and returns the response.
///
/// Clients decide how often requests fail. So each pair of request code and error code writes at
/// most ten lines in a minute, and the next line tells how many were left out.
#[must_use]
pub fn failed_request_response(
    request: RequestSummary,
    error: &Error,
    target: RemotingErrorTarget<'_>,
) -> RemotingCommand {
    log_failure(&LOG_GATE, request, error, Instant::now());
    let view = PublicErrorView::try_new(error.descriptor(), error.context())
        .unwrap_or_else(|_| PublicErrorView::descriptor_only(error.descriptor()));
    error_response(view, target)
}

fn log_failure(gate: &FailureLogGate, request: RequestSummary, error: &Error, now: Instant) {
    let descriptor = error.descriptor();
    let code = RequestCode::from(request.code);
    let Some(suppressed) = gate.admit(code, descriptor.code().as_str(), now) else {
        return;
    };
    let suppressed = (suppressed > 0).then_some(suppressed);
    let peer = Peer(request.peer);
    let report = ErrorReport::new(error);
    macro_rules! log {
        ($level:ident) => {
            tracing::$level!(
                request_code = request.code,
                request = ?code,
                %peer,
                one_way = request.one_way,
                suppressed,
                error = %report,
                "request failed"
            )
        };
    }
    match descriptor.severity() {
        ErrorSeverity::Debug => log!(debug),
        ErrorSeverity::Info => log!(info),
        ErrorSeverity::Warn => log!(warn),
        ErrorSeverity::Error | ErrorSeverity::Critical => log!(error),
    }
}

struct Peer(Option<SocketAddr>);

impl fmt::Display for Peer {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self.0 {
            Some(address) => address.fmt(formatter),
            None => formatter.write_str("embedded"),
        }
    }
}

/// Limits the lines about failed requests.
///
/// All codes that are not in [`RequestCode`] share the entry of [`RequestCode::Unknown`]. So the
/// table cannot grow with the codes that a client makes up.
struct FailureLogGate {
    entries: Mutex<BTreeMap<(i32, &'static str), GateEntry>>,
}

struct GateEntry {
    window_start: Instant,
    written: u32,
    suppressed: u64,
}

impl FailureLogGate {
    const fn new() -> Self {
        Self {
            entries: Mutex::new(BTreeMap::new()),
        }
    }

    /// Returns the number of lines left out since the last one, or `None` if this one is left out.
    fn admit(&self, request: RequestCode, error: &'static str, now: Instant) -> Option<u64> {
        let mut entries = self.entries.lock();
        let entry = entries.entry((request.to_i32(), error)).or_insert(GateEntry {
            window_start: now,
            written: 0,
            suppressed: 0,
        });
        if now.saturating_duration_since(entry.window_start) >= WINDOW {
            entry.window_start = now;
            entry.written = 0;
        }
        if entry.written == LINES_PER_WINDOW {
            entry.suppressed = entry.suppressed.saturating_add(1);
            return None;
        }
        entry.written += 1;
        Some(std::mem::take(&mut entry.suppressed))
    }
}

#[cfg(test)]
#[path = "../tests/unit/failed_request.rs"]
mod tests;

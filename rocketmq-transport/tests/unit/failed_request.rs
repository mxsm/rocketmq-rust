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

use std::io;
use std::sync::Arc;
use std::sync::Mutex as StdMutex;

use rocketmq_error::fields;
use rocketmq_error::ErrorContext;
use rocketmq_error::CORE_ARGUMENT_INVALID;
use rocketmq_error::CORE_INTERNAL_FAILURE;
use rocketmq_error::PROTOCOL_HEADER_INVALID;
use rocketmq_error::PROTOCOL_REQUEST_UNSUPPORTED;
use rocketmq_error::RUNTIME_IO_FAILED;
use rocketmq_protocol::protocol::remoting_command_defaults::application_remoting_command_factory;
use tracing::field::Field;
use tracing::field::Visit;
use tracing::span;
use tracing::Event;
use tracing::Level;
use tracing::Metadata;
use tracing::Subscriber;

use super::*;

/// Collects the lines that the failed requests of one thread write.
#[derive(Clone, Default)]
struct Lines(Arc<StdMutex<Vec<(Level, String)>>>);

impl Lines {
    fn of(run: impl FnOnce()) -> Vec<(Level, String)> {
        // With a single dispatcher in the process, a test thread without one could switch the call
        // site off for all threads. A second dispatcher makes each event ask its own thread.
        static SECOND: std::sync::OnceLock<tracing::Dispatch> = std::sync::OnceLock::new();
        SECOND.get_or_init(|| tracing::Dispatch::new(tracing::subscriber::NoSubscriber::default()));
        let lines = Self::default();
        tracing::subscriber::with_default(lines.clone(), run);
        let lines = std::mem::take(&mut *lines.0.lock().unwrap());
        lines
    }
}

impl Subscriber for Lines {
    fn enabled(&self, _: &Metadata<'_>) -> bool {
        true
    }
    fn new_span(&self, _: &span::Attributes<'_>) -> span::Id {
        span::Id::from_u64(1)
    }
    fn record(&self, _: &span::Id, _: &span::Record<'_>) {}
    fn record_follows_from(&self, _: &span::Id, _: &span::Id) {}
    fn enter(&self, _: &span::Id) {}
    fn exit(&self, _: &span::Id) {}

    fn event(&self, event: &Event<'_>) {
        struct Text(String);
        impl Visit for Text {
            fn record_debug(&mut self, field: &Field, value: &dyn fmt::Debug) {
                self.0.push_str(&format!("{}={value:?} ", field.name()));
            }
        }
        if event.metadata().target().ends_with("::failed_request") {
            let mut text = Text(String::new());
            event.record(&mut text);
            self.0.lock().unwrap().push((*event.metadata().level(), text.0));
        }
    }
}

fn topic_update() -> RequestSummary {
    RequestSummary::new(
        RequestCode::UpdateAndCreateTopic.to_i32(),
        Some("192.0.2.7:4711".parse().unwrap()),
        false,
    )
}

#[test]
fn a_failure_writes_one_line_with_the_request_and_the_cause() {
    let error = Error::caused_by(&RUNTIME_IO_FAILED, io::Error::from(io::ErrorKind::PermissionDenied))
        .with_context(ErrorContext::new().with_text(fields::PATH, "config/topics.json"));
    let gate = FailureLogGate::new();

    let lines = Lines::of(|| log_failure(&gate, topic_update(), &error, Instant::now()));

    let [(level, line)] = lines.as_slice() else {
        panic!("one line: {lines:?}");
    };
    assert_eq!(*level, Level::ERROR);
    for part in [
        "request_code=17 ",
        "request=UpdateAndCreateTopic ",
        "peer=192.0.2.7:4711 ",
        "one_way=false ",
        "error=runtime.io.failed: ",
        "[path=config/topics.json]",
        "PermissionDenied",
    ] {
        assert!(line.contains(part), "{part:?} is missing in {line}");
    }
    assert!(!line.contains("suppressed"), "{line}");
}

#[test]
fn the_response_shows_only_the_public_part_of_the_error() {
    let error = Error::caused_by(&RUNTIME_IO_FAILED, io::Error::other("token=secret"))
        .with_context(ErrorContext::new().with_text(fields::PATH, "config/topics.json"));
    let factory = application_remoting_command_factory();
    let target = RemotingErrorTarget::Reply {
        factory: &factory,
        opaque: 73,
    };
    let mut response = None;

    let lines = Lines::of(|| response = Some(failed_request_response(topic_update(), &error, target)));

    let response = response.unwrap();
    let view = PublicErrorView::descriptor_only(&RUNTIME_IO_FAILED);
    assert_eq!(response.code(), view.projection().remoting().code.as_i32());
    assert_eq!(response.remark().map(|remark| remark.as_str()), Some(view.message()));
    assert_eq!(response.opaque(), 73);
    assert_eq!(lines.len(), 1);
    assert!(!lines[0].1.contains("secret"), "{}", lines[0].1);
}

#[test]
fn the_level_follows_the_severity_of_the_error() {
    let gate = FailureLogGate::new();
    for descriptor in [&CORE_ARGUMENT_INVALID, &CORE_INTERNAL_FAILURE] {
        let lines = Lines::of(|| log_failure(&gate, topic_update(), &Error::new(descriptor), Instant::now()));
        let expected = match descriptor.severity() {
            ErrorSeverity::Debug => Level::DEBUG,
            ErrorSeverity::Info => Level::INFO,
            ErrorSeverity::Warn => Level::WARN,
            ErrorSeverity::Error | ErrorSeverity::Critical => Level::ERROR,
        };
        assert_eq!(lines[0].0, expected);
    }
}

#[test]
fn equal_failures_stay_within_the_limit_and_the_next_line_tells_how_many_were_left_out() {
    let gate = FailureLogGate::new();
    let error = Error::new(&PROTOCOL_HEADER_INVALID);
    let start = Instant::now();

    let lines = Lines::of(|| {
        for index in 0..1000 {
            log_failure(&gate, topic_update(), &error, start + Duration::from_millis(index));
        }
    });
    assert_eq!(lines.len(), 10);

    // Another error and another request have limits of their own.
    let other = RequestSummary::new(RequestCode::DeleteTopicInBroker.to_i32(), None, true);
    let lines = Lines::of(|| {
        log_failure(&gate, topic_update(), &Error::new(&CORE_INTERNAL_FAILURE), start);
        log_failure(&gate, other, &error, start);
    });
    assert_eq!(lines.len(), 2);
    assert!(lines[1].1.contains("peer=embedded one_way=true "), "{}", lines[1].1);

    let lines = Lines::of(|| {
        log_failure(&gate, topic_update(), &error, start + WINDOW);
        log_failure(&gate, topic_update(), &error, start + WINDOW);
    });
    assert_eq!(lines.len(), 2);
    assert!(lines[0].1.contains("suppressed=990 "), "{}", lines[0].1);
    assert!(!lines[1].1.contains("suppressed"), "{}", lines[1].1);
}

#[test]
fn unknown_request_codes_share_one_entry() {
    let gate = FailureLogGate::new();
    let error = Error::new(&PROTOCOL_REQUEST_UNSUPPORTED);

    let lines = Lines::of(|| {
        for code in 0..1000 {
            log_failure(
                &gate,
                RequestSummary::new(1_000_000 + code, None, false),
                &error,
                Instant::now(),
            );
        }
    });

    assert_eq!(gate.entries.lock().len(), 1);
    assert_eq!(lines.len(), 10);
    // The line still shows the code that arrived.
    assert!(
        lines[9].1.contains("request_code=1000009 request=Unknown "),
        "{}",
        lines[9].1
    );
}

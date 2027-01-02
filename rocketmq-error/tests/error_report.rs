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

use std::error::Error as StdError;
use std::fmt;
use std::io;
use std::sync::Arc;

use rocketmq_error::fields;
use rocketmq_error::register_error_recognizer;
use rocketmq_error::Error;
use rocketmq_error::ErrorContext;
use rocketmq_error::ErrorReport;
use rocketmq_error::RecognizedError;
use rocketmq_error::BROKER_MESSAGE_TOO_LARGE;
use rocketmq_error::CORE_INTERNAL_FAILURE;
use rocketmq_error::CORE_IO_FAILED;
use rocketmq_error::RUNTIME_IO_FAILED;
use rocketmq_error::TRANSPORT_WRITE_TIMEOUT;

const SECRET: &str = "REPORT_SECRET_CANARY";

/// An error type that no crate recognizes.
#[derive(Debug)]
struct Foreign(Option<Box<dyn StdError + Send + Sync>>);

impl fmt::Display for Foreign {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(formatter, "token={SECRET}")
    }
}

impl StdError for Foreign {
    fn source(&self) -> Option<&(dyn StdError + 'static)> {
        self.0.as_deref().map(|source| source as &(dyn StdError + 'static))
    }
}

/// A wrapper that returns the source of its inner error, as `TransportError` does.
#[derive(Debug)]
struct Facade(Error);

/// A wrapper that returns its inner error, as `ClientError` does.
#[derive(Debug)]
struct Envelope(Arc<Error>);

/// An error that its crate describes without the text of the input.
#[derive(Debug)]
struct Parser {
    line: u32,
    source: io::Error,
}

impl fmt::Display for Facade {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        fmt::Display::fmt(&self.0, formatter)
    }
}

impl StdError for Facade {
    fn source(&self) -> Option<&(dyn StdError + 'static)> {
        self.0.source()
    }
}

impl fmt::Display for Envelope {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        fmt::Display::fmt(&self.0, formatter)
    }
}

impl StdError for Envelope {
    fn source(&self) -> Option<&(dyn StdError + 'static)> {
        Some(self.0.as_ref())
    }
}

impl fmt::Display for Parser {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(formatter, "invalid value {SECRET} in line {}", self.line)
    }
}

impl StdError for Parser {
    fn source(&self) -> Option<&(dyn StdError + 'static)> {
        Some(&self.source)
    }
}

fn recognize<'a>(error: &'a (dyn StdError + 'static)) -> Option<RecognizedError<'a>> {
    if let Some(Facade(error)) = error.downcast_ref() {
        return Some(RecognizedError::Canonical(error));
    }
    if let Some(Envelope(error)) = error.downcast_ref() {
        return Some(RecognizedError::Canonical(error));
    }
    let parser = error.downcast_ref::<Parser>()?;
    Some(RecognizedError::Described(
        format!("parser error\nin line {}", parser.line).into(),
    ))
}

fn report(error: &(dyn StdError + 'static)) -> String {
    register_error_recognizer(recognize);
    let report = ErrorReport::new(error);
    let text = report.to_string();
    assert_eq!(format!("{report:?}"), text);
    assert!(!text.contains(SECRET), "{text}");
    assert!(!text.contains('\n'), "{text}");
    text
}

/// Replaces the line numbers of this file, so that the expected text survives an edit.
fn without_lines(text: &str) -> String {
    let mut parts = text.split("error_report.rs:");
    let mut result = parts.next().unwrap_or_default().to_owned();
    for part in parts {
        result.push_str("error_report.rs");
        result.push_str(part.trim_start_matches(|c: char| c.is_ascii_digit()));
    }
    result
}

#[test]
fn a_report_shows_code_message_fields_place_and_cause() {
    let line = line!() + 1;
    let error = Error::caused_by(&CORE_INTERNAL_FAILURE, io::Error::from_raw_os_error(5)).with_context(
        ErrorContext::new()
            .with_text(fields::OPERATION_DIAGNOSTIC, "persist-metadata")
            .with_secret_presence(fields::SOURCE_PRESENT)
            .with_text(fields::PATH, "/data/config/topics.json"),
    );
    let kind = io::Error::from_raw_os_error(5).kind();

    assert_eq!(
        report(&error),
        format!(
            "core.internal.failure: {} [operation=persist-metadata path=/data/config/topics.json] \
             at error_report.rs:{line} <- I/O error: {kind:?} (os error 5)",
            CORE_INTERNAL_FAILURE.public_message()
        )
    );
}

#[test]
fn every_canonical_error_of_a_chain_appears_once() {
    let inner = Error::caused_by(&RUNTIME_IO_FAILED, io::Error::from(io::ErrorKind::NotFound));
    let middle = Error::caused_by(&TRANSPORT_WRITE_TIMEOUT, Envelope(Arc::new(inner)));
    let outer = Facade(Error::caused_by(&CORE_INTERNAL_FAILURE, Facade(middle)));

    let expected = format!(
        "core.internal.failure: {} at error_report.rs <- transport.write.timeout: {} at error_report.rs \
         <- runtime.io.failed: {} at error_report.rs <- I/O error: NotFound",
        CORE_INTERNAL_FAILURE.public_message(),
        TRANSPORT_WRITE_TIMEOUT.public_message(),
        RUNTIME_IO_FAILED.public_message(),
    );
    assert_eq!(without_lines(&report(&outer)), expected);
}

#[test]
fn shared_errors_are_recognized() {
    let shared = Arc::new(Error::caused_by(
        &CORE_IO_FAILED,
        Arc::new(io::Error::from(io::ErrorKind::TimedOut)),
    ));

    let text = report(&shared);
    assert!(text.starts_with("core.io.failed: "), "{text}");
    assert!(text.ends_with(" <- I/O error: TimedOut"), "{text}");
}

#[test]
fn the_text_of_other_errors_is_left_out() {
    assert_eq!(report(&Foreign(None)), "unrecognized error");
    assert_eq!(
        report(&io::Error::other(SECRET)),
        "I/O error: Other <- unrecognized source"
    );

    let parser = Parser {
        line: 7,
        source: io::Error::other(Foreign(Some(Box::new(io::Error::from(io::ErrorKind::InvalidData))))),
    };
    let text = report(&Error::caused_by(&CORE_INTERNAL_FAILURE, parser));
    assert!(
        text.ends_with(
            " <- parser error in line 7 <- I/O error: Other <- unrecognized source <- I/O error: InvalidData"
        ),
        "{text}"
    );
}

#[test]
fn a_long_chain_and_a_long_line_are_cut() {
    let mut chain = Foreign(None);
    for _ in 0..50 {
        chain = Foreign(Some(Box::new(chain)));
    }
    let text = report(&chain);
    assert_eq!(
        text,
        format!("unrecognized error{} <- ...", " <- unrecognized source".repeat(8))
    );

    let path = "\u{4e2d}".repeat(200);
    let mut error = Error::new(&CORE_IO_FAILED);
    for _ in 0..8 {
        error = Error::caused_by(&CORE_IO_FAILED, error)
            .with_context(ErrorContext::new().with_text(fields::PATH, path.as_str()));
    }
    let text = report(&error);
    assert!(text.len() <= 2048 + "...".len(), "{}", text.len());
    assert!(text.ends_with("..."), "{text}");
}

#[test]
fn field_values_with_separators_are_quoted() {
    let context = ErrorContext::new().with_text(fields::PATH, "C:/Program Files/a]b \"c\"/topics.json\nnext=line");
    let error = Error::new(&CORE_IO_FAILED).with_context(context);

    let text = report(&error);
    assert!(
        text.contains(r#" [path="C:/Program Files/a]b \"c\"/topics.json next=line"] at "#),
        "{text}"
    );
}

#[test]
fn fields_that_do_not_belong_to_the_code_are_not_printed() {
    let context = ErrorContext::new().with_text(fields::PATH, SECRET);
    let error = Error::new(&BROKER_MESSAGE_TOO_LARGE).with_context(context);

    assert!(report(&error).contains(" [fields do not match the catalog] at "));
}

#[test]
fn the_path_is_a_diagnostic_field() {
    let context = ErrorContext::new().with_text(fields::PATH, "/data/config/topics.json");
    for descriptor in [&CORE_IO_FAILED, &RUNTIME_IO_FAILED, &CORE_INTERNAL_FAILURE] {
        let error = Error::new(descriptor).with_context(context.clone());

        let diagnostic = error.diagnostic_view().unwrap();
        assert!(
            diagnostic.fields().any(|field| field.name() == "path"),
            "{}",
            descriptor.code()
        );
        let public = error.public_view().unwrap();
        assert!(
            public.fields().all(|field| field.name() != "path"),
            "{}",
            descriptor.code()
        );
    }
}

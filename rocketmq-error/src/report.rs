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

//! One-line reports of an error and its causes for service logs.

use std::borrow::Cow;
use std::error::Error as StdError;
use std::fmt;
use std::fmt::Write;
use std::io;
use std::sync::Arc;
use std::sync::PoisonError;
use std::sync::RwLock;

use crate::Error;
use crate::FilterCompileError;
use crate::ViewValueRef;

/// The most causes that a report prints after the error itself.
const MAX_CAUSES: usize = 8;

/// The most bytes of a report.
const MAX_BYTES: usize = 2048;

static RECOGNIZERS: RwLock<Vec<ErrorRecognizer>> = RwLock::new(Vec::new());

/// A function that recognizes the error types of one crate for an [`ErrorReport`].
///
/// It returns `None` for a type it does not know.
pub type ErrorRecognizer = for<'a> fn(&'a (dyn StdError + 'static)) -> Option<RecognizedError<'a>>;

/// What an [`ErrorReport`] prints for a recognized error.
#[derive(Debug)]
#[non_exhaustive]
pub enum RecognizedError<'a> {
    /// The canonical error inside a wrapper type. The report goes on with the source of that error.
    Canonical(&'a Error),
    /// A description that the recognizer wrote. It must not contain text that could hold a secret,
    /// such as the message of a parser. The report goes on with the source of the recognized error.
    Described(Cow<'static, str>),
}

/// Registers a recognizer for all reports of this process.
///
/// A service registers the recognizers of its crates once, before it logs. A library registers
/// nothing. Registering the same function again has no effect.
pub fn register_error_recognizer(recognizer: ErrorRecognizer) {
    let mut recognizers = RECOGNIZERS.write().unwrap_or_else(PoisonError::into_inner);
    if !recognizers.iter().any(|known| std::ptr::fn_addr_eq(*known, recognizer)) {
        recognizers.push(recognizer);
    }
}

/// Prints an error and its causes in one line for a service log.
///
/// A canonical error prints its code, its public message, its diagnostic fields and the place where
/// it was created. The causes follow, and each canonical error appears once. An I/O error prints
/// its kind and the system error code. Other types print what a registered [`ErrorRecognizer`]
/// returns for them. Any other error prints `unrecognized source`, because its text can contain a
/// configuration value or a token.
///
/// The number of causes and the length of the line are limited. The report is for logs: it must not
/// be sent to a client, as [`DiagnosticView`](crate::DiagnosticView) must not.
///
/// ```rust
/// use std::io;
///
/// use rocketmq_error::{fields, Error, ErrorContext, ErrorReport, RUNTIME_IO_FAILED};
///
/// let error = Error::caused_by(&RUNTIME_IO_FAILED, io::Error::from(io::ErrorKind::PermissionDenied))
///     .with_context(ErrorContext::new().with_text(fields::PATH, "/data/config/topics.json"));
///
/// let report = ErrorReport::new(&error).to_string();
/// assert!(report.starts_with("runtime.io.failed: "));
/// assert!(report.contains("[path=/data/config/topics.json]"));
/// assert!(report.ends_with(" <- I/O error: PermissionDenied"));
/// ```
#[derive(Clone, Copy)]
pub struct ErrorReport<'a> {
    error: &'a (dyn StdError + 'static),
}

impl<'a> ErrorReport<'a> {
    /// Creates the report of an error.
    #[must_use]
    pub fn new(error: &'a (dyn StdError + 'static)) -> Self {
        Self { error }
    }
}

impl fmt::Display for ErrorReport<'_> {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        let mut line = Line {
            formatter,
            remaining: MAX_BYTES,
        };
        match write_chain(&mut line, self.error) {
            // The line is full. The rest of the report is left out.
            Err(fmt::Error) if line.remaining == 0 => line.formatter.write_str("..."),
            result => result,
        }
    }
}

impl fmt::Debug for ErrorReport<'_> {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        fmt::Display::fmt(self, formatter)
    }
}

/// Stops writing when the line has reached its length limit.
struct Line<'a, 'b> {
    formatter: &'a mut fmt::Formatter<'b>,
    remaining: usize,
}

impl Write for Line<'_, '_> {
    fn write_str(&mut self, text: &str) -> fmt::Result {
        if text.contains(char::is_control) {
            // A line break in a description must not start a new log line.
            return text.split(char::is_control).enumerate().try_for_each(|(index, part)| {
                let separator = if index == 0 { "" } else { " " };
                self.write_str(separator)?;
                self.write_str(part)
            });
        }
        if text.len() <= self.remaining {
            self.remaining -= text.len();
            return self.formatter.write_str(text);
        }
        let end = text.floor_char_boundary(self.remaining);
        self.remaining = 0;
        self.formatter.write_str(&text[..end])?;
        Err(fmt::Error)
    }
}

fn write_chain(line: &mut Line<'_, '_>, error: &(dyn StdError + 'static)) -> fmt::Result {
    let mut next = write_error(line, error, "unrecognized error")?;
    for _ in 0..MAX_CAUSES {
        let Some(cause) = next else {
            return Ok(());
        };
        line.write_str(" <- ")?;
        next = write_error(line, cause, "unrecognized source")?;
    }
    if next.is_some() {
        line.write_str(" <- ...")?;
    }
    Ok(())
}

/// Writes one error and returns its cause.
fn write_error<'a>(
    line: &mut Line<'_, '_>,
    error: &'a (dyn StdError + 'static),
    unrecognized: &str,
) -> Result<Option<&'a (dyn StdError + 'static)>, fmt::Error> {
    if let Some(error) = error
        .downcast_ref::<Error>()
        .or_else(|| error.downcast_ref::<Arc<Error>>().map(Arc::as_ref))
    {
        return write_canonical(line, error);
    }
    if let Some(error) = error
        .downcast_ref::<io::Error>()
        .or_else(|| error.downcast_ref::<Arc<io::Error>>().map(Arc::as_ref))
    {
        return write_io(line, error);
    }
    if let Some(error) = error.downcast_ref::<FilterCompileError>() {
        write!(line, "{error}")?;
        return Ok(None);
    }
    let recognizers = RECOGNIZERS.read().unwrap_or_else(PoisonError::into_inner);
    match recognizers.iter().find_map(|recognize| recognize(error)) {
        Some(RecognizedError::Canonical(error)) => write_canonical(line, error),
        Some(RecognizedError::Described(description)) => {
            line.write_str(&description)?;
            Ok(error.source())
        }
        None => {
            line.write_str(unrecognized)?;
            Ok(error.source())
        }
    }
}

fn write_io<'a>(
    line: &mut Line<'_, '_>,
    error: &'a io::Error,
) -> Result<Option<&'a (dyn StdError + 'static)>, fmt::Error> {
    write!(line, "I/O error: {:?}", error.kind())?;
    if let Some(code) = error.raw_os_error() {
        write!(line, " (os error {code})")?;
    }
    // `source` of an I/O error skips the error that it holds.
    Ok(error.get_ref().map(|source| source as &(dyn StdError + 'static)))
}

fn write_canonical<'a>(
    line: &mut Line<'_, '_>,
    error: &'a Error,
) -> Result<Option<&'a (dyn StdError + 'static)>, fmt::Error> {
    write!(line, "{error}")?;
    write_fields(line, error)?;
    let location = error.location();
    let file = location.file();
    let file = file.rsplit(['/', '\\']).next().unwrap_or(file);
    write!(line, " at {file}:{}", location.line())?;
    Ok(error.source())
}

/// Writes the diagnostic fields, without the markers that only tell that a secret was present.
fn write_fields(line: &mut Line<'_, '_>, error: &Error) -> fmt::Result {
    let Ok(view) = error.diagnostic_view() else {
        return line.write_str(" [fields do not match the catalog]");
    };
    let mut separator = " [";
    for field in view.fields() {
        if field.value() == ViewValueRef::Redacted {
            continue;
        }
        write!(line, "{separator}{}=", field.name())?;
        separator = " ";
        match field.value() {
            ViewValueRef::Text(text) if is_plain(text) => line.write_str(text)?,
            value => write!(line, "{value:?}")?,
        }
    }
    if separator == " " {
        line.write_str("]")?;
    }
    Ok(())
}

/// Returns whether a text needs no quotes to be told apart from the rest of the line.
fn is_plain(text: &str) -> bool {
    !text.is_empty() && !text.contains(|c: char| c.is_whitespace() || matches!(c, '"' | '[' | ']'))
}

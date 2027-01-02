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

//! Callback abstractions for asynchronous message send operations.
//!
//! This module provides the [`SendCallback`] trait and related types for handling
//! results of asynchronous message send operations. Callbacks can be implemented
//! directly as trait implementations or provided as closures through automatic
//! blanket implementation.

use std::sync::Arc;

use crate::ClientError;

use crate::producer::send_result::SendResult;

/// Callback trait for handling asynchronous message send results.
///
/// Implementors receive a send result or a send error. Closures with the
/// expected signature implement this trait automatically.
///
/// # Examples
///
/// Using a closure as callback:
///
/// ```rust,ignore
/// producer.send_with_callback(message, |result, error| {
///     match (result, error) {
///         (Some(send_result), None) => {
///             println!("Sent: {:?}", send_result.msg_id);
///         }
///         (None, Some(err)) => {
///             eprintln!("Failed: {}", err);
///         }
///         _ => {}
///     }
/// }).await?;
/// ```
///
/// Implementing the trait:
///
/// ```rust,ignore
/// struct LoggingCallback;
///
/// impl SendCallback for LoggingCallback {
///     fn on_success(&self, send_result: &SendResult) {
///         log::info!("Message sent: {:?}", send_result.msg_id);
///     }
///
///     fn on_exception(&self, error: &ClientError) {
///         log::error!("Send failed: {}", error);
///     }
/// }
/// ```
pub trait SendCallback: Send + Sync {
    /// Receives the final `SendResult`. Check `send_result.send_status` for
    /// `SendOk`, `FlushDiskTimeout`, `FlushSlaveTimeout` or `SlaveNotAvailable`.
    ///
    /// # Arguments
    ///
    /// * `send_result` - Contains the message ID, queue information, and send metadata.
    fn on_success(&self, send_result: &SendResult);

    /// Invoked when a message send operation fails.
    ///
    /// # Arguments
    ///
    /// * `error` - The error that caused the send failure.
    fn on_exception(&self, error: &ClientError);
}

// Blanket implementation allowing closures to act as callbacks.
//
// Closures receive `Option<&SendResult>` and `Option<&ClientError>` parameters,
// where exactly one is `Some` and the other is `None`.
impl<F> SendCallback for F
where
    F: Fn(Option<&SendResult>, Option<&ClientError>) + Send + Sync,
{
    fn on_success(&self, send_result: &SendResult) {
        self(Some(send_result), None)
    }

    fn on_exception(&self, error: &ClientError) {
        self(None, Some(error))
    }
}

/// Type alias for dynamically dispatched send callbacks.
///
/// Use this type when storing callbacks in struct fields or when the callback
/// type cannot be determined at compile time. For function parameters, prefer
/// generic bounds over `SendCallback` to enable monomorphization.
///
/// # Examples
///
/// ```rust,ignore
/// struct ProducerState {
///     pending: Vec<ArcSendCallback>,
/// }
///
/// impl ProducerState {
///     fn add<CB: SendCallback + 'static>(&mut self, callback: CB) {
///         self.pending.push(Arc::new(callback));
///     }
/// }
/// ```
pub type ArcSendCallback = Arc<dyn SendCallback>;

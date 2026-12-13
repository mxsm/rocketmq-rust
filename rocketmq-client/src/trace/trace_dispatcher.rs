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

use std::any::Any;
use std::sync::Arc;

use cheetah_string::CheetahString;

use crate::base::access_channel::AccessChannel;

/// The type of tracing operation being performed.
///
/// This enum distinguishes between producer-side and consumer-side tracing,
/// allowing the trace dispatcher to handle different types of message flow tracking.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Type {
    /// Tracing for message production/sending operations.
    Produce,
    /// Tracing for message consumption/receiving operations.
    Consume,
}

/// A dispatcher that manages the collection and transmission of message tracing data.
///
/// The `TraceDispatcher` trait defines the interface for components that collect
/// message tracing information and send it to a trace storage backend. It supports
/// both producer and consumer side tracing, enabling end-to-end message flow tracking
/// in RocketMQ applications.
///
/// # Purpose
///
/// Message tracing provides visibility into:
/// - Message production: send time, broker, topic, tags, keys
/// - Message consumption: consume time, status, retry times
/// - Message routing: which brokers and queues handled the message
///
/// # Implementation Notes
///
/// Implementations must be thread-safe (`Send + Sync`) as they may be accessed
/// concurrently from multiple producer or consumer threads. The dispatcher typically
/// batches trace data and sends it asynchronously to minimize performance impact.
///
/// # Lifecycle
///
/// 1. Create and configure the dispatcher
/// 2. Call [`start`](TraceDispatcher::start) to start the dispatcher before appending trace contexts
/// 3. Call [`append`](TraceDispatcher::append) to add trace contexts
/// 4. Call [`flush`](TraceDispatcher::flush) periodically or before shutdown
/// 5. Explicitly shut down the dispatcher for graceful cleanup. Async
///    implementations should expose and document a non-blocking async shutdown
///    entry point for callers running on a Tokio worker.
pub trait TraceDispatcher: Any {
    /// Starts the dispatcher with the given NameServer address and access channel.
    ///
    /// What this call waits for depends on the implementation.
    /// [`crate::AsyncTraceDispatcher`] registers a background worker and returns
    /// once the worker is registered; the trace producer starts asynchronously in
    /// that worker. A call that sees the dispatcher already marked as started
    /// returns `Ok(())` without registering another worker.
    ///
    /// # Parameters
    ///
    /// * `name_srv_addr` - The name server address for service discovery
    /// * `access_channel` - The access channel configuration for network communication
    ///
    /// # Returns
    ///
    /// Returns `Ok(())` when startup setup completes, or an error if that setup
    /// fails.
    ///
    /// # Notes
    ///
    /// This method should be called once before any trace data is appended.
    fn start(&self, name_srv_addr: &str, access_channel: AccessChannel) -> crate::ClientResult<()>;

    /// Attempts to queue a trace context for later transmission.
    ///
    /// Returns `true` when the context is queued and `false` when rejected.
    /// The accepted context type and queue behavior depend on the implementation.
    /// Implementations should attempt admission without waiting for queue capacity.
    ///
    /// [`crate::AsyncTraceDispatcher`] accepts `TraceContext` for both producer
    /// and consumer traces. It can queue a context before its worker starts.
    /// It returns `false` for a different context type or a full or closed queue.
    fn append(&self, ctx: &dyn std::any::Any) -> bool;

    /// Requests a flush of buffered trace data.
    ///
    /// The built-in async dispatcher blocks until its worker acknowledges the flush
    /// or the wait times out. A successful acknowledgement means the worker finished
    /// processing the buffer. Individual trace sends can still fail and be logged.
    ///
    /// # Errors
    ///
    /// The built-in dispatcher returns an error if it has not started, the command
    /// cannot be queued, or the acknowledgement times out or is interrupted.
    fn flush(&self) -> crate::ClientResult<()>;

    /// Shuts down the trace dispatcher and releases all resources.
    ///
    /// This method performs graceful shutdown by flushing any remaining trace data,
    /// closing network connections, and cleaning up internal state.
    ///
    /// # Notes
    ///
    /// After calling this method, the dispatcher should not be used again.
    /// Any subsequent calls to other methods may result in errors or panics.
    /// Dropping a dispatcher is only a cancellation fallback and is not
    /// required to flush pending trace data.
    fn shutdown(&self);

    /// Returns a reference to this dispatcher as an `Any` trait object.
    ///
    /// This method enables runtime type inspection and downcasting to concrete
    /// dispatcher implementations when needed.
    ///
    /// # Returns
    ///
    /// A reference to `self` as `&dyn Any`.
    fn as_any(&self) -> &dyn Any;

    /// Returns a mutable reference to this dispatcher as an `Any` trait object.
    ///
    /// This method enables runtime type inspection and mutable downcasting to
    /// concrete dispatcher implementations when needed.
    ///
    /// # Returns
    ///
    /// A mutable reference to `self` as `&mut dyn Any`.
    fn as_mut_any(&mut self) -> &mut dyn Any;

    fn trace_topic_name(&self) -> Option<&str> {
        None
    }

    fn trace_client_host(&self) -> Option<CheetahString> {
        None
    }
}

/// Type alias for an atomically reference-counted trace dispatcher.
///
/// This is the standard way to share a [`TraceDispatcher`] implementation across multiple
/// threads or components. The `Arc` provides thread-safe reference counting.
///
/// # Thread Safety
///
/// `ArcTraceDispatcher` is both `Send` and `Sync`, allowing it to be safely shared
/// across thread boundaries and accessed concurrently from multiple threads.
///
/// # Examples
///
/// ```no_run
/// use std::sync::Arc;
/// use rocketmq_client_rust::{
///     ArcTraceDispatcher, AsyncTraceDispatcher, ClientRuntime, TraceDispatcherOperation,
/// };
///
/// fn share(runtime: Arc<ClientRuntime>) -> ArcTraceDispatcher {
///     // Create a dispatcher
///     let dispatcher = AsyncTraceDispatcher::new(
///         runtime,
///         "ProducerGroup",
///         TraceDispatcherOperation::Produce,
///         20,
///         "TraceTopic",
///         None,
///     );
///     let shared: ArcTraceDispatcher = Arc::new(dispatcher);
///
///     // Share across threads
///     Arc::clone(&shared)
/// }
/// ```
pub type ArcTraceDispatcher = Arc<dyn TraceDispatcher + Send + Sync>;

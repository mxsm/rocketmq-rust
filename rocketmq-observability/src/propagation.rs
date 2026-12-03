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

pub const TRACEPARENT: &str = crate::semantic::trace::TRACEPARENT;
pub const TRACESTATE: &str = crate::semantic::trace::TRACESTATE;
#[cfg(feature = "otel-traces")]
const MAX_TRACEPARENT_BYTES: usize = 128;
#[cfg(feature = "otel-traces")]
const MAX_TRACESTATE_BYTES: usize = 512;

/// Maximum wire growth when adding both bounded context fields to a terminated property block.
#[cfg(feature = "otel-traces")]
pub const MAX_TRACE_CONTEXT_PROPERTY_BYTES: usize =
    TRACEPARENT.len() + MAX_TRACEPARENT_BYTES + TRACESTATE.len() + MAX_TRACESTATE_BYTES + 4;

use std::collections::HashMap;

use cheetah_string::CheetahString;
#[cfg(feature = "otel-traces")]
use rocketmq_model::message::Message;

#[cfg(feature = "otel-traces")]
pub(crate) fn install_trace_context_propagators() {
    // Message properties are durable and cross tenant boundaries. Propagate only the fixed W3C
    // trace identifiers; arbitrary OpenTelemetry baggage can contain credentials, user IDs, or
    // unbounded application data and therefore must never be copied into a RocketMQ message.
    opentelemetry::global::set_text_map_propagator(opentelemetry_sdk::propagation::TraceContextPropagator::new());
}

/// Borrowed property lookup for consumer tracing and remote-parent extraction.
pub trait TracePropertyReader {
    fn trace_property(&self, key: &str) -> Option<&str>;
}

impl<T: MessagePropertiesLike + ?Sized> TracePropertyReader for T {
    fn trace_property(&self, key: &str) -> Option<&str> {
        self.get_property(key)
    }
}

impl TracePropertyReader for rocketmq_model::message::Properties {
    fn trace_property(&self, key: &str) -> Option<&str> {
        self.get(key)
    }
}

pub trait MessagePropertiesLike {
    fn get_property(&self, key: &str) -> Option<&str>;

    fn put_property(&mut self, key: &str, value: String);
}

impl MessagePropertiesLike for HashMap<CheetahString, CheetahString> {
    fn get_property(&self, key: &str) -> Option<&str> {
        self.get(key).map(|value| value.as_str())
    }

    fn put_property(&mut self, key: &str, value: String) {
        self.insert(
            CheetahString::from_string(key.to_owned()),
            CheetahString::from_string(value),
        );
    }
}

impl MessagePropertiesLike for rocketmq_model::common::message::message_property::MessageProperties {
    fn get_property(&self, key: &str) -> Option<&str> {
        self.get_str(key)
    }

    fn put_property(&mut self, key: &str, value: String) {
        self.put(CheetahString::from_slice(key), CheetahString::from_string(value));
    }
}

#[cfg(feature = "otel-traces")]
struct MessagePropertyInjector<F>(F);

#[cfg(feature = "otel-traces")]
impl<F: FnMut(&str, String)> opentelemetry::propagation::Injector for MessagePropertyInjector<F> {
    fn set(&mut self, key: &str, value: String) {
        let admitted = match key {
            TRACEPARENT => value.len() <= MAX_TRACEPARENT_BYTES,
            TRACESTATE => value.len() <= MAX_TRACESTATE_BYTES,
            _ => false,
        };
        if admitted {
            (self.0)(key, value);
        }
    }
}

#[cfg(feature = "otel-traces")]
struct MessagePropertyExtractor<'a, T: ?Sized> {
    inner: &'a T,
}

#[cfg(feature = "otel-traces")]
impl<'a, T: ?Sized> MessagePropertyExtractor<'a, T> {
    pub fn new(inner: &'a T) -> Self {
        Self { inner }
    }
}

#[cfg(feature = "otel-traces")]
impl<T: ?Sized> opentelemetry::propagation::Extractor for MessagePropertyExtractor<'_, T>
where
    T: TracePropertyReader,
{
    fn get(&self, key: &str) -> Option<&str> {
        match key {
            TRACEPARENT => self
                .inner
                .trace_property(key)
                .filter(|value| value.len() <= MAX_TRACEPARENT_BYTES),
            TRACESTATE => self
                .inner
                .trace_property(key)
                .filter(|value| value.len() <= MAX_TRACESTATE_BYTES),
            _ => None,
        }
    }

    fn keys(&self) -> Vec<&str> {
        vec![TRACEPARENT, TRACESTATE]
    }
}

#[cfg(feature = "otel-traces")]
/// Injects the current trace context when the explicit handle permits propagation.
pub fn inject_current_context_with_handle<T>(handle: &crate::TelemetryHandle, properties: &mut T)
where
    T: MessagePropertiesLike + ?Sized,
{
    inject_current_context(handle, |key, value| properties.put_property(key, value));
}

#[cfg(feature = "otel-traces")]
/// Injects only the propagated fields, preserving untouched wire text and decoder metadata.
///
/// # Errors
///
/// Returns the message's property error if the propagated fields would exceed the wire limit.
/// In that case both fields keep their original values.
pub fn inject_current_context_into_message(
    handle: &crate::TelemetryHandle,
    message: &mut Message,
) -> Result<(), rocketmq_model::message::PropertyError> {
    let mut fields = [(TRACEPARENT, None), (TRACESTATE, None)];
    inject_current_context(handle, |key, value| {
        if message.properties().get_str(key).unwrap_or_default() != value {
            if let Some((_, slot)) = fields.iter_mut().find(|(name, _)| *name == key) {
                *slot = Some(value);
            }
        }
    });
    if let [(_, Some(parent)), (_, Some(state))] = &fields {
        let original = message.properties().as_wire()?;
        // Both writes are atomic individually. If their combined growth (including a missing
        // trailing separator) can cross the wire limit, validate the pair before the first write.
        let growth = TRACEPARENT.len() + parent.len() + TRACESTATE.len() + state.len() + 5;
        if original.encoded_len() + growth > usize::from(u16::MAX) {
            let mut preview = original.clone();
            preview.set(TRACEPARENT, parent)?;
            preview.set(TRACESTATE, state)?;
        }
    }
    for (key, value) in fields {
        if let Some(value) = value {
            message.try_put_property(key.into(), value.into())?;
        }
    }
    Ok(())
}

#[cfg(feature = "otel-traces")]
fn inject_current_context(handle: &crate::TelemetryHandle, set: impl FnMut(&str, String)) {
    let policy = handle.trace_policy();
    if policy.enabled && policy.propagate_context {
        let context = opentelemetry::Context::current();
        let mut injector = MessagePropertyInjector(set);
        opentelemetry::global::get_text_map_propagator(|propagator| {
            propagator.inject_context(&context, &mut injector);
        });
    }
}

#[cfg(feature = "otel-traces")]
/// Extracts trace context when the explicit handle permits propagation.
pub(crate) fn extract_context_with_handle<T>(handle: &crate::TelemetryHandle, properties: &T) -> opentelemetry::Context
where
    T: TracePropertyReader + ?Sized,
{
    let policy = handle.trace_policy();
    if !policy.enabled || !policy.propagate_context {
        return opentelemetry::Context::new();
    }
    extract_context(properties)
}

#[cfg(feature = "otel-traces")]
#[doc(hidden)]
/// Runs [`extract_context_with_handle`] for benchmarks without exposing the context type.
pub fn bench_extract_trace_context<T>(handle: &crate::TelemetryHandle, properties: &T) -> impl Sized
where
    T: TracePropertyReader + ?Sized,
{
    extract_context_with_handle(handle, properties)
}

#[cfg(feature = "otel-traces")]
/// Error returned when a propagated remote parent cannot be assigned to a span.
#[derive(Debug)]
pub struct SpanParentError(tracing_opentelemetry::SetParentError);

#[cfg(feature = "otel-traces")]
impl std::fmt::Display for SpanParentError {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        self.0.fmt(formatter)
    }
}

#[cfg(feature = "otel-traces")]
impl std::error::Error for SpanParentError {}

#[cfg(feature = "otel-traces")]
/// Extracts trace context using the installed process-level propagation codec.
///
/// Prefer [`extract_context_with_handle`] unless policy was checked by the caller.
fn extract_context<T>(properties: &T) -> opentelemetry::Context
where
    T: TracePropertyReader + ?Sized,
{
    opentelemetry::global::get_text_map_propagator(|propagator| {
        propagator.extract(&MessagePropertyExtractor::new(properties))
    })
}

#[cfg(feature = "otel-traces")]
/// Sets a span's parent when the explicit handle permits message propagation.
pub fn set_span_parent_from_properties_with_handle<T>(
    handle: &crate::TelemetryHandle,
    span: &tracing::Span,
    properties: &T,
) -> Result<(), SpanParentError>
where
    T: TracePropertyReader + ?Sized,
{
    let policy = handle.trace_policy();
    if !policy.enabled || !policy.propagate_context {
        return Ok(());
    }

    use tracing_opentelemetry::OpenTelemetrySpanExt;

    let parent_context = extract_context(properties);
    span.set_parent(parent_context).map_err(SpanParentError)
}

#[cfg(feature = "otel-traces")]
/// Records a failed span-parent assignment without exposing propagated message properties.
///
/// `operation` must be a fixed, low-cardinality component label.
pub fn record_span_parent_assignment_error(
    handle: &crate::TelemetryHandle,
    operation: &'static str,
    error: SpanParentError,
) {
    if !handle.trace_policy().enabled {
        return;
    }

    use tracing_opentelemetry::SetParentError;

    match error.0 {
        SetParentError::SpanDisabled => {
            tracing::debug!(
                target: "rocketmq_observability",
                operation,
                failure = "span_disabled",
                "skipped remote span-parent assignment because the span is disabled"
            );
        }
        SetParentError::LayerNotFound => {
            tracing::warn!(
                target: "rocketmq_observability",
                operation,
                failure = "opentelemetry_layer_not_found",
                "failed to assign the remote span parent because the OpenTelemetry layer is unavailable"
            );
        }
        SetParentError::AlreadyStarted => {
            tracing::warn!(
                target: "rocketmq_observability",
                operation,
                failure = "span_already_started",
                "failed to assign the remote span parent because the span has already started"
            );
        }
    }
}

#[cfg(feature = "otel-traces")]
fn add_current_span_event(name: &'static str, attributes: Vec<opentelemetry::KeyValue>) {
    use tracing_opentelemetry::OpenTelemetrySpanExt;

    tracing::Span::current().add_event(name, attributes);
}

#[cfg(feature = "otel-traces")]
pub fn add_current_span_event_with_status(handle: &crate::TelemetryHandle, name: &'static str, status: &'static str) {
    if !handle.trace_policy().enabled {
        return;
    }

    add_current_span_event(
        name,
        vec![opentelemetry::KeyValue::new(
            "rocketmq.messaging.status",
            status.to_owned(),
        )],
    );
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn hash_map_properties_like_reads_and_writes_standard_headers() {
        let mut properties = HashMap::new();

        properties.put_property(
            TRACEPARENT,
            "00-4bf92f3577b34da6a3ce929d0e0e4736-00f067aa0ba902b7-01".to_owned(),
        );

        assert_eq!(
            properties.get_property(TRACEPARENT),
            Some("00-4bf92f3577b34da6a3ce929d0e0e4736-00f067aa0ba902b7-01")
        );
    }

    #[cfg(feature = "otel-traces")]
    #[test]
    fn context_propagation_policy_is_isolated_between_handles() {
        use opentelemetry::trace::TraceContextExt;

        install_trace_context_propagators();
        let mut properties = rocketmq_model::message::Properties::from_text(
            "traceparent\u{1}00-4bf92f3577b34da6a3ce929d0e0e4736-00f067aa0ba902b7-01\u{2}".into(),
        )
        .unwrap();
        properties.set(TRACESTATE, "vendor=one").unwrap();

        let enabled_handle = trace_handle(true);
        let disabled_handle = trace_handle(false);
        let enabled_context = extract_context_with_handle(&enabled_handle, &properties);
        let disabled_context = extract_context_with_handle(&disabled_handle, &properties);

        assert_eq!(
            enabled_context.span().span_context().trace_state().header(),
            "vendor=one"
        );
        assert!(enabled_context.span().span_context().is_valid());
        assert!(!disabled_context.span().span_context().is_valid());
        assert!(enabled_handle.trace_policy().propagate_context);
        assert!(!disabled_handle.trace_policy().propagate_context);
    }

    #[cfg(feature = "otel-traces")]
    fn trace_handle(propagate_context: bool) -> crate::TelemetryHandle {
        let mut config = crate::ObservabilityConfig {
            enabled: true,
            ..crate::ObservabilityConfig::default()
        };
        config.traces.enabled = true;
        config.traces.propagate_context = propagate_context;

        #[cfg(feature = "otel-metrics")]
        {
            crate::TelemetryHandle::active(&config, None)
        }
        #[cfg(not(feature = "otel-metrics"))]
        {
            crate::TelemetryHandle::active(&config)
        }
    }

    #[cfg(feature = "otel-traces")]
    #[test]
    fn producer_propagation_preserves_wire_text_and_decoder_metadata() {
        use rocketmq_model::common::message::message_single::Message;
        use rocketmq_model::message::Properties;

        const WIRE: &str = "k\u{1}one\u{2}bare\u{2}propertiesString\u{1}real\u{2}k\u{1}two";
        const PARENT: &str = "00-4bf92f3577b34da6a3ce929d0e0e4736-00f067aa0ba902b7-01";
        install_trace_context_propagators();
        let enabled = trace_handle(true);
        let context_properties =
            HashMap::from([(TRACEPARENT.into(), PARENT.into()), (TRACESTATE.into(), "app=a".into())]);
        let _attached = extract_context_with_handle(&enabled, &context_properties).attach();
        let mut message = Message::default();
        *message.properties_mut() = Properties::from_text(WIRE.into()).unwrap().into();
        message.properties_mut().set_decoded_raw_text(WIRE.into());
        for disabled in [crate::TelemetryHandle::noop(), trace_handle(false)] {
            inject_current_context_into_message(&disabled, &mut message).unwrap();
            assert_eq!(message.properties().as_wire().unwrap().to_wire_string(), WIRE);
        }
        inject_current_context_into_message(&enabled, &mut message).unwrap();
        let wire = message.properties().as_wire().unwrap();
        assert!(wire.to_wire_string().starts_with(&format!("{WIRE}\u{2}")));
        assert_eq!(wire.get("propertiesString"), Some("real"));
        assert_eq!(wire.get(TRACEPARENT), Some(PARENT));
        assert_eq!(wire.get(TRACESTATE), Some("app=a"));
        assert_eq!(message.properties().get_str("propertiesString"), Some(WIRE));
        let before_retry = wire.to_wire_string();
        inject_current_context_into_message(&enabled, &mut message).unwrap();
        assert_eq!(message.properties().as_wire().unwrap().to_wire_string(), before_retry);

        // The first length leaves exactly enough space for traceparent; the second leaves none.
        let parent_bytes = TRACEPARENT.len() + PARENT.len() + 2;
        for remaining in [parent_bytes, 0] {
            let full = format!("k\u{1}{}\u{2}", "v".repeat(65_532 - remaining));
            *message.properties_mut() = Properties::from_text(full.clone().into()).unwrap().into();
            assert_eq!(
                inject_current_context_into_message(&enabled, &mut message),
                Err(rocketmq_model::message::PropertyError::TooLong)
            );
            assert_eq!(message.properties().as_wire().unwrap().to_wire_string(), full.as_str());
        }
    }

    #[cfg(feature = "otel-traces")]
    #[test]
    fn arbitrary_baggage_is_never_persisted_in_message_properties() {
        use opentelemetry::baggage::BaggageExt;

        install_trace_context_propagators();
        let context = opentelemetry::Context::current_with_baggage([opentelemetry::KeyValue::new(
            "authorization",
            "secret-token",
        )]);
        let _attached = context.attach();
        let mut properties = HashMap::new();

        inject_current_context_with_handle(&trace_handle(true), &mut properties);

        assert_eq!(properties.get_property("baggage"), None);
        assert!(!properties.values().any(|value| value.contains("secret-token")));
    }
}

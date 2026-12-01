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

use crate::TelemetryHandle;

/// The two independently timed send populations. Only admitted, single-topic
/// synchronous producer calls and authorized Proxy forwards enter these spans.
#[derive(Clone, Copy)]
pub enum SendStage {
    ProducerSync,
    ProxyForward,
}

pub fn span(handle: &TelemetryHandle, stage: SendStage, topic: &str) -> tracing::Span {
    #[cfg(feature = "otel-traces")]
    {
        let Some(ppm) = handle.trace_root_sampling_ppm() else {
            return tracing::Span::none();
        };
        if topic.is_empty()
            || topic.len() > 255
            || topic == "other"
            || !topic
                .bytes()
                .all(|b| b.is_ascii_alphanumeric() || matches!(b, b'.' | b'-' | b'_' | b'%' | b':'))
            || !handle.metric_label_policy().allow_metric_label("topic", topic)
        {
            return tracing::Span::none();
        }
        let stage = match stage {
            SendStage::ProducerSync => "producer_sync",
            SendStage::ProxyForward => "proxy_forward",
        };
        tracing::info_span!(
            "rocketmq.send.stage",
            rocketmq.send.stage = stage,
            rocketmq.send.topic = topic,
            rocketmq.send.root_sampling_ppm = u64::from(ppm),
            rocketmq.send.outcome = tracing::field::Empty
        )
    }
    #[cfg(not(feature = "otel-traces"))]
    {
        let _ = (handle, stage, topic);
        tracing::Span::none()
    }
}

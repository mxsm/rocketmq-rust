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

use std::collections::HashMap;
use std::fmt;

use serde::Deserialize;
use serde::Serialize;

#[derive(Clone, Serialize, Deserialize)]
#[serde(default)]
pub struct ObservabilityConfig {
    pub enabled: bool,
    pub service_name: String,
    pub service_namespace: String,
    pub service_instance_id: String,
    pub service_version: String,
    pub environment: String,
    pub cluster: String,
    pub node_type: String,
    pub node_id: String,
    pub metrics: MetricsConfig,
    pub traces: TracesConfig,
    pub logs: LogsConfig,
    pub otlp: OtlpConfig,
    pub prometheus: PrometheusConfig,
    pub subscriber_install_policy: SubscriberInstallPolicy,
    pub resource_attributes: HashMap<String, String>,
}

impl fmt::Debug for ObservabilityConfig {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter
            .debug_struct("ObservabilityConfig")
            .field("enabled", &self.enabled)
            .field("service_name", &self.service_name)
            .field("service_namespace", &self.service_namespace)
            .field("service_instance_id_configured", &!self.service_instance_id.is_empty())
            .field("service_version", &self.service_version)
            .field("environment", &self.environment)
            .field("cluster", &self.cluster)
            .field("node_type", &self.node_type)
            .field("node_id", &self.node_id)
            .field("metrics", &self.metrics)
            .field("traces", &self.traces)
            .field("logs", &self.logs)
            .field("otlp", &self.otlp)
            .field("prometheus", &self.prometheus)
            .field("subscriber_install_policy", &self.subscriber_install_policy)
            .field("resource_attributes_count", &self.resource_attributes.len())
            .finish()
    }
}

#[derive(Debug, Clone, Default, Serialize, Deserialize)]
#[serde(default)]
pub struct TelemetryBootstrapConfig {
    pub observability: ObservabilityConfig,
    pub logging: LoggingConfig,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(default)]
pub struct LoggingConfig {
    pub enabled: bool,
    pub filter: String,
    pub console: ConsoleLogConfig,
    pub file: FileLogConfig,
    pub reload: ReloadConfig,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(default)]
pub struct ConsoleLogConfig {
    pub enabled: bool,
    pub format: LogFormat,
    pub ansi: bool,
    pub target: bool,
    pub thread_ids: bool,
    pub thread_names: bool,
    pub line_number: bool,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(default)]
pub struct FileLogConfig {
    pub enabled: bool,
    pub directory: String,
    pub file_name_prefix: String,
    pub rotation: LogRotation,
    pub format: LogFormat,
    pub non_blocking: NonBlockingLogConfig,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(default)]
pub struct NonBlockingLogConfig {
    pub buffered_lines_limit: usize,
    pub lossy: bool,
}

#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(default)]
pub struct ReloadConfig {
    pub enabled: bool,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(default)]
pub struct MetricsConfig {
    pub enabled: bool,
    pub exporter: MetricsExporter,
    pub export_interval_millis: u64,
    pub export_timeout_millis: u64,
    pub cardinality_limit: usize,
    pub sample_ratio: f64,
    pub topic_label_enabled: bool,
    pub consumer_group_label_enabled: bool,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(default)]
pub struct TracesConfig {
    pub enabled: bool,
    pub exporter: TraceExporter,
    pub sample_ratio: f64,
    pub propagate_context: bool,
    pub record_message_id: bool,
    pub record_message_keys: bool,
    pub record_body_size: bool,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(default)]
pub struct LogsConfig {
    pub enabled: bool,
    pub exporter: LogsExporter,
}

#[derive(Clone, Serialize, Deserialize)]
#[serde(default)]
pub struct OtlpConfig {
    pub endpoint: String,
    pub protocol: OtlpProtocol,
    pub headers: HashMap<String, String>,
    pub timeout_millis: u64,
}

impl fmt::Debug for OtlpConfig {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter
            .debug_struct("OtlpConfig")
            .field("endpoint_configured", &!self.endpoint.is_empty())
            .field("protocol", &self.protocol)
            .field("headers_count", &self.headers.len())
            .field("timeout_millis", &self.timeout_millis)
            .finish()
    }
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(default)]
pub struct PrometheusConfig {
    pub host: String,
    pub port: u16,
    pub path: String,
}

#[derive(Clone, Default, PartialEq, Serialize, Deserialize)]
#[serde(default, rename_all = "camelCase", deny_unknown_fields)]
pub struct ObservabilityOverrides {
    pub environment: Option<String>,
    pub service_instance_id: Option<String>,
    pub resource_attributes: Option<HashMap<String, String>>,
    pub metrics: MetricsOverrides,
    pub traces: TracesOverrides,
    pub logs: LogsOverrides,
    pub otlp: OtlpOverrides,
    pub prometheus: PrometheusOverrides,
}

impl fmt::Debug for ObservabilityOverrides {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter
            .debug_struct("ObservabilityOverrides")
            .field("environment_configured", &self.environment.is_some())
            .field("service_instance_id_configured", &self.service_instance_id.is_some())
            .field(
                "resource_attributes_count",
                &self.resource_attributes.as_ref().map(HashMap::len),
            )
            .field("metrics", &self.metrics)
            .field("traces", &self.traces)
            .field("logs", &self.logs)
            .field("otlp", &self.otlp)
            .field("prometheus", &self.prometheus)
            .finish()
    }
}

#[derive(Debug, Clone, Default, PartialEq, Serialize, Deserialize)]
#[serde(default, rename_all = "camelCase", deny_unknown_fields)]
pub struct MetricsOverrides {
    pub exporter: Option<MetricsExporter>,
    pub export_interval_millis: Option<u64>,
    pub export_timeout_millis: Option<u64>,
    pub cardinality_limit: Option<usize>,
    pub sample_ratio: Option<f64>,
    pub topic_label_enabled: Option<bool>,
    pub consumer_group_label_enabled: Option<bool>,
}

#[derive(Debug, Clone, Default, PartialEq, Serialize, Deserialize)]
#[serde(default, rename_all = "camelCase", deny_unknown_fields)]
pub struct TracesOverrides {
    pub exporter: Option<TraceExporter>,
    pub sample_ratio: Option<f64>,
    pub propagate_context: Option<bool>,
    pub record_message_id: Option<bool>,
    pub record_message_keys: Option<bool>,
    pub record_body_size: Option<bool>,
}

#[derive(Debug, Clone, Default, PartialEq, Serialize, Deserialize)]
#[serde(default, rename_all = "camelCase", deny_unknown_fields)]
pub struct LogsOverrides {
    pub exporter: Option<LogsExporter>,
}

#[derive(Clone, Default, PartialEq, Serialize, Deserialize)]
#[serde(default, rename_all = "camelCase", deny_unknown_fields)]
pub struct OtlpOverrides {
    pub endpoint: Option<String>,
    pub protocol: Option<OtlpProtocol>,
    pub headers: Option<HashMap<String, String>>,
    pub timeout_millis: Option<u64>,
}

impl fmt::Debug for OtlpOverrides {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter
            .debug_struct("OtlpOverrides")
            .field("endpoint_configured", &self.endpoint.is_some())
            .field("protocol", &self.protocol)
            .field("headers_count", &self.headers.as_ref().map(HashMap::len))
            .field("timeout_millis", &self.timeout_millis)
            .finish()
    }
}

#[derive(Debug, Clone, Default, PartialEq, Serialize, Deserialize)]
#[serde(default, rename_all = "camelCase", deny_unknown_fields)]
pub struct PrometheusOverrides {
    pub host: Option<String>,
    pub port: Option<u16>,
    pub path: Option<String>,
}

impl ObservabilityOverrides {
    /// Applies file overrides to the service configuration. `serviceInstanceId` can
    /// replace `service_instance_id`. The service name, namespace and version stay unchanged.
    ///
    /// Omitted settings retain their base values except for derived flags. Configured maps
    /// replace the corresponding base maps. A supplied exporter sets its signal's enabled
    /// state. The top-level `enabled` flag is always recomputed from metrics, traces and logs.
    pub fn apply_to(&self, target: &mut ObservabilityConfig) {
        if let Some(environment) = &self.environment {
            target.environment = environment.clone();
        }
        if let Some(service_instance_id) = &self.service_instance_id {
            target.service_instance_id = service_instance_id.clone();
        }
        if let Some(resource_attributes) = &self.resource_attributes {
            target.resource_attributes = resource_attributes.clone();
        }

        if let Some(exporter) = self.metrics.exporter {
            target.metrics.exporter = exporter;
            target.metrics.enabled = exporter.is_enabled();
        }
        if let Some(export_interval_millis) = self.metrics.export_interval_millis {
            target.metrics.export_interval_millis = export_interval_millis;
        }
        if let Some(export_timeout_millis) = self.metrics.export_timeout_millis {
            target.metrics.export_timeout_millis = export_timeout_millis;
        }
        if let Some(cardinality_limit) = self.metrics.cardinality_limit {
            target.metrics.cardinality_limit = cardinality_limit;
        }
        if let Some(sample_ratio) = self.metrics.sample_ratio {
            target.metrics.sample_ratio = sample_ratio;
        }
        if let Some(topic_label_enabled) = self.metrics.topic_label_enabled {
            target.metrics.topic_label_enabled = topic_label_enabled;
        }
        if let Some(consumer_group_label_enabled) = self.metrics.consumer_group_label_enabled {
            target.metrics.consumer_group_label_enabled = consumer_group_label_enabled;
        }

        if let Some(exporter) = self.traces.exporter {
            target.traces.exporter = exporter;
            target.traces.enabled = !matches!(exporter, TraceExporter::Disable);
        }
        if let Some(sample_ratio) = self.traces.sample_ratio {
            target.traces.sample_ratio = sample_ratio;
        }
        if let Some(propagate_context) = self.traces.propagate_context {
            target.traces.propagate_context = propagate_context;
        }
        if let Some(record_message_id) = self.traces.record_message_id {
            target.traces.record_message_id = record_message_id;
        }
        if let Some(record_message_keys) = self.traces.record_message_keys {
            target.traces.record_message_keys = record_message_keys;
        }
        if let Some(record_body_size) = self.traces.record_body_size {
            target.traces.record_body_size = record_body_size;
        }

        if let Some(exporter) = self.logs.exporter {
            target.logs.exporter = exporter;
            target.logs.enabled = !matches!(exporter, LogsExporter::Disable);
        }

        if let Some(endpoint) = &self.otlp.endpoint {
            target.otlp.endpoint = endpoint.clone();
        }
        if let Some(protocol) = self.otlp.protocol {
            target.otlp.protocol = protocol;
        }
        if let Some(headers) = &self.otlp.headers {
            target.otlp.headers = headers.clone();
        }
        if let Some(timeout_millis) = self.otlp.timeout_millis {
            target.otlp.timeout_millis = timeout_millis;
        }

        if let Some(host) = &self.prometheus.host {
            target.prometheus.host = host.clone();
        }
        if let Some(port) = self.prometheus.port {
            target.prometheus.port = port;
        }
        if let Some(path) = &self.prometheus.path {
            target.prometheus.path = path.clone();
        }

        target.enabled = target.metrics.enabled || target.traces.enabled || target.logs.enabled;
    }
}

#[derive(Debug, Clone, Copy, Serialize, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "snake_case")]
pub enum MetricsExporter {
    Disable,
    OtlpGrpc,
    Prometheus,
    Log,
}

impl MetricsExporter {
    pub const fn is_enabled(self) -> bool {
        !matches!(self, Self::Disable)
    }
}

#[derive(Debug, Clone, Copy, Serialize, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "snake_case")]
pub enum TraceExporter {
    Disable,
    OtlpGrpc,
    Log,
}

#[derive(Debug, Clone, Copy, Serialize, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "snake_case")]
pub enum LogsExporter {
    Disable,
    OtlpGrpc,
    Log,
}

#[derive(Debug, Clone, Copy, Serialize, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "snake_case")]
pub enum OtlpProtocol {
    Grpc,
    HttpBinary,
    HttpJson,
}

#[derive(Debug, Clone, Copy, Default, Serialize, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "snake_case")]
pub enum LogFormat {
    #[default]
    Compact,
    Pretty,
    Json,
}

#[derive(Debug, Clone, Copy, Default, Serialize, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "snake_case")]
pub enum LogRotation {
    Never,
    Hourly,
    #[default]
    Daily,
}

#[derive(Debug, Clone, Copy, Default, Serialize, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "snake_case")]
pub enum SubscriberInstallPolicy {
    Required,
    #[default]
    BestEffort,
}

#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct SubscriberInstallStatus {
    pub attempted: bool,
    pub installed: bool,
}

impl SubscriberInstallStatus {
    pub fn attempted(installed: bool) -> Self {
        Self {
            attempted: true,
            installed,
        }
    }
}

impl Default for ObservabilityConfig {
    fn default() -> Self {
        Self {
            enabled: false,
            service_name: "rocketmq-rust".to_string(),
            service_namespace: "rocketmq".to_string(),
            service_instance_id: String::new(),
            service_version: env!("CARGO_PKG_VERSION").to_string(),
            environment: "dev".to_string(),
            cluster: "DefaultCluster".to_string(),
            node_type: "unknown".to_string(),
            node_id: String::new(),
            metrics: MetricsConfig::default(),
            traces: TracesConfig::default(),
            logs: LogsConfig::default(),
            otlp: OtlpConfig::default(),
            prometheus: PrometheusConfig::default(),
            subscriber_install_policy: SubscriberInstallPolicy::default(),
            resource_attributes: HashMap::new(),
        }
    }
}

impl Default for LoggingConfig {
    fn default() -> Self {
        Self {
            enabled: true,
            filter: crate::log_filter::DEFAULT_LOG_FILTER.to_string(),
            console: ConsoleLogConfig::default(),
            file: FileLogConfig::default(),
            reload: ReloadConfig::default(),
        }
    }
}

impl Default for ConsoleLogConfig {
    fn default() -> Self {
        Self {
            enabled: true,
            format: LogFormat::Compact,
            ansi: true,
            target: true,
            thread_ids: true,
            thread_names: true,
            line_number: true,
        }
    }
}

impl Default for FileLogConfig {
    fn default() -> Self {
        Self {
            enabled: false,
            directory: "logs".to_string(),
            file_name_prefix: "rocketmq-rust".to_string(),
            rotation: LogRotation::Daily,
            format: LogFormat::Json,
            non_blocking: NonBlockingLogConfig::default(),
        }
    }
}

impl Default for NonBlockingLogConfig {
    fn default() -> Self {
        Self {
            buffered_lines_limit: 65_536,
            lossy: false,
        }
    }
}

impl Default for MetricsConfig {
    fn default() -> Self {
        Self {
            enabled: false,
            exporter: MetricsExporter::Disable,
            export_interval_millis: 30_000,
            export_timeout_millis: 3_000,
            cardinality_limit: 10_000,
            sample_ratio: 1.0,
            topic_label_enabled: true,
            consumer_group_label_enabled: true,
        }
    }
}

impl Default for TracesConfig {
    fn default() -> Self {
        Self {
            enabled: false,
            exporter: TraceExporter::Disable,
            sample_ratio: 0.01,
            propagate_context: true,
            record_message_id: false,
            record_message_keys: false,
            record_body_size: true,
        }
    }
}

impl Default for LogsConfig {
    fn default() -> Self {
        Self {
            enabled: false,
            exporter: LogsExporter::Disable,
        }
    }
}

impl Default for OtlpConfig {
    fn default() -> Self {
        Self {
            endpoint: "http://127.0.0.1:4317".to_string(),
            protocol: OtlpProtocol::Grpc,
            headers: HashMap::new(),
            timeout_millis: 3_000,
        }
    }
}

impl Default for PrometheusConfig {
    fn default() -> Self {
        Self {
            host: "127.0.0.1".to_string(),
            port: 5557,
            path: "/metrics".to_string(),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    const ENDPOINT_CANARY: &str = "https://collector.invalid:4317/v1/traces?token=ENDPOINT_CANARY";
    const HEADER_KEY_CANARY: &str = "x-header-key-canary";
    const HEADER_VALUE_CANARY: &str = "Bearer HEADER_VALUE_CANARY";
    const RESOURCE_KEY_CANARY: &str = "resource.key.canary";
    const RESOURCE_VALUE_CANARY: &str = "RESOURCE_VALUE_CANARY";

    fn assert_sensitive_debug_values_are_absent(output: &str) {
        for canary in [
            ENDPOINT_CANARY,
            HEADER_KEY_CANARY,
            HEADER_VALUE_CANARY,
            RESOURCE_KEY_CANARY,
            RESOURCE_VALUE_CANARY,
        ] {
            assert!(!output.contains(canary), "Debug output exposed {canary}: {output}");
        }
    }

    #[test]
    fn observability_config_debug_redacts_otlp_and_resource_values() {
        let mut config = ObservabilityConfig::default();
        config.otlp.endpoint = ENDPOINT_CANARY.to_string();
        config
            .otlp
            .headers
            .insert(HEADER_KEY_CANARY.to_string(), HEADER_VALUE_CANARY.to_string());
        config
            .resource_attributes
            .insert(RESOURCE_KEY_CANARY.to_string(), RESOURCE_VALUE_CANARY.to_string());

        let otlp_debug = format!("{:?}", config.otlp);
        let config_debug = format!("{config:?}");

        assert_sensitive_debug_values_are_absent(&otlp_debug);
        assert_sensitive_debug_values_are_absent(&config_debug);
        assert!(otlp_debug.contains("endpoint_configured"));
        assert!(otlp_debug.contains("headers_count"));
        assert!(config_debug.contains("resource_attributes_count"));
    }

    #[test]
    fn observability_overrides_debug_redacts_otlp_and_resource_values() {
        let overrides = ObservabilityOverrides {
            resource_attributes: Some(HashMap::from([(
                RESOURCE_KEY_CANARY.to_string(),
                RESOURCE_VALUE_CANARY.to_string(),
            )])),
            otlp: OtlpOverrides {
                endpoint: Some(ENDPOINT_CANARY.to_string()),
                headers: Some(HashMap::from([(
                    HEADER_KEY_CANARY.to_string(),
                    HEADER_VALUE_CANARY.to_string(),
                )])),
                ..OtlpOverrides::default()
            },
            ..ObservabilityOverrides::default()
        };

        let otlp_debug = format!("{:?}", overrides.otlp);
        let overrides_debug = format!("{overrides:?}");

        assert_sensitive_debug_values_are_absent(&otlp_debug);
        assert_sensitive_debug_values_are_absent(&overrides_debug);
        assert!(otlp_debug.contains("endpoint_configured"));
        assert!(otlp_debug.contains("headers_count"));
        assert!(overrides_debug.contains("resource_attributes_count"));
    }

    #[test]
    fn default_config_is_disabled_and_local_only() {
        let config = ObservabilityConfig::default();

        assert!(!config.enabled);
        assert!(!config.metrics.enabled);
        assert!(!config.traces.enabled);
        assert!((config.metrics.sample_ratio - 1.0).abs() < f64::EPSILON);
        assert_eq!(config.prometheus.host, "127.0.0.1");
        assert!(!config.traces.record_message_id);
        assert!(!config.traces.record_message_keys);
        assert_eq!(config.subscriber_install_policy, SubscriberInstallPolicy::BestEffort);
    }

    #[test]
    fn subscriber_install_policy_uses_snake_case_serde() {
        let policy = serde_json::from_str::<SubscriberInstallPolicy>("\"required\"")
            .expect("required policy should deserialize");

        assert_eq!(policy, SubscriberInstallPolicy::Required);
        assert_eq!(
            serde_json::to_string(&SubscriberInstallPolicy::BestEffort).expect("policy should serialize"),
            "\"best_effort\""
        );
    }

    #[test]
    fn logging_config_defaults_to_console_info_filter() {
        let config = LoggingConfig::default();

        assert!(config.enabled);
        assert_eq!(config.filter, "info");
        assert!(config.console.enabled);
        assert_eq!(config.console.format, LogFormat::Compact);
        assert!(config.console.ansi);
        assert!(config.console.target);
        assert!(config.console.thread_ids);
        assert!(config.console.thread_names);
        assert!(config.console.line_number);
        assert!(!config.file.enabled);
        assert_eq!(config.file.rotation, LogRotation::Daily);
        assert_eq!(config.file.format, LogFormat::Json);
        assert_eq!(config.file.non_blocking.buffered_lines_limit, 65_536);
        assert!(!config.file.non_blocking.lossy);
        assert!(!config.reload.enabled);
    }

    #[test]
    fn logging_config_serde_roundtrip_preserves_enums() {
        let config = LoggingConfig {
            filter: "rocketmq_store=debug,rocketmq_transport=warn".to_string(),
            console: ConsoleLogConfig {
                format: LogFormat::Pretty,
                ..ConsoleLogConfig::default()
            },
            file: FileLogConfig {
                enabled: true,
                rotation: LogRotation::Hourly,
                format: LogFormat::Json,
                non_blocking: NonBlockingLogConfig {
                    buffered_lines_limit: 4_096,
                    lossy: true,
                },
                ..FileLogConfig::default()
            },
            reload: ReloadConfig { enabled: true },
            ..LoggingConfig::default()
        };

        let payload = serde_json::to_string(&config).expect("logging config should serialize");
        assert!(payload.contains("\"pretty\""));
        assert!(payload.contains("\"hourly\""));

        let decoded = serde_json::from_str::<LoggingConfig>(&payload).expect("logging config should deserialize");

        assert_eq!(decoded, config);
    }

    #[test]
    fn invalid_logging_enum_values_are_rejected() {
        assert!(serde_json::from_str::<LogFormat>("\"camelCase\"").is_err());
        assert!(serde_json::from_str::<LogRotation>("\"weekly\"").is_err());
    }

    #[test]
    fn telemetry_bootstrap_default_keeps_observability_disabled_and_logging_ready() {
        let config = TelemetryBootstrapConfig::default();

        assert!(!config.observability.enabled);
        assert!(config.logging.enabled);
        assert!(config.logging.console.enabled);
        assert!(!config.logging.file.enabled);
    }
}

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

use futures::FutureExt;
use rocketmq_protocol::protocol::remoting_command_defaults::application_remoting_command_factory;
use rocketmq_runtime::heap_future;
use rocketmq_runtime::ChildServiceContext;
use rocketmq_runtime::ServiceLifecycle;
use rocketmq_runtime::ShutdownDeadline;
use rocketmq_runtime::ShutdownReason;
use rocketmq_runtime::ShutdownReport;
use std::future;
use std::future::Future;
use std::sync::atomic::AtomicUsize;
use std::sync::atomic::Ordering;
use std::sync::Arc;
use std::time::Duration;

#[cfg(feature = "cluster-mode")]
use crate::auth::build_cluster_acl_signer;
use crate::auth::ProxyAuthRuntime;
#[cfg(feature = "cluster-mode")]
use crate::cluster::ClusterBrokerRemotingAdapter;
#[cfg(feature = "cluster-mode")]
use crate::cluster::ClusterClient;
#[cfg(feature = "cluster-mode")]
use crate::cluster::ClusterCommandGateway;
use crate::config::ProxyConfig;
use crate::config::ProxyMode;
use crate::dependency_health::{DependencyHealth, DependencyHealthMonitor};
use crate::error::canonical;
use crate::error::ProxyError;
use crate::error::ProxyResult;
use crate::grpc::server;
use crate::grpc::ProxyGrpcService;
#[cfg(feature = "local-mode")]
use crate::local::local_components_from_config_with_service_context;
#[cfg(feature = "local-mode")]
use crate::local::LocalBrokerRemotingAdapter;
use crate::observability::ProxyHookChain;
use crate::observability::ProxyMetrics;
use crate::processor::DefaultMessagingProcessor;
use crate::processor::MessagingProcessor;
use crate::remoting;
use crate::remoting::ProxyRemotingRequestHandler;
#[cfg(feature = "cluster-mode")]
use crate::service::ClusterServiceManager;
use crate::service::MetadataService;
use crate::service::ServiceManager;
use crate::session::ClientSessionRegistry;

/// Aggregates listener startup reports before requesting lifecycle readiness.
///
/// Clones share one countdown. Each enabled listener must report once through
/// [`Self::listener_bound`]; the counter tracks reports, not listener identities.
/// Reports do not wait for other listeners. Dependency health and maintenance
/// readiness are managed separately by the lifecycle.
#[derive(Clone)]
struct ListenerReadinessGate {
    lifecycle: ServiceLifecycle,
    remaining_listener_count: Arc<AtomicUsize>,
}

/// Dependencies used to assemble a Proxy runtime.
///
/// Includes a service manager, optional broker remoting handler, and optional child context.
struct ProxyRuntimeDependencies {
    service_manager: Arc<dyn ServiceManager>,
    broker_remoting_handler:
        Option<Arc<dyn ProxyRemotingRequestHandler<Response = rocketmq_transport::api::EmbeddedDispatchResult>>>,
    dependency_service_context: Option<ChildServiceContext>,
}

#[derive(Debug)]
struct ProxyShutdownFailures {
    failures: Vec<ProxyError>,
}

impl std::fmt::Display for ProxyShutdownFailures {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter.write_str("multiple Proxy component shutdown failures")
    }
}

impl std::error::Error for ProxyShutdownFailures {
    fn source(&self) -> Option<&(dyn std::error::Error + 'static)> {
        self.failures.first().map(|failure| failure as _)
    }
}

impl ListenerReadinessGate {
    /// Creates a gate expecting `required_listener_count` listener reports.
    ///
    /// The Proxy runtime supplies one report for gRPC alone or two for gRPC plus
    /// Remoting. Cloned gates share the remaining report count.
    fn new(lifecycle: ServiceLifecycle, required_listener_count: usize) -> Self {
        Self {
            lifecycle,
            remaining_listener_count: Arc::new(AtomicUsize::new(required_listener_count)),
        }
    }

    /// Records one bound listener without waiting for the remaining listeners.
    ///
    /// The final expected report calls [`ServiceLifecycle::mark_ready`].
    /// Intermediate reports only decrement the countdown and do not check the
    /// lifecycle state.
    ///
    /// # Errors
    ///
    /// Returns an error if the countdown is exhausted or if the final report's
    /// readiness transition is rejected, such as after shutdown or failure begins.
    fn listener_bound(&self) -> ProxyResult<()> {
        let previous_remaining_count = self
            .remaining_listener_count
            .try_update(Ordering::AcqRel, Ordering::Acquire, |remaining_count| {
                remaining_count.checked_sub(1)
            })
            .map_err(|_| ProxyError::Transport {
                message: "Proxy listener readiness was published more than once".to_string(),
            })?;
        if previous_remaining_count == 1 {
            self.lifecycle
                .mark_ready()
                .map_err(|error| ProxyError::from(canonical::transport_unavailable_with_source(error)))?;
        }
        Ok(())
    }
}

/// Publishes a listener startup report when a readiness gate is present.
///
/// An absent gate is a successful no-op that leaves the lifecycle unchanged.
///
/// # Errors
///
/// Propagates errors from [`ListenerReadinessGate::listener_bound`].
fn publish_listener_ready(readiness_gate: Option<ListenerReadinessGate>) -> ProxyResult<()> {
    match readiness_gate {
        Some(readiness_gate) => readiness_gate.listener_bound(),
        None => Ok(()),
    }
}

fn require_healthy_grpc_shutdown(report: server::ProxyGrpcServerShutdownReport) -> ProxyResult<()> {
    if report.is_healthy() {
        Ok(())
    } else {
        Err(ProxyError::Transport {
            message: "Proxy gRPC shutdown report is unhealthy".to_string(),
        })
    }
}

fn require_healthy_remoting_shutdown(report: Option<rocketmq_runtime::ShutdownReport>) -> ProxyResult<()> {
    match report {
        Some(report) if report.is_healthy() => Ok(()),
        Some(report) => Err(ProxyError::Transport {
            message: format!("Proxy remoting shutdown report is unhealthy: {}", report.to_json()),
        }),
        None => Err(ProxyError::Transport {
            message: "Proxy remoting server stopped without a shutdown report".to_string(),
        }),
    }
}

pub struct ProxyRuntimeBuilder {
    config: ProxyConfig,
    service_manager: Option<Arc<dyn ServiceManager>>,
    session_registry: Option<ClientSessionRegistry>,
    auth_runtime: Option<ProxyAuthRuntime>,
    hooks: Option<ProxyHookChain>,
    metrics: Option<ProxyMetrics>,
    telemetry: rocketmq_observability::TelemetryHandle,
    broker_remoting_handler:
        Option<Arc<dyn ProxyRemotingRequestHandler<Response = rocketmq_transport::api::EmbeddedDispatchResult>>>,
    service_context: ChildServiceContext,
    diagnostics_sources: rocketmq_observability::RuntimeDiagnosticsSources,
}

fn require_healthy_component_shutdown(component: &'static str, report: ShutdownReport) -> ProxyResult<()> {
    if report.is_healthy() {
        Ok(())
    } else {
        Err(ProxyError::Transport {
            message: format!("{component} shutdown report is unhealthy: {}", report.to_json()),
        })
    }
}

impl ProxyRuntimeBuilder {
    fn new(
        config: ProxyConfig,
        service_context: ChildServiceContext,
        telemetry: rocketmq_observability::TelemetryHandle,
    ) -> Self {
        Self {
            config,
            service_manager: None,
            session_registry: None,
            auth_runtime: None,
            hooks: None,
            metrics: None,
            telemetry,
            broker_remoting_handler: None,
            service_context,
            diagnostics_sources: rocketmq_observability::RuntimeDiagnosticsSources::default(),
        }
    }

    pub fn with_service_manager(mut self, service_manager: Arc<dyn ServiceManager>) -> Self {
        self.service_manager = Some(service_manager);
        self
    }

    pub fn with_session_registry(mut self, session_registry: ClientSessionRegistry) -> Self {
        self.session_registry = Some(session_registry);
        self
    }

    pub fn with_auth_runtime(mut self, auth_runtime: ProxyAuthRuntime) -> Self {
        self.auth_runtime = Some(auth_runtime);
        self
    }

    pub fn with_hooks(mut self, hooks: ProxyHookChain) -> Self {
        self.hooks = Some(hooks);
        self
    }

    pub fn with_metrics(mut self, metrics: ProxyMetrics) -> Self {
        self.metrics = Some(metrics);
        self
    }

    /// Connects the fixed gRPC housekeeping job to caller-owned diagnostics.
    pub fn with_runtime_diagnostics_sources(
        mut self,
        sources: rocketmq_observability::RuntimeDiagnosticsSources,
    ) -> Self {
        self.diagnostics_sources = sources;
        self
    }

    /// Sets the broker handler for decoded Remoting commands delegated to an embedded or remote Broker.
    ///
    /// The handler returns [`rocketmq_transport::api::EmbeddedDispatchResult`] and is used alongside
    /// a custom [`ServiceManager`] supplied through [`Self::with_service_manager`]. Without an
    /// injected service manager, automatic dependency construction selects the mode-specific
    /// adapter and ignores this override. An injected service manager without a handler leaves
    /// broker-routed Remoting requests unsupported.
    pub fn with_broker_remoting_handler(
        mut self,
        broker_remoting_handler: Arc<
            dyn ProxyRemotingRequestHandler<Response = rocketmq_transport::api::EmbeddedDispatchResult>,
        >,
    ) -> Self {
        self.broker_remoting_handler = Some(broker_remoting_handler);
        self
    }

    /// Compatibility wrapper for [`Self::with_broker_remoting_handler`].
    #[deprecated(note = "Use with_broker_remoting_handler instead")]
    pub fn with_remoting_backend(
        self,
        broker_remoting_handler: Arc<
            dyn ProxyRemotingRequestHandler<Response = rocketmq_transport::api::EmbeddedDispatchResult>,
        >,
    ) -> Self {
        self.with_broker_remoting_handler(broker_remoting_handler)
    }

    pub fn build(self) -> ProxyResult<ProxyRuntime<DefaultMessagingProcessor>> {
        self.build_inner()
    }

    fn build_inner(self) -> ProxyResult<ProxyRuntime<DefaultMessagingProcessor>> {
        self.config.dependency_health.validate()?;
        #[cfg(feature = "cluster-mode")]
        if self.config.mode == ProxyMode::Cluster {
            self.config.cluster.validate_tls()?;
        }
        if self.config.remoting.enabled {
            self.config.remoting.validate()?;
        }
        let grpc_guards = ProxyGrpcService::<DefaultMessagingProcessor>::try_execution_guards(&self.config)?;
        let service_context = self.service_context.clone();
        let telemetry = self.telemetry.clone();
        let local_mode_supported = true;
        let metrics = self
            .metrics
            .unwrap_or_else(|| ProxyMetrics::from_telemetry(&telemetry, &self.config));
        #[cfg(any(feature = "observability", feature = "otel-traces"))]
        let transport_telemetry = rocketmq_transport::api::TransportTelemetry::from_handle(&telemetry);
        #[cfg(not(any(feature = "observability", feature = "otel-traces")))]
        let transport_telemetry = rocketmq_transport::api::TransportTelemetry::noop();
        let dependencies = match self.service_manager {
            Some(service_manager) => ProxyRuntimeDependencies {
                service_manager,
                broker_remoting_handler: self.broker_remoting_handler,
                dependency_service_context: None,
            },
            None => build_proxy_runtime_dependencies(&self.config, &service_context, telemetry.clone())?,
        };
        let auth_metadata_service = Some(dependencies.service_manager.metadata_service());
        let session_registry = self.session_registry.unwrap_or_default();
        let resource_metrics = rocketmq_observability::metrics::resource::ResourceStabilityMetrics::from_handle(
            &telemetry,
            rocketmq_observability::PROXY_METER_SCOPE,
        );
        let response_guards = grpc_guards.guards.clone();
        let response_capacity_items = self.config.runtime.consumer_response_permits as u64;
        let response_capacity_bytes = self.config.runtime.consumer_response_bytes as u64;
        resource_metrics.register_queue("proxy-grpc", "consumer-response", "stream", move || {
            let snapshot = response_guards.consumer_response_snapshot();
            rocketmq_observability::metrics::resource::ResourceQueueSnapshot {
                items: snapshot.current_count as u64,
                bytes: snapshot.current_bytes as u64,
                capacity_items: response_capacity_items,
                capacity_bytes: response_capacity_bytes,
                active: snapshot.current_count as u64,
                rejected_total: snapshot.rejected_count,
                ..rocketmq_observability::metrics::resource::ResourceQueueSnapshot::default()
            }
        });
        let renewal_sessions = session_registry.clone();
        resource_metrics.register_receipt_renewal("proxy-grpc", move || {
            let snapshot = renewal_sessions.receipt_renewal_metrics_snapshot();
            rocketmq_observability::metrics::resource::ReceiptRenewalSnapshot {
                max_due_lag_micros: snapshot.max_due_lag_micros,
                expired_before_renewal: snapshot.expired_before_renewal,
            }
        });
        let processor = Arc::new(DefaultMessagingProcessor::new(dependencies.service_manager));
        let mut runtime = ProxyRuntime::from_processor_with_local_mode_support_and_guards(
            self.config,
            processor,
            session_registry,
            local_mode_supported,
            self.auth_runtime,
            auth_metadata_service,
            self.hooks.unwrap_or_default(),
            metrics,
            transport_telemetry,
            grpc_guards,
            dependencies.broker_remoting_handler,
            dependencies.dependency_service_context,
            service_context,
        );
        runtime.grpc_service = runtime
            .grpc_service
            .with_runtime_diagnostics_sources(self.diagnostics_sources);
        Ok(runtime)
    }
}

pub struct ProxyRuntime<P = DefaultMessagingProcessor> {
    config: Arc<ProxyConfig>,
    dependency_health: DependencyHealthMonitor,
    processor: Arc<P>,
    sessions: ClientSessionRegistry,
    grpc_service: ProxyGrpcService<P>,
    drain: rocketmq_proxy_core::ProxyDrainController,
    local_mode_supported: bool,
    auth_runtime: Option<ProxyAuthRuntime>,
    auth_metadata_service: Option<Arc<dyn MetadataService>>,
    transport_telemetry: rocketmq_transport::api::TransportTelemetry,
    broker_remoting_handler:
        Option<Arc<dyn ProxyRemotingRequestHandler<Response = rocketmq_transport::api::EmbeddedDispatchResult>>>,
    dependency_service_context: Option<ChildServiceContext>,
    service_context: ChildServiceContext,
}

impl ProxyRuntime<DefaultMessagingProcessor> {
    pub fn builder(
        config: ProxyConfig,
        service_context: ChildServiceContext,
        telemetry: rocketmq_observability::TelemetryHandle,
    ) -> ProxyRuntimeBuilder {
        ProxyRuntimeBuilder::new(config, service_context, telemetry)
    }

    pub fn new(
        config: ProxyConfig,
        service_context: ChildServiceContext,
        telemetry: rocketmq_observability::TelemetryHandle,
    ) -> ProxyResult<Self> {
        Self::builder(config, service_context, telemetry).build()
    }
}

impl<P> ProxyRuntime<P>
where
    P: MessagingProcessor + 'static,
{
    pub fn from_processor_with_context(
        config: ProxyConfig,
        processor: Arc<P>,
        session_registry: ClientSessionRegistry,
        service_context: ChildServiceContext,
        telemetry: rocketmq_observability::TelemetryHandle,
    ) -> ProxyResult<Self> {
        let metrics = ProxyMetrics::from_telemetry(&telemetry, &config);
        #[cfg(any(feature = "observability", feature = "otel-traces"))]
        let transport_telemetry = rocketmq_transport::api::TransportTelemetry::from_handle(&telemetry);
        #[cfg(not(any(feature = "observability", feature = "otel-traces")))]
        let transport_telemetry = rocketmq_transport::api::TransportTelemetry::noop();
        Self::from_processor_with_local_mode_support(
            config,
            processor,
            session_registry,
            true,
            None,
            None,
            ProxyHookChain::default(),
            metrics,
            transport_telemetry,
            None,
            None,
            service_context,
        )
    }

    fn from_processor_with_local_mode_support(
        config: ProxyConfig,
        processor: Arc<P>,
        session_registry: ClientSessionRegistry,
        local_mode_supported: bool,
        auth_runtime: Option<ProxyAuthRuntime>,
        auth_metadata_service: Option<Arc<dyn MetadataService>>,
        hooks: ProxyHookChain,
        metrics: ProxyMetrics,
        transport_telemetry: rocketmq_transport::api::TransportTelemetry,
        broker_remoting_handler: Option<
            Arc<dyn ProxyRemotingRequestHandler<Response = rocketmq_transport::api::EmbeddedDispatchResult>>,
        >,
        dependency_service_context: Option<ChildServiceContext>,
        service_context: ChildServiceContext,
    ) -> ProxyResult<Self> {
        config.dependency_health.validate()?;
        let grpc_guards = ProxyGrpcService::<P>::try_execution_guards(&config)?;
        Ok(Self::from_processor_with_local_mode_support_and_guards(
            config,
            processor,
            session_registry,
            local_mode_supported,
            auth_runtime,
            auth_metadata_service,
            hooks,
            metrics,
            transport_telemetry,
            grpc_guards,
            broker_remoting_handler,
            dependency_service_context,
            service_context,
        ))
    }

    #[allow(
        clippy::too_many_arguments,
        reason = "assembles the validated Proxy runtime from independently owned production components"
    )]
    fn from_processor_with_local_mode_support_and_guards(
        config: ProxyConfig,
        processor: Arc<P>,
        session_registry: ClientSessionRegistry,
        local_mode_supported: bool,
        auth_runtime: Option<ProxyAuthRuntime>,
        auth_metadata_service: Option<Arc<dyn MetadataService>>,
        hooks: ProxyHookChain,
        metrics: ProxyMetrics,
        transport_telemetry: rocketmq_transport::api::TransportTelemetry,
        grpc_guards: crate::grpc::service::GrpcExecutionResources,
        broker_remoting_handler: Option<
            Arc<dyn ProxyRemotingRequestHandler<Response = rocketmq_transport::api::EmbeddedDispatchResult>>,
        >,
        dependency_service_context: Option<ChildServiceContext>,
        service_context: ChildServiceContext,
    ) -> Self {
        let config = Arc::new(config);
        let processor_ref = Arc::clone(&processor);
        let sessions = session_registry.clone();
        let drain = rocketmq_proxy_core::ProxyDrainController::default();
        let grpc_service =
            ProxyGrpcService::from_execution_guards(Arc::clone(&config), processor, session_registry, grpc_guards)
                .with_drain_controller(drain.clone())
                .with_hooks(hooks)
                .with_metrics(metrics)
                .with_cpu_crypto_executor(service_context.cpu_crypto().clone());
        Self {
            dependency_health: DependencyHealthMonitor::new(config.dependency_health.clone(), config.mode),
            config,
            processor: processor_ref,
            sessions,
            grpc_service,
            drain,
            local_mode_supported,
            auth_runtime,
            auth_metadata_service,
            transport_telemetry,
            broker_remoting_handler,
            dependency_service_context,
            service_context,
        }
    }

    pub fn config(&self) -> &ProxyConfig {
        self.config.as_ref()
    }

    pub fn dependency_health(&self) -> DependencyHealth {
        self.dependency_health.handle()
    }

    /// Supplies the actual backend metadata and readiness port for a custom messaging processor.
    /// This port is also used for remote authentication metadata when configured.
    pub fn with_metadata_service(mut self, metadata: Arc<dyn MetadataService>) -> Self {
        self.auth_metadata_service = Some(metadata);
        self
    }

    pub async fn serve(self) -> ProxyResult<()> {
        self.serve_with_shutdown(future::pending::<()>()).await
    }

    pub async fn serve_with_shutdown<F>(self, shutdown: F) -> ProxyResult<()>
    where
        F: Future<Output = ()> + Send + 'static,
    {
        self.serve_with_shutdown_and_lifecycle(
            async move {
                shutdown.await;
                ShutdownDeadline::after(Duration::from_secs(10))
            },
            None,
        )
        .await
    }

    /// Serves until pre-stop or an operating-system signal requests the shared lifecycle deadline.
    ///
    /// # Errors
    ///
    /// Returns a typed Proxy error when startup, readiness publication, serving, or shutdown fails.
    pub async fn serve_with_lifecycle(self, lifecycle: ServiceLifecycle) -> ProxyResult<()> {
        let shutdown_lifecycle = lifecycle.clone();
        self.serve_with_shutdown_and_lifecycle(
            async move {
                match shutdown_lifecycle.wait_for_shutdown_signal().await {
                    Ok(request) => request.deadline,
                    Err(error) => {
                        tracing::warn!(error = %error, "Proxy signal observation failed");
                        shutdown_lifecycle.mark_failed();
                        shutdown_lifecycle.request_shutdown(ShutdownReason::Internal).deadline
                    }
                }
            },
            Some(lifecycle),
        )
        .await
    }

    async fn serve_with_shutdown_and_lifecycle<F>(
        self,
        shutdown: F,
        lifecycle: Option<ServiceLifecycle>,
    ) -> ProxyResult<()>
    where
        F: Future<Output = ShutdownDeadline> + Send + 'static,
    {
        let _decode_pool_shutdown = self.grpc_service.decode_pool_shutdown_guard();
        let ProxyRuntime {
            config,
            mut dependency_health,
            processor,
            sessions,
            grpc_service,
            drain,
            local_mode_supported,
            auth_runtime,
            auth_metadata_service,
            transport_telemetry,
            broker_remoting_handler,
            dependency_service_context,
            service_context,
        } = self;
        let broker_remoting_handler_for_shutdown = broker_remoting_handler.clone();
        let auth_context = service_context.component("auth");
        let mut auth_runtime_for_shutdown = auth_runtime.clone();
        let lifecycle_for_shutdown = lifecycle.clone();
        let shared_shutdown = shutdown.boxed().shared();
        // The process entrypoint polls this on its main thread. Each large startup and listener
        // future below is built on the heap, so no frame of this chain keeps a copy of one.
        let listener_result = heap_future(|| async {
            if matches!(config.mode, ProxyMode::Local) && !local_mode_supported {
                return Err(crate::error::ProxyError::not_implemented(
                    "Local mode requires a broker-backed service manager and is not available in the default proxy \
                     runtime",
                ));
            }
            if let Some(lifecycle) = lifecycle.as_ref() {
                drain
                    .attach_lifecycle(lifecycle.clone())
                    .map_err(|error| ProxyError::from(canonical::transport_unavailable_with_source(error)))?;
            }
            let auth_context = service_context.component("auth");
            let effective_auth_runtime = match auth_runtime.clone() {
                Some(auth_runtime) => Some(auth_runtime),
                None => {
                    let auth_config = config.effective_auth_config();
                    heap_future(|| {
                        ProxyAuthRuntime::from_proxy_config_with_metadata_service(
                            &auth_config,
                            auth_metadata_service.clone(),
                            &auth_context,
                        )
                    })
                    .await?
                }
            };
            auth_runtime_for_shutdown = effective_auth_runtime.clone();
            let health_source = auth_metadata_service.ok_or_else(|| ProxyError::Transport {
                message: "Proxy readiness requires an explicit backend metadata service".into(),
            })?;
            let cancellation = service_context.task_group().cancellation_token();
            tokio::select! {
                biased;
                _ = shared_shutdown.clone() => return Ok(()),
                _ = cancellation.cancelled() => return Ok(()),
                result = heap_future(|| dependency_health.start(health_source, &service_context, lifecycle.clone())) => result?,
            }
            let grpc_service = grpc_service.with_auth_runtime(effective_auth_runtime.clone());
            let readiness_gate = lifecycle
                .map(|lifecycle| ListenerReadinessGate::new(lifecycle, if config.remoting.enabled { 2 } else { 1 }));
            let serve_result = if !config.remoting.enabled {
                let grpc_readiness_gate = readiness_gate;
                let grpc_context = service_context.component("grpc-ingress");
                heap_future(|| {
                    server::serve_with_report_with_service_context_and_ready(
                        config,
                        grpc_service,
                        shared_shutdown.clone(),
                        grpc_context,
                        move || publish_listener_ready(grpc_readiness_gate),
                    )
                })
                .await
                .and_then(require_healthy_grpc_shutdown)
            } else {
                let grpc_shutdown = shared_shutdown.clone();
                let remoting_shutdown = {
                    let shared_shutdown = shared_shutdown.clone();
                    async move {
                        let _ = shared_shutdown.await;
                    }
                };
                let grpc_service_context = service_context.component("grpc-ingress");
                let remoting_service_context = service_context.component("remoting-ingress");
                let grpc_config = config.clone();
                let remoting_config = config;
                let remoting_auth_runtime = effective_auth_runtime;
                let grpc_readiness_gate = readiness_gate.clone();
                let remoting_readiness_gate = readiness_gate;
                let grpc_future = heap_future(|| {
                    server::serve_with_report_with_service_context_and_ready(
                        grpc_config,
                        grpc_service,
                        grpc_shutdown,
                        grpc_service_context,
                        move || publish_listener_ready(grpc_readiness_gate),
                    )
                })
                .map(|result| result.and_then(require_healthy_grpc_shutdown));
                let remoting_future = heap_future(|| {
                    remoting::serve_with_service_context_and_ready_and_drain_and_remoting_command_factory(
                        remoting_service_context,
                        transport_telemetry,
                        remoting_config,
                        processor,
                        sessions,
                        remoting_auth_runtime,
                        broker_remoting_handler,
                        drain,
                        application_remoting_command_factory(),
                        remoting_shutdown,
                        move || publish_listener_ready(remoting_readiness_gate),
                    )
                })
                .map(|result| result.and_then(require_healthy_remoting_shutdown));
                tokio::try_join!(grpc_future, remoting_future).map(|_| ())
            };
            serve_result
        })
        .await;
        let deadline = resolve_shutdown_deadline(&shared_shutdown, lifecycle_for_shutdown.as_ref());
        heap_future(|| {
            finalize_proxy_run(
                listener_result,
                Some(&mut dependency_health),
                broker_remoting_handler_for_shutdown.as_ref(),
                dependency_service_context.as_ref(),
                auth_runtime_for_shutdown.as_ref(),
                &auth_context,
                &service_context,
                deadline,
            )
        })
        .await
    }
}

fn resolve_shutdown_deadline(
    shutdown: &futures::future::Shared<futures::future::BoxFuture<'static, ShutdownDeadline>>,
    lifecycle: Option<&ServiceLifecycle>,
) -> ShutdownDeadline {
    shutdown.clone().now_or_never().unwrap_or_else(|| {
        lifecycle.map_or_else(
            || ShutdownDeadline::after(Duration::from_secs(10)),
            |lifecycle| lifecycle.request_shutdown(ShutdownReason::Internal).deadline,
        )
    })
}

async fn finalize_proxy_run(
    primary_result: ProxyResult<()>,
    dependency_health: Option<&mut DependencyHealthMonitor>,
    broker_remoting_handler: Option<
        &Arc<dyn ProxyRemotingRequestHandler<Response = rocketmq_transport::api::EmbeddedDispatchResult>>,
    >,
    dependency_service_context: Option<&ChildServiceContext>,
    auth_runtime: Option<&ProxyAuthRuntime>,
    auth_context: &ChildServiceContext,
    service_context: &ChildServiceContext,
    deadline: ShutdownDeadline,
) -> ProxyResult<()> {
    let cleanup_result = shutdown_proxy_components(
        dependency_health,
        broker_remoting_handler,
        dependency_service_context,
        auth_runtime,
        auth_context,
        service_context,
        deadline,
    )
    .await;
    match (primary_result, cleanup_result) {
        (Ok(()), Ok(())) => Ok(()),
        (Err(primary), Ok(())) => Err(primary),
        (Ok(()), Err(cleanup)) => Err(cleanup),
        (Err(primary), Err(cleanup)) => {
            tracing::error!(
                primary_error = %primary,
                cleanup_error = %cleanup,
                "Proxy failed and its transactional cleanup was also unhealthy"
            );
            Err(ProxyError::from(canonical::transport_unavailable_with_source(
                ProxyShutdownFailures {
                    failures: vec![primary, cleanup],
                },
            )))
        }
    }
}

async fn shutdown_proxy_components(
    dependency_health: Option<&mut DependencyHealthMonitor>,
    broker_remoting_handler: Option<
        &Arc<dyn ProxyRemotingRequestHandler<Response = rocketmq_transport::api::EmbeddedDispatchResult>>,
    >,
    dependency_service_context: Option<&ChildServiceContext>,
    auth_runtime: Option<&ProxyAuthRuntime>,
    auth_context: &ChildServiceContext,
    service_context: &ChildServiceContext,
    deadline: ShutdownDeadline,
) -> ProxyResult<()> {
    let mut failures = Vec::new();

    if let Some(health) = dependency_health {
        if let Some(report) = health.shutdown_until(deadline).await {
            if let Err(error) = require_healthy_component_shutdown("Proxy dependency health", report) {
                failures.push(error);
            }
        }
    }

    if let Some(broker_remoting_handler) = broker_remoting_handler {
        if let Err(error) = broker_remoting_handler.shutdown_until(deadline).await {
            failures.push(error);
        }
    }

    if let Some(dependency_service_context) = dependency_service_context {
        let report = dependency_service_context.task_group().shutdown_until(deadline).await;
        if let Err(error) = require_healthy_component_shutdown("Proxy backend", report) {
            failures.push(error);
        }
    }

    if let Some(auth_runtime) = auth_runtime {
        match tokio::time::timeout(deadline.remaining(), auth_runtime.shutdown()).await {
            Ok(Ok(())) => {}
            Ok(Err(error)) => failures.push(ProxyError::from(canonical::transport_unavailable_with_source(error))),
            Err(_) => failures.push(ProxyError::Transport {
                message: "Proxy authentication runtime shutdown exceeded the shared deadline".to_owned(),
            }),
        }
    }

    let auth_report = auth_context.task_group().shutdown_until(deadline).await;
    if let Err(error) = require_healthy_component_shutdown("Proxy authentication", auth_report) {
        failures.push(error);
    }

    let report = service_context.task_group().shutdown_until(deadline).await;
    if let Err(error) = require_healthy_component_shutdown("Proxy service", report) {
        failures.push(error);
    }

    if failures.is_empty() {
        Ok(())
    } else {
        Err(ProxyError::from(canonical::transport_unavailable_with_source(
            ProxyShutdownFailures { failures },
        )))
    }
}

#[cfg(feature = "cluster-mode")]
fn cluster_backend_config(config: &ProxyConfig) -> crate::config::ClusterConfig {
    let mut cluster_config = config.cluster.clone();
    cluster_config.broker_cluster_name = config.effective_cluster_name().to_owned();
    cluster_config
}

fn build_proxy_runtime_dependencies(
    config: &ProxyConfig,
    service_context: &ChildServiceContext,
    telemetry_handle: rocketmq_observability::TelemetryHandle,
) -> ProxyResult<ProxyRuntimeDependencies> {
    match config.mode {
        #[cfg(feature = "cluster-mode")]
        ProxyMode::Cluster => {
            let cluster_config = cluster_backend_config(config);
            let signer = build_cluster_acl_signer(config)?.map(|signer| signer.into_outbound_signer());
            let dependency_service_context = service_context.component("cluster-backend");
            let client = Arc::new(ClusterCommandGateway::new(
                cluster_config,
                signer,
                &dependency_service_context,
                telemetry_handle,
            )?);
            let service_client: Arc<dyn ClusterClient> = client.clone();
            Ok(ProxyRuntimeDependencies {
                service_manager: Arc::new(ClusterServiceManager::from_cluster_client(service_client)),
                broker_remoting_handler: Some(Arc::new(ClusterBrokerRemotingAdapter::new(client))),
                dependency_service_context: Some(dependency_service_context),
            })
        }
        #[cfg(not(feature = "cluster-mode"))]
        ProxyMode::Cluster => Err(ProxyError::not_implemented(
            "Cluster mode is unavailable because the 'cluster-mode' feature is disabled",
        )),
        #[cfg(feature = "local-mode")]
        ProxyMode::Local => {
            let dependency_service_context = service_context.component("local-backend");
            let (manager, client) = local_components_from_config_with_service_context(
                config.local.clone(),
                config.local.query_assignment_strategy_name.clone(),
                &dependency_service_context,
                telemetry_handle,
            )?;
            Ok(ProxyRuntimeDependencies {
                service_manager: Arc::new(manager),
                broker_remoting_handler: Some(Arc::new(LocalBrokerRemotingAdapter::new(client))),
                dependency_service_context: Some(dependency_service_context),
            })
        }
        #[cfg(not(feature = "local-mode"))]
        ProxyMode::Local => Err(ProxyError::not_implemented(
            "Local mode is unavailable because the 'local-mode' feature is disabled",
        )),
    }
}

#[cfg(test)]
mod tests {
    use std::sync::atomic::AtomicBool;
    use std::sync::atomic::Ordering;
    use std::sync::Arc;
    use std::time::Duration;

    use rocketmq_runtime::RuntimeContext;
    use rocketmq_runtime::ServiceLifecycle;
    use rocketmq_runtime::ServiceLifecycleConfig;
    use rocketmq_runtime::ServiceLifecycleState;

    use super::finalize_proxy_run;
    use super::ListenerReadinessGate;
    use super::ProxyRuntime;
    use super::ProxyRuntimeBuilder;
    use crate::config::ProxyConfig;
    use crate::config::ProxyMode;
    use crate::remoting::ProxyRemotingRequestHandler;
    use crate::service::DefaultMetadataService;

    struct ShutdownOrderRemotingHandler {
        dependency_service_context: rocketmq_runtime::ChildServiceContext,
        called: Arc<AtomicBool>,
    }

    impl ProxyRemotingRequestHandler for ShutdownOrderRemotingHandler {
        type Response = rocketmq_transport::api::EmbeddedDispatchResult;

        fn process(
            &self,
            _request: rocketmq_protocol::protocol::remoting_command::RemotingCommand,
        ) -> rocketmq_proxy_core::ProxyServiceFuture<'_, Self::Response> {
            Box::pin(async { Err(crate::error::ProxyError::not_implemented("test backend request")) })
        }

        fn shutdown_until(
            &self,
            _deadline: rocketmq_runtime::ShutdownDeadline,
        ) -> rocketmq_proxy_core::ProxyServiceFuture<'_, ()> {
            Box::pin(async move {
                assert!(!self
                    .dependency_service_context
                    .task_group()
                    .cancellation_token()
                    .is_cancelled());
                self.called.store(true, Ordering::Release);
                Ok(())
            })
        }
    }

    fn lifecycle() -> ServiceLifecycle {
        ServiceLifecycle::new(ServiceLifecycleConfig {
            service_name: Arc::from("proxy-readiness-test"),
            probe_bind_addr: None,
            shutdown_timeout: Duration::from_secs(45),
            liveness_stale_after: Duration::from_secs(30),
            drain_request_methods: rocketmq_runtime::DrainRequestMethods::PostOnly,
        })
    }

    #[test]
    fn listener_readiness_gate_waits_for_every_required_listener() {
        let lifecycle = lifecycle();
        let readiness_gate = ListenerReadinessGate::new(lifecycle.clone(), 2);

        readiness_gate.listener_bound().expect("first listener binds");
        assert_eq!(lifecycle.state(), ServiceLifecycleState::Starting);
        readiness_gate.listener_bound().expect("second listener binds");
        assert_eq!(lifecycle.state(), ServiceLifecycleState::Ready);
        assert!(readiness_gate.listener_bound().is_err());
    }

    #[test]
    fn listener_readiness_gate_fails_after_shutdown_has_started() {
        let lifecycle = lifecycle();
        let readiness_gate = ListenerReadinessGate::new(lifecycle.clone(), 1);
        lifecycle.request_shutdown(rocketmq_runtime::ShutdownReason::Internal);

        assert!(readiness_gate.listener_bound().is_err());
        assert_eq!(lifecycle.state(), ServiceLifecycleState::Draining);
    }

    #[tokio::test]
    async fn invalid_grpc_budget_fails_before_default_backend_tasks_start() {
        let runtime_context = RuntimeContext::from_current("proxy-invalid-budget-test");
        let service_context = runtime_context.service_context("proxy-invalid-budget");
        let mut config = ProxyConfig {
            mode: ProxyMode::Local,
            ..ProxyConfig::default()
        };
        config.runtime.route_permits = 0;

        let result = ProxyRuntime::builder(
            config,
            service_context.clone(),
            rocketmq_observability::TelemetryHandle::noop(),
        )
        .build();

        assert!(result.is_err(), "an invalid gRPC budget must fail startup");
        assert_eq!(
            service_context.task_group().component_count(),
            0,
            "default backend workers must not start before gRPC budget validation"
        );
        let report = runtime_context.shutdown_tasks(Duration::from_secs(1)).await;
        assert!(report.is_healthy(), "{}", report.to_json());
    }

    #[tokio::test]
    async fn early_startup_error_cleans_started_backend_task_group() {
        let runtime_context = RuntimeContext::from_current("proxy-startup-rollback-test");
        let service_context = runtime_context.service_context("proxy-startup-rollback");
        let dependency_service_context = service_context.component("backend");
        let auth_context = service_context.component("auth");
        let cancellation = dependency_service_context.task_group().cancellation_token();
        let (started_tx, started_rx) = tokio::sync::oneshot::channel();
        dependency_service_context
            .spawn_service("proxy.test.backend-worker", async move {
                let _ = started_tx.send(());
                cancellation.cancelled().await;
            })
            .expect("test backend worker should start");
        started_rx.await.expect("test backend worker should be running");
        let mut health = crate::dependency_health::DependencyHealthMonitor::new(Default::default(), ProxyMode::Local);
        let health_handle = health.handle();
        health
            .start(Arc::new(DefaultMetadataService), &service_context, None)
            .await
            .unwrap();
        let handler_shutdown_called = Arc::new(AtomicBool::new(false));
        let broker_remoting_handler: Arc<
            dyn ProxyRemotingRequestHandler<Response = rocketmq_transport::api::EmbeddedDispatchResult>,
        > = Arc::new(ShutdownOrderRemotingHandler {
            dependency_service_context: dependency_service_context.clone(),
            called: Arc::clone(&handler_shutdown_called),
        });

        let result = finalize_proxy_run(
            Err(crate::error::ProxyError::not_implemented(
                "test startup failure after backend creation",
            )),
            Some(&mut health),
            Some(&broker_remoting_handler),
            Some(&dependency_service_context),
            None,
            &auth_context,
            &service_context,
            rocketmq_runtime::ShutdownDeadline::after(Duration::from_secs(1)),
        )
        .await;

        assert_eq!(health_handle.snapshot().state, crate::DependencyHealthState::Stopped);
        assert_eq!(health_handle.snapshot().mode, ProxyMode::Local);
        assert!(handler_shutdown_called.load(Ordering::Acquire));

        assert!(
            matches!(
                result,
                Err(crate::error::ProxyError::NotImplemented {
                    feature: "test startup failure after backend creation"
                })
            ),
            "successful rollback must preserve the primary startup error"
        );
        assert_eq!(
            dependency_service_context.task_group().task_count(),
            0,
            "transactional rollback must leave no backend task behind"
        );
        assert_eq!(
            service_context.task_group().task_count(),
            0,
            "transactional rollback must leave no Proxy service task behind"
        );
    }

    #[tokio::test]
    async fn default_local_mode_builds_broker_backed_runtime() {
        let runtime_context = RuntimeContext::from_current("proxy-local-runtime-test");
        let runtime = ProxyRuntimeBuilder::build(ProxyRuntime::builder(
            ProxyConfig {
                mode: ProxyMode::Local,
                ..ProxyConfig::default()
            },
            runtime_context.service_context("proxy-local-runtime"),
            rocketmq_observability::TelemetryHandle::noop(),
        ))
        .expect("an injected child context should build the Local proxy runtime");

        assert!(matches!(runtime.config().mode, ProxyMode::Local));
    }

    #[tokio::test]
    async fn default_cluster_runtime_uses_injected_child_context() {
        let runtime_context = RuntimeContext::from_current("proxy-cluster-runtime-test");
        let runtime = ProxyRuntime::new(
            ProxyConfig::default(),
            runtime_context.service_context("proxy-cluster-runtime"),
            rocketmq_observability::TelemetryHandle::noop(),
        )
        .expect("an injected child context should build the Cluster proxy runtime");

        assert_eq!(runtime.service_context.name(), "proxy-cluster-runtime");

        drop(runtime);
        let report = runtime_context.shutdown_tasks(Duration::from_secs(1)).await;
        assert!(report.is_healthy(), "{}", report.to_json());
    }

    #[cfg(feature = "cluster-mode")]
    fn proxy_config_from_toml(source: &str) -> ProxyConfig {
        ::config::Config::builder()
            .add_source(::config::File::from_str(source, ::config::FileFormat::Toml))
            .build()
            .expect("proxy TOML should build")
            .try_deserialize()
            .expect("proxy TOML should deserialize")
    }

    #[cfg(feature = "cluster-mode")]
    #[test]
    fn cluster_backend_uses_configured_broker_cluster_name() {
        let config = proxy_config_from_toml(
            r#"
mode = "cluster"

[cluster]
namesrvAddr = "127.0.0.1:9876"
brokerClusterName = "AbCluster"
"#,
        );

        assert_eq!(super::cluster_backend_config(&config).broker_cluster_name, "AbCluster");
        assert_eq!(config.effective_auth_config().cluster_name, "AbCluster");
    }

    #[cfg(feature = "cluster-mode")]
    #[test]
    fn cluster_backend_keeps_explicit_auth_cluster_name() {
        let auth_only = proxy_config_from_toml(
            r#"
mode = "cluster"

[auth]
clusterName = "AuthCluster"
"#,
        );
        assert_eq!(
            super::cluster_backend_config(&auth_only).broker_cluster_name,
            "AuthCluster"
        );
        assert_eq!(auth_only.effective_auth_config().cluster_name, "AuthCluster");

        let defaults = proxy_config_from_toml("mode = \"cluster\"\n");
        assert_eq!(
            super::cluster_backend_config(&defaults).broker_cluster_name,
            "DefaultCluster"
        );
        assert_eq!(defaults.effective_auth_config().cluster_name, "DefaultCluster");
    }
}

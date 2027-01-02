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

#![recursion_limit = "256"]

// Message decoding and property handling allocate many short-lived objects per message;
// production images serve them from mimalloc instead of the system allocator.
#[cfg(feature = "allocator-mimalloc")]
#[global_allocator]
static GLOBAL_ALLOCATOR: mimalloc::MiMalloc = mimalloc::MiMalloc;

use std::path::PathBuf;

use rocketmq_error::CliErrorView;
use rocketmq_error::CliVerbosity;
use rocketmq_error::Error as CanonicalError;
use rocketmq_model::version::CURRENT_VERSION;
use rocketmq_protocol::protocol::remoting_command_facade::initialize_remoting_defaults;
#[cfg(test)]
use rocketmq_proxy::GrpcConfig;
use rocketmq_proxy::ProxyConfig;
use rocketmq_proxy::ProxyError;
use rocketmq_proxy::ProxyMode;
use rocketmq_proxy::ProxyResult;
use rocketmq_proxy::ProxyRuntime;
#[cfg(test)]
use rocketmq_proxy::RemotingConfig;
use rocketmq_proxy_core::error::canonical;
use rocketmq_runtime::heap_future;
use rocketmq_runtime::ChildServiceContext;
use rocketmq_runtime::RuntimeComponent;
use rocketmq_runtime::RuntimeConfig;
use rocketmq_runtime::RuntimeOwner;
use rocketmq_runtime::ServiceLifecycle;
use rocketmq_runtime::ServiceLifecycleState;
use rocketmq_runtime::ShutdownDeadline;
use rocketmq_runtime::ShutdownReason;
use rocketmq_runtime::TaskGroup;
use rocketmq_security_api::SecurityBootstrap;
use rocketmq_security_api::SecurityBootstrapConfig;
use rocketmq_security_api::SecurityBootstrapProfile;
use rocketmq_security_api::SecurityBootstrapValidation;
use rocketmq_security_api::SecurityContractViolation;
use rocketmq_security_api::SecurityProviderError;
use tracing::info;

fn print_release_version_if_requested(component: &str) -> bool {
    let arguments: Vec<_> = std::env::args_os().skip(1).collect();
    let version = std::ffi::OsStr::new("--version");
    let verbose = std::ffi::OsStr::new("--verbose");
    let requested = (arguments.len() == 1 && arguments[0].as_os_str() == version)
        || (arguments.len() == 2 && arguments[0].as_os_str() == version && arguments[1].as_os_str() == verbose);
    if !requested {
        return false;
    }
    println!("{component}");
    println!("version={}", env!("CARGO_PKG_VERSION"));
    if arguments.len() == 2 {
        println!(
            "artifact_id={}",
            option_env!("ROCKETMQ_RELEASE_ARTIFACT_ID").unwrap_or("development")
        );
        println!(
            "requested_features={}",
            option_env!("ROCKETMQ_RELEASE_REQUESTED_FEATURES").unwrap_or("default")
        );
        println!(
            "effective_features={}",
            option_env!("ROCKETMQ_RELEASE_EFFECTIVE_FEATURES").unwrap_or("default")
        );
    }
    true
}

/// Set by the Windows process test to read the main thread's stack peak.
const MAIN_STACK_REPORT_ENV: &str = "ROCKETMQ_REPORT_MAIN_STACK";

fn main() {
    rocketmq_proxy::register_error_recognizers();
    let result = try_main();
    report_main_stack_if_requested();
    if let Err(source) = result {
        let descriptor = source.descriptor();
        let context = source.context();
        let error = CanonicalError::caused_by(descriptor, source).with_context(context);
        let output = CliErrorView::from_error(&error).output(CliVerbosity::Default);
        eprintln!("{}", output.stderr());
        std::process::exit(output.exit_code().as_i32());
    }
}

/// Prints the main thread's committed stack once the runtime is gone.
///
/// Committed stack pages stay committed until the thread exits, so this is the
/// deepest the main thread went during the whole run.
fn report_main_stack_if_requested() {
    if std::env::var_os(MAIN_STACK_REPORT_ENV).is_none() {
        return;
    }
    if let Some(bytes) = rocketmq_runtime::current_thread_committed_stack_bytes() {
        eprintln!("main_thread_stack_committed_bytes={bytes}");
    }
}

fn try_main() -> ProxyResult<()> {
    if print_release_version_if_requested("rocketmq-proxy-rust") {
        return Ok(());
    }
    let owner = RuntimeOwner::plan(proxy_runtime_config())
        .expect("proxy runtime profile is internally valid")
        .build()
        .map_err(proxy_runtime_error("build proxy runtime"))?;
    let service_context = owner.root_context().component("proxy");
    let lifecycle = ServiceLifecycle::from_env("rocketmq-proxy")
        .map_err(proxy_runtime_error("load proxy lifecycle configuration"))?;

    // The process main thread polls the root future, and Windows gives it a 1 MiB stack.
    let run_result = owner.block_on(heap_future(|| run(service_context, lifecycle.clone())));
    if run_result.is_err() {
        lifecycle.mark_failed();
    }
    let shutdown_request = lifecycle
        .shutdown_request()
        .unwrap_or_else(|| lifecycle.request_shutdown(ShutdownReason::Internal));
    let shutdown_result = owner
        .shutdown_runtime_blocking_until(shutdown_request.deadline)
        .map_err(proxy_runtime_error("shutdown proxy runtime"));

    match (run_result, shutdown_result) {
        (Err(error), _) => Err(error),
        (Ok(()), Err(error)) => Err(error),
        (Ok(()), Ok(report)) => {
            if !report.is_healthy() {
                lifecycle.mark_failed();
                tracing::warn!(
                    report = %report.to_json(),
                    "proxy runtime shutdown report is unhealthy"
                );
                return Err(ProxyError::Transport {
                    message: "Proxy runtime shutdown report is unhealthy".to_string(),
                });
            }
            Ok(())
        }
    }
}

fn proxy_runtime_config() -> RuntimeConfig {
    RuntimeConfig::proxy_default()
}

fn proxy_runtime_error(action: &'static str) -> impl FnOnce(rocketmq_runtime::RuntimeError) -> ProxyError {
    move |error| ProxyError::from(canonical::internal_with_source(action, error))
}

fn proxy_observability_error(error: rocketmq_observability::ObservabilityError) -> ProxyError {
    let descriptor = error.descriptor();
    let context = error.context().clone();
    ProxyError::from(CanonicalError::caused_by(descriptor, error).with_context(context))
}

async fn run(service_context: ChildServiceContext, lifecycle: ServiceLifecycle) -> ProxyResult<()> {
    initialize_remoting_defaults(CURRENT_VERSION as i32)
        .map_err(|error| canonical::configuration_parse_failed_with_source("remoting.command.defaults", error))?;

    let args = Args::parse()?;
    let mut config = match args.config_file {
        Some(ref path) => ProxyConfig::load_from_file(path)?,
        None => ProxyConfig::default(),
    };
    let logging_overrides = load_logging_overrides(args.config_file.as_deref())?;
    apply_overrides(&mut config, &args)?;

    if args.print_config {
        print_config(&config);
        return Ok(());
    }

    let mut telemetry_bootstrap = build_proxy_telemetry_bootstrap_config();
    telemetry_bootstrap.logging.reload = logging_overrides.logging.reload;
    let rocketmq_observability::TelemetryResolution {
        bootstrap: bootstrap_config,
        process: process_telemetry,
        prometheus_listener_addr,
        ..
    } = rocketmq_observability::resolve_telemetry_from_env(
        "rocketmq-proxy",
        telemetry_bootstrap,
        &config.observability,
        rocketmq_observability::TelemetryEnvironmentSpec::default(),
    )
    .map_err(proxy_observability_error)?;
    let security_bootstrap = SecurityBootstrapConfig::from_env().map_err(proxy_security_contract_error)?;
    let security_validation = validate_proxy_security(
        &security_bootstrap,
        &config,
        prometheus_listener_addr,
        lifecycle.config().probe_bind_addr,
    )?;

    let environment_filter = rocketmq_observability::read_rust_log().map_err(proxy_observability_error)?;
    let resolved_filter = resolve_startup_log_filter(&args, &logging_overrides, environment_filter.as_deref())
        .map_err(proxy_observability_error)?;
    let telemetry_guard = rocketmq_observability::install_global_with_filter_and_service_context(
        &bootstrap_config,
        resolved_filter.clone(),
        &service_context,
    )
    .await
    .map_err(proxy_observability_error)?;
    register_proxy_release_identity(&telemetry_guard, &process_telemetry)?;
    log_telemetry_bootstrap(
        &bootstrap_config,
        &resolved_filter,
        telemetry_guard.subscriber_install_status(),
    );
    log_security_bootstrap(security_validation);

    let diagnostics_sources = rocketmq_observability::RuntimeDiagnosticsSources::default();
    lifecycle
        .set_observer(std::sync::Arc::new(
            rocketmq_observability::metrics::runtime::RuntimeMetricsRecorder::from_handle(
                &telemetry_guard.handle(),
                RuntimeComponent::Proxy,
            ),
        ))
        .map_err(proxy_runtime_error("bind Proxy lifecycle observer"))?;
    // Reserve the final flush lease before ProxyRuntime closes the service scope.
    let telemetry_flush_lease = rocketmq_observability::reserve_telemetry_flush_lease(&service_context, None);
    if let Err(error) = lifecycle.start(&service_context).await {
        lifecycle.mark_failed();
        let request = lifecycle.request_shutdown(ShutdownReason::Internal);
        let primary_error = proxy_runtime_error("start Proxy lifecycle boundary")(error);
        return complete_proxy_process_shutdown(
            Err(primary_error),
            telemetry_guard,
            telemetry_flush_lease,
            &service_context,
            request.deadline,
            &diagnostics_sources,
        )
        .await;
    }
    let diagnostics = rocketmq_observability::RuntimeDiagnosticsService::new(
        &service_context,
        RuntimeComponent::Proxy,
        telemetry_guard.handle(),
        std::sync::Arc::new(diagnostics_sources.clone()),
    );
    let diagnostics_start = async {
        diagnostics
            .start(rocketmq_observability::RuntimeDiagnosticsMode::from_env()?)
            .await
    }
    .await;
    if let Err(error) = diagnostics_start {
        lifecycle.mark_failed();
        let request = lifecycle.request_shutdown(ShutdownReason::Internal);
        if let Err(shutdown_error) = telemetry_guard
            .shutdown_with_service_context(&service_context, request.deadline.remaining())
            .await
            .into_result()
        {
            tracing::warn!(error = %shutdown_error, "proxy telemetry cleanup after diagnostics startup failure was unhealthy");
        }
        return Err(proxy_observability_error(error));
    }

    info!(
        "Starting RocketMQ proxy: mode={:?}, grpc={}, remotingEnabled={}, remoting={}",
        config.mode, config.grpc.listen_addr, config.remoting.enabled, config.remoting.listen_addr
    );
    let primary_result = match ProxyRuntime::builder(config, service_context.clone(), telemetry_guard.handle())
        .with_runtime_diagnostics_sources(diagnostics_sources.clone())
        .build()
    {
        Ok(proxy_runtime) => heap_future(|| proxy_runtime.serve_with_lifecycle(lifecycle.clone())).await,
        Err(error) => Err(error),
    };
    let primary_result = match primary_result {
        Ok(()) if lifecycle.state() == ServiceLifecycleState::Failed => Err(ProxyError::Transport {
            message: "Proxy lifecycle failed while observing or completing shutdown".to_string(),
        }),
        result => result,
    };
    if primary_result.is_err() {
        lifecycle.mark_failed();
        lifecycle.request_shutdown(ShutdownReason::Internal);
    }
    let shutdown_request = lifecycle
        .shutdown_request()
        .unwrap_or_else(|| lifecycle.request_shutdown(ShutdownReason::Internal));
    let shutdown_result = complete_proxy_process_shutdown(
        primary_result,
        telemetry_guard,
        telemetry_flush_lease,
        &service_context,
        shutdown_request.deadline,
        &diagnostics_sources,
    )
    .await;
    if shutdown_result.is_ok() {
        lifecycle.mark_stopped();
    }
    shutdown_result
}

async fn complete_proxy_process_shutdown(
    primary_result: ProxyResult<()>,
    telemetry_guard: rocketmq_observability::TelemetryRuntimeGuard,
    flush_lease: Option<rocketmq_runtime::BlockingDrainLease>,
    service_context: &ChildServiceContext,
    deadline: ShutdownDeadline,
    diagnostics_sources: &rocketmq_observability::RuntimeDiagnosticsSources,
) -> ProxyResult<()> {
    let primary_result = finish_proxy_process_shutdown(
        primary_result,
        service_context.task_group(),
        deadline,
        diagnostics_sources,
    )
    .await;
    use rocketmq_observability::metrics::runtime::{RuntimeBusinessDrainStatus, RuntimeMetricsRecorder};
    let business_status = if deadline.is_expired() {
        RuntimeBusinessDrainStatus::DeadlineExceeded
    } else if primary_result.is_ok() {
        RuntimeBusinessDrainStatus::Drained
    } else {
        RuntimeBusinessDrainStatus::Failed
    };
    RuntimeMetricsRecorder::from_handle(&telemetry_guard.handle(), RuntimeComponent::Proxy)
        .record_business_drain(business_status);
    let telemetry_report = match flush_lease {
        Some(lease) => {
            telemetry_guard
                .shutdown_with_drain_lease(lease, deadline.remaining())
                .await
        }
        None => {
            telemetry_guard
                .shutdown_with_service_context(service_context, deadline.remaining())
                .await
        }
    };
    let telemetry_result = telemetry_report.into_result().map_err(proxy_observability_error);

    match (primary_result, telemetry_result) {
        (Err(primary_error), Err(telemetry_error)) => {
            tracing::warn!(error = %telemetry_error, "proxy telemetry shutdown also failed");
            Err(primary_error)
        }
        (Err(error), Ok(_report)) => Err(error),
        (Ok(()), Err(error)) => Err(error),
        (Ok(()), Ok(_report)) => Ok(()),
    }
}

async fn finish_proxy_process_shutdown(
    primary_result: ProxyResult<()>,
    service_tasks: &TaskGroup,
    deadline: ShutdownDeadline,
    diagnostics_sources: &rocketmq_observability::RuntimeDiagnosticsSources,
) -> ProxyResult<()> {
    let service_report = service_tasks.shutdown_until(deadline).await;
    diagnostics_sources.retain_shutdown(&service_report);
    match (primary_result, service_report.is_healthy()) {
        (Ok(()), true) => Ok(()),
        (Err(primary_error), true) => Err(primary_error),
        (Ok(()), false) => Err(ProxyError::Transport {
            message: format!(
                "Proxy service task shutdown was unhealthy: {}",
                service_report.to_json()
            ),
        }),
        (Err(primary_error), false) => {
            tracing::warn!(
                report = %service_report.to_json(),
                "proxy service task shutdown was unhealthy after a primary failure"
            );
            Err(primary_error)
        }
    }
}

fn proxy_security_contract_error(error: SecurityContractViolation) -> ProxyError {
    proxy_security_provider_error(error.into())
}

fn proxy_security_provider_error(error: SecurityProviderError) -> ProxyError {
    ProxyError::from(error.into_shared_error())
}

fn validate_proxy_security(
    security_bootstrap: &SecurityBootstrap,
    config: &ProxyConfig,
    prometheus_bind_addr: Option<std::net::SocketAddr>,
    probe_bind_addr: Option<std::net::SocketAddr>,
) -> ProxyResult<SecurityBootstrapValidation> {
    if security_bootstrap.requires_authentication()
        && (!config.auth.authentication_enabled || !config.auth.authorization_enabled)
    {
        return Err(canonical::configuration_invalid(
            "proxy.auth",
            "secure-enforced Proxy requires both authenticationEnabled and authorizationEnabled",
        )
        .into());
    }
    if !security_bootstrap.is_enabled() {
        return security_bootstrap.validate(&[]).map_err(proxy_security_provider_error);
    }
    let mut listeners = vec![config.grpc.socket_addr()?];
    if config.remoting.enabled {
        listeners.push(config.remoting.socket_addr()?);
    }
    if let Some(prometheus_bind_addr) = prometheus_bind_addr {
        listeners.push(prometheus_bind_addr);
    }
    if let Some(probe_bind_addr) = probe_bind_addr {
        listeners.push(probe_bind_addr);
    }
    security_bootstrap
        .validate(&listeners)
        .map_err(proxy_security_provider_error)
}

fn log_security_bootstrap(validation: SecurityBootstrapValidation) {
    match validation {
        SecurityBootstrapValidation::Disabled => {
            tracing::warn!("Proxy security bootstrap is disabled because no security profile is configured")
        }
        SecurityBootstrapValidation::Validated(validated) => match validated.profile() {
            SecurityBootstrapProfile::DevelopmentInsecureLoopback => tracing::warn!(
                profile = validated.profile().as_str(),
                listener_count = validated.listener_count(),
                "Proxy development-insecure security profile is active; every listener is restricted to loopback"
            ),
            SecurityBootstrapProfile::SecureEnforced => info!(
                profile = validated.profile().as_str(),
                listener_count = validated.listener_count(),
                "Proxy secure bootstrap completed before listener bind"
            ),
        },
    }
}

fn build_proxy_telemetry_bootstrap_config() -> rocketmq_observability::TelemetryBootstrapConfig {
    let mut observability = rocketmq_observability::ObservabilityConfig {
        service_name: "rocketmq-proxy".to_string(),
        service_namespace: "rocketmq".to_string(),
        node_type: "proxy".to_string(),
        node_id: "proxy".to_string(),
        ..rocketmq_observability::ObservabilityConfig::default()
    };
    observability.subscriber_install_policy = rocketmq_observability::SubscriberInstallPolicy::Required;

    let mut logging = rocketmq_observability::LoggingConfig::default();
    logging.file.file_name_prefix = "rocketmq-proxy".to_string();

    rocketmq_observability::TelemetryBootstrapConfig { observability, logging }
}

fn register_proxy_release_identity(
    telemetry_guard: &rocketmq_observability::TelemetryRuntimeGuard,
    process_telemetry: &rocketmq_observability::metrics::release_identity::ProcessTelemetryConfig,
) -> ProxyResult<()> {
    if !telemetry_guard.handle().metrics_enabled() {
        return Ok(());
    }

    #[cfg(feature = "observability")]
    {
        let telemetry = telemetry_guard.handle();
        telemetry
            .register_release_identity(process_telemetry.release_identity().clone())
            .map_err(|error| {
                ProxyError::from(canonical::internal_with_source(
                    "register_proxy_release_identity",
                    error,
                ))
            })?;
        if !telemetry.release_identity_registered() {
            return Err(ProxyError::Transport {
                message: "Proxy release identity was not registered before readiness".to_string(),
            });
        }
        Ok(())
    }

    #[cfg(not(feature = "observability"))]
    {
        let _ = (telemetry_guard, process_telemetry);
        Err(ProxyError::Transport {
            message: "Proxy metrics require the `observability` Cargo feature".to_string(),
        })
    }
}

fn log_telemetry_bootstrap(
    config: &rocketmq_observability::TelemetryBootstrapConfig,
    resolved_filter: &rocketmq_observability::ResolvedLogFilter,
    subscriber_install_status: rocketmq_observability::SubscriberInstallStatus,
) {
    info!(
        service = "rocketmq-proxy",
        effective_filter = resolved_filter.filter(),
        filter_source = %resolved_filter.source(),
        metrics_exporter = ?config.observability.metrics.exporter,
        trace_exporter = ?config.observability.traces.exporter,
        log_exporter = ?config.observability.logs.exporter,
        subscriber_installed = subscriber_install_status.installed,
        reload_enabled = config.logging.reload.enabled,
        file_log_enabled = config.logging.file.enabled,
        "proxy telemetry bootstrap initialized"
    );
}

fn load_logging_overrides(path: Option<&std::path::Path>) -> ProxyResult<rocketmq_observability::LoggingOverrides> {
    let Some(path) = path else {
        return Ok(rocketmq_observability::LoggingOverrides::default());
    };
    let config = config::Config::builder()
        .add_source(config::File::from(path))
        .build()
        .map_err(|error| canonical::configuration_parse_failed_with_source("proxy.logging", error))?;
    config
        .try_deserialize()
        .map_err(|error| canonical::configuration_parse_failed_with_source("proxy.logging", error).into())
}

fn resolve_startup_log_filter(
    args: &Args,
    overrides: &rocketmq_observability::LoggingOverrides,
    environment_filter: Option<&str>,
) -> Result<rocketmq_observability::ResolvedLogFilter, rocketmq_observability::ObservabilityError> {
    rocketmq_observability::LogFilterResolver::resolve(rocketmq_observability::LogFilterInputs {
        runtime: None,
        cli: args.log_filter.as_deref(),
        environment: environment_filter,
        config: overrides.logging.filter.as_deref(),
        legacy_config: overrides.log_filter.as_deref(),
    })
}

struct Args {
    config_file: Option<PathBuf>,
    mode: Option<ProxyMode>,
    grpc_listen_addr: Option<String>,
    remoting_listen_addr: Option<String>,
    remoting_access_addr: Option<String>,
    enable_remoting: bool,
    namesrv_addr: Option<String>,
    print_config: bool,
    log_filter: Option<String>,
}

impl Args {
    fn parse() -> ProxyResult<Self> {
        Self::parse_from(std::env::args())
    }

    fn parse_from<I, S>(args: I) -> ProxyResult<Self>
    where
        I: IntoIterator<Item = S>,
        S: Into<String>,
    {
        let mut args = args.into_iter().map(Into::into).skip(1);
        let mut parsed = Args {
            config_file: None,
            mode: None,
            grpc_listen_addr: None,
            remoting_listen_addr: None,
            remoting_access_addr: None,
            enable_remoting: false,
            namesrv_addr: None,
            print_config: false,
            log_filter: None,
        };

        while let Some(arg) = args.next() {
            match arg.as_str() {
                "-c" | "--config" => parsed.config_file = Some(PathBuf::from(next_value(&mut args, arg.as_str())?)),
                "--mode" => parsed.mode = Some(parse_mode(next_value(&mut args, arg.as_str())?.as_str())?),
                "--grpcListenAddr" => parsed.grpc_listen_addr = Some(next_value(&mut args, arg.as_str())?),
                "--remotingListenAddr" => parsed.remoting_listen_addr = Some(next_value(&mut args, arg.as_str())?),
                "--remotingAccessAddr" => parsed.remoting_access_addr = Some(next_value(&mut args, arg.as_str())?),
                "--enableRemoting" => parsed.enable_remoting = true,
                "--namesrvAddr" | "-n" => parsed.namesrv_addr = Some(next_value(&mut args, arg.as_str())?),
                "--printConfig" => parsed.print_config = true,
                "--log-filter" => parsed.log_filter = Some(next_value(&mut args, arg.as_str())?),
                "-h" => {
                    print_usage(false);
                    std::process::exit(0);
                }
                "--help" => {
                    print_usage(true);
                    std::process::exit(0);
                }
                _ => {
                    return Err(ProxyError::from(canonical::argument(format!(
                        "unknown proxy argument '{arg}'. Use --help for usage."
                    ))));
                }
            }
        }

        Ok(parsed)
    }
}

fn next_value(args: &mut impl Iterator<Item = String>, name: &str) -> ProxyResult<String> {
    args.next()
        .ok_or_else(|| canonical::argument(format!("missing value for {name}")))
        .map_err(Into::into)
}

fn parse_mode(value: &str) -> ProxyResult<ProxyMode> {
    match value {
        #[cfg(feature = "cluster-mode")]
        "cluster" | "Cluster" => Ok(ProxyMode::Cluster),
        #[cfg(not(feature = "cluster-mode"))]
        "cluster" | "Cluster" => Err(ProxyError::not_implemented(
            "Cluster mode is unavailable because the 'cluster-mode' feature is disabled",
        )),
        #[cfg(feature = "local-mode")]
        "local" | "Local" => Ok(ProxyMode::Local),
        #[cfg(not(feature = "local-mode"))]
        "local" | "Local" => Err(ProxyError::not_implemented(
            "Local mode is unavailable because the 'local-mode' feature is disabled",
        )),
        _ => Err(ProxyError::from(canonical::argument(format!(
            "invalid proxy mode '{value}', expected cluster or local"
        )))),
    }
}

fn apply_overrides(config: &mut ProxyConfig, args: &Args) -> ProxyResult<()> {
    if let Some(mode) = args.mode {
        config.mode = mode;
    }
    if let Some(addr) = &args.grpc_listen_addr {
        config.grpc.listen_addr = addr.clone();
    }
    if let Some(addr) = &args.remoting_listen_addr {
        config.remoting.listen_addr = addr.clone();
    }
    if let Some(addr) = &args.remoting_access_addr {
        config.remoting.access_addr = Some(addr.clone());
    }
    if args.enable_remoting {
        config.remoting.enabled = true;
    }
    if let Some(addr) = &args.namesrv_addr {
        #[cfg(feature = "cluster-mode")]
        {
            config.cluster.namesrv_addr = Some(addr.clone());
        }
        #[cfg(not(feature = "cluster-mode"))]
        {
            let _ = addr;
            return Err(ProxyError::not_implemented(
                "--namesrvAddr requires the 'cluster-mode' feature",
            ));
        }
    }

    config.grpc.socket_addr()?;
    if config.remoting.enabled {
        config.remoting.validate()?;
    }
    Ok(())
}

const PROXY_COMMAND_NAME: &str = "rocketmq-proxy-rust";
const PROXY_ABOUT: &str = "RocketMQ-Rust Proxy";
const PROXY_LONG_ABOUT: &str = "Proxy for RocketMQ-Rust, a Rust implementation of Apache RocketMQ.

Provides the Apache RocketMQ v2 gRPC MessagingService and routes requests to
RocketMQ clusters or an embedded local broker, depending on enabled features.
Supports optional remoting ingress.

Project: https://github.com/mxsm/rocketmq-rust";

/// Renders the help text. `-h` passes `detailed = false` for the concise form;
/// `--help` adds the detailed description and project URL.
fn usage_text(detailed: bool) -> String {
    let mut text = format!("{PROXY_COMMAND_NAME} {}\n{PROXY_ABOUT}", env!("CARGO_PKG_VERSION"));
    if detailed {
        text.push_str("\n\n");
        text.push_str(PROXY_LONG_ABOUT);
    }
    text.push_str(
        "

Usage: rocketmq-proxy-rust [OPTIONS]

Options:
  -c, --config <FILE>                Proxy configuration file (TOML)
      --mode <MODE>                  Proxy mode: cluster or local (each requires its build feature)
      --grpcListenAddr <HOST:PORT>   gRPC listen address, overrides grpc.listenAddr
      --enableRemoting               Enable the remoting ingress
      --remotingListenAddr <HOST:PORT>
                                     Remoting listen address, overrides remoting.listenAddr
      --remotingAccessAddr <HOST[:PORT]>
                                     Address Remoting routes advertise, overrides remoting.accessAddr
  -n, --namesrvAddr <HOST:PORT>      NameServer address for cluster mode (requires 'cluster-mode')
      --log-filter <DIRECTIVE>       Override the process log filter for this startup
      --printConfig                  Print the effective configuration and exit
  -h, --help                         Print help (see more with '--help')

Release information:
      --version                      Print the release version and exit
      --version --verbose            Also print the artifact id and build features
",
    );
    text
}

fn print_usage(detailed: bool) {
    print!("{}", usage_text(detailed));
}

fn print_config(config: &ProxyConfig) {
    println!("mode = {:?}", config.mode);
    println!("grpc.listenAddr = {}", config.grpc.listen_addr);
    println!("remoting.enabled = {}", config.remoting.enabled);
    println!("remoting.listenAddr = {}", config.remoting.listen_addr);
    println!("remoting.accessAddr = {:?}", config.remoting.access_addr);
    #[cfg(feature = "cluster-mode")]
    println!("cluster.namesrvAddr = {:?}", config.cluster.namesrv_addr);
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn secure_profile_rejects_disabled_request_protection_before_material_loading() {
        let security =
            SecurityBootstrap::Enabled(SecurityBootstrapConfig::new(SecurityBootstrapProfile::SecureEnforced));
        for (authentication, authorization) in [(false, false), (true, false), (false, true)] {
            let mut config = ProxyConfig::default();
            config.auth.authentication_enabled = authentication;
            config.auth.authorization_enabled = authorization;
            let error = validate_proxy_security(&security, &config, None, None).unwrap_err();
            assert_eq!(error.descriptor(), &rocketmq_error::CORE_CONFIGURATION_INVALID);
        }
    }

    #[test]
    fn runtime_termination_errors_preserve_the_runtime_source() {
        let error = proxy_runtime_error("shutdown-proxy-runtime")(rocketmq_runtime::RuntimeError::internal(
            rocketmq_runtime::RuntimeOperation::DetectProcessMemoryLimit,
            std::io::Error::other("injected runtime failure"),
        ));

        let ProxyError::Canonical(error) = error else {
            panic!("runtime failure must use the canonical proxy boundary");
        };
        assert!(std::error::Error::source(&error)
            .and_then(|source| source.downcast_ref::<rocketmq_runtime::RuntimeError>())
            .is_some());
    }

    #[test]
    fn observability_failures_retain_the_facade_as_a_typed_source() {
        let error = proxy_observability_error(rocketmq_observability::ObservabilityError::invalid_config(
            "secret telemetry configuration",
        ));

        let ProxyError::Canonical(error) = error else {
            panic!("observability failure must use the canonical proxy boundary");
        };
        assert_eq!(error.descriptor(), &rocketmq_error::OBSERVABILITY_CONFIGURATION_INVALID);
        assert!(std::error::Error::source(&error)
            .and_then(|source| source.downcast_ref::<rocketmq_observability::ObservabilityError>())
            .is_some());
    }

    #[test]
    fn disabled_security_bootstrap_allows_default_proxy_listeners() {
        let validation = validate_proxy_security(
            &rocketmq_security_api::SecurityBootstrap::Disabled,
            &ProxyConfig::default(),
            None,
            None,
        )
        .expect("disabled security bootstrap should not restrict Proxy listeners");

        assert_eq!(validation, rocketmq_security_api::SecurityBootstrapValidation::Disabled);
    }

    #[test]
    fn security_bootstrap_precedes_proxy_listener_bind() {
        let security = rocketmq_security_api::SecurityBootstrap::Enabled(SecurityBootstrapConfig::new(
            SecurityBootstrapProfile::DevelopmentInsecureLoopback,
        ));
        let mut config = ProxyConfig {
            grpc: GrpcConfig {
                listen_addr: "127.0.0.1:8081".to_string(),
                ..GrpcConfig::default()
            },
            remoting: RemotingConfig {
                enabled: true,
                listen_addr: "127.0.0.1:8080".to_string(),
                ..RemotingConfig::default()
            },
            ..ProxyConfig::default()
        };

        validate_proxy_security(
            &security,
            &config,
            None,
            Some(std::net::SocketAddr::from(([127, 0, 0, 1], 8088))),
        )
        .expect("loopback-only Proxy bootstrap should pass");

        config.grpc.listen_addr = "0.0.0.0:8081".to_string();
        assert!(validate_proxy_security(&security, &config, None, None).is_err());
    }

    #[test]
    fn development_security_rejects_public_prometheus_listener() {
        let security = rocketmq_security_api::SecurityBootstrap::Enabled(SecurityBootstrapConfig::new(
            SecurityBootstrapProfile::DevelopmentInsecureLoopback,
        ));
        let config = ProxyConfig {
            grpc: GrpcConfig {
                listen_addr: "127.0.0.1:8081".to_string(),
                ..GrpcConfig::default()
            },
            ..ProxyConfig::default()
        };

        assert!(validate_proxy_security(
            &security,
            &config,
            Some(std::net::SocketAddr::from(([0, 0, 0, 0], 5557))),
            None,
        )
        .is_err());
    }

    #[test]
    fn proxy_security_error_redacts_and_preserves_typed_source() {
        let provider = rocketmq_security_api::SecurityProviderError::caused_by(
            rocketmq_security_api::SecurityProviderFailure::Unavailable,
            rocketmq_security_api::SecurityOperation::ReadSecret,
            std::io::Error::other("secret\r\n/private/provider/path"),
        );

        let error = proxy_security_provider_error(provider);
        assert!(!error.to_string().contains("secret"));
        assert!(!error.to_string().contains("private/provider/path"));
        let ProxyError::SharedCanonical(source) = error else {
            panic!("security bootstrap failure must retain a shared canonical source")
        };
        assert_eq!(source.descriptor(), &rocketmq_error::SECURITY_PROVIDER_UNAVAILABLE);
        let io = std::error::Error::source(source.as_ref()).expect("I/O cause must remain available");
        assert!(io.downcast_ref::<std::io::Error>().is_some());

        let contract = proxy_security_contract_error(SecurityContractViolation::BootstrapProfileRequired);
        assert_eq!(
            contract.descriptor(),
            &rocketmq_error::SECURITY_PROVIDER_CONTRACT_VIOLATION
        );
    }

    #[test]
    fn proxy_cli_parses_log_filter_override() {
        let args = Args::parse_from(["rocketmq-proxy-rust", "--log-filter", "info,rocketmq_proxy=debug"])
            .expect("log filter should parse");

        assert_eq!(args.log_filter.as_deref(), Some("info,rocketmq_proxy=debug"));
    }

    #[test]
    fn proxy_cli_remoting_access_addr_overrides_and_is_validated() {
        let args = Args::parse_from([
            "rocketmq-proxy-rust",
            "--enableRemoting",
            "--remotingAccessAddr",
            "proxy.example.com:18080",
        ])
        .expect("access address should parse");
        let mut config = ProxyConfig::default();
        apply_overrides(&mut config, &args).expect("valid access address should apply");
        assert_eq!(config.remoting.access_addr.as_deref(), Some("proxy.example.com:18080"));

        let args = Args::parse_from([
            "rocketmq-proxy-rust",
            "--enableRemoting",
            "--remotingAccessAddr",
            "proxy:0",
        ])
        .expect("access address should parse");
        assert!(apply_overrides(&mut ProxyConfig::default(), &args).is_err());
    }

    #[test]
    fn proxy_telemetry_bootstrap_uses_required_logging_defaults() {
        let config = build_proxy_telemetry_bootstrap_config();

        assert_eq!(config.observability.service_name, "rocketmq-proxy");
        assert_eq!(
            config.observability.subscriber_install_policy,
            rocketmq_observability::SubscriberInstallPolicy::Required
        );
        assert!(!config.observability.enabled);
        assert!(config.logging.enabled);
        assert!(config.logging.console.enabled);
        assert!(!config.logging.file.enabled);
        assert_eq!(config.logging.file.file_name_prefix, "rocketmq-proxy");
    }

    #[test]
    fn proxy_telemetry_bootstrap_resolves_environment_over_file_without_losing_file_trace_ratio() {
        let proxy_config = ProxyConfig {
            observability: rocketmq_observability::ObservabilityOverrides {
                traces: rocketmq_observability::TracesOverrides {
                    exporter: Some(rocketmq_observability::TraceExporter::OtlpGrpc),
                    sample_ratio: Some(0.1),
                    ..Default::default()
                },
                otlp: rocketmq_observability::OtlpOverrides {
                    endpoint: Some("http://file-collector:4317".to_string()),
                    protocol: Some(rocketmq_observability::OtlpProtocol::Grpc),
                    ..Default::default()
                },
                ..Default::default()
            },
            ..ProxyConfig::default()
        };
        let environment = rocketmq_observability::TelemetryEnvironmentValues {
            otlp_endpoint: Some("http://env-collector:4317".into()),
            otlp_protocol: Some("grpc".into()),
            ..Default::default()
        };

        let resolution = rocketmq_observability::resolve_telemetry_values(
            "rocketmq-proxy",
            build_proxy_telemetry_bootstrap_config(),
            &proxy_config.observability,
            &environment,
            rocketmq_observability::TelemetryEnvironmentSpec::default(),
        )
        .expect("Proxy telemetry precedence should resolve");

        assert_eq!(
            resolution.bootstrap.observability.otlp.endpoint,
            "http://env-collector:4317"
        );
        assert_eq!(resolution.bootstrap.observability.traces.sample_ratio, 0.1);
    }

    #[test]
    fn proxy_telemetry_bootstrap_preserves_file_only_metrics_selection() {
        let proxy_config = ProxyConfig {
            observability: rocketmq_observability::ObservabilityOverrides {
                metrics: rocketmq_observability::MetricsOverrides {
                    exporter: Some(rocketmq_observability::MetricsExporter::Prometheus),
                    ..Default::default()
                },
                prometheus: rocketmq_observability::PrometheusOverrides {
                    host: Some("127.0.0.1".to_string()),
                    port: Some(5557),
                    path: Some("/metrics".to_string()),
                },
                ..Default::default()
            },
            ..ProxyConfig::default()
        };

        let resolution = rocketmq_observability::resolve_telemetry_values(
            "rocketmq-proxy",
            build_proxy_telemetry_bootstrap_config(),
            &proxy_config.observability,
            &rocketmq_observability::TelemetryEnvironmentValues::default(),
            rocketmq_observability::TelemetryEnvironmentSpec::default(),
        )
        .expect("file-only Proxy metrics should resolve");

        assert!(resolution.bootstrap.observability.metrics.enabled);
        assert!(resolution.process.metrics_enabled());
        assert_eq!(
            resolution.prometheus_listener_addr,
            Some(std::net::SocketAddr::from(([127, 0, 0, 1], 5557)))
        );
    }

    #[test]
    fn proxy_bootstrap_accepts_standard_otlp_environment_values() {
        let environment = rocketmq_observability::TelemetryEnvironmentValues {
            otlp_endpoint: Some("http://collector:4317".into()),
            otlp_protocol: Some("grpc".into()),
            ..Default::default()
        };
        let resolution = rocketmq_observability::resolve_telemetry_values(
            "rocketmq-proxy",
            build_proxy_telemetry_bootstrap_config(),
            &rocketmq_observability::ObservabilityOverrides::default(),
            &environment,
            rocketmq_observability::TelemetryEnvironmentSpec::default(),
        )
        .expect("valid standard OTLP environment should resolve");
        let config = resolution.bootstrap;

        assert!(config.observability.enabled);
        assert_eq!(config.observability.service_name, "rocketmq-proxy");
        assert_eq!(
            config.observability.metrics.exporter,
            rocketmq_observability::MetricsExporter::OtlpGrpc
        );
        assert_eq!(
            config.observability.traces.exporter,
            rocketmq_observability::TraceExporter::OtlpGrpc
        );
        assert_eq!(
            config.observability.logs.exporter,
            rocketmq_observability::LogsExporter::OtlpGrpc
        );
    }
}

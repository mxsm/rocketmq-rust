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
use crate::api::acl_api;
use crate::api::audit_api;
use crate::api::auth_api;
use crate::api::broker_api;
use crate::api::config_api;
use crate::api::consumer_api;
use crate::api::dashboard_api;
use crate::api::health_api;
use crate::api::message_api;
use crate::api::monitor_api;
use crate::api::ops_api;
use crate::api::producer_api;
use crate::api::topic_api;
use crate::api::topology_api;
use crate::error::DashboardError;
use crate::middleware::AGENT_TOOL_HEADER;
use crate::middleware::agent_channel;
use crate::middleware::audit_mutation;
use crate::middleware::http_trace_layer;
use crate::middleware::optional_auth;
use crate::middleware::require_auth;
use crate::middleware::webmcp_gate;
use crate::state::AppState;
use axum::Router;
use axum::http::HeaderValue;
use axum::http::header::CONTENT_TYPE;
use axum::http::header::HeaderName;
use axum::middleware;
use axum::routing::delete;
use axum::routing::get;
use axum::routing::post;
use axum::routing::put;
use tower_http::cors::CorsLayer;

pub fn build_router(state: AppState) -> Router {
    let protected_routes = Router::new()
        .route("/api/ops/storage/status", get(ops_api::storage_status_handler))
        .route("/api/dashboard/overview", get(dashboard_api::overview))
        .route("/api/dashboard/topic-current", get(dashboard_api::topic_current))
        .route("/api/dashboard/brokers/history", get(dashboard_api::broker_history))
        .route("/api/dashboard/topics/history", get(dashboard_api::topic_history))
        .route("/api/topology", get(topology_api::topology))
        .route("/api/topics", get(topic_api::list_topics).post(topic_api::create_topic))
        .route(
            "/api/topics/{topic}",
            get(topic_api::get_topic)
                .put(topic_api::update_topic)
                .delete(topic_api::delete_topic),
        )
        .route("/api/topics/{topic}/route", get(topic_api::topic_route))
        .route("/api/topics/{topic}/stats", get(topic_api::topic_stats))
        .route("/api/topics/{topic}/config", get(topic_api::topic_config))
        .route("/api/topics/{topic}/consumers", get(topic_api::topic_consumers))
        .route(
            "/api/topics/{topic}/test-message",
            post(topic_api::send_topic_test_message),
        )
        .route(
            "/api/topics/{topic}/consumer-offset/reset",
            post(topic_api::reset_topic_consumer_offset),
        )
        .route(
            "/api/topics/{topic}/consumer-offset/skip",
            post(topic_api::skip_topic_consumer_offset),
        )
        .route(
            "/api/topics/{topic}/brokers/{broker}",
            delete(topic_api::delete_topic_from_broker),
        )
        .route(
            "/api/consumers",
            get(consumer_api::list_consumers).post(consumer_api::create_consumer),
        )
        .route(
            "/api/consumers/{group}",
            get(consumer_api::consumer_summary)
                .put(consumer_api::update_consumer)
                .delete(consumer_api::delete_consumer),
        )
        .route(
            "/api/consumers/{group}/connections",
            get(consumer_api::consumer_connections),
        )
        .route("/api/consumers/{group}/progress", get(consumer_api::consumer_progress))
        .route("/api/consumers/{group}/config", get(consumer_api::consumer_config))
        .route(
            "/api/consumers/{group}/clients/{clientId}/running-info",
            get(consumer_api::consumer_running_info),
        )
        .route(
            "/api/consumers/{group}/clients/{clientId}/jstack",
            get(consumer_api::consumer_jstack),
        )
        .route("/api/consumers/{group}/brokers", get(consumer_api::consumer_brokers))
        .route("/api/consumers/{group}/reset-offset", post(consumer_api::reset_offset))
        .route("/api/producers", get(producer_api::list_producers))
        .route("/api/producers/connections", get(producer_api::producer_connections))
        .route("/api/brokers", get(broker_api::list_brokers))
        .route("/api/brokers/{broker_name}", get(broker_api::broker_runtime))
        .route("/api/brokers/{broker_name}/runtime", get(broker_api::broker_runtime))
        .route(
            "/api/brokers/{broker_name}/config",
            get(broker_api::broker_config).put(broker_api::update_broker_config),
        )
        .route("/api/messages", get(message_api::query_messages))
        .route("/api/messages/by-key", get(message_api::query_message_by_key))
        .route(
            "/api/messages/by-id/{message_id}",
            get(message_api::query_message_by_id),
        )
        .route("/api/messages/dlq", get(message_api::query_dlq_messages))
        .route("/api/messages/dlq/resend", post(message_api::resend_dlq_message))
        .route("/api/messages/dlq/export", get(message_api::export_dlq_messages))
        .route("/api/messages/{message_id}/trace", get(message_api::message_trace))
        .route("/api/messages/{message_id}/resend", post(message_api::resend_message))
        .route("/api/acl/users", get(acl_api::list_users).post(acl_api::create_user))
        .route(
            "/api/acl/users/{access_key}",
            put(acl_api::update_user).delete(acl_api::delete_user),
        )
        .route(
            "/api/acl/policies",
            get(acl_api::list_policies).post(acl_api::create_policy),
        )
        .route(
            "/api/acl/policies/{policy_name}",
            put(acl_api::update_policy).delete(acl_api::delete_policy),
        )
        .route(
            "/api/monitors/consumers",
            get(monitor_api::list_consumer_monitors).post(monitor_api::create_consumer_monitor),
        )
        .route(
            "/api/monitors/consumers/{consumer_group}",
            delete(monitor_api::delete_consumer_monitor),
        )
        .route("/api/config", get(config_api::get_config))
        .route(
            "/api/config/nameservers",
            get(config_api::get_nameserver_availability)
                .post(config_api::add_nameserver)
                .put(config_api::replace_nameservers),
        )
        .route("/api/config/nameservers/current", put(config_api::switch_nameserver))
        .route(
            "/api/config/nameservers/{endpoint_id}",
            delete(config_api::delete_nameserver),
        )
        .route("/api/config/vip-channel", put(config_api::set_vip_channel))
        .route("/api/config/tls", put(config_api::set_tls))
        .route("/api/config/proxies", post(config_api::add_proxy))
        .route("/api/config/proxies/current", put(config_api::switch_proxy))
        .route("/api/config/proxies/{endpoint_id}", delete(config_api::delete_proxy))
        // Each route layer wraps the previous one. Authenticate first, then
        // parse provenance and audit even the mutations rejected by the gate.
        .route_layer(middleware::from_fn_with_state(state.clone(), webmcp_gate))
        .route_layer(middleware::from_fn_with_state(state.clone(), audit_mutation))
        .route_layer(middleware::from_fn(agent_channel))
        .route_layer(middleware::from_fn_with_state(state.clone(), require_auth));

    let session_status_route = Router::new()
        .route("/api/auth/session", get(auth_api::session))
        .layer(middleware::from_fn_with_state(state.clone(), optional_auth));
    let secured_auth_routes = Router::new()
        .route("/api/auth/logout", post(auth_api::logout))
        .route_layer(middleware::from_fn_with_state(state.clone(), webmcp_gate))
        .route_layer(middleware::from_fn_with_state(state.clone(), audit_mutation))
        .route_layer(middleware::from_fn(agent_channel))
        .route_layer(middleware::from_fn_with_state(state.clone(), require_auth));
    let auth_routes = session_status_route.merge(secured_auth_routes);

    let admin_session_audit_routes = Router::new()
        .route("/api/auth/sessions", get(audit_api::list_sessions))
        .route("/api/auth/sessions/revoke-all", post(audit_api::revoke_all_sessions))
        .route("/api/audit/events", get(audit_api::list_events))
        .route_layer(middleware::from_fn_with_state(state.clone(), webmcp_gate))
        .route_layer(middleware::from_fn_with_state(state.clone(), audit_mutation))
        .route_layer(middleware::from_fn(agent_channel))
        .route_layer(middleware::from_fn_with_state(state.clone(), require_auth));

    let router = Router::new()
        .route("/api/health", get(health_api::health))
        .route("/api/health/live", get(health_api::live))
        .route("/api/health/ready", get(health_api::ready))
        .route("/api/auth/login", post(auth_api::login))
        .merge(auth_routes)
        .merge(admin_session_audit_routes)
        .merge(protected_routes)
        .fallback(route_not_found)
        .method_not_allowed_fallback(method_not_allowed)
        .layer(http_trace_layer())
        .with_state(state.clone());

    let Some(origin) = state.auth_state.allowed_origin() else {
        return router;
    };
    router.layer(cors_layer(origin))
}

async fn route_not_found() -> DashboardError {
    DashboardError::RouteNotFound
}

async fn method_not_allowed() -> DashboardError {
    DashboardError::MethodNotAllowed
}

fn cors_layer(origin: HeaderValue) -> CorsLayer {
    CorsLayer::new()
        .allow_origin(origin)
        .allow_credentials(true)
        .allow_methods([
            axum::http::Method::GET,
            axum::http::Method::POST,
            axum::http::Method::PUT,
            axum::http::Method::DELETE,
        ])
        .allow_headers([CONTENT_TYPE, AGENT_TOOL_HEADER])
        .expose_headers([HeaderName::from_static("x-dashboard-audit")])
}

#[cfg(test)]
mod tests {
    use super::build_router;
    use super::cors_layer;
    use super::method_not_allowed;
    use super::route_not_found;
    use crate::config::AppConfig;
    use crate::config::AuthConfig;
    use crate::config::ServerConfig;
    use crate::config::SqlPoolConfig;
    use crate::config::StorageConfig;
    use crate::config::WebMcpMode;
    use crate::middleware::AGENT_TOOL_HEADER;
    use crate::model::DashboardConfigView;
    use crate::model::StorageEngine;
    use crate::state::AppState;
    use axum::Router;
    use axum::body::Body;
    use axum::body::to_bytes;
    use axum::http::HeaderValue;
    use axum::http::Method;
    use axum::http::Request;
    use axum::http::StatusCode;
    use axum::http::header::ALLOW;
    use axum::http::header::CONTENT_TYPE;
    use axum::http::header::SET_COOKIE;
    use axum::response::IntoResponse;
    use axum::response::Response;
    use axum::routing::get;
    use rocketmq_admin_core::client_adapter::ClientRuntime;
    use rocketmq_admin_core::client_adapter::ClientRuntimeConfig;
    use rocketmq_runtime::RuntimeOwner;
    use serde_json::Value;
    use serde_json::json;
    use std::path::PathBuf;
    use std::sync::Arc;
    use tower::ServiceExt;

    #[tokio::test]
    async fn route_and_method_fallbacks_use_json_and_preserve_allow() {
        let app = Router::new()
            .route("/known", get(|| async { "ok" }))
            .fallback(route_not_found)
            .method_not_allowed_fallback(method_not_allowed);

        let not_found = app
            .clone()
            .oneshot(Request::get("/missing").body(Body::empty()).expect("request"))
            .await
            .expect("response");
        assert_eq!(not_found.status(), StatusCode::NOT_FOUND);
        let not_found_body = to_bytes(not_found.into_body(), 4_096).await.expect("body");
        let not_found_json: serde_json::Value = serde_json::from_slice(&not_found_body).expect("JSON");
        assert_eq!(not_found_json["code"], "API_ROUTE_NOT_FOUND");

        let method_not_allowed_response = app
            .oneshot(Request::post("/known").body(Body::empty()).expect("request"))
            .await
            .expect("response");
        assert_eq!(method_not_allowed_response.status(), StatusCode::METHOD_NOT_ALLOWED);
        assert_eq!(
            method_not_allowed_response
                .headers()
                .get(ALLOW)
                .and_then(|value| value.to_str().ok()),
            Some("GET,HEAD")
        );
        let method_body = to_bytes(method_not_allowed_response.into_body(), 4_096)
            .await
            .expect("body");
        let method_json: serde_json::Value = serde_json::from_slice(&method_body).expect("JSON");
        assert_eq!(method_json["code"], "METHOD_NOT_ALLOWED");
    }

    fn test_config(data_path: PathBuf) -> AppConfig {
        AppConfig {
            server: ServerConfig {
                host: "127.0.0.1".to_string(),
                port: 0,
            },
            storage: StorageConfig {
                backend: StorageEngine::File,
                data_path,
                database_url: None,
                pool: SqlPoolConfig::default(),
            },
            auth: AuthConfig {
                login_required: true,
                username: "admin".to_string(),
                password: "test-password".to_string(),
                cookie_secure: false,
                ..AuthConfig::default()
            },
            dashboard_history_interval_secs: 0,
            dashboard_history_retention_days: 30,
            dashboard_history_retention_batch_size: 500,
            dashboard_history_lease_ttl_secs: 30,
            webmcp_mode: Default::default(),
            initial_config: DashboardConfigView::default(),
            admin_credentials: None,
        }
    }

    async fn test_state(owner: &RuntimeOwner, data_path: PathBuf) -> (AppState, Arc<ClientRuntime>) {
        test_state_with_config(owner, test_config(data_path)).await
    }

    async fn test_state_with_config(owner: &RuntimeOwner, config: AppConfig) -> (AppState, Arc<ClientRuntime>) {
        let client_runtime = ClientRuntime::try_new(
            owner.root_context().component("router-auth-test-admin-client"),
            ClientRuntimeConfig::default(),
            rocketmq_observability::TelemetryHandle::noop(),
        )
        .expect("client runtime");
        let state = AppState::try_new_without_environment_convergence(config, client_runtime.clone())
            .await
            .expect("app state");
        (state, client_runtime)
    }

    async fn login_cookie(app: &Router) -> String {
        let response = app
            .clone()
            .oneshot(
                Request::post("/api/auth/login")
                    .header(CONTENT_TYPE, "application/json")
                    .body(Body::from(r#"{"username":"admin","password":"test-password"}"#))
                    .expect("login request"),
            )
            .await
            .expect("login response");
        assert_eq!(response.status(), StatusCode::OK);
        let set_cookie = response
            .headers()
            .get(SET_COOKIE)
            .and_then(|value| value.to_str().ok())
            .expect("session cookie")
            .to_string();
        assert!(set_cookie.contains("; HttpOnly;"));
        assert!(set_cookie.contains("; SameSite=Strict"));
        let cookie = set_cookie.split(';').next().expect("cookie pair").to_string();
        let token = cookie.strip_prefix("dashboard_session=").expect("session cookie name");
        let body = to_bytes(response.into_body(), 4_096).await.expect("login body");
        let json: serde_json::Value = serde_json::from_slice(&body).expect("login json");
        assert_eq!(json["data"]["authenticated"], true);
        assert!(json["data"].get("sessionId").is_none());
        assert!(
            !String::from_utf8(body.to_vec())
                .expect("utf-8 login body")
                .contains(token)
        );
        cookie
    }

    #[tokio::test]
    async fn webmcp_preflight_keeps_credentialed_cors_and_allows_the_agent_header() {
        let app = Router::new()
            .route("/api/ping", get(|| async { "ok" }))
            .layer(cors_layer(HeaderValue::from_static("https://console.example")));
        let request = Request::builder()
            .method("OPTIONS")
            .uri("/api/ping")
            .header("origin", "https://console.example")
            .header("access-control-request-method", "POST")
            .header("access-control-request-headers", AGENT_TOOL_HEADER.as_str())
            .body(Body::empty())
            .expect("valid preflight request");

        let response = app.oneshot(request).await.expect("cors layer response");

        assert_eq!(response.status(), StatusCode::OK);
        assert_eq!(
            response
                .headers()
                .get("access-control-allow-origin")
                .and_then(|value| value.to_str().ok()),
            Some("https://console.example")
        );
        assert_eq!(
            response
                .headers()
                .get("access-control-allow-credentials")
                .and_then(|value| value.to_str().ok()),
            Some("true")
        );
        let allowed = response.headers()["access-control-allow-headers"].to_str().unwrap();
        assert!(allowed.split(',').any(|name| name.trim() == AGENT_TOOL_HEADER.as_str()));
    }

    async fn webmcp_request(
        app: &Router,
        method: Method,
        path: &str,
        cookie: Option<&str>,
        tools: &[HeaderValue],
        body: Body,
    ) -> Response {
        let mut request = Request::builder()
            .method(method)
            .uri(path)
            .header(CONTENT_TYPE, "application/json");
        if let Some(cookie) = cookie {
            request = request.header("cookie", cookie);
        }
        for tool in tools {
            request = request.header(AGENT_TOOL_HEADER, tool);
        }
        app.clone().oneshot(request.body(body).unwrap()).await.unwrap()
    }

    async fn webmcp_json(response: Response) -> Value {
        let body = to_bytes(response.into_body(), 65_536).await.unwrap();
        serde_json::from_slice(&body).unwrap()
    }

    async fn assert_webmcp_response(response: Response, status: StatusCode, code: &str) {
        assert_eq!(response.status(), status, "{code}");
        assert_eq!(webmcp_json(response).await["code"], code);
    }

    #[test]
    fn legacy_message_query_retains_public_signature_and_missing_topic_response() {
        let directory = tempfile::tempdir().expect("data directory");
        let owner = RuntimeOwner::new().expect("runtime owner");
        owner.block_on(async {
            let (state, runtime) = test_state(&owner, directory.path().to_path_buf()).await;
            let old_call = state
                .admin_client
                .query_messages(None, None, Some("client-id"), None, None, None, None)
                .await
                .expect_err("message ID lookup must include a topic");
            let response = old_call.into_response();
            let legacy_wire = webmcp_json(response).await;

            let app = build_router(state);
            let cookie = login_cookie(&app).await;
            let response = webmcp_request(
                &app,
                Method::GET,
                "/api/messages?messageId=client-id",
                Some(&cookie),
                &[],
                Body::empty(),
            )
            .await;
            assert_eq!(response.status(), StatusCode::BAD_REQUEST);
            assert_eq!(webmcp_json(response).await, legacy_wire);
            runtime.shutdown().await.log_if_unhealthy();
        });
        owner.shutdown_runtime_blocking().expect("runtime shutdown");
    }

    #[test]
    fn webmcp_gate_enforces_modes_on_actual_dashboard_routes() {
        let directory = tempfile::tempdir().unwrap();
        let owner = RuntimeOwner::new().unwrap();
        owner.block_on(async {
            for (mode, wire_mode) in [
                (WebMcpMode::Off, "off"),
                (WebMcpMode::Read, "read"),
                (WebMcpMode::Write, "write"),
            ] {
                let mut config = test_config(directory.path().join(wire_mode));
                config.webmcp_mode = mode;
                let (state, runtime) = test_state_with_config(&owner, config).await;
                let app = build_router(state);
                let cookie = login_cookie(&app).await;
                let tool = [HeaderValue::from_static("dashboard_test")];

                let request = |method, path, agent| {
                    let tools = if agent { tool.as_slice() } else { &[] };
                    webmcp_request(&app, method, path, Some(&cookie), tools, Body::from("null"))
                };

                let manual_config = request(Method::GET, "/api/config", false).await;
                assert_eq!(manual_config.status(), StatusCode::OK);
                assert_eq!(webmcp_json(manual_config).await["data"]["webmcpMode"], wire_mode);
                for path in ["/api/config", "/api/audit/events"] {
                    let read = request(Method::GET, path, true).await;
                    if mode == WebMcpMode::Off {
                        assert_webmcp_response(read, StatusCode::FORBIDDEN, "WEBMCP_DISABLED").await;
                    } else {
                        assert_eq!(read.status(), StatusCode::OK, "{wire_mode} {path}");
                    }
                }

                for (method, path) in [
                    (Method::POST, "/api/topics"),
                    (Method::PUT, "/api/topics/orders"),
                    (Method::POST, "/api/consumers"),
                    (Method::PUT, "/api/consumers/orders"),
                    (Method::POST, "/api/consumers/orders/reset-offset"),
                    (Method::POST, "/api/topics/orders/test-message"),
                ] {
                    let response = request(method.clone(), path, true).await;
                    let (status, code) = match mode {
                        WebMcpMode::Off => (StatusCode::FORBIDDEN, "WEBMCP_DISABLED"),
                        WebMcpMode::Read => (StatusCode::FORBIDDEN, "WEBMCP_WRITE_DISABLED"),
                        // Null JSON reaches the handler extractor without attempting a broker operation.
                        WebMcpMode::Write => (StatusCode::UNPROCESSABLE_ENTITY, "INVALID_JSON_DATA"),
                    };
                    assert_webmcp_response(response, status, code).await;
                    assert_webmcp_response(
                        request(method, path, false).await,
                        StatusCode::UNPROCESSABLE_ENTITY,
                        "INVALID_JSON_DATA",
                    )
                    .await;
                }

                for (method, path) in [
                    (Method::DELETE, "/api/topics/orders"),
                    (Method::POST, "/api/topics/orders/consumer-offset/reset"),
                    (Method::GET, "/api/messages/dlq/export"),
                    (Method::GET, "/api/consumers/orders/clients/client-a/jstack"),
                    (Method::GET, "/api/auth/sessions"),
                    (Method::POST, "/api/auth/sessions/revoke-all"),
                    (Method::POST, "/api/auth/logout"),
                ] {
                    assert_webmcp_response(
                        request(method, path, true).await,
                        StatusCode::FORBIDDEN,
                        "WEBMCP_TOOL_NOT_ALLOWED",
                    )
                    .await;
                }
                assert_eq!(
                    request(Method::HEAD, "/api/messages/dlq/export", true).await.status(),
                    StatusCode::FORBIDDEN
                );
                assert_eq!(
                    request(Method::GET, "/api/auth/sessions", false).await.status(),
                    StatusCode::OK
                );
                assert_webmcp_response(
                    request(Method::POST, "/api/auth/sessions/revoke-all", false).await,
                    StatusCode::UNPROCESSABLE_ENTITY,
                    "INVALID_JSON_DATA",
                )
                .await;

                drop(app);
                runtime.shutdown().await.log_if_unhealthy();
            }
        });
        owner.shutdown_runtime_blocking().unwrap();
    }

    #[test]
    fn webmcp_validates_headers_after_authentication_without_echoing_values() {
        let directory = tempfile::tempdir().unwrap();
        let owner = RuntimeOwner::new().unwrap();
        owner.block_on(async {
            let mut config = test_config(directory.path().join("dashboard"));
            config.webmcp_mode = WebMcpMode::Read;
            let (state, runtime) = test_state_with_config(&owner, config).await;
            let app = build_router(state);
            let cookie = login_cookie(&app).await;
            for (path, bad_headers, values) in [
                (
                    "/api/config",
                    vec![HeaderValue::from_static("Bad-Name")],
                    &["Bad-Name"][..],
                ),
                (
                    "/api/config",
                    vec![HeaderValue::from_static("abcdefghijklmnopqrstuvwxyzabcde")],
                    &["abcdefghijklmnopqrstuvwxyzabcde"][..],
                ),
                (
                    "/api/auth/sessions",
                    vec![
                        HeaderValue::from_static("first_tool"),
                        HeaderValue::from_static("second_tool"),
                    ],
                    &["first_tool", "second_tool"][..],
                ),
            ] {
                assert_webmcp_response(
                    webmcp_request(&app, Method::GET, path, None, &bad_headers, Body::empty()).await,
                    StatusCode::UNAUTHORIZED,
                    "AUTH_ERROR",
                )
                .await;
                let rejected =
                    webmcp_request(&app, Method::GET, path, Some(&cookie), &bad_headers, Body::empty()).await;
                assert_eq!(rejected.status(), StatusCode::BAD_REQUEST);
                let json = webmcp_json(rejected).await;
                assert_eq!(json["code"], "WEBMCP_TOOL_HEADER_INVALID");
                for value in values {
                    assert!(!json.to_string().contains(value));
                }
            }
            assert_eq!(
                webmcp_request(
                    &app,
                    Method::GET,
                    "/api/config",
                    Some(&cookie),
                    &[HeaderValue::from_static("valid_tool_1")],
                    Body::empty()
                )
                .await
                .status(),
                StatusCode::OK
            );

            drop(app);
            runtime.shutdown().await.log_if_unhealthy();
        });
        owner.shutdown_runtime_blocking().unwrap();
    }

    #[test]
    fn webmcp_audits_rejected_mutations_and_preserves_transactional_ui_provenance() {
        let directory = tempfile::tempdir().unwrap();
        let owner = RuntimeOwner::new().unwrap();
        owner.block_on(async {
            let mut config = test_config(directory.path().join("dashboard"));
            config.webmcp_mode = WebMcpMode::Read;
            let (state, runtime) = test_state_with_config(&owner, config).await;
            let app = build_router(state);
            let cookie = login_cookie(&app).await;
            let tool = [HeaderValue::from_static("create_topic")];

            for (method, path, code) in [
                (Method::POST, "/api/topics", "WEBMCP_WRITE_DISABLED"),
                (Method::POST, "/api/auth/logout", "WEBMCP_TOOL_NOT_ALLOWED"),
                (Method::POST, "/api/auth/sessions/revoke-all", "WEBMCP_TOOL_NOT_ALLOWED"),
            ] {
                assert_webmcp_response(
                    webmcp_request(
                        &app,
                        method,
                        path,
                        Some(&cookie),
                        &tool,
                        Body::from(r#"{"username":"sensitive-request-data","password":"secret"}"#),
                    )
                    .await,
                    StatusCode::FORBIDDEN,
                    code,
                )
                .await;
            }
            assert_webmcp_response(
                webmcp_request(
                    &app,
                    Method::POST,
                    "/api/topics",
                    Some(&cookie),
                    &[],
                    Body::from("null"),
                )
                .await,
                StatusCode::UNPROCESSABLE_ENTITY,
                "INVALID_JSON_DATA",
            )
            .await;

            let current =
                webmcp_json(webmcp_request(&app, Method::GET, "/api/config", Some(&cookie), &[], Body::empty()).await)
                    .await;
            let changed = webmcp_request(
                &app,
                Method::PUT,
                "/api/config/tls",
                Some(&cookie),
                &[],
                Body::from(
                    json!({
                        "enabled": !current["data"]["useTLS"].as_bool().unwrap(),
                        "expectedRevision": current["data"]["revision"],
                        "webmcpMode": "write"
                    })
                    .to_string(),
                ),
            )
            .await;
            assert_eq!(changed.status(), StatusCode::OK);
            assert_eq!(webmcp_json(changed).await["data"]["config"]["webmcpMode"], "read");
            let current =
                webmcp_json(webmcp_request(&app, Method::GET, "/api/config", Some(&cookie), &[], Body::empty()).await)
                    .await;
            assert_eq!(current["data"]["webmcpMode"], "read");

            let monitor = webmcp_request(
                &app,
                Method::POST,
                "/api/monitors/consumers",
                Some(&cookie),
                &[],
                Body::from(
                    json!({
                        "environmentId": current["data"]["environmentId"],
                        "consumerGroup": "orders", "minCount": 1, "maxDiffTotal": 100, "expectedRevision": 0
                    })
                    .to_string(),
                ),
            )
            .await;
            assert_eq!(monitor.status(), StatusCode::OK);

            let logout = webmcp_request(
                &app,
                Method::POST,
                "/api/auth/logout",
                Some(&cookie),
                &[],
                Body::empty(),
            )
            .await;
            assert_eq!(logout.status(), StatusCode::OK);
            let cookie = login_cookie(&app).await;
            let revoke_all = webmcp_request(
                &app,
                Method::POST,
                "/api/auth/sessions/revoke-all",
                Some(&cookie),
                &[],
                Body::from(r#"{"username":"admin"}"#),
            )
            .await;
            assert_eq!(revoke_all.status(), StatusCode::OK);
            assert_eq!(webmcp_json(revoke_all).await["data"]["revoked"], 1);
            let cookie = login_cookie(&app).await;

            let audit = webmcp_json(
                webmcp_request(
                    &app,
                    Method::GET,
                    "/api/audit/events",
                    Some(&cookie),
                    &[],
                    Body::empty(),
                )
                .await,
            )
            .await;
            let events: Vec<crate::model::AuditEventView> =
                serde_json::from_value(audit["data"]["events"].clone()).unwrap();
            use crate::model::AuditAction::{
                ConfigTlsSet, MonitorUpsert, SessionRevokeAll, SessionRevokeCurrent, TopicCreate,
            };
            use crate::model::AuditOutcome::{Rejected, Succeeded};
            for (action, outcome, agent) in [
                (TopicCreate, Rejected, true),
                (TopicCreate, Rejected, false),
                (SessionRevokeCurrent, Rejected, true),
                (SessionRevokeCurrent, Succeeded, false),
                (SessionRevokeAll, Rejected, true),
                (SessionRevokeAll, Succeeded, false),
                (ConfigTlsSet, Succeeded, false),
                (MonitorUpsert, Succeeded, false),
            ] {
                let detail = if agent {
                    json!({"operation": action.code(), "channel": "webmcp", "tool": "create_topic"})
                } else {
                    json!({"operation": action.code(), "channel": "ui"})
                };
                assert_eq!(
                    events
                        .iter()
                        .filter(|event| {
                            event.action == action && event.outcome == outcome && event.detail.as_ref() == Some(&detail)
                        })
                        .count(),
                    1,
                    "{action:?} {outcome:?} {detail}"
                );
            }
            let mutation_events = events
                .iter()
                .filter(|event| event.action != crate::model::AuditAction::SessionCreate)
                .count();
            assert_eq!(mutation_events, 8);
            assert!(!audit.to_string().contains("sensitive-request-data"));
            assert!(!audit.to_string().contains("secret"));
            assert!(
                !audit
                    .to_string()
                    .contains(cookie.strip_prefix("dashboard_session=").unwrap())
            );

            drop(app);
            runtime.shutdown().await.log_if_unhealthy();
        });
        owner.shutdown_runtime_blocking().unwrap();
    }

    #[test]
    fn login_session_and_logout_use_only_the_http_only_cookie() {
        let directory = tempfile::tempdir().expect("temp dir");
        let owner = RuntimeOwner::new().expect("runtime owner");
        owner.block_on(async {
            let (state, client_runtime) = test_state(&owner, directory.path().join("dashboard")).await;
            let app = build_router(state.clone());
            let cookie = login_cookie(&app).await;

            let session_request = Request::builder()
                .uri("/api/auth/session")
                .header("cookie", &cookie)
                .body(Body::empty())
                .expect("session request");
            let session_response = app.clone().oneshot(session_request).await.expect("session response");
            assert_eq!(session_response.status(), StatusCode::OK);
            let session_body = to_bytes(session_response.into_body(), 4_096)
                .await
                .expect("session body");
            let session_json: serde_json::Value = serde_json::from_slice(&session_body).expect("session json");
            assert_eq!(session_json["data"]["authenticated"], true);
            assert!(session_json["data"].get("sessionId").is_none());

            let logout_response = app
                .clone()
                .oneshot(
                    Request::post("/api/auth/logout")
                        .header("cookie", cookie)
                        .body(Body::empty())
                        .expect("logout request"),
                )
                .await
                .expect("logout response");
            assert_eq!(logout_response.status(), StatusCode::OK);
            let clear_cookie = logout_response
                .headers()
                .get(SET_COOKIE)
                .and_then(|value| value.to_str().ok())
                .expect("cleared session cookie");
            assert!(clear_cookie.starts_with("dashboard_session=;"));
            assert!(clear_cookie.contains("; HttpOnly;"));
            assert!(clear_cookie.contains("; Max-Age=0"));

            drop(app);
            drop(state);
            client_runtime.shutdown().await.log_if_unhealthy();
        });
        owner.shutdown_runtime_blocking().expect("runtime shutdown");
    }

    #[test]
    fn topology_is_a_protected_route() {
        let directory = tempfile::tempdir().expect("temp dir");
        let owner = RuntimeOwner::new().expect("runtime owner");
        owner.block_on(async {
            let (state, client_runtime) = test_state(&owner, directory.path().join("dashboard")).await;
            let app = build_router(state.clone());

            let response = app
                .clone()
                .oneshot(
                    Request::builder()
                        .uri("/api/topology?skipSystem=true")
                        .body(Body::empty())
                        .expect("topology request"),
                )
                .await
                .expect("topology response");
            assert_eq!(response.status(), StatusCode::UNAUTHORIZED);

            drop(app);
            drop(state);
            client_runtime.shutdown().await.log_if_unhealthy();
        });
        owner.shutdown_runtime_blocking().expect("runtime shutdown");
    }

    #[test]
    fn storage_status_is_authenticated_while_public_health_is_minimal() {
        let directory = tempfile::tempdir().expect("temp dir");
        let owner = RuntimeOwner::new().expect("runtime owner");
        owner.block_on(async {
            let (state, client_runtime) = test_state(&owner, directory.path().join("dashboard")).await;
            let app = build_router(state.clone());

            let live_response = app
                .clone()
                .oneshot(
                    Request::builder()
                        .uri("/api/health/live")
                        .body(Body::empty())
                        .expect("health request"),
                )
                .await
                .expect("health response");
            assert_eq!(live_response.status(), StatusCode::OK);
            let live_body = to_bytes(live_response.into_body(), 4_096).await.expect("health body");
            let live_json: serde_json::Value = serde_json::from_slice(&live_body).expect("health json");
            assert_eq!(live_json["data"], serde_json::json!({ "status": "UP" }));

            let denied = app
                .clone()
                .oneshot(
                    Request::builder()
                        .uri("/api/ops/storage/status")
                        .body(Body::empty())
                        .expect("status request"),
                )
                .await
                .expect("denied status response");
            assert_eq!(denied.status(), StatusCode::UNAUTHORIZED);

            let cookie = login_cookie(&app).await;
            let response = app
                .clone()
                .oneshot(
                    Request::builder()
                        .uri("/api/ops/storage/status")
                        .header("cookie", cookie)
                        .body(Body::empty())
                        .expect("authenticated status request"),
                )
                .await
                .expect("status response");
            assert_eq!(response.status(), StatusCode::OK);
            let body = to_bytes(response.into_body(), 4_096).await.expect("status body");
            let json: serde_json::Value = serde_json::from_slice(&body).expect("status json");
            assert_eq!(json["data"]["backend"], "file");
            assert!(json["data"].get("dataPath").is_none());
            assert!(json["data"].get("databaseUrl").is_none());

            drop(app);
            drop(state);
            client_runtime.shutdown().await.log_if_unhealthy();
        });
        owner.shutdown_runtime_blocking().expect("runtime shutdown");
    }
}

use std::{
    collections::{BTreeMap, BTreeSet},
    convert::TryFrom,
    env,
    sync::{Arc, RwLock},
    time::{Duration, Instant},
};

use axum::{
    Extension, Json, Router,
    body::{Body, Bytes},
    extract::{DefaultBodyLimit, MatchedPath, Path, Query, Request, State},
    http::{HeaderMap, Method, StatusCode, Uri},
    middleware::{self, Next},
    response::{
        IntoResponse, Response, Sse,
        sse::{Event, KeepAlive},
    },
    routing::{any, delete, get, post},
};
use base64::{Engine as _, engine::general_purpose};
use centaur_session_core::{
    AppChat, ChatDestination, MessageRole, ThreadKey,
    dispatch::{Dispatch, Mode},
};
use centaur_session_runtime::{
    CreateOrGetSessionOutcome, ExecuteSessionInput, HarnessConflictPolicy, HarnessSelection,
    Responder, SandboxRuntime, SessionPrincipalRegistrar, SessionRuntime, SessionRuntimeError,
    UserInputError,
};
use centaur_session_sqlx::{PgSessionStore, SessionStoreError};
use centaur_telemetry::{
    PrometheusHandle, http_status_class, prometheus_handle, record_http_request_finished,
    record_http_request_started,
};
use centaur_workflows::{
    CreateWorkflowRunRequest, WebhookFilter, WorkflowRuntime, WorkflowWebhookAuth,
    WorkflowWebhookSpec, WorkflowWebhookTriggerKey,
};
use futures_util::{Stream, StreamExt};
use hmac::{Hmac, KeyInit, Mac};
use serde_json::{Value, json};
use sha2::{Digest, Sha256};
use sqlx::PgPool;
use tower_http::trace::TraceLayer;
use tracing::Span;

use crate::{
    ApiError,
    api_clients::{
        ApiClientContext, ChannelPrincipal, api_client_read_access_ended, end_events_when,
        issue_api_client_token, principal_oid, prompt_preview, select_principal,
    },
    api_jwt::{bearer_jwt_from_headers, decode_jwt_payload, verify_console_jwt},
    auth::{ApiAuthConfig, AuthenticatedCaller, CallerClass, Capability},
    console_session::ConsoleSessionConfig,
    hands::{create_hand_lease, touch_hand_lease},
    mcp::{mcp_enabled, mcp_get, mcp_post, mcp_protected_resource_metadata},
    session_admission::SessionAdmission,
    slack_external_teams::{get_slack_external_team_ids, replace_slack_external_team_ids},
    slack_proxy::{slack_proxy_router, thread_images},
    types::{
        AnswerUserInputRequest, AppendMessagesRequest, AppendMessagesResponse,
        CreateSessionRequest, CreateSessionResponse, DiscordThreadContext,
        EmitWorkflowEventRequest, EventsQuery, ExecuteSessionRequest, ExecuteSessionResponse,
        GithubThreadContext, InterruptSessionExecutionRequest, InterruptSessionExecutionResponse,
        LinearThreadContext, ListWorkflowRunsQuery, OnHarnessConflict, SessionContextResponse,
        SessionSseEvent, SlackThreadContext, stream_error_sse,
    },
    user_assertion::UserAssertions,
};

#[derive(Clone)]
pub struct AppState {
    initialized: Arc<RwLock<Option<AppRuntimeState>>>,
    metrics: PrometheusHandle,
    auth: ApiAuthConfig,
    /// Console's database, read-only, for API client authentication and the
    /// turn path.
    console_db: Option<PgPool>,
    /// A second Console pool without the read-only default, for the
    /// Console handlers. Their handlers prefer it and fall back to the
    /// read-only pool when only that one is configured.
    console_write_db: Option<PgPool>,
    /// Rust-issued Console sessions, when the console API layer is enabled.
    console_session: Option<ConsoleSessionConfig>,
    /// Whether the hands lease routes should exist. The hand pool arrives
    /// with the rest of the runtime, so routes can be mounted before it is
    /// ready.
    hands_enabled: bool,
    /// Verifies the person an API client acts for. Disabled by default.
    user_assertions: UserAssertions,
    session_admission: SessionAdmission,
    /// Console role foreign IDs whose credentials count as shared (multiplayer)
    /// for trace scope classification.
    shared_trace_roles: Vec<String>,
}

#[derive(Clone)]
struct AppRuntimeState {
    runtime: SessionRuntime,
    workflows: Option<WorkflowRuntime>,
    pool: Option<PgPool>,
    hands: Option<crate::hands::HandsRuntime>,
}

impl AppState {
    pub fn unready(auth: ApiAuthConfig) -> Self {
        Self {
            initialized: Arc::new(RwLock::new(None)),
            metrics: prometheus_handle().expect("failed to initialize Prometheus metrics recorder"),
            auth,
            console_db: None,
            console_write_db: None,
            console_session: None,
            hands_enabled: false,
            user_assertions: UserAssertions::default(),
            session_admission: SessionAdmission::default(),
            shared_trace_roles: centaur_console_db::DEFAULT_SHARED_TRACE_ROLES
                .iter()
                .map(|role| (*role).to_owned())
                .collect(),
        }
    }

    /// Sets which Console role foreign IDs count as shared (multiplayer) for
    /// trace scope classification.
    pub fn with_shared_trace_roles(mut self, roles: Vec<String>) -> Self {
        self.shared_trace_roles = roles;
        self
    }

    pub(crate) fn shared_trace_roles(&self) -> &[String] {
        &self.shared_trace_roles
    }

    /// Lets allowlisted API clients act for a verified person.
    pub fn with_user_assertions(mut self, assertions: UserAssertions) -> Self {
        self.user_assertions = assertions;
        self
    }

    pub(crate) fn user_assertions(&self) -> &UserAssertions {
        &self.user_assertions
    }

    /// Applies the deployment's channel, enclave, and file rules.
    pub fn with_session_admission(mut self, admission: SessionAdmission) -> Self {
        self.session_admission = admission;
        self
    }

    pub(crate) fn session_admission(&self) -> &SessionAdmission {
        &self.session_admission
    }

    /// Mount the hand lease routes. They answer once the runtime, with its
    /// hand pool, is marked ready.
    pub fn with_hands_enabled(mut self, enabled: bool) -> Self {
        self.hands_enabled = enabled;
        self
    }

    pub(crate) fn hands_enabled(&self) -> bool {
        self.hands_enabled
    }

    pub(crate) fn hands(&self) -> Option<crate::hands::HandsRuntime> {
        self.initialized()?.hands
    }

    /// Enables the browser-facing Console layer. Mounted only when configured.
    pub fn with_console_session(mut self, config: ConsoleSessionConfig) -> Self {
        self.console_session = Some(config);
        self
    }

    /// Enables API clients, which Console stores in its database. The pool is
    /// the read-only one used by the turn path.
    pub fn with_console_db(mut self, pool: PgPool) -> Self {
        self.console_db = Some(pool);
        self
    }

    /// Sets the writable pool used by the Console handlers.
    pub fn with_console_write_db(mut self, pool: PgPool) -> Self {
        self.console_write_db = Some(pool);
        self
    }

    pub(crate) fn auth(&self) -> &ApiAuthConfig {
        &self.auth
    }

    pub(crate) fn console_db(&self) -> Result<PgPool, ApiError> {
        self.console_db.clone().ok_or_else(|| {
            ApiError::ServiceUnavailable("API clients are not configured".to_owned())
        })
    }

    /// The read-only (or writable) Console pool, when one is configured.
    pub(crate) fn console_db_optional(&self) -> Option<PgPool> {
        self.console_db
            .clone()
            .or_else(|| self.console_write_db.clone())
    }

    pub(crate) fn console_session_db(&self) -> Result<PgPool, ApiError> {
        self.console_write_db
            .clone()
            .or_else(|| self.console_db.clone())
            .ok_or_else(|| {
                ApiError::ServiceUnavailable("the console database is not configured".to_owned())
            })
    }

    pub(crate) fn console_session(&self) -> Option<&ConsoleSessionConfig> {
        self.console_session.as_ref()
    }

    pub fn ready(
        runtime: SessionRuntime,
        workflows: Option<WorkflowRuntime>,
        auth: ApiAuthConfig,
    ) -> Self {
        Self::ready_with_pool(runtime, workflows, None, auth)
    }

    pub fn ready_with_pool(
        runtime: SessionRuntime,
        workflows: Option<WorkflowRuntime>,
        pool: Option<PgPool>,
        auth: ApiAuthConfig,
    ) -> Self {
        let state = Self::unready(auth);
        state.mark_ready(runtime, workflows, pool, None);
        state
    }

    pub fn mark_ready(
        &self,
        runtime: SessionRuntime,
        workflows: Option<WorkflowRuntime>,
        pool: Option<PgPool>,
        hands: Option<crate::hands::HandsRuntime>,
    ) {
        let mut initialized = self
            .initialized
            .write()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        *initialized = Some(AppRuntimeState {
            runtime: runtime.into_interactive(),
            workflows,
            pool,
            hands,
        });
    }

    fn initialized(&self) -> Option<AppRuntimeState> {
        self.initialized
            .read()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
            .clone()
    }

    fn is_ready(&self) -> bool {
        self.initialized().is_some()
    }

    /// Share the existing shutdown window between execution handoff and
    /// workflow draining. Handlers keep their claims while they finish.
    pub async fn handoff_running_work(&self, timeout: Duration) {
        let Some(state) = self.initialized() else {
            return;
        };
        tokio::join!(state.runtime.handoff_owned_executions(timeout), async {
            if let Some(workflows) = state.workflows
                && tokio::time::timeout(timeout, workflows.drain())
                    .await
                    .is_err()
            {
                tracing::warn!("workflow handlers still running at shutdown deadline");
            }
        });
    }

    /// The session runtime, if initialization completed. Unlike the private
    /// request-path accessor this does not error while starting; the
    /// shutdown path uses it to skip the execution handoff when the runtime
    /// never came up.
    pub fn session_runtime(&self) -> Option<SessionRuntime> {
        self.initialized().map(|initialized| initialized.runtime)
    }

    pub(crate) fn runtime(&self) -> Result<SessionRuntime, ApiError> {
        self.initialized()
            .map(|initialized| initialized.runtime)
            .ok_or_else(|| ApiError::ServiceUnavailable("api-rs is still starting".to_owned()))
    }

    pub(crate) fn workflows(&self) -> Result<WorkflowRuntime, ApiError> {
        let initialized = self
            .initialized()
            .ok_or_else(|| ApiError::ServiceUnavailable("api-rs is still starting".to_owned()))?;
        initialized
            .workflows
            .ok_or_else(|| ApiError::BadRequest("workflow runtime is not enabled".to_owned()))
    }

    pub(crate) fn pool(&self) -> Result<PgPool, ApiError> {
        let initialized = self
            .initialized()
            .ok_or_else(|| ApiError::ServiceUnavailable("api-rs is still starting".to_owned()))?;
        initialized.pool.ok_or_else(|| {
            ApiError::BadRequest("database-backed admin routes are not enabled".to_owned())
        })
    }
}

const MAX_WEBHOOK_BODY_BYTES: usize = 1024 * 1024;
const REDACTED_WEBHOOK_HEADERS: &[&str] = &[
    "authorization",
    "cookie",
    "set-cookie",
    "x-api-key",
    "x-centaur-api-key",
    "x-hub-signature",
    "x-hub-signature-256",
    "x-slack-signature",
    "webhook-signature",
    "stripe-signature",
];

pub fn build_router_with_runtime(
    store: PgSessionStore,
    sandbox_runtime: SandboxRuntime,
    iron_control: impl SessionPrincipalRegistrar + 'static,
    auth: ApiAuthConfig,
) -> Router {
    let pool = store.pool().clone();
    build_router_with_app_state(AppState::ready_with_pool(
        SessionRuntime::new(store, sandbox_runtime, iron_control),
        None,
        Some(pool),
        auth,
    ))
}

pub fn build_router_with_session_runtime(runtime: SessionRuntime, auth: ApiAuthConfig) -> Router {
    build_router_with_session_and_workflow_runtime(runtime, None, auth)
}

pub fn build_router_with_session_and_workflow_runtime(
    runtime: SessionRuntime,
    workflows: Option<WorkflowRuntime>,
    auth: ApiAuthConfig,
) -> Router {
    build_router_with_app_state(AppState::ready(runtime, workflows, auth))
}

pub fn build_router_with_app_state(state: AppState) -> Router {
    // Every protected route declares the capability it requires. The builder
    // attaches the unified authorization layer together with the declaration,
    // so a route cannot be added without one.
    use crate::console::guard::GuardedRoutes;
    let protected = GuardedRoutes::new(state.clone())
        .methods(
            "/api/me/settings",
            get(crate::user_settings::show).post(crate::user_settings::change),
            [
                (Method::GET, Capability::SessionsRead),
                (Method::POST, Capability::SessionsWrite),
            ],
        )
        .methods(
            "/api/sessions",
            get(crate::session_reads::list),
            [(Method::GET, Capability::SessionsRead)],
        )
        .methods(
            "/api/session/{thread_key}/transcript",
            get(crate::session_reads::transcript),
            [(Method::GET, Capability::SessionsRead)],
        )
        .methods(
            "/api/session/{thread_key}",
            post(create_or_get_session).get(get_session_context),
            [
                (Method::GET, Capability::SessionsRead),
                (Method::POST, Capability::SessionsWrite),
            ],
        )
        .methods(
            "/api/session/{thread_key}/messages",
            post(append_messages).layer(DefaultBodyLimit::disable()),
            [(Method::POST, Capability::SessionsWrite)],
        )
        .methods(
            "/api/sessions/dispatch",
            get(dispatch_modes),
            [(Method::GET, Capability::SessionsRead)],
        )
        .methods(
            "/api/session/{thread_key}/dispatch",
            post(dispatch),
            [(Method::POST, Capability::SessionsWrite)],
        )
        .methods(
            "/api/session/{thread_key}/execute",
            post(execute_session).layer(DefaultBodyLimit::disable()),
            [(Method::POST, Capability::SessionsWrite)],
        )
        .methods(
            "/api/session/{thread_key}/interrupt",
            post(interrupt_session_execution),
            [(Method::POST, Capability::SessionsWrite)],
        )
        .methods(
            "/api/session/{thread_key}/events",
            get(stream_events),
            [
                (Method::GET, Capability::SessionsRead),
                (Method::HEAD, Capability::SessionsRead),
            ],
        )
        .methods(
            "/api/session/{thread_key}/account-approvals",
            get(account_approvals).post(account_approvals),
            [
                (Method::GET, Capability::SessionsRead),
                (Method::POST, Capability::SessionsWrite),
            ],
        )
        .methods(
            "/api/session/{thread_key}/user-input",
            get(list_user_input_requests),
            [(Method::GET, Capability::SessionsRead)],
        )
        .methods(
            "/api/session/{thread_key}/user-input/{request_id}",
            get(get_user_input_request).post(answer_user_input),
            [
                (Method::GET, Capability::SessionsRead),
                (Method::POST, Capability::SessionsWrite),
            ],
        )
        .methods(
            "/api/internal/session/{thread_key}/files/{file_id}/slack",
            post(thread_images::confirm),
            [(Method::POST, Capability::SessionsWrite)],
        )
        .methods(
            "/api/session/{thread_key}/files",
            get(thread_images::list),
            [(Method::GET, Capability::SessionsRead)],
        )
        .methods(
            "/api/session/{thread_key}/files/{file_id}",
            get(thread_images::download),
            [(Method::GET, Capability::SessionsRead)],
        )
        .methods(
            "/api/session/{thread_key}/pause",
            post(pause_session_sandbox),
            [(Method::POST, Capability::SandboxesDrain)],
        )
        .methods(
            "/api/session/{thread_key}/sandbox",
            delete(release_session_sandbox),
            [(Method::DELETE, Capability::SessionsSandboxRelease)],
        )
        .methods(
            "/api/sandboxes/drain",
            post(drain_sandboxes),
            [(Method::POST, Capability::SandboxesDrain)],
        )
        .methods(
            "/api/slack/external-team-ids",
            get(get_slack_external_team_ids).put(replace_slack_external_team_ids),
            [
                (Method::GET, Capability::SlackExternalTeamsRead),
                (Method::HEAD, Capability::SlackExternalTeamsRead),
                (Method::PUT, Capability::SlackExternalTeamsWrite),
            ],
        )
        .methods(
            "/api/slack/bots",
            get(get_active_slack_bots),
            [(Method::GET, Capability::SlackBotsRead)],
        )
        // A Slack button, like workflow actions. The handler admits only the
        // Slack ingress identity, which alone may assert who clicked.
        .methods(
            "/api/slack/scheduled-tasks/{task_id}/cancel",
            post(crate::scheduled_tasks::cancel_scheduled_task),
            [(Method::POST, Capability::WorkflowsActions)],
        )
        .merge_guarded(slack_proxy_router(), Capability::SlackProxy)
        .methods(
            "/api/workflows/schedules",
            get(list_workflow_schedules),
            [(Method::GET, Capability::WorkflowsRead)],
        )
        // A channel principal can represent several speakers. Keep the
        // capability checks before the handler's run ownership checks.
        .methods(
            "/api/workflows/runs",
            post(create_workflow_run).get(list_workflow_runs),
            [
                (Method::GET, Capability::WorkflowsRead),
                (Method::POST, Capability::WorkflowsWrite),
            ],
        )
        .methods(
            "/api/workflows/runs/{run_id}",
            get(get_workflow_run),
            [(Method::GET, Capability::WorkflowsRead)],
        )
        .methods(
            "/api/workflows/runs/{run_id}/cancel",
            post(cancel_workflow_run),
            [(Method::POST, Capability::WorkflowsWrite)],
        )
        .methods(
            "/api/workflows/events",
            post(emit_workflow_event),
            [(Method::POST, Capability::WorkflowsEvents)],
        )
        .methods(
            "/api/workflows/actions/invoke",
            post(invoke_workflow_button),
            [(Method::POST, Capability::WorkflowsActions)],
        )
        .into_router();

    let mut app = Router::new()
        .route("/healthz", get(healthz))
        .route("/readyz", get(readyz))
        .route("/metrics", get(metrics))
        .route("/api/webhooks/{slug}", any(invoke_workflow_webhook))
        .merge(protected);
    if state.hands_enabled() {
        // Hands authenticate with the turn token itself, not the Console or
        // ingress API keys, so these routes deliberately bypass GuardedRoutes.
        app = app
            .route("/api/hands/leases", post(create_hand_lease))
            .route("/api/hands/leases/{lease_id}/touch", post(touch_hand_lease));
    }
    if state.console_session().is_some() {
        app = app
            .merge(crate::console::router(state.clone()))
            .fallback(crate::console::fallback);
    }
    if mcp_enabled() {
        app = app
            .route("/mcp", post(mcp_post).get(mcp_get))
            .route(
                "/.well-known/oauth-protected-resource",
                get(mcp_protected_resource_metadata),
            )
            .route(
                "/.well-known/oauth-protected-resource/mcp",
                get(mcp_protected_resource_metadata),
            );
    }
    let app = if state.auth().api_clients_enabled() {
        app.route("/oauth/token", post(issue_api_client_token))
    } else {
        app
    };

    // Both surfaces share the listener. The public Console host answers only
    // the Console router; every other host answers api-rs plus the Console API
    // namespaces. Keep this layer after every route is registered so it also
    // covers `/mcp` and `/oauth/token`. See `console/host.rs`.
    let app = if state.console_session().is_some() {
        app.layer(middleware::from_fn_with_state(
            state.clone(),
            crate::console::host::route,
        ))
    } else {
        app
    };

    app.layer(
        TraceLayer::new_for_http()
            .make_span_with(|request: &Request<Body>| {
                let route = matched_route(request);
                let span = tracing::info_span!(
                    "centaur.api_rs.http_request",
                    "otel.kind" = "server",
                    "otel.status_code" = tracing::field::Empty,
                    "http.request.method" = request.method().as_str(),
                    "http.route" = route.as_str(),
                    "http.response.status_code" = tracing::field::Empty,
                    "centaur.thread_key" = tracing::field::Empty,
                    thread_key = tracing::field::Empty,
                );
                if let Some(thread_key) = session_thread_key_from_request(request) {
                    span.record("centaur.thread_key", thread_key.as_str());
                    span.record("thread_key", thread_key.as_str());
                }
                span
            })
            .on_request(())
            .on_response(|response: &Response, latency: Duration, span: &Span| {
                let status = response.status();
                span.record("http.response.status_code", status.as_u16());
                span.record(
                    "otel.status_code",
                    if status.is_server_error() {
                        "ERROR"
                    } else {
                        "OK"
                    },
                );

                tracing::info!(
                    component = "api_server",
                    event = "http_request",
                    status = status.as_u16(),
                    status_class = http_status_class(status.as_u16()),
                    duration_ms = (latency.as_secs_f64() * 1000.0),
                    "http request completed"
                );
            }),
    )
    .layer(middleware::from_fn(http_metrics))
    .with_state(state)
}

async fn healthz(headers: HeaderMap) -> Json<Value> {
    let mut body = json!({"ok": true});
    if let Some(token) = bearer_jwt_from_headers(&headers) {
        body["slack_client_jwt"] = match decode_jwt_payload(token) {
            Ok(claims) => {
                let mut jwt = json!({ "claims": claims });
                match verify_console_jwt::<Value>(token) {
                    Ok(_) => {
                        jwt["valid"] = json!(true);
                    }
                    Err(error) => {
                        jwt["valid"] = json!(false);
                        jwt["error"] = json!(error.to_string());
                    }
                }
                jwt
            }
            Err(error) => json!({
                "valid": false,
                "error": error,
            }),
        };
    }
    Json(body)
}

async fn readyz(State(state): State<AppState>) -> impl IntoResponse {
    if state.is_ready() {
        (StatusCode::OK, Json(json!({"ok": true, "ready": true})))
    } else {
        (
            StatusCode::SERVICE_UNAVAILABLE,
            Json(json!({"ok": false, "ready": false, "error": "api-rs is still starting"})),
        )
    }
}

async fn metrics(State(state): State<AppState>) -> Response {
    (
        [("Content-Type", "text/plain; version=0.0.4; charset=utf-8")],
        Body::from(state.metrics.render()),
    )
        .into_response()
}

/// Channel grants do not delegate sandbox management. The user-input handlers
/// also require a verified person, who reaches just their own questions.
pub(crate) async fn authorize_api_client_session(
    state: &AppState,
    client: &ApiClientContext,
    method: &Method,
    route: &str,
    thread_key: Option<&ThreadKey>,
) -> Result<Option<ChannelPrincipal>, ApiError> {
    let denied = || ApiError::Forbidden("caller is not authorized for this session".into());
    let admission = state.session_admission();
    // The catalog and a new session have no binding to check yet.
    let authorize_unbound = async || {
        if admission.native_sessions_allowed() {
            return Ok(None);
        }
        if client.user().is_some() || !admission.has_native_principals() {
            return Err(denied());
        }
        let attached = client.principals(&state.console_db()?).await?;
        attached
            .iter()
            .any(|p| admission.native_principal_allowed(p.foreign_id.as_deref()))
            .then_some(None)
            .ok_or_else(denied)
    };
    if route == "/api/sessions" && method == Method::GET {
        return Ok(None);
    }
    if route == "/api/sessions/dispatch" && method == Method::GET && client.user().is_none() {
        return authorize_unbound().await;
    }
    if route == "/api/me/settings"
        && (method == Method::GET || method == Method::POST)
        && client.settings_user(state).is_some()
    {
        return Ok(None);
    }
    let key = thread_key.ok_or_else(denied)?;
    if route.starts_with("/api/session/") && client.owns_thread_key(key) {
        if !admission.native_sessions_allowed()
            && (client.user().is_some() || !admission.has_native_principals())
        {
            return Err(denied());
        }
        let create = route == "/api/session/{thread_key}" && method == Method::POST;
        return match state.runtime()?.session(key).await {
            Ok(session) => {
                let Some(bound) = session.iron_control_principal.as_deref() else {
                    return Err(ApiError::Forbidden(
                        "the session has no principal attached to this API client".to_owned(),
                    ));
                };
                // A verified person reaches only sessions bound to them.
                if let Some(user) = client.user() {
                    return user.owns(bound).then_some(None).ok_or_else(denied);
                }
                let attached = client.principals(&state.console_db()?).await?;
                let selected = select_principal(&attached, None, Some(bound))?;
                if !admission.native_principal_allowed(selected.foreign_id.as_deref())
                    || (!admission.native_sessions_allowed() && principal_oid(selected) != bound)
                {
                    return Err(denied());
                }
                Ok(None)
            }
            Err(SessionRuntimeError::Store(SessionStoreError::NotFound { .. })) if create => {
                authorize_unbound().await
            }
            Err(error) => Err(error.into()),
        };
    }
    match route {
        "/api/session/{thread_key}"
        | "/api/session/{thread_key}/messages"
        | "/api/session/{thread_key}/execute"
        | "/api/session/{thread_key}/interrupt"
        | "/api/session/{thread_key}/transcript"
        | "/api/session/{thread_key}/events"
        | "/api/session/{thread_key}/files"
        | "/api/session/{thread_key}/files/{file_id}"
        | "/api/session/{thread_key}/user-input"
        | "/api/session/{thread_key}/user-input/{request_id}" => {
            client.channel_principal(state, key).await.map(Some)
        }
        _ => Err(denied()),
    }
}

async fn http_metrics(req: Request, next: Next) -> Response {
    let method = req.method().clone();
    let route = matched_route(&req);

    if route == "/metrics" {
        return next.run(req).await;
    }

    let start = Instant::now();
    record_http_request_started();
    let response = next.run(req).await;
    let status = response.status();
    let duration = start.elapsed();
    record_http_request_finished(method.as_str(), route.as_str(), status.as_u16(), duration);

    response
}

fn matched_route<B>(request: &Request<B>) -> String {
    request
        .extensions()
        .get::<MatchedPath>()
        .map(|path| path.as_str().to_owned())
        .unwrap_or_else(|| "__unmatched__".to_owned())
}

pub(crate) fn session_thread_key_from_request<B>(request: &Request<B>) -> Option<ThreadKey> {
    session_thread_key_from_path(request.uri().path())
}

/// Whether an ingress caller scoped to `prefixes` may touch this session.
/// A bot can mint several thread-key families (githubbot: `github:`,
/// `github-manage:`, `github-review:`), so the caller carries them all.
pub(crate) fn thread_key_matches_platform(prefixes: &[&str], thread_key: &str) -> bool {
    prefixes.iter().any(|prefix| thread_key.starts_with(prefix))
}

fn session_thread_key_from_path(path: &str) -> Option<ThreadKey> {
    let rest = path.strip_prefix("/api/session/")?;
    let raw_thread_key = rest.split('/').next()?;
    if raw_thread_key.is_empty() {
        return None;
    }
    let decoded = urlencoding::decode(raw_thread_key).ok()?;
    ThreadKey::try_from(decoded.into_owned()).ok()
}

async fn create_or_get_session(
    State(state): State<AppState>,
    Extension(caller): Extension<AuthenticatedCaller>,
    api_client: Option<Extension<ApiClientContext>>,
    channel: Option<Extension<ChannelPrincipal>>,
    Path(raw_thread_key): Path<String>,
    Json(mut request): Json<CreateSessionRequest>,
) -> Result<Json<CreateSessionResponse>, ApiError> {
    let thread_key = ThreadKey::try_from(raw_thread_key)?;
    if let Some(metadata) = &mut request.metadata {
        sanitize_requester_metadata(caller.class(), metadata);
        sanitize_workflow_name(&thread_key, metadata);
    }
    let harness =
        HarnessSelection::from_request(request.harness_type, request.default_harness_type);
    let as_of = request
        .as_of
        .as_deref()
        .map(str::trim)
        .filter(|value| !value.is_empty())
        .map(|raw| {
            chrono::DateTime::parse_from_rfc3339(raw)
                .map(|dt| {
                    dt.with_timezone(&chrono::Utc)
                        .to_rfc3339_opts(chrono::SecondsFormat::Secs, true)
                })
                .map_err(|_| {
                    ApiError::BadRequest(format!(
                        "invalid as_of timestamp {raw:?}; expected RFC 3339 (e.g. 2026-06-01T00:00:00Z)"
                    ))
                })
        })
        .transpose()?;
    let runtime = state.runtime()?;
    let on_harness_conflict = match request.on_harness_conflict {
        Some(OnHarnessConflict::Restart) => HarnessConflictPolicy::Restart,
        Some(OnHarnessConflict::Reject) | None => HarnessConflictPolicy::Reject,
    };
    let target = SessionTarget::from_thread_key(&thread_key);
    let mut bot_model: Option<String> = None;
    let outcome = match api_client {
        Some(_) if thread_key.as_str().starts_with("slack:") => {
            // A delegated POST can only load the session. Never upsert it, even
            // if it disappeared after the channel grant was checked.
            let session = runtime.session(&thread_key).await?;
            let grant =
                channel.ok_or_else(|| ApiError::Forbidden("missing Slack channel grant".into()))?;
            if request.principal.is_some()
                || session.iron_control_principal.as_ref() != Some(&grant.principal)
            {
                return Err(ApiError::Forbidden(
                    "Slack channels have a fixed principal".into(),
                ));
            }
            if on_harness_conflict == HarnessConflictPolicy::Restart
                || matches!(&harness, HarnessSelection::Explicit(requested) if *requested != session.harness_type)
            {
                return Err(ApiError::Forbidden(
                    "API clients cannot restart or switch Slack session harnesses".into(),
                ));
            }
            runtime.admit_harness(&session.harness_type)?;
            if as_of.is_some() && as_of != session.as_of {
                return Err(SessionRuntimeError::Store(SessionStoreError::AsOfConflict {
                    thread_key: thread_key.as_str().to_owned(),
                    existing: session.as_of,
                    requested: as_of,
                })
                .into());
            }
            CreateOrGetSessionOutcome {
                session,
                harness_switched: false,
                unavailable_requested_persona_id: None,
            }
        }
        Some(Extension(client)) => {
            if matches!(
                target,
                SessionTarget::SlackBot { .. } | SessionTarget::McpSubagent
            ) {
                return Err(ApiError::Forbidden(
                    "named Slack bot and MCP subagent sessions are not accessible to API clients"
                        .to_owned(),
                ));
            }
            let principal = if let Some(user) = client.user() {
                // The guard checked an existing binding. A new session takes theirs.
                if request
                    .principal
                    .as_deref()
                    .is_some_and(|p| !user.owns(p.trim()))
                {
                    return Err(ApiError::Forbidden(
                        "principal is not the verified user".to_owned(),
                    ));
                }
                user.principal.clone()
            } else {
                let bound = match runtime.session(&thread_key).await {
                    Ok(session) => session.iron_control_principal,
                    Err(SessionRuntimeError::Store(SessionStoreError::NotFound { .. })) => None,
                    Err(error) => return Err(error.into()),
                };
                let attached = client.principals(&state.console_db()?).await?;
                let selected =
                    select_principal(&attached, request.principal.as_deref(), bound.as_deref())?;
                if !state
                    .session_admission()
                    .native_principal_allowed(selected.foreign_id.as_deref())
                {
                    return Err(ApiError::Forbidden(
                        "caller is not authorized for this session".into(),
                    ));
                }
                principal_oid(selected)
            };
            runtime
                .create_or_get_session_with_principal_and_as_of(
                    &thread_key,
                    harness,
                    request.persona_id.as_deref(),
                    Some(client.metadata(None, request.metadata)),
                    on_harness_conflict,
                    Some(&principal),
                    as_of.as_deref(),
                )
                .await?
        }
        None if request.principal.is_some() => {
            return Err(ApiError::BadRequest(
                "principal is accepted only from API clients".to_owned(),
            ));
        }
        None => match target
            .admit(&state, &caller, &thread_key, request.metadata.as_ref())
            .await?
        {
            Some(admitted) => {
                if *harness.harness() != centaur_session_core::HarnessType::Nanocode {
                    return Err(ApiError::BadRequest(
                        "named Slack bots only support the nanocode harness".to_owned(),
                    ));
                }
                bot_model = admitted.bot.model.clone();
                if thread_key.is_slack_dm() {
                    // Preserve the existing principal binding on pre-existing
                    // named-bot DM sessions (for example, threads created
                    // before user-DM binding or before a preapproval change) so
                    // follow-up turns never hit PrincipalConflict.
                    let existing_principal = match runtime.session(&thread_key).await {
                        Ok(session) => session.iron_control_principal,
                        Err(SessionRuntimeError::Store(SessionStoreError::NotFound { .. })) => None,
                        Err(error) => return Err(error.into()),
                    };
                    if let Some(bound) = existing_principal.as_deref() {
                        runtime
                            .create_or_get_session_with_principal_and_as_of(
                                &thread_key,
                                HarnessSelection::Explicit(
                                    centaur_session_core::HarnessType::Nanocode,
                                ),
                                None,
                                request.metadata,
                                on_harness_conflict,
                                Some(bound),
                                as_of.as_deref(),
                            )
                            .await?
                    } else {
                        // In a new 1:1 DM with a named Slack bot, bind the
                        // session to the user's `user` principal so user
                        // permissions come first and the bot's principal layers
                        // underneath at turn time. Fall back to the bot's own
                        // principal when preapproved-only admission rejects an
                        // unapproved DM principal or when DM identity metadata
                        // is unavailable (e.g. Slack Connect / unverified team).
                        match runtime
                            .create_or_get_admitted_session_with_as_of(
                                &thread_key,
                                HarnessSelection::Explicit(
                                    centaur_session_core::HarnessType::Nanocode,
                                ),
                                None,
                                request.metadata.clone(),
                                on_harness_conflict,
                                as_of.as_deref(),
                            )
                            .await
                        {
                            Ok(outcome) => outcome,
                            Err(SessionRuntimeError::IronControl(
                                centaur_iron_control::IronControlError::SessionPrincipalNotPreapproved { .. }
                                | centaur_iron_control::IronControlError::PrincipalDerivation(_),
                            )) => {
                                runtime
                                    .create_or_get_session_with_principal_and_as_of(
                                        &thread_key,
                                        HarnessSelection::Explicit(
                                            centaur_session_core::HarnessType::Nanocode,
                                        ),
                                        None,
                                        request.metadata,
                                        on_harness_conflict,
                                        Some(admitted.principal_foreign_id()),
                                        as_of.as_deref(),
                                    )
                                    .await?
                            }
                            Err(error) => return Err(error.into()),
                        }
                    }
                } else {
                    runtime
                        .create_or_get_session_with_principal_and_as_of(
                            &thread_key,
                            HarnessSelection::Explicit(centaur_session_core::HarnessType::Nanocode),
                            None,
                            request.metadata,
                            on_harness_conflict,
                            Some(admitted.principal_foreign_id()),
                            as_of.as_deref(),
                        )
                        .await?
                }
            }
            None => {
                runtime
                    .create_or_get_admitted_session_with_as_of(
                        &thread_key,
                        harness,
                        request.persona_id.as_deref(),
                        request.metadata,
                        on_harness_conflict,
                        as_of.as_deref(),
                    )
                    .await?
            }
        },
    };
    let persona_model =
        bot_model.or_else(|| runtime.persona_model(&outcome.session).map(str::to_owned));
    let reusable_sandbox_id = if request.check_sandbox {
        runtime.reusable_session_sandbox_id(&outcome.session).await
    } else {
        None
    };
    Ok(Json(CreateSessionResponse {
        session: outcome.session,
        harness_switched: outcome.harness_switched,
        unavailable_requested_persona_id: outcome.unavailable_requested_persona_id,
        persona_model,
        reusable_sandbox_id,
    }))
}

async fn get_session_context(
    State(state): State<AppState>,
    Extension(caller): Extension<AuthenticatedCaller>,
    Path(raw_thread_key): Path<String>,
) -> Result<Json<SessionContextResponse>, ApiError> {
    let runtime = state.runtime()?;
    let thread_key = ThreadKey::try_from(raw_thread_key)?;
    SessionTarget::from_thread_key(&thread_key).admit_read(&caller)?;
    let destination = thread_key.chat_destination();
    let platform = destination
        .as_ref()
        .map(ChatDestination::platform)
        .unwrap_or("unknown")
        .to_owned();
    let (slack, discord, linear, github) = match destination {
        Some(ChatDestination::Slack {
            channel_id,
            thread_ts,
        }) => (
            Some(SlackThreadContext {
                channel_id,
                thread_ts,
            }),
            None,
            None,
            None,
        ),
        Some(ChatDestination::Discord {
            guild_id,
            channel_id,
            thread_id,
        }) => (
            None,
            Some(DiscordThreadContext {
                guild_id,
                channel_id,
                thread_id,
            }),
            None,
            None,
        ),
        Some(ChatDestination::Linear {
            issue_id,
            comment_id,
            agent_session_id,
        }) => (
            None,
            None,
            Some(LinearThreadContext {
                issue_id,
                comment_id,
                agent_session_id,
            }),
            None,
        ),
        Some(ChatDestination::Github {
            owner,
            repo,
            number,
            kind,
            review_comment_id,
        }) => (
            None,
            None,
            None,
            Some(GithubThreadContext {
                owner,
                repo,
                number,
                kind: kind.as_str().to_owned(),
                review_comment_id,
            }),
        ),
        None => (None, None, None, None),
    };
    let title = match runtime.session_title(&thread_key).await {
        Ok(title) => title,
        Err(error) => {
            tracing::warn!(
                thread_key = %thread_key,
                %error,
                "failed to load optional session title"
            );
            None
        }
    };
    Ok(Json(SessionContextResponse {
        title,
        thread_key,
        platform,
        slack,
        discord,
        linear,
        github,
    }))
}

fn has_pair(headers: &HeaderMap) -> bool {
    headers.contains_key("x-centaur-account-authorization")
        || headers.contains_key("x-centaur-account-assertion")
}

/// Verify once, before channel admission. Keep the machine as the session
/// client, even for a person who has personal accounts enrolled.
pub(crate) async fn verify_turn_speaker(
    state: &AppState,
    client: &mut ApiClientContext,
    method: &Method,
    route: &str,
    key: Option<ThreadKey>,
    headers: &HeaderMap,
) -> Result<(), ApiError> {
    let write = method == Method::POST
        && matches!(
            route,
            "/api/session/{thread_key}/messages" | "/api/session/{thread_key}/execute"
        );
    let question = matches!(
        (method, route),
        (&Method::GET, "/api/session/{thread_key}/user-input")
            | (
                &Method::GET | &Method::POST,
                "/api/session/{thread_key}/user-input/{request_id}"
            )
    );
    if (write || question)
        && has_pair(headers)
        && let Some(key) = key
        && (is_native_chat(&key) || key.as_str().starts_with("slack:"))
    {
        let (viewer, enrolled) = paired_viewer(state, client, headers, method.clone()).await?;
        let approves = write && enrolled && own_chat(client, &key).is_some();
        client.speaker = Some((viewer, approves));
    }
    Ok(())
}

/// What a Slack thread is told about a message that joins its turn from
/// Magnify. Only the person's own words, without the `[name · id]` that Magnify
/// puts first for the model. `None` when that is missing.
fn magnify_note(
    thread_key: &ThreadKey,
    message: &centaur_session_core::SessionMessageInput,
    name: Option<&str>,
    origin: &str,
) -> Option<Value> {
    const MAX_CHARS: usize = 300;
    let speaker = &message.metadata["client_metadata"]["speaker"];
    let prefix = format!(
        "[{} · {}]",
        speaker["name"].as_str()?,
        speaker["principal_id"].as_str()?
    );
    let typed = message.parts.first()?["text"]
        .as_str()?
        .strip_prefix(&prefix)?;
    let mut text = typed.split_whitespace().collect::<Vec<_>>().join(" ");
    if text.chars().count() > MAX_CHARS {
        text = text.chars().take(MAX_CHARS - 1).chain(['…']).collect();
    }
    Some(json!({
        "name": name.unwrap_or("Someone"),
        "text": text,
        "url": format!(
            "{}/share#/threads/{}",
            origin.trim_end_matches('/'),
            urlencoding::encode(thread_key.as_str())
        ),
    }))
}

// The user message has one identity on both paths. Slack can include passive
// history and a richer start prompt, but neither gets a separate command ID.
fn validate_chat_command(
    key: &ThreadKey,
    caller: &AuthenticatedCaller,
    messages: &[centaur_session_core::SessionMessageInput],
    start: &ExecuteSessionRequest,
) -> Result<(), ApiError> {
    if !(is_slackbot(caller, key)
        || (caller.class() == CallerClass::ApiClient
            && (is_native_chat(key) || key.as_str().starts_with("slack:"))))
        || continuation_app(start)?.is_some()
    {
        return Err(ApiError::Forbidden("ordinary chat input required".into()));
    }
    let invalid =
        || ApiError::BadRequest("one live input with a matching message id is required".into());
    let mut live = messages
        .iter()
        .filter(|m| centaur_session_runtime::live_input(m));
    let message = live.next().ok_or_else(invalid)?;
    let id = message
        .client_message_id
        .as_deref()
        .filter(|id| !id.trim().is_empty())
        .ok_or_else(invalid)?;
    if live.next().is_some() || start.idempotency_key.as_deref() != Some(id) {
        return Err(invalid());
    }
    let mut found = false;
    for line in &start.input_lines {
        let input: Value = serde_json::from_str(line).map_err(|_| invalid())?;
        if input["type"] == "user" {
            if found || input["client_user_message_id"] != id {
                return Err(invalid());
            }
            found = true;
        }
    }
    if !found {
        return Err(invalid());
    }
    if is_slackbot(caller, key) {
        // A channel event reports the delivery workspace, which may not
        // be the sender's workspace. Only the Slack profile establishes it.
        if key.is_shared_room()
            && metadata_str(Some(&message.metadata), "slack_user_id").is_some()
            && metadata_str(Some(&message.metadata), "slack_team_id").is_none()
        {
            return Err(ApiError::Forbidden(
                "could not verify the Slack sender".into(),
            ));
        }
        for field in ["slack_team_id", "slack_user_id", "user_id"] {
            if message.metadata.get(field) != start.metadata.as_ref().and_then(|m| m.get(field)) {
                return Err(ApiError::Forbidden(
                    "the message and turn speakers differ".into(),
                ));
            }
        }
    }
    Ok(())
}

async fn append_messages(
    State(state): State<AppState>,
    Extension(caller): Extension<AuthenticatedCaller>,
    api_client: Option<Extension<ApiClientContext>>,
    channel: Option<Extension<ChannelPrincipal>>,
    Path(raw_thread_key): Path<String>,
    headers: HeaderMap,
    Json(mut request): Json<AppendMessagesRequest>,
) -> Result<Json<AppendMessagesResponse>, ApiError> {
    let thread_key = ThreadKey::try_from(raw_thread_key)?;
    SessionTarget::from_thread_key(&thread_key).admit_ingress_only(&caller)?;
    let delegate = api_client
        .as_deref()
        .filter(|client| client.user().is_some() || thread_key.as_str().starts_with("slack:"));
    for message in &mut request.messages {
        state.session_admission().check_parts(&message.parts)?;
        if caller.class() == CallerClass::ApiClient && message.role != MessageRole::User {
            return Err(ApiError::Forbidden(
                "API clients may only append user messages".into(),
            ));
        }
        if let Some(client) = delegate {
            message.metadata = client.metadata(channel.as_deref(), Some(message.metadata.take()));
        } else {
            sanitize_requester_metadata(caller.class(), &mut message.metadata);
            if is_slackbot(&caller, &thread_key)
                && metadata_str(Some(&message.metadata), "slack_user_id").is_some()
            {
                message.metadata["slackbot_human"] = json!(true);
            }
            if caller.class() == CallerClass::ApiClient
                && let Some(fields) = message.metadata.as_object_mut()
            {
                fields.insert("api_client_id".into(), Value::from(caller.identity()));
            }
        }
        // The paired speaker may differ between two requests from the same
        // machine client. Preserve the verified identity, never the proof.
        if let Some((viewer, _)) = api_client.as_deref().and_then(|c| c.speaker.as_ref())
            && let Some(fields) = message.metadata.as_object_mut()
        {
            fields.insert("turn_speaker".into(), json!(viewer.principal));
        }
    }
    if let Some(start) = &request.start {
        validate_chat_command(&thread_key, &caller, &request.messages, start)?;
        state
            .session_admission()
            .check_input_lines(&start.input_lines)?;
    }
    // Prove the person exactly as /execute does, so they can steer their own turn.
    let case_owner;
    let note = api_client.as_deref().and_then(|client| {
        let (viewer, _) = client.speaker.as_ref()?;
        let magnify = non_empty_env("API_MAGNIFY_CLIENT_ID")?;
        let origin = non_empty_env("MAGNIFY_PUBLIC_ORIGIN")?;
        match request.messages.as_slice() {
            [message] if client.client_id == magnify => {
                magnify_note(&thread_key, message, viewer.name(), &origin)
            }
            _ => None,
        }
    });
    let proof =
        if let Some((viewer, approves)) = api_client.as_deref().and_then(|c| c.speaker.as_ref()) {
            Some(centaur_session_runtime::SteerProof {
                speaker: Some(&viewer.principal),
                account_approver: approves.then_some(viewer.principal.as_str()),
                magnify_note: note.as_ref(),
            })
        } else if has_pair(&headers) {
            (case_owner, _) = account_viewer(
                &state,
                api_client.as_deref(),
                &thread_key,
                &headers,
                Method::POST,
            )
            .await?;
            Some(centaur_session_runtime::SteerProof {
                speaker: None,
                account_approver: Some(&case_owner.principal),
                magnify_note: None,
            })
        } else {
            None
        };
    let mut outcome = state
        .runtime()?
        .append_messages_with_steering(&thread_key, &request.messages, proof)
        .await?;
    // Both routes have the same SessionsWrite and speaker guard. Use the
    // existing execution handler for grants, model selection and mirroring.
    // Neither an unknown outcome nor a missing receipt permits another run.
    let execution = if let Some(start) = request.start {
        use centaur_session_runtime::{SteeringReason, SteeringStatus};
        // Only an idle thread or an explicit separate-turn decision permits
        // starting work. A failed identity or grant lookup is a refusal.
        match outcome.steering.as_ref().map(|s| (s.status, s.reason)) {
            Some(
                (SteeringStatus::NoActiveExecution, None)
                | (SteeringStatus::NotDelivered, Some(SteeringReason::PrivateTurn)),
            ) => {
                match execute_session(
                    State(state),
                    Extension(caller),
                    api_client,
                    channel,
                    Path(thread_key.to_string()),
                    headers,
                    Json(start),
                )
                .await
                {
                    Ok(Json(receipt)) => Some(receipt),
                    // The input is already visible. A refusal at start must not
                    // tell the client it can discard the saved message.
                    Err(ApiError::Forbidden(_)) => {
                        outcome.steering = Some(centaur_session_runtime::SteeringOutcome {
                            status: SteeringStatus::NotDelivered,
                            execution_id: None,
                            started_by_api_client: false,
                            reason: None,
                            steer_id: None,
                        });
                        None
                    }
                    Err(error) => return Err(error),
                }
            }
            Some(_) => None,
            None => return Err(ApiError::Internal("live command has no placement".into())),
        }
    } else {
        None
    };
    Ok(Json(AppendMessagesResponse {
        ok: true,
        message_ids: outcome.message_ids,
        execution,
        steering: outcome.steering,
    }))
}

async fn dispatch_modes(
    State(state): State<AppState>,
    client: Option<Extension<ApiClientContext>>,
) -> Result<Json<Vec<Mode>>, ApiError> {
    let client = client
        .filter(|c| c.user().is_none())
        .ok_or_else(|| ApiError::Forbidden("native API client required".into()))?;
    // Check backend policy against this caller's signed namespace. The probe
    // neither opens a thread nor makes any model requests.
    let namespace = ThreadKey::try_from(format!("{}s:dispatch", client.thread_key_prefix()))?;
    Ok(Json(state.runtime()?.dispatch_modes(&namespace).await))
}

async fn dispatch(
    State(state): State<AppState>,
    Extension(caller): Extension<AuthenticatedCaller>,
    client: Option<Extension<ApiClientContext>>,
    Path(raw): Path<String>,
    Json(command): Json<Dispatch>,
) -> Result<Response, ApiError> {
    let key = ThreadKey::try_from(raw)?;
    let client = client
        .filter(|c| c.user().is_none() && c.owns_thread_key(&key))
        .ok_or_else(|| ApiError::Forbidden("owned native session required".into()))?;
    if !command.valid() {
        return Err(ApiError::BadRequest("incomplete dispatch".into()));
    }
    let metadata = client.metadata(None, None);
    SessionTarget::from_thread_key(&key)
        .admit(&state, &caller, &key, Some(&metadata))
        .await?;
    match state.runtime()?.dispatch(&key, command, metadata).await {
        Ok(receipt) => Ok(Json(receipt).into_response()),
        Err(SessionRuntimeError::Brain(centaur_session_runtime::BrainError::Status {
            status,
            ..
        })) if status.is_client_error() => {
            Ok((status, Json(json!({"error":"dispatch rejected"}))).into_response())
        }
        Err(error) => Err(error.into()),
    }
}

async fn execute_session(
    State(state): State<AppState>,
    Extension(caller): Extension<AuthenticatedCaller>,
    api_client: Option<Extension<ApiClientContext>>,
    channel: Option<Extension<ChannelPrincipal>>,
    Path(raw_thread_key): Path<String>,
    headers: HeaderMap,
    Json(request): Json<ExecuteSessionRequest>,
) -> Result<Json<ExecuteSessionResponse>, ApiError> {
    let thread_key = ThreadKey::try_from(raw_thread_key)?;
    let runtime = state.runtime()?;
    state
        .session_admission()
        .check_input_lines(&request.input_lines)?;
    let private_app = continuation_app(&request)?;
    if private_app.is_some()
        && (!has_pair(&headers)
            || api_client
                .as_deref()
                .and_then(|c| personal_speaker(&state, c, &thread_key))
                .is_none())
    {
        return Err(ApiError::Forbidden(
            "personal reads require the owner's private chat".into(),
        ));
    }
    let mut metadata = request.metadata;
    if let Some(fields) = &mut metadata {
        sanitize_requester_metadata(caller.class(), fields);
    }
    if let Some(client) = api_client.as_deref() {
        metadata = Some(client.metadata(channel.as_deref(), metadata));
    }
    if has_pair(&headers) {
        let speaker = api_client.as_deref().and_then(|c| c.speaker.as_ref());
        let (viewer, approves) = if let Some(proof) = speaker {
            proof.clone()
        } else {
            // Case rooms keep their existing account approval rules.
            account_viewer(
                &state,
                api_client.as_deref(),
                &thread_key,
                &headers,
                Method::POST,
            )
            .await?
        };
        let mut accounts = if approves {
            current_account_grants(&state, &viewer.principal).await?
        } else {
            Vec::new()
        };
        if let Some(app) = private_app {
            accounts.retain(|a| a["app"] == app);
            if accounts.is_empty() {
                return Err(ApiError::Forbidden("account unavailable".into()));
            }
        }
        let fields = metadata
            .as_mut()
            .ok_or_else(|| ApiError::BadRequest("missing shared client".into()))?;
        // Never set requester_principal_foreign_id or Slack requester fields
        // for a paired speaker. They would give the room personal credentials.
        if speaker.is_some() {
            fields["turn_speaker"] = json!(viewer.principal);
            if fields["client_metadata"]["supports_user_input"] == true {
                fields["supports_user_input"] = json!(true);
            }
        }
        // Also without any account in a chat, so that the turn can say to
        // connect one. A case turn without accounts stays bound to nobody.
        if approves && (is_native_chat(&thread_key) || !accounts.is_empty()) {
            let pass = match api_client.as_deref() {
                Some(client) => sign_read_pass(&state, client, &thread_key, &viewer, &accounts)?,
                None => None,
            };
            if private_app == Some("slack") && pass.is_none() {
                return Err(ApiError::Forbidden("this Slack read is unavailable".into()));
            }
            fields["account_approver"] = json!({"principal":viewer.principal,"accounts":accounts,"expires_at":viewer.expires_at});
            if let Some(pass) = pass {
                fields["account_approver"]["read_pass"] = json!(pass);
            }
        }
    }
    SessionTarget::from_thread_key(&thread_key)
        .admit(&state, &caller, &thread_key, metadata.as_ref())
        .await?;
    if is_slackbot(&caller, &thread_key)
        && let Some(fields) = &mut metadata
        && metadata_str(Some(fields), "slack_user_id").is_some()
    {
        fields["slackbot_human"] = json!(true);
    }
    if is_slackbot(&caller, &thread_key)
        && let Some(fields) = &mut metadata
        && fields["supports_account_approval"] == true
    {
        match slack_account_owner(&state, &thread_key, fields).await {
            Ok(Some((owner, accounts))) if !accounts.is_empty() => {
                fields["account_approver"] = json!({"principal":owner,"accounts":accounts,
                    "expires_at":time::OffsetDateTime::now_utc().unix_timestamp()
                        + centaur_codemode_protocol::token::TTL_SECS});
            }
            Ok(_) => {}
            // The turn still runs. It only cannot ask for this account.
            Err(error) => {
                tracing::warn!(%thread_key, %error, "Slack account approval lookup failed");
            }
        }
    }
    // Both extensions come from authentication. Never infer delegation or
    // a channel grant from caller-supplied metadata.
    let mirror = match (
        &state.session_admission().slack_mirror,
        api_client.as_deref().and_then(ApiClientContext::user),
        channel.as_deref(),
    ) {
        (Some(target), Some(user), Some(channel)) if thread_key.as_str().starts_with("slack:") => {
            Some((target, user, channel, prompt_preview(&request.input_lines)))
        }
        _ => None,
    };
    let enqueued = runtime
        .enqueue_session_execution_request(
            &thread_key,
            ExecuteSessionInput {
                idempotency_key: request.idempotency_key,
                metadata,
                input_lines: request.input_lines,
                idle_timeout_ms: request.idle_timeout_ms,
                max_duration_ms: request.max_duration_ms,
            },
        )
        .await?;
    let execution = enqueued.execution;
    if enqueued.created
        && let Some((target, user, channel, preview)) = mirror
    {
        target.notify(&execution, user, channel, preview);
    }
    let model = execution
        .metadata
        .get("model")
        .and_then(Value::as_str)
        .map(str::trim)
        .filter(|model| !model.is_empty())
        .map(str::to_owned);
    let reasoning = execution
        .metadata
        .get("reasoning")
        .and_then(Value::as_str)
        .map(str::trim)
        .filter(|reasoning| !reasoning.is_empty())
        .map(str::to_owned);
    Ok(Json(ExecuteSessionResponse {
        ok: true,
        execution_id: execution.execution_id,
        thread_key: execution.thread_key,
        status: execution.status.to_string(),
        model,
        reasoning,
        created: enqueued.created,
    }))
}

async fn get_active_slack_bots(
    State(state): State<AppState>,
) -> Result<Json<serde_json::Value>, ApiError> {
    let pool = match state.console_db() {
        Ok(pool) => pool,
        Err(_) => return Ok(Json(serde_json::json!({ "bots": [] }))),
    };
    let bots = centaur_console_db::areas::bots::list_active_slack_bots(&pool)
        .await
        .map_err(|error| {
            ApiError::Internal(format!("failed to load active Slack bots: {error}"))
        })?;
    Ok(Json(serde_json::json!({ "bots": bots })))
}

enum SessionTarget<'a> {
    Default,
    SlackBot { slug: &'a str },
    McpSubagent,
}

struct AdmittedBotCaller {
    bot: centaur_console_db::areas::bots::BotSessionRuntime,
    principal_foreign_id: String,
}

impl AdmittedBotCaller {
    fn principal_foreign_id(&self) -> &str {
        &self.principal_foreign_id
    }
}

impl<'a> SessionTarget<'a> {
    fn from_thread_key(thread_key: &'a ThreadKey) -> Self {
        if thread_key.as_str().starts_with("mcp-subagent:") {
            return Self::McpSubagent;
        }
        match thread_key.slack_bot_slug() {
            Some(slug) => Self::SlackBot { slug },
            None => Self::Default,
        }
    }

    fn admit_ingress_only(&self, caller: &AuthenticatedCaller) -> Result<(), ApiError> {
        match *self {
            Self::Default => Ok(()),
            Self::McpSubagent => Err(ApiError::Forbidden(
                "MCP subagent sessions may only be accessed via /api/v1/sandbox/subagents"
                    .to_owned(),
            )),
            Self::SlackBot { .. } => {
                if caller.class() != CallerClass::Ingress || caller.identity() != "slackbot" {
                    return Err(ApiError::Forbidden(
                        "named Slack bot sessions may only be accessed by Slack ingress".to_owned(),
                    ));
                }
                Ok(())
            }
        }
    }

    async fn admit(
        &self,
        state: &AppState,
        caller: &AuthenticatedCaller,
        thread_key: &ThreadKey,
        metadata: Option<&Value>,
    ) -> Result<Option<AdmittedBotCaller>, ApiError> {
        match *self {
            Self::Default => Ok(None),
            Self::McpSubagent => {
                self.admit_ingress_only(caller)?;
                Ok(None)
            }
            Self::SlackBot { slug } => {
                self.admit_ingress_only(caller)?;
                let admitted = admit_slack_bot(state, slug, thread_key, metadata).await?;
                Ok(Some(admitted))
            }
        }
    }

    fn admit_read(&self, caller: &AuthenticatedCaller) -> Result<(), ApiError> {
        if matches!(self, Self::SlackBot { .. } | Self::McpSubagent)
            && matches!(caller.class(), CallerClass::ApiClient)
        {
            return Err(ApiError::Forbidden(
                "named Slack bot and MCP subagent sessions are not accessible to API clients"
                    .to_owned(),
            ));
        }
        Ok(())
    }
}

async fn admit_slack_bot(
    state: &AppState,
    bot_slug: &str,
    thread_key: &ThreadKey,
    metadata: Option<&Value>,
) -> Result<AdmittedBotCaller, ApiError> {
    if bot_slug.is_empty() {
        return Err(ApiError::BadRequest(
            "bot slug must not be empty".to_owned(),
        ));
    }
    let pool = state.console_db()?;
    let bot = centaur_console_db::areas::bots::find_bot_runtime_by_slug(&pool, bot_slug)
        .await
        .map_err(|error| ApiError::Internal(format!("failed to load bot {bot_slug:?}: {error}")))?
        .ok_or_else(|| ApiError::NotFound(format!("bot {bot_slug:?} not found")))?;
    if !bot.enabled {
        return Err(ApiError::BotAccessDenied(format!(
            "bot {bot_slug:?} is disabled"
        )));
    }
    let principal_foreign_id = bot.principal_foreign_id.clone().ok_or_else(|| {
        ApiError::BotAccessDenied(format!(
            "bot {bot_slug:?} does not have a Slack app configured"
        ))
    })?;
    let slack_team_id = metadata_str(metadata, "slack_team_id");
    let slack_user_id = metadata_str(metadata, "slack_user_id");
    let slack_channel_id = match thread_key.chat_destination() {
        Some(ChatDestination::Slack { channel_id, .. }) => Some(channel_id),
        _ => None,
    };
    let caller_roles = centaur_console_db::areas::bots::resolve_slack_caller_roles(
        &pool,
        slack_team_id,
        slack_user_id,
        slack_channel_id.as_deref(),
    )
    .await
    .map_err(|error| ApiError::Internal(format!("failed to resolve caller roles: {error}")))?;
    if !caller_roles.is_allowed(&bot.access_mode, &bot.allowed_role_ids) {
        return Err(ApiError::BotAccessDenied(format!(
            "caller does not have a role permitted to invoke bot {bot_slug:?}"
        )));
    }
    Ok(AdmittedBotCaller {
        bot,
        principal_foreign_id,
    })
}

fn metadata_str<'a>(metadata: Option<&'a Value>, key: &str) -> Option<&'a str> {
    metadata?
        .as_object()?
        .get(key)
        .and_then(Value::as_str)
        .map(str::trim)
        .filter(|v| !v.is_empty())
}

/// `requester_principal_foreign_id` is an identity assertion made by the
/// authenticated Console service, not ordinary caller-controlled metadata.
/// Remove caller-supplied API client IDs on every path. Only authenticated
/// API client requests can stamp that field after sanitization.
fn sanitize_requester_metadata(caller_class: CallerClass, metadata: &mut Value) {
    if let Value::Object(fields) = metadata {
        fields.remove("api_client_id");
        fields.remove("account_approver");
        fields.remove("question_asker");
        fields.remove("turn_speaker");
        fields.remove("slackbot_human");
        // The workflow host calls the runtime directly. A chat client may not
        // turn a human request into room-controlled work, even on a late steer.
        if fields.get("source").and_then(Value::as_str) == Some(centaur_workflows::WORKFLOW_SOURCE)
        {
            fields.remove("source");
        }
        if caller_class != CallerClass::Console {
            fields.remove("requester_principal_foreign_id");
        }
    }
}

/// Console trusts a workflow session's name, and the workflow engine sets it
/// without coming through this API. No caller may claim one here.
fn sanitize_workflow_name(thread_key: &ThreadKey, metadata: &mut Value) {
    if let Value::Object(fields) = metadata
        && thread_key.as_str().starts_with("wf:")
    {
        fields.remove("workflow_name");
    }
}

async fn interrupt_session_execution(
    State(state): State<AppState>,
    Extension(caller): Extension<AuthenticatedCaller>,
    api_client: Option<Extension<ApiClientContext>>,
    channel: Option<Extension<ChannelPrincipal>>,
    Path(raw_thread_key): Path<String>,
    Json(request): Json<InterruptSessionExecutionRequest>,
) -> Result<Json<InterruptSessionExecutionResponse>, ApiError> {
    let thread_key = ThreadKey::try_from(raw_thread_key)?;
    SessionTarget::from_thread_key(&thread_key).admit_ingress_only(&caller)?;
    let reason = request
        .reason
        .as_deref()
        .map(str::trim)
        .filter(|value| !value.is_empty())
        .unwrap_or("Interrupted from Slack");
    let client = (caller.class() == CallerClass::ApiClient
        && thread_key.as_str().starts_with("slack:"))
    .then(|| caller.identity());
    // Who is asking: a verified person, or the chat user ingress names.
    let requester = match (&api_client, caller.class()) {
        (Some(Extension(client)), _) => (channel.is_some() && client.user().is_some())
            .then(|| client.metadata(channel.as_deref(), None)),
        (None, CallerClass::Ingress) => {
            let mut metadata = request.metadata.unwrap_or_else(|| json!({}));
            sanitize_requester_metadata(caller.class(), &mut metadata);
            Some(metadata)
        }
        _ => None,
    };
    let outcome = state
        .runtime()?
        .interrupt_active_execution(
            &thread_key,
            request.execution_id.as_deref(),
            reason,
            client,
            requester.as_ref(),
        )
        .await?;
    Ok(Json(InterruptSessionExecutionResponse {
        ok: true,
        interrupted: outcome.interrupted,
        execution_id: outcome.execution_id,
        thread_key,
    }))
}

async fn current_account_grants(state: &AppState, principal: &str) -> Result<Vec<Value>, ApiError> {
    let id = centaur_console_db::decode_oid("prn", principal)
        .ok_or_else(|| ApiError::Forbidden("unknown approver".into()))?;
    centaur_console_db::account_grants(&state.console_db()?, id)
        .await
        .map_err(|_| ApiError::Forbidden("account approval unavailable".into()))
}

pub(crate) fn is_slackbot(caller: &AuthenticatedCaller, key: &ThreadKey) -> bool {
    caller.class() == CallerClass::Ingress
        && caller.identity() == "slackbot"
        && key.as_str().starts_with("slack:")
}

/// The person Slack ingress names and the connected accounts a Slack thread can
/// ask them about. Personal Slack results stay out: they need a private place
/// to be reviewed before anything is shared.
async fn slack_account_owner(
    state: &AppState,
    key: &ThreadKey,
    metadata: &Value,
) -> Result<Option<(String, Vec<Value>)>, ApiError> {
    let Some(owner) = state.runtime()?.slack_account_owner(key, metadata).await? else {
        return Ok(None);
    };
    let mut accounts = current_account_grants(state, &owner).await?;
    accounts.retain(|account| account["app"] != "slack");
    Ok(Some((owner, accounts)))
}

/// A saved choice narrows the owner's accounts for the first private turn.
/// Its identifier never grants access. Reject old unscoped choice submissions.
fn continuation_app(request: &ExecuteSessionRequest) -> Result<Option<&'static str>, ApiError> {
    match request
        .metadata
        .as_ref()
        .and_then(|m| m.get("private_source"))
    {
        Some(source) if source == "slack" => Ok(Some("slack")),
        Some(source) if source == "gmail" => Ok(Some("google-gmail-drafts")),
        None if !is_choice_submission(request) => Ok(None),
        _ => Err(ApiError::Forbidden("unknown private source".into())),
    }
}

fn is_choice_submission(request: &ExecuteSessionRequest) -> bool {
    let prefix = centaur_codemode_protocol::ACCOUNT_CHOICE_PREFIX;
    let is_choice = |id: &str| id.trim().starts_with(prefix);
    request.idempotency_key.as_deref().is_some_and(is_choice)
        || request.input_lines.iter().any(|line| {
            line.contains(prefix)
                && serde_json::from_str::<Value>(line)
                    .is_ok_and(|v| v["client_user_message_id"].as_str().is_some_and(is_choice))
        })
}

/// The kind of this client's own chat that `key` names.
fn own_chat(client: &ApiClientContext, key: &ThreadKey) -> Option<AppChat> {
    client
        .owns_thread_key(key)
        .then(|| key.app_chat())
        .flatten()
}

/// Verified by the paired-client guard. Only the enrolled speaker in this
/// client's own Business chat can use their personal accounts.
fn personal_speaker<'a>(
    state: &AppState,
    client: &'a ApiClientContext,
    key: &ThreadKey,
) -> Option<&'a crate::api_clients::DelegatedUser> {
    if !state.session_admission().native_sessions_allowed()
        || own_chat(client, key) != Some(AppChat::Personal)
        || client.user().is_some()
    {
        return None;
    }
    let (speaker, true) = client.speaker.as_ref()? else {
        return None;
    };
    Some(speaker)
}

/// The pass that lets this turn read Slack as `viewer` without an approval.
/// The session guard already authorized this exact POST. Here we check
/// the paired speaker, ownership, native chat kind and live account binding.
pub(crate) fn sign_read_pass(
    state: &AppState,
    client: &ApiClientContext,
    key: &ThreadKey,
    viewer: &crate::api_clients::DelegatedUser,
    accounts: &[Value],
) -> Result<Option<String>, ApiError> {
    if personal_speaker(state, client, key)
        .is_none_or(|speaker| speaker.principal != viewer.principal)
    {
        return Ok(None);
    }
    let account = accounts
        .iter()
        .find(|account| account["app"] == "slack" && account["history"] == true);
    let Some(binding) = account.and_then(|account| account["binding"].as_str()) else {
        return Ok(None);
    };
    let pass =
        state
            .runtime()?
            .sign_read_pass(key, &viewer.principal, binding, viewer.expires_at)?;
    Ok(Some(pass))
}

async fn account_viewer(
    state: &AppState,
    shared: Option<&ApiClientContext>,
    key: &ThreadKey,
    headers: &HeaderMap,
    method: Method,
) -> Result<(crate::api_clients::DelegatedUser, bool), ApiError> {
    let shared = shared.ok_or_else(|| ApiError::Forbidden("shared client required".into()))?;
    if own_chat(shared, key).is_none() {
        return Err(ApiError::Forbidden("account approval unavailable".into()));
    }
    let (viewer, enrolled) = paired_viewer(state, shared, headers, method.clone()).await?;
    // A verified room member can see that a turn is waiting. Sending with
    // an account and deciding still require the configured client/user pair.
    if !enrolled && method != Method::GET {
        return Err(ApiError::Forbidden("account approval unavailable".into()));
    }
    Ok((viewer, enrolled))
}

/// The person proved by the second client and assertion sent beside a shared
/// client's own bearer, and whether that client/user pair is enrolled.
async fn paired_viewer(
    state: &AppState,
    shared: &ApiClientContext,
    headers: &HeaderMap,
    method: Method,
) -> Result<(crate::api_clients::DelegatedUser, bool), ApiError> {
    let denied = || ApiError::Forbidden("account approval unavailable".into());
    if shared.user().is_some() {
        return Err(denied());
    }
    let mut secondary = HeaderMap::new();
    for (source, target) in [
        ("x-centaur-account-authorization", "authorization"),
        (
            "x-centaur-account-assertion",
            crate::user_assertion::USER_ASSERTION_HEADER,
        ),
    ] {
        let mut entries = headers.get_all(source).iter();
        let value = entries.next().ok_or_else(denied)?;
        if entries.next().is_some() {
            return Err(denied());
        }
        secondary.insert(target, value.clone());
    }
    let mut caller = state.auth().authenticate(&secondary)?;
    if caller.api_client_token().is_none() {
        return Err(denied());
    }
    let pool = state.console_db()?;
    let mut client = crate::api_clients::refresh_api_client(&pool, &mut caller).await?;
    if !caller.has_capability(Capability::SessionsRead)
        || (method == Method::POST && !caller.has_capability(Capability::SessionsWrite))
    {
        return Err(denied());
    }
    client.verify_user(state, &pool, &secondary).await?;
    let enrolled = client.settings_user(state).is_some();
    Ok((client.user().ok_or_else(denied)?.clone(), enrolled))
}

// The primary bearer proves access to the shared room. The second, separately
// scoped client and Access assertion prove the viewer without changing the
// session principal or making private credentials available to shared tools.
async fn account_approvals(
    State(state): State<AppState>,
    Extension(caller): Extension<AuthenticatedCaller>,
    shared: Option<Extension<ApiClientContext>>,
    Path(raw): Path<String>,
    method: Method,
    headers: HeaderMap,
    body: Bytes,
) -> Result<Response, ApiError> {
    let key = ThreadKey::try_from(raw)?;
    let posted = if method == Method::POST {
        let value: Value = serde_json::from_slice(&body)
            .map_err(|_| ApiError::BadRequest("invalid decision".into()))?;
        if !value.is_object() {
            return Err(ApiError::BadRequest("invalid decision".into()));
        }
        Some(value)
    } else {
        None
    };
    if is_slackbot(&caller, &key) {
        // Without a person, ingress learns only that a decision is waiting.
        let Some(mut posted) = posted else {
            return decide_account_calls(&state, &key, "prn_", false, None, &[], None).await;
        };
        // Slack signed the click, and ingress names who made it. Their own
        // principal and accounts are looked up here, never taken from the body.
        let decision = posted.as_object_mut().and_then(|f| f.remove("decision"));
        sanitize_requester_metadata(caller.class(), &mut posted);
        let (owner, accounts) = slack_account_owner(&state, &key, &posted)
            .await?
            .ok_or_else(|| ApiError::Forbidden("account approval unavailable".into()))?;
        return decide_account_calls(&state, &key, &owner, true, decision, &accounts, None).await;
    }
    let (viewer, enrolled) =
        account_viewer(&state, shared.as_deref(), &key, &headers, method).await?;
    let accounts = if enrolled
        && posted
            .as_ref()
            .is_none_or(|d| matches!(d["choice"].as_str(), Some("allow" | "send")))
    {
        current_account_grants(&state, &viewer.principal).await?
    } else {
        Vec::new()
    };
    // Read before the decision, so a failure here never hides one that was made.
    let choices = if !is_native_chat(&key) {
        None
    } else if enrolled && key.app_chat() == Some(AppChat::Shared) {
        Some(
            state
                .runtime()?
                .account_choices(&key, &viewer.principal)
                .await
                .map_err(|error| match error {
                    SessionRuntimeError::Brain(centaur_session_runtime::BrainError::Retired) => {
                        ApiError::from(error)
                    }
                    _ => ApiError::ServiceUnavailable("account approval unavailable".into()),
                })?,
        )
    } else {
        Some(Vec::new())
    };
    decide_account_calls(
        &state,
        &key,
        &viewer.principal,
        enrolled,
        posted,
        &accounts,
        choices,
    )
    .await
}

/// Record `viewer`'s decision, if any, and list what they may see. Every client
/// decides here, so ownership, the exact payload and single use have one rule.
async fn decide_account_calls(
    state: &AppState,
    key: &ThreadKey,
    viewer: &str,
    enrolled: bool,
    decision: Option<Value>,
    accounts: &[Value],
    choices: Option<Vec<Value>>,
) -> Result<Response, ApiError> {
    match state
        .runtime()?
        .account_approvals(key, viewer, decision, accounts)
        .await
    {
        Ok(mut rows) => {
            // Fail closed if the enrollment changed while a card was open.
            // Room metadata carries neither the operation nor its proof.
            if let Some(entries) = rows.as_array_mut() {
                // Even the existence and outcome of a personal Slack call are private.
                entries.retain(|row| {
                    row.get("slack_intent").is_none()
                        || (enrolled && row["owner_principal"] == viewer)
                });
            }
            for row in rows.as_array_mut().into_iter().flatten() {
                if (!enrolled || row["owner_principal"] != viewer || row["status"] != "pending")
                    && let Some(fields) = row.as_object_mut()
                {
                    fields.retain(|key, _| {
                        matches!(
                            key.as_str(),
                            "approval_id"
                                | "execution_id"
                                | "owner_principal"
                                | "expires_at"
                                | "status"
                                | "slack_intent"
                        )
                    });
                }
            }
            let mut listed =
                json!({"viewer":viewer,"can_request":!accounts.is_empty(),"approvals":rows});
            if let Some(choices) = choices {
                listed["account_choices"] = json!(choices);
            }
            Ok((
                [(axum::http::header::CACHE_CONTROL, "private, no-store")],
                Json(listed),
            )
                .into_response())
        }
        Err(SessionRuntimeError::Brain(centaur_session_runtime::BrainError::Status {
            status,
            ..
        })) if matches!(
            status,
            StatusCode::FORBIDDEN
                | StatusCode::NOT_FOUND
                | StatusCode::CONFLICT
                | StatusCode::UNPROCESSABLE_ENTITY
        ) =>
        {
            Ok(status.into_response())
        }
        Err(error @ SessionRuntimeError::Brain(centaur_session_runtime::BrainError::Retired)) => {
            Err(error.into())
        }
        Err(_) => Err(ApiError::ServiceUnavailable(
            "account approval unavailable".into(),
        )),
    }
}

/// A chat people have in an API client's own app, other than about a case.
fn is_native_chat(key: &ThreadKey) -> bool {
    matches!(key.app_chat(), Some(AppChat::Shared | AppChat::Personal))
}

/// Whose questions a caller may reach. In a channel thread or a native chat an
/// API client that acts for nobody must prove a person or is refused, and no
/// other caller reaches a native chat's questions. `None` leaves the rest to
/// their existing rules.
async fn question_viewer(
    state: &AppState,
    client: Option<&ApiClientContext>,
    channel: Option<&ChannelPrincipal>,
    key: &ThreadKey,
    headers: &HeaderMap,
    method: Method,
) -> Result<Option<crate::api_clients::DelegatedUser>, ApiError> {
    let native = is_native_chat(key);
    let Some(client) = client else {
        return if native {
            Err(SessionRuntimeError::from(UserInputError::Forbidden).into())
        } else {
            Ok(None)
        };
    };
    if channel.is_none() && !native {
        return Ok(client.user().cloned());
    }
    let paired = has_pair(headers);
    if let Some(user) = client.user()
        && !paired
    {
        return Ok(Some(user.clone()));
    }
    let mut viewer = if let Some((viewer, _)) = client.speaker.as_ref() {
        viewer.clone()
    } else {
        paired_viewer(state, client, headers, method).await?.0
    };
    if let Some(channel) = channel {
        viewer.find_slack_in(channel).await;
    }
    Ok(Some(viewer))
}

/// The question as `user` may see it: whole for the person asked, without any
/// answers for a teammate while Brain leaves it open to them.
fn as_seen_by(
    key: &ThreadKey,
    client: Option<&ApiClientContext>,
    user: &crate::api_clients::DelegatedUser,
    channel: Option<&ChannelPrincipal>,
    mut request: centaur_session_core::user_input::SessionUserInputRequest,
) -> Option<centaur_session_core::user_input::SessionUserInputRequest> {
    let asked = request.requester_user_id.as_deref();
    if user.responder(channel, asked).is_some() {
        // It is their own, so an older client must not take it for a teammate's.
        request.open_to_teammates = false;
        return Some(request);
    }
    request.answers = None;
    let fields = client?.metadata_of(user, channel);
    let teammate = centaur_session_runtime::teammate(key, &fields).is_some();
    (request.open_to_teammates && teammate).then_some(request)
}

async fn list_user_input_requests(
    State(state): State<AppState>,
    api_client: Option<Extension<ApiClientContext>>,
    channel: Option<Extension<ChannelPrincipal>>,
    Path(raw_thread_key): Path<String>,
    headers: HeaderMap,
) -> Result<Json<Value>, ApiError> {
    let thread_key = ThreadKey::try_from(raw_thread_key)?;
    let viewer = question_viewer(
        &state,
        api_client.as_deref(),
        channel.as_deref(),
        &thread_key,
        &headers,
        Method::GET,
    )
    .await?;
    let runtime = state.runtime()?;
    let requests = runtime.list_user_input_requests(&thread_key).await?;
    let Some(user) = viewer else {
        return Ok(Json(json!({"requests": requests})));
    };
    let (client, channel) = (api_client.as_deref(), channel.as_deref());
    let requests: Vec<_> = requests
        .into_iter()
        .filter_map(|request| as_seen_by(&thread_key, client, &user, channel, request))
        .collect();
    // Tells the client that this list is one person's, and whose.
    Ok(Json(
        json!({"requests": requests, "viewer": user.principal}),
    ))
}

async fn get_user_input_request(
    State(state): State<AppState>,
    api_client: Option<Extension<ApiClientContext>>,
    channel: Option<Extension<ChannelPrincipal>>,
    Path((raw_thread_key, request_id)): Path<(String, String)>,
    headers: HeaderMap,
) -> Result<Json<centaur_session_core::user_input::SessionUserInputRequest>, ApiError> {
    let thread_key = ThreadKey::try_from(raw_thread_key)?;
    let viewer = question_viewer(
        &state,
        api_client.as_deref(),
        channel.as_deref(),
        &thread_key,
        &headers,
        Method::GET,
    )
    .await?;
    let mut request = state
        .runtime()?
        .get_user_input_request(&thread_key, &request_id)
        .await?;
    if let Some(user) = viewer {
        let (client, channel) = (api_client.as_deref(), channel.as_deref());
        request = as_seen_by(&thread_key, client, &user, channel, request)
            .ok_or(SessionRuntimeError::from(UserInputError::Forbidden))?;
    }
    Ok(Json(request))
}

async fn answer_user_input(
    State(state): State<AppState>,
    Extension(caller): Extension<AuthenticatedCaller>,
    api_client: Option<Extension<ApiClientContext>>,
    channel: Option<Extension<ChannelPrincipal>>,
    Path((raw_thread_key, request_id)): Path<(String, String)>,
    headers: HeaderMap,
    Json(request): Json<AnswerUserInputRequest>,
) -> Result<Json<Value>, ApiError> {
    let thread_key = ThreadKey::try_from(raw_thread_key)?;
    // Ingress credentials are platform scoped by middleware. Only trusted
    // ingress/console/admin services can assert a responder identity; ordinary
    // principal JWTs must never manufacture another user's answer.
    if caller.class() == CallerClass::Principal {
        return Err(ApiError::Forbidden(
            "a trusted ingress must submit user answers".to_owned(),
        ));
    }
    let viewer = question_viewer(
        &state,
        api_client.as_deref(),
        channel.as_deref(),
        &thread_key,
        &headers,
        Method::POST,
    )
    .await?;
    let runtime = state.runtime()?;
    // A verified person answers as themselves, whatever the body says.
    let verified_responder = viewer.is_some() || is_slackbot(&caller, &thread_key);
    let (responder, fields) = match (&viewer, api_client.as_deref()) {
        (Some(user), Some(client)) => {
            let asked = runtime
                .get_user_input_request(&thread_key, &request_id)
                .await?;
            match user.responder(channel.as_deref(), asked.requester_user_id.as_deref()) {
                Some(id) => (id.to_owned(), None),
                None if !asked.open_to_teammates => {
                    return Err(SessionRuntimeError::from(UserInputError::Forbidden).into());
                }
                None => (
                    user.principal.clone(),
                    Some(client.metadata_of(user, channel.as_deref())),
                ),
            }
        }
        _ => {
            let id = request
                .responder_user_id
                .ok_or_else(|| ApiError::BadRequest("responder_user_id is required".to_owned()))?;
            let mut fields = request.metadata.filter(|fields| {
                is_slackbot(&caller, &thread_key) && fields["slack_user_id"] == id
            });
            if let Some(clicked) = &mut fields {
                sanitize_requester_metadata(caller.class(), clicked);
                let asked = runtime
                    .get_user_input_request(&thread_key, &request_id)
                    .await?;
                if asked.requester_user_id.as_ref() == Some(&id) {
                    fields = None;
                } else if !asked.open_to_teammates {
                    return Err(SessionRuntimeError::from(UserInputError::Forbidden).into());
                }
            }
            (id, fields)
        }
    };
    if fields.is_some() {
        SessionTarget::from_thread_key(&thread_key)
            .admit(&state, &caller, &thread_key, fields.as_ref())
            .await?;
    }
    let response = runtime
        .answer_user_input(
            &thread_key,
            &request.execution_id,
            &request_id,
            Responder {
                user_id: &responder,
                teammate: fields.as_ref(),
                verified: verified_responder,
            },
            &request.answers,
        )
        .await?;
    Ok(Json(json!({"ok":true,"status":response.status})))
}

#[derive(Debug, Default, serde::Deserialize)]
struct DrainQuery {
    /// When true, stop every non-terminal sandbox. Defaults to false, which
    /// stops only sandboxes durably known to be idle.
    #[serde(default)]
    force: bool,
}

async fn drain_sandboxes(
    State(state): State<AppState>,
    Query(query): Query<DrainQuery>,
) -> Result<Json<Value>, ApiError> {
    let report = state.runtime()?.drain(query.force).await?;
    let failed = report
        .failed
        .iter()
        .map(|failure| json!({ "sandbox_id": failure.sandbox_id, "error": failure.error }))
        .collect::<Vec<_>>();
    Ok(Json(json!({
        "ok": report.failed.is_empty(),
        "stopped_count": report.stopped.len(),
        "stopped": report.stopped,
        "busy_count": report.busy.len(),
        "busy": report.busy,
        "failed": failed,
    })))
}

/// Pauses a session's sandbox now, as its idle timeout would; the next turn
/// resumes it. An operator action, so it needs the sandbox-control capability.
async fn pause_session_sandbox(
    State(state): State<AppState>,
    Path(raw_thread_key): Path<String>,
) -> Result<Json<Value>, ApiError> {
    let thread_key = ThreadKey::try_from(raw_thread_key)?;
    let paused = state.runtime()?.pause_idle_session(&thread_key).await?;
    Ok(Json(json!({ "ok": true, "paused": paused })))
}

/// Stops and deletes a session's sandbox for a caller that will not use it
/// again, such as an eval run; a later turn gets a fresh sandbox. Refused
/// while a turn is queued or running, or for a workflow-owned session. API
/// clients reach only sessions in their own namespace, so they release only
/// sandboxes they created.
async fn release_session_sandbox(
    State(state): State<AppState>,
    Path(raw_thread_key): Path<String>,
) -> Result<Json<Value>, ApiError> {
    let thread_key = ThreadKey::try_from(raw_thread_key)?;
    let sandbox_id = state
        .runtime()?
        .release_session_sandbox(&thread_key)
        .await?;
    Ok(Json(json!({
        "ok": true,
        "released": sandbox_id.is_some(),
        "sandbox_id": sandbox_id,
    })))
}

async fn stream_events(
    State(state): State<AppState>,
    Extension(caller): Extension<AuthenticatedCaller>,
    api_client: Option<Extension<ApiClientContext>>,
    Path(raw_thread_key): Path<String>,
    Query(query): Query<EventsQuery>,
) -> Result<Response, ApiError> {
    let thread_key = ThreadKey::try_from(raw_thread_key)?;
    let runtime = state.runtime()?;
    SessionTarget::from_thread_key(&thread_key).admit_read(&caller)?;
    let after_event_id = query.after_event_id.unwrap_or(0);
    let user = api_client
        .as_deref()
        .and_then(ApiClientContext::user)
        .cloned();
    let access_ended = (caller.class() == CallerClass::ApiClient)
        .then(|| api_client_read_access_ended(state, caller, user, thread_key.clone()));
    // `nanocode` turns are streamed by the brain. Proxy its SSE body byte for
    // byte: the framing is already the api-rs framing.
    if let Some(body) = runtime
        .stream_brain_events_bytes(&thread_key, after_event_id, query.execution_id.as_deref())
        .await?
    {
        let body = body.map(|chunk| chunk.map_err(std::io::Error::other));
        let body = if let Some(ended) = access_ended {
            end_body_when(body, ended).boxed()
        } else {
            body.boxed()
        };
        return Response::builder()
            .status(StatusCode::OK)
            .header(axum::http::header::CONTENT_TYPE, "text/event-stream")
            .header(axum::http::header::CACHE_CONTROL, "no-cache")
            .body(Body::from_stream(body))
            .map_err(|error| ApiError::Internal(format!("failed to build event stream: {error}")));
    }
    let events = runtime
        .stream_events(&thread_key, after_event_id, query.execution_id.as_deref())
        .await?;
    let stream = events.map(move |result| {
        // Stream failures are server-side faults: log the details, send the
        // client an opaque stream-error event.
        let opaque = |error: &dyn std::error::Error| {
            tracing::error!(
                thread_key = %thread_key,
                error = %crate::error::error_chain(error),
                "session event stream failed"
            );
            stream_error_sse("event stream failed")
        };
        let sse = match result {
            Ok(event) => SessionSseEvent::try_from(event)
                .map(Event::from)
                .unwrap_or_else(|error| opaque(&error)),
            Err(error) => opaque(&error),
        };
        Ok(sse)
    });
    // An API client's access is checked per request; an open stream re-checks
    // it so revocation and token expiry also end long-lived streams.
    let stream = if let Some(ended) = access_ended {
        end_events_when(stream, ended).boxed()
    } else {
        stream.boxed()
    };
    Ok(Sse::new(stream)
        .keep_alive(KeepAlive::default())
        .into_response())
}

/// `body`, ended once `ended` resolves. Used for proxied event bodies, where
/// the last frame is the same opaque stream error a native stream sends.
fn end_body_when<S>(
    body: S,
    ended: impl std::future::Future<Output = ()> + Send + 'static,
) -> impl Stream<Item = Result<Bytes, std::io::Error>> + Send + 'static
where
    S: Stream<Item = Result<Bytes, std::io::Error>> + Send + 'static,
{
    let cut = Arc::new(std::sync::atomic::AtomicBool::new(false));
    let ended = {
        let cut = cut.clone();
        async move {
            ended.await;
            cut.store(true, std::sync::atomic::Ordering::SeqCst);
        }
    };
    body.take_until(ended).chain(
        futures_util::stream::once(async move { cut.load(std::sync::atomic::Ordering::SeqCst) })
            .filter_map(|cut| {
                futures_util::future::ready(cut.then(|| {
                    Ok(Bytes::from_static(
                        b"event: session.stream_error\ndata: {\"error\":\"API client access ended; request a new token\"}\n\n",
                    ))
                }))
            }),
    )
}

pub(crate) async fn authorize_principal_session(
    state: &AppState,
    caller: &AuthenticatedCaller,
    thread_key: &ThreadKey,
) -> Result<(), ApiError> {
    let Some(subject) = caller.principal_subject() else {
        return Ok(());
    };
    let session = state.runtime()?.session(thread_key).await?;
    if principal_subject_owns_session(Some(subject), session.iron_control_principal.as_deref()) {
        return Ok(());
    }
    Err(ApiError::Forbidden(
        "caller is not authorized for this session".to_owned(),
    ))
}

fn principal_subject_owns_session(subject: Option<&str>, session_principal: Option<&str>) -> bool {
    subject.is_none_or(|subject| session_principal == Some(subject))
}

/// A workflow that declares `WORKFLOW_STARTERS` may only be started through
/// the API by those caller classes; undeclared workflows accept any caller
/// with workflow write access.
pub(crate) fn caller_may_start_workflow(
    starters: Option<&BTreeSet<String>>,
    caller: CallerClass,
) -> bool {
    starters.is_none_or(|starters| starters.contains(caller.as_str()))
}

/// Whether `caller` may start a workflow declaring `starters`.
///
/// Workflows that explicitly opt in via `WORKFLOW_STARTERS = {"principal"}`
/// allow any authenticated principal without global `workflows.write`. All
/// other workflows still require `workflows.write`, and any declared
/// `WORKFLOW_STARTERS` set still restricts which caller classes may start it.
pub(crate) fn caller_may_start_workflow_with_capabilities(
    starters: Option<&BTreeSet<String>>,
    caller: &AuthenticatedCaller,
) -> bool {
    let opted_in_principal = caller.class() == CallerClass::Principal
        && starters.is_some_and(|starters| starters.contains(CallerClass::Principal.as_str()));
    if opted_in_principal {
        return true;
    }
    caller.has_capability(Capability::WorkflowsWrite)
        && caller_may_start_workflow(starters, caller.class())
}

/// Whether `caller` may read a workflow run started by `started_by`.
///
/// Callers with global `workflows.read` may read any run; an authenticated
/// principal without `workflows.read` may read runs it started itself.
pub(crate) fn caller_may_read_workflow_run(
    caller: &AuthenticatedCaller,
    started_by: Option<&str>,
) -> bool {
    if caller.has_capability(Capability::WorkflowsRead) {
        return true;
    }
    caller.class() == CallerClass::Principal
        && caller
            .principal_subject()
            .is_some_and(|subject| started_by == Some(subject))
}

#[cfg(test)]
mod session_authorization_tests {
    use std::collections::BTreeSet;

    use super::{
        AuthenticatedCaller, CallerClass, Capability, caller_may_read_workflow_run,
        caller_may_start_workflow, caller_may_start_workflow_with_capabilities,
        principal_subject_owns_session, sanitize_requester_metadata, sanitize_workflow_name,
    };
    use serde_json::json;

    #[test]
    fn declared_workflow_starters_limit_which_callers_may_start_a_run() {
        let console_only = BTreeSet::from(["console".to_owned()]);
        assert!(caller_may_start_workflow(
            Some(&console_only),
            CallerClass::Console
        ));
        for caller_class in [
            CallerClass::Admin,
            CallerClass::Ingress,
            CallerClass::Principal,
        ] {
            assert!(!caller_may_start_workflow(
                Some(&console_only),
                caller_class
            ));
        }
        assert!(!caller_may_start_workflow(
            Some(&BTreeSet::new()),
            CallerClass::Console
        ));
        assert!(caller_may_start_workflow(None, CallerClass::Principal));
    }

    #[test]
    fn principal_starters_opt_in_authorizes_principal_without_workflows_write() {
        let principal_no_cap = AuthenticatedCaller::new(
            CallerClass::Principal,
            "proxy-1",
            [],
            None,
            Some("prn_owner".to_owned()),
        );
        let principal_with_write = AuthenticatedCaller::new(
            CallerClass::Principal,
            "proxy-1",
            [Capability::WorkflowsWrite],
            None,
            Some("prn_owner".to_owned()),
        );
        let admin_with_write = AuthenticatedCaller::new(
            CallerClass::Admin,
            "admin",
            [Capability::WorkflowsWrite],
            None,
            None,
        );
        let ingress_no_write =
            AuthenticatedCaller::new(CallerClass::Ingress, "slack", [], None, None);

        let principal_only = BTreeSet::from(["principal".to_owned()]);
        let console_only = BTreeSet::from(["console".to_owned()]);

        // Explicit WORKFLOW_STARTERS = {"principal"} allows any principal without workflows.write.
        assert!(caller_may_start_workflow_with_capabilities(
            Some(&principal_only),
            &principal_no_cap
        ));
        // Non-principal callers still cannot start a principal-only workflow even with workflows.write.
        assert!(!caller_may_start_workflow_with_capabilities(
            Some(&principal_only),
            &admin_with_write
        ));
        // Undeclared workflows still require workflows.write.
        assert!(!caller_may_start_workflow_with_capabilities(
            None,
            &principal_no_cap
        ));
        assert!(caller_may_start_workflow_with_capabilities(
            None,
            &principal_with_write
        ));
        assert!(caller_may_start_workflow_with_capabilities(
            None,
            &admin_with_write
        ));
        assert!(!caller_may_start_workflow_with_capabilities(
            None,
            &ingress_no_write
        ));
        // Workflows restricted to another starter class reject principals even with workflows.write.
        assert!(!caller_may_start_workflow_with_capabilities(
            Some(&console_only),
            &principal_no_cap
        ));
        assert!(!caller_may_start_workflow_with_capabilities(
            Some(&console_only),
            &principal_with_write
        ));
    }

    #[test]
    fn principal_may_read_own_workflow_run_without_workflows_read() {
        let owner = AuthenticatedCaller::new(
            CallerClass::Principal,
            "proxy-1",
            [],
            None,
            Some("prn_owner".to_owned()),
        );
        let other = AuthenticatedCaller::new(
            CallerClass::Principal,
            "proxy-2",
            [],
            None,
            Some("prn_other".to_owned()),
        );
        let reader = AuthenticatedCaller::new(
            CallerClass::Admin,
            "admin",
            [Capability::WorkflowsRead],
            None,
            None,
        );
        let no_read = AuthenticatedCaller::new(CallerClass::Ingress, "slack", [], None, None);

        assert!(caller_may_read_workflow_run(&owner, Some("prn_owner")));
        assert!(!caller_may_read_workflow_run(&owner, Some("prn_other")));
        assert!(!caller_may_read_workflow_run(&owner, None));
        assert!(!caller_may_read_workflow_run(&other, Some("prn_owner")));
        assert!(caller_may_read_workflow_run(&reader, Some("prn_owner")));
        assert!(caller_may_read_workflow_run(&reader, None));
        assert!(!caller_may_read_workflow_run(&no_read, Some("prn_owner")));
        assert!(!caller_may_read_workflow_run(&no_read, None));
    }

    #[test]
    fn principal_session_reads_require_exact_persisted_owner() {
        assert!(principal_subject_owns_session(None, Some("prn_owner")));
        assert!(principal_subject_owns_session(
            Some("prn_owner"),
            Some("prn_owner")
        ));
        assert!(!principal_subject_owns_session(
            Some("prn_other"),
            Some("prn_owner")
        ));
        assert!(!principal_subject_owns_session(Some("prn_owner"), None));
    }

    #[test]
    fn no_caller_may_name_the_workflow_behind_a_workflow_session() {
        let metadata = json!({"source": "x", "workflow_name": "fineas_native_task_courier"});
        for (key, kept) in [("wf:demo:agent:a", false), ("cli:demo", true)] {
            let mut fields = metadata.clone();
            sanitize_workflow_name(&super::ThreadKey::parse(key).unwrap(), &mut fields);
            assert_eq!(fields.get("workflow_name").is_some(), kept, "{key}");
            assert_eq!(fields["source"], "x");
        }
    }

    #[test]
    fn interactive_callers_cannot_claim_workflow_control() {
        for class in [
            CallerClass::Console,
            CallerClass::Admin,
            CallerClass::ApiClient,
            CallerClass::Ingress,
            CallerClass::Principal,
        ] {
            let mut fields = json!({"source": centaur_workflows::WORKFLOW_SOURCE});
            sanitize_requester_metadata(class, &mut fields);
            assert_eq!(fields, json!({}));
        }
    }

    #[test]
    fn only_console_callers_may_assert_a_requester_principal_foreign_id() {
        let metadata = json!({
            "source": "console",
            "requester_principal_foreign_id": "console-user-ada"
        });

        let mut console = metadata.clone();
        sanitize_requester_metadata(CallerClass::Console, &mut console);
        assert_eq!(console, metadata);
        for caller_class in [
            CallerClass::Admin,
            CallerClass::ApiClient,
            CallerClass::Ingress,
            CallerClass::Principal,
        ] {
            let mut other = metadata.clone();
            sanitize_requester_metadata(caller_class, &mut other);
            assert_eq!(other, json!({ "source": "console" }));
        }
        // Only the server names whom a turn may ask.
        console["question_asker"] = json!("prn_ada");
        sanitize_requester_metadata(CallerClass::Console, &mut console);
        assert_eq!(console, metadata);
    }
}

async fn invoke_workflow_button(
    State(state): State<AppState>,
    Extension(caller): Extension<AuthenticatedCaller>,
    Json(request): Json<centaur_workflows::slack_buttons::Invocation>,
) -> Result<Json<Value>, ApiError> {
    let feedback =
        centaur_workflows::slack_button_feedback::ButtonFeedback::from_invocation(&request);
    let verified = state.auth.verify_workflow_button(request)?;
    let run = if verified.workflow_name() == centaur_workflows::approvals::DECISION_WORKFLOW {
        if caller.class() != CallerClass::Ingress || caller.identity() != "slackbot" {
            return Err(ApiError::Forbidden(
                "approval decisions require Slack ingress".into(),
            ));
        }
        workflow_runtime(&state)?.decide_approval(verified).await?
    } else {
        let feedback = feedback.map(|feedback| feedback.with_bot_id(verified.bot_id));
        workflow_runtime(&state)?
            .create_button_run(verified.request, feedback)
            .await?
    };
    Ok(Json(serde_json::to_value(run)?))
}

async fn create_workflow_run(
    State(state): State<AppState>,
    Extension(caller): Extension<AuthenticatedCaller>,
    Json(request): Json<CreateWorkflowRunRequest>,
) -> Result<Json<serde_json::Value>, ApiError> {
    if caller.class() != CallerClass::Principal
        && !caller.has_capability(Capability::WorkflowsWrite)
    {
        return Err(ApiError::Forbidden(
            "caller is not authorized for this route".to_owned(),
        ));
    }
    let workflows = workflow_runtime(&state)?;
    let starters = workflows.workflow_starters(&request.workflow_name);
    if !caller_may_start_workflow_with_capabilities(starters.as_ref(), &caller) {
        return Err(ApiError::Forbidden(format!(
            "caller is not allowed to start workflow {:?}",
            request.workflow_name.trim()
        )));
    }
    let started_by = caller.principal_subject().map(str::to_owned);
    let run = workflows.create_run_as(request, started_by).await?;
    Ok(Json(serde_json::to_value(run)?))
}

async fn list_workflow_runs(
    State(state): State<AppState>,
    Query(query): Query<ListWorkflowRunsQuery>,
) -> Result<Json<serde_json::Value>, ApiError> {
    let workflows = workflow_runtime(&state)?;
    let runs = workflows
        .list_runs(query.limit.unwrap_or(50), query.workflow_name.as_deref())
        .await?;
    Ok(Json(json!({ "ok": true, "runs": runs })))
}

async fn list_workflow_schedules(
    State(state): State<AppState>,
) -> Result<Json<serde_json::Value>, ApiError> {
    let workflows = workflow_runtime(&state)?;
    let schedules = workflows.list_schedules();
    Ok(Json(json!({ "ok": true, "schedules": schedules })))
}

async fn get_workflow_run(
    State(state): State<AppState>,
    Extension(caller): Extension<AuthenticatedCaller>,
    Path(run_id): Path<String>,
) -> Result<Json<serde_json::Value>, ApiError> {
    if !caller.has_capability(Capability::WorkflowsRead)
        && (caller.class() != CallerClass::Principal || caller.principal_subject().is_none())
    {
        return Err(ApiError::Forbidden(
            "caller is not authorized for this route".to_owned(),
        ));
    }
    let workflows = workflow_runtime(&state)?;
    let run = workflows.get_run(&run_id).await?;
    if !caller_may_read_workflow_run(&caller, run.started_by.as_deref()) {
        return Err(ApiError::Workflow(
            centaur_workflows::WorkflowRuntimeError::NotFound(run_id),
        ));
    }
    Ok(Json(json!({ "ok": true, "run": run })))
}

async fn cancel_workflow_run(
    State(state): State<AppState>,
    Path(run_id): Path<String>,
) -> Result<Json<serde_json::Value>, ApiError> {
    let workflows = workflow_runtime(&state)?;
    workflows.cancel_run(&run_id).await?;
    Ok(Json(json!({ "ok": true })))
}

async fn emit_workflow_event(
    State(state): State<AppState>,
    Json(request): Json<EmitWorkflowEventRequest>,
) -> Result<Json<serde_json::Value>, ApiError> {
    let workflows = workflow_runtime(&state)?;
    let event_name = match (
        request.event_name.as_deref(),
        request.event_type.as_deref(),
        request.correlation_id.as_deref(),
    ) {
        (Some(event_name), None, None) if !event_name.trim().is_empty() => event_name.to_owned(),
        (None, Some(event_type), Some(correlation_id))
            if !event_type.trim().is_empty() && !correlation_id.trim().is_empty() =>
        {
            centaur_workflows::python_workflow_event_name(event_type, correlation_id)
        }
        _ => {
            return Err(ApiError::BadRequest(
                "provide either event_name or both event_type and correlation_id".to_owned(),
            ));
        }
    };
    workflows.emit_event(&event_name, request.payload).await?;
    Ok(Json(json!({ "ok": true })))
}

async fn invoke_workflow_webhook(
    State(state): State<AppState>,
    Path(slug): Path<String>,
    method: Method,
    uri: Uri,
    headers: HeaderMap,
    raw_body: Bytes,
) -> Result<(StatusCode, Json<Value>), ApiError> {
    let workflows = workflow_runtime(&state)?;
    let registered = workflows
        .get_webhook(&slug)
        .ok_or_else(|| ApiError::NotFound("webhook not found".to_owned()))?;
    let spec = &registered.spec;
    let method_name = method.as_str().to_ascii_uppercase();
    if !spec
        .allowed_methods
        .iter()
        .any(|allowed| allowed == &method_name)
    {
        return Err(ApiError::MethodNotAllowed(
            "method not allowed for webhook".to_owned(),
        ));
    }
    let content_type = content_type(&headers);
    if !content_type.is_empty()
        && !spec
            .allowed_content_types
            .iter()
            .any(|allowed| allowed == &content_type)
    {
        return Err(ApiError::BadRequest(
            "unsupported webhook content type".to_owned(),
        ));
    }
    if raw_body.len() > MAX_WEBHOOK_BODY_BYTES {
        return Err(ApiError::PayloadTooLarge(
            "webhook payload too large".to_owned(),
        ));
    }
    verify_webhook_auth(spec, &headers, &raw_body)?;

    let raw_body_sha256 = hex::encode(Sha256::digest(&raw_body));
    let body = parse_webhook_body(&headers, &raw_body)?;

    // Edge pre-filter: drop events no handler could match, in-process, before
    // spawning a sandbox-backed run. Keeps org-wide webhooks cheap.
    if let Some(filter) = &spec.filter
        && !webhook_filter_matches(filter, &headers, &body)
    {
        return Ok((
            StatusCode::OK,
            Json(json!({ "ok": true, "filtered": true })),
        ));
    }

    let trigger_key = webhook_trigger_key(&slug, &raw_body_sha256, spec, &headers);
    let request = CreateWorkflowRunRequest {
        workflow_name: registered.workflow_name.clone(),
        input: json!({
            "webhook": {
                "slug": spec.slug,
                "provider": spec.provider,
                "method": method_name,
                "path": uri.path(),
                "headers": safe_webhook_headers(&headers, spec),
                "query": parse_query(uri.query().unwrap_or("")),
                "body": body,
                "raw_body_sha256": raw_body_sha256,
            }
        }),
        idempotency_key: Some(trigger_key),
        harness_type: None,
        max_attempts: None,
    };
    let run = workflows.create_run(request).await?;
    let status = if run.created {
        StatusCode::ACCEPTED
    } else {
        StatusCode::OK
    };
    Ok((
        status,
        Json(json!({
            "ok": true,
            "run_id": run.run_id,
            "task_id": run.task_id,
            "workflow_name": registered.workflow_name,
            "status": run.status,
            "idempotent": !run.created,
        })),
    ))
}

fn workflow_runtime(state: &AppState) -> Result<WorkflowRuntime, ApiError> {
    state.workflows()
}

pub(crate) fn non_empty_env(name: &str) -> Option<String> {
    env::var(name)
        .ok()
        .map(|value| value.trim().to_owned())
        .filter(|value| !value.is_empty())
}

pub(crate) fn positive_env_u64(name: &str, default: u64) -> u64 {
    env::var(name)
        .ok()
        .and_then(|value| value.parse::<u64>().ok())
        .filter(|value| *value > 0)
        .unwrap_or(default)
}

fn content_type(headers: &HeaderMap) -> String {
    headers
        .get("content-type")
        .and_then(|value| value.to_str().ok())
        .unwrap_or_default()
        .split_once(';')
        .map(|(head, _)| head)
        .unwrap_or_else(|| {
            headers
                .get("content-type")
                .and_then(|value| value.to_str().ok())
                .unwrap_or_default()
        })
        .trim()
        .to_ascii_lowercase()
}

fn parse_webhook_body(headers: &HeaderMap, raw_body: &[u8]) -> Result<Value, ApiError> {
    if raw_body.is_empty() {
        return Ok(json!({}));
    }
    match content_type(headers).as_str() {
        "application/json" => serde_json::from_slice(raw_body)
            .map_err(|_| ApiError::BadRequest("invalid JSON webhook body".to_owned())),
        "application/x-www-form-urlencoded" => {
            let form = parse_form(std::str::from_utf8(raw_body).unwrap_or_default());
            if let Some(Value::String(payload)) = form.get("payload")
                && let Ok(value) = serde_json::from_str(payload)
            {
                return Ok(value);
            }
            Ok(Value::Object(form.into_iter().collect()))
        }
        _ => Ok(Value::String(
            String::from_utf8_lossy(raw_body).into_owned(),
        )),
    }
}

fn parse_query(query: &str) -> Value {
    Value::Object(parse_form(query).into_iter().collect())
}

fn parse_form(input: &str) -> BTreeMap<String, Value> {
    let mut values: BTreeMap<String, Vec<String>> = BTreeMap::new();
    for pair in input.split('&').filter(|part| !part.is_empty()) {
        let (key, value) = pair.split_once('=').unwrap_or((pair, ""));
        let key = decode_form_component(key);
        let value = decode_form_component(value);
        values.entry(key).or_default().push(value);
    }
    values
        .into_iter()
        .map(|(key, mut values)| {
            let value = if values.len() == 1 {
                Value::String(values.pop().unwrap_or_default())
            } else {
                Value::Array(values.into_iter().map(Value::String).collect())
            };
            (key, value)
        })
        .collect()
}

fn decode_form_component(value: &str) -> String {
    let replaced = value.replace('+', " ");
    urlencoding::decode(&replaced)
        .map(|decoded| decoded.into_owned())
        .unwrap_or(replaced)
}

fn safe_webhook_headers(headers: &HeaderMap, spec: &WorkflowWebhookSpec) -> Value {
    let mut safe = serde_json::Map::new();
    let signature_header = signature_header_name(&spec.auth).map(|name| name.to_ascii_lowercase());
    for (name, value) in headers {
        let normalized = name.as_str().to_ascii_lowercase();
        if REDACTED_WEBHOOK_HEADERS.contains(&normalized.as_str())
            || signature_header.as_deref() == Some(normalized.as_str())
        {
            continue;
        }
        if let Ok(value) = value.to_str() {
            safe.insert(normalized, Value::String(value.to_owned()));
        }
    }
    Value::Object(safe)
}

fn webhook_trigger_key(
    slug: &str,
    raw_body_sha256: &str,
    spec: &WorkflowWebhookSpec,
    headers: &HeaderMap,
) -> String {
    match &spec.trigger_key {
        Some(WorkflowWebhookTriggerKey::Header { header }) => {
            if let Some(value) =
                header_value(headers, header).filter(|value| !value.trim().is_empty())
            {
                return format!(
                    "webhook:{slug}:{}:{}",
                    header.to_ascii_lowercase(),
                    value.trim()
                );
            }
        }
        Some(WorkflowWebhookTriggerKey::Static { value }) if !value.trim().is_empty() => {
            return format!("webhook:{slug}:{}", value.trim());
        }
        _ => {}
    }
    format!("webhook:{slug}:{raw_body_sha256}")
}

fn verify_webhook_auth(
    spec: &WorkflowWebhookSpec,
    headers: &HeaderMap,
    raw_body: &[u8],
) -> Result<(), ApiError> {
    match &spec.auth {
        WorkflowWebhookAuth::None => Ok(()),
        WorkflowWebhookAuth::Bearer { secret_ref } => {
            let expected = env::var(secret_ref).map_err(|_| {
                ApiError::Internal(format!(
                    "webhook auth secret {secret_ref} is not configured"
                ))
            })?;
            let Some(actual) = header_value(headers, "Authorization") else {
                return Err(ApiError::Unauthorized("missing bearer token".to_owned()));
            };
            let actual = actual
                .strip_prefix("Bearer ")
                .or_else(|| actual.strip_prefix("bearer "))
                .unwrap_or(actual.as_str())
                .trim();
            if constant_time_eq(actual.as_bytes(), expected.trim().as_bytes()) {
                Ok(())
            } else {
                Err(ApiError::Unauthorized("invalid bearer token".to_owned()))
            }
        }
        WorkflowWebhookAuth::Github { secret_ref } => verify_hmac_signature(
            "X-Hub-Signature-256",
            "sha256=",
            "hex",
            secret_ref,
            headers,
            raw_body,
        ),
        WorkflowWebhookAuth::StandardWebhooks { secret_ref } => {
            verify_standard_webhook_signature(secret_ref, headers, raw_body)
        }
        WorkflowWebhookAuth::Hmac {
            secret_ref,
            signature_header,
            signature_prefix,
            encoding,
            ..
        } => verify_hmac_signature(
            signature_header,
            signature_prefix,
            encoding,
            secret_ref,
            headers,
            raw_body,
        ),
    }
}

fn verify_standard_webhook_signature(
    secret_ref: &str,
    headers: &HeaderMap,
    raw_body: &[u8],
) -> Result<(), ApiError> {
    let secret = env::var(secret_ref).map_err(|_| {
        ApiError::Internal(format!(
            "webhook auth secret {secret_ref} is not configured"
        ))
    })?;
    let secret = secret.trim();
    let encoded_secret = secret.strip_prefix("whsec_").unwrap_or(secret);
    if encoded_secret.is_empty() {
        return Err(ApiError::Internal(format!(
            "webhook auth secret {secret_ref} is not valid Standard Webhooks key material"
        )));
    }
    let webhook = standardwebhooks::Webhook::new(secret).map_err(|_| {
        ApiError::Internal(format!(
            "webhook auth secret {secret_ref} is not valid Standard Webhooks key material"
        ))
    })?;
    webhook
        .verify(raw_body, headers)
        .map_err(|_| ApiError::Unauthorized("invalid webhook signature".to_owned()))
}

fn verify_hmac_signature(
    signature_header: &str,
    signature_prefix: &str,
    encoding: &str,
    secret_ref: &str,
    headers: &HeaderMap,
    raw_body: &[u8],
) -> Result<(), ApiError> {
    let Some(signature) = header_value(headers, signature_header) else {
        return Err(ApiError::Unauthorized(
            "missing webhook signature".to_owned(),
        ));
    };
    let secret = env::var(secret_ref).map_err(|_| {
        ApiError::Internal(format!(
            "webhook auth secret {secret_ref} is not configured"
        ))
    })?;
    let invalid = || ApiError::Unauthorized("invalid webhook signature".to_owned());
    let presented = signature
        .trim()
        .strip_prefix(signature_prefix)
        .ok_or_else(invalid)?;
    let presented = match encoding {
        "base64" => general_purpose::STANDARD
            .decode(presented)
            .map_err(|_| invalid())?,
        _ => hex::decode(presented).map_err(|_| invalid())?,
    };
    let mut mac = Hmac::<Sha256>::new_from_slice(secret.as_bytes()).map_err(|_| {
        ApiError::Internal(format!(
            "webhook auth secret {secret_ref} is not valid HMAC key material"
        ))
    })?;
    mac.update(raw_body);
    // `verify_slice` is a constant-time comparison.
    mac.verify_slice(&presented).map_err(|_| invalid())
}

/// Compare two byte strings in constant time (modulo length, which is not
/// secret here).
fn constant_time_eq(actual: &[u8], expected: &[u8]) -> bool {
    use subtle::ConstantTimeEq;

    actual.ct_eq(expected).into()
}

fn signature_header_name(auth: &WorkflowWebhookAuth) -> Option<&str> {
    match auth {
        WorkflowWebhookAuth::None | WorkflowWebhookAuth::Bearer { .. } => None,
        WorkflowWebhookAuth::Github { .. } => Some("X-Hub-Signature-256"),
        WorkflowWebhookAuth::StandardWebhooks { .. } => Some("webhook-signature"),
        WorkflowWebhookAuth::Hmac {
            signature_header, ..
        } => Some(signature_header),
    }
}

pub(crate) fn header_value(headers: &HeaderMap, name: &str) -> Option<String> {
    headers
        .get(name)
        .and_then(|value| value.to_str().ok())
        .map(ToOwned::to_owned)
}

/// Read a dot-path (e.g. "repository.full_name") out of a JSON body.
fn webhook_body_path<'a>(body: &'a Value, path: &str) -> Option<&'a Value> {
    let mut current = body;
    for part in path.split('.') {
        current = current.get(part)?;
    }
    Some(current)
}

/// Evaluate a declarative webhook pre-filter against the event.
fn webhook_filter_matches(filter: &WebhookFilter, headers: &HeaderMap, body: &Value) -> bool {
    if let Some(any) = &filter.any {
        return any.iter().any(|f| webhook_filter_matches(f, headers, body));
    }
    if let Some(all) = &filter.all {
        return all.iter().all(|f| webhook_filter_matches(f, headers, body));
    }
    let actual = match filter.source.as_deref() {
        Some("header") => filter
            .key
            .as_deref()
            .and_then(|key| header_value(headers, key)),
        Some("body") => filter
            .key
            .as_deref()
            .and_then(|key| webhook_body_path(body, key))
            .and_then(|value| value.as_str().map(ToOwned::to_owned)),
        // Registry validation rejects empty nodes; fail closed if one reaches
        // the evaluator anyway.
        None => return false,
        Some(_) => return false,
    };
    let Some(actual) = actual else {
        return false;
    };
    match filter.op.as_deref() {
        Some("equals") => filter.value.as_deref() == Some(actual.as_str()),
        Some("in") => filter
            .values
            .as_ref()
            .is_some_and(|values| values.iter().any(|v| v == &actual)),
        Some("contains") => filter
            .value
            .as_deref()
            .is_some_and(|needle| actual.contains(needle)),
        Some("prefix") => filter
            .value
            .as_deref()
            .is_some_and(|prefix| actual.trim_start().starts_with(prefix)),
        _ => false,
    }
}

#[cfg(test)]
mod webhook_tests {
    use super::*;
    use time::OffsetDateTime;

    #[test]
    fn session_thread_key_from_path_decodes_session_routes() {
        assert_eq!(
            session_thread_key_from_path(
                "/api/session/slack%3AT092R71U6QY%3AC0B1NNXKE4F%3A1782217699.671539/execute"
            )
            .map(|thread_key| thread_key.to_string()),
            Some("slack:T092R71U6QY:C0B1NNXKE4F:1782217699.671539".to_owned())
        );
        assert!(session_thread_key_from_path("/api/workflows/runs").is_none());
        assert!(session_thread_key_from_path("/api/session//execute").is_none());
    }

    #[test]
    fn parses_form_payload_json() {
        let mut headers = HeaderMap::new();
        headers.insert(
            "content-type",
            "application/x-www-form-urlencoded".parse().unwrap(),
        );
        let body =
            parse_webhook_body(&headers, br#"payload=%7B%22hello%22%3A%22form%22%7D"#).unwrap();
        assert_eq!(body, json!({"hello": "form"}));
    }

    #[test]
    fn redacts_sensitive_and_signature_headers() {
        let mut headers = HeaderMap::new();
        headers.insert("authorization", "Bearer secret".parse().unwrap());
        headers.insert("cookie", "session=secret".parse().unwrap());
        headers.insert("x-test-signature", "sha256=secret".parse().unwrap());
        headers.insert("x-test-delivery", "delivery-1".parse().unwrap());
        let spec = WorkflowWebhookSpec {
            slug: "unit".to_owned(),
            provider: None,
            auth: WorkflowWebhookAuth::Hmac {
                secret_ref: "TEST_WEBHOOK_SECRET".to_owned(),
                signature_header: "X-Test-Signature".to_owned(),
                algorithm: "sha256".to_owned(),
                signature_prefix: "sha256=".to_owned(),
                encoding: "hex".to_owned(),
            },
            trigger_key: None,
            allowed_methods: vec!["POST".to_owned()],
            allowed_content_types: vec!["application/json".to_owned()],
            filter: None,
        };
        let safe = safe_webhook_headers(&headers, &spec);
        assert_eq!(safe, json!({"x-test-delivery": "delivery-1"}));
    }

    #[test]
    fn redacts_standard_webhooks_signature_header() {
        let mut headers = HeaderMap::new();
        headers.insert("webhook-signature", "v1,c2lnbmF0dXJl".parse().unwrap());
        headers.insert("webhook-id", "msg_test".parse().unwrap());
        headers.insert("webhook-timestamp", "1700000000".parse().unwrap());
        let spec = WorkflowWebhookSpec {
            slug: "unit".to_owned(),
            provider: None,
            auth: WorkflowWebhookAuth::StandardWebhooks {
                secret_ref: "TEST_WEBHOOK_SECRET".to_owned(),
            },
            trigger_key: None,
            allowed_methods: vec!["POST".to_owned()],
            allowed_content_types: vec!["application/json".to_owned()],
            filter: None,
        };

        let safe = safe_webhook_headers(&headers, &spec);

        assert_eq!(
            safe,
            json!({
                "webhook-id": "msg_test",
                "webhook-timestamp": "1700000000"
            })
        );
    }

    #[test]
    fn derives_header_trigger_key() {
        let mut headers = HeaderMap::new();
        headers.insert("x-test-delivery", "delivery-1".parse().unwrap());
        let spec = WorkflowWebhookSpec {
            slug: "unit".to_owned(),
            provider: None,
            auth: WorkflowWebhookAuth::None,
            trigger_key: Some(WorkflowWebhookTriggerKey::Header {
                header: "X-Test-Delivery".to_owned(),
            }),
            allowed_methods: vec!["POST".to_owned()],
            allowed_content_types: vec!["application/json".to_owned()],
            filter: None,
        };
        assert_eq!(
            webhook_trigger_key("unit", "abc", &spec, &headers),
            "webhook:unit:x-test-delivery:delivery-1"
        );
    }

    #[test]
    fn verifies_hmac_signature() {
        let raw_body = br#"{"hello":"signed"}"#;
        let secret_ref = "CENTRAUR_TEST_WEBHOOK_SECRET";
        unsafe {
            env::set_var(secret_ref, "test-webhook-secret");
        }
        let mut mac = Hmac::<Sha256>::new_from_slice(b"test-webhook-secret").unwrap();
        mac.update(raw_body);
        let signature = format!("sha256={}", hex::encode(mac.finalize().into_bytes()));
        let mut headers = HeaderMap::new();
        headers.insert("x-test-signature", signature.parse().unwrap());
        verify_hmac_signature(
            "X-Test-Signature",
            "sha256=",
            "hex",
            secret_ref,
            &headers,
            raw_body,
        )
        .unwrap();
    }

    fn standard_webhook_headers(
        secret: &str,
        message_id: &str,
        timestamp: i64,
        raw_body: &[u8],
    ) -> HeaderMap {
        let encoded_secret = secret.strip_prefix("whsec_").unwrap_or(secret);
        let key = general_purpose::STANDARD.decode(encoded_secret).unwrap();
        let mut signed_content = Vec::new();
        signed_content.extend_from_slice(message_id.as_bytes());
        signed_content.push(b'.');
        signed_content.extend_from_slice(timestamp.to_string().as_bytes());
        signed_content.push(b'.');
        signed_content.extend_from_slice(raw_body);
        let mut mac = Hmac::<Sha256>::new_from_slice(&key).unwrap();
        mac.update(&signed_content);
        let signature = general_purpose::STANDARD.encode(mac.finalize().into_bytes());

        let mut headers = HeaderMap::new();
        headers.insert("webhook-id", message_id.parse().unwrap());
        headers.insert("webhook-timestamp", timestamp.to_string().parse().unwrap());
        headers.insert(
            "webhook-signature",
            format!("v2,ignored v1,AAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAA= v1,{signature}")
                .parse()
                .unwrap(),
        );
        headers
    }

    #[test]
    fn verifies_standard_webhooks_signature() {
        let raw_body = br#"{"hello":"signed"}"#;
        let secret_ref = "CENTRAUR_TEST_STANDARD_WEBHOOK_SECRET";
        let secret = "whsec_MfKQ9r8GKYqrTwjUPD8ILPZIo2LaLaSw";
        let timestamp = OffsetDateTime::now_utc().unix_timestamp();
        unsafe {
            env::set_var(secret_ref, secret);
        }
        let headers = standard_webhook_headers(secret, "msg_test", timestamp, raw_body);

        verify_standard_webhook_signature(secret_ref, &headers, raw_body).unwrap();
    }

    #[test]
    fn rejects_invalid_or_stale_standard_webhooks_signature() {
        let raw_body = br#"{"hello":"signed"}"#;
        let secret_ref = "CENTRAUR_TEST_STANDARD_WEBHOOK_SECRET_REJECT";
        let secret = "whsec_MfKQ9r8GKYqrTwjUPD8ILPZIo2LaLaSw";
        unsafe {
            env::set_var(secret_ref, secret);
        }

        let timestamp = OffsetDateTime::now_utc().unix_timestamp();
        let headers = standard_webhook_headers(secret, "msg_test", timestamp, raw_body);
        let error =
            verify_standard_webhook_signature(secret_ref, &headers, br#"{"hello":"tampered"}"#)
                .unwrap_err();
        assert!(matches!(error, ApiError::Unauthorized(_)));

        let stale_headers = standard_webhook_headers(secret, "msg_test", timestamp - 301, raw_body);
        let error =
            verify_standard_webhook_signature(secret_ref, &stale_headers, raw_body).unwrap_err();
        assert!(matches!(error, ApiError::Unauthorized(_)));
    }

    #[test]
    fn malformed_or_empty_standard_webhooks_secret_is_internal_error() {
        let secret_ref = "CENTRAUR_TEST_STANDARD_WEBHOOK_SECRET_INVALID";
        unsafe {
            env::set_var(secret_ref, "whsec_not-base64");
        }
        let headers = standard_webhook_headers(
            "whsec_MfKQ9r8GKYqrTwjUPD8ILPZIo2LaLaSw",
            "msg_test",
            OffsetDateTime::now_utc().unix_timestamp(),
            b"{}",
        );

        let error = verify_standard_webhook_signature(secret_ref, &headers, b"{}").unwrap_err();

        assert!(matches!(error, ApiError::Internal(_)));

        unsafe {
            env::set_var(secret_ref, "whsec_");
        }
        let error = verify_standard_webhook_signature(secret_ref, &headers, b"{}").unwrap_err();

        assert!(matches!(error, ApiError::Internal(_)));
    }

    fn webhook_filter(value: Value) -> WebhookFilter {
        serde_json::from_value(value).unwrap()
    }

    #[test]
    fn webhook_filter_evaluates() {
        let body = json!({
            "repository": {"full_name": "ethereum-optimism/ethereum-optimism.github.io"},
            "comment": {"body": "/review claude please"}
        });
        let mut headers = HeaderMap::new();
        headers.insert("x-github-event", "issue_comment".parse().unwrap());

        // union: a /review comment on any repo matches the command branch
        let filter = webhook_filter(json!({
            "any": [
                {"source": "header", "key": "x-github-event", "op": "equals", "value": "pull_request"},
                {"all": [
                    {"source": "header", "key": "x-github-event", "op": "equals", "value": "issue_comment"},
                    {"source": "body", "key": "comment.body", "op": "contains", "value": "/review"}
                ]}
            ]
        }));
        assert!(webhook_filter_matches(&filter, &headers, &body));

        // a plain comment on an unrelated repo doesn't match a repo-scoped filter
        let other = json!({
            "repository": {"full_name": "ethereum-optimism/k8s"},
            "comment": {"body": "lgtm"}
        });
        let repo_filter = webhook_filter(json!({
            "all": [
                {"source": "header", "key": "x-github-event", "op": "equals", "value": "issue_comment"},
                {"source": "body", "key": "repository.full_name", "op": "in",
                 "values": ["ethereum-optimism/ethereum-optimism.github.io"]}
            ]
        }));
        assert!(!webhook_filter_matches(&repo_filter, &headers, &other));

        // missing field -> no match.
        let missing = webhook_filter(json!({
            "source": "body",
            "key": "a.b",
            "op": "equals",
            "value": "x"
        }));
        assert!(!webhook_filter_matches(&missing, &headers, &body));

        let unknown_source = webhook_filter(json!({
            "source": "query",
            "key": "event",
            "op": "equals",
            "value": "issue_comment"
        }));
        assert!(!webhook_filter_matches(&unknown_source, &headers, &body));

        let unknown_op = webhook_filter(json!({
            "source": "body",
            "key": "comment.body",
            "op": "regex",
            "value": "/review"
        }));
        assert!(!webhook_filter_matches(&unknown_op, &headers, &body));

        let empty = webhook_filter(json!({}));
        assert!(!webhook_filter_matches(&empty, &headers, &body));
    }

    #[test]
    fn verifies_uppercase_hex_hmac_signature() {
        let raw_body = br#"{"hello":"signed"}"#;
        let secret_ref = "CENTRAUR_TEST_WEBHOOK_SECRET_UPPER";
        unsafe {
            env::set_var(secret_ref, "test-webhook-secret");
        }
        let mut mac = Hmac::<Sha256>::new_from_slice(b"test-webhook-secret").unwrap();
        mac.update(raw_body);
        let signature = format!(
            "sha256={}",
            hex::encode(mac.finalize().into_bytes()).to_uppercase()
        );
        let mut headers = HeaderMap::new();
        headers.insert("x-test-signature", signature.parse().unwrap());
        verify_hmac_signature(
            "X-Test-Signature",
            "sha256=",
            "hex",
            secret_ref,
            &headers,
            raw_body,
        )
        .unwrap();
    }

    #[test]
    fn verifies_base64_hmac_signature() {
        let raw_body = br#"{"hello":"signed"}"#;
        let secret_ref = "CENTRAUR_TEST_WEBHOOK_SECRET_B64";
        unsafe {
            env::set_var(secret_ref, "test-webhook-secret");
        }
        let mut mac = Hmac::<Sha256>::new_from_slice(b"test-webhook-secret").unwrap();
        mac.update(raw_body);
        let signature = general_purpose::STANDARD.encode(mac.finalize().into_bytes());
        let mut headers = HeaderMap::new();
        headers.insert("x-test-signature", signature.parse().unwrap());
        verify_hmac_signature(
            "X-Test-Signature",
            "",
            "base64",
            secret_ref,
            &headers,
            raw_body,
        )
        .unwrap();
    }

    #[test]
    fn rejects_invalid_hmac_signature() {
        let secret_ref = "CENTRAUR_TEST_WEBHOOK_SECRET_REJECT";
        unsafe {
            env::set_var(secret_ref, "test-webhook-secret");
        }
        let mut headers = HeaderMap::new();
        for bad_signature in [
            // Valid hex, wrong digest.
            format!("sha256={}", hex::encode([0_u8; 32])),
            // Missing prefix.
            hex::encode([0_u8; 32]),
            // Not decodable.
            "sha256=not-hex".to_owned(),
        ] {
            headers.insert("x-test-signature", bad_signature.parse().unwrap());
            let error = verify_hmac_signature(
                "X-Test-Signature",
                "sha256=",
                "hex",
                secret_ref,
                &headers,
                br#"{"hello":"signed"}"#,
            )
            .unwrap_err();
            assert!(matches!(error, ApiError::Unauthorized(_)));
        }
    }

    #[test]
    fn missing_webhook_secret_is_internal_error() {
        let mut headers = HeaderMap::new();
        headers.insert("x-test-signature", "sha256=00".parse().unwrap());
        let error = verify_hmac_signature(
            "X-Test-Signature",
            "sha256=",
            "hex",
            "CENTRAUR_TEST_WEBHOOK_SECRET_UNSET",
            &headers,
            b"{}",
        )
        .unwrap_err();
        assert!(matches!(error, ApiError::Internal(_)));
    }

    #[tokio::test]
    async fn proxied_bodies_pass_through_until_the_body_ends() {
        let body = futures_util::stream::iter(vec![Ok::<_, std::io::Error>(Bytes::from_static(
            b"id: 1048704\nevent: session.execution_started\ndata: {}\n\n",
        ))]);
        let frames = end_body_when(body, std::future::pending())
            .collect::<Vec<_>>()
            .await;
        assert_eq!(frames.len(), 1);
        assert_eq!(
            frames[0].as_ref().unwrap(),
            &Bytes::from_static(b"id: 1048704\nevent: session.execution_started\ndata: {}\n\n")
        );
    }

    #[tokio::test]
    async fn proxied_bodies_end_with_a_stream_error_when_access_is_revoked() {
        let body = futures_util::stream::iter(vec![Ok::<_, std::io::Error>(Bytes::from_static(
            b"id: 1048704\nevent: session.execution_started\ndata: {}\n\n",
        ))]);
        let frames = end_body_when(body, std::future::ready(()))
            .collect::<Vec<_>>()
            .await;
        assert_eq!(frames.len(), 1);
        assert_eq!(
            String::from_utf8(frames[0].as_ref().unwrap().to_vec()).unwrap(),
            "event: session.stream_error\ndata: {\"error\":\"API client access ended; request a new token\"}\n\n"
        );
    }
}

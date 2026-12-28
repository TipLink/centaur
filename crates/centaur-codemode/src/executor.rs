//! The multi-tenant executor: runs Code Mode for agent turns outside any
//! sandbox (the brain's `nanocode` turns).
//!
//! Every request carries the turn token api-rs minted, as
//! `Authorization: Bearer <token>`. The executor verifies it before doing
//! anything, so a cell only boots for a valid turn, and takes the turn's tool
//! filter and thread from it. Cells and connectors run in this process exactly
//! as in a sandbox, but the executor holds no credentials: every connector
//! request goes through the tenancy iron-proxy, with the turn token as the
//! tunnel's `Proxy-Authorization`, and iron-proxy applies that turn's
//! principal's credentials. Each token gets its own HTTP clients, so a tunnel
//! opened for one turn is never reused for another.

use std::{
    collections::HashMap,
    path::Path,
    sync::{Arc, Mutex},
    time::{Duration, Instant},
};

use axum::{
    Extension, Json, Router,
    extract::{Request, State},
    http::{HeaderMap, StatusCode, header::AUTHORIZATION},
    middleware::{self, Next},
    response::{IntoResponse, Response},
    routing::{get, post},
};
use base64::{Engine as _, engine::general_purpose::STANDARD};
use centaur_codemode_protocol::{
    token::{TurnClaims, TurnTokenVerifier, bearer},
    wire::{
        AMBIENT_PATH, AmbientResponse, EXEC_PATH, ExecRequest as WireExec, IMAGE_EXEC_PATH,
        ImageCell, LOAD_PATH, LoadRequest, SEARCH_PATH, SearchRequest,
    },
};
use serde_json::{Value, json};
use sha2::{Digest, Sha256};
use tokio::sync::Semaphore;

use crate::{
    catalog::{DEFAULT_AMBIENT_MAX_BYTES, Policy, connector_brief},
    engine::{Egress, Engine, ExecRequest, permissions_data, turn_context},
    files::Files,
    search,
    telemetry::TraceParent,
};

/// Concurrent cells per executor process.
pub const MAX_CELLS: usize = 64;
/// Environment variable overriding the ambient TypeScript catalog byte cap.
pub const AMBIENT_MAX_BYTES_ENV: &str = "CENTAUR_CODEMODE_AMBIENT_MAX_BYTES";

/// Parse an optional ambient catalog byte cap, falling back to
/// [`DEFAULT_AMBIENT_MAX_BYTES`] when unset, blank, or invalid.
pub fn parse_ambient_max_bytes(raw: Option<&str>) -> usize {
    match raw.map(str::trim).filter(|value| !value.is_empty()) {
        None => DEFAULT_AMBIENT_MAX_BYTES,
        Some(value) => match value.parse::<usize>() {
            Ok(bytes) => bytes,
            Err(_) => {
                tracing::warn!(
                    env = AMBIENT_MAX_BYTES_ENV,
                    value,
                    default = DEFAULT_AMBIENT_MAX_BYTES,
                    "invalid ambient max bytes; falling back to default"
                );
                DEFAULT_AMBIENT_MAX_BYTES
            }
        },
    }
}
/// Prefix for per-cell scratch directories under the temp dir.
const SCRATCH_PREFIX: &str = "codemode-cell-";
/// Process-wide in-memory buffer budget (in MiB) for `files.read` / `files.write`.
const EXECUTOR_BUFFER_BUDGET_MIB: usize = 64;
/// How long a principal's Console permissions are reused for `context`.
const CONTEXT_TTL: Duration = Duration::from_secs(60);
/// Time for one Console permissions fetch.
const CONTEXT_TIMEOUT: Duration = Duration::from_secs(5);
const PERMISSIONS_PATH: &str = "/api/v1/sandbox/permissions";
/// Per-token clients unused this long are dropped.
const EGRESS_IDLE: Duration = Duration::from_secs(12 * 60);

pub struct Config {
    pub verifier: TurnTokenVerifier,
    /// The tenancy iron-proxy every connector request goes through.
    pub proxy_url: String,
    /// Console's base URL, for the calling context; `None` leaves the
    /// context's `sandbox` empty.
    pub console_url: Option<String>,
    pub max_cells: usize,
    pub ambient_max_bytes: usize,
}

/// The verified turn token, as raw text and claims.
#[derive(Clone)]
struct Turn {
    raw: Arc<str>,
    claims: TurnClaims,
}

type Contexts = HashMap<String, (Instant, Result<Value, String>)>;

#[derive(Clone)]
struct AppState {
    engine: Engine,
    verifier: Arc<TurnTokenVerifier>,
    proxy_url: Arc<str>,
    console_url: Option<Arc<str>>,
    egress: Arc<Mutex<HashMap<String, (Egress, Instant)>>>,
    contexts: Arc<Mutex<Contexts>>,
    permits: Arc<Semaphore>,
    buffer_budget: Arc<Semaphore>,
    ambient_max_bytes: usize,
}

mod account;

pub fn router(engine: Engine, config: Config) -> Router {
    let state = AppState {
        engine,
        verifier: Arc::new(config.verifier),
        proxy_url: config.proxy_url.into(),
        console_url: config.console_url.map(Into::into),
        egress: Arc::default(),
        contexts: Arc::default(),
        permits: Arc::new(Semaphore::new(config.max_cells.max(1))),
        buffer_budget: Arc::new(Semaphore::new(EXECUTOR_BUFFER_BUDGET_MIB)),
        ambient_max_bytes: config.ambient_max_bytes,
    };
    Router::new()
        .route(EXEC_PATH, post(exec))
        .route(
            IMAGE_EXEC_PATH,
            post(image_exec).layer(axum::extract::DefaultBodyLimit::max(
                crate::engine::MAX_RESULT_BYTES,
            )),
        )
        .route(SEARCH_PATH, post(search_tools))
        .route(LOAD_PATH, post(load))
        .route(AMBIENT_PATH, get(ambient))
        // Before any body is read: nothing runs without a valid turn token.
        .route_layer(middleware::from_fn_with_state(state.clone(), require_turn))
        .route(
            centaur_codemode_protocol::ACCOUNT_CALL_PATH,
            post(account::execute),
        )
        .route("/healthz", get(healthz))
        .with_state(state)
}

/// Remove leftover per-cell scratch directories from a previous crashed or
/// OOM-killed executor instance. Never follows symlinks.
pub(crate) fn cleanup_stale_scratch_dirs(parent: &Path) {
    let Ok(entries) = std::fs::read_dir(parent) else {
        return;
    };
    let mut removed = 0usize;
    for entry in entries.flatten() {
        let name = entry.file_name();
        let Some(name_str) = name.to_str() else {
            continue;
        };
        if !name_str.starts_with(SCRATCH_PREFIX) {
            continue;
        }
        // `file_type()` uses lstat and does not follow symlinks.
        if entry.file_type().is_ok_and(|ft| ft.is_dir()) {
            match std::fs::remove_dir_all(entry.path()) {
                Ok(()) => removed += 1,
                Err(error) => {
                    tracing::warn!(%error, path = %entry.path().display(), "failed removing stale scratch dir");
                }
            }
        }
    }
    if removed > 0 {
        tracing::info!(removed, "cleaned up stale executor scratch directories");
    }
}

/// Serve until ctrl-c.
pub async fn serve(
    listener: tokio::net::TcpListener,
    engine: Engine,
    config: Config,
) -> std::io::Result<()> {
    cleanup_stale_scratch_dirs(&std::env::temp_dir());
    axum::serve(listener, router(engine, config))
        .with_graceful_shutdown(async {
            let _ = tokio::signal::ctrl_c().await;
        })
        .await
}

async fn require_turn(State(state): State<AppState>, mut request: Request, next: Next) -> Response {
    let Some(raw) = request
        .headers()
        .get(AUTHORIZATION)
        .and_then(|value| value.to_str().ok())
        .and_then(bearer)
        .map(str::to_owned)
    else {
        return refused("missing turn token");
    };
    match state.verifier.verify(&raw) {
        Ok(claims) => {
            request.extensions_mut().insert(Turn {
                raw: raw.into(),
                claims,
            });
            next.run(request).await
        }
        Err(error) => {
            tracing::info!(%error, "refused a turn token");
            refused("invalid or expired turn token")
        }
    }
}

fn refused(message: &str) -> Response {
    (StatusCode::UNAUTHORIZED, Json(json!({ "error": message }))).into_response()
}

fn busy() -> Response {
    (
        StatusCode::SERVICE_UNAVAILABLE,
        Json(json!({ "error": "busy", "retryable": true })),
    )
        .into_response()
}

fn policy(claims: &TurnClaims) -> Policy {
    claims.tools.clone()
}

async fn healthz(State(state): State<AppState>) -> Response {
    let catalog = state.engine.catalog();
    Json(json!({
        "ok": true,
        "version": env!("CARGO_PKG_VERSION"),
        "catalog_revision": catalog.revision,
        "connectors": catalog.connectors.len(),
    }))
    .into_response()
}

async fn exec(
    State(state): State<AppState>,
    Extension(turn): Extension<Turn>,
    headers: HeaderMap,
    Json(request): Json<WireExec>,
) -> Response {
    run_cell(state, turn, headers, request, None, None).await
}

async fn image_exec(
    State(state): State<AppState>,
    Extension(turn): Extension<Turn>,
    headers: HeaderMap,
    Json(request): Json<ImageCell>,
) -> Response {
    if turn.claims.as_of.is_some() {
        return (
            StatusCode::FORBIDDEN,
            Json(json!({"error":"Images are unavailable in cutoff sessions."})),
        )
            .into_response();
    }
    run_cell(
        state,
        turn,
        headers,
        request.cell,
        request.generated_png,
        request.preview_image,
    )
    .await
}

async fn run_cell(
    state: AppState,
    turn: Turn,
    headers: HeaderMap,
    request: WireExec,
    generated_png: Option<String>,
    preview_image: Option<String>,
) -> Response {
    let started = Instant::now();
    let Ok(_permit) = state.permits.clone().try_acquire_owned() else {
        tracing::warn!(route = EXEC_PATH, "busy");
        return busy();
    };
    let egress = match state.egress_for(&turn) {
        Ok(egress) => egress,
        Err(error) => {
            tracing::error!(%error, "building turn egress clients");
            return (
                StatusCode::INTERNAL_SERVER_ERROR,
                Json(json!({ "error": "internal error" })),
            )
                .into_response();
        }
    };
    let scratch = match tempfile::Builder::new().prefix(SCRATCH_PREFIX).tempdir() {
        Ok(dir) => dir,
        Err(error) => {
            tracing::error!(%error, "creating per-cell scratch directory");
            return (
                StatusCode::INTERNAL_SERVER_ERROR,
                Json(json!({ "error": "internal error" })),
            )
                .into_response();
        }
    };
    let files = match Files::new_ephemeral(scratch.path(), Some(state.buffer_budget.clone())) {
        Ok(files) => files,
        Err(error) => {
            tracing::error!(%error, "initializing per-cell files capability");
            return (
                StatusCode::INTERNAL_SERVER_ERROR,
                Json(json!({ "error": "internal error" })),
            )
                .into_response();
        }
    };
    if let Some(png) = generated_png {
        let Ok(data) = STANDARD.decode(png) else {
            return (
                StatusCode::BAD_REQUEST,
                Json(json!({"error":"Invalid image input."})),
            )
                .into_response();
        };
        if files.write("generated.png", &data).await.is_err() {
            return (
                StatusCode::INTERNAL_SERVER_ERROR,
                Json(json!({"error":"Could not stage the image. Cell did not run."})),
            )
                .into_response();
        }
    }
    let context = state.context(&turn, &egress).await;
    let trace = headers
        .get("traceparent")
        .and_then(|value| value.to_str().ok())
        .and_then(TraceParent::parse)
        .map(|trace| trace.with_session(&turn.claims.thread_key, &turn.claims.execution_id));
    let response = state
        .engine
        .exec(ExecRequest {
            code: request.code,
            tools: None,
            policy: Some(policy(&turn.claims)),
            trace,
            egress: Some(egress),
            context: Some(context.to_string()),
            hand: if turn.claims.as_of.is_some() {
                None
            } else {
                request.hand
            },
            files: Some(files.clone()),
            as_of: turn.claims.as_of.clone(),
        })
        .await;
    // Resolve only inside this call's temporary files. A missing preview must
    // never discard a successful action receipt or ask the caller to retry it.
    let preview = match preview_image {
        Some(path) if response.ok => files
            .read(&path)
            .await
            .ok()
            .map(|(_, data)| STANDARD.encode(data)),
        _ => None,
    };
    drop(scratch);
    // Cell code, arguments, results and logs are never logged.
    tracing::info!(
        route = EXEC_PATH,
        principal = %turn.claims.sub,
        execution_id = %turn.claims.execution_id,
        cell_id = %request.cell_id,
        ms = started.elapsed().as_millis() as u64,
        ok = response.ok,
        calls = response.calls.len(),
        failed_calls = response.calls.iter().filter(|call| !call.ok).count(),
        "request"
    );
    cell_reply(response, preview)
}

fn cell_reply(response: crate::engine::ExecResponse, preview: Option<String>) -> Response {
    use axum::body::HttpBody;
    use centaur_codemode_protocol::wire::MAX_RESPONSE_BYTES;
    #[derive(serde::Serialize)]
    struct Reply<'a> {
        #[serde(flatten)]
        response: &'a crate::engine::ExecResponse,
        preview: String,
    }
    if let Some(preview) = preview {
        let reply = Json(Reply {
            response: &response,
            preview,
        })
        .into_response();
        if reply
            .body()
            .size_hint()
            .upper()
            .is_some_and(|bytes| bytes <= MAX_RESPONSE_BYTES as u64)
        {
            return reply;
        }
    }
    Json(response).into_response()
}

async fn search_tools(
    State(state): State<AppState>,
    Extension(turn): Extension<Turn>,
    Json(request): Json<SearchRequest>,
) -> Response {
    let policy = policy(&turn.claims);
    let catalog = state.engine.catalog();
    let limit = search::limit(request.limit.map(|limit| limit as usize));
    let results = catalog.search(
        &request.query,
        limit,
        Some(&policy),
        turn.claims.as_of.is_some(),
    );
    tracing::info!(route = SEARCH_PATH, principal = %turn.claims.sub, limit, results = results.len(), "request");
    Json(json!({ "results": results, "catalog_revision": catalog.revision })).into_response()
}

async fn load(
    State(state): State<AppState>,
    Extension(turn): Extension<Turn>,
    Json(request): Json<LoadRequest>,
) -> Response {
    let policy = policy(&turn.claims);
    let catalog = state.engine.catalog();
    let connector = catalog.find(&request.tool, Some(&policy), turn.claims.as_of.is_some());
    tracing::info!(route = LOAD_PATH, principal = %turn.claims.sub, tool = %request.tool, found = connector.is_some(), "request");
    let Some(connector) = connector else {
        return (
            StatusCode::NOT_FOUND,
            Json(json!({ "error": format!("unknown tool {}", request.tool) })),
        )
            .into_response();
    };
    Json(json!({
        "tool": connector.name,
        "description": connector.description,
        "brief": connector_brief(connector).trim_end(),
    }))
    .into_response()
}

async fn ambient(State(state): State<AppState>, Extension(turn): Extension<Turn>) -> Response {
    let policy = policy(&turn.claims);
    let catalog = state.engine.catalog();
    let snapshot = catalog.ambient(
        Some(&policy),
        turn.claims.as_of.is_some(),
        state.ambient_max_bytes,
    );
    tracing::info!(
        route = AMBIENT_PATH,
        principal = %turn.claims.sub,
        bytes = snapshot.ambient.len(),
        truncated = snapshot.truncated,
        "request"
    );
    Json(AmbientResponse {
        catalog_revision: catalog.revision.clone(),
        ambient: snapshot.ambient,
        truncated: snapshot.truncated,
    })
    .into_response()
}

impl AppState {
    /// The turn's egress clients, built once per token.
    fn egress_for(&self, turn: &Turn) -> eyre::Result<Egress> {
        let key = hex::encode(Sha256::digest(turn.raw.as_bytes()));
        let now = Instant::now();
        let mut clients = self.egress.lock().expect("egress lock");
        clients.retain(|_, (_, used)| now.duration_since(*used) < EGRESS_IDLE);
        if let Some((egress, used)) = clients.get_mut(&key) {
            *used = now;
            return Ok(egress.clone());
        }
        let authorization =
            reqwest::header::HeaderValue::from_str(&format!("Bearer {}", turn.raw))?;
        let egress = self.engine.egress_via(&self.proxy_url, authorization)?;
        clients.insert(key, (egress.clone(), now));
        Ok(egress)
    }

    /// Cache only the principal's Console permissions, keeping the last good
    /// response on refresh failure. Each call adds its own signed turn claims.
    async fn context(&self, turn: &Turn, egress: &Egress) -> Value {
        let principal = &turn.claims.sub;
        let cached = self
            .contexts
            .lock()
            .expect("context lock")
            .get(principal)
            .cloned();
        let sandbox = match cached {
            Some((fetched, sandbox)) if fetched.elapsed() < CONTEXT_TTL => sandbox,
            stale => {
                let fresh = self.fetch_permissions(egress).await;
                let sandbox = match (fresh, stale) {
                    (Ok(sandbox), _) => Ok(sandbox),
                    (Err(_), Some((_, Ok(previous)))) => Ok(previous),
                    (Err(error), _) => Err(error),
                };
                let mut contexts = self.contexts.lock().expect("context lock");
                contexts.retain(|_, (fetched, _)| fetched.elapsed() < CONTEXT_TTL * 10);
                contexts.insert(principal.clone(), (Instant::now(), sandbox.clone()));
                sandbox
            }
        };
        turn_context(sandbox, &turn.claims)
    }

    async fn fetch_permissions(&self, egress: &Egress) -> Result<Value, String> {
        let Some(console_url) = &self.console_url else {
            return Err("Console is not configured".to_owned());
        };
        let response = egress
            .http
            .get(format!(
                "{}{PERMISSIONS_PATH}",
                console_url.trim_end_matches('/')
            ))
            .timeout(CONTEXT_TIMEOUT)
            .header("Accept", "application/json")
            .send()
            .await
            .map_err(|error| {
                format!(
                    "Console permissions request failed: {}",
                    error.without_url()
                )
            })?;
        if !response.status().is_success() {
            return Err(format!(
                "Console permissions returned HTTP {}",
                response.status().as_u16()
            ));
        }
        let body: Value = response
            .json()
            .await
            .map_err(|error| format!("decoding Console permissions: {}", error.without_url()))?;
        let mut data = permissions_data(&body)?;
        // Never share turn or requester data between callers on one principal.
        if let Some(permissions) = data.as_object_mut() {
            for key in [
                "turn",
                "requester",
                "requester_principal_id",
                "thread_key",
                "execution_id",
            ] {
                permissions.remove(key);
            }
        }
        Ok(data)
    }
}

#[cfg(test)]
mod preview_tests {
    use super::*;

    #[test]
    fn parse_ambient_max_bytes_supports_override_and_safe_fallback() {
        assert_eq!(parse_ambient_max_bytes(None), DEFAULT_AMBIENT_MAX_BYTES);
        assert_eq!(parse_ambient_max_bytes(Some("")), DEFAULT_AMBIENT_MAX_BYTES);
        assert_eq!(
            parse_ambient_max_bytes(Some("   ")),
            DEFAULT_AMBIENT_MAX_BYTES
        );
        assert_eq!(
            parse_ambient_max_bytes(Some("not-a-number")),
            DEFAULT_AMBIENT_MAX_BYTES
        );
        assert_eq!(
            parse_ambient_max_bytes(Some("-10")),
            DEFAULT_AMBIENT_MAX_BYTES
        );
        assert_eq!(parse_ambient_max_bytes(Some("65536")), 65_536);
        assert_eq!(parse_ambient_max_bytes(Some(" 128000 ")), 128_000);
        assert_eq!(parse_ambient_max_bytes(Some("0")), 0);
    }

    #[tokio::test]
    async fn an_optional_preview_cannot_push_a_successful_receipt_over_the_brain_budget() {
        use centaur_codemode_protocol::wire::MAX_RESPONSE_BYTES;

        let result = crate::engine::ExecResponse {
            ok: true,
            result: Some(
                json!({"receipt":"sent once", "body": "x".repeat(crate::engine::MAX_RESULT_BYTES - 1024)}),
            ),
            error: None,
            logs: vec!["l".repeat(16 * 1024); 64],
            calls: vec![],
            ms: 8,
        };
        // Each field fits its individual budget, but base64 expansion puts the reply over the wire limit.
        let preview = STANDARD.encode(vec![0; crate::files::MAX_REALM_READ_BYTES]);
        let reply = cell_reply(result, Some(preview));
        let body = axum::body::to_bytes(reply.into_body(), MAX_RESPONSE_BYTES)
            .await
            .unwrap();
        let value: Value = serde_json::from_slice(&body).unwrap();
        assert_eq!(value["result"]["receipt"], "sent once");
        assert!(value.get("preview").is_none());
    }
}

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
        AMBIENT_PATH, AmbientResponse, AttachSpec, AttachedFile, EXEC_PATH, EXEC_V2_PATH,
        ExecRequest as WireExec, IMAGE_EXEC_PATH, ImageCell, LOAD_PATH, LoadRequest,
        MAX_ATTACHMENTS, MAX_RESPONSE_BYTES, SEARCH_PATH, SearchRequest,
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
        .route(
            EXEC_V2_PATH,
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
    run_cell(state, turn, headers, request, None, None, None).await
}

async fn image_exec(
    State(state): State<AppState>,
    Extension(turn): Extension<Turn>,
    headers: HeaderMap,
    uri: axum::http::Uri,
    Json(request): Json<ImageCell>,
) -> Response {
    if turn.claims.as_of.is_some() {
        return (
            StatusCode::FORBIDDEN,
            Json(json!({"error":"Images and reply files are unavailable in cutoff sessions."})),
        )
            .into_response();
    }
    if uri.path() != EXEC_V2_PATH && request.attach.is_some() {
        return StatusCode::BAD_REQUEST.into_response();
    }
    run_cell(
        state,
        turn,
        headers,
        request.cell,
        request.generated_png,
        request.preview_image,
        request.attach,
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
    attach: Option<Vec<AttachSpec>>,
) -> Response {
    let started = Instant::now();
    let Ok(_permit) = state.permits.clone().try_acquire_owned() else {
        tracing::warn!(route = EXEC_PATH, "busy");
        return busy();
    };
    let mut egress = match state.egress_for(&turn) {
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
    // Egress is a per-call clone. Root and child cells share a token
    // and cached HTTP clients, but never inherit each other's attribution.
    egress.root_session = request.root_session;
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
            egress: Some(egress.clone()),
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
    let attached = match attach {
        Some(specs) if response.ok => Some(read_attachments(&files, specs).await),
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
    let console_host = state
        .console_url
        .as_deref()
        .and_then(|u| reqwest::Url::parse(u).ok())
        .and_then(|u| u.host_str().map(|h| h.to_ascii_lowercase()));
    // Classify with the token's hosts first; only re-resolve private_hosts from
    // Console when the cell made calls that look shared or that a person's
    // access could have served, so other cells avoid an extra Console round trip
    // while mid-turn account connections still fail closed.
    let classify = |fresh: Option<&Result<ConsoleHosts, String>>| {
        let console = console_host.as_deref();
        (
            classify_trace_scope(&turn.claims, &response, console, fresh),
            used_personal_access(&turn.claims, &response, console, fresh),
        )
    };
    let (mut trace_scope, mut personal_access) = classify(None);
    if !response.calls.is_empty()
        && (trace_scope == "shared" || response.calls.iter().any(can_be_personal))
        && turn.claims.requester.is_some()
        && state.console_url.is_some()
        && turn.claims.private_hosts.is_some()
    {
        let fresh_private_hosts = state.fetch_private_hosts(&egress).await;
        (trace_scope, personal_access) = classify(Some(&fresh_private_hosts));
    }
    cell_reply(response, preview, attached, trace_scope, personal_access)
}

fn host_matches(host: &str, pattern: &str) -> bool {
    let pattern = pattern.trim().to_ascii_lowercase();
    if pattern == "*" {
        return true;
    }
    if let Some(suffix) = pattern.strip_prefix("*.") {
        return host == suffix
            || (host.len() > suffix.len()
                && host.ends_with(suffix)
                && host.as_bytes()[host.len() - suffix.len() - 1] == b'.');
    }
    host == pattern
}

fn is_potentially_personal_tool(tool: &str) -> bool {
    const PREFIXES: [&str; 15] = [
        "gmail.",
        "google_calendar.",
        "google_contacts.",
        "google_drive.",
        "google_docs.",
        "google_sheets.",
        "google_slides.",
        "fineas_gsuite.",
        "fineas_compliance_",
        "fineas_persona.",
        "fineas_console.",
        "fineas_schedules.",
        "fineas_reminders.",
        "fineas_work_items.",
        "fineas_slack.request_private_reply",
    ];
    PREFIXES.iter().any(|prefix| tool.starts_with(prefix))
}

/// The hosts that Console says a turn's private credentials reach.
struct ConsoleHosts {
    private: Vec<String>,
    /// Those that the requester's own credentials reach. An older Console does
    /// not say.
    requester: Option<Vec<String>>,
}

/// Authoritative trace scope for a finished Code Mode cell: `"shared"` only
/// when the turn token explicitly lists `private_hosts` without `"*"`, the
/// post-cell host re-check matches (when a requester is present), and no call
/// touched a personal/requester connector, Console host, private host,
/// unknown redirect chain, or remained unfinished/request-free with private
/// hosts present.
fn classify_trace_scope(
    claims: &TurnClaims,
    response: &crate::engine::ExecResponse,
    console_host: Option<&str>,
    fresh: Option<&Result<ConsoleHosts, String>>,
) -> &'static str {
    let Some(private_hosts) = known_private_hosts(claims, fresh) else {
        return "private";
    };
    let private = response.calls.iter().any(|call| {
        is_potentially_personal_tool(&call.tool)
            || (!private_hosts.is_empty() && (call.unfinished || call.requests.is_empty()))
            || reached(call, private_hosts, console_host)
    });
    if private { "private" } else { "shared" }
}

/// Whether the cell could have used the access of the person its token names.
/// Unlike the trace scope, this ignores what a connector is called, the room's
/// own credentials, and calls that cannot carry that access.
fn used_personal_access(
    claims: &TurnClaims,
    response: &crate::engine::ExecResponse,
    console_host: Option<&str>,
    fresh: Option<&Result<ConsoleHosts, String>>,
) -> bool {
    let mut calls = response
        .calls
        .iter()
        .filter(|call| can_be_personal(call))
        .peekable();
    if calls.peek().is_none() {
        return false;
    }
    let Some(private_hosts) = known_private_hosts(claims, fresh) else {
        return true;
    };
    let requester_hosts = fresh
        .and_then(|fresh| fresh.as_ref().ok()?.requester.as_deref())
        .unwrap_or(private_hosts);
    calls.any(|call| {
        (!private_hosts.is_empty() && call.unfinished)
            || reached(call, requester_hosts, console_host)
    })
}

/// The hand's tokens name no person, and a call that sent nothing used nothing.
fn can_be_personal(call: &crate::engine::CallRecord) -> bool {
    !call.tool.starts_with("hand.") && (call.unfinished || !call.requests.is_empty())
}

/// The turn's private hosts, unless they are unknown or have changed since.
fn known_private_hosts<'a>(
    claims: &'a TurnClaims,
    fresh: Option<&Result<ConsoleHosts, String>>,
) -> Option<&'a [String]> {
    let hosts = claims.private_hosts.as_deref()?;
    let changed =
        fresh.is_some_and(|fresh| !fresh.as_ref().is_ok_and(|fresh| fresh.private == hosts));
    (!changed && !hosts.iter().any(|host| host.trim() == "*")).then_some(hosts)
}

/// Whether a call reached one of `hosts` or Console, or could have.
fn reached(call: &crate::engine::CallRecord, hosts: &[String], console_host: Option<&str>) -> bool {
    call.requests.iter().any(|req| {
        let urls = match req.contacted_urls.as_slice() {
            [] => std::slice::from_ref(&req.url),
            urls => urls,
        };
        req.redirect_unknown
            || urls.iter().any(|raw_url| {
                let url = reqwest::Url::parse(raw_url).ok();
                let Some(host) = url.as_ref().and_then(reqwest::Url::host_str) else {
                    return true;
                };
                let host = host.to_ascii_lowercase();
                console_host.is_some_and(|console| host == console)
                    || hosts.iter().any(|pattern| host_matches(&host, pattern))
            })
    })
}

const TOO_LARGE: &str = "Reply attachments exceed the 24 MiB cell response budget.";

fn sniff(name: &str, data: &[u8]) -> &'static str {
    if data.starts_with(b"\x89PNG\r\n\x1a\n") {
        return "image/png";
    }
    if data.starts_with(b"\xff\xd8\xff") {
        return "image/jpeg";
    }
    if data.starts_with(b"GIF87a") || data.starts_with(b"GIF89a") {
        return "image/gif";
    }
    if data.starts_with(b"RIFF") && data.get(8..12) == Some(b"WEBP") {
        return "image/webp";
    }
    if data.starts_with(b"%PDF-") {
        return "application/pdf";
    }
    if data.get(4..8) == Some(b"ftyp") && data.len() >= 12 {
        return "video/mp4";
    }
    if name.to_ascii_lowercase().ends_with(".svg")
        || data.windows(4).any(|s| s.eq_ignore_ascii_case(b"<svg"))
    {
        return "image/svg+xml";
    }
    let ext = name
        .rsplit_once('.')
        .map(|(_, e)| e.to_ascii_lowercase())
        .unwrap_or_default();
    if !data.contains(&0) && std::str::from_utf8(data).is_ok() {
        return match ext.as_str() {
            "csv" => "text/csv",
            "json" if serde_json::from_slice::<&serde_json::value::RawValue>(data).is_ok() => {
                "application/json"
            }
            _ => "text/plain",
        };
    }
    "application/octet-stream"
}

async fn read_attachments(
    files: &Files,
    specs: Vec<AttachSpec>,
) -> Result<Vec<AttachedFile>, String> {
    if specs.len() > MAX_ATTACHMENTS {
        return Err(format!("Attach at most {MAX_ATTACHMENTS} files per cell."));
    }
    let mut remaining = MAX_RESPONSE_BYTES;
    let mut out = Vec::new();
    for spec in specs {
        let mut name: String = spec
            .path
            .rsplit(['/', '\\'])
            .next()
            .unwrap_or_default()
            .chars()
            .filter(|c| !c.is_control())
            .collect();
        if name.trim().is_empty() {
            name = "attachment".into();
        }
        let (_, data) = files.read(&spec.path).await.map_err(|_| {
            format!("Cannot attach {name}. Check the cell path and file read limit.")
        })?;
        remaining = remaining
            .checked_sub(data.len().div_ceil(3) * 4)
            .ok_or(TOO_LARGE)?;
        out.push(AttachedFile {
            mimetype: sniff(&name, &data).into(),
            name,
            size: data.len() as u64,
            alt: spec.alt,
            sha256: hex::encode(Sha256::digest(&data)),
            data_base64: STANDARD.encode(data),
        });
    }
    Ok(out)
}

fn cell_reply(
    response: crate::engine::ExecResponse,
    preview: Option<String>,
    attached: Option<Result<Vec<AttachedFile>, String>>,
    trace_scope: &'static str,
    personal_access: bool,
) -> Response {
    use axum::body::HttpBody;
    #[derive(serde::Serialize)]
    struct Reply {
        #[serde(flatten)]
        response: crate::engine::ExecResponse,
        trace_scope: &'static str,
        personal_access: bool,
        #[serde(skip_serializing_if = "Option::is_none")]
        preview: Option<String>,
        #[serde(skip_serializing_if = "Option::is_none")]
        attached: Option<Vec<AttachedFile>>,
        #[serde(skip_serializing_if = "Option::is_none")]
        attach_error: Option<String>,
    }
    let (attached, attach_error) = match attached {
        Some(Ok(files)) => (Some(files), None),
        Some(Err(error)) => (None, Some(error)),
        None => (None, None),
    };
    let mut reply = Reply {
        response,
        trace_scope,
        personal_access,
        preview,
        attached,
        attach_error,
    };
    // Measure the actual JSON, including receipts and base64. Drop the optional
    // preview first, then reject the whole attachment set without losing actions.
    while reply.preview.is_some() || reply.attached.is_some() {
        let encoded = Json(&reply).into_response();
        if encoded
            .body()
            .size_hint()
            .upper()
            .is_some_and(|n| n <= MAX_RESPONSE_BYTES as u64)
        {
            return encoded;
        }
        if reply.preview.take().is_none() {
            reply.attached = None;
            reply.attach_error = Some(TOO_LARGE.into());
        }
    }
    Json(reply).into_response()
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
                "private_hosts",
                "requester_hosts",
            ] {
                permissions.remove(key);
            }
        }
        Ok(data)
    }

    /// Uncached live lookup of `private_hosts` from Console's sandbox
    /// permissions endpoint after a cell finishes.
    async fn fetch_private_hosts(&self, egress: &Egress) -> Result<ConsoleHosts, String> {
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
                    "Console private_hosts refresh failed: {}",
                    error.without_url()
                )
            })?;
        if !response.status().is_success() {
            return Err(format!(
                "Console private_hosts refresh returned HTTP {}",
                response.status().as_u16()
            ));
        }
        let body: Value = response
            .json()
            .await
            .map_err(|error| format!("decoding Console permissions: {}", error.without_url()))?;
        let data = permissions_data(&body)?;
        let hosts = |key: &str| -> Result<Option<Vec<String>>, String> {
            let list = data.get(key).cloned();
            list.map(serde_json::from_value)
                .transpose()
                .map_err(|_| format!("Console {key} is not a list of hosts"))
        };
        Ok(ConsoleHosts {
            private: hosts("private_hosts")?.ok_or("Console permissions omitted private_hosts")?,
            requester: hosts("requester_hosts")?,
        })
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
    async fn attachments_use_scratch_bytes_and_fail_as_a_set() {
        let scratch = tempfile::tempdir().unwrap();
        let files = Files::new_ephemeral(scratch.path(), None).unwrap();
        let spec = |p: &str| AttachSpec {
            path: p.into(),
            alt: Some("notes".into()),
        };
        files.write("dir/name\n.png", b"abc").await.unwrap();
        let f = read_attachments(&files, vec![spec("dir/name\n.png")])
            .await
            .unwrap()
            .pop()
            .unwrap();
        assert_eq!(f.name, "name.png");
        assert_eq!(f.mimetype, "text/plain");
        assert_eq!(f.data_base64, "YWJj");
        assert_eq!(
            f.sha256,
            "ba7816bf8f01cfea414140de5dae2223b00361a396177a9cb410ff61f20015ad"
        );
        assert!(
            read_attachments(&files, vec![spec("dir/name\n.png"), spec("../missing")])
                .await
                .is_err()
        );
        assert_eq!(sniff("bad.png", b"<svg>"), "image/svg+xml");
        assert_eq!(sniff("x", b"\x89PNG\r\n\x1a\n"), "image/png");
        assert_eq!(sniff("x.jpg", b"\xff\xff"), "application/octet-stream");
        assert_eq!(sniff("x", b"%PDF-1.4"), "application/pdf");
        for (head, mime) in [
            (&b"\x89PNG\r\n\x1a\n"[..], "image/png"),
            (b"\xff\xd8\xff", "image/jpeg"),
            (b"GIF89a", "image/gif"),
            (b"RIFF\0\0\0\0WEBP", "image/webp"),
            (b"%PDF-1.4", "application/pdf"),
            (b"\0\0\0\x18ftypmp42", "video/mp4"),
        ] {
            assert_eq!(sniff("x", &[head, b"<svg>"].concat()), mime);
        }
    }

    #[tokio::test]
    async fn over_budget_attachments_keep_the_action_receipt() {
        let response = crate::engine::ExecResponse {
            ok: true,
            result: Some(json!({"receipt":"sent"})),
            error: None,
            logs: vec![],
            calls: vec![],
            ms: 1,
        };
        let file = AttachedFile {
            name: "x".into(),
            mimetype: "text/plain".into(),
            size: 0,
            sha256: "test".into(),
            alt: None,
            data_base64: "x".repeat(MAX_RESPONSE_BYTES),
        };
        let reply = cell_reply(response, None, Some(Ok(vec![file])), "shared", false);
        let bytes = axum::body::to_bytes(reply.into_body(), MAX_RESPONSE_BYTES)
            .await
            .unwrap();
        let value: Value = serde_json::from_slice(&bytes).unwrap();
        assert_eq!(value["result"]["receipt"], "sent");
        assert!(value.get("attached").is_none());
        assert_eq!(value["attach_error"], TOO_LARGE);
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
        let reply = cell_reply(result, Some(preview), None, "shared", false);
        let body = axum::body::to_bytes(reply.into_body(), MAX_RESPONSE_BYTES)
            .await
            .unwrap();
        let value: Value = serde_json::from_slice(&body).unwrap();
        assert_eq!(value["result"]["receipt"], "sent once");
        assert!(value.get("preview").is_none());
    }

    #[test]
    fn classify_trace_scope_fails_closed_and_separates_private_hosts() {
        let claims = |private_hosts: Option<Vec<&str>>| TurnClaims {
            iss: "centaur-api-server".into(),
            aud: "centaur-codemode".into(),
            sub: "prn_channel".into(),
            fallback_principal: None,
            requester: Some("prn_user".into()),
            thread_key: "slack:C1:1".into(),
            execution_id: "exe_1".into(),
            tools: Policy::default(),
            as_of: None,
            private_hosts: private_hosts
                .map(|hosts| hosts.into_iter().map(str::to_owned).collect()),
            iat: 0,
            exp: 600,
        };
        let resp_with = |tool: &str, urls: &[&str], unfinished: bool, redirect_unknown: bool| {
            crate::engine::ExecResponse {
                ok: true,
                result: Some(json!({})),
                error: None,
                logs: vec![],
                calls: vec![crate::engine::CallRecord {
                    tool: tool.into(),
                    ok: !unfinished,
                    error: unfinished.then(|| "unfinished".into()),
                    ms: 5,
                    requests: urls
                        .iter()
                        .map(|u| crate::engine::RequestRecord {
                            method: "GET".into(),
                            url: (*u).into(),
                            status: Some(200),
                            error: None,
                            ms: 5,
                            contacted_urls: vec![(*u).into()],
                            redirect_unknown,
                        })
                        .collect(),
                    files: vec![],
                    unfinished,
                }],
                ms: 5,
            }
        };
        let resp = |tool: &str, urls: &[&str]| resp_with(tool, urls, false, false);
        let fresh = |private: &[&str], requester: Option<&[&str]>| {
            let list = |hosts: &[&str]| hosts.iter().map(|host| (*host).to_owned()).collect();
            Ok(ConsoleHosts {
                private: list(private),
                requester: requester.map(list),
            })
        };
        // Missing or wildcard private_hosts always fail closed.
        assert_eq!(
            classify_trace_scope(
                &claims(None),
                &resp("github.list", &["https://api.github.com/a"]),
                None,
                None,
            ),
            "private"
        );
        assert_eq!(
            classify_trace_scope(
                &claims(Some(vec!["*"])),
                &resp("github.list", &["https://api.github.com/a"]),
                None,
                None,
            ),
            "private"
        );
        // Empty private_hosts proves shared-only turn for shared connectors.
        assert_eq!(
            classify_trace_scope(
                &claims(Some(vec![])),
                &resp("github.list", &["https://api.github.com/a"]),
                Some("console.internal"),
                Some(&fresh(&[], None)),
            ),
            "shared"
        );
        // Personal/requester-identity connectors and Console host are private EVEN when private_hosts is empty.
        assert_eq!(
            classify_trace_scope(
                &claims(Some(vec![])),
                &resp("gmail.list_drafts", &["https://gmail.googleapis.com/v1"]),
                Some("console.internal"),
                Some(&fresh(&[], None)),
            ),
            "private"
        );
        assert_eq!(
            classify_trace_scope(
                &claims(Some(vec![])),
                &resp(
                    "fineas_console.list_scheduled_tasks",
                    &["https://console.internal/api/v1/sandbox/scheduled_tasks"]
                ),
                Some("console.internal"),
                Some(&fresh(&[], None)),
            ),
            "private"
        );
        assert_eq!(
            classify_trace_scope(
                &claims(Some(vec![])),
                &resp(
                    "fetch.get",
                    &["https://console.internal/api/v1/sandbox/scheduled_tasks"]
                ),
                Some("console.internal"),
                Some(&fresh(&[], None)),
            ),
            "private"
        );
        // Mid-turn newly connected account changes fresh_private_hosts -> fails closed.
        assert_eq!(
            classify_trace_scope(
                &claims(Some(vec![])),
                &resp("fetch.get", &["https://api.example.com/v1"]),
                Some("console.internal"),
                Some(&fresh(&["gmail.googleapis.com"], None)),
            ),
            "private"
        );
        assert_eq!(
            classify_trace_scope(
                &claims(Some(vec![])),
                &resp("fetch.get", &["https://api.example.com/v1"]),
                Some("console.internal"),
                Some(&Err("refresh failed".into())),
            ),
            "private"
        );
        // Mixed Slack channel turn: shared call stays shared, private host flips private.
        let mixed = claims(Some(vec!["gmail.mtls.googleapis.com"]));
        assert_eq!(
            classify_trace_scope(
                &mixed,
                &resp("github.list", &["https://api.github.com/a"]),
                None,
                None,
            ),
            "shared"
        );
        assert_eq!(
            classify_trace_scope(
                &mixed,
                &resp(
                    "fetch.get",
                    &["https://gmail.mtls.googleapis.com/gmail/v1/users/me/drafts"]
                ),
                None,
                None,
            ),
            "private"
        );
        // Redirect chain: shared hop redirecting to private host is private; unknown chain is private.
        assert_eq!(
            classify_trace_scope(
                &mixed,
                &resp(
                    "fetch.get",
                    &[
                        "https://shared.example.com/hop",
                        "https://gmail.mtls.googleapis.com/mail"
                    ]
                ),
                None,
                None,
            ),
            "private"
        );
        assert_eq!(
            classify_trace_scope(
                &mixed,
                &resp_with(
                    "fetch.get",
                    &["https://shared.example.com/hop"],
                    false,
                    true
                ),
                None,
                None,
            ),
            "private"
        );
        // Unfinished call or call with no recorded request is private when private_hosts is non-empty.
        assert_eq!(
            classify_trace_scope(
                &mixed,
                &resp_with("fetch.get", &["https://api.github.com/a"], true, false),
                None,
                None,
            ),
            "private"
        );
        assert_eq!(
            classify_trace_scope(&mixed, &resp("custom.helper", &[]), None, None),
            "private"
        );
        // Defense in depth: personal connector failing before any HTTP request is still private.
        assert_eq!(
            classify_trace_scope(&mixed, &resp("gmail.list_drafts", &[]), None, None),
            "private"
        );
        // Wildcard suffix and unparseable URLs fail closed.
        assert_eq!(
            classify_trace_scope(
                &claims(Some(vec!["*.googleapis.com"])),
                &resp("fetch.get", &["https://gmail.mtls.googleapis.com/v1"]),
                None,
                None,
            ),
            "private"
        );
        assert_eq!(
            classify_trace_scope(&mixed, &resp("fetch.get", &["not a url"]), None, None),
            "private"
        );

        // Whoever joins the turn asks something else: was the person's own access
        // used? The trace scope stays as it was.
        let (drive, github) = ("https://www.googleapis.com/a", "https://api.github.com/a");
        let gmail = "https://gmail.mtls.googleapis.com/gmail/v1";
        let attio = "https://api.attio.com/v2";
        let scheduled = "https://console.internal/api/v1/sandbox/scheduled_tasks";
        let console = Some("console.internal");
        // The room reaches Attio. Ada reaches Gmail.
        let both = claims(Some(vec!["api.attio.com", "gmail.mtls.googleapis.com"]));
        let hosts = ["api.attio.com", "gmail.mtls.googleapis.com"];
        let hers = fresh(&hosts, Some(&["gmail.mtls.googleapis.com"]));
        let nobodys = fresh(&hosts, Some(&[]));
        let everyones = fresh(&hosts, Some(&hosts));
        let old_console = fresh(&hosts, None);
        let connected = fresh(&["api.attio.com"], Some(&[]));
        let down = Err("down".to_owned());
        for (response, fresh, personal, scope) in [
            // The room's own credentials, unless she can use the same host herself.
            (resp("attio.list", &[attio]), &hers, false, "private"),
            (resp("attio.list", &[attio]), &nobodys, false, "private"),
            (resp("attio.list", &[attio]), &everyones, true, "private"),
            (resp("attio.list", &[attio]), &old_console, true, "private"),
            (resp("fetch.get", &[gmail]), &hers, true, "private"),
            (
                resp("google_drive.search", &[drive]),
                &hers,
                false,
                "private",
            ),
            (resp("github.list", &[github]), &hers, false, "shared"),
            (resp("fetch.get", &[scheduled]), &hers, true, "private"),
            // Nothing was sent, or only by the hand, whose tokens name no person.
            (resp("custom.helper", &[]), &hers, false, "private"),
            (resp("hand.exec", &[]), &hers, false, "private"),
            (resp("hand.exec", &[]), &down, false, "private"),
            (
                resp_with("custom.helper", &[], true, false),
                &hers,
                true,
                "private",
            ),
            (
                resp_with("fetch.get", &[drive], false, true),
                &hers,
                true,
                "private",
            ),
            // An account connected or removed during the turn, or no answer.
            (
                resp("google_drive.search", &[drive]),
                &connected,
                true,
                "private",
            ),
            (
                resp("google_drive.search", &[drive]),
                &down,
                true,
                "private",
            ),
        ] {
            let tool = &response.calls[0].tool;
            let fresh = Some(fresh);
            assert_eq!(
                used_personal_access(&both, &response, console, fresh),
                personal,
                "{tool}"
            );
            assert_eq!(
                classify_trace_scope(&both, &response, console, fresh),
                scope,
                "{tool}"
            );
        }
        for unknown in [claims(None), claims(Some(vec!["*"]))] {
            let sent = resp("github.list", &[github]);
            assert!(used_personal_access(&unknown, &sent, console, None));
        }
    }
}

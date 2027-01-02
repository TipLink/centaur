//! The HTTP API api-rs calls for `nanocode` threads.

use std::{convert::Infallible, time::Duration};

use axum::{
    Json, Router,
    extract::{DefaultBodyLimit, Path, Query, Request, State},
    http::{HeaderMap, StatusCode, header::AUTHORIZATION},
    middleware::{self, Next},
    response::{
        IntoResponse, Response,
        sse::{Event, KeepAlive, Sse},
    },
    routing::{get, post},
};
use centaur_codemode_protocol::token::{TurnClaims, TurnTokenVerifier, bearer};
use centaur_session_core::{
    AppChat, ThreadKey,
    dispatch::{Dispatch, DispatchRequest, Mode},
};
use serde::Deserialize;
use serde_json::{Value, json};
use tokio::sync::{mpsc, oneshot};
use tracing::warn;

use crate::{
    codemode::{HandsToken, TurnToken},
    projector::{Entry, Projector, StreamEvent},
    sessions::SessionIds,
    worker::{Command, Page, PageCursor, ThreadError, ThreadRef},
};

/// Re-read the log at least this often, in case a wake-up was missed.
pub(crate) const TAIL_POLL: Duration = Duration::from_secs(5);
/// Maximum turn submission body size (allows inline base64 image attachments).
const MAX_TURN_BODY_BYTES: usize = 32 * 1024 * 1024;

#[derive(Clone)]
pub struct AppState {
    pub allowed: crate::worker::AllowedBackends,
    pub code_mode: std::sync::Arc<crate::codemode::CodeMode>,
    pub commands: mpsc::UnboundedSender<Command>,
    pub sessions: SessionIds,
    pub allowed_slack_channels: Option<String>,
    /// Verifies submitted Code Mode turn tokens.
    pub verifier: TurnTokenVerifier,
    /// Verifies submitted hands tokens.
    pub hands_verifier: TurnTokenVerifier,
}

impl AppState {
    /// Read the durable pin before contacting the executor, including on a
    /// cold process. Concurrent first submits converge on the single winner
    /// returned by [`SessionIds::pin`].
    async fn thread(
        &self,
        thread_key: String,
        submit: Option<(Option<&str>, Option<&TurnToken>, Option<&str>)>,
    ) -> Result<ThreadRef, Box<Response>> {
        let mut resolved = self.sessions.resolve(&thread_key).await;
        if let Ok(thread) = &resolved
            && thread.system_prompt.is_none()
            && let Some((system_prompt, token, traceparent)) = submit
        {
            let ambient = match token {
                Some(token) => self.code_mode.ambient(token, traceparent).await,
                None => None,
            };
            let prompt = crate::prompt::snapshot(system_prompt, ambient);
            resolved = self.sessions.pin(&thread_key, prompt.as_deref()).await;
        }
        match resolved {
            Ok(resolved) => Ok(ThreadRef {
                key: thread_key,
                session_id: resolved.session_id,
                system_prompt: resolved.system_prompt,
            }),
            Err(failure) => {
                warn!(%failure, "cannot resolve the thread's session");
                Err(Box::new(error(
                    StatusCode::SERVICE_UNAVAILABLE,
                    "cannot resolve the thread's session",
                )))
            }
        }
    }
}

pub fn router(state: AppState) -> Router {
    let threads = Router::new()
        .route("/v1/threads/{thread_key}", get(status))
        .route(
            "/v1/threads/{thread_key}/turns",
            post(submit).layer(DefaultBodyLimit::max(MAX_TURN_BODY_BYTES)),
        )
        .route(
            "/v1/threads/{thread_key}/dispatch",
            get(dispatch_modes).post(dispatch),
        )
        .route("/v1/threads/{thread_key}/interrupt", post(interrupt))
        .route("/v1/threads/{thread_key}/events", get(events))
        .route(
            "/v1/threads/{thread_key}/account-approvals",
            post(account_approvals),
        )
        .route("/v1/threads/{thread_key}/user-input", get(list_questions))
        .route(
            "/v1/threads/{thread_key}/user-input/{request_id}",
            get(get_question),
        )
        .route(
            "/v1/threads/{thread_key}/user-input/{request_id}/answers",
            post(answer_question),
        )
        // Before any body is read or stream task spawned: every thread route
        // requires a valid api-rs bearer token scoped to this thread.
        .route_layer(middleware::from_fn_with_state(state.clone(), require_auth));
    Router::new()
        .route("/healthz", get(|| async { "ok" }))
        .merge(threads)
        .with_state(state)
}

#[derive(Deserialize)]
struct ThreadPath {
    thread_key: String,
}

async fn require_auth(
    State(state): State<AppState>,
    Path(ThreadPath { thread_key }): Path<ThreadPath>,
    request: Request,
    next: Next,
) -> Response {
    let Some(token) = request
        .headers()
        .get(AUTHORIZATION)
        .and_then(|value| value.to_str().ok())
        .and_then(bearer)
    else {
        return error(StatusCode::UNAUTHORIZED, "missing bearer token");
    };
    if let Err(failure) = state.verifier.verify_brain_request(token, &thread_key) {
        warn!(thread_key, %failure, "refused brain thread request");
        return error(StatusCode::UNAUTHORIZED, "invalid or expired bearer token");
    }
    if let Some(channels) = &state.allowed_slack_channels
        && !in_allowed_scope(&thread_key, channels)
    {
        return error(
            StatusCode::FORBIDDEN,
            "thread outside the allowed Slack channels, API clients or workflows",
        );
    }
    next.run(request).await
}

fn in_allowed_scope(thread_key: &str, entries: &str) -> bool {
    in_slack_channel(thread_key, entries)
        || entries.split(',').any(|entry| {
            in_api_client_namespace(thread_key, entry.trim())
                || is_workflow_agent_thread(thread_key, entry.trim())
        })
}

/// Whether `entry` is `wf:<workflow_name>` and `thread_key` is the
/// `wf:<task>:agent:<workflow_name>` key core generates for that workflow.
fn is_workflow_agent_thread(thread_key: &str, entry: &str) -> bool {
    let Some(name) = entry.strip_prefix("wf:") else {
        return false;
    };
    !name.is_empty()
        && !name.contains(':')
        && thread_key
            .strip_prefix("wf:")
            .and_then(|rest| rest.split_once(":agent:"))
            .is_some_and(|(task, workflow)| {
                task.len() == 32
                    && task.bytes().all(|byte| byte.is_ascii_hexdigit())
                    && workflow == name
            })
}

/// Whether `entry` is one whole `api:<client_id>:` prefix that owns `thread_key`.
fn in_api_client_namespace(thread_key: &str, entry: &str) -> bool {
    entry
        .strip_prefix("api:")
        .and_then(|rest| rest.strip_suffix(':'))
        .is_some_and(|client_id| !client_id.is_empty() && !client_id.contains(':'))
        && thread_key
            .strip_prefix(entry)
            .is_some_and(|slug| !slug.is_empty())
}

fn in_slack_channel(thread_key: &str, channels: &str) -> bool {
    matches!(
        centaur_session_core::ThreadKey::parse(thread_key).ok().and_then(|key| key.chat_destination()),
        Some(centaur_session_core::ChatDestination::Slack { channel_id, .. }) if channels.split(',').any(|id| id.trim() == channel_id && !channel_id.is_empty())
    )
}

#[derive(Deserialize)]
struct SubmitRequest {
    #[serde(default)]
    supports_user_input: bool,
    requester_user_id: Option<String>,
    request_id: String,
    input_line: Value,
    #[serde(default)]
    steer: bool,
    /// Only for steers. A new turn takes its requester from the signed token.
    requester: Option<String>,
    /// The turn's Code Mode token, minted by api-rs. It is kept per thread,
    /// not in the nanocode submission: api-rs mints a fresh one on every
    /// retry of a request, which must not look like a different turn.
    #[serde(default)]
    tool_token: Option<String>,
    /// Optional alternate Code Mode token minted for a named bot's own
    /// principal on 1:1 Slack DMs, so `centaur_execute` can opt into bot
    /// credentials when the user's personal credentials conflict.
    #[serde(default)]
    bot_tool_token: Option<String>,
    /// The turn's hands token, a separate token for the lease API. The brain
    /// verifies it with the hands audience before storing it, so only a token
    /// minted for this thread and principal can authorize a hand.
    #[serde(default)]
    hands_token: Option<String>,
    /// The deployment's custom system prompt, from the Console; absent or
    /// blank when it has none. The thread's first turn pins it for life.
    #[serde(default)]
    system_prompt: Option<String>,
    /// Caller-supplied execution metadata for telemetry attribution.
    #[serde(default)]
    metadata: Option<Value>,
    /// Optional wall-clock duration budget for this turn, in milliseconds.
    #[serde(default)]
    max_duration_ms: Option<u64>,
}

async fn dispatch_modes(State(state): State<AppState>) -> Json<Vec<Mode>> {
    Json(state.allowed.dispatch_modes())
}

async fn dispatch(
    State(state): State<AppState>,
    Path(key): Path<String>,
    Json(request): Json<DispatchRequest>,
) -> Response {
    if !in_api_client_namespace(&key, &format!("api:{}:", request.client_id))
        || !matches!(key.split(':').nth(2), Some("p" | "s"))
    {
        return StatusCode::FORBIDDEN.into_response();
    }
    if !request.command.valid() || request.request_id.trim().is_empty() {
        return error(StatusCode::BAD_REQUEST, "incomplete dispatch");
    }
    let token = verified_token(&state, &key, request.tool_token.as_deref());
    let pin = if let Dispatch::Start { mode, .. } = &request.command {
        if !state.allowed.dispatch_modes().contains(mode)
            || token
                .as_ref()
                .is_some_and(|t| t.as_of.is_some() || t.requester.is_some())
        {
            return StatusCode::FORBIDDEN.into_response();
        }
        Some((request.system_prompt.as_deref(), token.as_ref(), None))
    } else {
        None
    };
    let thread = match state.thread(key, pin).await {
        Ok(thread) => thread,
        Err(response) => return *response,
    };
    match ask(&state, |reply| Command::Dispatch {
        thread,
        client_id: request.client_id,
        request_id: request.request_id,
        command: request.command,
        reply,
    })
    .await
    {
        Some(Ok(receipt)) => Json(receipt).into_response(),
        Some(Err(error)) => error.into_response(),
        None => unavailable(),
    }
}

async fn submit(
    State(state): State<AppState>,
    Path(thread_key): Path<String>,
    headers: HeaderMap,
    Json(mut request): Json<SubmitRequest>,
) -> Response {
    if request.request_id.trim().is_empty() {
        return error(StatusCode::BAD_REQUEST, "request_id is required");
    }
    let traceparent = headers
        .get("traceparent")
        .and_then(|value| value.to_str().ok())
        .map(str::to_owned);
    // Checked before anything is stored, so a rejected request leaves no
    // trace on the thread.
    let line = match serde_json::to_string(&request.input_line) {
        Ok(line) => line,
        Err(failure) => return error(StatusCode::BAD_REQUEST, &failure.to_string()),
    };
    match crate::blocks::parse(&line) {
        Ok(crate::blocks::Input::User(turn)) => {
            if let Some(model) = turn
                .model
                .as_deref()
                .and_then(|raw| crate::worker::parse_model(raw).ok())
                && let Err(message) = state.allowed.check(&model)
            {
                return error(StatusCode::FORBIDDEN, message);
            }
        }
        Ok(_) => return error(StatusCode::BAD_REQUEST, "input_line must be a user line"),
        Err(failure) => return error(StatusCode::BAD_REQUEST, &failure),
    }
    let tool_token = verified_token(&state, &thread_key, request.tool_token.as_deref());
    let bot_tool_token = verified_token(&state, &thread_key, request.bot_tool_token.as_deref());
    let hands_token = if tool_token
        .as_ref()
        .and_then(|token| token.as_of.as_deref())
        .is_some()
    {
        None
    } else {
        verified_hands_token(&state, &thread_key, request.hands_token.as_deref())
    };
    // A new turn runs without a token that does not verify. A steer is refused,
    // because it would silently lose access if it had to run on its own.
    let dropped = [
        (&request.tool_token, tool_token.is_none()),
        (&request.bot_tool_token, bot_tool_token.is_none()),
        (&request.hands_token, hands_token.is_none()),
    ]
    .into_iter()
    .any(|(raw, missing)| missing && raw.as_deref().is_some_and(|raw| !raw.trim().is_empty()));
    if request.steer && dropped {
        return error(StatusCode::CONFLICT, "steer token is not valid");
    }
    if ThreadKey::parse(&thread_key).is_ok_and(|key| key.is_shared_room())
        && (bot_tool_token.is_some()
            || (dropped
                && request
                    .metadata
                    .as_ref()
                    .is_some_and(|m| m.get("account_approver").is_some())))
    {
        return error(StatusCode::BAD_REQUEST, "invalid room access");
    }
    // Taken out of the metadata here, so nothing stores or replays them.
    let running_tokens = request
        .metadata
        .as_mut()
        .and_then(Value::as_object_mut)
        .and_then(|metadata| metadata.remove("running_turn_tokens"))
        .filter(|_| request.steer)
        .and_then(|tokens| {
            serde_json::from_value::<RunningTurnTokens>(tokens)
                .map_err(|failure| failure.to_string())
                .and_then(|running| {
                    let tokens = [
                        running.tool_token.as_deref(),
                        running.bot_tool_token.as_deref(),
                        running.hands_token.as_deref(),
                    ];
                    verify_refreshed_tokens(&state, &thread_key, &running.execution_id, tokens)
                })
                .map_err(|failure| warn!(thread_key, %failure, "ignoring a steer's renewed tokens"))
                .ok()
        });
    // Refused, not dropped: the turn exists only to read with it. A steer never
    // brings one. The verified claims replace the token's own copy.
    if let Some(approver) = request
        .metadata
        .as_mut()
        .and_then(|metadata| metadata.get_mut("account_approver"))
        && let Some(raw) = approver.get("read_pass").cloned()
    {
        let pass = raw
            .as_str()
            .and_then(|token| state.verifier.verify_read_pass(token).ok())
            .filter(|pass| {
                !request.steer
                    && pass.thread_key == thread_key
                    && approver["principal"] == pass.owner
            });
        let Some(pass) = pass else {
            return error(StatusCode::BAD_REQUEST, "invalid read pass");
        };
        approver["read_pass"] = json!({"token":raw,"expires_at":pass.exp});
    }
    // The thread's first non-steer turn pins its ambient catalog and custom
    // system prompt for life.
    let pin = (!request.steer).then_some((
        request.system_prompt.as_deref(),
        tool_token.as_ref(),
        traceparent.as_deref(),
    ));
    if !request.steer && matches!(request.max_duration_ms, Some(0)) {
        return error(
            StatusCode::BAD_REQUEST,
            "max_duration_ms must be greater than 0",
        );
    }
    let thread = match state.thread(thread_key, pin).await {
        Ok(thread) => thread,
        Err(response) => return *response,
    };
    let outcome = ask(&state, |reply| Command::Submit {
        thread,
        request_id: request.request_id.clone(),
        input_line: request.input_line,
        steer: request.steer,
        requester: request.requester,
        tool_token: tool_token.map(Box::new),
        bot_tool_token: bot_tool_token.map(Box::new),
        hands_token,
        running_tokens: running_tokens.map(Box::new),
        metadata: request.metadata,
        max_duration_ms: (!request.steer)
            .then_some(request.max_duration_ms)
            .flatten(),
        requester_user_id: request
            .requester_user_id
            .map(|id| id.trim().to_owned())
            .filter(|id| request.supports_user_input && !id.is_empty()),
        traceparent,
        reply,
    })
    .await;
    match outcome {
        Some(Ok(submitted)) => Json(json!({
            "request_id": request.request_id,
            "status": submitted.status,
            "created": submitted.created,
            "steered": submitted.steered,
            "model": submitted.model,
            "reasoning": submitted.reasoning,
        }))
        .into_response(),
        Some(Err(error)) => error.into_response(),
        None => unavailable(),
    }
}

/// A submitted token's claims, once verified for this thread.
///
/// A token that does not verify, or was minted for another thread, is
/// dropped, not fatal: the turn still runs, only without what the token would
/// have granted, so a key mismatch or rotation never takes every `nanocode`
/// turn down. Nothing is stored for it.
fn verified(
    verifier: &TurnTokenVerifier,
    kind: &str,
    thread_key: &str,
    token: Option<&str>,
) -> Option<(String, TurnClaims)> {
    let token = token.map(str::trim).filter(|token| !token.is_empty())?;
    let claims = match verifier.verify(token) {
        Ok(claims) => claims,
        Err(failure) => {
            warn!(thread_key, %failure, "ignoring a {kind} token that does not verify");
            return None;
        }
    };
    if claims.thread_key != thread_key {
        warn!(
            thread_key,
            "ignoring a {kind} token minted for another thread"
        );
        return None;
    }
    if ThreadKey::parse(thread_key).is_ok_and(|key| key.is_shared_room())
        && !crate::admission::room_grant(&claims)
    {
        warn!(
            thread_key,
            "refusing personal credentials for a shared model"
        );
        return None;
    }
    Some((token.to_owned(), claims))
}

fn verified_token(state: &AppState, thread_key: &str, token: Option<&str>) -> Option<TurnToken> {
    let (token, claims) = verified(&state.verifier, "Code Mode", thread_key, token)?;
    Some(TurnToken {
        requester: claims.requester,
        token,
        expires_at: claims.exp,
        as_of: claims.as_of,
    })
}

fn verified_hands_token(
    state: &AppState,
    thread_key: &str,
    token: Option<&str>,
) -> Option<HandsToken> {
    let (token, claims) = verified(&state.hands_verifier, "hands", thread_key, token)?;
    Some(HandsToken {
        token,
        expires_at: claims.exp,
        principal: claims.principal().to_owned(),
    })
}

#[derive(Default, Deserialize)]
struct QuestionQuery {
    #[serde(default)]
    include_turn_tokens: bool,
}

fn verified_refreshed_token(
    state: &AppState,
    kind: &str,
    thread_key: &str,
    execution_id: &str,
    raw: Option<&str>,
) -> Result<Option<(TurnToken, TurnClaims)>, String> {
    let Some(raw) = raw else {
        return Ok(None);
    };
    let Some((token, claims)) = verified(&state.verifier, kind, thread_key, Some(raw)) else {
        return Err(format!("invalid refreshed {kind} token"));
    };
    if claims.execution_id != execution_id {
        warn!(
            thread_key,
            execution_id, "rejecting a refreshed {kind} token minted for another execution"
        );
        return Err(format!(
            "refreshed {kind} token was minted for another execution"
        ));
    }
    let turn_token = TurnToken {
        requester: claims.requester.clone(),
        token,
        expires_at: claims.exp,
        as_of: claims.as_of.clone(),
    };
    Ok(Some((turn_token, claims)))
}

fn verified_refreshed_hands_token(
    state: &AppState,
    thread_key: &str,
    execution_id: &str,
    raw: Option<&str>,
) -> Result<Option<(HandsToken, TurnClaims)>, String> {
    let Some(raw) = raw else {
        return Ok(None);
    };
    let Some((token, claims)) = verified(&state.hands_verifier, "hands", thread_key, Some(raw))
    else {
        return Err("invalid refreshed hands token".to_owned());
    };
    if claims.execution_id != execution_id {
        warn!(
            thread_key,
            execution_id, "rejecting a refreshed hands token minted for another execution"
        );
        return Err("refreshed hands token was minted for another execution".to_owned());
    }
    let hands_token = HandsToken {
        token,
        expires_at: claims.exp,
        principal: claims.principal().to_owned(),
    };
    Ok(Some((hands_token, claims)))
}

/// The access a steer brings for the turn it joins.
#[derive(Deserialize)]
struct RunningTurnTokens {
    execution_id: String,
    tool_token: Option<String>,
    bot_tool_token: Option<String>,
    hands_token: Option<String>,
}

fn verify_refreshed_tokens(
    state: &AppState,
    thread_key: &str,
    execution_id: &str,
    [tool_token, bot_tool_token, hands_token]: [Option<&str>; 3],
) -> Result<crate::user_input::RefreshedTokens, String> {
    if bot_tool_token.is_some()
        && ThreadKey::parse(thread_key).is_ok_and(|key| key.is_shared_room())
    {
        return Err("room turns cannot refresh alternate credentials".into());
    }
    let tool_token =
        verified_refreshed_token(state, "Code Mode", thread_key, execution_id, tool_token)?;
    let bot_tool_token = verified_refreshed_token(
        state,
        "bot Code Mode",
        thread_key,
        execution_id,
        bot_tool_token,
    )?;
    let hands_token = verified_refreshed_hands_token(state, thread_key, execution_id, hands_token)?;
    if tool_token
        .as_ref()
        .is_some_and(|(token, _)| token.as_of.is_some())
        && hands_token.is_some()
    {
        return Err("hands_token is not allowed on time-bounded sessions".to_owned());
    }
    Ok(crate::user_input::RefreshedTokens {
        tool_token,
        bot_tool_token,
        hands_token,
    })
}

async fn questions(state: AppState, key: String, op: crate::user_input::Operation) -> Response {
    let thread = match state.thread(key, None).await {
        Ok(thread) => thread,
        Err(response) => return *response,
    };
    match ask(&state, |reply| Command::Questions { thread, op, reply }).await {
        Some(Ok(value)) => Json(value).into_response(),
        Some(Err(e)) => e.into_response(),
        None => unavailable(),
    }
}

// Only api-rs can mint the scoped Brain bearer required by this router.
// The viewer is the verified Console principal resolved by api-rs.
#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct ApprovalQuery {
    viewer: String,
    decision: Option<ApprovalDecision>,
    permit: Option<String>,
    /// List the viewer's saved choices instead.
    #[serde(default)]
    choices: bool,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct ApprovalDecision {
    id: String,
    payload_hash: String,
    choice: crate::account_calls::Decision,
}

async fn account_approvals(
    State(state): State<AppState>,
    Path(key): Path<String>,
    Json(query): Json<ApprovalQuery>,
) -> Response {
    use crate::account_calls::Outcome;
    let Ok(parsed) = ThreadKey::parse(key.as_str()) else {
        return error(StatusCode::FORBIDDEN, "invalid account approval scope");
    };
    let chat = parsed.app_chat();
    let mut parts = key.split(':');
    let scoped = match parts.next() {
        Some("api") => {
            let id = parts
                .nth(2)
                .is_some_and(|id| uuid::Uuid::parse_str(id).is_ok());
            // A case chat also names its case.
            let named = match (chat, parts.next()) {
                (Some(AppChat::Shared | AppChat::Personal), None) => true,
                (Some(AppChat::Case), Some(case)) => !case.is_empty(),
                _ => false,
            };
            id && named && parts.next().is_none()
        }
        // api-rs has already resolved which person clicked.
        Some("slack") => parts.clone().count() >= 2 && parts.all(|part| !part.is_empty()),
        _ => false,
    };
    if !scoped || !query.viewer.starts_with("prn_") {
        return error(StatusCode::FORBIDDEN, "invalid account approval scope");
    }
    let Some(store) = state.sessions.account_calls() else {
        return unavailable();
    };
    // A list can open a private continuation just as a click can start a
    // write. Validate the original root before either can leave Brain. A brand
    // new chat may legitimately have no root and no account rows yet.
    let check_root = async || -> Result<(), Response> {
        if !parsed.is_shared_room() {
            return Ok(());
        }
        let thread = state.thread(key.clone(), None).await.map_err(|err| *err)?;
        match ask(&state, |reply| Command::CheckSharedRoot {
            session_id: thread.session_id,
            reply,
        })
        .await
        {
            Some(result) => result.map_err(IntoResponse::into_response),
            None => Err(unavailable()),
        }
    };
    if query.choices {
        let Ok(choices) = store.choices_for_viewer(&key, &query.viewer).await else {
            return unavailable();
        };
        if !choices.is_empty()
            && let Err(error) = check_root().await
        {
            return error;
        }
        return (
            [(axum::http::header::CACHE_CONTROL, "private, no-store")],
            Json(choices),
        )
            .into_response();
    }
    let deciding = query.decision.is_some();
    if let Some(d) = query.decision {
        if let Err(error) = check_root().await {
            return error;
        }
        let ticket = query
            .permit
            .as_deref()
            .and_then(|token| state.verifier.verify_approval(token).ok())
            .filter(|grant| {
                d.choice != crate::account_calls::Decision::Decline
                    && grant.id() == d.id
                    && grant.thread_key == key
                    && grant.owner == query.viewer
                    && grant.payload_hash == d.payload_hash
            });
        let permit = query.permit.filter(|_| ticket.is_some());
        match store
            .resolve(
                &key,
                &d.id,
                &query.viewer,
                &d.payload_hash,
                d.choice,
                |binding| {
                    ticket
                        .as_ref()
                        .is_some_and(|grant| Some(grant.binding.as_str()) == binding)
                },
            )
            .await
        {
            Ok(Outcome::Accepted) => {
                if d.choice == crate::account_calls::Decision::Decline || permit.is_some() {
                    let Ok(thread) = state.thread(key.clone(), None).await else {
                        return unavailable();
                    };
                    let op = crate::user_input::Operation::AccountDecision { id: d.id, permit };
                    if !matches!(
                        ask(&state, |reply| Command::Questions { thread, op, reply }).await,
                        Some(Ok(_))
                    ) {
                        return unavailable();
                    }
                }
            }
            Ok(Outcome::Conflict) => return error(StatusCode::CONFLICT, "approval changed"),
            Ok(Outcome::Forbidden) => return error(StatusCode::FORBIDDEN, "not the account owner"),
            Ok(Outcome::Missing) => return error(StatusCode::NOT_FOUND, "unknown approval"),
            Err(_) => return unavailable(),
        }
    }
    let Ok(rows) = store.account_calls_for_viewer(&key, &query.viewer).await else {
        return unavailable();
    };
    if !deciding
        && !rows.is_empty()
        && let Err(error) = check_root().await
    {
        return error;
    }
    (
        [(axum::http::header::CACHE_CONTROL, "private, no-store")],
        Json(rows),
    )
        .into_response()
}

async fn list_questions(State(state): State<AppState>, Path(key): Path<String>) -> Response {
    questions(state, key, crate::user_input::Operation::List).await
}

async fn get_question(
    State(state): State<AppState>,
    Path((key, id)): Path<(String, String)>,
    Query(query): Query<QuestionQuery>,
) -> Response {
    questions(
        state,
        key,
        crate::user_input::Operation::Get {
            id,
            include_turn_tokens: query.include_turn_tokens,
        },
    )
    .await
}

async fn answer_question(
    State(state): State<AppState>,
    Path((key, id)): Path<(String, String)>,
    body: Result<Json<crate::user_input::Answer>, axum::extract::rejection::JsonRejection>,
) -> Response {
    let Ok(Json(answer)) = body else {
        return error(StatusCode::BAD_REQUEST, "invalid answer");
    };
    let tokens = [
        answer.tool_token.as_deref(),
        answer.bot_tool_token.as_deref(),
        answer.hands_token.as_deref(),
    ];
    let refreshed_tokens =
        verify_refreshed_tokens(&state, &key, &answer.execution_id, tokens).map(Box::new);
    questions(
        state,
        key,
        crate::user_input::Operation::Answer(Box::new(crate::user_input::AnswerSubmission {
            id,
            execution_id: answer.execution_id,
            responder_user_id: answer.responder_user_id,
            teammate: answer.teammate,
            verified_responder: answer.verified_responder,
            answers: answer.answers,
            refreshed_tokens,
        })),
    )
    .await
}

#[derive(Deserialize)]
struct StatusQuery {
    input: Option<String>,
}

async fn status(
    State(state): State<AppState>,
    Path(thread_key): Path<String>,
    Query(StatusQuery { input }): Query<StatusQuery>,
) -> Response {
    let thread = match state.thread(thread_key, None).await {
        Ok(thread) => thread,
        Err(response) => return *response,
    };
    match ask(&state, |reply| Command::Status {
        thread,
        input,
        reply,
    })
    .await
    {
        Some(Ok(status)) => {
            use centaur_session_core::TurnCaller;
            let mut body = json!({"running": status.running, "queued": status.queued});
            match status.caller {
                Some(TurnCaller::ApiClient(_)) => body["started_by_api_client"] = json!(true),
                Some(caller @ TurnCaller::Slack { .. }) if status.speaker.is_some() => {
                    body["slack_caller"] = json!(caller);
                }
                Some(TurnCaller::Slack { .. }) | None => {}
            }
            if let Some(speaker) = status.speaker {
                body["speaker"] = json!(speaker);
            }
            if let Some(receipt) = status.receipt {
                body["receipt"] = json!(receipt);
            }
            Json(body).into_response()
        }
        Some(Err(error)) => error.into_response(),
        None => unavailable(),
    }
}

#[derive(Default, Deserialize)]
struct InterruptRequest {
    /// Stop only this turn. Without it, stop whichever turn is running.
    execution_id: Option<String>,
    api_client_id: Option<String>,
    /// The person asking, as a principal. Empty when they could not be resolved.
    requester: Option<String>,
}

async fn interrupt(
    State(state): State<AppState>,
    Path(thread_key): Path<String>,
    request: Option<Json<InterruptRequest>>,
) -> Response {
    let InterruptRequest {
        execution_id,
        api_client_id,
        requester,
    } = request.map(|Json(request)| request).unwrap_or_default();
    let thread = match state.thread(thread_key, None).await {
        Ok(thread) => thread,
        Err(response) => return *response,
    };
    match ask(&state, |reply| Command::Interrupt {
        thread,
        execution_id,
        api_client_id,
        requester,
        reply,
    })
    .await
    {
        Some(Ok(request_id)) => Json(json!({
            "interrupted": request_id.is_some(),
            "request_id": request_id,
        }))
        .into_response(),
        Some(Err(error)) => error.into_response(),
        None => unavailable(),
    }
}

#[derive(Deserialize)]
struct EventsQuery {
    after_event_id: Option<u64>,
    execution_id: Option<String>,
}

async fn events(
    State(state): State<AppState>,
    Path(thread_key): Path<String>,
    Query(query): Query<EventsQuery>,
) -> Response {
    // Reject retired sessions before opening SSE. Reconnecting cannot fix them.
    let thread = match state.thread(thread_key, None).await {
        Ok(thread) => thread,
        Err(response) => return *response,
    };
    let after = query.after_event_id.unwrap_or(0);
    let first = match page(&state, &thread, PageCursor::Resume(after)).await {
        Some(Ok(first)) => first,
        Some(Err(error)) => return error.into_response(),
        None => return unavailable(),
    };
    let (sender, receiver) = mpsc::channel(256);
    tokio::spawn(follow(
        state,
        thread,
        first,
        after,
        query.execution_id,
        sender,
    ));
    let stream = futures_util::stream::unfold(receiver, |mut receiver| async move {
        receiver
            .recv()
            .await
            .map(|event| (Ok::<_, Infallible>(event), receiver))
    });
    Sse::new(stream)
        .keep_alive(KeepAlive::default())
        .into_response()
}

/// Replay from a settled turn boundary, then tail the log by sequence.
async fn follow(
    state: AppState,
    mut thread: ThreadRef,
    mut current: Page,
    after_event_id: u64,
    execution_id: Option<String>,
    sender: mpsc::Sender<Event>,
) {
    let thread_key = &thread.key;
    let mut projector =
        Projector::resume(&current.session_id, thread_key, current.thread_announced);
    // Readers cannot infer the end of replay from a pause or from public IDs:
    // private rows advance the log too. Capture the frontier once per connection.
    let mut replay_through = Some(*current.wake.borrow());
    let replay_complete = || Event::default().event("session.replay_complete").data("{}");
    loop {
        let Page {
            events,
            next_cursor,
            has_more,
            mut wake,
            ..
        } = current;
        for logged in &events {
            let body: Value = serde_json::from_str(logged.event.get()).unwrap_or_default();
            let entry = Entry {
                seq: logged.seq,
                request_id: logged.request_id.as_deref(),
                created_at_ms: logged.created_at,
                body: &body,
            };
            for event in projector.project(&entry) {
                if event.id <= after_event_id
                    || execution_id
                        .as_deref()
                        .is_some_and(|wanted| wanted != event.execution_id)
                {
                    continue;
                }
                let done = execution_id.is_some() && event.terminal;
                // A scoped stream closes here even when the room has more pages.
                if done && replay_through.is_some() && sender.send(replay_complete()).await.is_err()
                {
                    return;
                }
                if sender.send(sse(&event)).await.is_err() {
                    return;
                }
                if done {
                    return;
                }
            }
        }
        if replay_through.is_some_and(|through| !has_more || next_cursor >= through) {
            replay_through = None;
            if sender.send(replay_complete()).await.is_err() {
                return;
            }
        }
        if !has_more {
            tokio::select! {
                changed = wake.changed() => {
                    if changed.is_err() {
                        tokio::time::sleep(TAIL_POLL).await;
                    }
                }
                () = tokio::time::sleep(TAIL_POLL) => {}
                () = sender.closed() => return,
            }
        }
        // A stream may be opened before the first turn pins its prompt.
        if thread.system_prompt.is_none()
            && let Ok(resolved) = state.sessions.resolve(thread_key).await
        {
            thread.system_prompt = resolved.system_prompt;
        }
        current = match page(&state, &thread, PageCursor::After(next_cursor)).await {
            Some(Ok(next)) => next,
            _ => {
                let _ = sender.send(stream_error("the brain is unavailable")).await;
                return;
            }
        };
    }
}

async fn page(
    state: &AppState,
    thread: &ThreadRef,
    cursor: PageCursor,
) -> Option<Result<Page, ThreadError>> {
    ask(state, |reply| Command::Page {
        thread: thread.clone(),
        cursor,
        reply,
    })
    .await
}

fn sse(event: &StreamEvent) -> Event {
    Event::default()
        .id(event.id.to_string())
        .event(event.event_type)
        .data(&event.data)
}

fn stream_error(message: &str) -> Event {
    warn!(message, "event stream failed");
    Event::default()
        .event("session.stream_error")
        .data(json!({"error": message}).to_string())
}

async fn ask<T>(
    state: &AppState,
    command: impl FnOnce(oneshot::Sender<T>) -> Command,
) -> Option<T> {
    let (reply, answer) = oneshot::channel();
    state.commands.send(command(reply)).ok()?;
    answer.await.ok()
}

impl IntoResponse for ThreadError {
    fn into_response(self) -> Response {
        match self {
            Self::BadRequest(message) => error(StatusCode::BAD_REQUEST, &message),
            Self::NotFound => error(StatusCode::NOT_FOUND, "question request was not found"),
            Self::Forbidden => error(
                StatusCode::FORBIDDEN,
                "only the original requester may perform this action",
            ),
            Self::Conflict(message) => error(StatusCode::CONFLICT, &message),
            Self::Retired => (
                StatusCode::CONFLICT,
                Json(json!({"code":"session_retired","error":"Start a new thread. This thread uses an older session format."})),
            ).into_response(),
            Self::NoActiveTurn => (
                StatusCode::CONFLICT,
                Json(json!({"code":"no_active_execution","error":"no running turn to steer"})),
            )
                .into_response(),
            Self::TargetEnded => (
                StatusCode::CONFLICT,
                Json(json!({"code":"target_ended","error":"steer target changed"})),
            )
                .into_response(),
            Self::SeparateTurn => (
                StatusCode::CONFLICT,
                Json(
                    json!({"code":"private_turn","error":"account turns require a separate input"}),
                ),
            )
                .into_response(),
            Self::Internal(message) => error(StatusCode::INTERNAL_SERVER_ERROR, &message),
        }
    }
}

fn error(status: StatusCode, message: &str) -> Response {
    (status, Json(json!({"error": message}))).into_response()
}

fn unavailable() -> Response {
    error(
        StatusCode::SERVICE_UNAVAILABLE,
        "the nanocode worker is unavailable",
    )
}

#[cfg(test)]
pub(crate) mod tests {
    mod account;
    mod dispatch;
    use super::*;
    use crate::{codemode::tests::keys, worker};
    use centaur_codemode_protocol::token::{
        HANDS_AUDIENCE, ToolPolicy, TurnGrant, TurnTokenSigner,
    };

    /// Long enough for a busy machine, short enough to wait out.
    const STALL_LIMIT: Duration = Duration::from_secs(3);

    struct Brain {
        url: String,
        signer: TurnTokenSigner,
        client: reqwest::Client,
        sessions: SessionIds,
    }

    /// A brain on an in-memory log, with Code Mode on the executor at
    /// `code_mode_url` and hands when given theirs.
    async fn brain_with(
        model_url: &str,
        code_mode_url: &str,
        hands: Option<std::sync::Arc<crate::hands::Hands>>,
    ) -> Brain {
        brain_with_tracer(
            model_url,
            code_mode_url,
            hands,
            None,
            worker::AllowedBackends::ALL,
        )
        .await
    }

    async fn brain_with_tracer(
        model_url: &str,
        code_mode_url: &str,
        hands: Option<std::sync::Arc<crate::hands::Hands>>,
        tracer: Option<opentelemetry_sdk::trace::SdkTracer>,
        allowed: worker::AllowedBackends,
    ) -> Brain {
        brain_with_storage(model_url, code_mode_url, hands, tracer, allowed, None).await
    }

    async fn brain_with_storage(
        model_url: &str,
        code_mode_url: &str,
        hands: Option<std::sync::Arc<crate::hands::Hands>>,
        tracer: Option<opentelemetry_sdk::trace::SdkTracer>,
        allowed: worker::AllowedBackends,
        database_url: Option<String>,
    ) -> Brain {
        let (private, public) = keys::pair();
        let (commands, receiver) = mpsc::unbounded_channel();
        let sessions = SessionIds::new(database_url.as_deref()).unwrap();
        let mut code_mode = crate::codemode::tests::code_mode(code_mode_url);
        std::sync::Arc::get_mut(&mut code_mode).unwrap().reply_pool = sessions.store.clone();
        std::sync::Arc::get_mut(&mut code_mode)
            .unwrap()
            .account_host = sessions
            .account_calls()
            .map(|store| crate::account_calls::Host {
                store,
                commands: commands.downgrade(),
            });
        worker::spawn(
            worker::Config {
                allowed,
                hands,
                database_url,
                default_model: "luna".into(),
                thinking: "low".into(),
                codex_fast_models: Vec::new(),
                openai: worker::openai_client_with(
                    Some(model_url),
                    worker::CodexAuthMode::ApiKey,
                    STALL_LIMIT,
                )
                .unwrap(),
                anthropic_base_url: Some(model_url.into()),
                anthropic_auth_mode: worker::AnthropicAuthMode::ApiKey,
                gemini_base_url: Some(model_url.into()),
                code_mode: code_mode.clone(),
                activity_events: None,
                tracer,
                capture_transcripts: false,
                capture_tool_traces: false,
            },
            receiver,
        )
        .unwrap();
        let state = AppState {
            allowed,
            allowed_slack_channels: None,
            code_mode,
            commands,
            sessions: sessions.clone(),
            verifier: TurnTokenVerifier::from_pem(public.as_bytes()).unwrap(),
            hands_verifier: TurnTokenVerifier::from_pem_for(public.as_bytes(), HANDS_AUDIENCE)
                .unwrap(),
        };
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let url = format!("http://{}", listener.local_addr().unwrap());
        tokio::spawn(async move { axum::serve(listener, router(state)).await });
        Brain {
            url,
            signer: TurnTokenSigner::from_pem(private.as_bytes()).unwrap(),
            client: reqwest::Client::builder().no_proxy().build().unwrap(),
            sessions,
        }
    }

    impl Brain {
        fn token(&self, thread_key: &str, issued_at: i64) -> (String, i64) {
            self.token_with_as_of(thread_key, issued_at, None)
        }

        fn token_with_as_of(
            &self,
            thread_key: &str,
            issued_at: i64,
            as_of: Option<&str>,
        ) -> (String, i64) {
            let grant = TurnGrant {
                principal: "prn_channel".into(),
                fallback_principal: None,
                requester: None,
                thread_key: thread_key.into(),
                execution_id: "exe_1".into(),
                tools: ToolPolicy::default(),
                as_of: as_of.map(ToOwned::to_owned),
            };
            let (token, claims) = self.signer.sign(&grant, issued_at).unwrap();
            (token, claims.exp)
        }

        async fn submit(
            &self,
            thread_key: &str,
            request_id: &str,
            token: Option<&str>,
        ) -> (u16, Value) {
            self.submit_body(
                thread_key,
                json!({
                    "request_id": request_id,
                    "input_line": {"type": "user", "message": {"content": [{"type": "text", "text": "hi"}]}},
                    "tool_token": token,
                }),
            )
            .await
        }

        fn auth_header(&self, thread_key: &str) -> String {
            let (token, _) = self.signer.sign_brain_request(thread_key, now()).unwrap();
            format!("Bearer {token}")
        }

        async fn submit_body(&self, thread_key: &str, body: Value) -> (u16, Value) {
            let response = self
                .client
                .post(format!("{}/v1/threads/{thread_key}/turns", self.url))
                .header(AUTHORIZATION, self.auth_header(thread_key))
                .json(&body)
                .send()
                .await
                .unwrap();
            (response.status().as_u16(), response.json().await.unwrap())
        }
    }

    fn now() -> i64 {
        std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap()
            .as_secs() as i64
    }

    /// A hands token is verified for the `centaur-hands` audience and its
    /// claims are kept with the token; an unverifiable one is dropped.
    #[tokio::test]
    async fn a_hands_token_is_verified_and_keeps_its_claims() {
        let (private, public) = keys::pair();
        let signer = TurnTokenSigner::from_pem(private.as_bytes()).unwrap();
        let grant = TurnGrant {
            principal: "prn_channel".into(),
            fallback_principal: None,
            requester: Some("prn_user".into()),
            thread_key: "slack:T:D1:1".into(),
            execution_id: "exe_1".into(),
            tools: ToolPolicy::default(),
            as_of: None,
        };
        let (token, claims) = signer.sign_for(&grant, now(), HANDS_AUDIENCE).unwrap();
        let (commands, _receiver) = mpsc::unbounded_channel();
        let state = AppState {
            allowed: worker::AllowedBackends::ALL,
            allowed_slack_channels: None,
            code_mode: crate::codemode::tests::code_mode("http://localhost"),
            commands,
            sessions: SessionIds::new(None).unwrap(),
            verifier: TurnTokenVerifier::from_pem(public.as_bytes()).unwrap(),
            hands_verifier: TurnTokenVerifier::from_pem_for(public.as_bytes(), HANDS_AUDIENCE)
                .unwrap(),
        };
        let verified = verified_hands_token(&state, "slack:T:D1:1", Some(&token)).unwrap();
        assert_eq!(verified.token, token);
        assert_eq!(verified.expires_at, claims.exp);
        assert_eq!(verified.principal, "prn_channel");
        assert!(verified_hands_token(&state, "slack:T:D1:1", Some("junk")).is_none());
        assert!(verified_hands_token(&state, "slack:T:D1:1", Some("  ")).is_none());
        assert!(
            verified_hands_token(&state, "slack:T:D1:2", Some(&token)).is_none(),
            "a token for another thread is dropped"
        );
    }

    /// A brain whose model runs one cell per turn, on a mock executor.
    async fn brain_with_cells(
        gate: Option<std::sync::Arc<tokio::sync::Semaphore>>,
    ) -> (
        Brain,
        crate::codemode::tests::Seen,
        std::sync::Arc<std::sync::Mutex<Vec<Value>>>,
    ) {
        use crate::codemode::tests::{Seen, serve};
        let seen = Seen::default();
        let executor = serve(
            vec![(
                "/v1/exec",
                200,
                json!({"ok": true, "result": 1, "logs": []}),
            )],
            &seen,
        )
        .await;
        let (model_url, bodies) = model_server(gate).await;
        (brain_with(&model_url, &executor, None).await, seen, bodies)
    }

    #[test]
    fn slack_scope_requires_the_channel_in_the_signed_thread_key() {
        assert!(in_slack_channel("slack:T1:C123:10.5", "C12,C123"));
        assert!(in_slack_channel("slack:C123:10.5", "C123"));
        assert!(!in_slack_channel("slack:T1:C123:10.5", ""));
        for key in [
            "slack:T1:C12:10.5",
            "slack:C12:10.5",
            "slack:T1:D123:10.5",
            "github:a/b:1",
            "slack:T1:C12:C123",
        ] {
            assert!(!in_slack_channel(key, "C123"));
        }
    }

    #[test]
    fn api_client_entries_admit_only_that_clients_threads() {
        assert!(in_allowed_scope("api:acl_abc:eval-1", "api:acl_abc:"));
        assert!(in_allowed_scope(
            "api:acl_abc:eval-1",
            "C123, api:acl_abc: "
        ));
        assert!(in_allowed_scope("slack:T1:C123:10.5", "C123,api:acl_abc:"));
        for key in [
            "api:acl_other:eval-1",
            "api:acl_abcd:eval-1",
            "api:acl_abc:",
            "api:acl_abc",
            "api:eval-1",
            "slack:T1:C999:10.5",
            "slack:api:acl_abc:10.5",
        ] {
            assert!(!in_allowed_scope(key, "C123,api:acl_abc:"), "{key}");
        }
        // An entry must name one whole client.
        for entries in ["", ",", "api:", "api::", "api:acl_abc", "acl_abc", "C123"] {
            assert!(
                !in_allowed_scope("api:acl_abc:eval-1", entries),
                "{entries}"
            );
        }
        assert!(!in_allowed_scope("api::eval-1", "api:,api::"));
    }

    #[test]
    fn workflow_entries_admit_only_that_workflows_generated_threads() {
        let task = "0123456789abcdef0123456789abcdef";
        let key = format!("wf:{task}:agent:console_workflow");
        assert!(in_allowed_scope(&key, "C123, wf:console_workflow "));
        for other in [
            format!("wf:{task}:agent:console_workflow2"),
            format!("wf:{task}:agent:fineas_notepad_capture"),
            format!("wf:{task}:agent:console_workflow:x"),
            format!("wf:{task}:agent-batch:1:0:console_workflow"),
            format!("api:acl_abc:{key}"),
            "wf:short:agent:console_workflow".to_owned(),
            "wf::agent:console_workflow".to_owned(),
            "slack:T1:C999:10.5".to_owned(),
        ] {
            assert!(!in_allowed_scope(&other, "wf:console_workflow"), "{other}");
        }
        for entries in [
            "",
            "wf:",
            "wf:*",
            "wf",
            "console_workflow",
            "C123,api:acl_abc:",
        ] {
            assert!(!in_allowed_scope(&key, entries), "{entries}");
        }
    }

    /// A token that does not verify is dropped: the turn still runs, and its
    /// tool calls reach no executor.
    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn a_turn_token_that_does_not_verify_is_dropped_not_fatal() {
        let (brain, seen, _) = brain_with_cells(None).await;
        let (other_thread, _) = brain.token("slack:T:C:2", now());
        let (expired, _) = brain.token("slack:T:C:1", now() - 2 * 3600);
        let (private, _) = keys::pair();
        let (other_key, _) = TurnTokenSigner::from_pem(private.as_bytes())
            .unwrap()
            .sign(
                &TurnGrant {
                    principal: "prn_channel".into(),
                    fallback_principal: None,
                    requester: None,
                    thread_key: "slack:T:C:1".into(),
                    execution_id: "exe_1".into(),
                    tools: ToolPolicy::default(),
                    as_of: None,
                },
                now(),
            )
            .unwrap();
        let tokens = [
            Some(other_thread.as_str()),
            Some("junk"),
            Some(expired.as_str()),
            Some(other_key.as_str()),
            None,
        ];
        for (index, token) in tokens.into_iter().enumerate() {
            let request_id = format!("exe_{index}");
            let (status, body) = brain.submit("slack:T:C:1", &request_id, token).await;
            assert_eq!(status, 200, "{body}");
            assert_eq!(body["created"], true, "{body}");
            let stream = events(&brain, "slack:T:C:1", &request_id).await;
            assert!(stream.contains("The answer is 42."), "{stream}");
            assert!(stream.contains(crate::codemode::UNAVAILABLE), "{stream}");
        }
        assert!(seen.lock().unwrap().is_empty());
    }

    /// api-rs mints a new token for every retry of a request. The retry is the
    /// same turn, which keeps the token it was first submitted with.
    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn a_retry_is_the_same_turn_with_its_first_token() {
        let gate = std::sync::Arc::new(tokio::sync::Semaphore::new(0));
        let (brain, seen, _) = brain_with_cells(Some(std::sync::Arc::clone(&gate))).await;
        let thread = "slack:T:C:1";
        let (first, _) = brain.token(thread, now() - 60);
        let (second, _) = brain.token(thread, now());
        let (status, body) = brain.submit(thread, "exe_1", Some(&first)).await;
        assert_eq!(status, 200, "{body}");
        assert_eq!(body["created"], true);
        let (status, body) = brain.submit(thread, "exe_1", Some(&second)).await;
        assert_eq!(status, 200, "{body}");
        assert_eq!(body["created"], false);
        gate.add_permits(1);
        let stream = events(&brain, thread, "exe_1").await;
        assert!(stream.contains("The answer is 42."), "{stream}");
        assert_eq!(seen.lock().unwrap()[0].1, format!("Bearer {first}"));
    }

    /// With hands on, a thread's model sees `centaur_hand_checkout` alongside
    /// the Code Mode tools (still direct-only, never nanocode's own `exec`) and
    /// instructions that explain hands.
    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn hand_tools_and_instructions_reach_the_model_only_when_enabled() {
        use crate::hands::tests::{Seen, fake_api};
        let seen = Seen::default();
        let api = fake_api(None, 404, seen.clone()).await;
        let hands = std::sync::Arc::new(
            crate::hands::Hands::new(&format!("http://{api}"), tokio::runtime::Handle::current())
                .unwrap(),
        );
        use crate::codemode::tests::{Seen as ExecutorSeen, serve};
        let executor_seen = ExecutorSeen::default();
        let executor = serve(
            vec![(
                "/v1/exec",
                200,
                json!({"ok": true, "result": 1, "logs": []}),
            )],
            &executor_seen,
        )
        .await;
        let (model_url, bodies) = model_server(None).await;
        let brain = brain_with(&model_url, &executor, Some(hands)).await;
        let thread = "slack:T:C:11";
        let (token, _) = brain.token(thread, now());
        let (status, body) = brain.submit(thread, "exe_1", Some(&token)).await;
        assert_eq!(status, 200, "{body}");
        let stream = events(&brain, thread, "exe_1").await;
        assert!(stream.contains("The answer is 42."), "{stream}");

        let request = bodies.lock().unwrap()[0].to_string();
        for name in [crate::hands::CHECKOUT, "centaur_execute"] {
            let definition = format!("\"name\":\"{name}\"");
            assert!(
                request.contains(&definition),
                "{name} is offered: {request}"
            );
        }
        for name in ["exec", "wait"] {
            let definition = format!("\"name\":\"{name}\"");
            assert!(
                !request.contains(&definition),
                "{name} must not be offered: {request}"
            );
        }
        assert!(request.contains("[Hands]"), "{request}");

        // Without hands, the same thread gets the Code Mode tools and neither
        // nanocode's code mode nor the hand tools.
        let brain = brain_with(&model_url, &executor, None).await;
        let thread = "slack:T:C:12";
        let (token, _) = brain.token(thread, now());
        let (status, body) = brain.submit(thread, "exe_1", Some(&token)).await;
        assert_eq!(status, 200, "{body}");
        let stream = events(&brain, thread, "exe_1").await;
        assert!(stream.contains("The answer is 42."), "{stream}");
        let request = bodies.lock().unwrap().last().cloned().unwrap().to_string();
        assert!(
            request.contains("\"name\":\"centaur_execute\""),
            "{request}"
        );
        for name in [crate::hands::CHECKOUT, "exec"] {
            let definition = format!("\"name\":\"{name}\"");
            assert!(!request.contains(&definition), "{name} is off: {request}");
        }
        assert!(!request.contains("[Hands]"), "{request}");
    }

    fn offers_question_tool(body: &Value) -> bool {
        offers_tool(body, crate::user_input::NAME)
    }

    fn offers_tool(body: &Value, name: &str) -> bool {
        // Ordinary Responses declares tools at the top level. Lite puts a
        // functions namespace in a developer additional_tools input item.
        let tools = body.get("tools").or_else(|| {
            body["input"]
                .as_array()?
                .iter()
                .find(|item| item["type"] == "additional_tools")?
                .get("tools")
        });
        tools.is_some_and(|tools| tools.to_string().contains(&format!("\"name\":\"{name}\"")))
    }

    /// A scripted OpenAI Responses endpoint: it calls `centaur_execute` once,
    /// then answers. Returns its base URL and the request bodies it saw. With
    /// a `gate`, each tool call waits for a permit.
    pub(crate) async fn model_server(
        gate: Option<std::sync::Arc<tokio::sync::Semaphore>>,
    ) -> (String, std::sync::Arc<std::sync::Mutex<Vec<Value>>>) {
        scripted_model(gate, |_| false).await
    }

    async fn scripted_model(
        gate: Option<std::sync::Arc<tokio::sync::Semaphore>>,
        cut_stream: fn(usize) -> bool,
    ) -> (String, std::sync::Arc<std::sync::Mutex<Vec<Value>>>) {
        use axum::{extract::State as Shared, response::IntoResponse};
        type Bodies = std::sync::Arc<std::sync::Mutex<Vec<Value>>>;
        type Gate = Option<std::sync::Arc<tokio::sync::Semaphore>>;
        type MockState = (Bodies, Gate, fn(usize) -> bool);
        async fn responses(
            Shared((bodies, gate, cut_stream)): Shared<MockState>,
            Json(body): Json<Value>,
        ) -> impl IntoResponse {
            // Each turn calls the tool once, then answers: answered when a
            // tool output follows the turn's own (last) user message.
            let input = body["input"].as_array().cloned().unwrap_or_default();
            let last_user = input
                .iter()
                .rposition(|item| item["role"] == "user")
                .unwrap_or(0);
            let answered = input[last_user..]
                .iter()
                .any(|item| item["type"] == "function_call_output")
                || input
                    .get(last_user)
                    .is_some_and(|item| item.to_string().contains("decision withdrawn"));
            // Numbered by the tool outputs before it, so each turn's call id
            // is new.
            let turn = 1 + input
                .iter()
                .filter(|item| item["type"] == "function_call_output")
                .count();
            let native_questions = offers_question_tool(&body);
            // Such a turn asks first and reads Slack after the answer.
            let outputs = input[last_user..]
                .iter()
                .filter(|item| item["type"] == "function_call_output")
                .count();
            let asks_first = input
                .get(last_user)
                .is_some_and(|v| v.to_string().contains("ask, then read test channel"));
            let revised = input
                .get(last_user)
                .is_some_and(|v| v.to_string().contains("use the revised total"));
            let answered = if revised {
                input.iter().any(|item| {
                    item["type"] == "function_call"
                        && item["arguments"]
                            .as_str()
                            .is_some_and(|a| a.contains("revised total"))
                })
            } else {
                answered && !(asks_first && outputs == 1)
            };
            let read_slack = input
                .get(last_user)
                .is_some_and(|v| v.to_string().contains("read test channel"))
                && !(asks_first && outputs == 0);
            let send_slack = input
                .get(last_user)
                .is_some_and(|v| v.to_string().contains("approve test post"));
            let send_email = input
                .get(last_user)
                .is_some_and(|v| v.to_string().contains("approve a test email"));
            let read_draft = input
                .get(last_user)
                .is_some_and(|v| v.to_string().contains("read a test draft"));
            let account = send_slack
                || send_email
                || read_slack
                || read_draft
                || input
                    .get(last_user)
                    .is_some_and(|v| v.to_string().contains("approve a test draft"));
            let request = {
                let mut bodies = bodies.lock().unwrap();
                bodies.push(body);
                bodies.len()
            };
            if !answered && let Some(gate) = gate {
                gate.acquire().await.unwrap().forget();
            }
            let usage = json!({
                "input_tokens": 0, "input_tokens_details": {"cached_tokens": 0},
                "output_tokens": 0, "output_tokens_details": {"reasoning_tokens": 0}, "total_tokens": 0
            });
            let response = |status: &str, output: Value| json!({"id": "resp_1", "object": "response", "model": "luna", "status": status, "output": output, "usage": usage});
            let events = if answered {
                let part =
                    json!({"type": "output_text", "text": "The answer is 42.", "annotations": []});
                let message = |status: &str, content: Value| json!({"type": "message", "id": "msg_1", "role": "assistant", "status": status, "content": content});
                vec![
                    json!({"type": "response.created", "response": response("in_progress", json!([]))}),
                    json!({"type": "response.output_item.added", "output_index": 0, "item": message("in_progress", json!([]))}),
                    json!({"type": "response.output_text.delta", "item_id": "msg_1", "output_index": 0, "content_index": 0, "delta": "The answer is 42."}),
                    json!({"type": "response.output_item.done", "output_index": 0, "item": message("completed", json!([part]))}),
                    json!({"type": "response.completed", "response": response("completed", json!([message("completed", json!([part]))]))}),
                ]
            } else {
                let call = json!({
                    "type": "function_call", "id": format!("fc_{turn}"), "call_id": format!("call_cell_{turn}"), "status": "completed",
                    "name": if account { crate::account_calls::NAME } else if native_questions { crate::user_input::NAME } else { "centaur_execute" },
                    "arguments": if input.get(last_user).is_some_and(|v|v.to_string().contains("attach test file")) {
                        json!({"code":"return 42","attach":[{"path":"a.txt"}]}).to_string()
                    } else if send_slack {
                        json!({"action":"slack_send","channel_name":"partners","text":"private outbound text"}).to_string()
                    } else if read_slack {
                        json!({"action":"slack_history","channel_name":"partners","question":"What is new?"}).to_string()
                    } else if revised {
                        json!({"action":"send_email","to":"friend@example.test","subject":"Proposal","body":"revised total"}).to_string()
                    } else if send_email {
                        json!({"action":"send_email","to":"friend@example.test","cc":["cc@example.test"],"subject":"Proposal","body":"private body"}).to_string()
                    } else if read_draft {
                        json!({"action":"read_draft","draft_id":"saved-draft"}).to_string()
                    } else if account {
                        json!({"action":"create_draft","to":"friend@example.test","subject":"Proposal","body":"private body"}).to_string()
                    } else if native_questions {
                        json!({"questions":[{"id":"scope","header":"Scope","question":"Which scope?","options":[{"label":"UI"},{"label":"API"}]}]}).to_string()
                    } else {
                        json!({"code":"return 42"}).to_string()
                    }
                });
                vec![
                    json!({"type": "response.created", "response": response("in_progress", json!([]))}),
                    json!({"type": "response.output_item.added", "output_index": 0, "item": call}),
                    json!({"type": "response.output_item.done", "output_index": 0, "item": call}),
                    json!({"type": "response.completed", "response": response("completed", json!([call]))}),
                ]
            };
            let stream = events
                .into_iter()
                .take_while(|event| {
                    !cut_stream(request) || event["type"] != "response.output_item.done"
                })
                .enumerate()
                .map(|(sequence, mut event)| {
                    event["sequence_number"] = json!(sequence);
                    format!(
                        "event: {}\ndata: {event}\n\n",
                        event["type"].as_str().unwrap()
                    )
                })
                .collect::<String>();
            ([("content-type", "text/event-stream")], stream)
        }
        let bodies = Bodies::default();
        let router = Router::new()
            .route("/v1/responses", post(responses))
            .with_state((std::sync::Arc::clone(&bodies), gate, cut_stream));
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let url = format!("http://{}/v1", listener.local_addr().unwrap());
        tokio::spawn(async move { axum::serve(listener, router).await });
        (url, bodies)
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn premature_codex_eof_resumes_without_repeating_the_cell() {
        use crate::codemode::tests::{Seen, serve};
        let seen = Seen::default();
        let executor = serve(
            vec![(
                "/v1/exec",
                200,
                json!({"ok": true, "result": 1, "logs": []}),
            )],
            &seen,
        )
        .await;
        let (url, bodies) = scripted_model(None, |request| request == 2).await;
        let brain = brain_with(&url, &executor, None).await;
        let thread = "slack:T:C:1";
        let (token, _) = brain.token(thread, now());
        assert_eq!(brain.submit(thread, "exe_eof", Some(&token)).await.0, 200);
        let stream = events(&brain, thread, "exe_eof").await;
        assert_eq!(
            stream.matches("event: session.execution_completed").count(),
            1,
            "{stream}"
        );
        assert!(!stream.contains("event: session.execution_failed"));
        assert_eq!(seen.lock().unwrap().len(), 1);
        let bodies = bodies.lock().unwrap();
        assert_eq!(bodies.len(), 3);
        assert!(
            bodies[2]["input"]
                .as_array()
                .unwrap()
                .iter()
                .any(|item| item["type"] == "function_call_output"
                    && item["call_id"] == "call_cell_1")
        );
    }

    /// A steer the running turn never reads runs on its own with its own
    /// access, whether the turn restarted first or ended first.
    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn an_unread_steer_runs_with_its_own_token() {
        use crate::codemode::tests::{Seen, serve};
        for (steer_id, steered) in [("exe_steer", true), ("exe_late_steer", false)] {
            let seen = Seen::default();
            let cell = json!({"ok": true, "result": 1, "logs": []});
            let executor = serve(vec![("/v1/exec", 200, cell)], &seen).await;
            let gate = std::sync::Arc::new(tokio::sync::Semaphore::new(0));
            // Cutting the first response restarts the running turn.
            let cut: fn(usize) -> bool = if steered { |n| n == 1 } else { |_| false };
            let (url, bodies) = scripted_model(Some(gate.clone()), cut).await;
            let brain = brain_with(&url, &executor, None).await;
            let thread = "slack:T:C:1";
            let sign = |id: &str| {
                let grant = TurnGrant {
                    principal: "prn_channel".into(),
                    fallback_principal: None,
                    requester: None,
                    thread_key: thread.into(),
                    execution_id: id.into(),
                    tools: ToolPolicy::default(),
                    as_of: None,
                };
                brain.signer.sign(&grant, now()).unwrap().0
            };
            let (first, second) = (sign("exe_1"), sign(steer_id));
            let turn = |id: &str, steer: bool, token: Option<&str>| {
                json!({
                    "request_id": id, "steer": steer, "tool_token": token,
                    "metadata": {"slack_team_id":"T","slack_user_id":"U1","turn_speaker":steer.then_some("prn_ada"),
                        "magnify_note":{"name":"Ada"}},
                    "input_line": {"type": "user", "message": {"content": [{"type": "text", "text": id}]}}
                })
            };
            let submit = brain.submit_body(thread, turn("exe_1", false, Some(&first)));
            assert_eq!(submit.await.0, 200);
            tokio::time::timeout(Duration::from_secs(30), async {
                while bodies.lock().unwrap().is_empty() {
                    tokio::time::sleep(Duration::from_millis(20)).await;
                }
            })
            .await
            .expect("the first turn reaches the model");

            let bare = brain.submit_body(thread, turn(steer_id, true, None));
            assert_eq!(bare.await.0, 409, "a steer without access is never queued");
            let mut correction = turn(steer_id, true, Some(&second));
            correction["input_line"]["client_user_message_id"] = json!("msg_correction");
            let steer = brain.submit_body(thread, correction);
            let (status, body) = if steered {
                let outcome = steer.await;
                gate.add_permits(10);
                outcome
            } else {
                let release = async {
                    let status = async || -> Value {
                        brain
                            .client
                            .get(format!("{}/v1/threads/{thread}", brain.url))
                            .header(AUTHORIZATION, brain.auth_header(thread))
                            .send()
                            .await
                            .unwrap()
                            .json()
                            .await
                            .unwrap()
                    };
                    while status().await["queued"] != json!([steer_id]) {
                        tokio::time::sleep(Duration::from_millis(20)).await;
                    }
                    gate.add_permits(1);
                    loop {
                        let state = status().await;
                        if state["running"] == steer_id {
                            assert_eq!(state["speaker"], "prn_ada");
                            break;
                        }
                        tokio::time::sleep(Duration::from_millis(20)).await;
                    }
                    gate.add_permits(10);
                };
                tokio::time::timeout(Duration::from_secs(30), async {
                    tokio::join!(steer, release).0
                })
                .await
                .expect("the steer is answered")
            };
            assert_eq!(status, 200, "{body}");
            assert_eq!(body["steered"], steered, "{body}");
            for execution in ["exe_1", steer_id] {
                let stream = events(&brain, thread, execution).await;
                assert!(stream.contains("The answer is 42."), "{stream}");
                // It joined nothing, so Slack is told nothing.
                assert!(!stream.contains("magnify_note"), "{stream}");
            }
            // After promotion, replay still resolves the original submission.
            let replay: Value = brain
                .client
                .get(format!(
                    "{}/v1/threads/{thread}?input={steer_id}",
                    brain.url
                ))
                .header(AUTHORIZATION, brain.auth_header(thread))
                .send()
                .await
                .unwrap()
                .json()
                .await
                .unwrap();
            assert_eq!(
                replay["receipt"],
                json!({
                    "kind":"promoted", "message_id":"msg_correction", "started_by_api_client":false
                })
            );
            let seen = seen.lock().unwrap();
            let tokens = seen.iter().map(|entry| entry.1.clone()).collect::<Vec<_>>();
            assert_eq!(
                tokens,
                [format!("Bearer {first}"), format!("Bearer {second}")],
                "{steer_id}: each turn used its own token"
            );
        }
    }

    /// One Responses stream that ends with `item`, or breaks off before it.
    fn sse_item(item: &Value, cut: bool) -> impl axum::response::IntoResponse + use<> {
        let response = |status: &str, output: Value| {
            json!({
                "id": "resp_1", "object": "response", "model": "luna", "status": status, "output": output,
                "usage": {"input_tokens": 0, "input_tokens_details": {"cached_tokens": 0}, "output_tokens": 0,
                    "output_tokens_details": {"reasoning_tokens": 0}, "total_tokens": 0}
            })
        };
        let events = [
            json!({"type": "response.created", "response": response("in_progress", json!([]))}),
            json!({"type": "response.output_item.added", "output_index": 0, "item": item}),
            json!({"type": "response.output_item.done", "output_index": 0, "item": item}),
            json!({"type": "response.completed", "response": response("completed", json!([item]))}),
        ];
        let stream = events
            .iter()
            .take(if cut { 2 } else { 4 })
            .map(|event| format!("data: {event}\n\n"))
            .collect::<String>();
        ([("content-type", "text/event-stream")], stream)
    }

    /// A model that works with a hand: it checks one out, runs a cell on it and
    /// answers. If a result was lost or the cell found no hand, it checks out
    /// again. Its first response waits for `gate`, and breaks off if `restart`
    /// is set. The first response after `reopen`'s checkout always breaks off.
    /// Each break reopens the session.
    async fn hand_model(
        gate: std::sync::Arc<tokio::sync::Semaphore>,
        restart: bool,
        reopen: &'static str,
    ) -> (String, std::sync::Arc<std::sync::atomic::AtomicUsize>) {
        use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering::SeqCst};
        let requests = std::sync::Arc::new(AtomicUsize::new(0));
        let count = std::sync::Arc::clone(&requests);
        let reopened = std::sync::Arc::new(AtomicBool::new(false));
        let responses = async move |Json(body): Json<Value>| {
            let first = count.fetch_add(1, SeqCst) == 0;
            if first {
                gate.acquire().await.unwrap().forget();
            }
            let input = body["input"].as_array().cloned().unwrap_or_default();
            let user = input
                .iter()
                .rposition(|item| item["role"] == "user")
                .unwrap_or(0);
            let output = input[user..]
                .iter()
                .rfind(|item| item["type"] == "function_call_output")
                .map(|item| item["output"].to_string());
            let call = |name: &str, arguments: Value| {
                let id = input.len();
                json!({"type": "function_call", "id": format!("fc_{id}"), "call_id": format!("call_{id}"),
                    "status": "completed", "name": name, "arguments": arguments.to_string()})
            };
            let ready = output
                .as_deref()
                .is_some_and(|out| out.contains("is ready"));
            let item = match output.as_deref() {
                Some(_) if ready => call(
                    "centaur_execute",
                    json!({"code": "return await tools.hand.exec_command({ cmd: 'make test' })"}),
                ),
                Some(out) if out.contains("tests passed") || out.contains("not available") => {
                    let text = format!("Result: {out}");
                    json!({"type": "message", "id": "msg_1", "role": "assistant", "status": "completed",
                        "content": [{"type": "output_text", "text": text, "annotations": []}]})
                }
                _ => call(crate::hands::CHECKOUT, json!({})),
            };
            let cut = (first && restart)
                || (ready
                    && input[user].to_string().contains(reopen)
                    && !reopened.swap(true, SeqCst));
            sse_item(&item, cut)
        };
        let router = Router::new().route("/v1/responses", post(responses));
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let url = format!("http://{}/v1", listener.local_addr().unwrap());
        tokio::spawn(async move { axum::serve(listener, router).await });
        (url, requests)
    }

    /// A steer that becomes its own turn can check out the thread's hand and
    /// run commands on it, and can do so again after its session is reopened
    /// and has forgotten the lease. Checkout and the lease are the Brain's own.
    /// The executor here only does what a `tools.hand` call does: it calls the
    /// hand that the Brain attached to the cell.
    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn an_unread_steer_checks_out_a_hand_and_runs_commands_on_it() {
        use crate::hands::tests::{Seen, fake_api, lease_json};
        for (steer_id, steered) in [("exe_steer", true), ("exe_late_steer", false)] {
            let calls = std::sync::Arc::new(std::sync::Mutex::new(Vec::new()));
            let seen = std::sync::Arc::clone(&calls);
            let hand = async move |headers: HeaderMap, Json(args): Json<Value>| {
                seen.lock()
                    .unwrap()
                    .push((headers[AUTHORIZATION].clone(), args));
                Json(json!({"success": true, "output": "42 tests passed", "exit_code": 0}))
            };
            let cells = std::sync::Arc::new(std::sync::Mutex::new(Vec::new()));
            let seen = std::sync::Arc::clone(&cells);
            let execute = async move |headers: HeaderMap, Json(cell): Json<Value>| {
                let attached = cell.get("hand").cloned();
                seen.lock().unwrap().push((
                    headers[AUTHORIZATION].to_str().unwrap().to_owned(),
                    attached.is_some(),
                ));
                let Some(hand) = attached else {
                    return Json(
                        json!({"ok": false, "error": "No hand is attached to this cell", "logs": []}),
                    );
                };
                let result: Value = reqwest::Client::builder()
                    .no_proxy()
                    .build()
                    .unwrap()
                    .post(format!(
                        "{}/tools/exec_command",
                        hand["url"].as_str().unwrap()
                    ))
                    .bearer_auth(hand["token"].as_str().unwrap())
                    .json(&json!({"cmd": "make test"}))
                    .send()
                    .await
                    .unwrap()
                    .json()
                    .await
                    .unwrap();
                Json(json!({"ok": true, "result": result, "logs": []}))
            };
            let router = Router::new()
                .route("/tools/exec_command", post(hand))
                .route("/v1/exec", post(execute));
            let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
            let machine = format!("http://{}", listener.local_addr().unwrap());
            tokio::spawn(async move { axum::serve(listener, router).await });

            let leases = Seen::default();
            let mut lease = lease_json("prn_channel");
            lease["url"] = json!(machine);
            let api = fake_api(Some(lease), 200, leases.clone()).await;
            let hands = crate::hands::Hands::new(
                &format!("http://{api}"),
                tokio::runtime::Handle::current(),
            )
            .unwrap();
            let gate = std::sync::Arc::new(tokio::sync::Semaphore::new(0));
            let (url, requests) = hand_model(gate.clone(), steered, steer_id).await;
            let brain = brain_with(&url, &machine, Some(std::sync::Arc::new(hands))).await;
            let thread = "slack:T:C:1";
            let sign = |id: &str| {
                let grant = TurnGrant {
                    principal: "prn_channel".into(),
                    fallback_principal: None,
                    requester: None,
                    thread_key: thread.into(),
                    execution_id: id.into(),
                    tools: ToolPolicy::default(),
                    as_of: None,
                };
                let tool = brain.signer.sign(&grant, now()).unwrap().0;
                let hands = brain.signer.sign_for(&grant, now(), HANDS_AUDIENCE);
                (tool, hands.unwrap().0)
            };
            let turn = |id: &str, steer: bool, (tool, hands): &(String, String)| {
                json!({
                    "request_id": id, "steer": steer,
                    "metadata":{"slack_team_id":"T","slack_user_id":"U1"},
                    "tool_token": tool, "hands_token": hands,
                    "input_line": {"type": "user", "message": {"content": [{"type": "text", "text": id}]}}
                })
            };
            let (first, second) = (sign("exe_1"), sign(steer_id));
            let started = brain.submit_body(thread, turn("exe_1", false, &first));
            assert_eq!(started.await.0, 200);
            tokio::time::timeout(Duration::from_secs(30), async {
                while requests.load(std::sync::atomic::Ordering::SeqCst) == 0 {
                    tokio::time::sleep(Duration::from_millis(20)).await;
                }
            })
            .await
            .expect("the first turn reaches the model");
            let steer = brain.submit_body(thread, turn(steer_id, true, &second));
            let (status, body) = if steered {
                let outcome = steer.await;
                gate.add_permits(1);
                outcome
            } else {
                let release = async {
                    // Admitted, and held until the running turn has ended.
                    loop {
                        let status = brain
                            .client
                            .get(format!("{}/v1/threads/{thread}", brain.url))
                            .header(AUTHORIZATION, brain.auth_header(thread));
                        let status: Value = status.send().await.unwrap().json().await.unwrap();
                        if status["queued"] == json!([steer_id]) {
                            break;
                        }
                        tokio::time::sleep(Duration::from_millis(20)).await;
                    }
                    gate.add_permits(1);
                };
                tokio::time::timeout(Duration::from_secs(30), async {
                    tokio::join!(steer, release).0
                })
                .await
                .expect("the steer is answered")
            };
            assert_eq!(status, 200, "{body}");
            assert_eq!(body["steered"], steered, "{body}");
            for execution in ["exe_1", steer_id] {
                let stream = events(&brain, thread, execution).await;
                assert!(
                    stream.contains("42 tests passed")
                        && stream.contains("event: session.execution_completed"),
                    "{steer_id} {execution}: {stream}"
                );
            }

            // The steer leased only with its own hands token. Its command ran
            // after the reopen, since the model asks for no cell before it.
            let leases = leases.lock().unwrap();
            let bearers = leases
                .iter()
                .filter(|(call, _)| call == "lease")
                .map(|(_, bearer)| bearer.clone().unwrap())
                .collect::<Vec<_>>();
            let [own, other] = [&second.1, &first.1].map(|token| format!("Bearer {token}"));
            assert_eq!(bearers[0], other);
            assert!(bearers[1..].iter().all(|bearer| bearer == &own));
            assert!(bearers.len() >= 2, "{}", bearers.len());
            // Each turn ran one command on the hand, with its own tool token.
            let ran = cells
                .lock()
                .unwrap()
                .iter()
                .filter(|(_, attached)| *attached)
                .map(|(bearer, _)| bearer.clone())
                .collect::<Vec<_>>();
            assert_eq!(
                ran,
                [&first.0, &second.0].map(|token| format!("Bearer {token}"))
            );
            let calls = calls.lock().unwrap();
            assert_eq!(calls.len(), 2);
            for (bearer, args) in calls.iter() {
                assert_eq!(bearer, "Bearer hand-secret");
                assert_eq!(args["cmd"], "make test");
            }
        }
    }

    /// Joining a turn renews its access, so steering keeps it alive past the
    /// tokens it started with. Its next cell runs with the renewed token.
    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn a_folded_steer_renews_the_running_turns_tokens() {
        use centaur_codemode_protocol::token::TTL_SECS;
        // Who the renewed token names, and whether the turn may take it.
        for (requester, execution, renewed) in [
            ("prn_ada", "exe_1", true),
            ("prn_grace", "exe_1", false),
            ("prn_ada", "exe_other", false),
        ] {
            let gate = std::sync::Arc::new(tokio::sync::Semaphore::new(0));
            let (brain, seen, bodies) = brain_with_cells(Some(gate.clone())).await;
            let thread = "slack:T:D1:1";
            let sign = |id: &str, requester: &str, issued_at: i64| {
                let grant = TurnGrant {
                    principal: "prn_channel".into(),
                    fallback_principal: None,
                    requester: Some(requester.into()),
                    thread_key: thread.into(),
                    execution_id: id.into(),
                    tools: ToolPolicy::default(),
                    as_of: None,
                };
                brain.signer.sign(&grant, issued_at).unwrap().0
            };
            // Within the verifier's leeway, but too old for a cell to use.
            let expired = sign("exe_1", "prn_ada", now() - TTL_SECS - 5);
            let input = json!({"type":"user","message":{"content":[{"type":"text","text":"hi"}]}});
            let body = json!({"request_id":"exe_1","tool_token":expired,"input_line":input});
            assert_eq!(brain.submit_body(thread, body).await.0, 200);
            tokio::time::timeout(Duration::from_secs(30), async {
                while bodies.lock().unwrap().is_empty() {
                    tokio::time::sleep(Duration::from_millis(20)).await;
                }
            })
            .await
            .expect("the turn reaches the model");
            let fresh = sign(execution, requester, now());
            let steer = json!({
                "request_id":"exe_2","steer":true,"requester":"prn_ada",
                "tool_token":sign("exe_2","prn_ada",now()),"input_line":input,
                "metadata":{"running_turn_tokens":{"execution_id":execution,"tool_token":fresh}}
            });
            let (status, body) = brain.submit_body(thread, steer).await;
            assert_eq!(status, 200, "{body}");
            assert_eq!(body["steered"], true, "{body}");
            gate.add_permits(10);
            let stream = events(&brain, thread, "exe_1").await;
            assert!(stream.contains("The answer is 42."), "{stream}");
            assert!(!stream.contains(&fresh) && !stream.contains("running_turn_tokens"));
            assert_eq!(stream.contains("access expired"), !renewed, "{stream}");
            // The turn runs a cell for each message, both after the steer.
            let seen = seen.lock().unwrap();
            assert_eq!(seen.is_empty(), !renewed);
            let fresh = format!("Bearer {fresh}");
            assert!(seen.iter().all(|(_, bearer, _)| *bearer == fresh));
        }
    }

    /// Answers "The answer is 42.", but the first `stalls` responses stop after
    /// part of the text and send only keepalives.
    async fn stalling_model(
        stalls: usize,
    ) -> (String, std::sync::Arc<std::sync::atomic::AtomicUsize>) {
        use axum::{body::Body, http::header::CONTENT_TYPE};
        use futures_util::StreamExt as _;
        let requests = std::sync::Arc::new(std::sync::atomic::AtomicUsize::new(0));
        let count = std::sync::Arc::clone(&requests);
        let responses = async move || {
            let request = 1 + count.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
            let part =
                json!({"type": "output_text", "text": "The answer is 42.", "annotations": []});
            let message = |status: &str, content: Value| json!({"type": "message", "id": "msg_1", "role": "assistant", "status": status, "content": content});
            let response = |status: &str, output: Value| {
                json!({
                    "id": "resp_1", "object": "response", "model": "luna", "status": status, "output": output,
                    "usage": {"input_tokens": 0, "input_tokens_details": {"cached_tokens": 0}, "output_tokens": 0,
                        "output_tokens_details": {"reasoning_tokens": 0}, "total_tokens": 0}
                })
            };
            let done = message("completed", json!([part]));
            let mut events = vec![
                json!({"type": "response.created", "response": response("in_progress", json!([]))}),
                json!({"type": "response.output_item.added", "output_index": 0, "item": message("in_progress", json!([]))}),
                json!({"type": "response.output_text.delta", "item_id": "msg_1", "output_index": 0, "content_index": 0, "delta": "The answer"}),
                json!({"type": "response.output_text.delta", "item_id": "msg_1", "output_index": 0, "content_index": 0, "delta": " is 42."}),
                json!({"type": "response.output_item.done", "output_index": 0, "item": done}),
                json!({"type": "response.completed", "response": response("completed", json!([done]))}),
            ];
            let stalled = request <= stalls;
            if stalled {
                events.truncate(3);
            }
            let sent = events
                .into_iter()
                .map(|event| format!("data: {event}\n\n"))
                .collect::<String>();
            let beats = futures_util::stream::unfold((), |()| async {
                tokio::time::sleep(Duration::from_millis(200)).await;
                Some((
                    ": keepalive\n\ndata: {\"type\":\"keepalive\"}\n\n".to_owned(),
                    (),
                ))
            });
            let body = futures_util::stream::iter([sent])
                .chain(beats.take(if stalled { usize::MAX } else { 0 }))
                .map(Ok::<_, Infallible>);
            (
                [(CONTENT_TYPE, "text/event-stream")],
                Body::from_stream(body),
            )
        };
        let router = Router::new().route("/v1/responses", post(responses));
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let url = format!("http://{}/v1", listener.local_addr().unwrap());
        tokio::spawn(async move { axum::serve(listener, router).await });
        (url, requests)
    }

    /// One stalled response costs one model call, not the turn. A second in a
    /// row restarts the turn, which still answers.
    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn a_stalled_codex_stream_is_retried_despite_keepalives() {
        let run = async |stalls: usize| {
            let (url, requests) = stalling_model(stalls).await;
            let brain = brain_with(&url, "http://127.0.0.1:1", None).await;
            let thread = "slack:T:C:1";
            assert_eq!(brain.submit(thread, "exe_stall", None).await.0, 200);
            let started = std::time::Instant::now();
            let stream = events(&brain, thread, "exe_stall").await;
            assert!(started.elapsed() >= STALL_LIMIT * stalls as u32);
            assert!(
                !stream.contains("event: session.execution_failed"),
                "{stream}"
            );
            assert_eq!(
                stream.matches("event: session.execution_completed").count(),
                1,
                "{stream}"
            );
            assert_eq!(
                requests.load(std::sync::atomic::Ordering::SeqCst),
                stalls + 1
            );
        };
        tokio::join!(run(1), run(2));
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn premature_codex_eof_exhausts_the_turn_restart_budget() {
        let (url, bodies) = scripted_model(None, |_| true).await;
        let brain = brain_with(&url, "http://127.0.0.1:1", None).await;
        let thread = "slack:T:C:1";
        assert_eq!(brain.submit(thread, "exe_eof", None).await.0, 200);
        let stream = events(&brain, thread, "exe_eof").await;
        assert_eq!(
            stream.matches("event: session.execution_failed").count(),
            1,
            "{stream}"
        );
        assert!(stream.contains("giving up after"), "{stream}");
        assert_eq!(bodies.lock().unwrap().len(), 4);
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    #[ignore = "requires an empty disposable REPLY_FILE_TEST_DATABASE_URL"]
    async fn reply_files_survive_completion_and_sse_replay() {
        use crate::codemode::tests::{Seen, serve};
        let admin = std::env::var("REPLY_FILE_TEST_DATABASE_URL").unwrap();
        let mut url = url::Url::parse(&admin).unwrap();
        assert_eq!(url.host_str(), Some("127.0.0.1"));
        assert_eq!(url.path(), "/reply_brain");
        url.set_username("centaur_brain").unwrap();
        url.set_password(Some("synthetic")).unwrap();
        crate::migrate::run(&admin, Some(url.as_ref()))
            .await
            .unwrap();
        let seen = Seen::default();
        let cell = json!({
            "ok":true, "calls":[], "logs":[], "ms":1, "result":42,
            "attached":[{"name":"a.txt","mimetype":"text/plain","size":3,
                "sha256":"digest","data_base64":"YWJj"}]
        });
        let executor = serve(vec![("/v2/exec", 200, cell)], &seen).await;
        let (model, bodies) = model_server(None).await;
        let brain = brain_with_storage(
            &model,
            &executor,
            None,
            None,
            worker::AllowedBackends::ALL,
            Some(url.to_string()),
        )
        .await;
        let thread = "api:acl_test:files";
        let (token, _) = brain.token(thread, now());
        let request = json!({
            "request_id":"exe_file","tool_token":token,
            "input_line":{"type":"user","message":{"content":[{"type":"text","text":"attach test file"}]}}
        });
        let (status, _) = brain.submit_body(thread, request).await;
        assert_eq!(status, 200);
        let stream = events(&brain, thread, "exe_file").await;
        assert_eq!(seen.lock().unwrap().len(), 1);
        assert!(
            bodies
                .lock()
                .unwrap()
                .last()
                .unwrap()
                .to_string()
                .contains("Staged reply attachment: a.txt")
        );
        let frames: Vec<Value> = stream
            .lines()
            .filter_map(|s| serde_json::from_str(s.strip_prefix("data:")?).ok())
            .collect();
        let turn = frames
            .iter()
            .find(|f| f["method"] == "turn/completed")
            .unwrap();
        let files = &turn["params"]["turn"]["attachments"];
        assert_eq!(files[0]["name"], "a.txt");
        assert!(files[0].get("alt").is_none());
        assert_eq!(&frames.last().unwrap()["attachments"], files);
        assert!(!stream.contains("YWJj"));
        assert_eq!(events(&brain, thread, "exe_file").await, stream);
        let pool = brain.sessions.store.as_ref().unwrap();
        let bytes:Vec<u8>=sqlx::query_scalar(
            "SELECT data FROM nanocode.reply_files WHERE published_at IS NOT NULL AND thread_key=$1",
        )
            .bind(thread).fetch_one(pool).await.unwrap();
        assert_eq!(bytes, b"abc");
        // A later event made the result readable before the host published.
        sqlx::query("UPDATE nanocode.reply_files SET published_at=NULL WHERE thread_key=$1")
            .bind(thread)
            .execute(pool)
            .await
            .unwrap();
        sqlx::query(
            "UPDATE nanocode.log_turns SET metadata=(metadata::jsonb - 'reply_files')::text
             WHERE request_id='exe_file'",
        )
        .execute(pool)
        .await
        .unwrap();
        assert_eq!(events(&brain, thread, "exe_file").await, stream);
        // The drafts of a failed turn stay private however often it is read.
        let (model, _) = scripted_model(None, |_| true).await;
        let failing = brain_with_storage(
            &model,
            &executor,
            None,
            None,
            worker::AllowedBackends::ALL,
            Some(url.to_string()),
        )
        .await;
        let failed = "api:acl_test:failed";
        assert_eq!(failing.submit(failed, "exe_failed", None).await.0, 200);
        let first = events(&failing, failed, "exe_failed").await;
        assert!(first.contains("event: session.execution_failed"));
        sqlx::query(
            "INSERT INTO nanocode.reply_files
                (file_id,thread_key,execution_id,name,mimetype,size_bytes,sha256,data)
             VALUES ('att_' || repeat('0',32),$1,'exe_failed','a','text/plain',1,'digest','a')",
        )
        .bind(failed)
        .execute(pool)
        .await
        .unwrap();
        assert_eq!(events(&failing, failed, "exe_failed").await, first);
        let published: i64 = sqlx::query_scalar(
            "SELECT count(published_at) FROM nanocode.reply_files WHERE thread_key=$1",
        )
        .bind(failed)
        .fetch_one(pool)
        .await
        .unwrap();
        assert_eq!(published, 0);
        sqlx::query("UPDATE nanocode.log_turns SET status='running' WHERE request_id='exe_file'")
            .execute(pool)
            .await
            .unwrap();
        let draft = || centaur_codemode_protocol::wire::AttachedFile {
            name: "draft".into(),
            mimetype: "text/plain".into(),
            alt: None,
            size: 3,
            sha256: "digest".into(),
            data_base64: "YWJj".into(),
        };
        for count in [2, 1, 0, 1] {
            crate::reply_files::replace(
                pool,
                thread,
                "exe_file",
                (0..count).map(|_| draft()).collect(),
            )
            .await
            .unwrap();
            let actual:i64=sqlx::query_scalar(
                "SELECT count(*) FROM nanocode.reply_files WHERE thread_key=$1 AND published_at IS NULL",
            )
                .bind(thread).fetch_one(pool).await.unwrap();
            assert_eq!(actual, count);
        }
        crate::reply_files::finish(pool, thread, "exe_file", false)
            .await
            .unwrap();
        let remaining: i64 =
            sqlx::query_scalar("SELECT count(*) FROM nanocode.reply_files WHERE thread_key=$1")
                .bind(thread)
                .fetch_one(pool)
                .await
                .unwrap();
        assert_eq!(remaining, 1);
    }

    async fn events(brain: &Brain, thread: &str, execution_id: &str) -> String {
        events_after(brain, thread, execution_id, 0).await
    }

    const REPLAY_COMPLETE: &str = "event: session.replay_complete\ndata: {}\n\n";

    async fn events_after(brain: &Brain, thread: &str, execution_id: &str, cursor: u64) -> String {
        // Compare the durable frames. The replay boundary belongs to this
        // connection only, and differs between live delivery and reconnect.
        connection_events(brain, thread, execution_id, cursor)
            .await
            .replace(REPLAY_COMPLETE, "")
    }

    async fn connection_events(
        brain: &Brain,
        thread: &str,
        execution_id: &str,
        cursor: u64,
    ) -> String {
        tokio::time::timeout(
            Duration::from_secs(60),
            brain
                .client
                .get(format!(
                    "{}/v1/threads/{thread}/events?execution_id={execution_id}&after_event_id={cursor}",
                    brain.url
                ))
                .header(AUTHORIZATION, brain.auth_header(thread))
                .send()
                .await
                .unwrap()
                .text(),
        )
        .await
        .expect("the turn ends")
        .unwrap()
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn native_questions_park_resume_replay_cancel_and_toggle() {
        let (model, bodies) = model_server(None).await;
        let brain = brain_with(&model, "http://127.0.0.1:1", None).await;
        let thread = "slack:C123:123.456";
        let root = format!("{}/v1/threads/{thread}", brain.url);
        let list = format!("{root}/user-input");
        let signed =
            |req: reqwest::RequestBuilder| req.header(AUTHORIZATION, brain.auth_header(thread));

        for execution in ["exe_ask", "exe_steer", "exe_cancel"] {
            let interrupt = execution == "exe_cancel";
            let steer = execution == "exe_steer";
            let (status, _) = brain
                .submit_body(
                    thread,
                    json!({
                        "request_id": execution,
                        "supports_user_input": true,
                        "requester_user_id": "U1",
                        "metadata":{"slack_team_id":"T","slack_user_id":"U1"},
                        "input_line": {"type": "user", "message": {"content": [{"type": "text", "text": "Help choose"}]}}
                    }),
                )
                .await;
            assert_eq!(status, 200);

            // Slack sees the requested event and immediately reads the card while
            // the tool is parked and the execution stream stays open.
            let question = tokio::time::timeout(Duration::from_secs(20), async {
                let mut stream = signed(
                    brain
                        .client
                        .get(format!("{root}/events?execution_id={execution}")),
                )
                .send()
                .await
                .unwrap()
                .error_for_status()
                .unwrap();
                let mut bytes = Vec::new();
                loop {
                    bytes.extend(
                        stream
                            .chunk()
                            .await
                            .unwrap()
                            .expect("requested before end of stream"),
                    );
                    for frame in String::from_utf8_lossy(&bytes).split_terminator("\n\n") {
                        if frame
                            .lines()
                            .any(|line| line == "event: session.user_input.requested")
                            && let Some(request) = frame.lines().find_map(|line| {
                                line.strip_prefix("data: ")
                                    .and_then(|data| serde_json::from_str::<Value>(data).ok())
                            })
                        {
                            return request;
                        }
                    }
                }
            })
            .await
            .expect("requested event while tool waits");

            let listed: Value = signed(brain.client.get(&list))
                .send()
                .await
                .unwrap()
                .json()
                .await
                .unwrap();
            assert_eq!(listed, json!({"requests": [question.clone()]}));

            // Verify slackbotv2 contract: 36-char lowercase UUIDv4 + required card fields.
            let id = question["request_id"].as_str().unwrap();
            assert_eq!(id.len(), 36);
            assert!(
                id.bytes()
                    .all(|b| matches!(b, b'0'..=b'9' | b'a'..=b'f' | b'-'))
            );
            assert_eq!(uuid::Uuid::parse_str(id).unwrap().get_version_num(), 4);
            assert_eq!(question["execution_id"], execution);
            assert_eq!(question["status"], "pending");
            assert_eq!(question["requester_user_id"], "U1");
            assert_eq!(question["questions"][0]["id"], "scope");

            let url = format!("{list}/{id}");
            let detail = signed(brain.client.get(&url))
                .send()
                .await
                .unwrap()
                .json::<Value>()
                .await
                .unwrap();
            assert_eq!(question, detail);

            let post = |who: &str, turn: &str, answers: Value| {
                signed(brain.client.post(format!("{url}/answers")))
                    .json(&json!({"execution_id": turn, "responder_user_id": who, "answers": answers}))
                    .send()
            };
            let answer = json!({"scope": {"answers": ["UI"]}});
            assert_eq!(
                post("U2", execution, answer.clone())
                    .await
                    .unwrap()
                    .status(),
                403
            );
            assert_eq!(
                post("U1", "exe_stale", answer.clone())
                    .await
                    .unwrap()
                    .status(),
                409
            );
            assert_eq!(
                post("U1", execution, json!({})).await.unwrap().status(),
                400
            );

            if steer {
                let (status, outcome) = brain
                    .submit_body(
                        thread,
                        json!({
                            "request_id": "steer_decision",
                            "metadata":{"slack_team_id":"T","slack_user_id":"U1"},
                            "steer": true,
                            "input_line": {"type": "user", "message": {"content": [{"type": "text", "text": "decision withdrawn"}]}}
                        }),
                    )
                    .await;
                assert_eq!(status, 200);
                assert_eq!(outcome["steered"], true);
                assert_eq!(
                    post("U1", execution, answer.clone())
                        .await
                        .unwrap()
                        .status(),
                    409
                );
            } else if interrupt {
                assert!(
                    signed(brain.client.post(format!("{root}/interrupt")))
                        .send()
                        .await
                        .unwrap()
                        .status()
                        .is_success()
                );
                assert_eq!(
                    post("U1", execution, answer.clone())
                        .await
                        .unwrap()
                        .status(),
                    409
                );
            } else {
                let receipt = post("U1", execution, answer.clone())
                    .await
                    .unwrap()
                    .error_for_status()
                    .unwrap()
                    .json::<Value>()
                    .await
                    .unwrap();
                assert_eq!(receipt["status"], "resolved");
                assert_eq!(receipt["answers"], answer);
            }

            let replay = events(&brain, thread, execution).await;
            // Native question tool must never emit generic commandExecution items.
            assert!(!replay.contains("\"command\":\"request_user_input\""));
            let frames: Vec<_> = replay.split("\n\n").collect();
            let requested = frames
                .iter()
                .position(|f| f.contains("event: session.user_input.requested"))
                .unwrap();
            let resolved = frames
                .iter()
                .position(|f| f.contains("event: session.user_input.resolved"))
                .unwrap();
            let terminal = if interrupt { "cancelled" } else { "completed" };
            assert!(
                requested < resolved
                    && frames[resolved + 1..]
                        .iter()
                        .any(|f| f.contains(&format!("event: session.execution_{terminal}"))),
                "{replay}"
            );
            assert!(frames[resolved].contains(if interrupt || steer {
                "\"reason\":\"cancelled\""
            } else {
                "\"reason\":\"answered\""
            }));
            let cursor = frames[requested]
                .lines()
                .find_map(|l| l.strip_prefix("id: "))
                .unwrap()
                .parse()
                .unwrap();
            let tail = events_after(&brain, thread, execution, cursor).await;
            assert!(!tail.contains("event: session.user_input.requested"));
            assert!(tail.contains("event: session.user_input.resolved"));

            if !interrupt && !steer {
                assert_eq!(post("U1", execution, answer).await.unwrap().status(), 200);
                assert_eq!(
                    post("U1", execution, json!({"scope": {"answers": ["API"]}}))
                        .await
                        .unwrap()
                        .status(),
                    409
                );
                assert!(
                    bodies.lock().unwrap().last().unwrap()["input"]
                        .to_string()
                        .contains("UI")
                );
            }
        }

        // Toggle off on the same thread: tool & guidance disappear while history stays intact.
        let before_off = bodies.lock().unwrap().len();
        assert_eq!(brain.submit(thread, "exe_disabled", None).await.0, 200);
        let replay_off = events(&brain, thread, "exe_disabled").await;
        assert!(!replay_off.contains("event: session.user_input.requested"));
        {
            let sent = bodies.lock().unwrap();
            assert!(!offers_question_tool(&sent[before_off]));
            assert!(
                !developer_texts(&sent[before_off])
                    .join(" ")
                    .contains(centaur_session_core::user_input::QUESTION_GUIDANCE)
            );
            assert!(
                sent[before_off]["input"]
                    .to_string()
                    .contains("Help choose"),
                "toggling supports_user_input off must preserve conversation history"
            );
        }

        // Toggle back on on the same thread: tool & guidance return while history stays intact.
        let before_on = bodies.lock().unwrap().len();
        let (status, _) = brain
            .submit_body(
                thread,
                json!({
                    "request_id": "exe_reenabled",
                    "supports_user_input": true,
                    "requester_user_id": "U1",
                    "input_line": {"type": "user", "message": {"content": [{"type": "text", "text": "Ask again"}]}}
                }),
            )
            .await;
        assert_eq!(status, 200);
        let req_id = tokio::time::timeout(Duration::from_secs(20), async {
            loop {
                let listed: Value = signed(brain.client.get(&list))
                    .send()
                    .await
                    .unwrap()
                    .json()
                    .await
                    .unwrap();
                if let Some(id) = listed["requests"][0]["request_id"].as_str() {
                    return id.to_owned();
                }
                tokio::time::sleep(Duration::from_millis(20)).await;
            }
        })
        .await
        .expect("re-enabled turn opens a question");
        assert_eq!(
            signed(brain.client.post(format!("{list}/{req_id}/answers")))
                .json(&json!({
                    "execution_id": "exe_reenabled",
                    "responder_user_id": "U1",
                    "answers": {"scope": {"answers": ["API"]}}
                }))
                .send()
                .await
                .unwrap()
                .status(),
            200
        );
        let _ = events(&brain, thread, "exe_reenabled").await;
        let sent = bodies.lock().unwrap();
        assert!(offers_question_tool(&sent[before_on]));
        assert!(
            developer_texts(&sent[before_on])
                .join(" ")
                .contains(centaur_session_core::user_input::QUESTION_GUIDANCE)
        );
        assert!(
            sent[before_on]["input"].to_string().contains("Help choose"),
            "toggling supports_user_input back on must preserve conversation history"
        );
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn brain_restart_cancels_parked_question_and_preserves_resolved_idempotency() {
        let dir = tempfile::tempdir().unwrap();
        let db_url = format!("sqlite:{}", dir.path().join("restart.sqlite").display());
        let (model, _) = model_server(None).await;
        let keypair = keys::pair();
        let sessions = SessionIds::new(None).unwrap();
        let thread = "slack:C123:restart.1";

        let spawn = |sessions: SessionIds, keypair: (String, String)| {
            let db_url = db_url.clone();
            let model = model.clone();
            async move {
                let (private, public) = keypair;
                let (commands, receiver) = mpsc::unbounded_channel();
                let code_mode = crate::codemode::tests::code_mode("http://127.0.0.1:1");
                worker::spawn(
                    worker::Config {
                        allowed: worker::AllowedBackends::ALL,
                        hands: None,
                        database_url: Some(db_url),
                        default_model: "luna".into(),
                        thinking: "low".into(),
                        codex_fast_models: Vec::new(),
                        openai: worker::openai_client(Some(&model), worker::CodexAuthMode::ApiKey)
                            .unwrap(),
                        anthropic_base_url: Some(model.clone()),
                        anthropic_auth_mode: worker::AnthropicAuthMode::ApiKey,
                        gemini_base_url: Some(model),
                        code_mode: code_mode.clone(),
                        activity_events: None,
                        tracer: None,
                        capture_transcripts: false,
                        capture_tool_traces: false,
                    },
                    receiver,
                )
                .unwrap();
                let state = AppState {
                    allowed: worker::AllowedBackends::ALL,
                    allowed_slack_channels: None,
                    code_mode,
                    commands,
                    sessions: sessions.clone(),
                    verifier: TurnTokenVerifier::from_pem(public.as_bytes()).unwrap(),
                    hands_verifier: TurnTokenVerifier::from_pem_for(
                        public.as_bytes(),
                        HANDS_AUDIENCE,
                    )
                    .unwrap(),
                };
                let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
                let url = format!("http://{}", listener.local_addr().unwrap());
                let (shutdown_tx, shutdown_rx) = oneshot::channel::<()>();
                let server = tokio::spawn(async move {
                    let _ = axum::serve(listener, router(state))
                        .with_graceful_shutdown(async move {
                            let _ = shutdown_rx.await;
                        })
                        .await;
                });
                let brain = Brain {
                    url,
                    signer: TurnTokenSigner::from_pem(private.as_bytes()).unwrap(),
                    client: reqwest::Client::builder().no_proxy().build().unwrap(),
                    sessions,
                };
                (brain, shutdown_tx, server)
            }
        };

        let (brain1, shutdown1, server1) = spawn(sessions.clone(), keypair.clone()).await;
        let list1 = format!("{}/v1/threads/{thread}/user-input", brain1.url);
        let auth1 = brain1.auth_header(thread);

        // Turn 1: answer and complete cleanly.
        assert_eq!(
            brain1
                .submit_body(
                    thread,
                    json!({
                        "request_id": "exe_done",
                        "supports_user_input": true,
                        "requester_user_id": "U1",
                        "input_line": {"type": "user", "message": {"content": [{"type": "text", "text": "First"}]}}
                    }),
                )
                .await
                .0,
            200
        );
        let resolved_id = tokio::time::timeout(Duration::from_secs(20), async {
            loop {
                let listed: Value = brain1
                    .client
                    .get(&list1)
                    .header(AUTHORIZATION, &auth1)
                    .send()
                    .await
                    .unwrap()
                    .json()
                    .await
                    .unwrap();
                if let Some(id) = listed["requests"][0]["request_id"].as_str() {
                    return id.to_owned();
                }
                tokio::time::sleep(Duration::from_millis(20)).await;
            }
        })
        .await
        .unwrap();
        let saved_answer = json!({"scope": {"answers": ["UI"]}});
        assert_eq!(
            brain1
                .client
                .post(format!("{list1}/{resolved_id}/answers"))
                .header(AUTHORIZATION, &auth1)
                .json(&json!({
                    "execution_id": "exe_done",
                    "responder_user_id": "U1",
                    "answers": saved_answer
                }))
                .send()
                .await
                .unwrap()
                .status(),
            200
        );
        let _ = events(&brain1, thread, "exe_done").await;

        // Turn 2: park on a question, then shut down Brain before it is answered.
        assert_eq!(
            brain1
                .submit_body(
                    thread,
                    json!({
                        "request_id": "exe_parked",
                        "supports_user_input": true,
                        "requester_user_id": "U1",
                        "input_line": {"type": "user", "message": {"content": [{"type": "text", "text": "Second"}]}}
                    }),
                )
                .await
                .0,
            200
        );
        let parked_id = tokio::time::timeout(Duration::from_secs(20), async {
            loop {
                let listed: Value = brain1
                    .client
                    .get(&list1)
                    .header(AUTHORIZATION, &auth1)
                    .send()
                    .await
                    .unwrap()
                    .json()
                    .await
                    .unwrap();
                if let Some(id) = listed["requests"][0]["request_id"].as_str() {
                    return id.to_owned();
                }
                tokio::time::sleep(Duration::from_millis(20)).await;
            }
        })
        .await
        .unwrap();
        let _ = shutdown1.send(());
        let _ = server1.await;
        drop(brain1);
        tokio::time::sleep(Duration::from_millis(100)).await;

        // Reopen Brain on the same SQLite log: parked question must be cancelled,
        // while the previously resolved question keeps its answers for idempotent retry.
        let (brain2, shutdown2, server2) = spawn(sessions, keypair).await;
        let list2 = format!("{}/v1/threads/{thread}/user-input", brain2.url);
        let auth2 = brain2.auth_header(thread);

        let parked: Value = brain2
            .client
            .get(format!("{list2}/{parked_id}"))
            .header(AUTHORIZATION, &auth2)
            .send()
            .await
            .unwrap()
            .json()
            .await
            .unwrap();
        assert_eq!(parked["status"], "cancelled");
        assert_eq!(
            brain2
                .client
                .post(format!("{list2}/{parked_id}/answers"))
                .header(AUTHORIZATION, &auth2)
                .json(&json!({
                    "execution_id": "exe_parked",
                    "responder_user_id": "U1",
                    "answers": saved_answer
                }))
                .send()
                .await
                .unwrap()
                .status(),
            409
        );

        let retry = brain2
            .client
            .post(format!("{list2}/{resolved_id}/answers"))
            .header(AUTHORIZATION, &auth2)
            .json(&json!({
                "execution_id": "exe_done",
                "responder_user_id": "U1",
                "answers": saved_answer
            }))
            .send()
            .await
            .unwrap();
        assert_eq!(retry.status(), 200);
        assert_eq!(retry.json::<Value>().await.unwrap()["status"], "resolved");

        let _ = shutdown2.send(());
        let _ = server2.await;
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn user_message_acknowledges_only_admitted_slack_images() {
        let (brain, _, bodies) = brain_with_cells(None).await;
        let thread = "slack:T:C:images";
        let (token, _) = brain.token(thread, now());
        let png = "iVBORw0KGgoAAAANSUhEUgAAABAAAAAQCAIAAACQkWg2AAAAFUlEQVR4nGNgYPhPIhrVMKph2GoAAJLb/wFh5Z4RAAAAAElFTkSuQmCC";
        let turn = json!({
            "request_id":"exe_pic", "tool_token":token,
            "input_line":{"type":"user", "thread_key":thread, "message":{"content":[
                {"type":"attachment","fileId":"F1","mimeType":"image/png","dataBase64":png},
                {"type":"attachment","fileId":"F2","mimeType":"image/png","fetchError":"missing"},
                {"type":"attachment","fileId":"F3","mimeType":"application/pdf","dataBase64":"AQ=="},
                {"type":"text","text":"Describe these."}
            ]}},
            "metadata":{"image_file_ids":["F4"]}
        });
        assert_eq!(brain.submit_body(thread, turn).await.1["created"], true);
        let stream = events(&brain, thread, "exe_pic").await;
        let first = stream.split_once("\n\n").unwrap().0;
        assert!(first.contains("event: session.user_message"));
        assert!(first.contains(r#""image_file_ids":["F1"]"#));
        assert!(!first.contains(png));
        assert!(stream.contains("event: session.execution_completed"));
        assert!(
            bodies.lock().unwrap()[0]
                .to_string()
                .contains("input_image")
        );
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn replay_complete_marks_a_snapshot_without_advancing_the_event_cursor() {
        let (brain, _, _) = brain_with_cells(None).await;
        let thread = "slack:T:C:replay";
        let (token, _) = brain.token(thread, now());
        assert_eq!(brain.submit(thread, "exe_1", Some(&token)).await.0, 200);
        let _ = events(&brain, thread, "exe_1").await;

        // Reopening a finished execution puts the marker before its final frame.
        let scoped = connection_events(&brain, thread, "exe_1", 0).await;
        let marker = REPLAY_COMPLETE;
        assert_eq!(scoped.matches(marker).count(), 1);
        let (before, after) = scoped.split_once(marker).unwrap();
        assert!(before.ends_with("\n\n"));
        assert!(before.contains("event: session.execution_started"));
        assert!(after.contains("event: session.execution_completed"));

        // A room reaches the same boundary after projecting its history, then tails.
        let mut response = brain
            .client
            .get(format!("{}/v1/threads/{thread}/events", brain.url))
            .header(AUTHORIZATION, brain.auth_header(thread))
            .send()
            .await
            .unwrap();
        let mut bytes = Vec::new();
        tokio::time::timeout(Duration::from_secs(20), async {
            while !String::from_utf8_lossy(&bytes).contains(marker) {
                bytes.extend_from_slice(&response.chunk().await.unwrap().unwrap());
            }
        })
        .await
        .expect("a quiet room settles");
        let room = String::from_utf8(bytes).unwrap();
        assert_eq!(room.matches(marker).count(), 1);
        let (history, _) = room.split_once(marker).unwrap();
        assert!(history.contains("event: session.execution_completed"));
        assert!(history.ends_with("\n\n"));
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn user_message_replays_once_with_only_public_fields() {
        let (brain, _, _) = brain_with_cells(None).await;
        let thread = "api:acl_abc:one";
        let (token, _) = brain.token(thread, now());
        let turn = json!({
            "request_id":"exe_1", "tool_token":token,
            "input_line":{"type":"user","client_user_message_id":"client-1",
                          "message":{"content":[{"type":"text","text":"hello"}]}},
            "metadata":{"source":"app","platform":"slack","principal_id":"prn_ada",
                "slack_user_id":"U1","slack_team_id":"T1","slack_display_name":"Ada",
                "user_id":"", "user_name":42,
                "authorization":"private", "tool_token":"private", "hands_token":"private",
                "requester_principal_foreign_id":"private", "unknown":"private",
                "slack_user_email":"private", "console_user_email":"private"}
        });
        assert_eq!(
            brain.submit_body(thread, turn.clone()).await.1["created"],
            true
        );
        let stream = events(&brain, thread, "exe_1").await;
        let mut retry = turn;
        retry["metadata"]["principal_id"] = json!("prn_other");
        retry["input_line"]["client_user_message_id"] = json!("client-other");
        assert_eq!(brain.submit_body(thread, retry).await.1["created"], false);
        let retried = events(&brain, thread, "exe_1").await;
        assert_eq!(
            retried.split_once("\n\n").unwrap().0,
            stream.split_once("\n\n").unwrap().0
        );
        assert_eq!(retried.matches("event: session.user_message").count(), 1);
        let (first, rest) = stream.split_once("\n\n").unwrap();
        assert!(first.contains("event: session.user_message"));
        assert!(
            rest.split_once("\n\n")
                .unwrap()
                .0
                .contains("event: session.execution_started")
        );
        assert!(!rest.contains("event: session.user_message"));
        let data = first
            .lines()
            .find_map(|line| line.strip_prefix("data: "))
            .unwrap();
        let mut payload: Value = serde_json::from_str(data).unwrap();
        assert!(
            payload
                .as_object_mut()
                .unwrap()
                .remove("created_at_ms")
                .unwrap()
                .is_u64()
        );
        assert_eq!(
            payload,
            json!({
                "execution_id":"exe_1","thread_key":thread,"text":"hello","steered":false,
                "client_user_message_id":"client-1","source":"app","platform":"slack",
                "principal_id":"prn_ada","slack_user_id":"U1","slack_team_id":"T1","slack_display_name":"Ada"
            })
        );
        let event_ids = |s: &str| {
            s.lines()
                .filter_map(|line| line.strip_prefix("id: "))
                .map(|id| id.parse::<u64>().unwrap())
                .collect::<Vec<_>>()
        };
        let ids = event_ids(&stream);
        assert_eq!(event_ids(&retried), ids);
        assert!(ids.windows(2).all(|pair| pair[0] < pair[1]));
        let replay = events_after(&brain, thread, "exe_1", ids[0]).await;
        assert_eq!(event_ids(&replay), ids[1..]);
        assert!(!replay.contains("event: session.user_message"));
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn resumed_sse_matches_the_full_stream_byte_for_byte() {
        let (brain, _, _) = brain_with_cells(None).await;
        let thread = "api:acl_abc:resume";
        let mut previous = 0;
        for id in ["one", "two", "three"] {
            assert_eq!(brain.submit(thread, id, None).await.0, 200);
            let full = events(&brain, thread, id).await;
            let ids: Vec<u64> = full
                .lines()
                .filter_map(|line| line.strip_prefix("id: "))
                .map(|s| s.parse().unwrap())
                .collect();
            assert!(ids.len() > 2);
            if previous != 0 {
                assert_eq!(events_after(&brain, thread, id, previous).await, full);
                // Resume inside the multi-event opening of this execution.
                let suffix = full.splitn(3, "\n\n").nth(2).unwrap();
                assert_eq!(events_after(&brain, thread, id, ids[1]).await, suffix);
            }
            previous = ids.last().unwrap() | (crate::projector::EVENTS_PER_ENTRY - 1);
        }
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn security_denied_model_cannot_pin_or_submit_a_turn() {
        let allowed = worker::AllowedBackends::parse(Some("codex"), None).unwrap();
        let brain = brain_with_tracer(
            "http://127.0.0.1:1",
            "http://127.0.0.1:1",
            None,
            None,
            allowed,
        )
        .await;
        let thread = "slack:T:C:restricted";
        for model in ["neon", "claude-sonnet-4-6"] {
            let body = json!({
                "request_id": "denied", "system_prompt": "should not be pinned",
                "input_line": {"type": "user", "model": model, "message": {"content": "hello"}}
            });
            let (status, _) = brain.submit_body(thread, body).await;
            assert_eq!(status, 403);
            assert!(
                brain
                    .sessions
                    .resolve(thread)
                    .await
                    .unwrap()
                    .system_prompt
                    .is_none()
            );
        }
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn security_interrupt_checks_the_running_client() {
        for owner in [None, Some("acl_a")] {
            let gate = std::sync::Arc::new(tokio::sync::Semaphore::new(0));
            let (brain, _, bodies) = brain_with_cells(Some(gate.clone())).await;
            let thread = "slack:T:C:8";
            let input = json!({"type":"user","message":{"content":[{"type":"text","text":"hi"}]}});
            let turn = json!({
                "request_id": "exe_owner", "input_line": input,
                "metadata": {"api_client_id": owner}
            });
            assert_eq!(brain.submit_body(thread, turn).await.0, 200);
            tokio::time::timeout(Duration::from_secs(30), async {
                while bodies.lock().unwrap().is_empty() {
                    tokio::time::sleep(Duration::from_millis(20)).await;
                }
            })
            .await
            .unwrap();
            let interrupt = async |id: &str| {
                brain
                    .client
                    .post(format!("{}/v1/threads/{thread}/interrupt", brain.url))
                    .header(AUTHORIZATION, brain.auth_header(thread))
                    .json(&json!({"api_client_id":id}))
                    .send()
                    .await
                    .unwrap()
                    .status()
            };
            let steer = async |caller: Option<&str>| {
                let body = json!({
                    "request_id": "steer", "steer": true, "input_line": input,
                    "metadata": {"api_client_id": caller}
                });
                brain.submit_body(thread, body).await.0
            };
            let status: Value = brain
                .client
                .get(format!("{}/v1/threads/{thread}", brain.url))
                .header(AUTHORIZATION, brain.auth_header(thread))
                .send()
                .await
                .unwrap()
                .json()
                .await
                .unwrap();
            assert_eq!(status["running"], "exe_owner");
            assert_eq!(status["started_by_api_client"] == true, owner.is_some());
            assert_eq!(steer(Some("acl_b")).await, 409);
            assert_eq!(steer(None).await, 409);
            if owner.is_some() {
                assert_eq!(steer(owner).await, 200);
            }
            assert_eq!(interrupt("acl_b").await, 403);
            if let Some(id) = owner {
                assert_eq!(interrupt(id).await, 200);
            }
            gate.add_permits(10);
        }
    }

    /// A stop that names a turn reaches only that turn, even if it ends after
    /// the stop found it running. One that names none stops the current turn.
    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn a_named_stop_never_reaches_another_turn() {
        let gate = std::sync::Arc::new(tokio::sync::Semaphore::new(0));
        let (brain, _, _) = brain_with_cells(Some(gate.clone())).await;
        let thread = "slack:T:C:9";
        let stop = async |body: Value| {
            let response = brain
                .client
                .post(format!("{}/v1/threads/{thread}/interrupt", brain.url))
                .header(AUTHORIZATION, brain.auth_header(thread))
                .json(&body)
                .send()
                .await
                .unwrap();
            let status = response.status().as_u16();
            (status, response.json::<Value>().await.unwrap())
        };
        let running = async |id: &str| {
            tokio::time::timeout(Duration::from_secs(30), async {
                loop {
                    let status: Value = brain
                        .client
                        .get(format!("{}/v1/threads/{thread}", brain.url))
                        .header(AUTHORIZATION, brain.auth_header(thread))
                        .send()
                        .await
                        .unwrap()
                        .json()
                        .await
                        .unwrap();
                    if status["running"] == id {
                        break;
                    }
                    tokio::time::sleep(Duration::from_millis(20)).await;
                }
            })
            .await
            .unwrap_or_else(|_| panic!("{id} never ran"));
        };
        let nothing = (200, json!({"interrupted": false, "request_id": null}));
        let (first, second, third) = ("exe_late_stop", "exe_second", "exe_third");

        assert_eq!(brain.submit(thread, first, None).await.0, 200);
        running(first).await;
        assert_eq!(brain.submit(thread, second, None).await.0, 200);
        // The second turn is still queued, so it is not what is running.
        assert_eq!(stop(json!({"execution_id": second})).await, nothing);

        // The first turn ends, and the second starts, after the stop found it.
        let end_first = async {
            crate::worker::STOP_CHECKED.notified().await;
            gate.add_permits(1);
        };
        let (late, ()) = tokio::time::timeout(Duration::from_secs(30), async {
            tokio::join!(stop(json!({"execution_id": first})), end_first)
        })
        .await
        .expect("the late stop is answered");
        assert_eq!(late, nothing);
        running(second).await;
        assert_eq!(stop(json!({"execution_id": first})).await, nothing);

        // Naming the running turn gives a stranger no right to stop it.
        let stranger = json!({"execution_id": second, "api_client_id": "acl_b"});
        assert_eq!(stop(stranger).await.0, 403);
        let stopped = json!({"interrupted": true, "request_id": second});
        assert_eq!(stop(json!({"execution_id": second})).await, (200, stopped));
        let stream = events(&brain, thread, second).await;
        assert!(
            stream.contains("event: session.execution_cancelled"),
            "{stream}"
        );
        let stream = events(&brain, thread, first).await;
        assert!(
            stream.contains("event: session.execution_completed"),
            "{stream}"
        );

        assert_eq!(brain.submit(thread, third, None).await.0, 200);
        running(third).await;
        let stopped = json!({"interrupted": true, "request_id": third});
        assert_eq!(stop(json!({})).await, (200, stopped));
    }

    /// One person owns a turn from both surfaces, and nobody else can touch it.
    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn a_verified_requester_controls_their_turn_from_slack_and_an_api_client() {
        let slack = json!({"slack_team_id":"T1","slack_user_id":"U1"});
        let client = json!({"api_client_id":"acl_a"});
        for (owner, other) in [(&slack, &client), (&client, &slack)] {
            let gate = std::sync::Arc::new(tokio::sync::Semaphore::new(0));
            let (brain, _, bodies) = brain_with_cells(Some(gate.clone())).await;
            let thread = "slack:T1:D1:8";
            let grant = TurnGrant {
                principal: "prn_channel".into(),
                fallback_principal: None,
                requester: Some("prn_ada".into()),
                thread_key: thread.into(),
                execution_id: "exe_1".into(),
                tools: ToolPolicy::default(),
                as_of: None,
            };
            let (token, _) = brain.signer.sign(&grant, now()).unwrap();
            let input = json!({"type":"user","message":{"content":[{"type":"text","text":"hi"}]}});
            let turn = json!({"request_id":"exe_1","tool_token":token,"metadata":owner,"input_line":input});
            assert_eq!(brain.submit_body(thread, turn).await.0, 200);
            tokio::time::timeout(Duration::from_secs(30), async {
                while bodies.lock().unwrap().is_empty() {
                    tokio::time::sleep(Duration::from_millis(20)).await;
                }
            })
            .await
            .unwrap();
            let steer = async |id: &str, requester: &str| {
                let grant = TurnGrant {
                    requester: Some(requester.into()),
                    execution_id: id.into(),
                    ..grant.clone()
                };
                let (token, _) = brain.signer.sign(&grant, now()).unwrap();
                let body = json!({"request_id":id,"steer":true,"requester":requester,
                    "tool_token":token,"metadata":other,"input_line":input});
                brain.submit_body(thread, body).await.0
            };
            assert_eq!(steer("exe_2", "prn_grace").await, 409);
            assert_eq!(steer("exe_2", "prn_ada").await, 200);

            let interrupt = async |body: Value| {
                brain
                    .client
                    .post(format!("{}/v1/threads/{thread}/interrupt", brain.url))
                    .header(AUTHORIZATION, brain.auth_header(thread))
                    .json(&body)
                    .send()
                    .await
                    .unwrap()
                    .status()
            };
            let grace = json!({"api_client_id":"acl_a","requester":"prn_grace"});
            assert_eq!(interrupt(grace).await, 403);
            // Slack keeps its shared stop for turns Slack started.
            let slack_owned = owner == &slack;
            for stranger in ["prn_grace", ""] {
                if !slack_owned {
                    assert_eq!(interrupt(json!({"requester":stranger})).await, 403);
                }
            }
            let ada = if slack_owned {
                json!({"api_client_id":"acl_a","requester":"prn_ada"})
            } else {
                json!({"requester":"prn_ada"})
            };
            assert_eq!(interrupt(ada).await, 200);
            gate.add_permits(10);
        }
    }

    /// A teammate joins during a real call. Both calls use the same room authority.
    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn a_teammate_joins_a_turn_by_the_same_rule_in_every_chat() {
        for (thread, metadata, bens) in [
            (
                "slack:T1:C1:8",
                json!({"slack_team_id":"T1","slack_user_id":"U1"}),
                json!({"slack_team_id":"T1","slack_user_id":"U2"}),
            ),
            // A private channel.
            (
                "slack:T1:G1:8",
                json!({"slack_team_id":"T1","slack_user_id":"U1"}),
                json!({"slack_team_id":"T1","slack_user_id":"U2"}),
            ),
            (
                "api:acl_a:s:room",
                json!({"api_client_id":"acl_a","account_approver":{"principal":"prn_ada"}}),
                json!({"api_client_id":"acl_a","account_approver":{"principal":"prn_ben"}}),
            ),
        ] {
            let (called, mut calls) = tokio::sync::mpsc::unbounded_channel();
            let gate = std::sync::Arc::new(tokio::sync::Semaphore::new(0));
            let cell = {
                let gate = gate.clone();
                move |headers: axum::http::HeaderMap| {
                    let (gate, called) = (gate.clone(), called.clone());
                    async move {
                        let token = headers[AUTHORIZATION].to_str().unwrap();
                        let token = token.strip_prefix("Bearer ").unwrap();
                        called
                            .send(crate::user_input::decode_jwt_claims(token))
                            .unwrap();
                        gate.acquire().await.unwrap().forget();
                        Json(json!({"ok":true,"result":1,"logs":[],
                            "trace_scope":"private","personal_access":false}))
                    }
                }
            };
            let router = axum::Router::new().route("/v1/exec", axum::routing::post(cell));
            let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
            let executor = format!("http://{}/", listener.local_addr().unwrap());
            tokio::spawn(async move { axum::serve(listener, router).await });
            let (model, _) = model_server(None).await;
            let brain = brain_with(&model, &executor, None).await;

            let sign = |id: &str, requester: Option<&str>, issued: i64| {
                let grant = TurnGrant {
                    principal: "prn_channel".into(),
                    fallback_principal: None,
                    requester: requester.map(str::to_owned),
                    thread_key: thread.into(),
                    execution_id: id.into(),
                    tools: ToolPolicy::default(),
                    as_of: None,
                };
                let hosts = requester.map(|_| "gmail.googleapis.com".to_owned());
                let hosts = Some(hosts.into_iter().collect());
                let signer = &brain.signer;
                signer
                    .sign_with_private_hosts(&grant, hosts, issued)
                    .unwrap()
                    .0
            };
            let input = json!({"type":"user","message":{"content":[{"type":"text","text":"hi"}]}});
            let turn = json!({"request_id":"exe_1","input_line":input,
                "tool_token":sign("exe_1", None, now()),"metadata":metadata});
            assert_eq!(brain.submit_body(thread, turn).await.0, 200);
            let mut next_call = async || {
                let call = tokio::time::timeout(Duration::from_secs(30), calls.recv()).await;
                call.expect("a cell runs").unwrap().unwrap()
            };
            assert_eq!(next_call().await.requester, None, "{thread}");

            let message = |id: &str, steer: bool, teammate: bool| {
                let mut metadata = bens.clone();
                if teammate {
                    metadata["teammate"] = json!(true);
                }
                let later = now() + 5;
                if steer {
                    metadata["steer_execution_id"] = json!("exe_1");
                    metadata["running_turn_tokens"] =
                        json!({"execution_id":"exe_1","tool_token":sign("exe_1", None, later)});
                    metadata["magnify_note"] = json!({"name":format!("Ben {id}")});
                }
                let mut line = input.clone();
                line["client_user_message_id"] = json!("msg_2");
                json!({"request_id":id,"steer":steer,"input_line":line,
                    "tool_token":sign(id, None, now()),"metadata":metadata})
            };
            // An outsider, or an api-rs that does not say who is a teammate.
            assert_eq!(
                brain
                    .submit_body(thread, message("exe_2", true, false))
                    .await
                    .0,
                409
            );
            // The runtime saw a different execution when it generated this steer.
            let mut stale = message("exe_2", true, true);
            stale["metadata"]["steer_execution_id"] = json!("earlier");
            let (status, body) = brain.submit_body(thread, stale).await;
            assert_eq!((status, &body["code"]), (409, &json!("target_ended")));
            // The refused id was never stored, so it can still join, or run on its own.
            let (status, body) = brain
                .submit_body(thread, message("exe_2", true, true))
                .await;
            assert_eq!(
                (status, &body["steered"]),
                (200, &json!(true)),
                "{thread} {body}"
            );
            gate.add_permits(10);
            let next = next_call().await;
            assert_eq!(
                (next.requester, next.private_hosts),
                (None, Some(vec![])),
                "{thread}"
            );
            assert_eq!(next.execution_id, "exe_1");
            let stream = events(&brain, thread, "exe_1").await;
            assert!(stream.contains("The answer is 42."), "{stream}");
            // Stored with the message, and told to this turn's followers once read.
            assert_eq!(
                stream.matches("session.steering_delivered").count(),
                1,
                "{stream}"
            );
            assert_eq!(
                stream
                    .matches(r#""magnify_note":{"name":"Ben exe_2"}"#)
                    .count(),
                1,
                "{stream}"
            );

            let replay: Value = brain
                .client
                .get(format!("{}/v1/threads/{thread}?input=exe_2", brain.url))
                .header(AUTHORIZATION, brain.auth_header(thread))
                .send()
                .await
                .unwrap()
                .json()
                .await
                .unwrap();
            assert_eq!(
                replay["receipt"],
                json!({"kind":"steer", "message_id":"msg_2",
                "target":"exe_1", "started_by_api_client": thread.starts_with("api:")})
            );

            // The turn is over, so nothing takes another message.
            assert_eq!(
                brain
                    .submit_body(thread, message("exe_3", true, true))
                    .await
                    .0,
                409
            );
            let (status, body) = brain
                .submit_body(thread, message("exe_3", false, true))
                .await;
            assert_eq!((status, &body["created"]), (200, &json!(true)), "{body}");
            assert_eq!(next_call().await.requester, None, "{thread}");
            let stream = events(&brain, thread, "exe_3").await;
            assert!(stream.contains("The answer is 42."), "{stream}");
        }
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn live_speaker_survives_only_its_own_proved_steers() {
        for other in [Some("prn_grace"), None] {
            let gate = std::sync::Arc::new(tokio::sync::Semaphore::new(0));
            let (brain, _, bodies) = brain_with_cells(Some(gate.clone())).await;
            let thread = "api:acl_a:s:room";
            let submit = async |id: &str, speaker: Option<&str>| {
                let grant = TurnGrant {
                    principal: "prn_room".into(),
                    fallback_principal: None,
                    requester: None,
                    thread_key: thread.into(),
                    execution_id: id.into(),
                    tools: ToolPolicy::default(),
                    as_of: None,
                };
                let token = brain
                    .signer
                    .sign_with_private_hosts(&grant, Some(vec![]), now())
                    .unwrap()
                    .0;
                brain.submit_body(thread,json!({"request_id":id,"steer":id!="exe_1","tool_token":token,
                    "metadata":{"api_client_id":"acl_a","turn_speaker":speaker},
                    "input_line":{"type":"user","message":{"content":[{"type":"text","text":id}]}}})).await
            };
            let speaker = async || {
                let status: Value = brain
                    .client
                    .get(format!("{}/v1/threads/{thread}", brain.url))
                    .header(AUTHORIZATION, brain.auth_header(thread))
                    .send()
                    .await
                    .unwrap()
                    .json()
                    .await
                    .unwrap();
                assert_eq!(status["running"], "exe_1");
                assert!(status.get("slack_caller").is_none());
                status["speaker"].clone()
            };
            assert_eq!(submit("exe_1", Some("prn_ada")).await.0, 200);
            tokio::time::timeout(Duration::from_secs(30), async {
                while bodies.lock().unwrap().is_empty() {
                    tokio::time::sleep(Duration::from_millis(20)).await;
                }
            })
            .await
            .unwrap();
            assert_eq!(speaker().await, "prn_ada");
            for (id, from, expected) in [
                ("exe_2", Some("prn_ada"), json!("prn_ada")),
                ("exe_3", other, Value::Null),
                ("exe_4", Some("prn_ada"), Value::Null),
            ] {
                let (status, body) = submit(id, from).await;
                assert_eq!((status, &body["steered"]), (200, &json!(true)));
                assert_eq!(speaker().await, expected);
            }
            gate.add_permits(10);
        }
    }

    /// Ada starts a Slack turn and steers it from Magnify. The turn gives up
    /// her Slack requester access, keeps her speaker in the same write, clears
    /// it when Ben joins, and never restores it once gone.
    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn same_person_steering_slack_turn_from_magnify_keeps_speaker_and_room_access() {
        let (called, mut calls) = tokio::sync::mpsc::unbounded_channel();
        let gate = std::sync::Arc::new(tokio::sync::Semaphore::new(0));
        let cell = {
            let gate = gate.clone();
            move |headers: axum::http::HeaderMap| {
                let (gate, called) = (gate.clone(), called.clone());
                async move {
                    let token = headers[AUTHORIZATION].to_str().unwrap();
                    let token = token.strip_prefix("Bearer ").unwrap();
                    called
                        .send(crate::user_input::decode_jwt_claims(token))
                        .unwrap();
                    gate.acquire().await.unwrap().forget();
                    Json(json!({"ok":true,"result":1,"logs":[],
                        "trace_scope":"private","personal_access":false}))
                }
            }
        };
        let router = axum::Router::new().route("/v1/exec", axum::routing::post(cell));
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let executor = format!("http://{}/", listener.local_addr().unwrap());
        tokio::spawn(async move { axum::serve(listener, router).await });
        let (model, _) = model_server(None).await;
        let brain = brain_with(&model, &executor, None).await;
        let thread = "slack:T1:C1:8";
        let sign = |id: &str, requester: Option<&str>, issued: i64| {
            let grant = TurnGrant {
                principal: "prn_channel".into(),
                fallback_principal: None,
                requester: requester.map(str::to_owned),
                thread_key: thread.into(),
                execution_id: id.into(),
                tools: ToolPolicy::default(),
                as_of: None,
            };
            let hosts = requester.map(|_| "gmail.googleapis.com".to_owned());
            let hosts = Some(hosts.into_iter().collect());
            brain
                .signer
                .sign_with_private_hosts(&grant, hosts, issued)
                .unwrap()
                .0
        };
        let speaker = async || {
            let status: Value = brain
                .client
                .get(format!("{}/v1/threads/{thread}", brain.url))
                .header(AUTHORIZATION, brain.auth_header(thread))
                .send()
                .await
                .unwrap()
                .json()
                .await
                .unwrap();
            assert_eq!(status["running"], "exe_1");
            if status["speaker"].is_null() {
                assert!(status.get("slack_caller").is_none());
            } else {
                assert_eq!(
                    status["slack_caller"],
                    json!({"Slack":{"team":"T1","user":"U1"}})
                );
            }
            status["speaker"].clone()
        };
        let input = json!({"type":"user","message":{"content":[{"type":"text","text":"hi"}]}});
        let start = json!({"request_id":"exe_1","input_line":input,
            "tool_token":sign("exe_1", None, now()),
            "metadata":{"slack_team_id":"T1","slack_user_id":"U1","turn_speaker":"prn_ada"}});
        assert_eq!(brain.submit_body(thread, start).await.0, 200);
        let first = tokio::time::timeout(Duration::from_secs(30), calls.recv())
            .await
            .expect("first cell runs")
            .unwrap()
            .unwrap();
        assert_eq!(first.requester, None);
        assert_eq!(speaker().await, "prn_ada");

        let magnify_steer = |id: &str, who: &str, offset: i64| {
            let room = sign("exe_1", None, now() + offset);
            json!({"request_id":id,"steer":true,"input_line":input,
                "tool_token":sign(id, None, now() + offset),
                "metadata":{"api_client_id":"acl_a","turn_speaker":who,"teammate":true,
                    "running_turn_tokens":{"execution_id":"exe_1","tool_token":room}}})
        };
        // Ada steers from Magnify: room credentials and speaker stay the same.
        let (status, body) = brain
            .submit_body(thread, magnify_steer("exe_2", "prn_ada", 5))
            .await;
        assert_eq!((status, &body["steered"]), (200, &json!(true)), "{body}");
        assert_eq!(speaker().await, "prn_ada");

        // Ben steers from Magnify: speaker clears to null.
        let (status, body) = brain
            .submit_body(thread, magnify_steer("exe_3", "prn_ben", 10))
            .await;
        assert_eq!((status, &body["steered"]), (200, &json!(true)), "{body}");
        assert_eq!(speaker().await, Value::Null);

        // Ada steers again from Magnify: cleared speaker never comes back.
        let (status, body) = brain
            .submit_body(thread, magnify_steer("exe_4", "prn_ada", 15))
            .await;
        assert_eq!((status, &body["steered"]), (200, &json!(true)), "{body}");
        assert_eq!(speaker().await, Value::Null);

        gate.add_permits(10);
        let next = tokio::time::timeout(Duration::from_secs(30), calls.recv())
            .await
            .expect("second cell runs")
            .unwrap()
            .unwrap();
        assert_eq!((next.requester, next.private_hosts), (None, Some(vec![])));
    }

    /// A shared turn holds nothing of the person who started it, so a teammate
    /// can add to it whoever has linked accounts. Trace redaction may still
    /// hide every host, including when the host lookup failed.
    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn a_teammate_steers_a_shared_account_turn() {
        let ada = json!({"principal":"prn_ada","accounts":[],"expires_at":i64::MAX});
        for (owner, sender) in [
            (ada.clone(), json!({"principal":"prn_grace"})),
            (ada.clone(), Value::Null),
            (Value::Null, json!({"principal":"prn_grace"})),
            // Nobody is linked, so the turn holds only what the sender also has.
            (Value::Null, Value::Null),
        ] {
            for hosts in [
                None,
                Some(vec!["gmail.googleapis.com"]),
                Some(vec!["*"]),
                Some(vec![]),
            ] {
                let gate = std::sync::Arc::new(tokio::sync::Semaphore::new(0));
                let (brain, _, bodies) = brain_with_cells(Some(gate.clone())).await;
                let thread = "api:acl_a:s:room";
                let sign = |id: &str, issued: i64| {
                    let grant = TurnGrant {
                        principal: "prn_shared".into(),
                        fallback_principal: None,
                        requester: None,
                        thread_key: thread.into(),
                        execution_id: id.into(),
                        tools: ToolPolicy::default(),
                        as_of: None,
                    };
                    let hosts = hosts
                        .as_ref()
                        .map(|hosts| hosts.iter().map(|host| (*host).to_owned()).collect());
                    brain
                        .signer
                        .sign_with_private_hosts(&grant, hosts, issued)
                        .unwrap()
                        .0
                };
                let metadata = |client: &str, approver: &Value| {
                    let mut fields = json!({"api_client_id": client});
                    if !approver.is_null() {
                        fields["account_approver"] = approver.clone();
                    }
                    fields
                };
                let input =
                    json!({"type":"user","message":{"content":[{"type":"text","text":"hi"}]}});
                let turn = json!({"request_id":"exe_1","tool_token":sign("exe_1", now()),
                    "metadata":metadata("acl_a", &owner),"input_line":input});
                let (status, body) = brain.submit_body(thread, turn).await;
                assert_eq!(status, 200, "{body}");
                tokio::time::timeout(Duration::from_secs(30), async {
                    while bodies.lock().unwrap().is_empty() {
                        tokio::time::sleep(Duration::from_millis(20)).await;
                    }
                })
                .await
                .unwrap();
                let steer = async |id: &str, client: &str, approver: &Value, teammate: bool| {
                    let mut fields = metadata(client, approver);
                    if teammate {
                        fields["teammate"] = json!(true);
                    }
                    fields["running_turn_tokens"] =
                        json!({"execution_id":"exe_1","tool_token":sign("exe_1", now() + 5)});
                    brain
                        .submit_body(
                            thread,
                            json!({"request_id":id,"steer":true,"tool_token":sign(id, now()),
                                "metadata":fields,"input_line":input}),
                        )
                        .await
                };
                // Another client is refused even on a shared turn, and so is an
                // identity that is not a principal.
                assert_eq!(steer("exe_2", "acl_b", &sender, false).await.0, 409);
                assert_eq!(steer("exe_2", "acl_a", &json!({}), false).await.0, 409);
                assert_eq!(
                    steer("exe_2", "acl_a", &json!({"principal":7}), false)
                        .await
                        .0,
                    409
                );
                // The first steer renews the turn's token. The second still joins.
                for id in ["exe_2", "exe_3"] {
                    let (status, body) = steer(id, "acl_a", &sender, true).await;
                    assert_eq!((status, &body["steered"]), (200, &json!(true)), "{body}");
                }
                gate.add_permits(10);
            }
        }
    }

    /// A private chat takes only its owner, even if a caller marks the
    /// sender as a teammate. Trace classification cannot turn it into a room.
    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn only_its_owner_steers_a_private_turn() {
        for (hosts, teammate) in [(Some(Vec::new()), false), (None, true)] {
            let gate = std::sync::Arc::new(tokio::sync::Semaphore::new(0));
            let (brain, _, bodies) = brain_with_cells(Some(gate.clone())).await;
            let thread = format!("api:acl_a:p:{}", uuid::Uuid::new_v4());
            let submit = async |id: &str, steer: bool, approver: Value, teammate: bool| {
                let grant = TurnGrant {
                    principal: "prn_shared".into(),
                    fallback_principal: None,
                    requester: None,
                    thread_key: thread.clone(),
                    execution_id: id.into(),
                    tools: ToolPolicy::default(),
                    as_of: None,
                };
                let token = brain
                    .signer
                    .sign_with_private_hosts(&grant, hosts.clone(), now())
                    .unwrap()
                    .0;
                let mut metadata = json!({"api_client_id":"acl_a"});
                if !approver.is_null() {
                    metadata["account_approver"] = approver;
                }
                if teammate {
                    metadata["teammate"] = json!(true);
                }
                let input = json!({"type":"user","client_user_message_id":id,
                "message":{"content":[{"type":"text","text":"hi"}]}});
                brain
                    .submit_body(
                        &thread,
                        json!({"request_id":id,"steer":steer,"tool_token":token,
                        "metadata":metadata,"input_line":input}),
                    )
                    .await
            };
            let ada = json!({"principal":"prn_ada","accounts":[],"expires_at":i64::MAX});
            assert_eq!(submit("exe_1", false, ada, false).await.0, 200);
            tokio::time::timeout(Duration::from_secs(30), async {
                while bodies.lock().unwrap().is_empty() {
                    tokio::time::sleep(Duration::from_millis(20)).await;
                }
            })
            .await
            .unwrap();
            for other in [json!({"principal":"prn_grace"}), Value::Null] {
                let (status, body) = submit("exe_2", true, other, teammate).await;
                assert_eq!(status, 409, "{body}");
                assert_eq!(body["error"], "account turns require a separate input");
            }
            let (status, body) = submit("exe_3", true, json!({"principal":"prn_ada"}), false).await;
            assert_eq!((status, &body["steered"]), (200, &json!(true)), "{body}");
            gate.add_permits(10);
        }
        // An owner whose turn has no approver still steers it.
        let gate = std::sync::Arc::new(tokio::sync::Semaphore::new(0));
        let (brain, _, bodies) = brain_with_cells(Some(gate.clone())).await;
        let thread = format!("api:acl_a:p:{}", uuid::Uuid::new_v4());
        let submit = async |id: &str, client: &str, approver: Value| {
            let grant = TurnGrant {
                principal: "prn_shared".into(),
                fallback_principal: None,
                requester: None,
                thread_key: thread.clone(),
                execution_id: id.into(),
                tools: ToolPolicy::default(),
                as_of: None,
            };
            let token = brain.signer.sign(&grant, now()).unwrap().0;
            let mut metadata = json!({"api_client_id":client});
            if !approver.is_null() {
                metadata["account_approver"] = approver;
            }
            let input = json!({"type":"user","client_user_message_id":id,
                "message":{"content":[{"type":"text","text":"hi"}]}});
            brain
                .submit_body(
                    &thread,
                    json!({"request_id":id,"steer":id != "exe_1","tool_token":token,
                        "metadata":metadata,"input_line":input}),
                )
                .await
        };
        assert_eq!(submit("exe_1", "acl_a", Value::Null).await.0, 200);
        tokio::time::timeout(Duration::from_secs(30), async {
            while bodies.lock().unwrap().is_empty() {
                tokio::time::sleep(Duration::from_millis(20)).await;
            }
        })
        .await
        .unwrap();
        let ada = || json!({"principal":"prn_ada"});
        assert_eq!(submit("exe_2", "acl_b", ada()).await.0, 409);
        let (status, body) = submit("exe_3", "acl_a", ada()).await;
        assert_eq!((status, &body["steered"]), (200, &json!(true)), "{body}");
        gate.add_permits(10);
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn a_read_pass_runs_only_with_the_turn_it_was_signed_for() {
        let gate = std::sync::Arc::new(tokio::sync::Semaphore::new(0));
        let (brain, _, _) = brain_with_cells(Some(gate.clone())).await;
        let binding = "a".repeat(64);
        let pass = |thread: &str, owner: &str| {
            brain
                .signer
                .sign_read_pass(thread, owner, "one", &binding, i64::MAX, now())
                .unwrap()
        };
        let legacy = |thread: &str, owner: &str, channel: Option<&str>| {
            brain
                .signer
                .sign_legacy_read_pass(thread, owner, "one", &binding, channel, i64::MAX, now())
                .unwrap()
        };
        let id = uuid::Uuid::new_v4();
        let [personal, shared, case, other] =
            ["p", "s", "case", "p-other"].map(|kind| match kind {
                "case" => format!("api:acl_a:case:{id}:inq_1"),
                "p-other" => format!("api:acl_a:p:{}", uuid::Uuid::new_v4()),
                kind => format!("api:acl_a:{kind}:{id}"),
            });
        for disallowed in [&shared, &case] {
            assert!(
                brain
                    .signer
                    .sign_read_pass(disallowed, "prn_ada", "one", &binding, i64::MAX, now())
                    .is_err()
            );
        }
        let submit = async |thread: &str, request: &str, steer: bool, pass: String| {
            let grant = TurnGrant {
                principal: "prn_shared".into(),
                fallback_principal: None,
                requester: None,
                thread_key: thread.into(),
                execution_id: request.into(),
                tools: ToolPolicy::default(),
                as_of: None,
            };
            let tool_token = brain.signer.sign(&grant, now()).unwrap().0;
            let input = json!({"type":"user","client_user_message_id":request,
                "message":{"content":[{"type":"text","text":"hi"}]}});
            brain
                .submit_body(
                    thread,
                    json!({"request_id":request,"steer":steer,"tool_token":tool_token,"input_line":input,
                        "metadata":{"api_client_id":"acl_a","account_approver":{"principal":"prn_ada",
                            "accounts":[{"app":"slack","binding":binding}],"expires_at":i64::MAX,
                            "read_pass":pass}}}),
                )
                .await
                .0
        };
        let approval = brain
            .signer
            .sign_approval(&personal, "prn_ada", "one", &binding, &binding, now())
            .unwrap();
        for (thread, bad) in [
            (&personal, pass(&other, "prn_ada")),
            (&personal, pass(&personal, "prn_grace")),
            (&personal, approval),
            (&personal, legacy(&personal, "prn_ada", Some("partner-x"))),
            // A valid signature cannot make a shared chat private.
            (&shared, legacy(&shared, "prn_ada", None)),
            (&shared, legacy(&shared, "prn_ada", Some("partner-x"))),
            (&case, legacy(&case, "prn_ada", Some("partner-x"))),
        ] {
            assert_eq!(submit(thread, "exe_bad", false, bad).await, 400);
        }
        for thread in [&personal, &other] {
            let good = || pass(thread, "prn_ada");
            assert_eq!(submit(thread, "exe_1", false, good()).await, 200);
            assert_eq!(submit(thread, "exe_2", true, good()).await, 400);
        }
        gate.add_permits(10);
    }

    /// A question has no time limit, so a teammate must be able to move on
    /// without the person who was asked.
    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn a_teammate_closes_an_open_question_in_a_shared_turn() {
        let (model, _) = model_server(None).await;
        let brain = brain_with(&model, "http://127.0.0.1:1", None).await;
        let thread = "api:acl_a:s:room";
        let sign = |id: &str, issued: i64| {
            let grant = TurnGrant {
                principal: "prn_shared".into(),
                fallback_principal: None,
                requester: None,
                thread_key: thread.into(),
                execution_id: id.into(),
                tools: ToolPolicy::default(),
                as_of: None,
            };
            brain
                .signer
                .sign_with_private_hosts(&grant, Some(vec![]), issued)
                .unwrap()
                .0
        };
        let ada = json!({"principal":"prn_ada","accounts":[],"expires_at":i64::MAX});
        let input =
            json!({"type":"user","message":{"content":[{"type":"text","text":"Help choose"}]}});
        let turn = json!({"request_id":"exe_1","supports_user_input":true,"requester_user_id":"prn_ada",
            "tool_token":sign("exe_1", now()),"input_line":input,
            "metadata":{"api_client_id":"acl_a","account_approver":ada}});
        assert_eq!(brain.submit_body(thread, turn).await.0, 200);
        let root = format!("{}/v1/threads/{thread}/user-input", brain.url);
        let list = async || {
            brain
                .client
                .get(&root)
                .header(AUTHORIZATION, brain.auth_header(thread))
                .send()
                .await
                .unwrap()
                .json::<Value>()
                .await
                .unwrap()
        };
        tokio::time::timeout(Duration::from_secs(20), async {
            while list().await["requests"][0]["status"] != "pending" {
                tokio::time::sleep(Duration::from_millis(20)).await;
            }
        })
        .await
        .expect("the turn asks prn_ada");

        let steer = json!({"request_id":"exe_2","steer":true,"tool_token":sign("exe_2", now()),
            "input_line":{"type":"user","message":{"content":[{"type":"text","text":"decision withdrawn"}]}},
            "metadata":{"api_client_id":"acl_a","teammate":true,"account_approver":{"principal":"prn_grace"},
                "running_turn_tokens":{"execution_id":"exe_1","tool_token":sign("exe_1", now() + 5)}}});
        let (status, body) = brain.submit_body(thread, steer).await;
        assert_eq!((status, &body["steered"]), (200, &json!(true)), "{body}");
        let replay = events(&brain, thread, "exe_1").await;
        let resolved = replay.find("event: session.user_input.resolved").unwrap();
        assert!(replay[resolved..].contains("\"reason\":\"cancelled\""));
        assert!(replay[resolved..].contains("event: session.execution_completed"));
        assert_eq!(list().await, json!({"requests": []}));
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn steer_requires_the_running_requester_before_inbox_submission() {
        for requester in [Some("prn_ada"), None] {
            let gate = std::sync::Arc::new(tokio::sync::Semaphore::new(0));
            let (brain, _, bodies) = brain_with_cells(Some(gate.clone())).await;
            let thread = "slack:T:D1:8";
            let grant = TurnGrant {
                principal: "prn_channel".into(),
                fallback_principal: None,
                requester: requester.map(str::to_owned),
                thread_key: thread.into(),
                execution_id: "exe_1".into(),
                tools: ToolPolicy::default(),
                as_of: None,
            };
            let (token, _) = brain.signer.sign(&grant, now()).unwrap();
            // An unsigned field on a fresh submit cannot replace the signed claim.
            let input = json!({"type":"user","message":{"content":[{"type":"text","text":"hi"}]}});
            let turn = json!({
                "request_id": "exe_1", "tool_token": token, "requester": "prn_grace",
                "metadata": {"slack_team_id":"T1","slack_user_id":"U1"}, "input_line": input
            });
            assert_eq!(brain.submit_body(thread, turn).await.0, 200);
            tokio::time::timeout(Duration::from_secs(30), async {
                while bodies.lock().unwrap().is_empty() {
                    tokio::time::sleep(Duration::from_millis(20)).await;
                }
            })
            .await
            .unwrap();

            assert!(
                !serde_json::to_string(&*bodies.lock().unwrap())
                    .unwrap()
                    .contains("prn_ada")
            );
            let steer = |speaker: Option<&str>| {
                let grant = TurnGrant {
                    requester: speaker.map(str::to_owned),
                    execution_id: "exe_2".into(),
                    ..grant.clone()
                };
                let (token, _) = brain.signer.sign(&grant, now()).unwrap();
                json!({
                    "request_id": "exe_2", "steer": true, "requester": speaker,
                    "tool_token": token,
                    "metadata": {"principal_id":speaker,"slack_team_id":"T1",
                        "slack_user_id":if speaker == Some("prn_grace") {"U2"} else {"U1"},
                        "slack_display_name":"Ada","slack_user_email":"private",
                        "requester_principal_foreign_id":"private","unknown":"private"},
                    "input_line": input
                })
            };
            assert_eq!(
                brain.submit_body(thread, steer(Some("prn_grace"))).await.0,
                409
            );
            if requester.is_some() {
                assert_eq!(brain.submit_body(thread, steer(None)).await.0, 409);
            }
            if requester.is_none() {
                for metadata in [
                    json!({}),
                    json!({"api_client_id":"acl_b"}),
                    json!({"slack_team_id":"T2","slack_user_id":"U1"}),
                    json!({"slack_team_id":"T1","slack_user_id":"U2"}),
                ] {
                    let mut other = steer(None);
                    other["metadata"] = metadata;
                    assert_eq!(brain.submit_body(thread, other).await.0, 409);
                }
            }
            // A steer may have to run on its own, so it needs its own access,
            // signed for the person who sent it.
            let mut bare = steer(requester);
            bare["tool_token"] = Value::Null;
            assert_eq!(brain.submit_body(thread, bare).await.0, 409);
            let mut borrowed = steer(requester);
            borrowed["tool_token"] = steer(Some("prn_grace"))["tool_token"].clone();
            assert_eq!(brain.submit_body(thread, borrowed).await.0, 409);
            // Nor may any token it brings be another turn's or unverifiable.
            let mut reused = steer(requester);
            reused["tool_token"] = json!(token);
            assert_eq!(brain.submit_body(thread, reused).await.0, 409);
            for field in ["bot_tool_token", "hands_token"] {
                let mut unverifiable = steer(requester);
                unverifiable[field] = json!("junk");
                assert_eq!(brain.submit_body(thread, unverifiable).await.0, 409);
            }
            // Reusing the refused request id proves it never reached the log.
            let (status, body) = brain.submit_body(thread, steer(requester)).await;
            assert_eq!(status, 200, "{body}");
            assert_eq!(body["created"], true);
            assert_eq!(body["steered"], true);
            // A folded steer has no execution stream of its own. Follow the session.
            let mut response = brain
                .client
                .get(format!("{}/v1/threads/{thread}/events", brain.url))
                .header(AUTHORIZATION, brain.auth_header(thread))
                .send()
                .await
                .unwrap();
            let mut stream = String::new();
            tokio::time::timeout(Duration::from_secs(30), async {
                // The user sees their steer even while the provider is blocked.
                while stream.matches("event: session.user_message").count() < 2 {
                    let chunk = response.chunk().await.unwrap().unwrap();
                    stream.push_str(std::str::from_utf8(&chunk).unwrap());
                }
                gate.add_permits(2);
                while !stream.contains("event: session.execution_completed") {
                    let chunk = response.chunk().await.unwrap().unwrap();
                    stream.push_str(std::str::from_utf8(&chunk).unwrap());
                }
            })
            .await
            .unwrap();
            assert_eq!(
                stream.matches("event: session.execution_started").count(),
                1
            );
            assert_eq!(stream.matches("event: session.user_message").count(), 2);
            let steer = stream
                .split("\n\n")
                .find(|frame| frame.contains("exe_2"))
                .unwrap();
            assert!(steer.contains("event: session.user_message"));
            let data = steer
                .lines()
                .find_map(|line| line.strip_prefix("data: "))
                .unwrap();
            let payload: Value = serde_json::from_str(data).unwrap();
            assert_eq!(payload["steered"], true);
            assert_eq!(payload["principal_id"], json!(requester));
            assert_eq!(payload["slack_user_id"], "U1");
            assert_eq!(payload["slack_team_id"], "T1");
            assert_eq!(payload["slack_display_name"], "Ada");
            assert!(!steer.contains("private"));
        }
    }

    /// A running turn's tool calls use its own token, even after another
    /// requester's turn, with a later-expiring token, is queued behind it; the
    /// queued turn then runs with its own.
    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn a_queued_turns_token_does_not_reach_the_running_turn() {
        let gate = std::sync::Arc::new(tokio::sync::Semaphore::new(0));
        let (brain, seen, bodies) = brain_with_cells(Some(std::sync::Arc::clone(&gate))).await;
        let thread = "slack:T:C:8";
        let (first, _) = brain.token(thread, now() - 60);
        let (second, _) = brain.token(thread, now());
        assert_eq!(brain.submit(thread, "exe_1", Some(&first)).await.0, 200);
        tokio::time::timeout(Duration::from_secs(30), async {
            while bodies.lock().unwrap().is_empty() {
                tokio::time::sleep(Duration::from_millis(20)).await;
            }
        })
        .await
        .expect("the first turn reaches the model");

        let (status, body) = brain.submit(thread, "exe_2", Some(&second)).await;
        assert_eq!(status, 200, "{body}");
        assert_eq!(body["steered"], false, "{body}");
        gate.add_permits(2);
        for execution in ["exe_1", "exe_2"] {
            let stream = events(&brain, thread, execution).await;
            assert!(stream.contains("The answer is 42."), "{stream}");
        }
        let seen = seen.lock().unwrap();
        let tokens = seen.iter().map(|entry| entry.1.clone()).collect::<Vec<_>>();
        assert_eq!(
            tokens,
            [format!("Bearer {first}"), format!("Bearer {second}")],
            "each turn used its own token"
        );
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn astra_63_receives_the_entire_in_budget_code_mode_result() {
        use crate::codemode::tests::{Seen, serve};
        let value = format!("{}middle{}", "a".repeat(17_000), "z".repeat(17_000));
        let executor = serve(
            vec![(
                "/v1/exec",
                200,
                json!({"ok": true, "result": value, "logs": []}),
            )],
            &Seen::default(),
        )
        .await;
        for thread in ["slack:T:C:astra", "wf:task:agent:console_workflow"] {
            let (model_url, bodies) = model_server(None).await;
            let brain = brain_with(&model_url, &executor, None).await;
            let (token, _) = brain.token(thread, now());
            let (status, body) = brain.submit_body(thread, json!({
            "request_id": "exe_1",
            "input_line": {"type":"user","model":"gpt-6.3-astra","reasoning":"high",
                           "message":{"content":[{"type":"text","text":"read the result"}]}},
            "tool_token":token
        })).await;
            assert_eq!(status, 200, "{body}");
            assert!(
                events(&brain, thread, "exe_1")
                    .await
                    .contains("session.execution_completed")
            );
            let bodies = bodies.lock().unwrap();
            let last = bodies.last().unwrap();
            assert_eq!(last["model"], "gpt-6.3-astra");
            // Check the SDK's actual DirectOnly inventory, including built-ins and
            // subagents, on both the initial request and a continuation after a tool call.
            for request in bodies.iter() {
                assert_eq!(request["parallel_tool_calls"], false);
                let bytes = serde_json::to_vec(request).unwrap();
                let converted = crate::astra::ordinary(&bytes, false)
                    .unwrap()
                    .expect("current SDK inventory must convert");
                let ordinary: Value = serde_json::from_slice(&converted).unwrap();
                assert_eq!(ordinary["tools"], request["input"][0]["tools"][0]["tools"]);
                assert_eq!(ordinary["parallel_tool_calls"], true);
                // A workflow turn has no automatic delivery, so neither the tool
                // nor the prompt offers it.
                let execute = ordinary["tools"]
                    .as_array()
                    .unwrap()
                    .iter()
                    .find(|tool| tool["name"] == "centaur_execute")
                    .unwrap();
                let automatic = !thread.starts_with("wf:");
                assert_eq!(
                    execute["parameters"]["properties"].get("attach").is_some(),
                    automatic
                );
                let prompt = developer_texts(request).concat();
                assert_eq!(prompt.contains("is automatic on completion"), automatic);
                assert_eq!(prompt.contains("upload it explicitly"), !automatic);
            }
            assert_eq!(last["reasoning"]["effort"], "high");
            assert!(last.get("service_tier").is_none());
            let result = last["input"]
                .as_array()
                .unwrap()
                .iter()
                .find(|item| item["type"] == "function_call_output")
                .unwrap();
            assert!(result["output"].to_string().contains(&value));
        }
    }

    /// A model's Code Mode call reaches the executor with the turn's token,
    /// its result reaches the model, and the stream shows it as an MCP call.
    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn a_turn_runs_a_cell_through_the_executor() {
        use crate::codemode::tests::{Seen, serve};
        let seen = Seen::default();
        let executor = serve(
            vec![(
                "/v1/exec",
                200,
                json!({"ok": true, "result": {"answer": 42}, "logs": [], "calls": [
                    {"tool":"demo.lookup", "ok":true, "ms":14, "requests":[{"url":"private-request"}]}
                ]}),
            )],
            &seen,
        )
        .await;
        let (model_url, bodies) = model_server(None).await;
        let brain = brain_with(&model_url, &executor, None).await;
        let thread = "slack:T:C:9";
        let (token, _) = brain.token(thread, now());
        let (status, body) = brain.submit(thread, "exe_1", Some(&token)).await;
        assert_eq!(status, 200, "{body}");

        let stream = tokio::time::timeout(
            Duration::from_secs(60),
            brain
                .client
                .get(format!(
                    "{}/v1/threads/{thread}/events?execution_id=exe_1",
                    brain.url
                ))
                .header(AUTHORIZATION, brain.auth_header(thread))
                .send()
                .await
                .unwrap()
                .text(),
        )
        .await
        .expect("the turn ends")
        .unwrap();
        let lines = stream
            .lines()
            .filter_map(|line| line.strip_prefix("data: "))
            .filter_map(|data| serde_json::from_str::<Value>(data).ok())
            .collect::<Vec<_>>();
        assert!(
            lines
                .iter()
                .any(|line| line["result_text"] == "The answer is 42."),
            "{stream}"
        );
        let tool_items = lines
            .iter()
            .filter(|line| line["params"]["item"]["type"] == "mcpToolCall")
            .map(|line| (line["method"].as_str().unwrap(), &line["params"]["item"]))
            .collect::<Vec<_>>();
        assert_eq!(tool_items.len(), 2, "{stream}");
        assert_eq!(tool_items[0].0, "item/started");
        assert_eq!(tool_items[1].0, "item/completed");
        let completed = tool_items[1].1;
        assert_eq!(completed["server"], "centaur");
        assert_eq!(completed["tool"], "centaur_execute");
        assert_eq!(
            completed["codeMode"],
            json!({"calls":[{"tool":"demo.lookup","ok":true,"ms":14}]}),
        );
        assert!(!stream.contains("private-request"));
        assert_eq!(completed["status"], "completed", "{completed}");
        assert_eq!(completed["id"], "call_cell_1");
        assert_eq!(completed["arguments"], json!({"code": "return 42"}));
        assert!(
            completed["result"]["content"][0]["text"]
                .as_str()
                .unwrap()
                .contains("\"answer\": 42")
        );

        let seen = seen.lock().unwrap();
        assert_eq!(seen.len(), 1);
        assert_eq!(seen[0].0, "/v1/exec");
        assert_eq!(seen[0].1, format!("Bearer {token}"));
        assert_eq!(
            seen[0].2,
            json!({"code": "return 42", "cell_id": "call_cell_1", "root_session": true})
        );

        // The model sees the tools as direct functions and the instructions
        // as developer instructions.
        let bodies = bodies.lock().unwrap();
        assert!(
            !serde_json::to_string(&*bodies)
                .unwrap()
                .contains("demo.lookup")
        );
        let developer = bodies[0]["input"]
            .as_array()
            .unwrap()
            .iter()
            .filter(|item| item["role"] == "developer")
            .collect::<Vec<_>>();
        let mut tool_names = Vec::new();
        let mut pending = developer
            .iter()
            .flat_map(|item| item["tools"].as_array().cloned().unwrap_or_default())
            .collect::<Vec<_>>();
        while let Some(tool) = pending.pop() {
            if let Some(nested) = tool["tools"].as_array() {
                pending.extend(nested.iter().cloned());
            } else if tool["type"] != "custom" {
                tool_names.push(tool["name"].as_str().unwrap_or_default().to_owned());
            }
        }
        // Code Mode + nanocode subagent tools: no nanocode `exec`.
        tool_names.sort();
        assert_eq!(
            tool_names,
            [
                "centaur_catalog_load",
                "centaur_catalog_search",
                "centaur_execute",
                "close_agent",
                "interrupt_agent",
                "list_agent_models",
                "list_agents",
                "send_agent_message",
                "spawn_agent",
                "submit_result",
                "wait_agent",
            ],
        );
        assert!(
            developer
                .iter()
                .any(|item| item["content"]
                    .as_array()
                    .into_iter()
                    .flatten()
                    .any(|part| part["text"].as_str().is_some_and(
                        |text| text.contains(centaur_codemode_protocol::tools::INSTRUCTIONS)
                    ))),
            "the Code Mode instructions reach the model"
        );
        let output = bodies[1]["input"]
            .as_array()
            .unwrap()
            .iter()
            .find(|item| item["type"] == "function_call_output")
            .unwrap();
        assert_eq!(output["call_id"], "call_cell_1");
    }

    /// The developer texts of one model request, in order.
    fn developer_texts(body: &Value) -> Vec<String> {
        body["input"]
            .as_array()
            .into_iter()
            .flatten()
            .filter(|item| item["role"] == "developer")
            .flat_map(|item| item["content"].as_array().cloned().unwrap_or_default())
            .filter_map(|part| part["text"].as_str().map(str::to_owned))
            .collect()
    }

    /// A thread's first turn pins its custom system prompt, after the base
    /// prompt and the Code Mode instructions, for life: later turns keep it
    /// whatever they bring, and a new thread takes the current one. Reads
    /// before the first turn pin nothing, and a stream following the thread
    /// from before its first turn sees every turn.
    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn the_first_turn_pins_the_system_prompt() {
        let (brain, _, bodies) = brain_with_cells(None).await;
        let turn = |thread: &str, request_id: &str, system_prompt: Option<&str>| {
            let (token, _) = brain.token(thread, now());
            let mut body = json!({
                "request_id": request_id,
                "input_line": {"type": "user", "message": {"content": [{"type": "text", "text": "hi"}]}},
                "tool_token": token,
            });
            if let Some(system_prompt) = system_prompt {
                body["system_prompt"] = json!(system_prompt);
            }
            body
        };
        // The instructions of the latest model request: the developer texts
        // that carry the brain's base prompt. A pinned prompt is sent once.
        let latest = || {
            let bodies = bodies.lock().unwrap();
            developer_texts(bodies.last().unwrap())
                .into_iter()
                .filter(|text| text.contains(&crate::prompt::base(false)))
                .collect::<Vec<_>>()
        };
        let thread = "slack:T:C:prompt";

        let status = brain
            .client
            .get(format!("{}/v1/threads/{thread}", brain.url))
            .header(AUTHORIZATION, brain.auth_header(thread))
            .send()
            .await
            .unwrap();
        assert_eq!(
            status.json::<Value>().await.unwrap(),
            json!({"running": null, "queued": []})
        );
        let follower = tokio::spawn({
            let client = brain.client.clone();
            let url = format!("{}/v1/threads/{thread}/events", brain.url);
            let auth = brain.auth_header(thread);
            async move {
                let mut response = client
                    .get(url)
                    .header(AUTHORIZATION, auth)
                    .send()
                    .await
                    .unwrap();
                let mut seen = String::new();
                while seen.matches("session.execution_completed").count() < 3 {
                    match response.chunk().await.unwrap() {
                        Some(chunk) => seen.push_str(&String::from_utf8_lossy(&chunk)),
                        None => break,
                    }
                }
                seen
            }
        });

        for (request_id, system_prompt) in [
            ("exe_1", Some("  Answer like a pirate.\n")),
            ("exe_2", Some("Answer like a poet.")),
            ("exe_3", None),
        ] {
            let (status, body) = brain
                .submit_body(thread, turn(thread, request_id, system_prompt))
                .await;
            assert_eq!(status, 200, "{body}");
            let stream = events(&brain, thread, request_id).await;
            assert!(stream.contains("The answer is 42."), "{stream}");
            let instructions = latest();
            assert_eq!(instructions.len(), 1, "{instructions:?}");
            let text = &instructions[0];
            let tools = text
                .find(centaur_codemode_protocol::tools::INSTRUCTIONS)
                .expect("the Code Mode instructions reach the model");
            let custom = text.find("---\n\nAnswer like a pirate.\n").expect(text);
            assert!(tools < custom, "the custom prompt comes last");
            assert!(!text.contains("poet"), "{text}");
        }

        let other = "slack:T:C:other";
        let (status, body) = brain
            .submit_body(other, turn(other, "exe_4", Some("Answer like a poet.")))
            .await;
        assert_eq!(status, 200, "{body}");
        events(&brain, other, "exe_4").await;
        let instructions = latest();
        assert!(instructions[0].contains("---\n\nAnswer like a poet.\n"));

        let none = "slack:T:C:none";
        let (status, body) = brain
            .submit_body(none, turn(none, "exe_5", Some(" ")))
            .await;
        assert_eq!(status, 200, "{body}");
        events(&brain, none, "exe_5").await;
        let instructions = latest();
        assert!(!instructions[0].contains("Answer like"), "{instructions:?}");

        let followed = tokio::time::timeout(Duration::from_secs(30), follower)
            .await
            .expect("the follower sees every turn")
            .unwrap();
        for execution in ["exe_1", "exe_2", "exe_3"] {
            assert!(
                followed.contains(&format!("\"execution_id\":\"{execution}\"")),
                "{execution}: {followed}"
            );
        }
    }

    /// Only a valid submitted turn sets a thread up: a rejected request pins
    /// nothing, and a read in the gap between the pin and the turn creates no
    /// session, so the session starts with the turn's own model.
    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn only_a_valid_turn_sets_up_a_thread() {
        let (brain, _, bodies) = brain_with_cells(None).await;
        let thread = "slack:T:C:setup";
        let (token, _) = brain.token(thread, now());
        let (status, body) = brain
            .submit_body(
                thread,
                json!({
                    "request_id": "exe_0",
                    "input_line": {"type": "interrupt"},
                    "system_prompt": "Answer like a pirate.",
                }),
            )
            .await;
        assert_eq!(status, 400, "{body}");
        assert_eq!(
            brain.sessions.resolve(thread).await.unwrap().system_prompt,
            None
        );

        // The pin a submit makes before it reaches the worker, then reads.
        brain
            .sessions
            .pin(thread, Some("Answer like a poet."))
            .await
            .unwrap();
        let status = brain
            .client
            .get(format!("{}/v1/threads/{thread}", brain.url))
            .header(AUTHORIZATION, brain.auth_header(thread))
            .send()
            .await
            .unwrap();
        assert_eq!(
            status.json::<Value>().await.unwrap(),
            json!({"running": null, "queued": []})
        );
        let interrupt = brain
            .client
            .post(format!("{}/v1/threads/{thread}/interrupt", brain.url))
            .header(AUTHORIZATION, brain.auth_header(thread))
            .json(&json!({"reason": "test"}))
            .send()
            .await
            .unwrap();
        assert_eq!(
            interrupt.json::<Value>().await.unwrap()["interrupted"],
            false
        );

        let (status, body) = brain
            .submit_body(
                thread,
                json!({
                    "request_id": "exe_1",
                    "input_line": {"type": "user", "model": "terra", "reasoning": "high", "message": {"content": [{"type": "text", "text": "hi"}]}},
                    "tool_token": token,
                    "system_prompt": "Answer like a pirate.",
                }),
            )
            .await;
        assert_eq!(status, 200, "{body}");
        assert_eq!(
            body["model"], "gpt-6.1-terra",
            "submit response reports resolved model"
        );
        assert_eq!(
            body["reasoning"], "high",
            "submit response reports resolved reasoning"
        );
        events(&brain, thread, "exe_1").await;
        let bodies = bodies.lock().unwrap();
        let last = bodies.last().unwrap();
        assert_eq!(last["model"], "gpt-6.1-terra", "the turn's model");
        assert_eq!(
            last["reasoning"]["effort"], "high",
            "the turn's thinking level"
        );
        let instructions = developer_texts(last)
            .into_iter()
            .find(|text| text.contains(&crate::prompt::base(false)))
            .unwrap();
        assert!(
            instructions.contains("Answer like a poet."),
            "the pinned prompt"
        );
        assert!(!instructions.contains("pirate"), "{instructions}");
    }

    /// Thread routes require a valid api-rs bearer token scoped to the route's
    /// thread; `/healthz` remains open for probes.
    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn thread_routes_require_a_valid_thread_scoped_bearer_token() {
        let (brain, _, _) = brain_with_cells(None).await;
        let health = brain
            .client
            .get(format!("{}/healthz", brain.url))
            .send()
            .await
            .unwrap();
        assert_eq!(health.status(), StatusCode::OK);

        let thread = "slack:T:C:auth";
        let (wrong_thread, _) = brain
            .signer
            .sign_brain_request("slack:T:C:other", now())
            .unwrap();
        let (expired, _) = brain
            .signer
            .sign_brain_request(thread, now() - 600)
            .unwrap();
        let (turn_token, _) = brain.token(thread, now());
        let (other_private, _) = keys::pair();
        let (wrong_key, _) = TurnTokenSigner::from_pem(other_private.as_bytes())
            .unwrap()
            .sign_brain_request(thread, now())
            .unwrap();

        let bad_headers = [
            None,
            Some("Bearer junk".to_owned()),
            Some(format!("Bearer {wrong_thread}")),
            Some(format!("Bearer {expired}")),
            Some(format!("Bearer {turn_token}")),
            Some(format!("Bearer {wrong_key}")),
        ];
        for header in bad_headers {
            let apply = |mut req: reqwest::RequestBuilder| {
                if let Some(value) = &header {
                    req = req.header(AUTHORIZATION, value);
                }
                req
            };
            let status = apply(
                brain
                    .client
                    .get(format!("{}/v1/threads/{thread}", brain.url)),
            )
            .send()
            .await
            .unwrap();
            assert_eq!(status.status(), StatusCode::UNAUTHORIZED, "{header:?}");

            let submit = apply(
                brain
                    .client
                    .post(format!("{}/v1/threads/{thread}/turns", brain.url))
                    .json(&json!({
                        "request_id": "exe_unauth",
                        "input_line": {"type": "user", "message": {"content": [{"type": "text", "text": "hi"}]}},
                    })),
            )
            .send()
            .await
            .unwrap();
            assert_eq!(submit.status(), StatusCode::UNAUTHORIZED, "{header:?}");

            let interrupt = apply(
                brain
                    .client
                    .post(format!("{}/v1/threads/{thread}/interrupt", brain.url))
                    .json(&json!({"reason": "stop"})),
            )
            .send()
            .await
            .unwrap();
            assert_eq!(interrupt.status(), StatusCode::UNAUTHORIZED, "{header:?}");

            let events = apply(
                brain
                    .client
                    .get(format!("{}/v1/threads/{thread}/events", brain.url)),
            )
            .send()
            .await
            .unwrap();
            assert_eq!(events.status(), StatusCode::UNAUTHORIZED, "{header:?}");
        }
    }

    /// A Claude turn offers the brain's tools as direct tools. Without them
    /// nanocode puts the agent in Code Mode and sends no tools at all, so the
    /// model writes its `exec` calls out as text.
    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn a_claude_turn_sends_the_brain_tools() {
        use axum::{extract::State as Shared, response::IntoResponse};
        type Bodies = std::sync::Arc<std::sync::Mutex<Vec<Value>>>;
        async fn messages(
            Shared(bodies): Shared<Bodies>,
            Json(body): Json<Value>,
        ) -> impl IntoResponse {
            bodies.lock().unwrap().push(body);
            let events = [
                (
                    "message_start",
                    json!({"type": "message_start", "message": {"id": "msg_1", "type": "message", "role": "assistant", "model": "claude-opus-5-5", "content": [], "stop_reason": null, "stop_sequence": null, "usage": {"input_tokens": 1, "output_tokens": 1}}}),
                ),
                (
                    "content_block_start",
                    json!({"type": "content_block_start", "index": 0, "content_block": {"type": "text", "text": ""}}),
                ),
                (
                    "content_block_delta",
                    json!({"type": "content_block_delta", "index": 0, "delta": {"type": "text_delta", "text": "ok"}}),
                ),
                (
                    "content_block_stop",
                    json!({"type": "content_block_stop", "index": 0}),
                ),
                (
                    "message_delta",
                    json!({"type": "message_delta", "delta": {"stop_reason": "end_turn", "stop_sequence": null}, "usage": {"output_tokens": 1}}),
                ),
                ("message_stop", json!({"type": "message_stop"})),
            ];
            let stream = events
                .into_iter()
                .map(|(event, data)| format!("event: {event}\ndata: {data}\n\n"))
                .collect::<String>();
            ([("content-type", "text/event-stream")], stream)
        }
        let bodies = Bodies::default();
        let model = Router::new()
            .route("/v1/messages", post(messages))
            .with_state(std::sync::Arc::clone(&bodies));
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let model_url = format!("http://{}/v1", listener.local_addr().unwrap());
        tokio::spawn(async move { axum::serve(listener, model).await });
        let allowed =
            worker::AllowedBackends::parse(Some("claude"), Some("https://proxy.example")).unwrap();
        let brain = brain_with_tracer(&model_url, "http://127.0.0.1:9", None, None, allowed).await;
        let thread = "slack:T:C:77";
        let (token, _) = brain.token(thread, now());
        let (status, body) = brain
            .submit_body(
                thread,
                json!({
                    "request_id": "exe_1",
                    "input_line": {"type": "user", "model": "claude-opus-5-5", "message": {"content": [{"type": "text", "text": "hi"}]}},
                    "tool_token": token,
                }),
            )
            .await;
        assert_eq!(status, 200, "{body}");
        tokio::time::timeout(Duration::from_secs(30), events(&brain, thread, "exe_1"))
            .await
            .expect("the Claude turn finishes");

        let bodies = bodies.lock().unwrap();
        let request = bodies.first().expect("the turn reaches the model");
        let tools: Vec<&str> = request["tools"]
            .as_array()
            .map(|tools| {
                tools
                    .iter()
                    .filter_map(|tool| tool["name"].as_str())
                    .collect()
            })
            .unwrap_or_default();
        assert!(tools.contains(&"centaur_execute"), "{tools:?}");
        assert!(tools.contains(&"spawn_agent"), "{tools:?}");
        assert!(
            !request["messages"]
                .to_string()
                .contains("upgraded to Code Mode"),
            "{request}"
        );
    }

    /// A single Claude Brain session can preview 25 realistic 150-dpi-sized
    /// JPEG pages via `centaur_execute`'s `preview_image` while staying under
    /// Compliance Bedrock gateway's per-image (3,932,160 B) and per-request
    /// (20 MiB) caps, without exposing `generated_image` or `centaur_generate_image`.
    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn claude_preview_image_handles_25_pages_in_one_session() {
        use axum::{body::Bytes, extract::State as Shared, response::IntoResponse};
        use base64::{Engine as _, engine::general_purpose::STANDARD};
        use std::sync::atomic::{AtomicUsize, Ordering};

        const PAGES: usize = 25;
        const GATEWAY_IMAGE_MAX_BYTES: usize = 3_932_160;
        const GATEWAY_REQUEST_MAX_BYTES: usize = 20 * 1024 * 1024;
        // Minimal valid 1x1 PNG converted to JPEG via nanocode_image, then padded
        // with valid JPEG COM segments to ~160 KB (typical 150-dpi JPEG scan).
        const SAMPLE_PNG: &str = "data:image/png;base64,iVBORw0KGgoAAAANSUhEUgAAAAEAAAABCAQAAAC1HAwCAAAAC0lEQVR42mNk+A8AAQUBAScY42YAAAAASUVORK5CYII=";

        fn make_page_jpeg(page: usize) -> String {
            let mut png = STANDARD
                .decode(SAMPLE_PNG.strip_prefix("data:image/png;base64,").unwrap())
                .unwrap();
            // Trigger JPEG transcoding via fit_data_url on an in-memory PNG.
            png.resize(5 * 1024 * 1024 + 1, 0);
            let url = format!("data:image/png;base64,{}", STANDARD.encode(&png));
            let fitted = nanocode_image::fit_data_url(&url, 1024 * 1024).unwrap();
            let mut jpeg = STANDARD
                .decode(fitted.strip_prefix("data:image/jpeg;base64,").unwrap())
                .unwrap();
            // Insert valid JPEG COM (0xFF 0xFE) segments right after SOI (0xFF 0xD8)
            // to reach ~160 KB with distinct bytes per page.
            let mut padded = Vec::with_capacity(170 * 1024);
            padded.extend_from_slice(&jpeg[..2]);
            let chunk = vec![u8::try_from(page).unwrap_or(1); 40_000];
            for _ in 0..4 {
                let seg_len = u16::try_from(chunk.len() + 2).unwrap();
                padded.extend_from_slice(&[0xFF, 0xFE]);
                padded.extend_from_slice(&seg_len.to_be_bytes());
                padded.extend_from_slice(&chunk);
            }
            padded.extend_from_slice(&jpeg.split_off(2));
            assert!(padded.len() >= 150 * 1024 && padded.len() <= 250 * 1024);
            assert_eq!(
                nanocode_image::guess_format(&padded),
                Some(nanocode_image::Format::Jpeg)
            );
            STANDARD.encode(&padded)
        }

        let pages: std::sync::Arc<Vec<String>> =
            std::sync::Arc::new((1..=PAGES).map(make_page_jpeg).collect());
        let exec_calls = std::sync::Arc::new(AtomicUsize::new(0));
        let exec_state = (
            std::sync::Arc::clone(&pages),
            std::sync::Arc::clone(&exec_calls),
        );
        let exec_router = Router::new()
            .route(
                centaur_codemode_protocol::wire::IMAGE_EXEC_PATH,
                post(
                    async move |Shared((pages, calls)): Shared<(
                        std::sync::Arc<Vec<String>>,
                        std::sync::Arc<AtomicUsize>,
                    )>,
                                Json(body): Json<Value>| {
                        let idx = calls.fetch_add(1, Ordering::SeqCst);
                        let preview_path = body["preview_image"].as_str().unwrap_or("");
                        let expected = format!("page-{:02}.jpg", idx + 1);
                        assert_eq!(preview_path, expected);
                        Json(json!({
                            "ok": true,
                            "result": format!("rendered page {}", idx + 1),
                            "logs": [],
                            "preview": pages[idx],
                        }))
                    },
                ),
            )
            .with_state(exec_state);
        let exec_listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let exec_url = format!("http://{}", exec_listener.local_addr().unwrap());
        tokio::spawn(async move { axum::serve(exec_listener, exec_router).await });

        #[derive(Default)]
        struct ModelStats {
            calls: AtomicUsize,
            max_request_bytes: AtomicUsize,
            max_image_bytes: AtomicUsize,
            final_image_blocks: AtomicUsize,
            checked_schema: std::sync::atomic::AtomicBool,
        }
        let stats = std::sync::Arc::new(ModelStats::default());

        async fn messages(
            Shared(stats): Shared<std::sync::Arc<ModelStats>>,
            raw: Bytes,
        ) -> impl IntoResponse {
            assert!(
                raw.len() <= GATEWAY_REQUEST_MAX_BYTES,
                "request body {} exceeded 20 MiB Bedrock gateway cap",
                raw.len()
            );
            stats
                .max_request_bytes
                .fetch_max(raw.len(), Ordering::SeqCst);
            let body: Value = serde_json::from_slice(&raw).unwrap();

            if !stats.checked_schema.swap(true, Ordering::SeqCst) {
                let tools = body["tools"].as_array().expect("tools list");
                assert!(
                    !tools
                        .iter()
                        .any(|t| t["name"].as_str() == Some("centaur_generate_image")),
                    "Claude must not receive centaur_generate_image"
                );
                let execute = tools
                    .iter()
                    .find(|t| t["name"].as_str() == Some("centaur_execute"))
                    .expect("centaur_execute tool");
                let props = &execute["input_schema"]["properties"];
                assert!(props.get("preview_image").is_some());
                assert!(
                    props["preview_image"]["description"]
                        .as_str()
                        .unwrap_or_default()
                        .contains("Preview one image per response; wait for it before the next.")
                );
                assert!(props.get("generated_image").is_none());
            }

            let mut image_blocks = 0usize;
            if let Some(msgs) = body["messages"].as_array() {
                for msg in msgs {
                    if let Some(blocks) = msg["content"].as_array() {
                        for block in blocks {
                            if block["type"].as_str() == Some("tool_result")
                                && let Some(items) = block["content"].as_array()
                            {
                                for item in items {
                                    if item["type"].as_str() == Some("image") {
                                        let data =
                                            item["source"]["data"].as_str().unwrap_or_default();
                                        let decoded = STANDARD.decode(data).unwrap();
                                        assert!(
                                            decoded.len() <= GATEWAY_IMAGE_MAX_BYTES,
                                            "image block {} exceeded 3,932,160 B Bedrock cap",
                                            decoded.len()
                                        );
                                        stats
                                            .max_image_bytes
                                            .fetch_max(decoded.len(), Ordering::SeqCst);
                                        image_blocks += 1;
                                    }
                                }
                            }
                        }
                    }
                }
            }

            let step = stats.calls.fetch_add(1, Ordering::SeqCst);
            let events: Vec<(&str, Value)> = if step < PAGES {
                let page = step + 1;
                let tool_input = json!({
                    "code": format!("return 'page {page}';"),
                    "preview_image": format!("page-{page:02}.jpg"),
                })
                .to_string();
                let mut ev = vec![(
                    "message_start",
                    json!({"type": "message_start", "message": {"id": format!("msg_{page}"), "type": "message", "role": "assistant", "model": "claude-opus-4-6", "content": [], "stop_reason": null, "stop_sequence": null, "usage": {"input_tokens": 10, "output_tokens": 5}}}),
                )];
                let mut idx = 0;
                if page == 16 {
                    ev.push((
                        "content_block_start",
                        json!({"type": "content_block_start", "index": idx, "content_block": {"type": "text", "text": ""}}),
                    ));
                    ev.push((
                        "content_block_delta",
                        json!({"type": "content_block_delta", "index": idx, "delta": {"type": "text_delta", "text": "Batch 1 (pages 1-15) recorded."}}),
                    ));
                    ev.push((
                        "content_block_stop",
                        json!({"type": "content_block_stop", "index": idx}),
                    ));
                    idx += 1;
                }
                ev.push((
                    "content_block_start",
                    json!({"type": "content_block_start", "index": idx, "content_block": {"type": "tool_use", "id": format!("toolu_{page:02}"), "name": "centaur_execute", "input": {}}}),
                ));
                ev.push((
                    "content_block_delta",
                    json!({"type": "content_block_delta", "index": idx, "delta": {"type": "input_json_delta", "partial_json": tool_input}}),
                ));
                ev.push((
                    "content_block_stop",
                    json!({"type": "content_block_stop", "index": idx}),
                ));
                ev.push((
                    "message_delta",
                    json!({"type": "message_delta", "delta": {"stop_reason": "tool_use", "stop_sequence": null}, "usage": {"output_tokens": 10}}),
                ));
                ev.push(("message_stop", json!({"type": "message_stop"})));
                ev
            } else {
                stats
                    .final_image_blocks
                    .store(image_blocks, Ordering::SeqCst);
                vec![
                    (
                        "message_start",
                        json!({"type": "message_start", "message": {"id": "msg_final", "type": "message", "role": "assistant", "model": "claude-opus-4-6", "content": [], "stop_reason": null, "stop_sequence": null, "usage": {"input_tokens": 20, "output_tokens": 5}}}),
                    ),
                    (
                        "content_block_start",
                        json!({"type": "content_block_start", "index": 0, "content_block": {"type": "text", "text": ""}}),
                    ),
                    (
                        "content_block_delta",
                        json!({"type": "content_block_delta", "index": 0, "delta": {"type": "text_delta", "text": "Reviewed all 25 pages."}}),
                    ),
                    (
                        "content_block_stop",
                        json!({"type": "content_block_stop", "index": 0}),
                    ),
                    (
                        "message_delta",
                        json!({"type": "message_delta", "delta": {"stop_reason": "end_turn", "stop_sequence": null}, "usage": {"output_tokens": 5}}),
                    ),
                    ("message_stop", json!({"type": "message_stop"})),
                ]
            };
            let stream = events
                .into_iter()
                .map(|(event, data)| format!("event: {event}\ndata: {data}\n\n"))
                .collect::<String>();
            ([("content-type", "text/event-stream")], stream)
        }

        let model = Router::new()
            .route("/v1/messages", post(messages))
            .layer(axum::extract::DefaultBodyLimit::max(
                GATEWAY_REQUEST_MAX_BYTES + 1024 * 1024,
            ))
            .with_state(std::sync::Arc::clone(&stats));
        let model_listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let model_url = format!("http://{}/v1", model_listener.local_addr().unwrap());
        tokio::spawn(async move { axum::serve(model_listener, model).await });

        let allowed =
            worker::AllowedBackends::parse(Some("claude"), Some("https://proxy.example")).unwrap();
        let brain = brain_with_tracer(&model_url, &exec_url, None, None, allowed).await;
        let thread = "wf:task123:agent:compliance_document_review:case1";
        let (token, _) = brain.token(thread, now());
        let (status, body) = brain
            .submit_body(
                thread,
                json!({
                    "request_id": "exe_25pages",
                    "input_line": {"type": "user", "model": "claude-opus-4-6", "message": {"content": [{"type": "text", "text": "Review all 25 pages."}]}},
                    "tool_token": token,
                }),
            )
            .await;
        assert_eq!(status, 200, "{body}");
        let log = tokio::time::timeout(
            Duration::from_secs(60),
            events(&brain, thread, "exe_25pages"),
        )
        .await
        .expect("25-page Claude turn finishes");
        assert!(
            log.contains("Reviewed all 25 pages."),
            "missing final review text: {log}"
        );
        assert_eq!(exec_calls.load(Ordering::SeqCst), PAGES);
        assert_eq!(stats.calls.load(Ordering::SeqCst), PAGES + 1);
        assert_eq!(stats.final_image_blocks.load(Ordering::SeqCst), PAGES);
        assert!(stats.max_image_bytes.load(Ordering::SeqCst) > 0);
        assert!(stats.max_image_bytes.load(Ordering::SeqCst) <= GATEWAY_IMAGE_MAX_BYTES);
        assert!(stats.max_request_bytes.load(Ordering::SeqCst) <= GATEWAY_REQUEST_MAX_BYTES);
    }

    /// Both a large (>1 MiB) PNG and a small (<300 KiB) 1-bit high-resolution
    /// scan PNG that expands inside `nanocode_image::prepare_base64_images` are
    /// prepared and fitted in `images::preview`, so Nanocode's base64 token
    /// estimator does not trigger mid-turn compaction or drop earlier images.
    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn claude_preview_image_reencodes_large_and_expanding_pngs_without_compaction() {
        use axum::{extract::State as Shared, response::IntoResponse};
        use base64::{Engine as _, engine::general_purpose::STANDARD};
        use std::sync::{
            Mutex,
            atomic::{AtomicUsize, Ordering},
        };

        // Build a valid, incompressible >1.2 MiB RGB PNG (900x900 pseudo-random
        // texture) using nanocode_image so no external encoder crate is needed.
        fn make_large_png_b64() -> String {
            let (w, h) = (900u32, 900u32);
            let mut pixels = Vec::with_capacity((w * h * 3) as usize);
            let mut state: u64 = 0x9e37_79b9_7f4a_7c15;
            for _ in 0..(w * h) {
                state = state
                    .wrapping_mul(6_364_136_223_846_793_005)
                    .wrapping_add(1_442_695_040_888_963_407);
                pixels.push((state >> 56) as u8);
                pixels.push((state >> 48) as u8);
                pixels.push((state >> 40) as u8);
            }
            let image =
                nanocode_image::Image::new(w, h, nanocode_image::Pixels::Rgb8(pixels)).unwrap();
            let png = nanocode_image::encode(nanocode_image::Encoding {
                exif: None,
                format: nanocode_image::Format::Png,
                icc_profile: None,
                image: &image,
                quality: 85,
            })
            .unwrap();
            assert!(
                png.len() > 1024 * 1024,
                "expected synthetic PNG > 1 MiB, got {} bytes",
                png.len()
            );
            STANDARD.encode(&png)
        }

        // Build a small (<250 KiB data URL) 1-bit 1800x800 grayscale PNG scan.
        // Because 1800 > 1568, Nanocode resizes and re-encodes it as RGB PNG
        // (>1 MiB), which would trigger compaction if checked before prepare.
        fn make_small_1bit_scan_png_b64() -> String {
            fn crc32(kind: &[u8; 4], data: &[u8]) -> u32 {
                let mut crc = 0xFFFF_FFFFu32;
                for &byte in kind.iter().chain(data.iter()) {
                    crc ^= u32::from(byte);
                    for _ in 0..8 {
                        crc = if crc & 1 != 0 {
                            (crc >> 1) ^ 0xEDB8_8320
                        } else {
                            crc >> 1
                        };
                    }
                }
                !crc
            }
            fn push_chunk(out: &mut Vec<u8>, kind: &[u8; 4], data: &[u8]) {
                out.extend_from_slice(&u32::try_from(data.len()).unwrap().to_be_bytes());
                out.extend_from_slice(kind);
                out.extend_from_slice(data);
                out.extend_from_slice(&crc32(kind, data).to_be_bytes());
            }

            let (w, h) = (1800u32, 800u32);
            let row_bytes = (w / 8) as usize;
            let mut raw = vec![0u8; (1 + row_bytes) * h as usize];
            let mut state: u64 = 0xd1b5_4a32_d192_ed03;
            for row in raw.chunks_exact_mut(1 + row_bytes) {
                // row[0] = 0 (PNG filter: None)
                for byte in &mut row[1..] {
                    state = state
                        .wrapping_mul(6_364_136_223_846_793_005)
                        .wrapping_add(1_442_695_040_888_963_407);
                    *byte = (state >> 56) as u8;
                }
            }

            // Stored-block zlib wrapper around raw scanlines.
            let mut zlib = Vec::with_capacity(raw.len() + 64);
            zlib.extend_from_slice(&[0x78, 0x01]);
            let chunks: Vec<&[u8]> = raw.chunks(65_535).collect();
            for (i, chunk) in chunks.iter().enumerate() {
                let bfinal = u8::from(i + 1 == chunks.len());
                let len = u16::try_from(chunk.len()).unwrap();
                zlib.push(bfinal);
                zlib.extend_from_slice(&len.to_le_bytes());
                zlib.extend_from_slice(&(!len).to_le_bytes());
                zlib.extend_from_slice(chunk);
            }
            let (mut s1, mut s2) = (1u32, 0u32);
            for &b in &raw {
                s1 = (s1 + u32::from(b)) % 65_521;
                s2 = (s2 + s1) % 65_521;
            }
            zlib.extend_from_slice(&((s2 << 16) | s1).to_be_bytes());

            let mut ihdr = Vec::with_capacity(13);
            ihdr.extend_from_slice(&w.to_be_bytes());
            ihdr.extend_from_slice(&h.to_be_bytes());
            ihdr.extend_from_slice(&[1, 0, 0, 0, 0]); // 1-bit grayscale

            let mut png = Vec::with_capacity(zlib.len() + 64);
            png.extend_from_slice(b"\x89PNG\r\n\x1a\n");
            push_chunk(&mut png, b"IHDR", &ihdr);
            push_chunk(&mut png, b"IDAT", &zlib);
            push_chunk(&mut png, b"IEND", &[]);

            let b64 = STANDARD.encode(&png);
            let input_data_url_len = "data:image/png;base64,".len() + b64.len();
            assert!(
                input_data_url_len < crate::images::CLAUDE_PREVIEW_MAX_DATA_URL_BYTES,
                "expected 1-bit scan input data URL < 300 KiB, got {input_data_url_len} bytes"
            );
            b64
        }

        let large_png_b64 = make_large_png_b64();
        let small_1bit_png_b64 = make_small_1bit_scan_png_b64();
        // Verify the 1-bit PNG actually expands past 1 MiB when Nanocode prepares it.
        let (expanded_b64, expanded_mime) =
            nanocode_image::prepare_base64_images(vec![small_1bit_png_b64.clone()], 1568)
                .await
                .into_iter()
                .next()
                .unwrap()
                .unwrap();
        assert_eq!(expanded_mime, "image/png");
        assert!(
            expanded_b64.len() > 1024 * 1024,
            "expected prepared 1-bit scan to expand past 1 MiB, got {} base64 bytes",
            expanded_b64.len()
        );

        let previews = std::sync::Arc::new(vec![large_png_b64, small_1bit_png_b64]);
        let exec_calls = std::sync::Arc::new(AtomicUsize::new(0));
        let exec_router = Router::new()
            .route(
                centaur_codemode_protocol::wire::IMAGE_EXEC_PATH,
                post(
                    async move |Shared((previews, calls)): Shared<(
                        std::sync::Arc<Vec<String>>,
                        std::sync::Arc<AtomicUsize>,
                    )>,
                                Json(_body): Json<Value>| {
                        let idx = calls.fetch_add(1, Ordering::SeqCst);
                        Json(json!({
                            "ok": true,
                            "result": format!("id photo {}", idx + 1),
                            "logs": [],
                            "preview": previews[idx].as_str(),
                        }))
                    },
                ),
            )
            .with_state((
                std::sync::Arc::clone(&previews),
                std::sync::Arc::clone(&exec_calls),
            ));
        let exec_listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let exec_url = format!("http://{}", exec_listener.local_addr().unwrap());
        tokio::spawn(async move { axum::serve(exec_listener, exec_router).await });

        let seen_requests: std::sync::Arc<Mutex<Vec<Value>>> = Default::default();
        async fn messages(
            Shared(seen): Shared<std::sync::Arc<Mutex<Vec<Value>>>>,
            Json(body): Json<Value>,
        ) -> impl IntoResponse {
            // Detect any compaction request (no tools or compaction prompt).
            assert!(
                body["tools"].as_array().is_some_and(|t| !t.is_empty()),
                "unexpected compaction/toolless model call: {body}"
            );
            let mut guard = seen.lock().unwrap();
            let step = guard.len();
            guard.push(body);
            drop(guard);

            let events: Vec<(&str, Value)> = if step < 2 {
                let n = step + 1;
                let tool_input = json!({
                    "code": format!("return 'id-{n}';"),
                    "preview_image": format!("id-{n}.png"),
                })
                .to_string();
                vec![
                    (
                        "message_start",
                        json!({"type": "message_start", "message": {"id": format!("msg_{n}"), "type": "message", "role": "assistant", "model": "claude-opus-4-6", "content": [], "stop_reason": null, "stop_sequence": null, "usage": {"input_tokens": 45_000, "output_tokens": 200}}}),
                    ),
                    (
                        "content_block_start",
                        json!({"type": "content_block_start", "index": 0, "content_block": {"type": "tool_use", "id": format!("toolu_big_{n}"), "name": "centaur_execute", "input": {}}}),
                    ),
                    (
                        "content_block_delta",
                        json!({"type": "content_block_delta", "index": 0, "delta": {"type": "input_json_delta", "partial_json": tool_input}}),
                    ),
                    (
                        "content_block_stop",
                        json!({"type": "content_block_stop", "index": 0}),
                    ),
                    (
                        "message_delta",
                        json!({"type": "message_delta", "delta": {"stop_reason": "tool_use", "stop_sequence": null}, "usage": {"output_tokens": 200}}),
                    ),
                    ("message_stop", json!({"type": "message_stop"})),
                ]
            } else {
                vec![
                    (
                        "message_start",
                        json!({"type": "message_start", "message": {"id": "msg_done", "type": "message", "role": "assistant", "model": "claude-opus-4-6", "content": [], "stop_reason": null, "stop_sequence": null, "usage": {"input_tokens": 48_000, "output_tokens": 50}}}),
                    ),
                    (
                        "content_block_start",
                        json!({"type": "content_block_start", "index": 0, "content_block": {"type": "text", "text": ""}}),
                    ),
                    (
                        "content_block_delta",
                        json!({"type": "content_block_delta", "index": 0, "delta": {"type": "text_delta", "text": "Both ID sides checked without compaction."}}),
                    ),
                    (
                        "content_block_stop",
                        json!({"type": "content_block_stop", "index": 0}),
                    ),
                    (
                        "message_delta",
                        json!({"type": "message_delta", "delta": {"stop_reason": "end_turn", "stop_sequence": null}, "usage": {"output_tokens": 50}}),
                    ),
                    ("message_stop", json!({"type": "message_stop"})),
                ]
            };
            let stream = events
                .into_iter()
                .map(|(event, data)| format!("event: {event}\ndata: {data}\n\n"))
                .collect::<String>();
            ([("content-type", "text/event-stream")], stream)
        }

        let model = Router::new()
            .route("/v1/messages", post(messages))
            .layer(axum::extract::DefaultBodyLimit::max(8 * 1024 * 1024))
            .with_state(std::sync::Arc::clone(&seen_requests));
        let model_listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let model_url = format!("http://{}/v1", model_listener.local_addr().unwrap());
        tokio::spawn(async move { axum::serve(model_listener, model).await });

        let allowed =
            worker::AllowedBackends::parse(Some("claude"), Some("https://proxy.example")).unwrap();
        let brain = brain_with_tracer(&model_url, &exec_url, None, None, allowed).await;
        let thread = "wf:task-large-png:agent:compliance_document_review:case1";
        let (token, _) = brain.token(thread, now());
        let (status, body) = brain
            .submit_body(
                thread,
                json!({
                    "request_id": "exe_large_png",
                    "input_line": {"type": "user", "model": "claude-opus-4-6", "message": {"content": [{"type": "text", "text": "Inspect both sides of the ID."}]}},
                    "tool_token": token,
                }),
            )
            .await;
        assert_eq!(status, 200, "{body}");
        let log = tokio::time::timeout(
            Duration::from_secs(30),
            events(&brain, thread, "exe_large_png"),
        )
        .await
        .expect("large and expanding PNG turn finishes");
        assert!(
            log.contains("Both ID sides checked without compaction."),
            "{log}"
        );
        assert_eq!(exec_calls.load(Ordering::SeqCst), 2);

        let reqs = seen_requests.lock().unwrap();
        assert_eq!(
            reqs.len(),
            3,
            "expected exactly 3 model calls (2 tool steps + final answer, zero compaction)"
        );
        // Final request must still carry BOTH images (earlier front image and
        // expanded-then-fitted 1-bit back scan), re-encoded as compact JPEGs.
        let mut final_images = Vec::new();
        for msg in reqs[2]["messages"].as_array().unwrap() {
            if let Some(blocks) = msg["content"].as_array() {
                for block in blocks {
                    if block["type"].as_str() == Some("tool_result")
                        && let Some(items) = block["content"].as_array()
                    {
                        for item in items {
                            if item["type"].as_str() == Some("image") {
                                final_images.push((
                                    item["source"]["media_type"]
                                        .as_str()
                                        .unwrap_or_default()
                                        .to_owned(),
                                    item["source"]["data"].as_str().unwrap_or_default().len(),
                                ));
                            }
                        }
                    }
                }
            }
        }
        assert_eq!(
            final_images.len(),
            2,
            "both images must remain in context without compaction: {final_images:?}"
        );
        for (media_type, b64_len) in final_images {
            assert_eq!(media_type, "image/jpeg");
            assert!(
                b64_len <= crate::images::CLAUDE_PREVIEW_MAX_DATA_URL_BYTES,
                "re-encoded base64 length {b64_len} exceeded budget"
            );
        }
    }

    /// A Claude turn with an `as_of` cutoff omits nanocode's built-in
    /// `WebSearch` and `WebFetch` tools (which bypass time-bounded connectors)
    /// and pins the environment date to the cutoff day.
    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn a_claude_as_of_turn_omits_web_tools_and_pins_date() {
        use axum::{extract::State as Shared, response::IntoResponse};
        type Bodies = std::sync::Arc<std::sync::Mutex<Vec<Value>>>;
        async fn messages(
            Shared(bodies): Shared<Bodies>,
            Json(body): Json<Value>,
        ) -> impl IntoResponse {
            bodies.lock().unwrap().push(body);
            let events = [
                (
                    "message_start",
                    json!({"type": "message_start", "message": {"id": "msg_1", "type": "message", "role": "assistant", "model": "claude-opus-5-5", "content": [], "stop_reason": null, "stop_sequence": null, "usage": {"input_tokens": 1, "output_tokens": 1}}}),
                ),
                (
                    "content_block_start",
                    json!({"type": "content_block_start", "index": 0, "content_block": {"type": "text", "text": ""}}),
                ),
                (
                    "content_block_delta",
                    json!({"type": "content_block_delta", "index": 0, "delta": {"type": "text_delta", "text": "ok"}}),
                ),
                (
                    "content_block_stop",
                    json!({"type": "content_block_stop", "index": 0}),
                ),
                (
                    "message_delta",
                    json!({"type": "message_delta", "delta": {"stop_reason": "end_turn", "stop_sequence": null}, "usage": {"output_tokens": 1}}),
                ),
                ("message_stop", json!({"type": "message_stop"})),
            ];
            let stream = events
                .into_iter()
                .map(|(event, data)| format!("event: {event}\ndata: {data}\n\n"))
                .collect::<String>();
            ([("content-type", "text/event-stream")], stream)
        }
        let bodies = Bodies::default();
        let model = Router::new()
            .route("/v1/messages", post(messages))
            .with_state(std::sync::Arc::clone(&bodies));
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let model_url = format!("http://{}/v1", listener.local_addr().unwrap());
        tokio::spawn(async move { axum::serve(listener, model).await });
        let brain = brain_with(&model_url, "http://127.0.0.1:9", None).await;
        let thread = "slack:T:C:78";
        let (token, _) = brain.token_with_as_of(thread, now(), Some("2025-06-15T00:00:00Z"));
        let (status, body) = brain
            .submit_body(
                thread,
                json!({
                    "request_id": "exe_1",
                    "input_line": {"type": "user", "model": "claude-opus-5-5", "message": {"content": [{"type": "text", "text": "hi"}]}},
                    "tool_token": token,
                }),
            )
            .await;
        assert_eq!(status, 200, "{body}");
        tokio::time::timeout(Duration::from_secs(30), events(&brain, thread, "exe_1"))
            .await
            .expect("the Claude as_of turn finishes");

        {
            let bodies = bodies.lock().unwrap();
            let request = bodies.first().expect("the turn reaches the model");
            let tools: Vec<&str> = request["tools"]
                .as_array()
                .map(|tools| {
                    tools
                        .iter()
                        .filter_map(|tool| tool["name"].as_str())
                        .collect()
                })
                .unwrap_or_default();
            assert!(tools.contains(&"centaur_execute"), "{tools:?}");
            assert!(!tools.contains(&"WebSearch"), "{tools:?}");
            assert!(!tools.contains(&"WebFetch"), "{tools:?}");
            assert!(
                request.to_string().contains("2025-06-15"),
                "expected as_of date in Claude request: {request}"
            );
        }

        // A later turn without the pinned cutoff is rejected.
        let (no_cutoff_token, _) = brain.token(thread, now());
        let (status, body) = brain
            .submit_body(
                thread,
                json!({
                    "request_id": "exe_2",
                    "input_line": {"type": "user", "model": "claude-opus-5-5", "message": {"content": [{"type": "text", "text": "hi again"}]}},
                    "tool_token": no_cutoff_token,
                }),
            )
            .await;
        assert_eq!(status, 400, "{body}");
    }

    /// A `neon` / `gemini-4-neon` turn runs on nanocode's Antigravity harness
    /// with Centaur's system instructions and only the Code Mode tools (never
    /// local shell or filesystem tools).
    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn neon_turn_runs_on_antigravity_with_only_code_mode_tools() {
        let seen_requests: std::sync::Arc<std::sync::Mutex<Vec<(String, Value)>>> =
            Default::default();
        let captured = std::sync::Arc::clone(&seen_requests);
        let gemini_app =
            Router::new().fallback(move |uri: axum::http::Uri, Json(body): Json<Value>| {
                let captured = std::sync::Arc::clone(&captured);
                async move {
                    captured.lock().unwrap().push((uri.to_string(), body));
                    let chunk = json!({
                        "candidates": [{
                            "content": {
                                "role": "model",
                                "parts": [{"text": "Hello from Neon."}]
                            },
                            "finishReason": "STOP"
                        }],
                        "usageMetadata": {
                            "promptTokenCount": 12,
                            "candidatesTokenCount": 4,
                            "totalTokenCount": 16
                        }
                    });
                    let sse = format!("data: {chunk}\n\n");
                    (
                        StatusCode::OK,
                        [(axum::http::header::CONTENT_TYPE, "text/event-stream")],
                        sse,
                    )
                }
            });
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let gemini_url = format!("http://{}", listener.local_addr().unwrap());
        tokio::spawn(async move { axum::serve(listener, gemini_app).await });

        let brain = brain_with(&gemini_url, "http://127.0.0.1:1", None).await;
        let thread = "slack:T:C:neon";
        let (token, _) = brain.token(thread, now());
        let (status, body) = brain
            .submit_body(
                thread,
                json!({
                    "request_id": "exe_neon",
                    "input_line": {
                        "type": "user",
                        "model": "neon",
                        "message": {"content": [{"type": "text", "text": "say hi"}]}
                    },
                    "tool_token": token,
                    "system_prompt": "Always greet cheerfully.",
                }),
            )
            .await;
        assert_eq!(status, 200, "{body}");

        let stream = events(&brain, thread, "exe_neon").await;
        assert!(
            stream.contains("Hello from Neon."),
            "streamed reply missing Neon text: {stream}"
        );

        let recorded = seen_requests.lock().unwrap();
        assert_eq!(recorded.len(), 1, "expected one Gemini model call");
        let (uri, req_body) = &recorded[0];
        assert!(
            uri.contains("gemini-4-neon"),
            "expected gemini-4-neon in request URI, got {uri}"
        );
        let system_text: String = req_body["systemInstruction"]["parts"]
            .as_array()
            .into_iter()
            .flatten()
            .filter_map(|p| p["text"].as_str())
            .collect::<Vec<_>>()
            .join("\n");
        assert!(
            system_text.contains(&crate::prompt::base(false)),
            "Centaur base prompt missing from Antigravity systemInstruction"
        );
        assert!(
            system_text.contains("Always greet cheerfully."),
            "custom system prompt missing from Antigravity systemInstruction"
        );
        let declarations: Vec<&Value> = req_body["tools"]
            .as_array()
            .into_iter()
            .flatten()
            .filter_map(|t| t["functionDeclarations"].as_array())
            .flatten()
            .collect();
        let tool_names: Vec<&str> = declarations
            .iter()
            .filter_map(|d| d["name"].as_str())
            .collect();
        let mut expected = vec![
            centaur_codemode_protocol::tools::EXECUTE,
            centaur_codemode_protocol::tools::LOAD,
            centaur_codemode_protocol::tools::SEARCH,
            "close_agent",
            "interrupt_agent",
            "list_agents",
            "send_agent_message",
            "spawn_agent",
            "submit_result",
            "wait_agent",
        ];
        expected.sort();
        let mut actual = tool_names;
        actual.sort();
        assert_eq!(
            actual, expected,
            "Antigravity turn must expose Code Mode and subagent tools"
        );
        let spawn_decl = declarations
            .iter()
            .find(|d| d["name"] == "spawn_agent")
            .expect("spawn_agent declaration present");
        let spawn_schema = spawn_decl["parametersJsonSchema"].to_string();
        assert!(
            !spawn_schema.contains("$defs") && !spawn_schema.contains("$ref"),
            "Gemini spawn_agent schema must not contain cyclic $defs/$ref: {spawn_schema}"
        );
    }

    /// A root turn can spawn a subagent, finish its first pass while the
    /// subagent runs a Code Mode cell (inheriting the root turn's token) and
    /// calls `submit_result`, and then synthesize the final answer in a
    /// continuation pass—producing one `turn/completed` and one
    /// `session.execution_completed`.
    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn a_turn_can_spawn_a_subagent_that_runs_a_cell_and_completes() {
        use crate::codemode::tests::{Seen, serve};
        use axum::extract::State;

        type Bodies = std::sync::Arc<std::sync::Mutex<Vec<Value>>>;
        type StatePair = (Bodies, std::sync::Arc<tokio::sync::Semaphore>);

        let seen = Seen::default();
        let executor = serve(
            vec![(
                "/v1/exec",
                200,
                json!({"ok": true, "result": {"answer": 42}, "logs": [], "calls":[
                    {"tool":"slack.search","ok":true,"ms":11,"arguments":"private-query"},
                    {"tool":"linear.search","ok":false,"ms":40,"error":"private-error"}
                ]}),
            )],
            &seen,
        )
        .await;

        async fn responses(
            State((bodies, root_paused)): State<StatePair>,
            Json(body): Json<Value>,
        ) -> ([(&'static str, &'static str); 1], String) {
            bodies.lock().unwrap().push(body.clone());
            let input_str = body["input"].to_string();
            let is_subagent = input_str.contains("Act as a specialist subagent.");
            let outputs: Vec<&Value> = body["input"]
                .as_array()
                .into_iter()
                .flatten()
                .filter(|item| item["type"] == "function_call_output")
                .collect();

            let usage = json!({
                "input_tokens": 10, "input_tokens_details": {"cached_tokens": 0},
                "output_tokens": 5, "output_tokens_details": {"reasoning_tokens": 0},
                "total_tokens": 15
            });
            let resp = |status: &str, output: Value| json!({"id": "resp_1", "object": "response", "model": "luna", "status": status, "output": output, "usage": usage});
            let msg_events = |id: &str, text: &str| {
                let part = json!({"type": "output_text", "text": text, "annotations": []});
                let message = |status: &str, content: Value| json!({"type": "message", "id": id, "role": "assistant", "status": status, "content": content});
                vec![
                    json!({"type": "response.created", "response": resp("in_progress", json!([]))}),
                    json!({"type": "response.output_item.added", "output_index": 0, "item": message("in_progress", json!([]))}),
                    json!({"type": "response.output_text.delta", "item_id": id, "output_index": 0, "content_index": 0, "delta": text}),
                    json!({"type": "response.output_item.done", "output_index": 0, "item": message("completed", json!([part]))}),
                    json!({"type": "response.completed", "response": resp("completed", json!([message("completed", json!([part]))]))}),
                ]
            };
            let call_events = |id: &str, call_id: &str, name: &str, args: Value| {
                let call = json!({
                    "type": "function_call", "id": id, "call_id": call_id, "status": "completed",
                    "name": name, "arguments": args.to_string()
                });
                vec![
                    json!({"type": "response.created", "response": resp("in_progress", json!([]))}),
                    json!({"type": "response.output_item.added", "output_index": 0, "item": call}),
                    json!({"type": "response.output_item.done", "output_index": 0, "item": call}),
                    json!({"type": "response.completed", "response": resp("completed", json!([call]))}),
                ]
            };

            let events = if is_subagent {
                if outputs.is_empty() {
                    // Hold the subagent until the root finishes its first pass,
                    // exercising the async `subagent-completion:...` continuation.
                    let _ = root_paused.acquire().await;
                    call_events(
                        "fc_sub_1",
                        "call_sub_cell",
                        "centaur_execute",
                        json!({"code": "return 42"}),
                    )
                } else if outputs.len() == 1 {
                    call_events(
                        "fc_sub_2",
                        "call_sub_submit",
                        "submit_result",
                        json!({"output": {"answer": 42}}),
                    )
                } else {
                    msg_events("msg_sub_done", "Submitted result.")
                }
            } else if input_str.contains("Subagent 1") {
                msg_events("msg_root_final", "Subagent answered 42.")
            } else if outputs.is_empty() {
                call_events(
                    "fc_root_1",
                    "call_root_spawn",
                    "spawn_agent",
                    json!({
                        "role": "researcher",
                        "task": "Compute 42 using centaur_execute",
                        "output_contract": {
                            "kind": "object",
                            "fields": [{"name": "answer", "schema": {"kind": "integer"}, "required": true}]
                        }
                    }),
                )
            } else {
                let gate = std::sync::Arc::clone(&root_paused);
                tokio::spawn(async move {
                    tokio::time::sleep(Duration::from_millis(50)).await;
                    gate.add_permits(1);
                });
                msg_events("msg_root_wait", "Waiting for researcher.")
            };

            let stream = events
                .into_iter()
                .enumerate()
                .map(|(sequence, mut event)| {
                    event["sequence_number"] = json!(sequence);
                    format!(
                        "event: {}\ndata: {event}\n\n",
                        event["type"].as_str().unwrap()
                    )
                })
                .collect::<String>();
            ([("content-type", "text/event-stream")], stream)
        }

        let bodies = Bodies::default();
        let root_paused = std::sync::Arc::new(tokio::sync::Semaphore::new(0));
        let router = Router::new()
            .route("/v1/responses", post(responses))
            .with_state((std::sync::Arc::clone(&bodies), root_paused));
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let model_url = format!("http://{}/v1", listener.local_addr().unwrap());
        tokio::spawn(async move { axum::serve(listener, router).await });

        let brain = brain_with(&model_url, &executor, None).await;
        let thread = "slack:T:C:subagent";
        let (token, _) = brain.token(thread, now());
        let (status, body) = brain.submit(thread, "exe_sub", Some(&token)).await;
        assert_eq!(status, 200, "{body}");

        let stream = events(&brain, thread, "exe_sub").await;
        let lines: Vec<Value> = stream
            .lines()
            .filter_map(|line| line.strip_prefix("data: "))
            .filter_map(|data| serde_json::from_str::<Value>(data).ok())
            .collect();

        let child_statuses: Vec<_> = lines
            .iter()
            .map(|line| &line["params"]["item"])
            .filter(|item| item["tool"] == "Subagent" && item["id"] == "subagent-1")
            .filter_map(|item| item["status"].as_str())
            .collect();
        assert_eq!(child_statuses.last(), Some(&"completed"));
        assert!(
            child_statuses[..child_statuses.len() - 1]
                .iter()
                .all(|s| *s == "inProgress")
        );
        let child = lines
            .iter()
            .map(|line| &line["params"]["item"]["agent"])
            .rfind(|agent| agent["mode"] == "auto")
            .unwrap();
        assert_eq!(child["label"], "Research");
        assert_eq!(child["ordinal"], 1);
        assert_eq!(child["activity"]["calls"], 2);
        assert_eq!(child["trace"][1]["model"], "Luna");
        let tools: Vec<_> = child["trace"]
            .as_array()
            .unwrap()
            .iter()
            .filter(|s| s["kind"] == "tool")
            .collect();
        assert_eq!(tools.len(), 2);
        assert_eq!(tools[0]["name"], "execute");
        assert_eq!(tools[1]["ok"], true);
        assert_eq!(tools[1]["resultType"], "object");
        assert_eq!(tools[1]["resultCount"], 1);
        assert!(tools[1]["durationMs"].is_number());
        assert_eq!(
            tools[1]["calls"],
            json!([
                {"tool":"slack.search","ok":true,"ms":11},
                {"tool":"linear.search","ok":false,"ms":40}
            ])
        );
        assert!(!stream.contains("private-query") && !stream.contains("private-error"));
        assert!(!stream.contains("call_sub_cell"));
        assert!(!stream.contains("call_sub_submit"));
        assert_eq!(child["task"], "Compute 42 using centaur_execute");
        assert_eq!(tools[0]["input"], "return 42");

        let turn_completed_count = lines
            .iter()
            .filter(|line| line["method"] == "turn/completed")
            .count();
        assert_eq!(turn_completed_count, 1, "{stream}");
        assert!(
            lines
                .iter()
                .any(|line| line["result_text"] == "Subagent answered 42."),
            "{stream}"
        );

        let seen = seen.lock().unwrap();
        assert_eq!(seen.len(), 1);
        assert_eq!(seen[0].0, "/v1/exec");
        assert_eq!(seen[0].1, format!("Bearer {token}"));
        assert_eq!(
            seen[0].2,
            json!({"code": "return 42", "cell_id": "call_sub_cell"})
        );
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn a_turn_exports_otlp_spans_and_propagates_traceparent() {
        use opentelemetry::trace::TracerProvider as _;
        use opentelemetry_sdk::trace::{InMemorySpanExporter, SdkTracerProvider};

        let exporter = InMemorySpanExporter::default();
        let provider = SdkTracerProvider::builder()
            .with_simple_exporter(exporter.clone())
            .build();
        let tracer = provider.tracer("centaur-brain");

        let seen_traceparent = std::sync::Arc::new(std::sync::Mutex::new(None::<String>));
        let seen_tp = std::sync::Arc::clone(&seen_traceparent);
        let executor_listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let executor_url = format!("http://{}", executor_listener.local_addr().unwrap());
        let executor_app = Router::new().route(
            "/v1/exec",
            post(move |headers: HeaderMap| {
                let seen_tp = std::sync::Arc::clone(&seen_tp);
                async move {
                    *seen_tp.lock().unwrap() = headers
                        .get("traceparent")
                        .and_then(|v| v.to_str().ok())
                        .map(str::to_owned);
                    Json(json!({"ok": true, "result": 1, "logs": []}))
                }
            }),
        );
        tokio::spawn(async move { axum::serve(executor_listener, executor_app).await });

        let (model_url, _) = model_server(None).await;
        let brain = brain_with_tracer(
            &model_url,
            &executor_url,
            None,
            Some(tracer),
            worker::AllowedBackends::ALL,
        )
        .await;
        let thread = "slack:T:C:otel";
        let (token, _) = brain.token(thread, now());
        let incoming_tp = "00-abcdef0123456789abcdef0123456789-2222222222222222-01";
        let response = brain
            .client
            .post(format!("{}/v1/threads/{thread}/turns", brain.url))
            .header(AUTHORIZATION, brain.auth_header(thread))
            .header("traceparent", incoming_tp)
            .json(&json!({
                "request_id": "exe_otel",
                "input_line": {
                    "type": "user",
                    "thread_key": thread,
                    "message": {"role": "user", "content": [{"type": "text", "text": "go"}]},
                },
                "tool_token": token,
            }))
            .send()
            .await
            .unwrap();
        assert_eq!(response.status(), 200);

        let stream = events(&brain, thread, "exe_otel").await;
        assert!(stream.contains("The answer is 42."), "{stream}");

        let spans = exporter.get_finished_spans().unwrap();
        let turn = spans
            .iter()
            .find(|s| s.name == "centaur.brain.turn")
            .expect("turn span");
        let llm_spans: Vec<_> = spans
            .iter()
            .filter(|s| s.name == "nanocode.model.call")
            .collect();
        let tool = spans
            .iter()
            .find(|s| s.name == "nanocode.tool.centaur_execute")
            .expect("tool span");

        assert_eq!(
            turn.span_context.trace_id().to_string(),
            "abcdef0123456789abcdef0123456789"
        );
        assert_eq!(turn.parent_span_id.to_string(), "2222222222222222");
        assert!(
            !llm_spans.is_empty(),
            "expected at least one nanocode.model.call span"
        );
        for llm in &llm_spans {
            assert_eq!(llm.parent_span_id, turn.span_context.span_id());
        }
        assert_eq!(tool.parent_span_id, turn.span_context.span_id());

        let forwarded = seen_traceparent
            .lock()
            .unwrap()
            .clone()
            .expect("executor should receive traceparent header");
        let expected_tp = format!(
            "00-{}-{}-01",
            turn.span_context.trace_id(),
            turn.span_context.span_id()
        );
        assert_eq!(
            forwarded, expected_tp,
            "forwarded traceparent should parent executor spans to the turn span"
        );
    }

    /// A turn submitted with a verified `bot_tool_token` advertises the
    /// `credentials` selector on `centaur_execute`, includes the credentials
    /// instructions in the prompt, and forwards `bot_tool_token` to the
    /// executor when the model calls `centaur_execute` with
    /// `credentials: "bot"`.
    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn bot_tool_token_enables_credentials_selector_and_routes_bot_calls() {
        use crate::codemode::tests::{Seen, serve};
        use axum::{extract::State as Shared, response::IntoResponse};

        let seen = Seen::default();
        let executor = serve(
            vec![(
                "/v1/exec",
                200,
                json!({"ok": true, "result": 42, "logs": []}),
            )],
            &seen,
        )
        .await;

        let bodies: std::sync::Arc<std::sync::Mutex<Vec<Value>>> = Default::default();
        async fn responses(
            Shared(bodies): Shared<std::sync::Arc<std::sync::Mutex<Vec<Value>>>>,
            Json(body): Json<Value>,
        ) -> impl IntoResponse {
            let input = body["input"].as_array().cloned().unwrap_or_default();
            let last_user = input
                .iter()
                .rposition(|item| item["role"] == "user")
                .unwrap_or(0);
            let answered = input[last_user..]
                .iter()
                .any(|item| item["type"] == "function_call_output");
            bodies.lock().unwrap().push(body);
            let usage = json!({
                "input_tokens": 0, "input_tokens_details": {"cached_tokens": 0},
                "output_tokens": 0, "output_tokens_details": {"reasoning_tokens": 0}, "total_tokens": 0
            });
            let response = |status: &str, output: Value| json!({"id": "resp_1", "object": "response", "model": "luna", "status": status, "output": output, "usage": usage});
            let events = if answered {
                let part = json!({"type": "output_text", "text": "Done with bot creds.", "annotations": []});
                let message = |status: &str, content: Value| json!({"type": "message", "id": "msg_1", "role": "assistant", "status": status, "content": content});
                vec![
                    json!({"type": "response.created", "response": response("in_progress", json!([]))}),
                    json!({"type": "response.output_item.added", "output_index": 0, "item": message("in_progress", json!([]))}),
                    json!({"type": "response.output_text.delta", "item_id": "msg_1", "output_index": 0, "content_index": 0, "delta": "Done with bot creds."}),
                    json!({"type": "response.output_item.done", "output_index": 0, "item": message("completed", json!([part]))}),
                    json!({"type": "response.completed", "response": response("completed", json!([message("completed", json!([part]))]))}),
                ]
            } else {
                let call = json!({
                    "type": "function_call",
                    "id": "fc_bot_1",
                    "call_id": "call_bot_1",
                    "status": "completed",
                    "name": "centaur_execute",
                    "arguments": "{\"code\":\"return 42\",\"credentials\":\"bot\"}"
                });
                vec![
                    json!({"type": "response.created", "response": response("in_progress", json!([]))}),
                    json!({"type": "response.output_item.added", "output_index": 0, "item": call}),
                    json!({"type": "response.output_item.done", "output_index": 0, "item": call}),
                    json!({"type": "response.completed", "response": response("completed", json!([call]))}),
                ]
            };
            let stream = events
                .into_iter()
                .enumerate()
                .map(|(sequence, mut event)| {
                    event["sequence_number"] = json!(sequence);
                    format!(
                        "event: {}\ndata: {event}\n\n",
                        event["type"].as_str().unwrap()
                    )
                })
                .collect::<String>();
            ([("content-type", "text/event-stream")], stream)
        }

        let model_listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let model_url = format!("http://{}/v1", model_listener.local_addr().unwrap());
        let model_app = Router::new()
            .route("/v1/responses", post(responses))
            .with_state(bodies.clone());
        tokio::spawn(async move { axum::serve(model_listener, model_app).await });

        let brain = brain_with(&model_url, &executor, None).await;
        let thread = "slack:bot:ea:T1:D1:1700.1";
        let (user_token, _) = brain.token(thread, now());
        let (bot_token, _) = brain
            .signer
            .sign(
                &TurnGrant {
                    principal: "prn_bot_ea".into(),
                    fallback_principal: None,
                    requester: None,
                    thread_key: thread.into(),
                    execution_id: "exe_bot_1".into(),
                    tools: ToolPolicy::default(),
                    as_of: None,
                },
                now(),
            )
            .unwrap();

        let response = brain
            .client
            .post(format!("{}/v1/threads/{thread}/turns", brain.url))
            .header(AUTHORIZATION, brain.auth_header(thread))
            .json(&json!({
                "request_id": "exe_bot_1",
                "input_line": {
                    "type": "user",
                    "thread_key": thread,
                    "message": {"role": "user", "content": [{"type": "text", "text": "check gcal"}]},
                },
                "tool_token": user_token,
                "bot_tool_token": bot_token,
            }))
            .send()
            .await
            .unwrap();
        assert_eq!(response.status(), 200);

        let stream = events(&brain, thread, "exe_bot_1").await;
        assert!(stream.contains("Done with bot creds."), "{stream}");

        let seen = seen.lock().unwrap();
        assert_eq!(seen.len(), 1);
        assert_eq!(seen[0].1, format!("Bearer {bot_token}"));

        let bodies = bodies.lock().unwrap();
        let request_text = bodies[0].to_string();
        assert!(
            request_text.contains("[Credentials]"),
            "request should include credentials guidance: {request_text}"
        );
        assert!(
            request_text.contains("\"name\":\"centaur_execute\"")
                && request_text.contains("\"credentials\""),
            "centaur_execute tool should expose credentials selector: {request_text}"
        );
    }

    async fn multi_provider_server() -> (
        String,
        std::sync::Arc<std::sync::Mutex<Vec<Value>>>,
        std::sync::Arc<std::sync::Mutex<Vec<Value>>>,
        std::sync::Arc<std::sync::Mutex<Vec<(String, Value)>>>,
    ) {
        use axum::response::IntoResponse;
        let openai_bodies: std::sync::Arc<std::sync::Mutex<Vec<Value>>> = Default::default();
        let claude_bodies: std::sync::Arc<std::sync::Mutex<Vec<Value>>> = Default::default();
        let gemini_bodies: std::sync::Arc<std::sync::Mutex<Vec<(String, Value)>>> =
            Default::default();

        let oai = std::sync::Arc::clone(&openai_bodies);
        let openai_handler = move |Json(body): Json<Value>| {
            let oai = std::sync::Arc::clone(&oai);
            async move {
                let model = body["model"].as_str().unwrap_or("gpt-6.3-astra").to_owned();
                oai.lock().unwrap().push(body);
                let usage = json!({
                    "input_tokens": 10, "input_tokens_details": {"cached_tokens": 0},
                    "output_tokens": 5, "output_tokens_details": {"reasoning_tokens": 0}, "total_tokens": 15
                });
                let reply = "Deep Astra reply.";
                let part = json!({"type": "output_text", "text": reply, "annotations": []});
                let message = |status: &str, content: Value| json!({"type": "message", "id": "msg_1", "role": "assistant", "status": status, "content": content});
                let response = |status: &str, output: Value| json!({"id": "resp_1", "object": "response", "model": model, "status": status, "output": output, "usage": usage});
                let events = vec![
                    json!({"type": "response.created", "response": response("in_progress", json!([]))}),
                    json!({"type": "response.output_item.added", "output_index": 0, "item": message("in_progress", json!([]))}),
                    json!({"type": "response.output_text.delta", "item_id": "msg_1", "output_index": 0, "content_index": 0, "delta": reply}),
                    json!({"type": "response.output_item.done", "output_index": 0, "item": message("completed", json!([part]))}),
                    json!({"type": "response.completed", "response": response("completed", json!([message("completed", json!([part]))]))}),
                ];
                let stream = events
                    .into_iter()
                    .enumerate()
                    .map(|(sequence, mut event)| {
                        event["sequence_number"] = json!(sequence);
                        format!(
                            "event: {}\ndata: {event}\n\n",
                            event["type"].as_str().unwrap()
                        )
                    })
                    .collect::<String>();
                ([("content-type", "text/event-stream")], stream).into_response()
            }
        };

        let cld = std::sync::Arc::clone(&claude_bodies);
        let claude_handler = move |Json(body): Json<Value>| {
            let cld = std::sync::Arc::clone(&cld);
            async move {
                let model = body["model"]
                    .as_str()
                    .unwrap_or("claude-sonnet-5-5")
                    .to_owned();
                cld.lock().unwrap().push(body);
                let events = [
                    (
                        "message_start",
                        json!({"type": "message_start", "message": {"id": "msg_c1", "type": "message", "role": "assistant", "model": model, "content": [], "stop_reason": null, "stop_sequence": null, "usage": {"input_tokens": 5, "output_tokens": 1}}}),
                    ),
                    (
                        "content_block_start",
                        json!({"type": "content_block_start", "index": 0, "content_block": {"type": "text", "text": ""}}),
                    ),
                    (
                        "content_block_delta",
                        json!({"type": "content_block_delta", "index": 0, "delta": {"type": "text_delta", "text": "Quick Claude reply."}}),
                    ),
                    (
                        "content_block_stop",
                        json!({"type": "content_block_stop", "index": 0}),
                    ),
                    (
                        "message_delta",
                        json!({"type": "message_delta", "delta": {"stop_reason": "end_turn", "stop_sequence": null}, "usage": {"output_tokens": 4}}),
                    ),
                    ("message_stop", json!({"type": "message_stop"})),
                ];
                let stream = events
                    .into_iter()
                    .map(|(event, data)| format!("event: {event}\ndata: {data}\n\n"))
                    .collect::<String>();
                ([("content-type", "text/event-stream")], stream).into_response()
            }
        };

        let gem = std::sync::Arc::clone(&gemini_bodies);
        let gemini_handler = move |uri: axum::http::Uri, Json(body): Json<Value>| {
            let gem = std::sync::Arc::clone(&gem);
            async move {
                gem.lock().unwrap().push((uri.to_string(), body));
                let chunk = json!({
                    "candidates": [{
                        "content": {
                            "role": "model",
                            "parts": [{"text": "Quick Gemini reply."}]
                        },
                        "finishReason": "STOP"
                    }],
                    "usageMetadata": {
                        "promptTokenCount": 10,
                        "candidatesTokenCount": 4,
                        "totalTokenCount": 14
                    }
                });
                let sse = format!("data: {chunk}\n\n");
                (
                    StatusCode::OK,
                    [(axum::http::header::CONTENT_TYPE, "text/event-stream")],
                    sse,
                )
                    .into_response()
            }
        };

        let app = Router::new()
            .route("/v1/responses", post(openai_handler))
            .route("/v1/messages", post(claude_handler))
            .fallback(gemini_handler);
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let url = format!("http://{}/v1", listener.local_addr().unwrap());
        tokio::spawn(async move { axum::serve(listener, app).await });
        (url, openai_bodies, claude_bodies, gemini_bodies)
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn pdf_input_is_private_and_native_only_on_supported_backends() {
        let (url, openai, claude, gemini) = multi_provider_server().await;
        let brain = brain_with(&url, "http://127.0.0.1:1", None).await;
        let data = "JVBERi0xLjcKJSVFT0YK";
        for (i, model) in ["claude-sonnet-5-5", "gemini-2.5-flash", "gpt-6.3-astra"]
            .iter()
            .enumerate()
        {
            let thread = format!("slack:T:C:pdf{i}");
            let request = format!("exe_pdf{i}");
            let (token, _) = brain.token(&thread, now());
            let (status, response) = brain.submit_body(&thread, json!({
                "request_id":request,"tool_token":token,
                "input_line":{"type":"user","model":model,"thread_key":thread,"message":{"content":[
                    {"type":"text","text":"Read this document."},
                    {"type":"attachment","name":"report.pdf","mimeType":"application/pdf","fileId":"Fpdf","dataBase64":data}
                ]}}
            })).await;
            assert_eq!(status, 200);
            assert!(!response.to_string().contains(data));
            let stream = events(&brain, &thread, &request).await;
            assert!(stream.contains("event: session.execution_completed"));
            assert!(stream.contains("report.pdf"));
            assert!(!stream.contains(data));
            assert!(!stream.contains("image_file_ids"));
        }
        let claude = claude.lock().unwrap();
        let gemini = gemini.lock().unwrap();
        let codex = openai.lock().unwrap();
        assert!(claude[0]["messages"].as_array().unwrap().iter().any(|m| {
            m["content"].as_array().is_some_and(|parts| {
                parts.iter().any(|p| {
                    p["type"] == "document"
                        && p["source"]["media_type"] == "application/pdf"
                        && p["source"]["data"] == data
                })
            })
        }));
        assert!(gemini[0].1["contents"].as_array().unwrap().iter().any(|m| {
            m["parts"].as_array().is_some_and(|parts| {
                parts.iter().any(|p| {
                    p["inlineData"]["mimeType"] == "application/pdf"
                        && p["inlineData"]["data"] == data
                })
            })
        }));
        assert!(!codex[0].to_string().contains(data));
        assert!(codex[0].to_string().contains("PDF omitted"));
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn per_turn_same_provider_thinking_escalation_reuses_session() {
        let (url, openai_bodies, _, _) = multi_provider_server().await;
        let brain = brain_with(&url, "http://127.0.0.1:1", None).await;
        let thread = "slack:T:C:same-provider-routing";
        let (token, _) = brain.token(thread, now());

        let check_stream = |stream: String, effort: &str| {
            assert!(stream.contains("Deep Astra reply."));
            for kind in ["session.first_token", "session.execution_completed"] {
                let frame = stream
                    .split("\n\n")
                    .find(|frame| frame.contains(&format!("event: {kind}")))
                    .unwrap();
                let data = frame
                    .lines()
                    .find_map(|line| line.strip_prefix("data: "))
                    .unwrap();
                let payload: Value = serde_json::from_str(data).unwrap();
                assert_eq!(payload["model"], "gpt-6.3-astra");
                assert_eq!(payload["reasoning_effort"], effort);
            }
        };

        // Turn 1: gpt-6.3-astra / medium.
        let (status, body) = brain
            .submit_body(
                thread,
                json!({
                    "request_id": "exe_1",
                    "tool_token": token,
                    "input_line": {
                        "type": "user",
                        "model": "gpt-6.3-astra",
                        "reasoning": "medium",
                        "message": {"content": [{"type": "text", "text": "quick check"}]}
                    }
                }),
            )
            .await;
        assert_eq!(status, 200, "{body}");
        assert_eq!(body["model"], "gpt-6.3-astra");
        assert_eq!(body["reasoning"], "medium");
        check_stream(events(&brain, thread, "exe_1").await, "medium");

        // Turn 2: escalate thinking to high on the same model & session.
        let (status, body) = brain
            .submit_body(
                thread,
                json!({
                    "request_id": "exe_2",
                    "tool_token": token,
                    "input_line": {
                        "type": "user",
                        "model": "gpt-6.3-astra",
                        "reasoning": "high",
                        "message": {"content": [{"type": "text", "text": "deep architectural dive"}]}
                    }
                }),
            )
            .await;
        assert_eq!(status, 200, "{body}");
        assert_eq!(body["model"], "gpt-6.3-astra");
        assert_eq!(body["reasoning"], "high");
        check_stream(events(&brain, thread, "exe_2").await, "high");

        // Turn 3: omit model/reasoning (fail-open) -> keeps gpt-6.3-astra / high.
        let (status, body) = brain
            .submit_body(
                thread,
                json!({
                    "request_id": "exe_3",
                    "tool_token": token,
                    "input_line": {
                        "type": "user",
                        "message": {"content": [{"type": "text", "text": "one more question"}]}
                    }
                }),
            )
            .await;
        assert_eq!(status, 200, "{body}");
        assert_eq!(body["model"], "gpt-6.3-astra");
        assert_eq!(body["reasoning"], "high");
        check_stream(events(&brain, thread, "exe_3").await, "high");

        // A human Slack follow-up keeps the model, but -rsn applies to one turn.
        let (status, body) = brain
            .submit_body(
                thread,
                json!({
                    "request_id": "exe_4",
                    "tool_token": token,
                    "metadata": {"slackbot_human": true},
                    "input_line": {
                        "type": "user",
                        "message": {"content": [{"type": "text", "text": "normal effort again"}]}
                    }
                }),
            )
            .await;
        assert_eq!(status, 200, "{body}");
        assert_eq!(body["model"], "gpt-6.3-astra");
        assert_eq!(body["reasoning"], "low");
        check_stream(events(&brain, thread, "exe_4").await, "low");

        let effective_effort = |req: &Value| -> Option<String> {
            req["input"]
                .as_array()
                .and_then(|items| {
                    items.iter().rev().find_map(|item| {
                        (item["type"] == "configuration_update")
                            .then(|| item["reasoning"]["effort"].as_str())
                            .flatten()
                            .map(str::to_owned)
                    })
                })
                .or_else(|| req["reasoning"]["effort"].as_str().map(str::to_owned))
        };
        let recorded = openai_bodies.lock().unwrap();
        assert_eq!(recorded.len(), 4, "recorded: {recorded:?}");
        assert_eq!(recorded[0]["model"], "gpt-6.3-astra");
        assert_eq!(effective_effort(&recorded[0]).as_deref(), Some("medium"));
        assert_eq!(recorded[1]["model"], "gpt-6.3-astra");
        assert_eq!(
            effective_effort(&recorded[1]).as_deref(),
            Some("high"),
            "turn 2 request: {}",
            recorded[1]
        );
        assert_eq!(
            recorded[1]["prompt_cache_key"], recorded[0]["prompt_cache_key"],
            "same-model thinking escalation must reuse the existing session & prompt cache"
        );
        assert!(
            recorded[1]["input"].to_string().contains("quick check"),
            "turn 2 must keep turn 1 history: {}",
            recorded[1]
        );
        assert_eq!(recorded[2]["model"], "gpt-6.3-astra");
        assert_eq!(effective_effort(&recorded[2]).as_deref(), Some("high"));
        assert_eq!(
            recorded[2]["prompt_cache_key"], recorded[0]["prompt_cache_key"],
            "fail-open follow-up must keep the same session"
        );
        assert!(
            recorded[2]["input"]
                .to_string()
                .contains("deep architectural dive"),
            "turn 3 must keep turn 2 history: {}",
            recorded[2]
        );
        assert_eq!(recorded[3]["model"], "gpt-6.3-astra");
        assert_eq!(effective_effort(&recorded[3]).as_deref(), Some("low"));
        assert_eq!(
            recorded[3]["prompt_cache_key"],
            recorded[0]["prompt_cache_key"]
        );
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn per_turn_cross_provider_escalation_preserves_transcript() {
        let (url, openai_bodies, claude_bodies, gemini_bodies) = multi_provider_server().await;
        let brain = brain_with(&url, "http://127.0.0.1:1", None).await;

        // 1. Claude Sonnet (low) -> OpenAI gpt-6.3-astra (high) -> fail-open follow-up.
        let claude_thread = "slack:T:C:claude-to-astra";
        let (token, _) = brain.token(claude_thread, now());
        let (status, body) = brain
            .submit_body(
                claude_thread,
                json!({
                    "request_id": "exe_c1",
                    "tool_token": token,
                    "input_line": {
                        "type": "user",
                        "model": "claude-sonnet-5-5",
                        "reasoning": "low",
                        "message": {"content": [{"type": "text", "text": "hello from turn 1 claude"}]}
                    }
                }),
            )
            .await;
        assert_eq!(status, 200, "{body}");
        assert_eq!(body["model"], "claude-sonnet-5-5");
        assert_eq!(body["reasoning"], "low");
        assert!(
            events(&brain, claude_thread, "exe_c1")
                .await
                .contains("Quick Claude reply.")
        );

        let (status, body) = brain
            .submit_body(
                claude_thread,
                json!({
                    "request_id": "exe_c2",
                    "tool_token": token,
                    "input_line": {
                        "type": "user",
                        "model": "gpt-6.3-astra",
                        "reasoning": "high",
                        "message": {"content": [{"type": "text", "text": "now escalate to astra"}]}
                    }
                }),
            )
            .await;
        assert_eq!(status, 200, "{body}");
        assert_eq!(body["model"], "gpt-6.3-astra");
        assert_eq!(body["reasoning"], "high");
        let stream = events(&brain, claude_thread, "exe_c2").await;
        assert!(
            stream.contains("Deep Astra reply."),
            "exe_c2 stream: {stream}"
        );

        // Fail-open follow-up (no model/reasoning) stays on gpt-6.3-astra / high.
        let (status, body) = brain
            .submit_body(
                claude_thread,
                json!({
                    "request_id": "exe_c3",
                    "tool_token": token,
                    "input_line": {
                        "type": "user",
                        "message": {"content": [{"type": "text", "text": "follow up without route"}]}
                    }
                }),
            )
            .await;
        assert_eq!(status, 200, "{body}");
        assert_eq!(body["model"], "gpt-6.3-astra");
        assert_eq!(body["reasoning"], "high");
        assert!(
            events(&brain, claude_thread, "exe_c3")
                .await
                .contains("Deep Astra reply.")
        );

        {
            let claude_seen = claude_bodies.lock().unwrap();
            assert_eq!(claude_seen.len(), 1);
            assert_eq!(claude_seen[0]["model"], "claude-sonnet-5-5");
            let oai_seen = openai_bodies.lock().unwrap();
            assert_eq!(oai_seen.len(), 2);
            assert_eq!(oai_seen[0]["model"], "gpt-6.3-astra");
            assert_eq!(oai_seen[0]["reasoning"]["effort"], "high");
            let input_str = oai_seen[0]["input"].to_string();
            assert!(
                input_str.contains("hello from turn 1 claude"),
                "escalated Astra turn must inherit Claude user turn: {input_str}"
            );
            assert!(
                input_str.contains("Quick Claude reply."),
                "escalated Astra turn must inherit Claude assistant reply: {input_str}"
            );
            assert_eq!(oai_seen[1]["model"], "gpt-6.3-astra");
            assert_eq!(oai_seen[1]["reasoning"]["effort"], "high");
        }

        // 2. Gemini 2.5 Flash (low) -> OpenAI gpt-6.3-astra (high).
        let gemini_thread = "slack:T:C:gemini-to-astra";
        let (token, _) = brain.token(gemini_thread, now());
        let (status, body) = brain
            .submit_body(
                gemini_thread,
                json!({
                    "request_id": "exe_g1",
                    "tool_token": token,
                    "input_line": {
                        "type": "user",
                        "model": "gemini-2.5-flash",
                        "reasoning": "low",
                        "message": {"content": [{"type": "text", "text": "hello from turn 1 gemini"}]}
                    }
                }),
            )
            .await;
        assert_eq!(status, 200, "{body}");
        assert_eq!(body["model"], "gemini-2.5-flash");
        assert!(
            events(&brain, gemini_thread, "exe_g1")
                .await
                .contains("Quick Gemini reply.")
        );

        let (status, body) = brain
            .submit_body(
                gemini_thread,
                json!({
                    "request_id": "exe_g2",
                    "tool_token": token,
                    "input_line": {
                        "type": "user",
                        "model": "gpt-6.3-astra",
                        "reasoning": "high",
                        "message": {"content": [{"type": "text", "text": "now escalate from gemini"}]}
                    }
                }),
            )
            .await;
        assert_eq!(status, 200, "{body}");
        assert_eq!(body["model"], "gpt-6.3-astra");
        assert_eq!(body["reasoning"], "high");
        assert!(
            events(&brain, gemini_thread, "exe_g2")
                .await
                .contains("Deep Astra reply.")
        );

        {
            let gemini_seen = gemini_bodies.lock().unwrap();
            assert_eq!(gemini_seen.len(), 1);
            assert!(
                gemini_seen[0].0.contains("gemini-2.5-flash"),
                "expected gemini-2.5-flash URI, got {}",
                gemini_seen[0].0
            );
            let oai_seen = openai_bodies.lock().unwrap();
            assert_eq!(oai_seen.len(), 3);
            assert_eq!(oai_seen[2]["model"], "gpt-6.3-astra");
            assert_eq!(oai_seen[2]["reasoning"]["effort"], "high");
            let input_str = oai_seen[2]["input"].to_string();
            assert!(
                input_str.contains("hello from turn 1 gemini"),
                "escalated Astra turn must inherit Gemini user turn: {input_str}"
            );
            assert!(
                input_str.contains("Quick Gemini reply."),
                "escalated Astra turn must inherit Gemini assistant reply: {input_str}"
            );
        }
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn ambient_pins_on_turn_1_skips_turn_2_steer_tokenless_and_404_upgrades() {
        use centaur_codemode_protocol::wire::AMBIENT_PATH;
        use std::sync::{Arc, Mutex};

        let calls: Arc<Mutex<Vec<String>>> = Arc::default();
        let current_ambient = Arc::new(Mutex::new(Some(json!({
            "catalog_revision": "rev_v1",
            "ambient": "// tools.demo — Demo\ndeclare module \"tools.demo\"{\nfunction v1(args:{text:string;});\n}\n",
            "truncated": false
        }))));
        let calls_for_route = Arc::clone(&calls);
        let payload_for_route = Arc::clone(&current_ambient);

        let app = Router::new()
            .route(
                AMBIENT_PATH,
                get(move |headers: HeaderMap| {
                    let calls = Arc::clone(&calls_for_route);
                    let payload = Arc::clone(&payload_for_route);
                    async move {
                        let auth = headers
                            .get(AUTHORIZATION)
                            .and_then(|v| v.to_str().ok())
                            .unwrap_or_default()
                            .to_owned();
                        calls.lock().unwrap().push(auth);
                        match payload.lock().unwrap().clone() {
                            Some(body) => Json(body).into_response(),
                            None => StatusCode::NOT_FOUND.into_response(),
                        }
                    }
                }),
            )
            .route(
                "/v1/exec",
                post(|| async { Json(json!({"ok": true, "result": 42, "logs": []})) }),
            );
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let executor_url = format!("http://{}", listener.local_addr().unwrap());
        tokio::spawn(async move { axum::serve(listener, app).await });

        let (model_url, bodies) = model_server(None).await;
        let brain = brain_with(&model_url, &executor_url, None).await;

        let latest_instructions = || {
            let bodies = bodies.lock().unwrap();
            developer_texts(bodies.last().unwrap())
                .into_iter()
                .find(|text| text.contains(&crate::prompt::base(false)))
                .expect("developer instructions")
        };

        // 1. A steer on a brand-new thread returns 409, makes zero /ambient calls,
        //    and leaves the thread unpinned so Turn 1 still fetches /ambient.
        let thread = "slack:T:C:ambient-lifecycle";
        let (tok1, _) = brain.token(thread, now() - 30);
        let (status, _) = brain
            .submit_body(
                thread,
                json!({
                    "request_id": "exe_steer_empty",
                    "steer": true,
                    "input_line": {"type": "user", "message": {"content": [{"type": "text", "text": "steer"}]}},
                    "tool_token": tok1,
                }),
            )
            .await;
        assert_eq!(status, 409);
        assert!(
            calls.lock().unwrap().is_empty(),
            "steer=true must not fetch /ambient"
        );
        assert_eq!(
            brain.sessions.resolve(thread).await.unwrap().system_prompt,
            None,
            "rejected steer must not pin system_prompt"
        );

        // 2. Turn 1 fetches /ambient once with the turn token and pins it.
        let (status, body) = brain.submit(thread, "exe_1", Some(&tok1)).await;
        assert_eq!(status, 200, "{body}");
        assert!(
            events(&brain, thread, "exe_1")
                .await
                .contains("The answer is 42.")
        );
        assert_eq!(*calls.lock().unwrap(), vec![format!("Bearer {tok1}")]);
        let turn1_instructions = latest_instructions();
        assert!(turn1_instructions.contains("---\n\n[Available connectors]\n"));
        assert!(turn1_instructions.contains("function v1(args:{text:string;});"));
        let pinned_in_store = brain
            .sessions
            .resolve(thread)
            .await
            .unwrap()
            .system_prompt
            .expect("pinned in SessionIds");
        assert!(pinned_in_store.contains("function v1(args:{text:string;});"));

        // 3. Simulate executor catalog hot-reload; Turn 2 makes zero /ambient calls
        //    and sends 100% identical system instructions (KV cache stability).
        *current_ambient.lock().unwrap() = Some(json!({
            "catalog_revision": "rev_v2",
            "ambient": "// tools.demo — Demo\ndeclare module \"tools.demo\"{\nfunction v2_reloaded(args:{});\n}\n",
            "truncated": false
        }));
        let (tok2, _) = brain.token(thread, now());
        let (status, body) = brain.submit(thread, "exe_2", Some(&tok2)).await;
        assert_eq!(status, 200, "{body}");
        assert!(
            events(&brain, thread, "exe_2")
                .await
                .contains("The answer is 42.")
        );
        assert_eq!(calls.lock().unwrap().len(), 1);
        let turn2_instructions = latest_instructions();
        assert_eq!(turn2_instructions, turn1_instructions);
        assert!(!turn2_instructions.contains("v2_reloaded"));

        // 4. tool_token: None makes zero /ambient calls and injects no catalog.
        let tokenless = "slack:T:C:ambient-tokenless";
        let (status, body) = brain.submit(tokenless, "exe_nt1", None).await;
        assert_eq!(status, 200, "{body}");
        assert!(
            events(&brain, tokenless, "exe_nt1")
                .await
                .contains("The answer is 42.")
        );
        assert_eq!(calls.lock().unwrap().len(), 1);
        assert!(
            !latest_instructions().contains("---\n\n[Available connectors]\n"),
            "{}",
            latest_instructions()
        );

        // 5. Rolling deploy 404 on Turn 1 degrades gracefully and pins absence so
        //    Turn 2 keeps Turn 1's prompt even after executor upgrades to 200 OK.
        *current_ambient.lock().unwrap() = None;
        let rolling = "slack:T:C:ambient-rolling";
        let (tok_r1, _) = brain.token(rolling, now());
        let (status, body) = brain.submit(rolling, "exe_r1", Some(&tok_r1)).await;
        assert_eq!(status, 200, "{body}");
        assert!(
            events(&brain, rolling, "exe_r1")
                .await
                .contains("The answer is 42.")
        );
        assert_eq!(calls.lock().unwrap().len(), 2);
        let rolling_t1 = latest_instructions();
        assert!(
            !rolling_t1.contains("---\n\n[Available connectors]\n"),
            "{rolling_t1}"
        );

        *current_ambient.lock().unwrap() = Some(json!({
            "catalog_revision": "rev_v3",
            "ambient": "// tools.late — Late\ndeclare module \"tools.late\"{\nfunction late();\n}\n",
            "truncated": false
        }));
        let (tok_r2, _) = brain.token(rolling, now());
        let (status, body) = brain.submit(rolling, "exe_r2", Some(&tok_r2)).await;
        assert_eq!(status, 200, "{body}");
        assert!(
            events(&brain, rolling, "exe_r2")
                .await
                .contains("The answer is 42.")
        );
        assert_eq!(
            calls.lock().unwrap().len(),
            2,
            "Turn 2 must not re-fetch /ambient after Turn 1 pinned 404 absence"
        );
        assert_eq!(latest_instructions(), rolling_t1);
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn postgres_sqlstore_to_sqlgates_cutover_and_restart_safety() {
        use nanocode::{
            backend::Prompt,
            durability::{Sql, SqlStatement},
            session_host::{SessionLog, Submission, TurnState},
        };
        use nanocode_store_sql::{PgOptions, PgPool, PgSql};
        use serde_json::value::to_raw_value;
        use sqlx::{Connection as _, PgConnection};

        let Ok(admin_base_url) = std::env::var("BRAIN_TEST_POSTGRES_ADMIN_URL") else {
            eprintln!(
                "skipping: set BRAIN_TEST_POSTGRES_ADMIN_URL to verify Postgres SqlStore -> SqlGates cutover"
            );
            return;
        };

        let db_name = format!("centaur_brain_cutover_{}", uuid::Uuid::now_v7().simple());
        {
            let mut admin = PgConnection::connect(&admin_base_url).await.unwrap();
            sqlx::raw_sql(sqlx::AssertSqlSafe(format!("CREATE DATABASE {db_name}")))
                .execute(&mut admin)
                .await
                .unwrap();
            admin.close().await.unwrap();
        }

        let mut admin_url = url::Url::parse(&admin_base_url).unwrap();
        admin_url.set_path(&format!("/{db_name}"));
        admin_url.set_query(None);
        let mut brain_url = admin_url.clone();
        brain_url.set_username("centaur_brain").unwrap();
        brain_url.set_password(Some("cutover-test-pw")).unwrap();
        let admin_url = admin_url.to_string();
        let brain_url = brain_url.to_string();

        // 1. Apply centaur-brain's production schema & least-privileged `centaur_brain` role.
        crate::migrate::run(&admin_url, Some(&brain_url))
            .await
            .expect("centaur-brain migrate must succeed on Postgres 16");

        // The original storage migration still applies to personal threads.
        let thread_a = "slack:T1:D123:1700000001.000100";
        let sess_a = uuid::Uuid::now_v7().to_string();
        let thread_b = "slack:T1:D123:1700000002.000200";
        let sess_b = uuid::Uuid::now_v7().to_string();
        let thread_c = "slack:T1:D123:1700000003.000300";
        let sess_c = uuid::Uuid::now_v7().to_string();
        let old_room = "slack:T1:C123:1700000002.000200";
        let state_only = uuid::Uuid::now_v7().to_string();
        let old_group = "slack:T1:G123:1700000003.000300";
        let log_only = uuid::Uuid::now_v7().to_string();

        // 2. Connect strictly as `centaur_brain` (search_path = nanocode, no public access)
        // and pre-seed 0044's exact SqlStore tables + SessionLog + legacy nanocode_log.
        {
            let mut conn = PgConnection::connect(&brain_url).await.unwrap();
            for (tkey, sid) in [
                (thread_a, &sess_a),
                (thread_b, &sess_b),
                (thread_c, &sess_c),
                (old_room, &state_only),
                (old_group, &log_only),
            ] {
                sqlx::query(
                    "INSERT INTO nanocode.thread_sessions (thread_key, session_id, system_prompt) \
                     VALUES ($1, $2, 'Keep answers crisp.')",
                )
                .bind(tkey)
                .bind(sid)
                .execute(&mut conn)
                .await
                .unwrap();
            }
            conn.close().await.unwrap();
        }
        let seed_brain_url = brain_url.clone();
        let seed_sess_a = sess_a.clone();
        let seed_sess_b = sess_b.clone();
        let seed_sess_c = sess_c.clone();
        let thread_a_old_seq = tokio::task::spawn_blocking(move || {
            nanocode_executor::Builder::new_multi_thread()
                .enable_all()
                .build()
                .unwrap()
                .block_on(async move {
                    let pool = PgPool::new(PgOptions::parse(&seed_brain_url).unwrap(), 2);
                    let pg = PgSql::reading(pool.clone(), pool);
                    let migrated = SessionLog::migrate(&pg).await.unwrap();

                    let ddl = [
                        "CREATE TABLE IF NOT EXISTS nanocode_formats (component TEXT PRIMARY KEY, version BIGINT NOT NULL)",
                        "INSERT INTO nanocode_formats (component, version) VALUES ('records', 4) ON CONFLICT (component) DO UPDATE SET version = EXCLUDED.version",
                        "CREATE TABLE IF NOT EXISTS states (id TEXT PRIMARY KEY, revision TEXT NOT NULL, payload TEXT NOT NULL, ord BIGINT GENERATED BY DEFAULT AS IDENTITY)",
                        "CREATE TABLE IF NOT EXISTS owners (id TEXT PRIMARY KEY, owner TEXT NOT NULL, fence TEXT NOT NULL, revision TEXT, expires BIGINT)",
                        "CREATE TABLE IF NOT EXISTS records (id BIGINT GENERATED BY DEFAULT AS IDENTITY PRIMARY KEY, key TEXT NOT NULL UNIQUE, value TEXT NOT NULL, holder TEXT, orphaned BIGINT)",
                        "CREATE INDEX IF NOT EXISTS records_holder ON records (holder) WHERE holder IS NOT NULL",
                        "CREATE INDEX IF NOT EXISTS records_orphaned ON records (orphaned) WHERE orphaned IS NOT NULL",
                        "CREATE TABLE IF NOT EXISTS state_records (record BIGINT NOT NULL, state_id TEXT NOT NULL, PRIMARY KEY (record, state_id))",
                        "CREATE INDEX IF NOT EXISTS state_records_state ON state_records (state_id)",
                        "CREATE TABLE IF NOT EXISTS nanocode_log (scope TEXT NOT NULL, seq BIGINT NOT NULL, entry TEXT NOT NULL, PRIMARY KEY (scope, seq))",
                    ];
                    let stmts: Vec<SqlStatement<'_>> = ddl
                        .iter()
                        .map(|sql| SqlStatement {
                            sql,
                            params: Vec::new(),
                        })
                        .collect();
                    pg.transaction("seed_0044_sqlstore_schema", &stmts)
                        .await
                        .unwrap();

                    for sid in [&seed_sess_a, &seed_sess_b, &state_only] {
                        pg.transaction(
                            "seed_sqlstore_rows",
                            &[
                                SqlStatement {
                                    sql: "INSERT INTO states (id, revision, payload) VALUES ($1::text, '1', '{\"legacy_sqlstore\":true}')",
                                    params: vec![sid.as_str()],
                                },
                                SqlStatement {
                                    sql: "INSERT INTO owners (id, owner, fence, revision) VALUES ($1::text, '', '1', '1')",
                                    params: vec![sid.as_str()],
                                },
                            ],
                        )
                        .await
                        .unwrap();
                    }
                    pg.transaction(
                        "seed_records_and_legacy_log",
                        &[
                            SqlStatement {
                                sql: "INSERT INTO records (id, key, value) VALUES (1, 'rec_gregs_1', '{\"turn\":1}')",
                                params: Vec::new(),
                            },
                            SqlStatement {
                                sql: "INSERT INTO state_records (record, state_id) VALUES (1, $1::text)",
                                params: vec![seed_sess_a.as_str()],
                            },
                            SqlStatement {
                                sql: "INSERT INTO nanocode_log (scope, seq, entry) VALUES ($1::text, 7, '{\"legacy\":true}'), ($2::text, 7, '{\"legacy\":true}')",
                                params: vec![seed_sess_c.as_str(), log_only.as_str()],
                            },
                        ],
                    )
                    .await
                    .unwrap();

                    // Seed Thread A's completed Turn 1 in 0044's SessionLog (gpt-6.3-astra / medium).
                    let log_a =
                        SessionLog::new(std::sync::Arc::new(pg), seed_sess_a.as_str(), &migrated);
                    let sub = Submission {
                        request_id: "exe_old_a1".into(),
                        prompt: Prompt::new("old summoning circle message"),
                        hand: None,
                        metadata: to_raw_value(&json!({
                            "thread_key": thread_a,
                            "session": {
                                "model": {"backend": "codex", "model": "gpt-6.3-astra"},
                                "thinking": "medium",
                                "service_tier": "standard"
                            }
                        }))
                        .unwrap(),
                    };
                    log_a.submit(&sub).await.unwrap();
                    let mut ok = serde_json::Map::new();
                    ok.insert(
                        "ok".into(),
                        json!({"session_id": seed_sess_a, "model": "gpt-6.3-astra", "message": "old reply"}),
                    );
                    let (_, done_ev) = log_a
                        .finish("exe_old_a1", TurnState::Completed, &ok)
                        .await
                        .unwrap()
                        .unwrap();
                    done_ev.seq
                })
        })
        .await
        .unwrap();

        let (model_url, openai_bodies, claude_bodies, _) = multi_provider_server().await;
        let (private_pem, public_pem) = keys::pair();

        struct PgBrain {
            brain: Brain,
            server_task: tokio::task::JoinHandle<()>,
            worker_join: Option<std::thread::JoinHandle<()>>,
        }
        impl PgBrain {
            async fn shutdown(mut self) {
                self.server_task.abort();
                drop(self.brain);
                if let Some(join) = self.worker_join.take() {
                    let _ = tokio::task::spawn_blocking(move || join.join()).await;
                }
            }
        }

        let boot_brain = |db_url: String, model_url: String, priv_pem: String, pub_pem: String| async move {
            let (commands, receiver) = mpsc::unbounded_channel();
            let code_mode = std::sync::Arc::new(
                crate::codemode::CodeMode::new(
                    crate::codemode::Endpoints {
                        executor_url: "http://127.0.0.1:1".into(),
                    },
                    tokio::runtime::Handle::current(),
                )
                .unwrap(),
            );
            let worker_join = worker::spawn(
                worker::Config {
                    allowed: worker::AllowedBackends::ALL,
                    hands: None,
                    database_url: Some(db_url.clone()),
                    default_model: "claude-sonnet-4-6".into(),
                    thinking: "low".into(),
                    codex_fast_models: Vec::new(),
                    openai: worker::openai_client(Some(&model_url), worker::CodexAuthMode::ApiKey)
                        .unwrap(),
                    anthropic_base_url: Some(model_url.clone()),
                    anthropic_auth_mode: worker::AnthropicAuthMode::ApiKey,
                    gemini_base_url: Some(model_url),
                    code_mode: std::sync::Arc::clone(&code_mode),
                    activity_events: None,
                    tracer: None,
                    capture_transcripts: false,
                    capture_tool_traces: false,
                },
                receiver,
            )
            .unwrap();
            let sessions = SessionIds::new(Some(&db_url)).unwrap();
            let state = AppState {
                allowed: worker::AllowedBackends::ALL,
                allowed_slack_channels: None,
                code_mode,
                commands,
                sessions: sessions.clone(),
                verifier: TurnTokenVerifier::from_pem(pub_pem.as_bytes()).unwrap(),
                hands_verifier: TurnTokenVerifier::from_pem_for(pub_pem.as_bytes(), HANDS_AUDIENCE)
                    .unwrap(),
            };
            let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
            let addr = listener.local_addr().unwrap();
            let server_task = tokio::spawn(async move {
                let _ = axum::serve(listener, router(state)).await;
            });
            PgBrain {
                brain: Brain {
                    url: format!("http://{addr}"),
                    signer: TurnTokenSigner::from_pem(priv_pem.as_bytes()).unwrap(),
                    client: reqwest::Client::builder().no_proxy().build().unwrap(),
                    sessions,
                },
                server_task,
                worker_join: Some(worker_join),
            }
        };

        // 3a. Boot rebased SqlGates centaur-brain against the 0044-seeded Postgres 16 DB.
        let pg_brain1 = boot_brain(
            brain_url.clone(),
            model_url.clone(),
            private_pem.clone(),
            public_pem.clone(),
        )
        .await;

        // Wait until worker finishes open_storage() migrations by querying a status route.
        let status_resp = pg_brain1
            .brain
            .client
            .get(format!(
                "{}/v1/threads/{}",
                pg_brain1.brain.url,
                urlencoding::encode(thread_a)
            ))
            .header(AUTHORIZATION, pg_brain1.brain.auth_header(thread_a))
            .send()
            .await
            .unwrap();
        assert_eq!(status_resp.status(), 200);

        {
            let mut conn = PgConnection::connect(&brain_url).await.unwrap();
            let tables: Vec<(String,)> = sqlx::query_as(
                "SELECT relname::text FROM pg_class \
                 WHERE relnamespace = to_regnamespace('nanocode') AND relkind = 'r'",
            )
            .fetch_all(&mut conn)
            .await
            .unwrap();
            let names: std::collections::HashSet<String> =
                tables.into_iter().map(|(n,)| n).collect();
            for expected in [
                "states",
                "owners",
                "records",
                "state_records",
                "centaur_session_summaries",
                "centaur_turn_restarts",
            ] {
                assert!(
                    names.contains(expected),
                    "missing table {expected}: {names:?}"
                );
            }
            assert!(
                names.iter().any(|n| n.starts_with("mws_log")),
                "expected SqlGates mws_log* tables in nanocode schema: {names:?}"
            );
            let components: Vec<(String,)> =
                sqlx::query_as("SELECT component FROM nanocode_formats ORDER BY component")
                    .fetch_all(&mut conn)
                    .await
                    .unwrap();
            let comp_names: Vec<String> = components.into_iter().map(|(c,)| c).collect();
            assert!(comp_names.contains(&"records".to_owned()), "{comp_names:?}");
            assert!(
                comp_names.contains(&"session_log".to_owned()),
                "{comp_names:?}"
            );
            assert!(
                comp_names.contains(&"gatelog_log".to_owned()),
                "{comp_names:?}"
            );
            conn.close().await.unwrap();
        }

        // Neither a legacy checkpoint nor a legacy event log is a fresh room.
        for key in [old_room, old_group] {
            let (status, body) = pg_brain1.brain.submit(key, "new", None).await;
            assert_eq!(status, 409, "{body}");
            assert!(
                body["error"]
                    .as_str()
                    .unwrap()
                    .contains("Start a new thread")
            );
        }
        // Reject the room before looking up or changing an old decision.
        let brain = &pg_brain1.brain;
        let decision = brain
            .client
            .post(format!(
                "{}/v1/threads/{old_room}/account-approvals",
                brain.url
            ))
            .header(AUTHORIZATION, brain.auth_header(old_room))
            .json(&json!({"viewer": "prn_test", "decision": {
                "id": "stale", "payload_hash": "old", "choice": "decline"
            }}))
            .send()
            .await
            .unwrap();
        assert_eq!(decision.status(), 409);

        // 3b. Reply to all three pre-existing personal threads.
        // Thread A (0044 SqlStore + SessionLog): recovers gpt-6.3-astra / medium from log_turns.
        let (tok_a, _) = pg_brain1.brain.token(thread_a, now());
        let (st_a, body_a) = pg_brain1
            .brain
            .submit_body(
                thread_a,
                json!({
                    "request_id": "exe_reply_a2",
                    "tool_token": tok_a,
                    "input_line": {
                        "type": "user",
                        "message": {"content": [{"type": "text", "text": "reply in old 0044 summoning circle thread"}]}
                    }
                }),
            )
            .await;
        assert_eq!(st_a, 200, "{body_a}");
        assert_eq!(body_a["model"], "gpt-6.3-astra");
        assert_eq!(body_a["reasoning"], "medium");
        let sse_a = events(&pg_brain1.brain, thread_a, "exe_reply_a2").await;
        assert!(sse_a.contains("Deep Astra reply."), "{sse_a}");
        let min_id_a = sse_a
            .lines()
            .filter_map(|l| l.strip_prefix("id: "))
            .filter_map(|s| s.trim().parse::<u64>().ok())
            .min()
            .unwrap();
        assert!(
            min_id_a > thread_a_old_seq * crate::projector::EVENTS_PER_ENTRY,
            "new event id {min_id_a} must exceed 0044 Turn 1 seq {thread_a_old_seq}"
        );

        // Thread B (0044 SqlStore + thread_sessions only, no log_turns): opens cleanly without crashing.
        let (tok_b, _) = pg_brain1.brain.token(thread_b, now());
        let (st_b, body_b) = pg_brain1
            .brain
            .submit_body(
                thread_b,
                json!({
                    "request_id": "exe_reply_b1",
                    "tool_token": tok_b,
                    "input_line": {
                        "type": "user",
                        "message": {"content": [{"type": "text", "text": "reply in sqlstore-only thread"}]}
                    }
                }),
            )
            .await;
        assert_eq!(st_b, 200, "{body_b}");
        assert!(
            events(&pg_brain1.brain, thread_b, "exe_reply_b1")
                .await
                .contains("Quick Claude reply.")
        );

        // Thread C (pre-0044 nanocode_log thread): seeds CUTOVER_SEQ_FLOOR (1 << 32).
        let (tok_c, _) = pg_brain1.brain.token(thread_c, now());
        let (st_c, body_c) = pg_brain1
            .brain
            .submit_body(
                thread_c,
                json!({
                    "request_id": "exe_reply_c1",
                    "tool_token": tok_c,
                    "input_line": {
                        "type": "user",
                        "message": {"content": [{"type": "text", "text": "reply in pre-0044 nanocode_log thread"}]}
                    }
                }),
            )
            .await;
        assert_eq!(st_c, 200, "{body_c}");
        let sse_c = events(&pg_brain1.brain, thread_c, "exe_reply_c1").await;
        assert!(sse_c.contains("Quick Claude reply."), "{sse_c}");
        let min_id_c = sse_c
            .lines()
            .filter_map(|l| l.strip_prefix("id: "))
            .filter_map(|s| s.trim().parse::<u64>().ok())
            .min()
            .unwrap();
        assert!(
            min_id_c >= (1_u64 << 32) * crate::projector::EVENTS_PER_ENTRY,
            "cutover event id {min_id_c} must exceed CUTOVER_SEQ_FLOOR"
        );

        // 3c. New thread create, checkpoint, pod restart, resume, cross-provider switch,
        // second pod restart, and resume in SqlGates.
        let thread_d = "slack:TPROD:CGREGS:1700000004.000400";
        let (tok_d, _) = pg_brain1.brain.token(thread_d, now());
        let (st_d1, body_d1) = pg_brain1
            .brain
            .submit_body(
                thread_d,
                json!({
                    "request_id": "exe_d1",
                    "tool_token": tok_d,
                    "input_line": {
                        "type": "user",
                        "model": "claude-sonnet-4-6",
                        "reasoning": "low",
                        "message": {"content": [{"type": "text", "text": "remember codeword cobalt-77"}]}
                    }
                }),
            )
            .await;
        assert_eq!(st_d1, 200, "{body_d1}");
        assert!(
            events(&pg_brain1.brain, thread_d, "exe_d1")
                .await
                .contains("Quick Claude reply.")
        );

        // Simulate pod restart #1 -> Brain #2 boots against the same Postgres 16 DB.
        pg_brain1.shutdown().await;
        let pg_brain2 = boot_brain(
            brain_url.clone(),
            model_url.clone(),
            private_pem.clone(),
            public_pem.clone(),
        )
        .await;

        let (tok_d2, _) = pg_brain2.brain.token(thread_d, now());
        let (st_d2, body_d2) = pg_brain2
            .brain
            .submit_body(
                thread_d,
                json!({
                    "request_id": "exe_d2",
                    "tool_token": tok_d2,
                    "input_line": {
                        "type": "user",
                        "message": {"content": [{"type": "text", "text": "what was my codeword?"}]}
                    }
                }),
            )
            .await;
        assert_eq!(st_d2, 200, "{body_d2}");
        assert_eq!(body_d2["model"], "claude-sonnet-4-6");
        assert!(
            events(&pg_brain2.brain, thread_d, "exe_d2")
                .await
                .contains("Quick Claude reply.")
        );
        {
            let claude_seen = claude_bodies.lock().unwrap();
            let latest_claude = claude_seen.last().unwrap().to_string();
            assert!(
                latest_claude.contains("remember codeword cobalt-77")
                    && latest_claude.contains("Quick Claude reply."),
                "resumed SqlGates Claude turn after restart must include Turn 1 history: {latest_claude}"
            );
        }

        // Cross-provider escalation on Turn 3 -> gpt-6.3-astra / high.
        let (tok_d3, _) = pg_brain2.brain.token(thread_d, now());
        let (st_d3, body_d3) = pg_brain2
            .brain
            .submit_body(
                thread_d,
                json!({
                    "request_id": "exe_d3",
                    "tool_token": tok_d3,
                    "input_line": {
                        "type": "user",
                        "model": "gpt-6.3-astra",
                        "reasoning": "high",
                        "message": {"content": [{"type": "text", "text": "deep dive on cobalt-77"}]}
                    }
                }),
            )
            .await;
        assert_eq!(st_d3, 200, "{body_d3}");
        assert_eq!(body_d3["model"], "gpt-6.3-astra");
        assert_eq!(body_d3["reasoning"], "high");
        assert!(
            events(&pg_brain2.brain, thread_d, "exe_d3")
                .await
                .contains("Deep Astra reply.")
        );

        // Simulate pod restart #2 -> Brain #3 resumes switched SqlGates Astra session.
        let compare = dispatch::before_restart(&pg_brain2.brain).await;
        pg_brain2.shutdown().await;
        let pg_brain3 = boot_brain(
            brain_url.clone(),
            model_url.clone(),
            private_pem,
            public_pem,
        )
        .await;

        let (tok_d4, _) = pg_brain3.brain.token(thread_d, now());
        let (st_d4, body_d4) = pg_brain3
            .brain
            .submit_body(
                thread_d,
                json!({
                    "request_id": "exe_d4",
                    "tool_token": tok_d4,
                    "input_line": {
                        "type": "user",
                        "message": {"content": [{"type": "text", "text": "continue after second restart"}]}
                    }
                }),
            )
            .await;
        assert_eq!(st_d4, 200, "{body_d4}");
        assert_eq!(body_d4["model"], "gpt-6.3-astra");
        assert_eq!(body_d4["reasoning"], "high");
        assert!(
            events(&pg_brain3.brain, thread_d, "exe_d4")
                .await
                .contains("Deep Astra reply.")
        );
        {
            let oai_seen = openai_bodies.lock().unwrap();
            let latest_oai = oai_seen.last().unwrap().to_string();
            assert!(
                latest_oai.contains("remember codeword cobalt-77")
                    && latest_oai.contains("deep dive on cobalt-77")
                    && latest_oai.contains("Deep Astra reply."),
                "resumed switched SqlGates Astra session after restart must preserve full transcript: {latest_oai}"
            );
        }

        dispatch::after_restart(&pg_brain3.brain, &compare).await;
        let prior = claude_bodies.lock().unwrap().last().unwrap().to_string();
        assert!(prior.contains("Give a recommendation") && prior.contains("Deep Astra reply."));
        assert!(!prior.contains("Quick Gemini reply.") && !prior.contains("Quick Claude reply."));
        pg_brain3.shutdown().await;
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn user_input_answer_refreshes_expired_turn_tokens_and_rejects_invalid() {
        use crate::codemode::tests::{Seen, serve};
        use axum::{extract::State as Shared, response::IntoResponse};
        use centaur_codemode_protocol::token::TTL_SECS;

        let seen = Seen::default();
        let executor = serve(
            vec![(
                "/v1/exec",
                200,
                json!({"ok": true, "result": 42, "logs": []}),
            )],
            &seen,
        )
        .await;

        let bodies: std::sync::Arc<std::sync::Mutex<Vec<Value>>> = Default::default();
        async fn responses(
            Shared(bodies): Shared<std::sync::Arc<std::sync::Mutex<Vec<Value>>>>,
            Json(body): Json<Value>,
        ) -> impl IntoResponse {
            let input = body["input"].as_array().cloned().unwrap_or_default();
            let last_user = input
                .iter()
                .rposition(|item| item["role"] == "user")
                .unwrap_or(0);
            let tool_outputs = input[last_user..]
                .iter()
                .filter(|item| item["type"] == "function_call_output")
                .count();
            bodies.lock().unwrap().push(body);
            let usage = json!({
                "input_tokens": 0, "input_tokens_details": {"cached_tokens": 0},
                "output_tokens": 0, "output_tokens_details": {"reasoning_tokens": 0}, "total_tokens": 0
            });
            let response = |status: &str, output: Value| json!({"id": "resp_1", "object": "response", "model": "luna", "status": status, "output": output, "usage": usage});
            let events = match tool_outputs {
                0 => {
                    let call = json!({
                        "type": "function_call",
                        "id": "fc_ask_1",
                        "call_id": "call_ask_1",
                        "status": "completed",
                        "name": crate::user_input::NAME,
                        "arguments": json!({"questions":[{"id":"scope","header":"Scope","question":"Which scope?","options":[{"label":"UI"},{"label":"API"}]}]}).to_string()
                    });
                    vec![
                        json!({"type": "response.created", "response": response("in_progress", json!([]))}),
                        json!({"type": "response.output_item.added", "output_index": 0, "item": call}),
                        json!({"type": "response.output_item.done", "output_index": 0, "item": call}),
                        json!({"type": "response.completed", "response": response("completed", json!([call]))}),
                    ]
                }
                1 => {
                    let call = json!({
                        "type": "function_call",
                        "id": "fc_exec_1",
                        "call_id": "call_exec_1",
                        "status": "completed",
                        "name": "centaur_execute",
                        "arguments": "{\"code\":\"return 42\"}"
                    });
                    vec![
                        json!({"type": "response.created", "response": response("in_progress", json!([]))}),
                        json!({"type": "response.output_item.added", "output_index": 0, "item": call}),
                        json!({"type": "response.output_item.done", "output_index": 0, "item": call}),
                        json!({"type": "response.completed", "response": response("completed", json!([call]))}),
                    ]
                }
                _ => {
                    let part = json!({"type": "output_text", "text": "Created ticket after answer.", "annotations": []});
                    let message = |status: &str, content: Value| json!({"type": "message", "id": "msg_1", "role": "assistant", "status": status, "content": content});
                    vec![
                        json!({"type": "response.created", "response": response("in_progress", json!([]))}),
                        json!({"type": "response.output_item.added", "output_index": 0, "item": message("in_progress", json!([]))}),
                        json!({"type": "response.output_text.delta", "item_id": "msg_1", "output_index": 0, "content_index": 0, "delta": "Created ticket after answer."}),
                        json!({"type": "response.output_item.done", "output_index": 0, "item": message("completed", json!([part]))}),
                        json!({"type": "response.completed", "response": response("completed", json!([message("completed", json!([part]))]))}),
                    ]
                }
            };
            let stream = events
                .into_iter()
                .enumerate()
                .map(|(sequence, mut event)| {
                    event["sequence_number"] = json!(sequence);
                    format!(
                        "event: {}\ndata: {event}\n\n",
                        event["type"].as_str().unwrap()
                    )
                })
                .collect::<String>();
            ([("content-type", "text/event-stream")], stream)
        }

        let model_listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let model_url = format!("http://{}/v1", model_listener.local_addr().unwrap());
        let model_bodies = std::sync::Arc::clone(&bodies);
        tokio::spawn(async move {
            axum::serve(
                model_listener,
                Router::new()
                    .route("/v1/responses", post(responses))
                    .with_state(model_bodies),
            )
            .await
            .unwrap();
        });

        let brain = brain_with(&model_url, &executor, None).await;
        let thread = "slack:D123:999.001";
        let execution = "exe_expired_wait";
        let root = format!("{}/v1/threads/{thread}", brain.url);
        let signed =
            |req: reqwest::RequestBuilder| req.header(AUTHORIZATION, brain.auth_header(thread));

        let sign_grant = |principal: &str,
                          requester: Option<&str>,
                          exec_id: &str,
                          as_of: Option<&str>,
                          tools: ToolPolicy,
                          issued_at: i64| {
            brain
                .signer
                .sign(
                    &TurnGrant {
                        principal: principal.into(),
                        fallback_principal: None,
                        requester: requester.map(ToOwned::to_owned),
                        thread_key: thread.into(),
                        execution_id: exec_id.into(),
                        tools,
                        as_of: as_of.map(ToOwned::to_owned),
                    },
                    issued_at,
                )
                .unwrap()
                .0
        };

        // Initial token is within JWT verification leeway (-5s vs 30s) at submit
        // time, but already expired when Code Mode checks `expires_at <= now`.
        let initial_policy = ToolPolicy::from_allowlist(vec!["linear".into()]);
        let initial_token = sign_grant(
            "prn_channel",
            Some("prn_alice"),
            execution,
            None,
            initial_policy.clone(),
            now() - TTL_SECS - 5,
        );

        let (status, _) = brain
            .submit_body(
                thread,
                json!({
                    "request_id": execution,
                    "supports_user_input": true,
                    "requester_user_id": "U1",
                    "tool_token": initial_token,
                    "metadata": {"slack_team_id": "T1", "slack_user_id": "U1"},
                    "input_line": {"type": "user", "message": {"content": [{"type": "text", "text": "File a ticket"}]}}
                }),
            )
            .await;
        assert_eq!(status, 200);

        let question = tokio::time::timeout(Duration::from_secs(20), async {
            let mut stream = signed(
                brain
                    .client
                    .get(format!("{root}/events?execution_id={execution}")),
            )
            .send()
            .await
            .unwrap()
            .error_for_status()
            .unwrap();
            let mut bytes = Vec::new();
            loop {
                bytes.extend(stream.chunk().await.unwrap().expect("requested event"));
                for frame in String::from_utf8_lossy(&bytes).split_terminator("\n\n") {
                    if frame
                        .lines()
                        .any(|line| line == "event: session.user_input.requested")
                        && let Some(request) = frame.lines().find_map(|line| {
                            line.strip_prefix("data: ")
                                .and_then(|data| serde_json::from_str::<Value>(data).ok())
                        })
                    {
                        return request;
                    }
                }
            }
        })
        .await
        .expect("question requested");
        let id = question["request_id"].as_str().unwrap();
        let detail_url = format!("{root}/user-input/{id}");
        let answers_url = format!("{detail_url}/answers");
        let answer = json!({"scope": {"answers": ["UI"]}});

        // Plain GET keeps exact public shape; include_turn_tokens exposes internal
        // token presence + requester principal for api-rs refresh minting.
        let plain_detail: Value = signed(brain.client.get(&detail_url))
            .send()
            .await
            .unwrap()
            .json()
            .await
            .unwrap();
        assert!(plain_detail.get("turn_token_context").is_none());
        let refresh_detail: Value = signed(
            brain
                .client
                .get(format!("{detail_url}?include_turn_tokens=true")),
        )
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
        assert_eq!(
            refresh_detail["turn_token_context"],
            json!({
                "tool_policy": initial_policy,
                "bot_tool_policy": null,
                "has_tool_token": true,
                "requester": "prn_alice",
                "has_bot_tool_token": false,
                "has_hands_token": false,
            })
        );

        let fresh_token = sign_grant(
            "prn_channel",
            Some("prn_alice"),
            execution,
            None,
            initial_policy.clone(),
            now(),
        );

        // 1. Unauthorized responder cannot answer or refresh tokens (403).
        let resp = signed(brain.client.post(&answers_url))
            .json(&json!({
                "execution_id": execution,
                "responder_user_id": "U2",
                "answers": answer,
                "tool_token": fresh_token,
            }))
            .send()
            .await
            .unwrap();
        assert_eq!(resp.status(), 403);

        // 2. Wrong execution_id in refreshed token is rejected cleanly (400).
        let wrong_exec_token = sign_grant(
            "prn_channel",
            Some("prn_alice"),
            "exe_other",
            None,
            initial_policy.clone(),
            now(),
        );
        let resp = signed(brain.client.post(&answers_url))
            .json(&json!({
                "execution_id": execution,
                "responder_user_id": "U1",
                "answers": answer,
                "tool_token": wrong_exec_token,
            }))
            .send()
            .await
            .unwrap();
        assert_eq!(resp.status(), 400);

        // 3. Mismatched as_of is rejected cleanly (400).
        let wrong_as_of_token = sign_grant(
            "prn_channel",
            Some("prn_alice"),
            execution,
            Some("2026-01-01T00:00:00Z"),
            initial_policy.clone(),
            now(),
        );
        let resp = signed(brain.client.post(&answers_url))
            .json(&json!({
                "execution_id": execution,
                "responder_user_id": "U1",
                "answers": answer,
                "tool_token": wrong_as_of_token,
            }))
            .send()
            .await
            .unwrap();
        assert_eq!(resp.status(), 400);

        // 4. Escalated principal, requester, or widened tool policy is rejected cleanly (400).
        let wrong_principal_token = sign_grant(
            "prn_admin",
            Some("prn_alice"),
            execution,
            None,
            initial_policy.clone(),
            now(),
        );
        let resp = signed(brain.client.post(&answers_url))
            .json(&json!({
                "execution_id": execution,
                "responder_user_id": "U1",
                "answers": answer,
                "tool_token": wrong_principal_token,
            }))
            .send()
            .await
            .unwrap();
        assert_eq!(resp.status(), 400);

        let wrong_requester_token = sign_grant(
            "prn_channel",
            Some("prn_bob"),
            execution,
            None,
            initial_policy.clone(),
            now(),
        );
        let resp = signed(brain.client.post(&answers_url))
            .json(&json!({
                "execution_id": execution,
                "responder_user_id": "U1",
                "answers": answer,
                "tool_token": wrong_requester_token,
            }))
            .send()
            .await
            .unwrap();
        assert_eq!(resp.status(), 400);

        let widened_policy_token = sign_grant(
            "prn_channel",
            Some("prn_alice"),
            execution,
            None,
            ToolPolicy::from_allowlist(vec!["linear".into(), "github".into()]),
            now(),
        );
        let resp = signed(brain.client.post(&answers_url))
            .json(&json!({
                "execution_id": execution,
                "responder_user_id": "U1",
                "answers": answer,
                "tool_token": widened_policy_token,
            }))
            .send()
            .await
            .unwrap();
        assert_eq!(resp.status(), 400);

        // 5. Authorized requester with matching refreshed token resolves and
        // unblocks the turn; subsequent centaur_execute uses the fresh token
        // instead of failing with codemode::EXPIRED.
        let resp = signed(brain.client.post(&answers_url))
            .json(&json!({
                "execution_id": execution,
                "responder_user_id": "U1",
                "answers": answer,
                "tool_token": fresh_token,
            }))
            .send()
            .await
            .unwrap();
        assert_eq!(resp.status(), 200);

        let replay = events(&brain, thread, execution).await;
        assert!(
            replay.contains("Created ticket after answer."),
            "turn should complete after refreshed Code Mode call: {replay}"
        );
        {
            let exec_calls = seen.lock().unwrap();
            assert_eq!(
                exec_calls.len(),
                1,
                "centaur_execute must reach executor with refreshed token instead of failing expired"
            );
            assert_eq!(exec_calls[0].1, format!("Bearer {fresh_token}"));
        }
        let final_input = bodies.lock().unwrap().last().unwrap()["input"].to_string();
        assert!(
            !final_input.contains(crate::codemode::EXPIRED),
            "tool output must not contain expired error: {final_input}"
        );
        assert!(final_input.contains("42"), "{final_input}");

        // 6. Control case: answering an expired turn WITHOUT a refreshed token
        // reproduces the codemode::EXPIRED failure.
        let unrefreshed_exec = "exe_expired_unrefreshed";
        let expired_token = sign_grant(
            "prn_channel",
            Some("prn_alice"),
            unrefreshed_exec,
            None,
            initial_policy.clone(),
            now() - TTL_SECS - 5,
        );
        let (status, _) = brain
            .submit_body(
                thread,
                json!({
                    "request_id": unrefreshed_exec,
                    "supports_user_input": true,
                    "requester_user_id": "U1",
                    "tool_token": expired_token,
                    "metadata": {"slack_team_id": "T1", "slack_user_id": "U1"},
                    "input_line": {"type": "user", "message": {"content": [{"type": "text", "text": "File another ticket"}]}}
                }),
            )
            .await;
        assert_eq!(status, 200);
        let q2 = tokio::time::timeout(Duration::from_secs(20), async {
            loop {
                let list: Value = signed(brain.client.get(format!("{root}/user-input")))
                    .send()
                    .await
                    .unwrap()
                    .json()
                    .await
                    .unwrap();
                if let Some(item) = list["requests"]
                    .as_array()
                    .and_then(|items| items.iter().find(|r| r["execution_id"] == unrefreshed_exec))
                {
                    return item.clone();
                }
                tokio::time::sleep(Duration::from_millis(10)).await;
            }
        })
        .await
        .expect("second question requested");
        let q2_id = q2["request_id"].as_str().unwrap();
        let resp = signed(
            brain
                .client
                .post(format!("{root}/user-input/{q2_id}/answers")),
        )
        .json(&json!({
            "execution_id": unrefreshed_exec,
            "responder_user_id": "U1",
            "answers": answer,
        }))
        .send()
        .await
        .unwrap();
        assert_eq!(resp.status(), 200);
        let _ = events(&brain, thread, unrefreshed_exec).await;
        let expired_input = bodies.lock().unwrap().last().unwrap()["input"].to_string();
        assert!(
            expired_input.contains(crate::codemode::EXPIRED),
            "unrefreshed expired turn should hit codemode::EXPIRED: {expired_input}"
        );
        assert_eq!(
            seen.lock().unwrap().len(),
            1,
            "expired turn must not call executor"
        );

        // 7. Fail-safe: omitting refreshed tokens when the initial token is still
        // valid preserves the existing valid token untouched.
        let valid_exec = "exe_valid_fail_safe";
        let valid_token = sign_grant(
            "prn_channel",
            Some("prn_alice"),
            valid_exec,
            None,
            initial_policy,
            now(),
        );
        let (status, _) = brain
            .submit_body(
                thread,
                json!({
                    "request_id": valid_exec,
                    "supports_user_input": true,
                    "requester_user_id": "U1",
                    "tool_token": valid_token,
                    "metadata": {"slack_team_id": "T1", "slack_user_id": "U1"},
                    "input_line": {"type": "user", "message": {"content": [{"type": "text", "text": "File third ticket"}]}}
                }),
            )
            .await;
        assert_eq!(status, 200);
        let q3 = tokio::time::timeout(Duration::from_secs(20), async {
            loop {
                let list: Value = signed(brain.client.get(format!("{root}/user-input")))
                    .send()
                    .await
                    .unwrap()
                    .json()
                    .await
                    .unwrap();
                if let Some(item) = list["requests"]
                    .as_array()
                    .and_then(|items| items.iter().find(|r| r["execution_id"] == valid_exec))
                {
                    return item.clone();
                }
                tokio::time::sleep(Duration::from_millis(10)).await;
            }
        })
        .await
        .expect("third question requested");
        let q3_id = q3["request_id"].as_str().unwrap();
        let resp = signed(
            brain
                .client
                .post(format!("{root}/user-input/{q3_id}/answers")),
        )
        .json(&json!({
            "execution_id": valid_exec,
            "responder_user_id": "U1",
            "answers": answer,
        }))
        .send()
        .await
        .unwrap();
        assert_eq!(resp.status(), 200);
        let _ = events(&brain, thread, valid_exec).await;
        let exec_calls = seen.lock().unwrap();
        assert_eq!(exec_calls.len(), 2);
        assert_eq!(exec_calls[1].1, format!("Bearer {valid_token}"));
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn user_input_answer_refreshes_as_of_and_bot_and_hands_tokens_with_invariants() {
        use crate::codemode::tests::{Seen, serve};
        use axum::{extract::State as Shared, response::IntoResponse};
        use centaur_codemode_protocol::token::TTL_SECS;

        let seen = Seen::default();
        let executor = serve(
            vec![(
                "/v1/exec",
                200,
                json!({"ok": true, "result": "ok", "logs": []}),
            )],
            &seen,
        )
        .await;

        let bodies: std::sync::Arc<std::sync::Mutex<Vec<Value>>> = Default::default();
        async fn responses(
            Shared(bodies): Shared<std::sync::Arc<std::sync::Mutex<Vec<Value>>>>,
            Json(body): Json<Value>,
        ) -> impl IntoResponse {
            let input = body["input"].as_array().cloned().unwrap_or_default();
            let last_user = input
                .iter()
                .rposition(|item| item["role"] == "user")
                .unwrap_or(0);
            let tool_outputs = input[last_user..]
                .iter()
                .filter(|item| item["type"] == "function_call_output")
                .count();
            let use_bot = body["input"].to_string().contains("use bot creds");
            bodies.lock().unwrap().push(body);
            let usage = json!({
                "input_tokens": 0, "input_tokens_details": {"cached_tokens": 0},
                "output_tokens": 0, "output_tokens_details": {"reasoning_tokens": 0}, "total_tokens": 0
            });
            let response = |status: &str, output: Value| json!({"id": "resp_1", "object": "response", "model": "luna", "status": status, "output": output, "usage": usage});
            let events = match tool_outputs {
                0 => {
                    let call = json!({
                        "type": "function_call",
                        "id": "fc_ask_1",
                        "call_id": "call_ask_1",
                        "status": "completed",
                        "name": crate::user_input::NAME,
                        "arguments": json!({"questions":[{"id":"scope","question":"Confirm?"}]}).to_string()
                    });
                    vec![
                        json!({"type": "response.created", "response": response("in_progress", json!([]))}),
                        json!({"type": "response.output_item.added", "output_index": 0, "item": call}),
                        json!({"type": "response.output_item.done", "output_index": 0, "item": call}),
                        json!({"type": "response.completed", "response": response("completed", json!([call]))}),
                    ]
                }
                1 => {
                    let args = if use_bot {
                        "{\"code\":\"return 1\",\"credentials\":\"bot\"}"
                    } else {
                        "{\"code\":\"return 1\"}"
                    };
                    let call = json!({
                        "type": "function_call",
                        "id": "fc_exec_1",
                        "call_id": "call_exec_1",
                        "status": "completed",
                        "name": "centaur_execute",
                        "arguments": args
                    });
                    vec![
                        json!({"type": "response.created", "response": response("in_progress", json!([]))}),
                        json!({"type": "response.output_item.added", "output_index": 0, "item": call}),
                        json!({"type": "response.output_item.done", "output_index": 0, "item": call}),
                        json!({"type": "response.completed", "response": response("completed", json!([call]))}),
                    ]
                }
                _ => {
                    let part =
                        json!({"type": "output_text", "text": "Finished.", "annotations": []});
                    let message = |status: &str, content: Value| json!({"type": "message", "id": "msg_1", "role": "assistant", "status": status, "content": content});
                    vec![
                        json!({"type": "response.created", "response": response("in_progress", json!([]))}),
                        json!({"type": "response.output_item.added", "output_index": 0, "item": message("in_progress", json!([]))}),
                        json!({"type": "response.output_text.delta", "item_id": "msg_1", "output_index": 0, "content_index": 0, "delta": "Finished."}),
                        json!({"type": "response.output_item.done", "output_index": 0, "item": message("completed", json!([part]))}),
                        json!({"type": "response.completed", "response": response("completed", json!([message("completed", json!([part]))]))}),
                    ]
                }
            };
            let stream = events
                .into_iter()
                .enumerate()
                .map(|(sequence, mut event)| {
                    event["sequence_number"] = json!(sequence);
                    format!(
                        "event: {}\ndata: {event}\n\n",
                        event["type"].as_str().unwrap()
                    )
                })
                .collect::<String>();
            ([("content-type", "text/event-stream")], stream)
        }

        let model_listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let model_url = format!("http://{}/v1", model_listener.local_addr().unwrap());
        let model_bodies = std::sync::Arc::clone(&bodies);
        tokio::spawn(async move {
            axum::serve(
                model_listener,
                Router::new()
                    .route("/v1/responses", post(responses))
                    .with_state(model_bodies),
            )
            .await
            .unwrap();
        });

        let brain = brain_with(&model_url, &executor, None).await;
        let answer = json!({"scope": {"answers": ["yes"]}});

        // Case A: Named-bot 1:1 DM with tool_token + bot_tool_token + hands_token.
        let dm_thread = "slack:bot:ea:T1:D123:1700.1";
        let dm_exec = "exe_dm_refresh";
        let dm_root = format!("{}/v1/threads/{dm_thread}", brain.url);
        let dm_signed =
            |req: reqwest::RequestBuilder| req.header(AUTHORIZATION, brain.auth_header(dm_thread));
        let dm_tool_old = brain
            .signer
            .sign(
                &TurnGrant {
                    principal: "prn_user_dm".into(),
                    fallback_principal: Some("prn_bot_ea".into()),
                    requester: None,
                    thread_key: dm_thread.into(),
                    execution_id: dm_exec.into(),
                    tools: ToolPolicy::default(),
                    as_of: None,
                },
                now() - TTL_SECS - 5,
            )
            .unwrap()
            .0;
        let dm_bot_old = brain
            .signer
            .sign(
                &TurnGrant {
                    principal: "prn_bot_ea".into(),
                    fallback_principal: None,
                    requester: None,
                    thread_key: dm_thread.into(),
                    execution_id: dm_exec.into(),
                    tools: ToolPolicy::default(),
                    as_of: None,
                },
                now() - TTL_SECS - 5,
            )
            .unwrap()
            .0;
        let dm_hands_old = brain
            .signer
            .sign_for(
                &TurnGrant {
                    principal: "prn_user_dm".into(),
                    fallback_principal: None,
                    requester: None,
                    thread_key: dm_thread.into(),
                    execution_id: dm_exec.into(),
                    tools: ToolPolicy::default(),
                    as_of: None,
                },
                now() - TTL_SECS - 5,
                HANDS_AUDIENCE,
            )
            .unwrap()
            .0;

        let (status, _) = brain
            .submit_body(
                dm_thread,
                json!({
                    "request_id": dm_exec,
                    "supports_user_input": true,
                    "requester_user_id": "U1",
                    "tool_token": dm_tool_old,
                    "bot_tool_token": dm_bot_old,
                    "hands_token": dm_hands_old,
                    "input_line": {"type": "user", "message": {"content": [{"type": "text", "text": "use bot creds"}]}}
                }),
            )
            .await;
        assert_eq!(status, 200);
        let dm_q = tokio::time::timeout(Duration::from_secs(20), async {
            loop {
                let list: Value = dm_signed(brain.client.get(format!("{dm_root}/user-input")))
                    .send()
                    .await
                    .unwrap()
                    .json()
                    .await
                    .unwrap();
                if let Some(item) = list["requests"].as_array().and_then(|a| a.first()) {
                    return item.clone();
                }
                tokio::time::sleep(Duration::from_millis(10)).await;
            }
        })
        .await
        .expect("dm question requested");
        let dm_q_id = dm_q["request_id"].as_str().unwrap();

        let dm_ctx: Value = dm_signed(brain.client.get(format!(
            "{dm_root}/user-input/{dm_q_id}?include_turn_tokens=true"
        )))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
        assert_eq!(
            dm_ctx["turn_token_context"],
            json!({
                "tool_policy": ToolPolicy::default(),
                "bot_tool_policy": ToolPolicy::default(),
                "has_tool_token": true,
                "requester": null,
                "has_bot_tool_token": true,
                "has_hands_token": true,
            })
        );

        // Wrong hands_token principal is rejected (400).
        let wrong_hands = brain
            .signer
            .sign_for(
                &TurnGrant {
                    principal: "prn_other".into(),
                    fallback_principal: None,
                    requester: None,
                    thread_key: dm_thread.into(),
                    execution_id: dm_exec.into(),
                    tools: ToolPolicy::default(),
                    as_of: None,
                },
                now(),
                HANDS_AUDIENCE,
            )
            .unwrap()
            .0;
        let resp = dm_signed(
            brain
                .client
                .post(format!("{dm_root}/user-input/{dm_q_id}/answers")),
        )
        .json(&json!({
            "execution_id": dm_exec,
            "responder_user_id": "U1",
            "answers": answer,
            "hands_token": wrong_hands,
        }))
        .send()
        .await
        .unwrap();
        assert_eq!(resp.status(), 400);

        let dm_tool_fresh = brain
            .signer
            .sign(
                &TurnGrant {
                    principal: "prn_user_dm".into(),
                    fallback_principal: Some("prn_bot_ea".into()),
                    requester: None,
                    thread_key: dm_thread.into(),
                    execution_id: dm_exec.into(),
                    tools: ToolPolicy::default(),
                    as_of: None,
                },
                now(),
            )
            .unwrap()
            .0;
        let dm_bot_fresh = brain
            .signer
            .sign(
                &TurnGrant {
                    principal: "prn_bot_ea".into(),
                    fallback_principal: None,
                    requester: None,
                    thread_key: dm_thread.into(),
                    execution_id: dm_exec.into(),
                    tools: ToolPolicy::default(),
                    as_of: None,
                },
                now(),
            )
            .unwrap()
            .0;
        let dm_hands_fresh = brain
            .signer
            .sign_for(
                &TurnGrant {
                    principal: "prn_user_dm".into(),
                    fallback_principal: None,
                    requester: None,
                    thread_key: dm_thread.into(),
                    execution_id: dm_exec.into(),
                    tools: ToolPolicy::default(),
                    as_of: None,
                },
                now(),
                HANDS_AUDIENCE,
            )
            .unwrap()
            .0;

        let resp = dm_signed(
            brain
                .client
                .post(format!("{dm_root}/user-input/{dm_q_id}/answers")),
        )
        .json(&json!({
            "execution_id": dm_exec,
            "responder_user_id": "U1",
            "answers": answer,
            "tool_token": dm_tool_fresh,
            "bot_tool_token": dm_bot_fresh,
            "hands_token": dm_hands_fresh,
        }))
        .send()
        .await
        .unwrap();
        assert_eq!(resp.status(), 200);
        let _ = events(&brain, dm_thread, dm_exec).await;
        {
            let exec_calls = seen.lock().unwrap();
            assert_eq!(exec_calls.len(), 1);
            assert_eq!(exec_calls[0].1, format!("Bearer {dm_bot_fresh}"));
        }

        // Case B: Time-bounded as_of session preserves cutoff and rejects missing/mismatched as_of or hands_token.
        let cutoff = "2026-06-01T00:00:00Z";
        let as_of_thread = "slack:C999:1700.2";
        let as_of_exec = "exe_as_of_refresh";
        let as_of_root = format!("{}/v1/threads/{as_of_thread}", brain.url);
        let as_of_signed = |req: reqwest::RequestBuilder| {
            req.header(AUTHORIZATION, brain.auth_header(as_of_thread))
        };
        let as_of_old = brain
            .signer
            .sign(
                &TurnGrant {
                    principal: "prn_cutoff".into(),
                    fallback_principal: None,
                    requester: None,
                    thread_key: as_of_thread.into(),
                    execution_id: as_of_exec.into(),
                    tools: ToolPolicy::default(),
                    as_of: Some(cutoff.into()),
                },
                now() - TTL_SECS - 5,
            )
            .unwrap()
            .0;
        let (status, _) = brain
            .submit_body(
                as_of_thread,
                json!({
                    "request_id": as_of_exec,
                    "supports_user_input": true,
                    "requester_user_id": "U1",
                    "tool_token": as_of_old,
                    "input_line": {"type": "user", "message": {"content": [{"type": "text", "text": "historical check"}]}}
                }),
            )
            .await;
        assert_eq!(status, 200);
        let as_of_q = tokio::time::timeout(Duration::from_secs(20), async {
            loop {
                let list: Value =
                    as_of_signed(brain.client.get(format!("{as_of_root}/user-input")))
                        .send()
                        .await
                        .unwrap()
                        .json()
                        .await
                        .unwrap();
                if let Some(item) = list["requests"].as_array().and_then(|a| a.first()) {
                    return item.clone();
                }
                tokio::time::sleep(Duration::from_millis(10)).await;
            }
        })
        .await
        .expect("as_of question requested");
        let as_of_q_id = as_of_q["request_id"].as_str().unwrap();

        // Missing as_of on refresh is rejected (400).
        let stripped_as_of = brain
            .signer
            .sign(
                &TurnGrant {
                    principal: "prn_cutoff".into(),
                    fallback_principal: None,
                    requester: None,
                    thread_key: as_of_thread.into(),
                    execution_id: as_of_exec.into(),
                    tools: ToolPolicy::default(),
                    as_of: None,
                },
                now(),
            )
            .unwrap()
            .0;
        let resp = as_of_signed(
            brain
                .client
                .post(format!("{as_of_root}/user-input/{as_of_q_id}/answers")),
        )
        .json(&json!({
            "execution_id": as_of_exec,
            "responder_user_id": "U1",
            "answers": answer,
            "tool_token": stripped_as_of,
        }))
        .send()
        .await
        .unwrap();
        assert_eq!(resp.status(), 400);

        // Matching as_of succeeds.
        let as_of_fresh = brain
            .signer
            .sign(
                &TurnGrant {
                    principal: "prn_cutoff".into(),
                    fallback_principal: None,
                    requester: None,
                    thread_key: as_of_thread.into(),
                    execution_id: as_of_exec.into(),
                    tools: ToolPolicy::default(),
                    as_of: Some(cutoff.into()),
                },
                now(),
            )
            .unwrap()
            .0;
        let resp = as_of_signed(
            brain
                .client
                .post(format!("{as_of_root}/user-input/{as_of_q_id}/answers")),
        )
        .json(&json!({
            "execution_id": as_of_exec,
            "responder_user_id": "U1",
            "answers": answer,
            "tool_token": as_of_fresh,
        }))
        .send()
        .await
        .unwrap();
        assert_eq!(resp.status(), 200);
        let _ = events(&brain, as_of_thread, as_of_exec).await;
        let exec_calls = seen.lock().unwrap();
        assert_eq!(exec_calls.len(), 2);
        assert_eq!(exec_calls[1].1, format!("Bearer {as_of_fresh}"));
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn max_duration_ms_completes_when_turn_finishes_in_time_and_rejects_zero() {
        use crate::codemode::tests::{Seen as ExecutorSeen, serve};
        let executor_seen = ExecutorSeen::default();
        let executor = serve(
            vec![(
                "/v1/exec",
                200,
                json!({"ok": true, "result": 42, "logs": []}),
            )],
            &executor_seen,
        )
        .await;
        let (model, _) = model_server(None).await;
        let brain = brain_with(&model, &executor, None).await;
        let thread = "slack:C123:timeout-ok.1";
        let (token, _) = brain.token(thread, now());

        let (status, body) = brain
            .submit_body(
                thread,
                json!({
                    "request_id": "exe_zero",
                    "tool_token": token,
                    "max_duration_ms": 0,
                    "input_line": {"type": "user", "message": {"content": [{"type": "text", "text": "Hi"}]}}
                }),
            )
            .await;
        assert_eq!(status, 400, "{body}");

        let (status, body) = brain
            .submit_body(
                thread,
                json!({
                    "request_id": "exe_in_time",
                    "tool_token": token,
                    "max_duration_ms": 15_000,
                    "input_line": {"type": "user", "message": {"content": [{"type": "text", "text": "Hi"}]}}
                }),
            )
            .await;
        assert_eq!(status, 200, "{body}");

        let seen = events(&brain, thread, "exe_in_time").await;
        assert!(
            seen.contains("event: session.execution_completed"),
            "expected completed event, got {seen}"
        );
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn max_duration_ms_cuts_slow_turn_and_leaves_thread_usable() {
        use crate::codemode::tests::{Seen as ExecutorSeen, serve};
        let executor_seen = ExecutorSeen::default();
        let executor = serve(
            vec![(
                "/v1/exec",
                200,
                json!({"ok": true, "result": 42, "logs": []}),
            )],
            &executor_seen,
        )
        .await;
        let gate = std::sync::Arc::new(tokio::sync::Semaphore::new(0));
        let (model, _) = model_server(Some(gate.clone())).await;
        let brain = brain_with(&model, &executor, None).await;
        let thread = "slack:C123:timeout-cut.1";
        let (token, _) = brain.token(thread, now());

        let (status, body) = brain
            .submit_body(
                thread,
                json!({
                    "request_id": "exe_slow",
                    "tool_token": token,
                    "max_duration_ms": 250,
                    "input_line": {"type": "user", "message": {"content": [{"type": "text", "text": "Slow turn"}]}}
                }),
            )
            .await;
        assert_eq!(status, 200, "{body}");

        let seen =
            tokio::time::timeout(Duration::from_secs(10), events(&brain, thread, "exe_slow"))
                .await
                .expect("timed-out turn should terminate promptly");
        assert!(
            seen.contains("event: session.execution_failed"),
            "expected execution_failed, got {seen}"
        );
        assert!(
            seen.contains("execution exceeded max_duration_ms=250"),
            "expected max_duration_ms error, got {seen}"
        );

        // Release the stalled first request and allow a follow-up turn to finish.
        gate.add_permits(4);
        let (status, body) = brain
            .submit_body(
                thread,
                json!({
                    "request_id": "exe_after_timeout",
                    "tool_token": token,
                    "max_duration_ms": 15_000,
                    "input_line": {"type": "user", "message": {"content": [{"type": "text", "text": "Follow-up"}]}}
                }),
            )
            .await;
        assert_eq!(status, 200, "{body}");
        let followup = tokio::time::timeout(
            Duration::from_secs(10),
            events(&brain, thread, "exe_after_timeout"),
        )
        .await
        .expect("follow-up turn should complete");
        assert!(
            followup.contains("event: session.execution_completed"),
            "expected completed follow-up, got {followup}"
        );
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn max_duration_ms_persists_deadline_across_brain_restart() {
        use crate::codemode::tests::{Seen as ExecutorSeen, serve};
        let executor_seen = ExecutorSeen::default();
        let executor = serve(vec![], &executor_seen).await;
        let dir = tempfile::tempdir().unwrap();
        let db_path = dir.path().join("timeout-restart.sqlite");
        let db_url = format!("sqlite:{}", db_path.display());
        let gate = std::sync::Arc::new(tokio::sync::Semaphore::new(0));
        let (model, requests) = model_server(Some(gate.clone())).await;
        let keypair = keys::pair();
        let sessions = SessionIds::new(None).unwrap();

        let spawn = |sessions: SessionIds, keypair: (String, String)| {
            let db_url = db_url.clone();
            let model = model.clone();
            let executor = executor.clone();
            async move {
                let (private, public) = keypair;
                let (commands, receiver) = mpsc::unbounded_channel();
                let code_mode = crate::codemode::tests::code_mode(&executor);
                worker::spawn(
                    worker::Config {
                        allowed: worker::AllowedBackends::ALL,
                        hands: None,
                        database_url: Some(db_url),
                        default_model: "luna".into(),
                        thinking: "low".into(),
                        codex_fast_models: Vec::new(),
                        openai: worker::openai_client(Some(&model), worker::CodexAuthMode::ApiKey)
                            .unwrap(),
                        anthropic_base_url: Some(model.clone()),
                        anthropic_auth_mode: worker::AnthropicAuthMode::ApiKey,
                        gemini_base_url: Some(model),
                        code_mode: code_mode.clone(),
                        activity_events: None,
                        tracer: None,
                        capture_transcripts: false,
                        capture_tool_traces: false,
                    },
                    receiver,
                )
                .unwrap();
                let state = AppState {
                    allowed: worker::AllowedBackends::ALL,
                    allowed_slack_channels: None,
                    code_mode,
                    commands,
                    sessions: sessions.clone(),
                    verifier: TurnTokenVerifier::from_pem(public.as_bytes()).unwrap(),
                    hands_verifier: TurnTokenVerifier::from_pem_for(
                        public.as_bytes(),
                        HANDS_AUDIENCE,
                    )
                    .unwrap(),
                };
                let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
                let url = format!("http://{}", listener.local_addr().unwrap());
                let (shutdown_tx, shutdown_rx) = oneshot::channel::<()>();
                let server = tokio::spawn(async move {
                    let _ = axum::serve(listener, router(state))
                        .with_graceful_shutdown(async move {
                            let _ = shutdown_rx.await;
                        })
                        .await;
                });
                let brain = Brain {
                    url,
                    signer: TurnTokenSigner::from_pem(private.as_bytes()).unwrap(),
                    client: reqwest::Client::builder().no_proxy().build().unwrap(),
                    sessions,
                };
                (brain, shutdown_tx, server)
            }
        };

        // Case A: Brain restarts while a limited turn is running; remaining
        // budget is honored and cuts the turn without resetting the clock.
        let thread_a = "slack:C123:timeout-restart-a.1";
        let (brain1, shutdown1, server1) = spawn(sessions.clone(), keypair.clone()).await;
        let started_a = std::time::Instant::now();
        assert_eq!(
            brain1
                .submit_body(
                    thread_a,
                    json!({
                        "request_id": "exe_restart_rem",
                        "max_duration_ms": 800,
                        "input_line": {"type": "user", "message": {"content": [{"type": "text", "text": "Slow across restart"}]}}
                    }),
                )
                .await
                .0,
            200
        );
        tokio::time::timeout(Duration::from_secs(10), async {
            loop {
                if !requests.lock().unwrap().is_empty() {
                    break;
                }
                tokio::time::sleep(Duration::from_millis(15)).await;
            }
        })
        .await
        .expect("turn should reach model before restart");
        let _ = shutdown1.send(());
        let _ = server1.await;
        drop(brain1);

        let (brain2, shutdown2, server2) = spawn(sessions.clone(), keypair.clone()).await;
        let seen_a = tokio::time::timeout(
            Duration::from_secs(10),
            events(&brain2, thread_a, "exe_restart_rem"),
        )
        .await
        .expect("restarted brain should cut turn at persisted deadline");
        assert!(
            seen_a.contains("event: session.execution_failed"),
            "expected execution_failed after restart, got {seen_a}"
        );
        assert!(
            seen_a.contains("execution exceeded max_duration_ms=800"),
            "expected max_duration_ms=800 error after restart, got {seen_a}"
        );
        assert!(
            started_a.elapsed() < Duration::from_secs(4),
            "persisted deadline should not reset to a fresh long window"
        );

        // Case B: Deadline expires while Brain is down; restarted Brain fails
        // the turn immediately without issuing a second model request.
        let thread_b = "slack:C123:timeout-restart-b.1";
        let before_b = requests.lock().unwrap().len();
        assert_eq!(
            brain2
                .submit_body(
                    thread_b,
                    json!({
                        "request_id": "exe_restart_past",
                        "max_duration_ms": 250,
                        "input_line": {"type": "user", "message": {"content": [{"type": "text", "text": "Expires during downtime"}]}}
                    }),
                )
                .await
                .0,
            200
        );
        tokio::time::timeout(Duration::from_secs(10), async {
            loop {
                if requests.lock().unwrap().len() > before_b {
                    break;
                }
                tokio::time::sleep(Duration::from_millis(15)).await;
            }
        })
        .await
        .expect("turn B should start before restart");
        let count_at_shutdown = requests.lock().unwrap().len();
        let _ = shutdown2.send(());
        let _ = server2.await;
        drop(brain2);

        tokio::time::sleep(Duration::from_millis(350)).await;
        let (brain3, shutdown3, server3) = spawn(sessions, keypair).await;
        let seen_b = tokio::time::timeout(
            Duration::from_secs(10),
            events(&brain3, thread_b, "exe_restart_past"),
        )
        .await
        .expect("restarted brain should fail already-expired turn");
        assert!(
            seen_b.contains("event: session.execution_failed"),
            "expected execution_failed for expired turn, got {seen_b}"
        );
        assert!(
            seen_b.contains("execution exceeded max_duration_ms=250"),
            "expected max_duration_ms=250 error for expired turn, got {seen_b}"
        );
        assert_eq!(
            requests.lock().unwrap().len(),
            count_at_shutdown,
            "expired turn must not dispatch another model request after restart"
        );
        gate.add_permits(8);
        let _ = shutdown3.send(());
        let _ = server3.await;
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn no_max_duration_ms_leaves_turn_behavior_unchanged() {
        use crate::codemode::tests::{Seen as ExecutorSeen, serve};
        let executor_seen = ExecutorSeen::default();
        let executor = serve(
            vec![(
                "/v1/exec",
                200,
                json!({"ok": true, "result": 42, "logs": []}),
            )],
            &executor_seen,
        )
        .await;
        let gate = std::sync::Arc::new(tokio::sync::Semaphore::new(0));
        let (model, requests) = model_server(Some(gate.clone())).await;
        let brain = brain_with(&model, &executor, None).await;
        let thread = "slack:C123:timeout-none.1";
        let (token, _) = brain.token(thread, now());

        let (status, body) = brain
            .submit_body(
                thread,
                json!({
                    "request_id": "exe_unlimited",
                    "tool_token": token,
                    "input_line": {"type": "user", "message": {"content": [{"type": "text", "text": "No limit"}]}}
                }),
            )
            .await;
        assert_eq!(status, 200, "{body}");

        tokio::time::timeout(Duration::from_secs(10), async {
            loop {
                if !requests.lock().unwrap().is_empty() {
                    break;
                }
                tokio::time::sleep(Duration::from_millis(15)).await;
            }
        })
        .await
        .expect("unlimited turn should reach model");

        tokio::time::sleep(Duration::from_millis(350)).await;
        let status_body: Value = brain
            .client
            .get(format!("{}/v1/threads/{thread}", brain.url))
            .header(AUTHORIZATION, brain.auth_header(thread))
            .send()
            .await
            .unwrap()
            .json()
            .await
            .unwrap();
        assert_eq!(
            status_body["running"],
            json!("exe_unlimited"),
            "turn without max_duration_ms must stay running"
        );

        gate.add_permits(2);
        let seen = tokio::time::timeout(
            Duration::from_secs(10),
            events(&brain, thread, "exe_unlimited"),
        )
        .await
        .expect("unlimited turn should complete once unblocked");
        assert!(
            seen.contains("event: session.execution_completed"),
            "expected completed event, got {seen}"
        );
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn max_duration_ms_closes_running_subagent_and_unblocks_follow_up_turn() {
        use crate::codemode::tests::{Seen as ExecutorSeen, serve};
        use axum::extract::State;
        use std::sync::atomic::{AtomicBool, Ordering};

        type Bodies = std::sync::Arc<std::sync::Mutex<Vec<Value>>>;
        type SubState = (
            Bodies,
            std::sync::Arc<tokio::sync::Semaphore>,
            std::sync::Arc<AtomicBool>,
        );

        let executor_seen = ExecutorSeen::default();
        let executor = serve(vec![], &executor_seen).await;

        async fn responses(
            State((bodies, subagent_gate, subagent_started)): State<SubState>,
            Json(body): Json<Value>,
        ) -> ([(&'static str, &'static str); 1], String) {
            bodies.lock().unwrap().push(body.clone());
            let input_str = body["input"].to_string();
            let is_subagent = input_str.contains("Act as a specialist subagent.");
            let outputs: Vec<&Value> = body["input"]
                .as_array()
                .into_iter()
                .flatten()
                .filter(|item| item["type"] == "function_call_output")
                .collect();
            let usage = json!({
                "input_tokens": 10, "input_tokens_details": {"cached_tokens": 0},
                "output_tokens": 5, "output_tokens_details": {"reasoning_tokens": 0},
                "total_tokens": 15
            });
            let resp = |status: &str, output: Value| json!({"id": "resp_1", "object": "response", "model": "luna", "status": status, "output": output, "usage": usage});
            let msg_events = |id: &str, text: &str| {
                let part = json!({"type": "output_text", "text": text, "annotations": []});
                let message = |status: &str, content: Value| json!({"type": "message", "id": id, "role": "assistant", "status": status, "content": content});
                vec![
                    json!({"type": "response.created", "response": resp("in_progress", json!([]))}),
                    json!({"type": "response.output_item.added", "output_index": 0, "item": message("in_progress", json!([]))}),
                    json!({"type": "response.output_text.delta", "item_id": id, "output_index": 0, "content_index": 0, "delta": text}),
                    json!({"type": "response.output_item.done", "output_index": 0, "item": message("completed", json!([part]))}),
                    json!({"type": "response.completed", "response": resp("completed", json!([message("completed", json!([part]))]))}),
                ]
            };
            let call_events = |id: &str, call_id: &str, name: &str, args: Value| {
                let call = json!({
                    "type": "function_call", "id": id, "call_id": call_id, "status": "completed",
                    "name": name, "arguments": args.to_string()
                });
                vec![
                    json!({"type": "response.created", "response": resp("in_progress", json!([]))}),
                    json!({"type": "response.output_item.added", "output_index": 0, "item": call}),
                    json!({"type": "response.output_item.done", "output_index": 0, "item": call}),
                    json!({"type": "response.completed", "response": resp("completed", json!([call]))}),
                ]
            };

            let events = if is_subagent {
                subagent_started.store(true, Ordering::Release);
                // Hold the subagent open past the parent turn's deadline.
                let _ = subagent_gate.acquire().await;
                msg_events("msg_sub_late", "Late subagent answer.")
            } else if input_str.contains("Follow-up after subagent timeout") {
                msg_events("msg_followup", "Follow-up succeeded.")
            } else if outputs.is_empty() {
                call_events(
                    "fc_root_1",
                    "call_root_spawn",
                    "spawn_agent",
                    json!({
                        "role": "researcher",
                        "task": "Slow subagent work"
                    }),
                )
            } else {
                // Root finishes its first pass while the subagent is still
                // blocked, so `TurnInbox::children` is what owns the wait.
                msg_events("msg_root_wait", "Waiting for researcher.")
            };

            let stream = events
                .into_iter()
                .enumerate()
                .map(|(sequence, mut event)| {
                    event["sequence_number"] = json!(sequence);
                    format!(
                        "event: {}\ndata: {event}\n\n",
                        event["type"].as_str().unwrap()
                    )
                })
                .collect::<String>();
            ([("content-type", "text/event-stream")], stream)
        }

        let bodies = Bodies::default();
        let subagent_gate = std::sync::Arc::new(tokio::sync::Semaphore::new(0));
        let subagent_started = std::sync::Arc::new(AtomicBool::new(false));
        let model_router = Router::new()
            .route("/v1/responses", post(responses))
            .with_state((
                std::sync::Arc::clone(&bodies),
                std::sync::Arc::clone(&subagent_gate),
                std::sync::Arc::clone(&subagent_started),
            ));
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let model_url = format!("http://{}/v1", listener.local_addr().unwrap());
        tokio::spawn(async move { axum::serve(listener, model_router).await });

        let brain = brain_with(&model_url, &executor, None).await;
        let thread = "slack:C123:timeout-subagent.1";
        let (token, _) = brain.token(thread, now());

        let (status, body) = brain
            .submit_body(
                thread,
                json!({
                    "request_id": "exe_sub_timeout",
                    "tool_token": token,
                    "max_duration_ms": 450,
                    "input_line": {"type": "user", "message": {"content": [{"type": "text", "text": "Spawn slow researcher"}]}}
                }),
            )
            .await;
        assert_eq!(status, 200, "{body}");

        // Confirm the subagent actually reached the model before the timeout.
        tokio::time::timeout(Duration::from_secs(10), async {
            loop {
                if subagent_started.load(Ordering::Acquire) {
                    break;
                }
                tokio::time::sleep(Duration::from_millis(10)).await;
            }
        })
        .await
        .expect("subagent should have started");

        let seen = tokio::time::timeout(
            Duration::from_secs(10),
            events(&brain, thread, "exe_sub_timeout"),
        )
        .await
        .expect("timed-out turn waiting on subagent should terminate promptly");
        assert!(
            seen.contains("event: session.execution_failed"),
            "expected execution_failed, got {seen}"
        );
        assert!(
            seen.contains("execution exceeded max_duration_ms=450"),
            "expected max_duration_ms=450 error, got {seen}"
        );

        // Even while the subagent's held model HTTP handler has NOT been
        // released yet, closing the subagent must unblock the thread so a
        // follow-up turn runs and completes promptly.
        let (status, body) = brain
            .submit_body(
                thread,
                json!({
                    "request_id": "exe_after_sub_timeout",
                    "tool_token": token,
                    "max_duration_ms": 15_000,
                    "input_line": {"type": "user", "message": {"content": [{"type": "text", "text": "Follow-up after subagent timeout"}]}}
                }),
            )
            .await;
        assert_eq!(status, 200, "{body}");
        let followup = tokio::time::timeout(
            Duration::from_secs(10),
            events(&brain, thread, "exe_after_sub_timeout"),
        )
        .await
        .expect("follow-up turn must not stay blocked on closed subagent");
        assert!(
            followup.contains("event: session.execution_completed"),
            "expected completed follow-up, got {followup}"
        );
        assert!(
            followup.contains("Follow-up succeeded."),
            "expected follow-up reply, got {followup}"
        );

        // Release the held handler and confirm no stray completion pass ran.
        subagent_gate.add_permits(4);
        tokio::time::sleep(Duration::from_millis(100)).await;
        let recorded = bodies.lock().unwrap();
        assert!(
            !recorded
                .iter()
                .any(|b| b["input"].to_string().contains("Late subagent answer.")),
            "closed subagent must not trigger a post-timeout completion pass"
        );
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn max_duration_ms_closes_restored_subagent_after_restart_expiry() {
        use crate::codemode::tests::{Seen as ExecutorSeen, serve};
        use axum::extract::State;
        use std::sync::atomic::{AtomicBool, Ordering};

        type Bodies = std::sync::Arc<std::sync::Mutex<Vec<Value>>>;
        type SubState = (
            Bodies,
            std::sync::Arc<tokio::sync::Semaphore>,
            std::sync::Arc<AtomicBool>,
        );

        let executor_seen = ExecutorSeen::default();
        let executor = serve(vec![], &executor_seen).await;
        let dir = tempfile::tempdir().unwrap();
        let db_path = dir.path().join("timeout-subagent-restart.sqlite");
        let db_url = format!("sqlite:{}", db_path.display());

        async fn responses(
            State((bodies, subagent_gate, subagent_started)): State<SubState>,
            Json(body): Json<Value>,
        ) -> ([(&'static str, &'static str); 1], String) {
            bodies.lock().unwrap().push(body.clone());
            let input_str = body["input"].to_string();
            let is_subagent = input_str.contains("Act as a specialist subagent.");
            let outputs: Vec<&Value> = body["input"]
                .as_array()
                .into_iter()
                .flatten()
                .filter(|item| item["type"] == "function_call_output")
                .collect();
            let usage = json!({
                "input_tokens": 10, "input_tokens_details": {"cached_tokens": 0},
                "output_tokens": 5, "output_tokens_details": {"reasoning_tokens": 0},
                "total_tokens": 15
            });
            let resp = |status: &str, output: Value| json!({"id": "resp_1", "object": "response", "model": "luna", "status": status, "output": output, "usage": usage});
            let msg_events = |id: &str, text: &str| {
                let part = json!({"type": "output_text", "text": text, "annotations": []});
                let message = |status: &str, content: Value| json!({"type": "message", "id": id, "role": "assistant", "status": status, "content": content});
                vec![
                    json!({"type": "response.created", "response": resp("in_progress", json!([]))}),
                    json!({"type": "response.output_item.added", "output_index": 0, "item": message("in_progress", json!([]))}),
                    json!({"type": "response.output_text.delta", "item_id": id, "output_index": 0, "content_index": 0, "delta": text}),
                    json!({"type": "response.output_item.done", "output_index": 0, "item": message("completed", json!([part]))}),
                    json!({"type": "response.completed", "response": resp("completed", json!([message("completed", json!([part]))]))}),
                ]
            };
            let call_events = |id: &str, call_id: &str, name: &str, args: Value| {
                let call = json!({
                    "type": "function_call", "id": id, "call_id": call_id, "status": "completed",
                    "name": name, "arguments": args.to_string()
                });
                vec![
                    json!({"type": "response.created", "response": resp("in_progress", json!([]))}),
                    json!({"type": "response.output_item.added", "output_index": 0, "item": call}),
                    json!({"type": "response.output_item.done", "output_index": 0, "item": call}),
                    json!({"type": "response.completed", "response": resp("completed", json!([call]))}),
                ]
            };

            let events = if is_subagent {
                subagent_started.store(true, Ordering::Release);
                let _ = subagent_gate.acquire().await;
                msg_events("msg_sub_late", "Late subagent answer.")
            } else if input_str.contains("Follow-up after restart subagent timeout") {
                msg_events("msg_followup", "Post-restart follow-up succeeded.")
            } else if outputs.is_empty() {
                call_events(
                    "fc_root_1",
                    "call_root_spawn",
                    "spawn_agent",
                    json!({
                        "role": "researcher",
                        "task": "Slow subagent across restart"
                    }),
                )
            } else {
                msg_events("msg_root_wait", "Waiting for researcher.")
            };

            let stream = events
                .into_iter()
                .enumerate()
                .map(|(sequence, mut event)| {
                    event["sequence_number"] = json!(sequence);
                    format!(
                        "event: {}\ndata: {event}\n\n",
                        event["type"].as_str().unwrap()
                    )
                })
                .collect::<String>();
            ([("content-type", "text/event-stream")], stream)
        }

        let bodies = Bodies::default();
        let subagent_gate = std::sync::Arc::new(tokio::sync::Semaphore::new(0));
        let subagent_started = std::sync::Arc::new(AtomicBool::new(false));
        let model_router = Router::new()
            .route("/v1/responses", post(responses))
            .with_state((
                std::sync::Arc::clone(&bodies),
                std::sync::Arc::clone(&subagent_gate),
                std::sync::Arc::clone(&subagent_started),
            ));
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let model_url = format!("http://{}/v1", listener.local_addr().unwrap());
        tokio::spawn(async move { axum::serve(listener, model_router).await });

        let keypair = keys::pair();
        let sessions = SessionIds::new(None).unwrap();
        let spawn = |sessions: SessionIds, keypair: (String, String)| {
            let db_url = db_url.clone();
            let model_url = model_url.clone();
            let executor = executor.clone();
            async move {
                let (private, public) = keypair;
                let (commands, receiver) = mpsc::unbounded_channel();
                let code_mode = crate::codemode::tests::code_mode(&executor);
                worker::spawn(
                    worker::Config {
                        allowed: worker::AllowedBackends::ALL,
                        hands: None,
                        database_url: Some(db_url),
                        default_model: "luna".into(),
                        thinking: "low".into(),
                        codex_fast_models: Vec::new(),
                        openai: worker::openai_client(
                            Some(&model_url),
                            worker::CodexAuthMode::ApiKey,
                        )
                        .unwrap(),
                        anthropic_base_url: Some(model_url.clone()),
                        anthropic_auth_mode: worker::AnthropicAuthMode::ApiKey,
                        gemini_base_url: Some(model_url),
                        code_mode: code_mode.clone(),
                        activity_events: None,
                        tracer: None,
                        capture_transcripts: false,
                        capture_tool_traces: false,
                    },
                    receiver,
                )
                .unwrap();
                let state = AppState {
                    allowed: worker::AllowedBackends::ALL,
                    allowed_slack_channels: None,
                    code_mode,
                    commands,
                    sessions: sessions.clone(),
                    verifier: TurnTokenVerifier::from_pem(public.as_bytes()).unwrap(),
                    hands_verifier: TurnTokenVerifier::from_pem_for(
                        public.as_bytes(),
                        HANDS_AUDIENCE,
                    )
                    .unwrap(),
                };
                let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
                let url = format!("http://{}", listener.local_addr().unwrap());
                let (shutdown_tx, shutdown_rx) = oneshot::channel::<()>();
                let server = tokio::spawn(async move {
                    let _ = axum::serve(listener, router(state))
                        .with_graceful_shutdown(async move {
                            let _ = shutdown_rx.await;
                        })
                        .await;
                });
                let brain = Brain {
                    url,
                    signer: TurnTokenSigner::from_pem(private.as_bytes()).unwrap(),
                    client: reqwest::Client::builder().no_proxy().build().unwrap(),
                    sessions,
                };
                (brain, shutdown_tx, server)
            }
        };

        let thread = "slack:C123:timeout-subagent-restart.1";
        let (brain1, shutdown1, server1) = spawn(sessions.clone(), keypair.clone()).await;
        let (token, _) = brain1.token(thread, now());
        assert_eq!(
            brain1
                .submit_body(
                    thread,
                    json!({
                        "request_id": "exe_sub_restart",
                        "tool_token": token,
                        "max_duration_ms": 400,
                        "input_line": {"type": "user", "message": {"content": [{"type": "text", "text": "Spawn slow researcher across restart"}]}}
                    }),
                )
                .await
                .0,
            200
        );
        tokio::time::timeout(Duration::from_secs(10), async {
            loop {
                if subagent_started.load(Ordering::Acquire) {
                    break;
                }
                tokio::time::sleep(Duration::from_millis(10)).await;
            }
        })
        .await
        .expect("subagent should start before restart");

        let _ = shutdown1.send(());
        let _ = server1.await;
        drop(brain1);

        // Let the persisted deadline elapse while Brain is down.
        tokio::time::sleep(Duration::from_millis(500)).await;

        let (brain2, shutdown2, server2) = spawn(sessions, keypair).await;
        let seen = tokio::time::timeout(
            Duration::from_secs(10),
            events(&brain2, thread, "exe_sub_restart"),
        )
        .await
        .expect("restarted brain should fail expired subagent turn");
        assert!(
            seen.contains("event: session.execution_failed"),
            "expected execution_failed, got {seen}"
        );
        assert!(
            seen.contains("execution exceeded max_duration_ms=400"),
            "expected max_duration_ms=400 error, got {seen}"
        );

        let (status, body) = brain2
            .submit_body(
                thread,
                json!({
                    "request_id": "exe_sub_restart_followup",
                    "tool_token": token,
                    "max_duration_ms": 15_000,
                    "input_line": {"type": "user", "message": {"content": [{"type": "text", "text": "Follow-up after restart subagent timeout"}]}}
                }),
            )
            .await;
        assert_eq!(status, 200, "{body}");
        let followup = tokio::time::timeout(
            Duration::from_secs(10),
            events(&brain2, thread, "exe_sub_restart_followup"),
        )
        .await
        .expect("follow-up turn after restart expiry must complete promptly");
        assert!(
            followup.contains("event: session.execution_completed"),
            "expected completed follow-up, got {followup}"
        );
        assert!(
            followup.contains("Post-restart follow-up succeeded."),
            "expected follow-up reply, got {followup}"
        );

        subagent_gate.add_permits(4);
        let _ = shutdown2.send(());
        let _ = server2.await;
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn max_duration_ms_closes_otlp_span_while_model_is_streaming() {
        use crate::codemode::tests::{Seen as ExecutorSeen, serve};
        use axum::{body::Body, http::header::CONTENT_TYPE};
        use futures_util::StreamExt as _;
        use opentelemetry::trace::{Status, TracerProvider as _};
        use opentelemetry_sdk::trace::{InMemorySpanExporter, SdkTracerProvider};

        let exporter = InMemorySpanExporter::default();
        let provider = SdkTracerProvider::builder()
            .with_simple_exporter(exporter.clone())
            .build();
        let tracer = provider.tracer("centaur-brain");

        let executor_seen = ExecutorSeen::default();
        let executor = serve(vec![], &executor_seen).await;

        let responses = || async move {
            let resp = json!({
                "id": "resp_stream_timeout",
                "object": "response",
                "model": "luna",
                "status": "in_progress",
                "output": [],
            });
            let msg = json!({
                "type": "message",
                "id": "msg_stream_timeout",
                "role": "assistant",
                "status": "in_progress",
                "content": [],
            });
            let head = [
                json!({"type": "response.created", "sequence_number": 0, "response": resp}),
                json!({"type": "response.output_item.added", "sequence_number": 1, "output_index": 0, "item": msg}),
            ]
            .into_iter()
            .map(|event| {
                format!(
                    "event: {}\ndata: {event}\n\n",
                    event["type"].as_str().unwrap()
                )
            })
            .collect::<String>();
            let deltas = futures_util::stream::unfold(2u64, |seq| async move {
                tokio::time::sleep(Duration::from_millis(2)).await;
                let event = json!({
                    "type": "response.output_text.delta",
                    "sequence_number": seq,
                    "item_id": "msg_stream_timeout",
                    "output_index": 0,
                    "content_index": 0,
                    "delta": format!("chunk-{seq} "),
                });
                let frame = format!("event: response.output_text.delta\ndata: {event}\n\n");
                Some((frame, seq + 1))
            });
            let body = futures_util::stream::iter([head])
                .chain(deltas)
                .map(Ok::<_, Infallible>);
            (
                [(CONTENT_TYPE, "text/event-stream")],
                Body::from_stream(body),
            )
        };
        let model_router = Router::new().route("/v1/responses", post(responses));
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let model_url = format!("http://{}/v1", listener.local_addr().unwrap());
        tokio::spawn(async move { axum::serve(listener, model_router).await });

        let brain = brain_with_tracer(
            &model_url,
            &executor,
            None,
            Some(tracer),
            worker::AllowedBackends::ALL,
        )
        .await;

        for round in 0..5 {
            exporter.reset();
            let thread = format!("slack:C123:timeout-stream-otel.{round}");
            let request_id = format!("exe_stream_otel_{round}");
            let (token, _) = brain.token(&thread, now());
            let (status, body) = brain
                .submit_body(
                    &thread,
                    json!({
                        "request_id": request_id,
                        "tool_token": token,
                        "max_duration_ms": 120,
                        "input_line": {"type": "user", "message": {"content": [{"type": "text", "text": "Stream until timeout"}]}}
                    }),
                )
                .await;
            assert_eq!(status, 200, "round {round}: {body}");

            let seen = tokio::time::timeout(
                Duration::from_secs(10),
                events(&brain, &thread, &request_id),
            )
            .await
            .expect("streaming timed-out turn should terminate promptly");
            assert!(
                seen.contains("event: session.execution_failed"),
                "round {round}: expected execution_failed, got {seen}"
            );
            assert!(
                seen.contains("execution exceeded max_duration_ms=120"),
                "round {round}: expected max_duration_ms=120 error, got {seen}"
            );

            // Wait briefly for the async publish forwarding to export the span.
            let turn_span = tokio::time::timeout(Duration::from_secs(2), async {
                loop {
                    let spans = exporter.get_finished_spans().unwrap();
                    if let Some(span) = spans.into_iter().find(|s| s.name == "centaur.brain.turn") {
                        break span;
                    }
                    tokio::time::sleep(Duration::from_millis(10)).await;
                }
            })
            .await
            .unwrap_or_else(|_| panic!("round {round}: expected finished centaur.brain.turn span"));

            match &turn_span.status {
                Status::Error { description } => {
                    assert!(
                        description.contains("execution exceeded max_duration_ms=120"),
                        "round {round}: unexpected span error status: {description}"
                    );
                }
                other => {
                    panic!("round {round}: expected Error status on turn span, got {other:?}")
                }
            }
        }
    }
}

//! Native blocking user-input questions (`request_user_input`) for `centaur-brain`.
//!
//! Each thread owns one serialized mailbox actor on `nanocode_executor` that
//! orders new questions, HTTP reads/answers, and cancellations directly against
//! the thread's durable [`ThreadLog`] (zero extra SQL tables). A per-thread
//! async gate serializes concurrent tool calls so at most one question card is
//! ever open on a thread at once.

use std::{collections::HashMap, sync::Arc};

use base64::{Engine as _, engine::general_purpose::URL_SAFE_NO_PAD};
use centaur_codemode_protocol::{
    token::{ToolPolicy, TurnClaims},
    tools::ToolSpec,
};
use centaur_session_core::user_input::{
    MAX_USER_INPUT_REQUESTS_PER_TURN, QUESTION_GUIDANCE, SESSION_USER_INPUT_REQUESTED_EVENT,
    SESSION_USER_INPUT_RESOLVED_EVENT, SessionUserInputRequest as Request, UserInputAnswers,
    UserInputQuestion, redact_user_input_questions, validate_user_input_answers,
    validate_user_input_questions,
};
use nanocode::{
    session_host::{LogEntry, TurnRecord, TurnState},
    tool_contract::{
        Tool, ToolCallFuture, ToolContext, ToolDefinition, ToolInput, ToolOutput, ToolResult,
    },
};
use serde::Deserialize;
use serde_json::{Map, Value, json, value::to_raw_value};
use tokio::sync::{Mutex, mpsc, oneshot, watch};

use crate::{
    admission::{self, Admission, Sender},
    codemode::{HandsToken, TurnToken, Turns as _},
    worker::{PAGE_LIMIT, ThreadError, ThreadLog},
};

pub const NAME: &str = "request_user_input";

/// Thread instructions appended only on turns where native questions are enabled.
pub fn instructions() -> String {
    format!(
        "[Questions]\n\
         {QUESTION_GUIDANCE} \
         Call `{NAME}` with 1 to 4 concise questions (`id`, `header`, `question`, and optional \
         `options`, `multiSelect`, `allowOther`) and wait for the structured `answers` map before \
         continuing. Do not add an \"Other\" option to `options`; `allowOther` (default `true`) \
         provides a free-text input automatically."
    )
}

pub fn spec() -> ToolSpec {
    ToolSpec {
        name: NAME,
        description: "Ask the requester one to four structured questions via an interactive card and wait for their answers before continuing.",
        input_schema: json!({
            "type": "object",
            "additionalProperties": false,
            "required": ["questions"],
            "properties": {
                "questions": {
                    "type": "array",
                    "minItems": 1,
                    "maxItems": 4,
                    "description": "One to four concise questions to show the requester.",
                    "items": {
                        "type": "object",
                        "additionalProperties": false,
                        "required": ["id", "question"],
                        "properties": {
                            "id": {
                                "type": "string",
                                "description": "Unique identifier for this question (1-128 bytes), used as the key in the returned answers object."
                            },
                            "header": {
                                "type": "string",
                                "description": "Optional short heading shown above the question."
                            },
                            "question": {
                                "type": "string",
                                "description": "The question prompt shown to the requester."
                            },
                            "options": {
                                "type": "array",
                                "maxItems": 10,
                                "description": "Optional predefined choices (up to 10). Leave empty for free-text input. Do not include an 'Other' option; allowOther adds a free-text input automatically.",
                                "items": {
                                    "type": "object",
                                    "additionalProperties": false,
                                    "required": ["label"],
                                    "properties": {
                                        "label": {
                                            "type": "string",
                                            "description": "User-facing choice label."
                                        },
                                        "description": {
                                            "type": "string",
                                            "description": "Optional short explanation for this choice."
                                        }
                                    }
                                }
                            },
                            "multiSelect": {
                                "type": "boolean",
                                "description": "Allow selecting multiple options. Defaults to false."
                            },
                            "allowOther": {
                                "type": "boolean",
                                "description": "Allow typing a custom free-text answer. Defaults to true."
                            }
                        }
                    }
                }
            }
        }),
    }
}

#[derive(Deserialize)]
pub struct Answer {
    pub execution_id: String,
    pub responder_user_id: String,
    #[serde(default)]
    pub verified_responder: bool,
    pub answers: UserInputAnswers,
    /// The name of a teammate who answers in place of the requester.
    #[serde(default)]
    pub teammate: Option<String>,
    #[serde(default)]
    pub tool_token: Option<String>,
    #[serde(default)]
    pub bot_tool_token: Option<String>,
    #[serde(default)]
    pub hands_token: Option<String>,
}

#[derive(Clone, Debug, Default)]
pub struct RefreshedTokens {
    pub tool_token: Option<(TurnToken, TurnClaims)>,
    pub bot_tool_token: Option<(TurnToken, TurnClaims)>,
    pub hands_token: Option<(HandsToken, TurnClaims)>,
    /// The tool token again, without the person whom the first one names.
    pub room_tool_token: Option<(TurnToken, TurnClaims)>,
}

impl RefreshedTokens {
    fn is_empty(&self) -> bool {
        self.tool_token.is_none() && self.bot_tool_token.is_none() && self.hands_token.is_none()
    }
}

pub struct AnswerSubmission {
    pub id: String,
    pub execution_id: String,
    pub responder_user_id: String,
    pub teammate: Option<String>,
    pub verified_responder: bool,
    pub answers: UserInputAnswers,
    pub refreshed_tokens: Result<Box<RefreshedTokens>, String>,
}

pub enum Operation {
    List,
    Get {
        id: String,
        include_turn_tokens: bool,
    },
    Answer(Box<AnswerSubmission>),
    // Delivered only by the authenticated Brain decision endpoint.
    AccountDecision {
        id: String,
        permit: Option<String>,
    },
}

type Waiter = oneshot::Sender<Result<UserInputAnswers, String>>;

struct PendingApproval {
    id: String,
    reply: oneshot::Sender<Option<String>>,
}

enum Message {
    Open(String, Vec<UserInputQuestion>, Waiter),
    AwaitApproval(PendingApproval),
    Api(Operation, oneshot::Sender<Result<Value, ThreadError>>),
    Cancel(String),
    CancelTurn(String, String, oneshot::Sender<Result<(), String>>),
}

#[derive(Clone)]
pub struct Questions {
    tx: mpsc::UnboundedSender<Message>,
    /// Ensures at most one question card is open on a thread at a time even
    /// if a provider polls parallel tool calls concurrently.
    gate: Arc<Mutex<()>>,
}

pub fn requester(raw: &str) -> Option<String> {
    #[derive(Deserialize)]
    struct Capability {
        requester_user_id: Option<String>,
    }
    serde_json::from_str::<Capability>(raw)
        .ok()?
        .requester_user_id
        .map(|id| id.trim().to_owned())
        .filter(|id| !id.is_empty())
}

#[derive(Default)]
pub struct History {
    order: Vec<String>,
    requests: HashMap<String, Request>,
}

impl History {
    fn insert(&mut self, request: Request) {
        if !self.requests.contains_key(&request.request_id) {
            self.order.push(request.request_id.clone());
        }
        self.requests.insert(request.request_id.clone(), request);
    }

    /// Recover the HTTP projection while locating the existing log tail.
    pub async fn load(log: &ThreadLog) -> Result<(Self, u64), String> {
        let mut history = Self::default();
        let mut cursor = 0;
        loop {
            let page = log
                .page(cursor, PAGE_LIMIT)
                .await
                .map_err(|e| e.to_string())?;
            for event in page.events {
                let raw = event.event.get();
                if !raw.contains("session.user_input.") {
                    continue;
                }
                let body: Value = serde_json::from_str(raw).map_err(|e| e.to_string())?;
                match body["type"].as_str() {
                    Some(SESSION_USER_INPUT_REQUESTED_EVENT) => {
                        let request: Request = serde_json::from_value(body["payload"].clone())
                            .map_err(|e| e.to_string())?;
                        history.insert(request);
                    }
                    Some(SESSION_USER_INPUT_RESOLVED_EVENT) => {
                        if let Some(request) = body["payload"]["request_id"]
                            .as_str()
                            .and_then(|id| history.requests.get_mut(id))
                        {
                            request.status = body["payload"]["status"]
                                .as_str()
                                .ok_or("missing question status")?
                                .into();
                            request.answers = serde_json::from_value(
                                body.get("answers").cloned().unwrap_or(Value::Null),
                            )
                            .map_err(|e| e.to_string())?;
                            request.answered_by =
                                body["payload"]["answered_by"].as_str().map(Into::into);
                        }
                    }
                    _ => {}
                }
            }
            cursor = page.next_cursor;
            if !page.has_more {
                return Ok((history, cursor));
            }
        }
    }
}

struct Journal {
    log: Arc<ThreadLog>,
    wake: watch::Sender<u64>,
    as_of: Option<String>,
    history: History,
    waiters: HashMap<String, Waiter>,
    approval: Option<PendingApproval>,
}

impl Journal {
    /// Durably append the request transition without waking SSE yet; callers
    /// update in-memory state first so an immediate `GET /user-input/{id}`
    /// triggered by SSE always sees the committed state.
    async fn append(&self, request: &Request) -> Result<Option<u64>, String> {
        let execution = &request.execution_id;
        let body = if request.status == "pending" {
            json!({
                "type": SESSION_USER_INPUT_REQUESTED_EVENT,
                "request_id": execution,
                "payload": request,
            })
        } else {
            let mut body = json!({
                "type": SESSION_USER_INPUT_RESOLVED_EVENT,
                "request_id": execution,
                "answers": request.answers,
                "payload": {
                    "execution_id": execution,
                    "request_id": request.request_id,
                    "status": request.status,
                    "reason": if request.answers.is_some() { "answered" } else { "cancelled" },
                }
            });
            if let Some(name) = &request.answered_by {
                body["payload"]["answered_by"] = json!(name);
            }
            body
        };
        let entry = LogEntry {
            request_id: Some(execution.clone()),
            event: to_raw_value(&body).map_err(|e| e.to_string())?,
        };
        let events = self.log.append(&[entry]).await.map_err(|e| e.to_string())?;
        Ok(events.iter().map(|event| event.seq).max())
    }

    async fn open(
        &mut self,
        id: &str,
        questions: Vec<UserInputQuestion>,
        reply: Waiter,
    ) -> Result<(), (String, Waiter)> {
        // ToolContext's provider turn id is distinct from the durable inbox
        // execution id. The inbox has a single running request per thread.
        let pending = match self.log.pending().await {
            Ok(pending) => pending,
            Err(error) => return Err((error.to_string(), reply)),
        };
        let Some(turn) = pending
            .into_iter()
            .find(|r| r.state == TurnState::Running && !r.cancel_requested)
        else {
            return Err(("no running execution".into(), reply));
        };
        let Some(requester) = requester(turn.metadata.get()) else {
            return Err(("this turn does not support questions".into(), reply));
        };
        if self
            .history
            .requests
            .values()
            .filter(|r| r.execution_id == turn.request_id)
            .count()
            >= MAX_USER_INPUT_REQUESTS_PER_TURN
        {
            return Err(("too many user input requests in one turn".into(), reply));
        }
        let request = Request {
            request_id: id.into(),
            execution_id: turn.request_id,
            requester_user_id: Some(requester),
            questions,
            status: "pending".into(),
            answers: None,
            open_to_teammates: false,
            answered_by: None,
        };
        let seq = match self.append(&request).await {
            Ok(seq) => seq,
            Err(error) => return Err((error, reply)),
        };
        self.history.insert(request);
        self.waiters.insert(id.into(), reply);
        if let Some(seq) = seq {
            wake_at(&self.wake, seq);
        }
        Ok(())
    }

    async fn finish(
        &mut self,
        mut request: Request,
        answers: Option<UserInputAnswers>,
        cancel_reason: &str,
    ) -> Result<Request, String> {
        request.status = if answers.is_some() {
            "resolved"
        } else {
            "cancelled"
        }
        .into();
        request.answers = answers;
        let seq = self.append(&request).await?;
        self.history.insert(request.clone());
        if let Some(seq) = seq {
            wake_at(&self.wake, seq);
        }
        if let Some(reply) = self.waiters.remove(&request.request_id) {
            let _ = reply.send(
                request
                    .answers
                    .clone()
                    .ok_or_else(|| cancel_reason.to_owned()),
            );
        }
        Ok(request)
    }

    async fn cancel(&mut self, execution: Option<&str>, reason: &str) -> Result<(), String> {
        let pending: Vec<Request> = self
            .history
            .order
            .iter()
            .filter_map(|id| self.history.requests.get(id))
            .filter(|r| r.status == "pending" && execution.is_none_or(|id| id == r.execution_id))
            .cloned()
            .collect();
        for request in pending {
            self.finish(request, None, reason).await?;
        }
        Ok(())
    }

    /// Whether a teammate may read and answer this question now. Read afresh
    /// each time, because what the turn does next can close it.
    async fn open_to_teammates(&self, request: &Request) -> bool {
        self.admit(request, false, true).await.is_some()
    }

    async fn admit(&self, request: &Request, asked: bool, teammate: bool) -> Option<Admission> {
        let running = self.log.running().await.ok()??;
        if running.request_id != request.execution_id || running.cancel_requested {
            return None;
        }
        admission::admit(&self.log, &running, Sender::Answer { asked, teammate }).await
    }

    async fn api(&mut self, op: Operation) -> Result<Value, ThreadError> {
        let get = |id: &str| {
            self.history
                .requests
                .get(id)
                .cloned()
                .ok_or(ThreadError::NotFound)
        };
        match op {
            Operation::AccountDecision { id, permit } => {
                if self
                    .approval
                    .as_ref()
                    .is_some_and(|pending| pending.id == id)
                    && let Some(PendingApproval { reply: tx, .. }) = self.approval.take()
                {
                    let _ = tx.send(permit);
                }
                Ok(Value::Null)
            }
            Operation::List => {
                let mut pending: Vec<Request> = self
                    .history
                    .order
                    .iter()
                    .filter_map(|id| self.history.requests.get(id))
                    .filter(|r| {
                        r.status == "pending"
                            && self
                                .waiters
                                .get(&r.request_id)
                                .is_some_and(|w| !w.is_closed())
                    })
                    .cloned()
                    .collect();
                for request in &mut pending {
                    request.open_to_teammates = self.open_to_teammates(request).await;
                }
                Ok(json!({ "requests": pending }))
            }
            Operation::Get {
                id,
                include_turn_tokens,
            } => {
                let mut request = get(&id)?;
                request.open_to_teammates = self.open_to_teammates(&request).await;
                if !include_turn_tokens {
                    return Ok(json!(request));
                }
                let mut body = serde_json::to_value(&request)
                    .map_err(|e| ThreadError::Internal(e.to_string()))?;
                if request.status == "pending"
                    && self.waiters.get(&id).is_some_and(|w| !w.is_closed())
                    && let Some(turn) = admission::running_turn(&self.log, &request.execution_id)
                        .await
                        .map_err(ThreadError::Internal)?
                {
                    #[derive(Default, Deserialize)]
                    struct MetadataTokens {
                        #[serde(default)]
                        tool_token: Option<TurnToken>,
                        #[serde(default)]
                        bot_tool_token: Option<TurnToken>,
                        #[serde(default)]
                        hands_token: Option<HandsToken>,
                    }
                    let meta = serde_json::from_str::<MetadataTokens>(turn.metadata.get())
                        .unwrap_or_default();
                    // Only expose the policy ceilings on the internal refresh lookup.
                    // The answer endpoint independently verifies the signed replacement.
                    let tools = |token: &TurnToken| {
                        decode_jwt_claims(&token.token)
                            .ok()
                            .map(|claims| claims.tools)
                    };
                    body["turn_token_context"] = json!({
                        "tool_policy": meta.tool_token.as_ref().and_then(tools),
                        "bot_tool_policy": meta.bot_tool_token.as_ref().and_then(tools),
                        "has_tool_token": meta.tool_token.is_some(),
                        "requester": meta.tool_token.as_ref().and_then(|t| t.requester.clone()),
                        "has_bot_tool_token": meta.bot_tool_token.is_some(),
                        "has_hands_token": meta.hands_token.is_some(),
                    });
                }
                Ok(body)
            }
            Operation::Answer(submission) => {
                let AnswerSubmission {
                    id,
                    execution_id,
                    responder_user_id,
                    teammate,
                    verified_responder,
                    answers,
                    refreshed_tokens,
                } = *submission;
                let mut request = get(&id)?;
                let asked = request.requester_user_id.as_deref() == Some(&responder_user_id);
                if responder_user_id.trim().is_empty() || !(asked || teammate.is_some()) {
                    return Err(ThreadError::Forbidden);
                }
                if request.execution_id != execution_id {
                    return Err(ThreadError::Conflict(
                        "request belongs to another execution".into(),
                    ));
                }
                validate_user_input_answers(&request.questions, &answers)
                    .map_err(ThreadError::BadRequest)?;
                if request
                    .answers
                    .as_ref()
                    .is_some_and(|existing| existing != &answers)
                {
                    return Err(ThreadError::Conflict(
                        "different answers were already submitted".into(),
                    ));
                }
                if request.status == "resolved" && request.answers.as_ref() == Some(&answers) {
                    return Ok(json!(request));
                }
                if request.status != "pending"
                    || self.waiters.get(&id).is_none_or(oneshot::Sender::is_closed)
                {
                    if request.status == "pending" {
                        let _ = self
                            .finish(request, None, "question is no longer active")
                            .await;
                    }
                    return Err(ThreadError::Conflict("question is no longer active".into()));
                }
                let turn = admission::running_turn(&self.log, &execution_id)
                    .await
                    .map_err(ThreadError::Internal)?;
                let Some(turn) = turn else {
                    let _ = self
                        .finish(request, None, "execution is no longer active")
                        .await;
                    return Err(ThreadError::Conflict(
                        "execution is no longer active".into(),
                    ));
                };
                let refreshed = refreshed_tokens.map_err(ThreadError::BadRequest)?;
                let admission = self
                    .admit(&request, asked, teammate.is_some())
                    .await
                    .ok_or(ThreadError::Forbidden)?;
                let read: Value = serde_json::from_str(turn.metadata.get()).map_err(|e| {
                    ThreadError::Internal(format!("invalid running turn metadata: {e}"))
                })?;
                let responder = verified_responder.then_some(responder_user_id.as_str());
                // Slack answers name the workspace user. Paired chat answers name
                // the principal. An unproved answer never preserves attribution.
                let clear_speaker = read["speaker"].as_str().is_some_and(|speaker| {
                    !responder
                        .is_some_and(|id| id == speaker || read["caller"]["Slack"]["user"] == id)
                });
                if admission == Admission::GiveUpAccessThenJoin {
                    let given_up =
                        admission::renew(&self.log, &execution_id, &refreshed, true, clear_speaker)
                            .await
                            .map_err(ThreadError::Internal)?;
                    if !given_up {
                        return Err(ThreadError::Conflict(admission::REFUSED.into()));
                    }
                } else if !refreshed.is_empty()
                    && let Err(error) = self.refresh_turn_tokens(&turn, &refreshed).await
                {
                    if let ThreadError::Conflict(ref reason) = error {
                        let _ = self.finish(request, None, reason).await;
                    }
                    return Err(error);
                }
                if clear_speaker
                    && admission != Admission::GiveUpAccessThenJoin
                    && !admission::merge_running_metadata(
                        &self.log,
                        &execution_id,
                        json!({"speaker": null}),
                        None,
                    )
                    .await
                    .map_err(ThreadError::Internal)?
                {
                    let reason = "execution is no longer active";
                    let _ = self.finish(request, None, reason).await;
                    return Err(ThreadError::Conflict(reason.into()));
                }
                request.answered_by = teammate.filter(|_| !asked);
                Ok(json!(
                    self.finish(request, Some(answers), "")
                        .await
                        .map_err(ThreadError::Internal)?
                ))
            }
        }
    }

    /// Replace only verified, identity-preserving token fields in the running
    /// turn's durable metadata before unblocking the waiting tool call.
    async fn refresh_turn_tokens(
        &self,
        turn: &TurnRecord,
        refreshed: &RefreshedTokens,
    ) -> Result<(), ThreadError> {
        let read: Value = serde_json::from_str(turn.metadata.get())
            .map_err(|e| ThreadError::Internal(format!("invalid running turn metadata: {e}")))?;
        // A teammate joined after these were minted, so the turn stays without them.
        if let Some((new, _)) = &refreshed.tool_token
            && new.requester.is_some()
            && read["tool_token"].is_object()
            && read["tool_token"]["requester"].is_null()
        {
            return Ok(());
        }
        let mut tokens = Map::new();

        if let Some((new_token, new_claims)) = &refreshed.tool_token
            && validate_turn_token_refresh(
                "tool_token",
                read.get("tool_token"),
                new_token,
                new_claims,
                self.as_of.as_deref(),
            )?
        {
            tokens.insert("tool_token".into(), json!(new_token));
        }
        if let Some((new_token, new_claims)) = &refreshed.bot_tool_token
            && validate_turn_token_refresh(
                "bot_tool_token",
                read.get("bot_tool_token"),
                new_token,
                new_claims,
                self.as_of.as_deref(),
            )?
        {
            tokens.insert("bot_tool_token".into(), json!(new_token));
        }
        if let Some((new_token, new_claims)) = &refreshed.hands_token
            && validate_hands_token_refresh(
                read.get("hands_token"),
                new_token,
                new_claims,
                self.as_of.as_deref(),
            )?
        {
            tokens.insert("hands_token".into(), json!(new_token));
        }

        if tokens.is_empty()
            || admission::write_tokens(&self.log, &turn.request_id, &read, tokens)
                .await
                .map_err(ThreadError::Internal)?
        {
            return Ok(());
        }
        // Nothing was written. The turn has newer tokens, or it has ended.
        let turn = admission::running_turn(&self.log, &turn.request_id).await;
        turn.map_err(ThreadError::Internal)?
            .map(drop)
            .ok_or_else(|| ThreadError::Conflict("execution is no longer active".into()))
    }
}

pub(crate) fn decode_jwt_claims(token: &str) -> Result<TurnClaims, String> {
    let mut parts = token.split('.');
    let (_header, Some(payload), Some(_sig), None) =
        (parts.next(), parts.next(), parts.next(), parts.next())
    else {
        return Err("malformed JWT".into());
    };
    let bytes = URL_SAFE_NO_PAD
        .decode(payload)
        .map_err(|e| format!("invalid JWT payload encoding: {e}"))?;
    serde_json::from_slice(&bytes).map_err(|e| format!("invalid JWT claims: {e}"))
}

fn tool_policy_is_subset(new: &ToolPolicy, existing: &ToolPolicy) -> bool {
    match &existing.allowlist {
        Some(_) => {
            let Some(new_allow) = &new.allowlist else {
                return false;
            };
            new_allow
                .iter()
                .filter(|name| new.allows(name))
                .all(|name| existing.allows(name))
        }
        None => existing
            .blocklist
            .as_deref()
            .unwrap_or(&[])
            .iter()
            .all(|blocked| !new.allows(blocked)),
    }
}

fn validate_turn_token_refresh(
    kind: &str,
    existing_raw: Option<&Value>,
    new_token: &TurnToken,
    new_claims: &TurnClaims,
    thread_as_of: Option<&str>,
) -> Result<bool, ThreadError> {
    if new_token.as_of.as_deref() != thread_as_of || new_claims.as_of.as_deref() != thread_as_of {
        return Err(ThreadError::BadRequest(format!(
            "refreshed {kind} as_of does not match the session's pinned cutoff"
        )));
    }
    let Some(existing_raw) = existing_raw else {
        return Err(ThreadError::BadRequest(format!(
            "cannot refresh {kind} on a turn that does not have one"
        )));
    };
    let existing: TurnToken = serde_json::from_value(existing_raw.clone())
        .map_err(|e| ThreadError::Internal(format!("invalid existing {kind}: {e}")))?;
    let existing_claims = decode_jwt_claims(&existing.token)
        .map_err(|e| ThreadError::Internal(format!("invalid existing {kind} claims: {e}")))?;
    if new_claims.sub != existing_claims.sub
        || new_claims.fallback_principal != existing_claims.fallback_principal
        || new_claims.requester != existing_claims.requester
        || new_token.requester != existing.requester
        || new_claims.as_of != existing_claims.as_of
        || new_token.as_of != existing.as_of
        || new_claims.thread_key != existing_claims.thread_key
        || new_claims.execution_id != existing_claims.execution_id
    {
        return Err(ThreadError::BadRequest(format!(
            "refreshed {kind} identity does not match the running turn"
        )));
    }
    if !tool_policy_is_subset(&new_claims.tools, &existing_claims.tools) {
        return Err(ThreadError::BadRequest(format!(
            "refreshed {kind} cannot widen the running turn's tool policy"
        )));
    }
    Ok(new_token.expires_at >= existing.expires_at)
}

fn validate_hands_token_refresh(
    existing_raw: Option<&Value>,
    new_token: &HandsToken,
    new_claims: &TurnClaims,
    thread_as_of: Option<&str>,
) -> Result<bool, ThreadError> {
    if thread_as_of.is_some() || new_claims.as_of.is_some() {
        return Err(ThreadError::BadRequest(
            "hands_token is not allowed on time-bounded sessions".into(),
        ));
    }
    if new_claims.requester.is_some() || new_claims.fallback_principal.is_some() {
        return Err(ThreadError::BadRequest(
            "refreshed hands_token must be principal-only".into(),
        ));
    }
    let Some(existing_raw) = existing_raw else {
        return Err(ThreadError::BadRequest(
            "cannot refresh hands_token on a turn that does not have one".into(),
        ));
    };
    let existing: HandsToken = serde_json::from_value(existing_raw.clone())
        .map_err(|e| ThreadError::Internal(format!("invalid existing hands_token: {e}")))?;
    let existing_claims = decode_jwt_claims(&existing.token)
        .map_err(|e| ThreadError::Internal(format!("invalid existing hands_token claims: {e}")))?;
    if new_token.principal != existing.principal
        || new_claims.sub != existing_claims.sub
        || new_claims.thread_key != existing_claims.thread_key
        || new_claims.execution_id != existing_claims.execution_id
    {
        return Err(ThreadError::BadRequest(
            "refreshed hands_token identity does not match the running turn".into(),
        ));
    }
    Ok(new_token.expires_at >= existing.expires_at)
}

fn wake_at(wake: &watch::Sender<u64>, seq: u64) {
    wake.send_if_modified(|latest| {
        let newer = seq > *latest;
        *latest = (*latest).max(seq);
        newer
    });
}

impl Questions {
    /// Reuse the question gate so only one card can ask for a decision.
    /// Register before publishing, including for an immediate Allow.
    pub async fn approval(
        &self,
    ) -> Result<
        (
            tokio::sync::OwnedMutexGuard<()>,
            crate::account_calls::Review,
        ),
        (),
    > {
        let gate = self.gate.clone().lock_owned().await;
        let (reply, review) = crate::account_calls::Review::channel();
        self.tx
            .send(Message::AwaitApproval(PendingApproval {
                id: review.id.clone(),
                reply,
            }))
            .map_err(|_| ())?;
        Ok((gate, review))
    }

    pub fn tool(&self, session_id: &str) -> impl Tool {
        QuestionTool {
            session_id: session_id.into(),
            questions: self.clone(),
        }
    }

    pub async fn start(
        log: Arc<ThreadLog>,
        wake: watch::Sender<u64>,
        history: History,
        as_of: Option<String>,
    ) -> Result<Self, String> {
        let mut journal = Journal {
            log,
            wake,
            as_of,
            history,
            waiters: HashMap::new(),
            approval: None,
        };
        // A previous process's tool futures cannot consume answers.
        journal
            .cancel(None, "question was cancelled after restart")
            .await?;
        let (tx, mut rx) = mpsc::unbounded_channel();
        nanocode_executor::spawn(async move {
            while let Some(msg) = rx.recv().await {
                match msg {
                    Message::AwaitApproval(pending) => {
                        journal.approval = Some(pending);
                    }
                    Message::Open(id, questions, reply) => {
                        if reply.is_closed() {
                            continue;
                        }
                        if let Err((error, reply)) = journal.open(&id, questions, reply).await {
                            let _ = reply.send(Err(error));
                        }
                    }
                    Message::Api(op, reply) => {
                        let _ = reply.send(journal.api(op).await);
                    }
                    Message::CancelTurn(id, reason, reply) => {
                        let _ = reply.send(journal.cancel(Some(&id), &reason).await);
                    }
                    Message::Cancel(id) => {
                        if let Some(r) = journal
                            .history
                            .requests
                            .get(&id)
                            .filter(|r| r.status == "pending")
                            .cloned()
                            && let Err(error) = journal
                                .finish(r, None, "question was cancelled before receiving answers")
                                .await
                        {
                            tracing::error!(%error, "failed to close dropped question");
                        }
                    }
                }
            }
        });
        Ok(Self {
            tx,
            gate: Arc::new(Mutex::new(())),
        })
    }

    pub async fn cancel_turn(&self, id: &str, reason: &str) -> Result<(), String> {
        let (tx, rx) = oneshot::channel();
        self.tx
            .send(Message::CancelTurn(id.into(), reason.into(), tx))
            .map_err(|_| "questions unavailable")?;
        rx.await.map_err(|_| "questions unavailable")?
    }

    pub async fn api(&self, op: Operation) -> Result<Value, ThreadError> {
        let (tx, rx) = oneshot::channel();
        self.tx
            .send(Message::Api(op, tx))
            .map_err(|_| ThreadError::Internal("questions unavailable".into()))?;
        rx.await
            .map_err(|_| ThreadError::Internal("questions unavailable".into()))?
    }
}

struct Pending<'a> {
    questions: &'a Questions,
    id: String,
    armed: bool,
}

impl Drop for Pending<'_> {
    fn drop(&mut self) {
        if self.armed && !self.id.is_empty() {
            // UnboundedSender::send is synchronous and runtime-neutral, so drop
            // cleanup is safe across nanocode_executor and tokio threads.
            let _ = self
                .questions
                .tx
                .send(Message::Cancel(std::mem::take(&mut self.id)));
        }
    }
}

struct QuestionTool {
    session_id: String,
    questions: Questions,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct ToolArgs {
    questions: Vec<UserInputQuestion>,
}

impl Tool for QuestionTool {
    fn definition(&self) -> ToolDefinition {
        let spec = spec();
        ToolDefinition::function(spec.name, spec.description, spec.input_schema)
    }

    fn supports_parallel_tool_calls(&self) -> bool {
        false
    }

    fn execute<'a, 'b, 'f>(
        &'a self,
        input: ToolInput,
        context: ToolContext<'b>,
    ) -> ToolCallFuture<'f, ToolResult>
    where
        'a: 'f,
        'b: 'f,
        Self: 'f,
    {
        Box::pin(async move {
            // A background child may outlive the request that spawned it.
            if context.session_id() != self.session_id {
                return Ok(ToolOutput::error(
                    "only the active conversation can ask the requester",
                ));
            }
            let mut args = match input.decode_json::<ToolArgs>() {
                Ok(args) => args,
                Err(error) => {
                    return Ok(ToolOutput::error(format!(
                        "invalid arguments for {NAME}: {error}"
                    )));
                }
            };
            redact_user_input_questions(&mut args.questions);
            if let Err(e) = validate_user_input_questions(&args.questions) {
                return Ok(ToolOutput::error(e));
            }
            // Hold the gate until this question resolves or drops (Pending
            // drops before _gate in reverse declaration order, so Cancel is
            // enqueued ahead of the next waiter's Open).
            let _gate = self.questions.gate.lock().await;
            let mut pending = Pending {
                questions: &self.questions,
                id: uuid::Uuid::new_v4().to_string(),
                armed: true,
            };
            let (tx, rx) = oneshot::channel();
            if self
                .questions
                .tx
                .send(Message::Open(pending.id.clone(), args.questions, tx))
                .is_err()
            {
                pending.armed = false;
                return Ok(ToolOutput::error("questions unavailable"));
            }
            let result = rx.await;
            pending.armed = false;
            Ok(match result {
                Ok(Ok(answers)) => ToolOutput::text(json!({"answers": answers}).to_string()),
                Ok(Err(e)) => ToolOutput::error(e),
                Err(_) => ToolOutput::error("questions unavailable"),
            })
        })
    }
}

#[cfg(test)]
pub(crate) mod tests {
    use super::*;
    use centaur_codemode_protocol::token::{TurnGrant, TurnTokenSigner};
    use centaur_session_core::user_input::UserInputAnswer;
    use nanocode::{
        backend::Prompt,
        durability::{Sql, SqlAccess, SqlStatement},
        session_host::Submission,
    };
    use nanocode_store_sqlite::{Sqlite, Synchronous};

    fn sample_questions() -> Vec<UserInputQuestion> {
        serde_json::from_value(json!([{"id": "q", "question": "Choose?"}])).unwrap()
    }

    fn run_on_executor<F: std::future::Future<Output = ()>>(fut: F) {
        nanocode_executor::Builder::new_multi_thread()
            .enable_all()
            .build()
            .unwrap()
            .block_on(fut);
    }

    async fn setup_questions(enabled: bool) -> (tempfile::TempDir, Arc<ThreadLog>, Questions) {
        setup_turn(json!({"requester_user_id": enabled.then_some("U1")})).await
    }

    pub(crate) async fn setup_turn(
        metadata: Value,
    ) -> (tempfile::TempDir, Arc<ThreadLog>, Questions) {
        let dir = tempfile::tempdir().unwrap();
        let sql: Arc<dyn Sql> = Arc::new(
            Sqlite::open(&dir.path().join("questions.sqlite"), Synchronous::Normal).unwrap(),
        );
        let migrated = ThreadLog::migrate(&*sql).await.unwrap();
        let log = Arc::new(ThreadLog::new(sql, "sess-1", &migrated));
        log.submit(&Submission {
            request_id: "exe".into(),
            prompt: Prompt::new("pick"),
            hand: None,
            metadata: to_raw_value(&metadata).unwrap(),
        })
        .await
        .unwrap();
        log.start("exe").await.unwrap().unwrap();
        let (history, seq) = History::load(&log).await.unwrap();
        let questions = Questions::start(log.clone(), watch::channel(seq).0, history, None)
            .await
            .unwrap();
        (dir, log, questions)
    }

    #[test]
    fn answer_clears_speaker_before_releasing_text_even_without_fresh_tokens() {
        run_on_executor(async {
            for (verified, speaker, expected) in [
                (true, "prn_ada", json!("prn_ada")),
                (false, "prn_ada", Value::Null),
                (true, "prn_grace", Value::Null),
            ] {
                let (_dir, log, questions) = setup_questions(true).await;
                admission::merge_running_metadata(
                    &log,
                    "exe",
                    json!({
                        "speaker":speaker, "requester_user_id":"prn_ada"
                    }),
                    None,
                )
                .await
                .unwrap();
                let (tx, rx) = oneshot::channel();
                questions
                    .tx
                    .send(Message::Open("q1".into(), sample_questions(), tx))
                    .unwrap();
                let answers = serde_json::from_value(json!({"q":{"answers":["yes"]}})).unwrap();
                questions
                    .api(Operation::Answer(Box::new(AnswerSubmission {
                        id: "q1".into(),
                        execution_id: "exe".into(),
                        responder_user_id: "prn_ada".into(),
                        teammate: None,
                        verified_responder: verified,
                        answers,
                        refreshed_tokens: Ok(Box::default()),
                    })))
                    .await
                    .unwrap();
                assert_eq!(rx.await.unwrap().unwrap()["q"].answers, ["yes"]);
                let pending = log.pending().await.unwrap();
                let live: Value = serde_json::from_str(pending[0].metadata.get()).unwrap();
                assert_eq!(
                    live["speaker"], expected,
                    "verified={verified} speaker={speaker}"
                );
            }
        });
    }

    #[test]
    fn disabled_and_exhausted_turns_cannot_open_or_log_another_card() {
        run_on_executor(async {
            for enabled in [false, true] {
                let (_dir, log, questions) = setup_questions(enabled).await;
                let answers: UserInputAnswers = [(
                    "q".to_owned(),
                    UserInputAnswer {
                        answers: vec!["yes".to_owned()],
                    },
                )]
                .into_iter()
                .collect();

                if enabled {
                    for _ in 0..MAX_USER_INPUT_REQUESTS_PER_TURN {
                        let q = questions.clone();
                        let id = uuid::Uuid::new_v4().to_string();
                        let (tx, rx) = oneshot::channel();
                        q.tx.send(Message::Open(id.clone(), sample_questions(), tx))
                            .unwrap();
                        let resp = questions
                            .api(Operation::Answer(Box::new(AnswerSubmission {
                                id,
                                execution_id: "exe".into(),
                                responder_user_id: "U1".into(),
                                teammate: None,
                                verified_responder: true,
                                answers: answers.clone(),
                                refreshed_tokens: Ok(Box::default()),
                            })))
                            .await
                            .unwrap();
                        assert_eq!(resp["status"], "resolved");
                        assert_eq!(rx.await.unwrap().unwrap(), answers);
                    }
                }

                let (_, before) = History::load(&log).await.unwrap();
                let (tx, rx) = oneshot::channel();
                questions
                    .tx
                    .send(Message::Open(
                        uuid::Uuid::new_v4().to_string(),
                        sample_questions(),
                        tx,
                    ))
                    .unwrap();
                assert!(rx.await.unwrap().is_err());
                assert_eq!(History::load(&log).await.unwrap().1, before);
            }
        });
    }

    const CHAT: &str = "api:acl_a:s:room";
    pub(crate) type TokenChange = fn(&mut TurnGrant, &mut Option<Vec<String>>);

    pub(crate) fn turn_token(thread: &str, change: TokenChange) -> Value {
        let mut hosts = Some(vec![]);
        let mut grant = TurnGrant {
            principal: "prn_room".into(),
            fallback_principal: None,
            requester: None,
            thread_key: thread.into(),
            execution_id: "exe".into(),
            tools: ToolPolicy::default(),
            as_of: None,
        };
        change(&mut grant, &mut hosts);
        let signer =
            TurnTokenSigner::from_pem(crate::codemode::tests::keys::pair().0.as_bytes()).unwrap();
        let now = crate::codemode::now_secs();
        let (token, claims) = signer.sign_with_private_hosts(&grant, hosts, now).unwrap();
        json!({"token": token, "expires_at": claims.exp, "requester": claims.requester})
    }

    async fn write(log: &ThreadLog, sql: &'static str, params: Vec<&str>) {
        let statement = SqlStatement { sql, params };
        let done = log.host().run(SqlAccess::Write, "test", &[statement]).await;
        done.unwrap();
    }

    /// The approvals of a chat, as `(execution, status)`.
    pub(crate) async fn approvals(log: &ThreadLog, thread: &str, rows: &[(&str, &str)]) {
        write(
            log,
            "CREATE TABLE IF NOT EXISTS account_call_approvals \
             (approval_id TEXT, thread_key TEXT, execution_id TEXT, status TEXT)",
            vec![],
        )
        .await;
        for (execution, status) in rows {
            write(
                log,
                "INSERT INTO account_call_approvals VALUES ('a', ?1, ?2, ?3)",
                vec![thread, execution, status],
            )
            .await;
        }
    }

    fn ask(questions: &Questions) -> (String, oneshot::Receiver<Result<UserInputAnswers, String>>) {
        let id = uuid::Uuid::new_v4().to_string();
        let (tx, rx) = oneshot::channel();
        let open = Message::Open(id.clone(), sample_questions(), tx);
        questions.tx.send(open).unwrap();
        (id, rx)
    }

    async fn is_open(questions: &Questions, id: &str) -> bool {
        let list = questions.api(Operation::List).await.unwrap();
        let get = Operation::Get {
            id: id.into(),
            include_turn_tokens: false,
        };
        let one = questions.api(get).await.unwrap();
        let listed = &list["requests"][0];
        assert_eq!(listed["request_id"], id);
        assert_eq!(listed["open_to_teammates"], one["open_to_teammates"]);
        one["open_to_teammates"] == true
    }

    async fn answer(
        questions: &Questions,
        id: &str,
        who: &str,
        text: &str,
    ) -> Result<Value, ThreadError> {
        questions
            .api(Operation::Answer(Box::new(AnswerSubmission {
                id: id.into(),
                execution_id: "exe".into(),
                responder_user_id: who.into(),
                teammate: (who != "U1").then(|| format!("Name of {who}")),
                verified_responder: true,
                answers: serde_json::from_value(json!({"q": {"answers": [text]}})).unwrap(),
                refreshed_tokens: Ok(Box::default()),
            })))
            .await
    }

    #[test]
    fn any_teammate_may_answer_a_turn_that_used_only_shared_access() {
        run_on_executor(async {
            let token = turn_token(CHAT, |_, _| {});
            let turn = json!({"requester_user_id": "U1", "tool_token": token});
            let (_dir, log, questions) = setup_turn(turn).await;
            // None of these is an approval in this turn.
            let others = [("exe", "declined"), ("exe", "pending"), ("old", "allowed")];
            approvals(&log, CHAT, &others).await;
            let (id, asked) = ask(&questions);
            assert!(is_open(&questions, &id).await);
            // Two at once: the first one counts, and the other learns that.
            let (first, second) = tokio::join!(
                answer(&questions, &id, "U2", "crimson"),
                answer(&questions, &id, "U3", "blue")
            );
            assert_eq!(first.unwrap()["answered_by"], "Name of U2");
            assert!(matches!(second, Err(ThreadError::Conflict(_))));
            let late = answer(&questions, &id, "U1", "blue").await;
            assert!(matches!(late, Err(ThreadError::Conflict(_))));
            assert_eq!(asked.await.unwrap().unwrap()["q"].answers, ["crimson"]);
            // Everyone learns the name, and never the answer.
            let page = log.page(0, PAGE_LIMIT).await.unwrap();
            let events = page.events.iter().map(|event| event.event.get());
            let resolved = events.filter(|raw| raw.contains(SESSION_USER_INPUT_RESOLVED_EVENT));
            let resolved: Vec<Value> = resolved
                .map(|raw| serde_json::from_str(raw).unwrap())
                .collect();
            assert_eq!(resolved.len(), 1);
            assert_eq!(resolved[0]["payload"]["answered_by"], "Name of U2");
            assert!(!resolved[0]["payload"].to_string().contains("crimson"));
            let (history, _) = History::load(&log).await.unwrap();
            assert_eq!(
                history.requests[&id].answered_by.as_deref(),
                Some("Name of U2")
            );

            // Whoever was asked is not named as a teammate.
            let (id, _asked) = ask(&questions);
            let own = answer(&questions, &id, "U1", "crimson").await.unwrap();
            assert!(own.get("answered_by").is_none());
        });
    }

    #[test]
    fn an_approved_account_call_closes_the_open_question_to_teammates() {
        run_on_executor(async {
            let token = turn_token(CHAT, |_, _| {});
            let turn = json!({"requester_user_id": "U1", "tool_token": token});
            let (_dir, log, questions) = setup_turn(turn).await;
            let (id, asked) = ask(&questions);
            // Without the table nobody knows whether a call was approved.
            assert!(!is_open(&questions, &id).await);
            let refused = answer(&questions, &id, "U2", "crimson").await;
            assert!(matches!(refused, Err(ThreadError::Forbidden)));
            approvals(&log, CHAT, &[]).await;
            assert!(is_open(&questions, &id).await);
            // The question is open, then the approval comes, then a teammate answers.
            approvals(&log, CHAT, &[("exe", "allowed")]).await;
            let refused = answer(&questions, &id, "U2", "crimson").await;
            assert!(matches!(refused, Err(ThreadError::Forbidden)));
            assert!(!is_open(&questions, &id).await);
            // It still waits for whoever was asked.
            answer(&questions, &id, "U1", "blue").await.unwrap();
            assert_eq!(asked.await.unwrap().unwrap()["q"].answers, ["blue"]);
            // So does a question that the same turn asks after the approval.
            let (id, _asked) = ask(&questions);
            assert!(!is_open(&questions, &id).await);
        });
    }

    /// Ada's Slack turn asks. Whoever answers for her takes her access from it.
    #[test]
    fn a_teammates_answer_ends_the_askers_access_and_hers_does_not() {
        const SLACK: &str = "slack:T1:C1:1.1";
        fn pair(token: &Value) -> (TurnToken, TurnClaims) {
            let token: TurnToken = serde_json::from_value(token.clone()).unwrap();
            let claims = decode_jwt_claims(&token.token).unwrap();
            (token, claims)
        }
        run_on_executor(async {
            let as_ada: TokenChange = |grant, hosts| {
                grant.requester = Some("prn_ada".into());
                *hosts = Some(vec!["gmail.googleapis.com".into()]);
            };
            let named = turn_token(SLACK, as_ada);
            let room = turn_token(SLACK, |_, _| {});
            let submit =
                async |questions: &Questions, id: &str, who: &str, token: Option<&Value>| {
                    let submission = AnswerSubmission {
                        id: id.into(),
                        execution_id: "exe".into(),
                        responder_user_id: who.into(),
                        teammate: (who != "U1").then(|| "Ben".into()),
                        verified_responder: true,
                        answers: serde_json::from_value(json!({"q": {"answers": ["blue"]}}))
                            .unwrap(),
                        refreshed_tokens: Ok(Box::new(RefreshedTokens {
                            tool_token: token.map(pair),
                            ..Default::default()
                        })),
                    };
                    questions.api(Operation::Answer(Box::new(submission))).await
                };
            let requester = async |log: &ThreadLog| {
                log.running()
                    .await
                    .unwrap()
                    .unwrap()
                    .token
                    .unwrap()
                    .requester
            };
            let speaker = async |log: &ThreadLog| log.running().await.unwrap().unwrap().speaker;
            let turn = json!({
                "requester_user_id": "U1",
                "speaker": "prn_ada",
                "caller": {"Slack": {"team": "T1", "user": "U1"}},
                "tool_token": named,
                "kept": 1
            });
            let (_dir, log, questions) = setup_turn(turn.clone()).await;
            approvals(&log, SLACK, &[]).await;

            // Her own answer keeps her access and live speaker.
            let (id, _asked) = ask(&questions);
            submit(&questions, &id, "U1", Some(&named)).await.unwrap();
            assert_eq!(requester(&log).await.as_deref(), Some("prn_ada"));
            assert_eq!(speaker(&log).await.as_deref(), Some("prn_ada"));

            // Ben's is refused without a room token, and with one that still names her.
            let (id, asked) = ask(&questions);
            assert!(is_open(&questions, &id).await);
            for bad in [None, Some(&named)] {
                let refused = submit(&questions, &id, "U2", bad).await;
                assert!(matches!(refused, Err(ThreadError::Conflict(_))));
                assert_eq!(requester(&log).await.as_deref(), Some("prn_ada"));
                assert_eq!(speaker(&log).await.as_deref(), Some("prn_ada"));
                assert!(is_open(&questions, &id).await);
            }
            let done = submit(&questions, &id, "U2", Some(&room)).await.unwrap();
            assert_eq!(done["answered_by"], "Ben");
            assert_eq!(speaker(&log).await, None);
            assert_eq!(requester(&log).await, None);
            assert_eq!(asked.await.unwrap().unwrap()["q"].answers, ["blue"]);
            let stored = log.turn("exe").await.unwrap().unwrap().metadata;
            assert!(!stored.get().contains("prn_ada"));
            let stored: Value = serde_json::from_str(stored.get()).unwrap();
            assert_eq!(stored["kept"], 1);

            // Her next answer was minted before that. It is delivered, and her
            // access and speaker stay gone.
            let (id, asked) = ask(&questions);
            submit(&questions, &id, "U1", Some(&named)).await.unwrap();
            assert_eq!(asked.await.unwrap().unwrap()["q"].answers, ["blue"]);
            assert_eq!(requester(&log).await, None);
            assert_eq!(speaker(&log).await, None);

            // The same when the turn changes between her answer's read and write.
            let (_dir, log, _questions) = setup_turn(turn).await;
            let before = log.turn("exe").await.unwrap().unwrap();
            let fresh = |token: &Value| RefreshedTokens {
                tool_token: Some(pair(token)),
                ..Default::default()
            };
            assert_eq!(
                admission::renew(&log, "exe", &fresh(&room), true, true).await,
                Ok(true)
            );
            let journal = Journal {
                log: log.clone(),
                wake: watch::channel(0).0,
                as_of: None,
                history: History::default(),
                waiters: HashMap::new(),
                approval: None,
            };
            journal
                .refresh_turn_tokens(&before, &fresh(&named))
                .await
                .unwrap();
            assert_eq!(requester(&log).await, None);
            assert_eq!(speaker(&log).await, None);
        });
    }

    #[test]
    fn teammate_answer_clears_speaker_in_shared_chat_without_tokens_or_after_renewal() {
        fn pair(token: &Value) -> (TurnToken, TurnClaims) {
            let token: TurnToken = serde_json::from_value(token.clone()).unwrap();
            let claims = decode_jwt_claims(&token.token).unwrap();
            (token, claims)
        }
        run_on_executor(async {
            // Case 1: shared Magnify chat Join with empty refreshed tokens.
            let room_t1 = turn_token(CHAT, |_, _| {});
            let turn = json!({
                "requester_user_id": "prn_ada",
                "speaker": "prn_ada",
                "caller": {"ApiClient": "acl_a"},
                "tool_token": room_t1
            });
            let (_dir, log, questions) = setup_turn(turn.clone()).await;
            approvals(&log, CHAT, &[]).await;
            let (id, asked) = ask(&questions);
            assert!(is_open(&questions, &id).await);
            let done = questions
                .api(Operation::Answer(Box::new(AnswerSubmission {
                    id,
                    execution_id: "exe".into(),
                    responder_user_id: "prn_ben".into(),
                    teammate: Some("Ben".into()),
                    verified_responder: true,
                    answers: serde_json::from_value(json!({"q": {"answers": ["blue"]}})).unwrap(),
                    refreshed_tokens: Ok(Box::default()),
                })))
                .await
                .unwrap();
            assert_eq!(done["answered_by"], "Ben");
            assert_eq!(log.running().await.unwrap().unwrap().speaker, None);
            assert_eq!(asked.await.unwrap().unwrap()["q"].answers, ["blue"]);

            // Case 2: shared Magnify chat Join where token was renewed concurrently in between.
            let (_dir, log, questions) = setup_turn(turn).await;
            approvals(&log, CHAT, &[]).await;
            let signer =
                TurnTokenSigner::from_pem(crate::codemode::tests::keys::pair().0.as_bytes())
                    .unwrap();
            let sign_room = |issued: i64| {
                let grant = TurnGrant {
                    principal: "prn_room".into(),
                    fallback_principal: None,
                    requester: None,
                    thread_key: CHAT.into(),
                    execution_id: "exe".into(),
                    tools: ToolPolicy::default(),
                    as_of: None,
                };
                let (token, claims) = signer
                    .sign_with_private_hosts(&grant, Some(vec![]), issued)
                    .unwrap();
                let raw =
                    json!({"token": token, "expires_at": claims.exp, "requester": None::<String>});
                pair(&raw)
            };
            let before_read: Value = serde_json::from_str(
                admission::running_turn(&log, "exe")
                    .await
                    .unwrap()
                    .unwrap()
                    .metadata
                    .get(),
            )
            .unwrap();
            let (t2, c2) = sign_room(crate::codemode::now_secs() + 60);
            let fresh_t2 = RefreshedTokens {
                tool_token: Some((t2.clone(), c2)),
                ..Default::default()
            };
            assert_eq!(
                admission::renew(&log, "exe", &fresh_t2, false, false).await,
                Ok(true)
            );
            // A stale write_tokens CAS against the older token loses without touching metadata.
            let (t3, _) = sign_room(crate::codemode::now_secs() + 120);
            let mut stale_tokens = Map::new();
            stale_tokens.insert("tool_token".into(), json!(t3));
            assert_eq!(
                admission::write_tokens(&log, "exe", &before_read, stale_tokens).await,
                Ok(false)
            );
            let (id, asked) = ask(&questions);
            let done = questions
                .api(Operation::Answer(Box::new(AnswerSubmission {
                    id,
                    execution_id: "exe".into(),
                    responder_user_id: "prn_ben".into(),
                    teammate: Some("Ben".into()),
                    verified_responder: true,
                    answers: serde_json::from_value(json!({"q": {"answers": ["crimson"]}}))
                        .unwrap(),
                    // Older token whose refresh is a no-op against renewed t2.
                    refreshed_tokens: Ok(Box::new(RefreshedTokens {
                        tool_token: Some(pair(&room_t1)),
                        ..Default::default()
                    })),
                })))
                .await
                .unwrap();
            assert_eq!(done["answered_by"], "Ben");
            let live = log.running().await.unwrap().unwrap();
            assert_eq!(live.speaker, None);
            assert_eq!(live.token.unwrap().token, t2.token);
            assert_eq!(asked.await.unwrap().unwrap()["q"].answers, ["crimson"]);
        });
    }

    #[test]
    fn concurrent_tool_calls_are_serialized_and_drop_cleanup_cancels_cleanly() {
        run_on_executor(async {
            let (_dir, _log, questions) = setup_questions(true).await;
            let tool = Arc::new(questions.tool("sess-1"));
            assert!(!tool.supports_parallel_tool_calls());

            let tool_input = |prompt: &str| {
                ToolInput::Function(
                    to_raw_value(&json!({"questions": [{"id": "q", "question": prompt}]})).unwrap(),
                )
            };

            // Subagents (different session_id) must be rejected without opening a card.
            let subagent_out = tool
                .execute(
                    tool_input("Choose?"),
                    ToolContext::new("luna", "other-session", "call-sub", &[], usize::MAX),
                )
                .await
                .unwrap();
            assert!(!subagent_out.success);
            assert_eq!(
                questions.api(Operation::List).await.unwrap()["requests"],
                json!([])
            );

            // Launch two concurrent tool calls; the gate must ensure only 1 pending card exists at a time.
            let call_1 = nanocode_executor::spawn({
                let tool = Arc::clone(&tool);
                async move {
                    tool.execute(
                        tool_input("First?"),
                        ToolContext::new("luna", "sess-1", "call-1", &[], usize::MAX),
                    )
                    .await
                    .unwrap()
                }
            });
            let call_2 = nanocode_executor::spawn({
                let tool = Arc::clone(&tool);
                async move {
                    tool.execute(
                        tool_input("Second?"),
                        ToolContext::new("luna", "sess-1", "call-2", &[], usize::MAX),
                    )
                    .await
                    .unwrap()
                }
            });

            let (first_id, opened_prompt) = loop {
                let list = questions.api(Operation::List).await.unwrap();
                let items = list["requests"].as_array().unwrap();
                if !items.is_empty() {
                    assert_eq!(items.len(), 1, "gate must serialize concurrent questions");
                    let id = items[0]["request_id"].as_str().unwrap().to_owned();
                    let prompt = items[0]["questions"][0]["question"]
                        .as_str()
                        .unwrap()
                        .to_owned();
                    break (id, prompt);
                }
                nanocode_executor::sleep(std::time::Duration::from_millis(5)).await;
            };
            // Verify strict 36-char lowercase UUIDv4 matching slackbotv2.
            let parsed_uuid = uuid::Uuid::parse_str(&first_id).unwrap();
            assert_eq!(parsed_uuid.get_version_num(), 4);
            assert_eq!(first_id.len(), 36);

            // Either concurrent call may acquire the gate first; abort whichever opened the active card
            // so Pending::drop cancels it and releases the gate for the waiting call.
            let (active, waiting, expected_second_prompt) = match opened_prompt.as_str() {
                "First?" => (call_1, call_2, "Second?"),
                "Second?" => (call_2, call_1, "First?"),
                other => panic!("unexpected prompt: {other}"),
            };
            active.abort();
            let _ = active.await;

            let second_id = loop {
                let list = questions.api(Operation::List).await.unwrap();
                let items = list["requests"].as_array().unwrap();
                if let Some(item) = items.first()
                    && item["request_id"].as_str() != Some(first_id.as_str())
                {
                    assert_eq!(items.len(), 1);
                    assert_eq!(
                        item["questions"][0]["question"].as_str(),
                        Some(expected_second_prompt)
                    );
                    break item["request_id"].as_str().unwrap().to_owned();
                }
                nanocode_executor::sleep(std::time::Duration::from_millis(5)).await;
            };
            assert_eq!(
                questions
                    .api(Operation::Get {
                        id: first_id,
                        include_turn_tokens: false,
                    })
                    .await
                    .unwrap()["status"],
                "cancelled"
            );

            // Answer the second call (including normal text that looks like env assignment — must NOT 400).
            let answer: UserInputAnswers = [(
                "q".to_owned(),
                UserInputAnswer {
                    answers: vec!["Check API_KEY=missing in logs".to_owned()],
                },
            )]
            .into_iter()
            .collect();
            let resolved = questions
                .api(Operation::Answer(Box::new(AnswerSubmission {
                    id: second_id,
                    execution_id: "exe".into(),
                    responder_user_id: "U1".into(),
                    teammate: None,
                    verified_responder: true,
                    answers: answer,
                    refreshed_tokens: Ok(Box::default()),
                })))
                .await
                .unwrap();
            assert_eq!(resolved["status"], "resolved");
            let out = waiting.await.unwrap();
            assert!(out.success);
        });
    }
}

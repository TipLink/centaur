use axum::response::sse::Event;
use centaur_session_core::{HarnessType, Session, SessionEvent, SessionMessageInput, ThreadKey};
use centaur_session_runtime::{SESSION_OUTPUT_LINE_EVENT, SteeringOutcome};
use serde::{Deserialize, Serialize};
use serde_json::Value;
use thiserror::Error;

#[derive(Clone, Debug, Deserialize, Serialize)]
pub struct CreateSessionRequest {
    /// Explicitly requested harness. When omitted, an existing session keeps
    /// its harness; a new session uses its persona's default harness if set,
    /// otherwise `default_harness_type` (or `nanocode`).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub harness_type: Option<HarnessType>,
    /// Fallback harness for a new session when `harness_type` is omitted and
    /// the session's persona does not specify one. Defaults to `nanocode`.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub default_harness_type: Option<HarnessType>,
    /// Used only when creating the session. The first persisted persona stays
    /// pinned for the lifetime of the thread. An ID absent from the deployment
    /// falls back to the eligible deployment default or no persona.
    pub persona_id: Option<String>,
    pub metadata: Option<Value>,
    /// Accepted for wire compatibility. The interactive API never restarts
    /// a session on a different harness or discards its history.
    #[serde(default)]
    pub on_harness_conflict: Option<OnHarnessConflict>,
    /// API clients only: the principal (OID or foreign ID) a new session runs
    /// as. For client-owned sessions it must be attached to the client and
    /// defaults to the client's default. Omit it for shared Slack channels.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub principal: Option<String>,
    /// Optional immutable point-in-time cutoff (RFC 3339 timestamp), pinned
    /// when the session is created. Only supported for `nanocode` sessions.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub as_of: Option<String>,
    /// Ask for `reusable_sandbox_id` in the response. Costs a look at the
    /// session's sandbox, so only callers that act on the answer ask.
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub check_sandbox: bool,
}

#[derive(Clone, Copy, Debug, Deserialize, Serialize, Eq, PartialEq)]
#[serde(rename_all = "lowercase")]
pub enum OnHarnessConflict {
    Reject,
    Restart,
}

#[derive(Clone, Debug, Serialize)]
pub struct CreateSessionResponse {
    #[serde(flatten)]
    pub session: Session,
    /// True when this request restarted the thread onto a different harness.
    pub harness_switched: bool,
    /// Present only when a new-session request named an unavailable persona
    /// and the returned session uses the resolved fallback.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub unavailable_requested_persona_id: Option<String>,
    /// Model the session's persona or bot pins for its harness. Every turn
    /// runs on it; requested models and providers are ignored.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub persona_model: Option<String>,
    /// Present only when the request set `check_sandbox` and the session's
    /// sandbox (`sandbox_id`) is one its next execution would run in: it
    /// still exists, running or paused, with the principal's capabilities.
    /// `sandbox_id` alone is the last assignment, which the next execution
    /// replaces when that sandbox is gone. A prediction; the execution's
    /// `session.sandbox_ready` event names the sandbox it ran in.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub reusable_sandbox_id: Option<String>,
}

#[derive(Clone, Debug, Serialize)]
pub struct SessionContextResponse {
    pub thread_key: ThreadKey,
    /// The chat surface the agent is operating on: `slack`, `discord`, `linear`,
    /// `github`, or `unknown` for threads that are not platform-addressable.
    pub platform: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub title: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub slack: Option<SlackThreadContext>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub discord: Option<DiscordThreadContext>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub linear: Option<LinearThreadContext>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub github: Option<GithubThreadContext>,
}

#[derive(Clone, Debug, Serialize)]
pub struct SlackThreadContext {
    pub channel_id: String,
    pub thread_ts: String,
}

#[derive(Clone, Debug, Serialize)]
pub struct DiscordThreadContext {
    pub guild_id: String,
    pub channel_id: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub thread_id: Option<String>,
}

#[derive(Clone, Debug, Serialize)]
pub struct LinearThreadContext {
    pub issue_id: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub comment_id: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub agent_session_id: Option<String>,
}

#[derive(Clone, Debug, Serialize)]
pub struct GithubThreadContext {
    pub owner: String,
    pub repo: String,
    pub number: u64,
    /// `issue` or `pr`.
    pub kind: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub review_comment_id: Option<u64>,
}

#[derive(Clone, Debug, Deserialize, Serialize)]
pub struct AppendMessagesRequest {
    pub messages: Vec<SessionMessageInput>,
    /// One live chat command. Core starts this turn only when the live
    /// message could not join a running turn. Absent for history and imports.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub start: Option<ExecuteSessionRequest>,
}

#[derive(Clone, Debug, Deserialize, Serialize)]
pub struct AppendMessagesResponse {
    pub ok: bool,
    pub message_ids: Vec<String>,
    /// The new turn when Core started one for this input.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub execution: Option<ExecuteSessionResponse>,
    /// The original placement, including a private-turn reason if the
    /// command had to start independently. Absent for passive history.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub steering: Option<SteeringOutcome>,
}

#[derive(Clone, Debug, Deserialize, Serialize)]
pub struct ExecuteSessionRequest {
    pub idempotency_key: Option<String>,
    pub metadata: Option<Value>,
    #[serde(default)]
    pub input_lines: Vec<String>,
    pub idle_timeout_ms: Option<u64>,
    pub max_duration_ms: Option<u64>,
}

#[derive(Clone, Debug, Deserialize, Serialize)]
pub struct ExecuteSessionResponse {
    pub ok: bool,
    pub execution_id: String,
    pub thread_key: ThreadKey,
    pub status: String,
    /// Model resolved by the API or brain for this execution, when known.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub model: Option<String>,
    /// Reasoning effort / thinking level resolved by the API or brain for this
    /// execution, when known.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub reasoning: Option<String>,
    /// Whether this request is the one the execution runs. False when an
    /// earlier request with the same idempotency key was accepted first: the
    /// execution then runs that request's input, not this one's.
    #[serde(default)]
    pub created: bool,
}

#[derive(Clone, Debug, Deserialize, Serialize)]
pub struct InterruptSessionExecutionRequest {
    /// Stop only this execution. Without it, stop whichever one is running.
    #[serde(default)]
    pub execution_id: Option<String>,
    pub reason: Option<String>,
    /// The chat user asking, as trusted ingress names them. Ignored from others.
    #[serde(default)]
    pub metadata: Option<Value>,
}

#[derive(Clone, Debug, Deserialize)]
pub struct AnswerUserInputRequest {
    pub execution_id: String,
    /// Required from trusted ingress. Ignored for a verified API client user.
    #[serde(default)]
    pub responder_user_id: Option<String>,
    /// Slack ingress names whoever clicked, with the same fields as a message.
    #[serde(default)]
    pub metadata: Option<Value>,
    pub answers: centaur_session_core::user_input::UserInputAnswers,
}

#[derive(Clone, Debug, Serialize)]
pub struct InterruptSessionExecutionResponse {
    pub ok: bool,
    pub interrupted: bool,
    pub execution_id: Option<String>,
    pub thread_key: ThreadKey,
}

#[derive(Clone, Debug, Deserialize)]
pub struct EventsQuery {
    pub after_event_id: Option<i64>,
    pub execution_id: Option<String>,
}

#[derive(Clone, Debug, Deserialize)]
pub struct ListWorkflowRunsQuery {
    pub limit: Option<i64>,
    pub workflow_name: Option<String>,
}

#[derive(Clone, Debug, Deserialize, Serialize)]
pub struct EmitWorkflowEventRequest {
    pub event_name: Option<String>,
    pub event_type: Option<String>,
    pub correlation_id: Option<String>,
    #[serde(default)]
    pub payload: Value,
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub enum SessionEventName {
    OutputLine,
    ExecutionStarted,
    ExecutionCompleted,
    ExecutionFailed,
    ExecutionCancelled,
    StreamError,
    Other(String),
}

impl SessionEventName {
    pub fn as_str(&self) -> &str {
        match self {
            Self::OutputLine => SESSION_OUTPUT_LINE_EVENT,
            Self::ExecutionStarted => "session.execution_started",
            Self::ExecutionCompleted => "session.execution_completed",
            Self::ExecutionFailed => "session.execution_failed",
            Self::ExecutionCancelled => "session.execution_cancelled",
            Self::StreamError => "session.stream_error",
            Self::Other(value) => value.as_str(),
        }
    }
}

impl From<String> for SessionEventName {
    fn from(value: String) -> Self {
        match value.as_str() {
            SESSION_OUTPUT_LINE_EVENT => Self::OutputLine,
            "session.execution_started" => Self::ExecutionStarted,
            "session.execution_completed" => Self::ExecutionCompleted,
            "session.execution_failed" => Self::ExecutionFailed,
            "session.execution_cancelled" => Self::ExecutionCancelled,
            "session.stream_error" => Self::StreamError,
            _ => Self::Other(value),
        }
    }
}

impl From<&str> for SessionEventName {
    fn from(value: &str) -> Self {
        Self::from(value.to_owned())
    }
}

pub struct SessionSseEvent(Event);

impl TryFrom<SessionEvent> for SessionSseEvent {
    type Error = SessionEventConversionError;

    fn try_from(event: SessionEvent) -> Result<Self, Self::Error> {
        let event_id = event.event_id;
        let event_name = SessionEventName::from(event.event_type);
        let sse = Event::default()
            .id(event_id.to_string())
            .event(event_name.as_str());

        let sse = match event_name {
            SessionEventName::OutputLine => {
                let Some(line) = event.payload.as_str() else {
                    return Err(SessionEventConversionError::OutputLinePayload { event_id });
                };
                sse.data(line)
            }
            _ => sse
                .json_data(event.payload)
                .map_err(|source| SessionEventConversionError::JsonData { event_id, source })?,
        };

        Ok(Self(sse))
    }
}

impl From<SessionSseEvent> for Event {
    fn from(value: SessionSseEvent) -> Self {
        value.0
    }
}

pub fn stream_error_sse(message: impl Into<String>) -> Event {
    Event::default()
        .event(SessionEventName::StreamError.as_str())
        .json_data(serde_json::json!({ "error": message.into() }))
        .unwrap_or_else(|_| {
            Event::default()
                .event(SessionEventName::StreamError.as_str())
                .data("{}")
        })
}

#[derive(Debug, Error)]
pub enum SessionEventConversionError {
    #[error("session.output.line event {event_id} payload must be a string")]
    OutputLinePayload { event_id: i64 },
    #[error("failed to serialize session event {event_id} payload as SSE JSON: {source}")]
    JsonData { event_id: i64, source: axum::Error },
}

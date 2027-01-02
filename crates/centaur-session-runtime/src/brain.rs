//! HTTP client for the out-of-sandbox `nanocode` brain.
//!
//! For `nanocode` sessions the brain owns turn execution and the transcript.
//! api-rs keeps identity, authorization, sessions, and durable user messages,
//! then:
//!
//! - submits one turn per user line ([`BrainClient::submit_turn`]),
//! - proxies the brain's SSE feed to clients verbatim
//!   ([`BrainClient::events_bytes`]) and parses the same feed for in-process
//!   callers ([`BrainClient::events`]),
//! - asks the brain whether a turn is running ([`BrainClient::thread_status`]),
//!   so appended messages can steer it instead of starting another turn,
//! - asks the brain to cancel a running turn ([`BrainClient::interrupt`]).
//!
//! The event framing is exactly the api-rs `/events` framing, so ingresses and
//! workflows keep their existing contract.

use std::{sync::Arc, time::Duration};

use bytes::Bytes;
use centaur_codemode_protocol::token::TurnTokenSigner;
use centaur_session_core::{
    SessionEvent, ThreadKey,
    dispatch::{DispatchRequest, Mode, Receipt},
    user_input::{SessionUserInputRequest, UserInputAnswers},
};
use eventsource_stream::{Event as SseFrame, Eventsource};
use futures_util::{StreamExt, TryStreamExt, future::ready, stream::BoxStream};
use serde::{Deserialize, Serialize};
use serde_json::Value;
use sha2::{Digest, Sha256};
use thiserror::Error;
use time::OffsetDateTime;

use crate::{SESSION_OUTPUT_LINE_EVENT, is_terminal_execution_event};

/// Timeout for control POSTs. The event stream deliberately has none: a live
/// tail can outlive any fixed timeout.
const REQUEST_TIMEOUT: Duration = Duration::from_secs(30);
const MAX_ERROR_BODY_CHARS: usize = 512;
/// Event type the brain uses for a mid-stream fault; it carries no event id.
const STREAM_ERROR_EVENT: &str = "session.stream_error";

/// Raw brain event bytes, as proxied to `GET /api/session/{k}/events`.
pub type BrainByteStream = BoxStream<'static, Result<Bytes, BrainError>>;
/// Parsed brain events, for in-process event consumers.
pub type BrainEventStream = BoxStream<'static, Result<SessionEvent, BrainError>>;

#[derive(Debug, Error)]
pub enum BrainError {
    #[error("This thread uses an older session format. Start a new thread.")]
    Retired,
    #[error("brain request failed: {0}")]
    Transport(#[from] reqwest::Error),
    #[error("{context}: brain returned {status}: {body}")]
    Status {
        context: &'static str,
        status: reqwest::StatusCode,
        body: String,
    },
    #[error("brain event stream failed: {0}")]
    Stream(String),
    #[error("brain URL is invalid: {0}")]
    InvalidUrl(String),
    #[error("failed to sign brain request token: {0}")]
    Auth(String),
}

impl BrainError {
    pub(super) fn no_running_turn(&self) -> bool {
        self.conflicts_with("no_active_execution")
    }

    pub(super) fn target_ended(&self) -> bool {
        self.conflicts_with("target_ended")
    }

    pub(super) fn private_turn(&self) -> bool {
        self.conflicts_with("private_turn")
    }

    fn conflicts_with(&self, code: &str) -> bool {
        let Self::Status {
            status: reqwest::StatusCode::CONFLICT,
            body,
            ..
        } = self
        else {
            return false;
        };
        serde_json::from_str::<Value>(body).is_ok_and(|body| body["code"] == code)
    }

    /// Whether the brain definitively rejected the request (or signing failed
    /// before anything was sent). A transport or server fault may still have
    /// landed, so callers treat only client/pre-flight errors as "the brain
    /// never saw it".
    pub fn is_rejected(&self) -> bool {
        matches!(self, Self::Auth(_) | Self::Retired)
            || matches!(self, Self::Status { status, .. } if status.is_client_error())
    }
}

/// The execution id of one `nanocode` turn is the brain's request id.
///
/// A retried execute with the same idempotency key maps to the same turn:
/// `exe_` plus the first 32 hex characters of
/// `sha256("{thread_key}\n{idempotency_key}")`.
pub fn request_id(thread_key: &ThreadKey, idempotency_key: Option<&str>) -> String {
    match idempotency_key {
        Some(key) => {
            let digest = Sha256::digest(format!("{}\n{key}", thread_key.as_str()).as_bytes());
            format!("exe_{}", &hex::encode(digest)[..32])
        }
        None => new_request_id(),
    }
}

/// Keep API client keys out of the ingress key space, so a client that reuses a
/// Slack timestamp cannot replay Slack's turn or another client's. Keys of
/// different verified people stay apart too. Every other caller's key passes
/// through unchanged.
pub(crate) fn caller_idempotency_key(
    metadata: Option<&Value>,
    idempotency_key: Option<String>,
) -> Option<String> {
    let field = |name: &str| metadata.and_then(|metadata| metadata[name].as_str());
    let Some(client) = field("api_client_id") else {
        return idempotency_key;
    };
    // Neither ID can contain a colon or a newline.
    let scope = match field("requester_principal_foreign_id") {
        Some(person) => format!("{client}:{person}"),
        None => client.to_owned(),
    };
    idempotency_key.map(|key| format!("api_client:{scope}\n{key}"))
}

/// A fresh request id for inputs without an idempotency key.
pub fn new_request_id() -> String {
    format!("exe_{}", uuid::Uuid::new_v4().simple())
}

#[derive(Clone, Debug)]
pub struct BrainClient {
    /// Control requests: bounded by [`REQUEST_TIMEOUT`].
    control: reqwest::Client,
    /// Event streams: no overall timeout, because a tail is unbounded.
    event_streams: reqwest::Client,
    base_url: String,
    signer: Arc<TurnTokenSigner>,
}

impl BrainClient {
    pub fn new(
        base_url: impl AsRef<str>,
        signer: Arc<TurnTokenSigner>,
    ) -> Result<Self, BrainError> {
        let base_url = base_url.as_ref().trim().trim_end_matches('/');
        if base_url.is_empty() {
            return Err(BrainError::InvalidUrl(
                "brain URL must not be empty".to_owned(),
            ));
        }
        if !(base_url.starts_with("http://") || base_url.starts_with("https://")) {
            return Err(BrainError::InvalidUrl(format!(
                "brain URL must start with http:// or https://: {base_url:?}"
            )));
        }
        let control = reqwest::Client::builder()
            .timeout(REQUEST_TIMEOUT)
            .build()?;
        let event_streams = reqwest::Client::builder().build()?;
        Ok(Self {
            control,
            event_streams,
            base_url: base_url.to_owned(),
            signer,
        })
    }

    pub fn base_url(&self) -> &str {
        &self.base_url
    }

    fn auth_header(&self, thread_key: &ThreadKey) -> Result<String, BrainError> {
        let now = OffsetDateTime::now_utc().unix_timestamp();
        let (token, _) = self
            .signer
            .sign_brain_request(thread_key.as_str(), now)
            .map_err(|error| BrainError::Auth(error.to_string()))?;
        Ok(format!("Bearer {token}"))
    }

    /// Submit one turn (or a steer) for a thread. Idempotent by `request_id`.
    ///
    /// `tool_token` is the turn's Code Mode token: the brain forwards it with
    /// every Code Mode call, and without one the turn has no Code Mode tools.
    /// `bot_tool_token` is an optional alternate Code Mode token minted for the
    /// named bot's own principal on 1:1 Slack DMs, so the agent can explicitly
    /// run a cell with bot credentials instead of the user's.
    /// `hands_token` is the separate credential for hand leases; it is never
    /// accepted by the Code Mode executor or tenancy proxy. `system_prompt` is
    /// the deployment's custom system prompt, if any. The thread's first turn
    /// pins it for the thread's life.
    #[allow(clippy::too_many_arguments)]
    pub async fn submit_turn(
        &self,
        thread_key: &ThreadKey,
        request_id: &str,
        input_line: Value,
        steer: bool,
        requester: Option<&str>,
        tool_token: Option<&str>,
        bot_tool_token: Option<&str>,
        hands_token: Option<&str>,
        system_prompt: Option<&str>,
        metadata: Option<&Value>,
        max_duration_ms: Option<u64>,
        traceparent: Option<&str>,
    ) -> Result<TurnSubmitted, BrainError> {
        let requester_user_id = (!steer)
            .then(|| crate::user_input::user_input_requester(metadata))
            .flatten();
        let mut request = self
            .control
            .post(self.thread_url(thread_key, "turns"))
            .header(
                reqwest::header::AUTHORIZATION,
                self.auth_header(thread_key)?,
            )
            .json(&SubmitTurn {
                request_id,
                input_line,
                steer,
                requester: if steer { requester } else { None },
                tool_token,
                bot_tool_token,
                hands_token,
                system_prompt,
                metadata,
                max_duration_ms: if steer { None } else { max_duration_ms },
                supports_user_input: requester_user_id.is_some(),
                requester_user_id,
            });
        if let Some(traceparent) = traceparent {
            request = request.header("traceparent", traceparent);
        }
        let response = request.send().await?;
        let response = ensure_success(response, "submit turn").await?;
        Ok(response.json().await?)
    }

    pub(super) async fn dispatch_modes(&self, key: &ThreadKey) -> Result<Vec<Mode>, BrainError> {
        let response = self
            .control
            .get(self.thread_url(key, "dispatch"))
            .header(reqwest::header::AUTHORIZATION, self.auth_header(key)?)
            .send()
            .await?;
        Ok(ensure_success(response, "dispatch modes")
            .await?
            .json()
            .await?)
    }

    pub(super) async fn dispatch(
        &self,
        key: &ThreadKey,
        request: &DispatchRequest,
    ) -> Result<Receipt, BrainError> {
        let response = self
            .control
            .post(self.thread_url(key, "dispatch"))
            .header(reqwest::header::AUTHORIZATION, self.auth_header(key)?)
            .json(request)
            .send()
            .await?;
        Ok(ensure_success(response, "dispatch").await?.json().await?)
    }

    async fn user_input_request<T: serde::de::DeserializeOwned>(
        &self,
        thread_key: &ThreadKey,
        request: reqwest::RequestBuilder,
    ) -> Result<T, BrainError> {
        let response = request
            .header(
                reqwest::header::AUTHORIZATION,
                self.auth_header(thread_key)?,
            )
            .send()
            .await?;
        Ok(ensure_success(response, "user input").await?.json().await?)
    }

    pub(super) async fn account_approvals(
        &self,
        key: &ThreadKey,
        viewer: &str,
        decision: Option<Value>,
        accounts: &[Value],
    ) -> Result<Value, BrainError> {
        let request = |body: Value| {
            self.control
                .post(self.thread_url(key, "account-approvals"))
                .json(&body)
        };
        let mut body = serde_json::json!({"viewer":viewer,"decision":decision});
        // Never accept a permit or account selection from a decision body. Join
        // the observed private request to the caller's live grant by binding.
        if let Some(d) = decision
            .as_ref()
            .filter(|v| matches!(v["choice"].as_str(), Some("allow" | "send")))
            && let (Some(id), Some(hash)) = (d["id"].as_str(), d["payload_hash"].as_str())
        {
            let rows: Vec<Value> = self
                .user_input_request(key, request(serde_json::json!({"viewer":viewer})))
                .await?;
            if let Some(binding) = rows
                .iter()
                .find(|row| {
                    row["approval_id"] == id
                        // An Allow may have committed before the worker received
                        // its permit. Only an unclaimed live call still has proof.
                        && matches!(row["status"].as_str(), Some("pending" | "allowed"))
                        && row["owner_principal"] == viewer
                        && row["payload_hash"] == hash
                })
                .and_then(|r| r["binding"].as_str())
                && accounts.iter().any(|account| account["binding"] == binding)
            {
                let permit = self
                    .signer
                    .sign_approval(
                        key.as_str(),
                        viewer,
                        id,
                        binding,
                        hash,
                        OffsetDateTime::now_utc().unix_timestamp(),
                    )
                    .map_err(|_| BrainError::Auth("cannot attest approval".into()))?;
                body["permit"] = Value::String(permit);
            }
        }
        let mut rows: Vec<Value> = self.user_input_request(key, request(body)).await?;
        for row in &mut rows {
            if let Some(obj) = row.as_object_mut() {
                obj.remove("binding");
                if obj.get("status").and_then(Value::as_str) != Some("pending") {
                    obj.remove("payload_hash");
                }
            }
        }
        Ok(Value::Array(rows))
    }

    /// Private continuations visible to this account owner.
    pub(super) async fn account_choices(
        &self,
        key: &ThreadKey,
        viewer: &str,
    ) -> Result<Vec<Value>, BrainError> {
        let request = self
            .control
            .post(self.thread_url(key, "account-approvals"))
            .json(&serde_json::json!({"viewer":viewer,"choices":true}));
        let mut choices: Vec<Value> = self.user_input_request(key, request).await?;
        choices.retain(|choice| choice["owner_principal"] == viewer);
        Ok(choices)
    }

    /// Attest that `owner`'s turn in this personal app chat may read Slack
    /// history through one account.
    pub(super) fn sign_read_pass(
        &self,
        key: &ThreadKey,
        owner: &str,
        binding: &str,
        until: i64,
    ) -> Result<String, BrainError> {
        self.signer
            .sign_read_pass(
                key.as_str(),
                owner,
                &uuid::Uuid::new_v4().to_string(),
                binding,
                until,
                OffsetDateTime::now_utc().unix_timestamp(),
            )
            .map_err(|_| BrainError::Auth("cannot attest read pass".into()))
    }

    pub(super) async fn list_user_input_requests(
        &self,
        key: &ThreadKey,
    ) -> Result<Vec<SessionUserInputRequest>, BrainError> {
        let body: ListUserInputResponse = self
            .user_input_request(key, self.control.get(self.thread_url(key, "user-input")))
            .await?;
        Ok(body.requests)
    }

    pub(super) async fn get_user_input_request(
        &self,
        key: &ThreadKey,
        id: &str,
    ) -> Result<SessionUserInputRequest, BrainError> {
        let url = self.thread_url(key, &format!("user-input/{}", urlencoding::encode(id)));
        self.user_input_request(key, self.control.get(url)).await
    }

    pub(super) async fn get_user_input_refresh_state(
        &self,
        key: &ThreadKey,
        id: &str,
    ) -> Result<UserInputRefreshState, BrainError> {
        let url = self.thread_url(
            key,
            &format!(
                "user-input/{}?include_turn_tokens=true",
                urlencoding::encode(id)
            ),
        );
        self.user_input_request(key, self.control.get(url)).await
    }

    #[allow(clippy::too_many_arguments)]
    pub(super) async fn answer_user_input(
        &self,
        key: &ThreadKey,
        id: &str,
        execution_id: &str,
        responder_user_id: &str,
        teammate: Option<&str>,
        verified_responder: bool,
        answers: &UserInputAnswers,
        tokens: RefreshedAnswerTokens<'_>,
    ) -> Result<SessionUserInputRequest, BrainError> {
        let url = self.thread_url(
            key,
            &format!("user-input/{}/answers", urlencoding::encode(id)),
        );
        let request = self.control.post(url).json(&AnswerUserInputBody {
            execution_id,
            responder_user_id,
            teammate,
            verified_responder,
            answers,
            tool_token: tokens.tool_token,
            bot_tool_token: tokens.bot_tool_token,
            hands_token: tokens.hands_token,
        });
        self.user_input_request(key, request).await
    }

    /// The thread's unfinished turns, from the brain's durable log.
    pub async fn thread_status(&self, thread_key: &ThreadKey) -> Result<ThreadStatus, BrainError> {
        self.status_for_input(thread_key, None).await
    }

    pub(crate) async fn status_for_input(
        &self,
        thread_key: &ThreadKey,
        input: Option<&str>,
    ) -> Result<ThreadStatus, BrainError> {
        let mut url = self.thread_root_url(thread_key);
        if let Some(id) = input {
            url.push_str("?input=");
            url.push_str(&urlencoding::encode(id));
        }
        let response = self
            .control
            .get(url)
            .header(
                reqwest::header::AUTHORIZATION,
                self.auth_header(thread_key)?,
            )
            .send()
            .await?;
        let response = ensure_success(response, "thread status").await?;
        Ok(response.json().await?)
    }

    /// Cancel the thread's running turn, if any. With `execution_id`, only if
    /// it is that turn.
    pub async fn interrupt(
        &self,
        thread_key: &ThreadKey,
        execution_id: Option<&str>,
        reason: &str,
        api_client_id: Option<&str>,
        requester: Option<&str>,
    ) -> Result<TurnInterrupt, BrainError> {
        let response = self
            .control
            .post(self.thread_url(thread_key, "interrupt"))
            .header(
                reqwest::header::AUTHORIZATION,
                self.auth_header(thread_key)?,
            )
            .json(&InterruptTurn {
                execution_id,
                reason,
                api_client_id,
                requester,
            })
            .send()
            .await?;
        let response = ensure_success(response, "interrupt turn").await?;
        Ok(response.json().await?)
    }

    /// Open the thread's event stream and return its raw body bytes.
    pub async fn events_bytes(
        &self,
        thread_key: &ThreadKey,
        after_event_id: i64,
        execution_id: Option<&str>,
    ) -> Result<BrainByteStream, BrainError> {
        let response = self
            .open_events(thread_key, after_event_id, execution_id)
            .await?;
        Ok(response
            .bytes_stream()
            .map_err(BrainError::Transport)
            .boxed())
    }

    /// Open the thread's event stream and parse it into [`SessionEvent`]s.
    ///
    /// With an `execution_id` filter the stream ends after that execution's
    /// terminal event, exactly like an execution-scoped api-rs stream.
    pub async fn events(
        &self,
        thread_key: &ThreadKey,
        after_event_id: i64,
        execution_id: Option<&str>,
    ) -> Result<BrainEventStream, BrainError> {
        let bytes = self
            .events_bytes(thread_key, after_event_id, execution_id)
            .await?;
        Ok(parse_events(
            bytes,
            thread_key.clone(),
            execution_id.map(ToOwned::to_owned),
        ))
    }

    async fn open_events(
        &self,
        thread_key: &ThreadKey,
        after_event_id: i64,
        execution_id: Option<&str>,
    ) -> Result<reqwest::Response, BrainError> {
        let mut url = format!(
            "{}?after_event_id={after_event_id}",
            self.thread_url(thread_key, "events")
        );
        if let Some(execution_id) = execution_id {
            url.push_str("&execution_id=");
            url.push_str(&urlencoding::encode(execution_id));
        }
        let response = self
            .event_streams
            .get(url)
            .header(reqwest::header::ACCEPT, "text/event-stream")
            .header(
                reqwest::header::AUTHORIZATION,
                self.auth_header(thread_key)?,
            )
            .send()
            .await?;
        ensure_success(response, "open event stream").await
    }

    fn thread_root_url(&self, thread_key: &ThreadKey) -> String {
        format!(
            "{}/v1/threads/{}",
            self.base_url,
            urlencoding::encode(thread_key.as_str())
        )
    }

    fn thread_url(&self, thread_key: &ThreadKey, suffix: &str) -> String {
        format!("{}/{suffix}", self.thread_root_url(thread_key))
    }
}

#[derive(Debug, Clone, Deserialize)]
struct ListUserInputResponse {
    requests: Vec<SessionUserInputRequest>,
}

#[derive(Debug, Clone, Deserialize)]
pub(super) struct TurnTokenContext {
    pub tool_policy: Option<centaur_codemode_protocol::token::ToolPolicy>,
    pub bot_tool_policy: Option<centaur_codemode_protocol::token::ToolPolicy>,
    #[serde(default)]
    pub has_tool_token: bool,
    #[serde(default)]
    pub requester: Option<String>,
    #[serde(default)]
    pub has_bot_tool_token: bool,
    #[serde(default)]
    pub has_hands_token: bool,
}

#[derive(Debug, Clone, Deserialize)]
pub(super) struct UserInputRefreshState {
    #[serde(flatten)]
    pub request: SessionUserInputRequest,
    #[serde(default)]
    pub turn_token_context: Option<TurnTokenContext>,
}

#[derive(Debug, Clone, Default)]
pub(super) struct RefreshedAnswerTokens<'a> {
    pub tool_token: Option<&'a str>,
    pub bot_tool_token: Option<&'a str>,
    pub hands_token: Option<&'a str>,
}

#[derive(Debug, Clone, Serialize)]
struct AnswerUserInputBody<'a> {
    execution_id: &'a str,
    responder_user_id: &'a str,
    #[serde(skip_serializing_if = "Option::is_none")]
    teammate: Option<&'a str>,
    verified_responder: bool,
    answers: &'a UserInputAnswers,
    #[serde(skip_serializing_if = "Option::is_none")]
    tool_token: Option<&'a str>,
    #[serde(skip_serializing_if = "Option::is_none")]
    bot_tool_token: Option<&'a str>,
    #[serde(skip_serializing_if = "Option::is_none")]
    hands_token: Option<&'a str>,
}

#[derive(Debug, Clone, Serialize)]
struct SubmitTurn<'a> {
    request_id: &'a str,
    supports_user_input: bool,
    #[serde(skip_serializing_if = "Option::is_none")]
    requester_user_id: Option<&'a str>,
    input_line: Value,
    steer: bool,
    #[serde(skip_serializing_if = "Option::is_none")]
    requester: Option<&'a str>,
    /// The turn's Code Mode token, minted by api-rs for the session's
    /// principal; absent when the turn gets no Code Mode tools.
    #[serde(skip_serializing_if = "Option::is_none")]
    tool_token: Option<&'a str>,
    /// Optional alternate Code Mode token minted for a named bot's own
    /// principal on 1:1 Slack DMs.
    #[serde(skip_serializing_if = "Option::is_none")]
    bot_tool_token: Option<&'a str>,
    /// The turn's hands token, with the same grant as `tool_token` but the
    /// `centaur-hands` audience. Absent when hands are disabled.
    #[serde(skip_serializing_if = "Option::is_none")]
    hands_token: Option<&'a str>,
    #[serde(skip_serializing_if = "Option::is_none")]
    max_duration_ms: Option<u64>,
    /// The deployment's custom system prompt; absent when there is none. The
    /// brain applies the one the thread's first turn brought.
    #[serde(skip_serializing_if = "Option::is_none")]
    system_prompt: Option<&'a str>,
    /// Caller-supplied execution metadata (actor, source, platform, etc.) for
    /// telemetry attribution.
    #[serde(skip_serializing_if = "Option::is_none")]
    metadata: Option<&'a Value>,
}

/// Where `nanocode` turns get the deployment's custom system prompt (and any
/// bot-specific prompt, pinned model, and pinned thinking level for named Slack
/// bots).
#[async_trait::async_trait]
pub trait SystemPromptSource: Send + Sync {
    /// The custom system prompt, or `None` when none is set.
    async fn system_prompt(&self) -> Result<Option<String>, String>;

    /// Optional bot-specific runtime config (prompt, pinned model, pinned
    /// thinking level) for named Slack bots.
    async fn bot_config(&self, _bot_slug: &str) -> Result<Option<BotBrainConfig>, String> {
        Ok(None)
    }

    /// Optional default bot runtime config attached to a principal (by
    /// `prn_...` OID or `foreign_id`) for `nanocode` sessions.
    async fn principal_default_bot_config(
        &self,
        _principal_id: &str,
    ) -> Result<Option<BotBrainConfig>, String> {
        Ok(None)
    }

    /// The Console skills listed in agents' system prompts that
    /// `principal_id` may read, composed before the deployment prompt.
    async fn prompt_skills(&self, _principal_id: &str) -> Result<Vec<PromptSkill>, String> {
        Ok(Vec::new())
    }

    /// Optional LLM-classified model routing rules for new `nanocode` threads.
    async fn model_routing(&self) -> Result<Option<ModelRoutingConfig>, String> {
        Ok(None)
    }
}

/// Custom LLM-classified model routing rules for new `nanocode` threads.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct ModelRoutingConfig {
    pub enabled: bool,
    pub classifier_model: Option<String>,
    pub routes: Vec<ModelRoute>,
}

/// One target route evaluated by the OpenAI Decisions classifier.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ModelRoute {
    pub name: String,
    pub description: String,
    pub model: String,
    pub thinking_level: Option<String>,
}

/// Runtime overrides configured for a named Slack bot in Console.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct BotBrainConfig {
    /// The bot's own principal OID (`prn_...`), layered as a fallback below the
    /// user's `user` principal on named-bot DM turns.
    pub principal_id: Option<String>,
    pub system_prompt: Option<String>,
    pub model: Option<String>,
    pub thinking_level: Option<String>,
}

/// A Console skill listed in a `nanocode` thread's system prompt.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct PromptSkill {
    pub name: String,
    pub description: String,
}

#[derive(Debug, Clone, Deserialize, Serialize)]
struct InterruptTurn<'a> {
    #[serde(skip_serializing_if = "Option::is_none")]
    execution_id: Option<&'a str>,
    #[serde(skip_serializing_if = "Option::is_none")]
    api_client_id: Option<&'a str>,
    #[serde(skip_serializing_if = "Option::is_none")]
    requester: Option<&'a str>,
    reason: &'a str,
}

#[derive(Clone, Debug, Deserialize, Eq, PartialEq, Serialize)]
pub struct TurnSubmitted {
    pub request_id: String,
    pub status: String,
    #[serde(default)]
    pub created: bool,
    #[serde(default)]
    pub steered: bool,
    #[serde(default)]
    pub model: Option<String>,
    #[serde(default)]
    pub reasoning: Option<String>,
}

/// A thread's unfinished turns: one running turn, if any, and its queue.
#[derive(Clone, Debug, Default, Deserialize, Eq, PartialEq, Serialize)]
pub struct ThreadStatus {
    #[serde(default, skip_serializing)]
    pub receipt: Option<centaur_session_core::InputReceipt>,
    #[serde(default)]
    pub running: Option<String>,
    /// The live human on this execution. Never forward it in a session read.
    #[serde(default, skip_serializing)]
    pub speaker: Option<String>,
    /// Original Slack ingress, for Console to compare to the current speaker.
    #[serde(default, skip_serializing)]
    pub slack_caller: Option<centaur_session_core::TurnCaller>,
    #[serde(default)]
    pub queued: Vec<String>,
    /// Whether an API client, not Slack ingress, submitted the running turn.
    #[serde(default)]
    pub started_by_api_client: bool,
}

#[derive(Clone, Debug, Deserialize, Eq, PartialEq, Serialize)]
pub struct TurnInterrupt {
    pub interrupted: bool,
    #[serde(default)]
    pub request_id: Option<String>,
}

/// Parse the brain's SSE bytes into `SessionEvent`s.
fn parse_events(
    bytes: BrainByteStream,
    thread_key: ThreadKey,
    execution_id: Option<String>,
) -> BrainEventStream {
    let terminal_ends_stream = execution_id.is_some();
    let filter = execution_id;
    let frames = bytes
        .eventsource()
        // Replay completion is a per-connection control frame, not part of
        // the durable event sequence consumed by workflows.
        .filter(|frame| ready(!matches!(frame, Ok(f) if f.event == "session.replay_complete")))
        .map(|frame| frame.map_err(|error| BrainError::Stream(error.to_string())));
    let events = frames.map(move |frame| {
        let frame = frame?;
        parse_frame(&frame, &thread_key, filter.as_deref())
    });
    Box::pin(events.scan(false, move |done, item| {
        if *done {
            return ready(None);
        }
        match item {
            Ok((event, terminal)) => {
                if terminal && terminal_ends_stream {
                    *done = true;
                }
                ready(Some(Ok(event)))
            }
            Err(error) => {
                *done = true;
                ready(Some(Err(error)))
            }
        }
    }))
}

fn parse_frame(
    frame: &SseFrame,
    thread_key: &ThreadKey,
    execution_id: Option<&str>,
) -> Result<(SessionEvent, bool), BrainError> {
    let event_type = if frame.event.is_empty() {
        "message".to_owned()
    } else {
        frame.event.clone()
    };
    let payload = parse_payload(&event_type, &frame.data);
    if event_type == STREAM_ERROR_EVENT {
        return Err(BrainError::Stream(stream_error_text(&payload)));
    }
    let event_id =
        frame.id.trim().parse::<i64>().map_err(|_| {
            BrainError::Stream(format!("brain event {event_type} carries no event id"))
        })?;
    let event_execution_id = payload
        .get("execution_id")
        .and_then(Value::as_str)
        .map(ToOwned::to_owned)
        .or_else(|| execution_id.map(ToOwned::to_owned));
    let terminal = is_terminal_execution_event(&event_type);
    Ok((
        SessionEvent {
            event_id,
            thread_key: thread_key.clone(),
            execution_id: event_execution_id,
            event_type,
            payload,
            created_at: OffsetDateTime::now_utc(),
        },
        terminal,
    ))
}

/// `session.output.line` carries one raw harness line; every other event type
/// carries one-line JSON.
fn parse_payload(event_type: &str, data: &str) -> Value {
    if event_type == SESSION_OUTPUT_LINE_EVENT {
        return Value::String(data.to_owned());
    }
    serde_json::from_str(data).unwrap_or_else(|_| Value::String(data.to_owned()))
}

fn stream_error_text(payload: &Value) -> String {
    payload
        .get("error")
        .and_then(Value::as_str)
        .or_else(|| payload.get("message").and_then(Value::as_str))
        .or_else(|| payload.as_str())
        .map(str::to_owned)
        .unwrap_or_else(|| "brain event stream failed".to_owned())
}

async fn ensure_success(
    response: reqwest::Response,
    context: &'static str,
) -> Result<reqwest::Response, BrainError> {
    let status = response.status();
    if status.is_success() {
        return Ok(response);
    }
    let mut body = response.text().await.unwrap_or_default();
    body = body.trim().to_owned();
    if body.chars().count() > MAX_ERROR_BODY_CHARS {
        body = body.chars().take(MAX_ERROR_BODY_CHARS).collect();
    }
    let error = BrainError::Status {
        context,
        status,
        body,
    };
    Err(if error.conflicts_with("session_retired") {
        BrainError::Retired
    } else {
        error
    })
}

#[cfg(test)]
mod tests {
    use centaur_session_core::ThreadKey;
    use serde_json::json;

    use super::*;
    use crate::fake_brain::{FakeBrain, frame};

    fn thread_key() -> ThreadKey {
        ThreadKey::try_from("slack:C123:1712345678.000100".to_owned()).unwrap()
    }

    fn test_signer() -> Arc<TurnTokenSigner> {
        let (private, _) = centaur_codemode_protocol::token::testing::pair();
        Arc::new(TurnTokenSigner::from_pem(private.as_bytes()).unwrap())
    }

    #[test]
    fn request_ids_are_stable_for_an_idempotency_key() {
        let thread_key = thread_key();
        let first = request_id(&thread_key, Some("1712345678.000100"));
        assert_eq!(
            first,
            request_id(&thread_key, Some("1712345678.000100")),
            "a retried execute must map to the same turn"
        );
        // Pinned: Slack redeliveries and stored turns depend on these bytes.
        let slack = ThreadKey::try_from("slack:T123:C456:1773364194.179929".to_owned()).unwrap();
        assert_eq!(
            request_id(&slack, Some("1773364194.179929")),
            "exe_3c6c4e7c5773a68d944b04366644552f"
        );
        assert!(first.starts_with("exe_"));
        assert_eq!(first.len(), 4 + 32);
        assert!(first[4..].chars().all(|ch| ch.is_ascii_hexdigit()));
        // The thread key is part of the digest, so the same message id in two
        // threads is two different turns.
        let other = ThreadKey::try_from("slack:C123:1712345678.000200".to_owned()).unwrap();
        assert_ne!(first, request_id(&other, Some("1712345678.000100")));
        // No key: a fresh uuid each time.
        let generated = request_id(&thread_key, None);
        assert!(generated.starts_with("exe_"));
        assert_eq!(generated.len(), 4 + 32);
        assert_ne!(generated, request_id(&thread_key, None));
    }

    #[test]
    fn idempotency_keys_are_scoped_to_the_client_and_the_person() {
        let key = |metadata: Value| caller_idempotency_key(Some(&metadata), Some("k".to_owned()));
        let person =
            |id: &str| json!({"api_client_id":"acl_a","requester_principal_foreign_id":id});
        // Only an API client changes the key.
        let console = json!({"requester_principal_foreign_id":"prn_ada"});
        assert_eq!(key(console).as_deref(), Some("k"));
        let ada = key(person("prn_ada"));
        assert_eq!(ada, key(person("prn_ada")));
        assert_ne!(ada, key(person("prn_grace")));
        assert_ne!(ada, key(json!({"api_client_id":"acl_a"})));
    }

    #[test]
    fn thread_urls_percent_encode_the_thread_key() {
        let client = BrainClient::new("http://brain.example:8790/", test_signer()).unwrap();
        assert_eq!(client.base_url(), "http://brain.example:8790");
        assert_eq!(
            client.thread_url(&thread_key(), "turns"),
            "http://brain.example:8790/v1/threads/slack%3AC123%3A1712345678.000100/turns"
        );
        assert_eq!(
            client.thread_root_url(&thread_key()),
            "http://brain.example:8790/v1/threads/slack%3AC123%3A1712345678.000100"
        );
    }

    #[tokio::test]
    async fn repeat_allow_rechecks_the_live_binding_before_attesting() {
        use axum::{Json, Router, routing::post};
        let (issued, mut observed) = tokio::sync::mpsc::unbounded_channel();
        let key = ThreadKey::try_from("api:client:s:room".to_owned()).unwrap();
        let proof = json!({"approval_id":"id", "status":"allowed","owner_principal":"prn_a",
            "binding":"matching","payload_hash":"original"});
        let route = post(move |Json(body): Json<Value>| {
            let row = proof.clone();
            let issued = issued.clone();
            async move {
                if body["decision"].is_object() {
                    issued.send(body["permit"].is_string()).unwrap();
                }
                Json(vec![row])
            }
        });
        let app = Router::new().route("/v1/threads/{key}/account-approvals", route);
        let socket = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let client = BrainClient::new(
            format!("http://{}", socket.local_addr().unwrap()),
            test_signer(),
        )
        .unwrap();
        tokio::spawn(async move { axum::serve(socket, app).await.unwrap() });
        for choice in ["allow", "send"] {
            for (owner, hash, binding, expected) in [
                ("prn_a", "original", "matching", true),
                ("prn_a", "edited", "matching", false),
                ("prn_b", "original", "matching", false),
                ("prn_a", "original", "replaced", false),
            ] {
                let decision = json!({"id":"id","choice":choice,"payload_hash":hash});
                let rows = client
                    .account_approvals(&key, owner, Some(decision), &[json!({"binding":binding})])
                    .await
                    .unwrap();
                assert_eq!(observed.try_recv().unwrap(), expected);
                assert!(rows[0].get("payload_hash").is_none() && rows[0].get("binding").is_none());
            }
        }
    }

    #[tokio::test]
    async fn thread_status_maps_the_brain_response() {
        let brain = FakeBrain::start().await;
        brain.set_thread_status(json!({
            "running": "exe_running",
            "queued": ["exe_queued_a", "exe_queued_b"],
            "started_by_api_client": true,
        }));
        let client = BrainClient::new(brain.url(), brain.signer()).unwrap();

        let status = client.thread_status(&thread_key()).await.unwrap();
        assert_eq!(
            status,
            ThreadStatus {
                receipt: None,
                running: Some("exe_running".to_owned()),
                speaker: None,
                slack_caller: None,
                queued: vec!["exe_queued_a".to_owned(), "exe_queued_b".to_owned()],
                started_by_api_client: true,
            }
        );

        brain.set_thread_status(json!({
            "running":"exe_room", "speaker":"prn_ada",
            "slack_caller":{"Slack":{"team":"T1","user":"U1"}}
        }));
        let room = client.thread_status(&thread_key()).await.unwrap();
        assert!(room.slack_caller.is_some());
        let public = serde_json::to_value(room).unwrap();
        assert!(public.get("speaker").is_none());
        assert!(public.get("slack_caller").is_none());

        // An idle thread has no running turn and no queue.
        brain.set_thread_status(json!({"running": null, "queued": []}));
        let idle = client.thread_status(&thread_key()).await.unwrap();
        assert_eq!(idle, ThreadStatus::default());

        let requests = brain.recorded_status_requests();
        assert_eq!(requests.len(), 3); // API client, Slack and idle
        assert_eq!(requests[0].thread_key, thread_key().as_str());
    }

    #[test]
    fn invalid_brain_urls_are_rejected() {
        let signer = test_signer();
        assert!(matches!(
            BrainClient::new("  ", Arc::clone(&signer)),
            Err(BrainError::InvalidUrl(_))
        ));
        assert!(matches!(
            BrainClient::new("centaur-brain:8790", signer),
            Err(BrainError::InvalidUrl(_))
        ));
    }

    #[tokio::test]
    async fn submit_turn_posts_one_blocks_line() {
        let brain = FakeBrain::start().await;
        let client = BrainClient::new(brain.url(), brain.signer()).unwrap();
        let line = json!({
            "type": "user",
            "thread_key": thread_key().as_str(),
            "message": { "role": "user", "content": [{ "type": "text", "text": "hi" }] },
        });

        let submitted = client
            .submit_turn(
                &thread_key(),
                "exe_abc",
                line.clone(),
                false,
                None,
                None,
                None,
                None,
                None,
                None,
                None,
                None,
            )
            .await
            .unwrap();
        assert_eq!(
            submitted,
            TurnSubmitted {
                request_id: "exe_abc".to_owned(),
                status: "queued".to_owned(),
                created: true,
                steered: false,
                model: None,
                reasoning: None,
            }
        );

        // Resubmitting the same request id is an idempotent replay.
        let replay = client
            .submit_turn(
                &thread_key(),
                "exe_abc",
                line,
                false,
                None,
                Some("token"),
                Some("bot-token"),
                None,
                Some("Answer in French."),
                Some(&json!({"supports_user_input": true, "user_id": "U1"})),
                Some(45_000),
                None,
            )
            .await
            .unwrap();
        assert!(!replay.created);

        let turns = brain.recorded_turns();
        assert_eq!(turns.len(), 2);
        assert_eq!(turns[0].thread_key, thread_key().as_str());
        assert_eq!(turns[0].body["request_id"], "exe_abc");
        assert_eq!(turns[0].body["steer"], false);
        // No token is sent as no field, not as null.
        assert!(turns[0].body.get("tool_token").is_none());
        assert!(turns[0].body.get("bot_tool_token").is_none());
        assert!(turns[0].body.get("max_duration_ms").is_none());
        assert_eq!(turns[1].body["tool_token"], "token");
        assert_eq!(turns[1].body["bot_tool_token"], "bot-token");
        assert_eq!(turns[1].body["max_duration_ms"], 45_000);
        assert_eq!(turns[0].body["supports_user_input"], false);
        assert!(turns[0].body.get("requester_user_id").is_none());
        assert_eq!(turns[1].body["supports_user_input"], true);
        assert_eq!(turns[1].body["requester_user_id"], "U1");
        // No system prompt is no field.
        assert!(turns[0].body.get("system_prompt").is_none());
        assert_eq!(turns[1].body["system_prompt"], "Answer in French.");
        assert_eq!(turns[0].body["input_line"]["type"], "user");
        assert_eq!(
            turns[0].body["input_line"]["message"]["content"][0]["text"],
            "hi"
        );
    }

    #[tokio::test]
    async fn submit_turn_reports_brain_rejections() {
        let brain = FakeBrain::start().await;
        brain.reject_turns(409, "request id already used");
        let client = BrainClient::new(brain.url(), brain.signer()).unwrap();

        let submit = async || {
            client
                .submit_turn(
                    &thread_key(),
                    "exe_abc",
                    json!({"type": "user"}),
                    false,
                    None,
                    None,
                    None,
                    None,
                    None,
                    None,
                    None,
                    None,
                )
                .await
                .unwrap_err()
        };
        let error = submit().await;
        assert!(error.is_rejected(), "{error}");
        assert!(error.to_string().contains("request id already used"));

        brain.reject_turns(
            409,
            r#"{"code":"session_retired","error":"wording can change"}"#,
        );
        assert!(matches!(submit().await, BrainError::Retired));
    }

    #[tokio::test]
    async fn interrupt_maps_the_brain_response() {
        let brain = FakeBrain::start().await;
        brain.set_interrupt_response(json!({
            "interrupted": true,
            "request_id": "exe_running",
        }));
        let client = BrainClient::new(brain.url(), brain.signer()).unwrap();

        let interrupted = client
            .interrupt(&thread_key(), Some("exe_running"), "stop", None, None)
            .await
            .unwrap();
        assert_eq!(
            interrupted,
            TurnInterrupt {
                interrupted: true,
                request_id: Some("exe_running".to_owned()),
            }
        );

        let interrupts = brain.recorded_interrupts();
        assert_eq!(interrupts.len(), 1);
        assert_eq!(interrupts[0].thread_key, thread_key().as_str());
        assert_eq!(interrupts[0].body["execution_id"], "exe_running");
        assert_eq!(interrupts[0].body["reason"], "stop");
    }

    #[tokio::test]
    async fn parsed_events_keep_ids_payloads_and_execution_association() {
        // Brain event ids are `session_log_seq * 64 + k`, so they are large and
        // sparse; nothing may assume they start at 1 or are dense.
        let base: i64 = 1_048_704;
        let brain = FakeBrain::start().await;
        brain.set_event_frames(vec![
            "event: session.replay_complete\ndata: {}\n\n".to_owned(),
            frame(
                base - 64,
                "session.user_message",
                json!({
                    "execution_id":"exe_running", "text":"hello", "steered":false
                }),
            ),
            frame(
                base,
                "session.execution_started",
                json!({
                    "execution_id": "exe_running",
                    "thread_key": thread_key().as_str(),
                }),
            ),
            frame(
                base + 1,
                "session.output.line",
                json!({"method": "item/agentMessage/delta", "params": {"delta": "hi"}}),
            ),
            frame(
                base + 64,
                "session.execution_completed",
                json!({
                    "execution_id": "exe_running",
                    "thread_key": thread_key().as_str(),
                    "completion_reason": "turn_completed",
                    "result_text": "hi",
                }),
            ),
        ]);
        let client = BrainClient::new(brain.url(), brain.signer()).unwrap();

        // Execution-scoped: ends after the terminal event.
        let events = client
            .events(&thread_key(), 0, Some("exe_running"))
            .await
            .unwrap()
            .collect::<Vec<_>>()
            .await;
        let events = events.into_iter().map(Result::unwrap).collect::<Vec<_>>();
        assert_eq!(events.len(), 4);
        assert_eq!(events[0].event_type, "session.user_message");
        assert_eq!(events[0].payload["text"], "hello");
        assert_eq!(events[0].execution_id.as_deref(), Some("exe_running"));
        let events = &events[1..];
        assert_eq!(
            events
                .iter()
                .map(|event| event.event_id)
                .collect::<Vec<_>>(),
            vec![base, base + 1, base + 64]
        );
        assert_eq!(events[0].event_type, "session.execution_started");
        // Output lines are string payloads on the in-process stream too.
        assert_eq!(events[1].event_type, SESSION_OUTPUT_LINE_EVENT);
        assert_eq!(
            events[1].payload.as_str(),
            Some(r#"{"method":"item/agentMessage/delta","params":{"delta":"hi"}}"#)
        );
        assert!(
            events
                .iter()
                .all(|event| event.execution_id.as_deref() == Some("exe_running"))
        );
        assert_eq!(events[2].payload["result_text"], "hi");

        // Session-scoped: the brain decides when the stream ends, so the
        // terminal event does not stop us early.
        let session_scoped = client
            .events(&thread_key(), 0, None)
            .await
            .unwrap()
            .collect::<Vec<_>>()
            .await;
        assert_eq!(session_scoped.len(), 4);

        let requests = brain.recorded_event_requests();
        assert_eq!(requests[0].thread_key, thread_key().as_str());
        assert!(requests[0].query.contains("after_event_id=0"));
        assert!(requests[0].query.contains("execution_id=exe_running"));
        assert!(!requests[1].query.contains("execution_id="));
    }

    #[tokio::test]
    async fn stream_error_frames_fail_the_parsed_stream() {
        let brain = FakeBrain::start().await;
        brain.set_event_frames(vec![format!(
            "event: {STREAM_ERROR_EVENT}\ndata: {{\"error\":\"upstream died\"}}\n\n"
        )]);
        let client = BrainClient::new(brain.url(), brain.signer()).unwrap();

        let events = client
            .events(&thread_key(), 0, None)
            .await
            .unwrap()
            .collect::<Vec<_>>()
            .await;
        assert_eq!(events.len(), 1);
        assert!(
            events[0]
                .as_ref()
                .unwrap_err()
                .to_string()
                .contains("upstream died")
        );
    }

    #[tokio::test]
    async fn event_bytes_are_proxied_verbatim() {
        let brain = FakeBrain::start().await;
        let frames = vec![
            frame(
                1_048_704,
                "session.execution_started",
                json!({"execution_id": "exe_a"}),
            ),
            frame(
                1_048_705,
                "session.output.line",
                json!({"method": "turn/started"}),
            ),
        ];
        brain.set_event_frames(frames.clone());
        let client = BrainClient::new(brain.url(), brain.signer()).unwrap();

        let bytes = client
            .events_bytes(&thread_key(), 7, Some("exe_a"))
            .await
            .unwrap()
            .collect::<Vec<_>>()
            .await
            .into_iter()
            .map(Result::unwrap)
            .fold(Vec::new(), |mut all, chunk| {
                all.extend_from_slice(&chunk);
                all
            });
        assert_eq!(String::from_utf8(bytes).unwrap(), frames.concat());
    }

    #[tokio::test]
    async fn wrong_signer_is_rejected_with_unauthorized() {
        let brain = FakeBrain::start().await;
        let client = BrainClient::new(brain.url(), test_signer()).unwrap();

        let err = client.thread_status(&thread_key()).await.unwrap_err();
        assert!(matches!(
            err,
            BrainError::Status {
                status: reqwest::StatusCode::UNAUTHORIZED,
                ..
            }
        ));
    }

    #[test]
    fn sign_read_pass_requires_personal_app_chat_and_rejects_legacy_passes() {
        let signer = test_signer();
        let verifier = signer.verifier_for(centaur_codemode_protocol::token::AUDIENCE);
        let client = BrainClient::new("http://brain.example:8790/", signer.clone()).unwrap();
        let binding = "a".repeat(64);
        let now = OffsetDateTime::now_utc().unix_timestamp();

        let personal = ThreadKey::parse("api:acl_a:p:chat").unwrap();
        let token = client
            .sign_read_pass(&personal, "prn_ada", &binding, now + 600)
            .unwrap();
        let pass = verifier.verify_read_pass(&token).unwrap();
        assert_eq!(pass.thread_key, "api:acl_a:p:chat");
        assert_eq!(pass.owner, "prn_ada");

        for disallowed in [
            "api:acl_a:s:chat",
            "api:acl_a:case:chat:inq_1",
            "slack:D123:1.2",
            "slack:C123:1.2",
            "wf:acl_a:p:chat",
        ] {
            let key = ThreadKey::parse(disallowed).unwrap();
            assert!(
                matches!(
                    client.sign_read_pass(&key, "prn_ada", &binding, now + 600),
                    Err(BrainError::Auth(_))
                ),
                "{disallowed}"
            );
        }

        // Pre-cutover shared-chat and single-channel passes fail verification.
        for (thread, channel) in [
            ("api:acl_a:s:chat", Some("partner-x")),
            ("api:acl_a:s:chat", None),
            ("api:acl_a:p:chat", Some("partner-x")),
            ("slack:D123:1.2", None),
        ] {
            let historic = signer
                .sign_legacy_read_pass(
                    thread,
                    "prn_ada",
                    "historic",
                    &binding,
                    channel,
                    now + 600,
                    now,
                )
                .unwrap();
            assert!(
                verifier.verify_read_pass(&historic).is_err(),
                "{thread} {channel:?}"
            );
        }
    }
}

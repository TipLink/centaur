//! The Code Mode tools of a nanocode turn: `centaur_catalog_search`,
//! `centaur_catalog_load`, and `centaur_execute` all call the executor (RFC
//! 0006). Each call carries the thread's current turn token and nothing else:
//! the executor verifies it, and presents it to the tenant's iron-proxy for the
//! connectors' upstream credentials. The brain never sees a credential.
//!
//! The tools run on nanocode's executor, which is not tokio, while reqwest and
//! sqlx need a tokio reactor. Each call therefore runs as a task on the brain's
//! tokio runtime, and the tool awaits its join handle, which any executor can
//! poll. Dropping the tool's future (a cancelled turn) aborts the task.

use std::{
    collections::HashMap,
    future::Future,
    pin::Pin,
    sync::{Arc, Mutex},
    task::{Context, Poll},
    time::Duration,
};

use centaur_codemode_protocol::{
    EXECUTOR_URL_ENV, TOKEN_PUBLIC_KEY_ENV,
    token::{HANDS_AUDIENCE, TurnTokenVerifier},
    tools::{self, Rendered, ToolSpec},
    wire::{
        AMBIENT_PATH, AmbientResponse, AttachSpec, AttachedFile, EXEC_PATH, EXEC_V2_PATH,
        ExecRequest, HandTarget, IMAGE_EXEC_PATH, ImageCell, LOAD_PATH, LoadRequest, SEARCH_PATH,
        SearchRequest,
    },
};
use nanocode::{
    durability::Sql,
    session_host::{SessionLog, TurnState},
    tool_contract::{Tool, ToolContext, ToolDefinition, ToolInput, ToolOutput, ToolResult},
    turnlog::{EffectClass, Effects},
};
use reqwest::StatusCode;
use serde::{Deserialize, Serialize};
use serde_json::Value;
use tracing::{info, warn};

use crate::http::{self, Reply};

/// Search and load answer from the executor's catalog.
const CATALOG_TIMEOUT: Duration = Duration::from_secs(20);
/// Best-effort Turn-1 ambient catalog fetch; bounded short so rolling deploys
/// or unreachable executors never stall turn startup.
const AMBIENT_TIMEOUT: Duration = Duration::from_secs(3);
/// A cell runs for at most 10 min, and may queue briefly behind others for a slot.
const EXEC_TIMEOUT: Duration = Duration::from_secs(12 * 60);
use centaur_codemode_protocol::wire::MAX_RESPONSE_BYTES;
const SERVICE: http::Service = http::Service {
    name: "Code Mode",
    max_response_bytes: MAX_RESPONSE_BYTES,
    too_large: "Code Mode's answer is larger than 24 MiB; return less data from the cell.",
};

pub const UNAVAILABLE: &str = "Code Mode is not available for this conversation.";
pub const BOT_CREDENTIALS_UNAVAILABLE: &str =
    "Bot credentials are not available for this conversation.";
pub const EXPIRED: &str = "This turn's Code Mode access expired, so the tool was not run. \
     Access is renewed with the next message in this conversation.";
pub const BUSY: &str = "Code Mode is busy; retry in a few seconds.";

type Error = Box<dyn std::error::Error + Send + Sync>;

/// Where the Code Mode executor is.
#[derive(Clone, Debug)]
pub struct Endpoints {
    pub executor_url: String,
}

/// The brain's Code Mode configuration, from its environment. Code Mode is
/// required: without it a brain turn has no tools at all.
pub struct Setup {
    /// Verifies the turn tokens api-rs submits.
    pub verifier: TurnTokenVerifier,
    /// Verifies the hands tokens api-rs submits.
    pub hands_verifier: TurnTokenVerifier,
    pub endpoints: Endpoints,
}

impl Setup {
    pub fn from_env() -> Result<Self, Error> {
        Self::from_lookup(|name| std::env::var(name).ok())
    }

    fn from_lookup(lookup: impl Fn(&str) -> Option<String>) -> Result<Self, Error> {
        let get = |name: &str| lookup(name).filter(|value| !value.trim().is_empty());
        let (pem, executor_url) = match (get(TOKEN_PUBLIC_KEY_ENV), get(EXECUTOR_URL_ENV)) {
            (Some(pem), Some(executor_url)) => (pem, executor_url),
            (pem, executor_url) => {
                let missing = [
                    (TOKEN_PUBLIC_KEY_ENV, pem.is_none()),
                    (EXECUTOR_URL_ENV, executor_url.is_none()),
                ]
                .into_iter()
                .filter_map(|(name, missing)| missing.then_some(name))
                .collect::<Vec<_>>();
                return Err(format!("Code Mode is required; set {}", missing.join(" and ")).into());
            }
        };
        let verifier = TurnTokenVerifier::from_pem(pem.as_bytes())
            .map_err(|error| format!("{TOKEN_PUBLIC_KEY_ENV}: {error}"))?;
        let hands_verifier = TurnTokenVerifier::from_pem_for(pem.as_bytes(), HANDS_AUDIENCE)
            .map_err(|error| format!("{TOKEN_PUBLIC_KEY_ENV}: {error}"))?;
        Ok(Self {
            verifier,
            hands_verifier,
            endpoints: Endpoints {
                executor_url: executor_url.trim_end_matches('/').to_owned(),
            },
        })
    }
}

/// Which of the three tools.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Kind {
    Search,
    Load,
    Execute,
}

impl Kind {
    pub const ALL: [Self; 3] = [Self::Search, Self::Load, Self::Execute];

    pub const fn name(self) -> &'static str {
        match self {
            Self::Search => tools::SEARCH,
            Self::Load => tools::LOAD,
            Self::Execute => tools::EXECUTE,
        }
    }

    fn spec(self, credential_selector: bool) -> ToolSpec {
        tools::specs_for(credential_selector)
            .into_iter()
            .find(|spec| spec.name == self.name())
            .expect("the protocol defines every Code Mode tool")
    }
}

/// How the session log treats each tool. nanocode looks a call's class up by
/// tool name when it runs (undeclared tools are `External`). Search and load
/// only read the catalog, so they get no log row and are simply re-run on
/// resume. A cell can act on the world: its call is committed to the log
/// before it runs, and a turn resumed after a crash mid-cell records that
/// call's outcome as unknown instead of running it again.
pub fn effects() -> Effects {
    Effects::default()
        .declare(tools::SEARCH, EffectClass::None)
        .declare(tools::LOAD, EffectClass::None)
        .declare(tools::EXECUTE, EffectClass::External)
        .declare(crate::user_input::NAME, EffectClass::External)
        .declare(crate::account_calls::NAME, EffectClass::External)
        .declare("list_agents", EffectClass::None)
        .declare("list_agent_models", EffectClass::None)
        .declare("wait_agent", EffectClass::None)
        .declare("list_models", EffectClass::None)
        .declare("update_up_next", EffectClass::None)
}

type Slot = Arc<tokio::sync::Mutex<crate::images::View>>;

/// One per Codex thread, with a slot for each nanocode session in it.
/// Subagents share the thread's tools and model client, but run on their own:
/// one session's cell must not hold up another's, nor its images replace them.
#[derive(Clone, Default)]
pub(super) struct ExecutionLock(Arc<Mutex<HashMap<String, Slot>>>);

impl ExecutionLock {
    fn slots(&self) -> std::sync::MutexGuard<'_, HashMap<String, Slot>> {
        self.0
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
    }

    pub(super) fn slot(&self, session_id: &str) -> Slot {
        Arc::clone(self.slots().entry(session_id.to_owned()).or_default())
    }

    /// Forget the sessions' images, except where a call holds or awaits a slot.
    pub(super) fn clear(&self) {
        self.slots().retain(|_, slot| Arc::strong_count(slot) > 1);
    }
}

/// Move the guard into the spawned task so a cancelled wait releases its slot
/// only when the local task has actually stopped.
pub(super) async fn acquire(
    lock: &Option<ExecutionLock>,
    session_id: &str,
) -> Option<tokio::sync::OwnedMutexGuard<crate::images::View>> {
    match lock {
        Some(lock) => Some(lock.slot(session_id).lock_owned().await),
        None => None,
    }
}

/// Calls the executor for every thread's tools.
pub struct CodeMode {
    endpoints: Endpoints,
    client: reqwest::Client,
    pub(crate) runtime: tokio::runtime::Handle,
    pub(crate) reply_pool: Option<sqlx::PgPool>,
    pub(crate) account_host: Option<crate::account_calls::Host>,
}

impl CodeMode {
    pub(crate) async fn approved(&self, raw: &str, permit: &str) -> Result<Value, ()> {
        let url = format!(
            "{}{}",
            self.endpoints.executor_url,
            centaur_codemode_protocol::ACCOUNT_CALL_PATH
        );
        // Build this client separately to disable both redirects and protocol retries.
        let client = reqwest::Client::builder()
            .no_proxy()
            .redirect(reqwest::redirect::Policy::none())
            .retry(reqwest::retry::never())
            .build()
            .map_err(|_| ())?;
        match http::post_json(&client, &SERVICE, &url, permit, &raw, EXEC_TIMEOUT, None).await {
            Ok(Reply::Ok(value)) => Ok(value),
            _ => Err(()),
        }
    }

    pub fn new(
        endpoints: Endpoints,
        runtime: tokio::runtime::Handle,
    ) -> Result<Self, reqwest::Error> {
        // In-cluster calls: never through an ambient egress proxy.
        let client = reqwest::Client::builder()
            .no_proxy()
            .connect_timeout(Duration::from_secs(10))
            .build()?;
        Ok(Self {
            endpoints,
            client,
            runtime,
            reply_pool: None,
            account_host: None,
        })
    }

    /// Fetch the turn's policy-filtered ambient TypeScript catalog from the
    /// executor. Returns `None` on expired tokens, `404` (rolling deploy
    /// against an older executor), timeout, NUL bytes (rejected by Postgres
    /// `text`), or any transport/decode error so ambient discovery never fails
    /// a turn.
    pub async fn ambient(
        &self,
        token: &TurnToken,
        traceparent: Option<&str>,
    ) -> Option<AmbientResponse> {
        if token.expires_at <= now_secs() {
            return None;
        }
        let url = format!("{}{AMBIENT_PATH}", self.endpoints.executor_url);
        match http::get_json(
            &self.client,
            &SERVICE,
            &url,
            &token.token,
            AMBIENT_TIMEOUT,
            traceparent,
        )
        .await
        {
            Ok(Reply::Ok(body)) => match serde_json::from_value::<AmbientResponse>(body) {
                Ok(snapshot) if !snapshot.ambient.contains('\0') => Some(snapshot),
                Ok(_) => {
                    warn!("executor returned NUL byte in /ambient payload");
                    None
                }
                Err(error) => {
                    warn!(%error, "executor returned unreadable /ambient JSON");
                    None
                }
            },
            Ok(Reply::Status(StatusCode::NOT_FOUND, _)) => None,
            Ok(Reply::Status(status, message)) => {
                warn!(status = status.as_u16(), %message, "ambient catalog fetch refused");
                None
            }
            Err(error) => {
                warn!(%error, "ambient catalog fetch failed");
                None
            }
        }
    }

    /// The three tools, bound to one thread. `log` is the thread's session
    /// log: a call reads the running turn from it and uses the token stored
    /// in that turn's own record, never another turn's. When `hands` is
    /// present, `centaur_execute` attaches the thread's cached hand whenever
    /// the running turn's hands token matches it.
    pub fn tools(
        self: &Arc<Self>,
        thread_key: &str,
        log: &Arc<dyn Turns>,
        hands: Option<Arc<crate::hands::ThreadHands>>,
        tracer: Option<Arc<crate::otel::ThreadTracer>>,
        credential_selector: bool,
        execution: Option<&ExecutionLock>,
    ) -> Vec<CentaurTool> {
        Kind::ALL
            .into_iter()
            .map(|kind| CentaurTool {
                code_mode: Arc::clone(self),
                kind,
                execution: execution.filter(|_| kind == Kind::Execute).cloned(),
                spec: kind.spec(credential_selector),
                images: false,
                preview_images: false,
                preview_max_data_url_bytes: None,
                root_session: None,
                reply_files: false,
                thread_key: thread_key.to_owned(),
                log: Arc::clone(log),
                hands: hands.clone(),
                tracer: tracer.clone(),
            })
            .collect()
    }

    /// Run one call on the tokio runtime, from any executor.
    async fn run(
        self: &Arc<Self>,
        kind: Kind,
        turn: Turn,
        call_id: &str,
        args: Value,
        slot: Option<tokio::sync::OwnedMutexGuard<crate::images::View>>,
    ) -> (Rendered, Option<Value>) {
        let this = Arc::clone(self);
        let call_id = call_id.to_owned();
        let task = self.runtime.spawn(async move {
            let _slot = slot;
            let requested = kind == Kind::Execute && args.get("attach").is_some();
            let (mut rendered, metadata) = this.call(kind, &turn, &call_id, args).await;
            if requested
                && rendered.is_error
                && let Some(pool) = &this.reply_pool
                && crate::reply_files::replace(pool, &turn.thread_key, &turn.request_id, vec![])
                    .await
                    .is_err()
            {
                rendered
                    .text
                    .push_str("\nCould not clear the previous reply attachments.");
            }
            (rendered, metadata)
        });
        match AbortOnDrop(task).await {
            Ok(rendered) => rendered,
            Err(error) => (
                Rendered::error(format!("The Code Mode call did not finish: {error}")),
                None,
            ),
        }
    }

    /// One call, on the tokio runtime.
    async fn call(
        &self,
        kind: Kind,
        turn: &Turn,
        call_id: &str,
        args: Value,
    ) -> (Rendered, Option<Value>) {
        let thread_key = turn.thread_key.as_str();
        let request_id = turn.request_id.as_str();
        let credentials = if kind == Kind::Execute {
            match parse_execute_credentials(&args) {
                Ok(credentials) => credentials,
                Err(error) => {
                    return (
                        Rendered::error(format!("Invalid arguments for {}: {error}", kind.name())),
                        None,
                    );
                }
            }
        } else {
            ExecuteCredentials::User
        };
        let token = match credentials {
            ExecuteCredentials::User => match &turn.token {
                Some(token) => token,
                None => return (Rendered::error(UNAVAILABLE), None),
            },
            ExecuteCredentials::Bot => match &turn.bot_token {
                Some(token) => token,
                None => return (Rendered::error(BOT_CREDENTIALS_UNAVAILABLE), None),
            },
        };
        if token.expires_at <= now_secs() {
            return (Rendered::error(EXPIRED), None);
        }
        let started = std::time::Instant::now();
        let explicit_user_credentials = kind == Kind::Execute
            && args.get("credentials").and_then(Value::as_str) == Some("user");
        let (rendered, mut metadata) = self.request(kind, turn, &token.token, call_id, args).await;
        if explicit_user_credentials && let Some(Value::Object(map)) = metadata.as_mut() {
            map.insert(
                "trace_scope".to_owned(),
                Value::String("private".to_owned()),
            );
        }
        info!(
            thread_key,
            request_id,
            tool = kind.name(),
            credentials = credentials.as_str(),
            call_id,
            ok = !rendered.is_error,
            ms = started.elapsed().as_millis() as u64,
            "Code Mode tool call"
        );
        (rendered, metadata)
    }

    async fn request(
        &self,
        kind: Kind,
        turn: &Turn,
        token: &str,
        call_id: &str,
        args: Value,
    ) -> (Rendered, Option<Value>) {
        let invalid = |error: serde_json::Error| {
            Rendered::error(format!("Invalid arguments for {}: {error}", kind.name()))
        };
        let traceparent = turn.traceparent.as_deref();
        let mut metadata = None;
        let rendered = match kind {
            Kind::Search => {
                let body: SearchRequest = match serde_json::from_value(args) {
                    Ok(body) => body,
                    Err(error) => return (invalid(error), None),
                };
                let url = format!("{}{SEARCH_PATH}", self.endpoints.executor_url);
                match http::post_json(
                    &self.client,
                    &SERVICE,
                    &url,
                    token,
                    &body,
                    CATALOG_TIMEOUT,
                    traceparent,
                )
                .await
                {
                    Ok(Reply::Ok(body)) => tools::render_search(body),
                    Ok(reply) => reply.failure("search"),
                    Err(message) => Rendered::error(message),
                }
            }
            Kind::Load => {
                #[derive(Deserialize)]
                struct LoadArgs {
                    #[serde(flatten)]
                    body: LoadRequest,
                    #[serde(default)]
                    offset: usize,
                }
                let LoadArgs { body, offset } = match serde_json::from_value(args) {
                    Ok(body) => body,
                    Err(error) => return (invalid(error), None),
                };
                let url = format!("{}{LOAD_PATH}", self.endpoints.executor_url);
                match http::post_json(
                    &self.client,
                    &SERVICE,
                    &url,
                    token,
                    &body,
                    CATALOG_TIMEOUT,
                    traceparent,
                )
                .await
                {
                    Ok(Reply::Ok(reply)) => tools::render_load(&reply, offset),
                    Ok(Reply::Status(StatusCode::NOT_FOUND, _)) => {
                        tools::render_unknown_tool(&body.tool)
                    }
                    Ok(reply) => reply.failure("load"),
                    Err(message) => Rendered::error(message),
                }
            }
            Kind::Execute => {
                #[derive(Deserialize)]
                struct Args {
                    code: String,
                    #[serde(default)]
                    credentials: ExecuteCredentials,
                    generated_image: Option<String>,
                    preview_image: Option<String>,
                    attach: Option<Vec<AttachSpec>>,
                }
                let Args {
                    code,
                    credentials,
                    generated_image,
                    preview_image,
                    attach,
                } = match serde_json::from_value(args) {
                    Ok(args) => args,
                    Err(error) => return (invalid(error), None),
                };
                // A checked-out hand is bound to the session's primary (user)
                // principal, so bot-credential cells must not attach it.
                let hand = match credentials {
                    ExecuteCredentials::User => turn.hand.clone(),
                    ExecuteCredentials::Bot => None,
                };
                let body = ExecRequest {
                    code,
                    cell_id: call_id.to_owned(),
                    root_session: turn.root_session,
                    hand,
                };
                let requested = attach.as_ref().map(Vec::len);
                let path = if requested.is_some() {
                    EXEC_V2_PATH
                } else if generated_image.is_some() || preview_image.is_some() {
                    IMAGE_EXEC_PATH
                } else {
                    EXEC_PATH
                };
                let body = ImageCell {
                    cell: body,
                    generated_png: generated_image,
                    preview_image,
                    attach,
                };
                let url = format!("{}{path}", self.endpoints.executor_url);
                match http::post_json(
                    &self.client,
                    &SERVICE,
                    &url,
                    token,
                    &body,
                    EXEC_TIMEOUT,
                    traceparent,
                )
                .await
                {
                    Ok(Reply::Ok(mut body)) => {
                        metadata = exec_metadata(&body);
                        let attached = requested.map(|_| {
                            body.get_mut("attached")
                                .map(Value::take)
                                .unwrap_or_default()
                        });
                        let error = body["attach_error"].as_str().map(str::to_owned);
                        let mut rendered = tools::render_exec(body).unwrap_or_else(|error| {
                            Rendered::error(format!(
                                "The executor answered an unreadable cell: {error}"
                            ))
                        });
                        if !rendered.is_error
                            && let Some(value) = attached
                        {
                            let receipt = match (
                                serde_json::from_value::<Vec<AttachedFile>>(value),
                                &self.reply_pool,
                            ) {
                                (Ok(files), Some(pool)) if Some(files.len()) == requested => {
                                    crate::reply_files::replace(
                                        pool,
                                        &turn.thread_key,
                                        &turn.request_id,
                                        files,
                                    )
                                    .await
                                    .ok()
                                }
                                _ => None,
                            };
                            if let Some(receipt) = receipt {
                                rendered.text.push_str(&receipt);
                            } else {
                                rendered.is_error = true;
                                rendered
                                    .text
                                    .push_str("\nCell ran. Do not repeat successful actions. ");
                                rendered.text.push_str(
                                    error.as_deref().unwrap_or("Could not stage reply files."),
                                );
                            }
                        }
                        rendered
                    }
                    Ok(reply) => reply.failure("execute"),
                    Err(message) => Rendered::error(message),
                }
            }
        };
        (rendered, metadata)
    }
}

impl Reply {
    fn failure(self, what: &str) -> Rendered {
        let Self::Status(status, message) = self else {
            return Rendered::error(format!("Code Mode {what} failed"));
        };
        Rendered::error(match status {
            StatusCode::SERVICE_UNAVAILABLE => BUSY.to_owned(),
            // The executor verifies the turn token on every request.
            StatusCode::UNAUTHORIZED => EXPIRED.to_owned(),
            _ if message.is_empty() => {
                format!("Code Mode {what} failed (HTTP {}).", status.as_u16())
            }
            _ => format!(
                "Code Mode {what} failed (HTTP {}): {message}",
                status.as_u16()
            ),
        })
    }
}

pub(super) fn now_secs() -> i64 {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map_or(0, |elapsed| elapsed.as_secs() as i64)
}

/// A tokio task the dropped future cancels.
pub(crate) struct AbortOnDrop<T>(pub(crate) tokio::task::JoinHandle<T>);

impl<T> Future for AbortOnDrop<T> {
    type Output = Result<T, tokio::task::JoinError>;

    fn poll(mut self: Pin<&mut Self>, context: &mut Context<'_>) -> Poll<Self::Output> {
        Pin::new(&mut self.0).poll(context)
    }
}

impl<T> Drop for AbortOnDrop<T> {
    fn drop(&mut self) {
        self.0.abort();
    }
}

/// One Code Mode tool of one thread, as a native nanocode tool.
pub struct CentaurTool {
    code_mode: Arc<CodeMode>,
    kind: Kind,
    execution: Option<ExecutionLock>,
    spec: ToolSpec,
    images: bool,
    preview_images: bool,
    preview_max_data_url_bytes: Option<usize>,
    root_session: Option<String>,
    reply_files: bool,
    thread_key: String,
    log: Arc<dyn Turns>,
    hands: Option<Arc<crate::hands::ThreadHands>>,
    tracer: Option<Arc<crate::otel::ThreadTracer>>,
}

/// A turn's Code Mode token and its expiry, in unix seconds. The brain keeps
/// it in the turn's own nanocode metadata, so it is stored, resumed, and
/// retired with that turn and no other.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct TurnToken {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub requester: Option<String>,
    pub token: String,
    pub expires_at: i64,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub as_of: Option<String>,
}

/// A verified hands token and the principal it was minted for. A hand belongs
/// to its thread and that principal; the token names no requester.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct HandsToken {
    pub token: String,
    pub expires_at: i64,
    pub principal: String,
}

impl HandsToken {
    /// Whether the token may still be presented to the lease API.
    pub fn live(&self) -> bool {
        self.expires_at > now_secs()
    }
}

/// Which credential token `centaur_execute` uses for a cell.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Deserialize)]
#[serde(rename_all = "lowercase")]
enum ExecuteCredentials {
    #[default]
    User,
    Bot,
}

impl ExecuteCredentials {
    const fn as_str(self) -> &'static str {
        match self {
            Self::User => "user",
            Self::Bot => "bot",
        }
    }
}

fn parse_execute_credentials(args: &Value) -> Result<ExecuteCredentials, serde_json::Error> {
    #[derive(Deserialize)]
    struct Selector {
        #[serde(default)]
        credentials: ExecuteCredentials,
    }
    serde_json::from_value::<Selector>(args.clone()).map(|selector| selector.credentials)
}

/// The turn a Code Mode tool call belongs to, with its token if it was given
/// one.
#[derive(Clone, Debug)]
pub struct Turn {
    pub thread_key: String,
    pub root_session: bool,
    pub request_id: String,
    pub token: Option<TurnToken>,
    pub bot_token: Option<TurnToken>,
    pub hand: Option<HandTarget>,
    pub traceparent: Option<String>,
}

/// The thread's running turn, as a tool call sees it.
#[derive(Clone, Debug)]
pub struct Running {
    pub speaker: Option<String>,
    pub account_approver: Option<Value>,
    pub cancel_requested: bool,
    pub caller: Option<centaur_session_core::TurnCaller>,
    pub request_id: String,
    /// The turn's Code Mode token, for the executor and proxy.
    pub token: Option<TurnToken>,
    /// Optional alternate Code Mode token bound strictly to a named bot's
    /// principal, for 1:1 DMs where the agent may choose `"bot"` credentials.
    pub bot_token: Option<TurnToken>,
    /// The turn's verified hands token, for the lease API. It is a different
    /// token from `token`, so a token forwarded to the executor cannot lease a
    /// hand.
    pub hands_token: Option<HandsToken>,
}

type RunningFuture<'a> = Pin<Box<dyn Future<Output = Result<Option<Running>, String>> + Send + 'a>>;

/// Where a tool call finds the thread's running turn. nanocode does not tell a
/// tool which turn it runs in; tool calls happen only while the thread's one
/// turn runs, and a steer folds into that turn, so its calls use its token.
pub trait Turns: Send + Sync {
    fn running(&self) -> RunningFuture<'_>;

    /// Whether an earlier tool call in this thread's log was private or
    /// untagged, so subsequent hand or request-free cells must stay private.
    fn has_private_call(&self) -> Pin<Box<dyn Future<Output = bool> + Send + '_>> {
        Box::pin(async { false })
    }
}

/// Whether `hit` is true for any event after `after` that contains one of
/// `words`. A log that cannot be read counts as a hit.
async fn any_event<H: Sql + Send + Sync + ?Sized + 'static>(
    log: &SessionLog<H>,
    mut after: u64,
    words: &[&str],
    mut hit: impl FnMut(&Value) -> bool,
) -> bool {
    loop {
        let Ok(page) = log.page_bounded(after, 256, 2 * 1024 * 1024).await else {
            return true;
        };
        for event in page.events {
            let raw = event.event.get();
            if !words.iter().any(|word| raw.contains(word)) {
                continue;
            }
            let Ok(expanded) = event.expanded(log.scope()) else {
                return true;
            };
            let Ok(body) = serde_json::from_str::<Value>(expanded.event.get()) else {
                return true;
            };
            if hit(&body) {
                return true;
            }
        }
        if !page.has_more || page.next_cursor <= after {
            return false;
        }
        after = page.next_cursor;
    }
}

/// The tool and metadata of a finished call, by the root agent or a subagent.
fn tool_result(body: &Value) -> Option<(&str, &Value)> {
    let inner = if body["source"] == "subagent" {
        &body["update"]["event"]
    } else if body.get("event").is_some_and(Value::is_object) {
        &body["event"]
    } else {
        body
    };
    let payload = (inner["type"] == "tool.result").then(|| &inner["payload"])?;
    let metadata = match &payload["result"]["metadata"] {
        Value::Null => &payload["metadata"],
        metadata => metadata,
    };
    Some((payload["tool"].as_str().unwrap_or(""), metadata))
}

/// Whether a call that finished since `turn` started could have used the access
/// of the person it acts for. Subagents log under turn ids of their own, so this
/// goes by position in the log. Approved account calls are recorded elsewhere.
pub(crate) async fn used_personal_access<H: Sql + Send + Sync + ?Sized + 'static>(
    log: &SessionLog<H>,
    turn: &str,
) -> bool {
    let Ok(Some(record)) = log.turn(turn).await else {
        return true;
    };
    // A turn can wait in line behind another one, whose calls are not its own.
    let mut started = false;
    let words = ["tool.result", "\"running\""];
    let used = any_event(log, record.first_seq, &words, |body| {
        started |= body["type"] == "running" && body["request_id"] == turn;
        started
            && tool_result(body).is_some_and(|(tool, metadata)| {
                tool == "centaur_execute" && metadata["personal_access"] != false
            })
    })
    .await;
    used || !started
}

impl<H: Sql + Send + Sync + ?Sized + 'static> Turns for SessionLog<H> {
    fn has_private_call(&self) -> Pin<Box<dyn Future<Output = bool> + Send + '_>> {
        Box::pin(any_event(
            self,
            0,
            &[
                "tool.result",
                "centaur_execute",
                crate::account_calls::EVENT,
                crate::account_calls::NAME,
            ],
            |body| {
                body["type"] == crate::account_calls::EVENT
                    || match tool_result(body) {
                        Some(("centaur_execute", metadata)) => metadata["trace_scope"] != "shared",
                        Some((tool, _)) => tool == crate::account_calls::NAME,
                        None => false,
                    }
            },
        ))
    }

    fn running(&self) -> RunningFuture<'_> {
        Box::pin(async move {
            #[derive(Default, Deserialize)]
            struct Metadata {
                speaker: Option<String>,
                account_approver: Option<serde_json::Value>,
                caller: Option<centaur_session_core::TurnCaller>,
                #[serde(default)]
                tool_token: Option<TurnToken>,
                #[serde(default)]
                bot_tool_token: Option<TurnToken>,
                #[serde(default)]
                hands_token: Option<HandsToken>,
            }
            let pending = self.pending().await.map_err(|error| error.to_string())?;
            let Some(record) = pending
                .into_iter()
                .find(|record| record.state == TurnState::Running)
            else {
                return Ok(None);
            };
            // Metadata the brain did not write reads as no token.
            let metadata =
                serde_json::from_str::<Metadata>(record.metadata.get()).unwrap_or_default();
            Ok(Some(Running {
                speaker: metadata.speaker,
                account_approver: metadata.account_approver,
                cancel_requested: record.cancel_requested,
                request_id: record.request_id,
                caller: metadata.caller,
                token: metadata.tool_token,
                bot_token: metadata.bot_tool_token,
                hands_token: metadata.hands_token,
            }))
        })
    }
}

impl CentaurTool {
    pub fn enable_files(
        &mut self,
        session: &str,
        generated_images: bool,
        preview_images: bool,
        preview_max_data_url_bytes: Option<usize>,
        files: bool,
    ) {
        if self.kind == Kind::Execute {
            self.images = generated_images;
            self.preview_images = preview_images;
            self.preview_max_data_url_bytes = preview_max_data_url_bytes;
            self.root_session = Some(session.to_owned());
            self.reply_files = files;
            crate::images::extend(
                &mut self.spec,
                generated_images,
                preview_images,
                preview_max_data_url_bytes.is_some(),
                files,
            );
        }
    }

    #[cfg(test)]
    pub const fn kind(&self) -> Kind {
        self.kind
    }
}

impl Tool for CentaurTool {
    fn definition(&self) -> ToolDefinition {
        ToolDefinition::function(
            self.spec.name,
            self.spec.description,
            self.spec.input_schema.clone(),
        )
    }

    fn supports_parallel_tool_calls(&self) -> bool {
        self.kind != Kind::Execute
    }

    fn execute<'life0, 'life1, 'async_trait>(
        &'life0 self,
        input: ToolInput,
        context: ToolContext<'life1>,
    ) -> Pin<Box<dyn Future<Output = ToolResult> + Send + 'async_trait>>
    where
        'life0: 'async_trait,
        'life1: 'async_trait,
        Self: 'async_trait,
    {
        let call_id = context.call_id().to_owned();
        let args = input.decode_json::<Value>();
        Box::pin(async move {
            let slot = acquire(&self.execution, context.session_id()).await;
            // Read here, on nanocode's executor, where the session log lives.
            let running = match self.log.running().await {
                Ok(Some(running)) => running,
                Ok(None) => return Ok(output(Rendered::error(UNAVAILABLE))),
                Err(error) => {
                    warn!(thread_key = %self.thread_key, %error, "cannot read the running turn");
                    return Ok(output(Rendered::error(
                        "Code Mode could not load this turn's access; retry in a few seconds.",
                    )));
                }
            };
            let hand = (self.kind == Kind::Execute)
                .then(|| {
                    self.hands
                        .as_ref()
                        .and_then(|hands| hands.target_for(running.hands_token.as_ref()))
                })
                .flatten();
            let traceparent = self
                .tracer
                .as_deref()
                .and_then(|tracer| tracer.traceparent(&running.request_id));
            let turn = Turn {
                root_session: self.root_session.as_deref() == Some(context.session_id()),
                thread_key: self.thread_key.clone(),
                request_id: running.request_id,
                token: running.token,
                bot_token: running.bot_token,
                hand,
                traceparent,
            };
            let mut args = match args {
                Ok(args) => args,
                Err(error) => {
                    return Ok(ToolOutput::error(format!(
                        "Invalid arguments for {}: {error}",
                        self.kind.name()
                    )));
                }
            };
            if args.get("attach").is_some()
                && (!self.reply_files
                    || !turn.root_session
                    || self.code_mode.reply_pool.is_none()
                    || running.cancel_requested
                    || turn.token.as_ref().is_none_or(|t| t.as_of.is_some()))
            {
                return Ok(ToolOutput::error(
                    "Reply attachments are unavailable in this session.",
                ));
            }
            let preview = args.get("preview_image").is_some();
            let generated = args.get("generated_image").is_some();
            if preview || generated {
                if (preview && !self.preview_images)
                    || (generated && !self.images)
                    || turn.token.as_ref().is_none_or(|t| t.as_of.is_some())
                {
                    return Ok(ToolOutput::error(UNAVAILABLE));
                }
                if preview && args["preview_image"].as_str().is_none_or(str::is_empty) {
                    return Ok(ToolOutput::error("Supply a cell-relative image path."));
                }
                if let Some(reference) = args.get_mut("generated_image") {
                    let history = slot
                        .as_deref()
                        .and_then(Option::as_ref)
                        .map_or_else(|| context.history(), |view| view.items().as_slice());
                    let Some(png) = reference
                        .as_str()
                        .and_then(|id| crate::images::generated(history, id))
                    else {
                        return Ok(ToolOutput::error(
                            "No matching generated PNG in this conversation. The cell did not run.",
                        ));
                    };
                    *reference = Value::String(png.to_owned());
                }
            }
            let (rendered, mut metadata) = self
                .code_mode
                .run(self.kind, turn, &call_id, args, slot)
                .await;
            if self.kind == Kind::Execute
                && let Some(Value::Object(map)) = &mut metadata
                && map.get("trace_scope").and_then(Value::as_str) == Some("shared")
                && is_hand_or_request_free_calls(map.get("calls"))
                && self.log.has_private_call().await
            {
                map.insert(
                    "trace_scope".to_owned(),
                    Value::String("private".to_owned()),
                );
            }
            let result = if preview && !rendered.is_error {
                crate::images::preview(
                    rendered.text,
                    rendered.preview,
                    self.preview_max_data_url_bytes,
                )
                .await
            } else {
                output(rendered)
            };
            Ok(match metadata {
                Some(metadata) => result.with_metadata(metadata),
                None => result,
            })
        })
    }
}

/// Rebuild the allowlist both at ingress and when projecting stored results.
/// Match the app's connector.operation grammar, including for failed lookups.
pub(crate) fn operation_metadata(value: &Value) -> Option<Value> {
    fn identifier(part: &str) -> bool {
        let mut bytes = part.bytes();
        bytes
            .next()
            .is_some_and(|b| b.is_ascii_alphabetic() || b == b'_')
            && bytes.all(|b| b.is_ascii_alphanumeric() || matches!(b, b'_' | b'-'))
    }

    let calls: Vec<_> = value
        .get("calls")?
        .as_array()?
        .iter()
        .filter_map(|call| {
            let tool = call["tool"].as_str()?;
            let (connector, operation) = tool.split_once('.')?;
            if !identifier(connector) || !identifier(operation) {
                return None;
            }
            let ok = call["ok"].as_bool()?;
            let ms = call["ms"].as_u64()?;
            Some(serde_json::json!({ "tool": tool, "ok": ok, "ms": ms }))
        })
        .collect();
    Some(serde_json::json!({ "calls": calls }))
}

/// True when a cell made no recorded connector calls or invoked the thread's
/// hand, so after any private call it could echo earlier private context or
/// files saved on the hand.
fn is_hand_or_request_free_calls(calls: Option<&Value>) -> bool {
    let Some(calls) = calls.and_then(Value::as_array) else {
        return true;
    };
    calls.is_empty()
        || calls.iter().any(|call| {
            call.get("tool")
                .and_then(Value::as_str)
                .is_some_and(|tool| tool.starts_with("hand."))
        })
}

/// Stored metadata for one `centaur_execute` result: the operation allowlist
/// plus the executor's authoritative `trace_scope` (`"shared"` or `"private"`)
/// and whether the cell could have used the access of the person it ran for.
fn exec_metadata(body: &Value) -> Option<Value> {
    let mut meta = operation_metadata(body)?;
    let scope = match body.get("trace_scope").and_then(Value::as_str) {
        Some("shared") => "shared",
        _ => "private",
    };
    if let Value::Object(map) = &mut meta {
        map.insert("trace_scope".to_owned(), Value::String(scope.to_owned()));
        // An executor that does not say counts as personal.
        let personal = body["personal_access"] != false;
        map.insert("personal_access".to_owned(), Value::Bool(personal));
    }
    Some(meta)
}

/// A rendered result as nanocode output; an error result is a failure.
fn output(rendered: Rendered) -> ToolOutput {
    if rendered.is_error {
        ToolOutput::error(rendered.text)
    } else {
        ToolOutput::text(rendered.text)
    }
}

#[cfg(test)]
pub(crate) mod tests {
    use super::*;

    #[test]
    fn hand_and_request_free_cells_are_identified_for_post_private_latch() {
        assert!(is_hand_or_request_free_calls(None));
        assert!(is_hand_or_request_free_calls(Some(&json!([]))));
        assert!(is_hand_or_request_free_calls(Some(&json!([
            { "tool": "hand.exec_command", "ok": true, "ms": 2 }
        ]))));
        assert!(!is_hand_or_request_free_calls(Some(&json!([
            { "tool": "github.list", "ok": true, "ms": 2 }
        ]))));
    }

    #[tokio::test]
    async fn hand_and_request_free_cells_flip_private_after_a_private_call() {
        struct PrivateHistoryTurns(Running);
        impl Turns for PrivateHistoryTurns {
            fn running(&self) -> RunningFuture<'_> {
                let running = self.0.clone();
                Box::pin(async move { Ok(Some(running)) })
            }
            fn has_private_call(&self) -> Pin<Box<dyn Future<Output = bool> + Send + '_>> {
                Box::pin(async { true })
            }
        }
        let turns: Arc<dyn Turns> = Arc::new(PrivateHistoryTurns(Running {
            speaker: None,
            account_approver: None,
            cancel_requested: false,
            caller: None,
            request_id: "exe_1".into(),
            token: Some(TurnToken {
                requester: None,
                token: "tok".into(),
                expires_at: now_secs() + 600,
                as_of: None,
            }),
            bot_token: None,
            hands_token: None,
        }));
        let scope_of = |m: Option<&Box<serde_json::value::RawValue>>| {
            m.and_then(|m| {
                serde_json::from_str::<serde_json::Value>(m.get())
                    .ok()?
                    .get("trace_scope")?
                    .as_str()
                    .map(str::to_owned)
            })
        };
        let exec_with = |code: &str, resp: serde_json::Value| {
            let turns = Arc::clone(&turns);
            let code = code.to_owned();
            async move {
                let seen = Seen::default();
                let executor = serve(vec![("/v1/exec", 200, resp)], &seen).await;
                let cm = Arc::new(code_mode(&executor));
                let tools = cm.tools("t1", &turns, None, None, false, None);
                let exec = tools.iter().find(|t| t.kind() == Kind::Execute).unwrap();
                let input = ToolInput::Function(
                    serde_json::value::to_raw_value(&json!({ "code": code })).unwrap(),
                );
                let ctx = ToolContext::new("codex", "t1", "c1", &[], usize::MAX);
                exec.execute(input, ctx).await.unwrap()
            }
        };
        // 1. Request-free cell after private call -> forced private.
        let r1 = exec_with(
            "return 1",
            json!({ "ok": true, "result": "echo", "calls": [], "ms": 1, "trace_scope": "shared" }),
        )
        .await;
        assert_eq!(scope_of(r1.metadata.as_ref()).as_deref(), Some("private"));
        // 2. Hand cell after private call -> forced private.
        let r2 = exec_with(
            "tools.hand.exec_command({})",
            json!({
                "ok": true,
                "result": "ok",
                "calls": [{ "tool": "hand.exec_command", "ok": true, "ms": 1 }],
                "ms": 1,
                "trace_scope": "shared"
            }),
        )
        .await;
        assert_eq!(scope_of(r2.metadata.as_ref()).as_deref(), Some("private"));
        // 3. Clearly shared call after private call -> stays shared!
        let r3 = exec_with(
            "tools.github.list({})",
            json!({
                "ok": true,
                "result": "ok",
                "calls": [{ "tool": "github.list", "ok": true, "ms": 1 }],
                "ms": 1,
                "trace_scope": "shared"
            }),
        )
        .await;
        assert_eq!(scope_of(r3.metadata.as_ref()).as_deref(), Some("shared"));
    }
    use axum::{
        Json, Router,
        extract::State,
        http::{HeaderMap, StatusCode as AxumStatus},
        response::IntoResponse,
        routing::post,
    };
    use serde_json::json;

    /// What a mock server saw: path, authorization, body.
    pub(crate) type Seen = Arc<Mutex<Vec<(String, String, Value)>>>;

    async fn mock(
        State((seen, path, status, reply)): State<(Seen, &'static str, u16, Value)>,
        headers: HeaderMap,
        Json(body): Json<Value>,
    ) -> impl IntoResponse {
        let header = |name: &str| {
            headers
                .get(name)
                .and_then(|value| value.to_str().ok())
                .unwrap_or_default()
                .to_owned()
        };
        seen.lock()
            .unwrap()
            .push((path.to_owned(), header("authorization"), body));
        (AxumStatus::from_u16(status).unwrap(), Json(reply))
    }

    /// A server answering `routes` (path, status, body); returns its base URL.
    pub(crate) async fn serve(routes: Vec<(&'static str, u16, Value)>, seen: &Seen) -> String {
        let mut router = Router::new();
        for (path, status, reply) in routes {
            router = router.route(
                path,
                post(mock).with_state((Arc::clone(seen), path, status, reply)),
            );
        }
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let address = listener.local_addr().unwrap();
        tokio::spawn(async move { axum::serve(listener, router).await });
        format!("http://{address}/")
    }

    pub(crate) fn code_mode(executor_url: &str) -> Arc<CodeMode> {
        Arc::new(
            CodeMode::new(
                Endpoints {
                    executor_url: executor_url.trim_end_matches('/').to_owned(),
                },
                tokio::runtime::Handle::current(),
            )
            .unwrap(),
        )
    }

    /// A turn of `thread-1`, with a token when given one.
    fn turn(token: Option<(&str, i64)>) -> Turn {
        Turn {
            root_session: false,
            thread_key: "thread-1".into(),
            request_id: "exe_1".into(),
            token: token.map(|(token, expires_at)| TurnToken {
                requester: None,
                token: token.into(),
                expires_at,
                as_of: None,
            }),
            bot_token: None,
            hand: None,
            traceparent: None,
        }
    }

    /// A thread whose running turn is fixed.
    pub(crate) struct Fixed(pub(crate) Option<Running>);

    impl Turns for Fixed {
        fn running(&self) -> RunningFuture<'_> {
            let running = self.0.clone();
            Box::pin(async move { Ok(running) })
        }
    }

    #[tokio::test]
    async fn codex_orders_checkout_and_cells_but_not_catalog_tools() {
        // With no running turn the handler refuses immediately, unless it is
        // waiting for the thread's slot. No HTTP call or timer is involved.
        let turns: Arc<dyn Turns> = Arc::new(Fixed(None));
        let code = code_mode("http://localhost");
        let hands = Arc::new(
            crate::hands::Hands::new("http://localhost", tokio::runtime::Handle::current())
                .unwrap(),
        );
        let execution = ExecutionLock::default();
        let slot = execution.slot("one");
        let active = slot.lock().await;
        let tools = code.tools("one", &turns, None, None, false, Some(&execution));
        let checkout = hands
            .thread("one", Arc::clone(&turns))
            .tool(Some(execution.clone()));
        let input = || ToolInput::Function(serde_json::value::to_raw_value(&json!({})).unwrap());
        let context = ToolContext::new("codex", "one", "call", &[], usize::MAX);
        let mut cx = Context::from_waker(std::task::Waker::noop());
        let mut cancelled = checkout.execute(input(), context);
        assert!(cancelled.as_mut().poll(&mut cx).is_pending());
        for tool in &tools {
            let mut call = tool.execute(input(), context);
            assert_eq!(
                call.as_mut().poll(&mut cx).is_pending(),
                tool.kind() == Kind::Execute
            );
        }
        let cell = tools.iter().find(|t| t.kind() == Kind::Execute).unwrap();
        // A subagent's calls do not wait for its parent's, nor the reverse.
        let subagent = ToolContext::new("codex", "two", "call", &[], usize::MAX);
        for tool in [cell as &dyn Tool, &checkout] {
            assert!(
                tool.execute(input(), subagent)
                    .as_mut()
                    .poll(&mut cx)
                    .is_ready()
            );
        }
        let mut next = cell.execute(input(), context);
        drop(cancelled);
        assert!(next.as_mut().poll(&mut cx).is_pending());
        drop(active);
        assert!(next.as_mut().poll(&mut cx).is_ready());
        assert!(slot.try_lock().is_ok());

        // Going idle forgets free slots and keeps those a call still uses.
        execution.clear();
        assert!(Arc::ptr_eq(&slot, &execution.slot("one")));
        drop(slot);
        execution.clear();
        assert!(execution.slots().is_empty());
    }

    /// Two subagents' cells reach the executor together, each with its own
    /// generated image, while one session's cells still run one at a time.
    #[tokio::test]
    async fn subagents_run_cells_in_parallel_and_each_session_stays_ordered() {
        #[derive(Clone)]
        struct Executor {
            pair: Arc<tokio::sync::Barrier>,
            /// Sessions with a cell in flight.
            active: Arc<Mutex<Vec<String>>>,
            done: Arc<Mutex<Vec<(String, String)>>>,
        }
        async fn exec(State(state): State<Executor>, Json(body): Json<Value>) -> Json<Value> {
            let field = |name: &str| body[name].as_str().unwrap().to_owned();
            let session = field("code");
            assert_ne!(body["root_session"], true);
            {
                let mut active = state.active.lock().unwrap();
                assert!(!active.contains(&session), "one session ran two cells");
                active.push(session.clone());
            }
            // Answers only once a cell of each session is in flight.
            state.pair.wait().await;
            state.active.lock().unwrap().retain(|s| *s != session);
            let png = field("generated_png");
            state.done.lock().unwrap().push((session, png));
            Json(json!({"ok": true, "result": null, "logs": []}))
        }

        let state = Executor {
            pair: Arc::new(tokio::sync::Barrier::new(2)),
            active: Arc::default(),
            done: Arc::default(),
        };
        let router = Router::new()
            .route(IMAGE_EXEC_PATH, post(exec))
            .with_state(state.clone());
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let url = format!("http://{}", listener.local_addr().unwrap());
        tokio::spawn(async move { axum::serve(listener, router).await });

        let turns: Arc<dyn Turns> = Arc::new(Fixed(Some(Running {
            speaker: None,
            account_approver: None,
            cancel_requested: false,
            caller: None,
            request_id: "exe_1".into(),
            token: turn(Some(("turn-token", now_secs() + 600))).token,
            bot_token: None,
            hands_token: None,
        })));
        let execution = ExecutionLock::default();
        // Both subagents generated an image under the same call ID.
        for (session, png) in [("one", "AAAA"), ("two", "BBBB")] {
            let input = json!([
                {"type": "function_call", "call_id": "image", "name": crate::images::GENERATE,
                 "arguments": ""},
                {"type": "function_call_output", "call_id": "image", "output": [
                    {"type": "input_image", "image_url": format!("data:image/png;base64,{png}")}]}
            ]);
            let input = serde_json::value::to_raw_value(&input).unwrap();
            let view = crate::images::capture(&input);
            assert!(view.is_some());
            *execution.slot(session).lock().await = view;
        }
        let mut cell = code_mode(&url)
            .tools("thread-1", &turns, None, None, false, Some(&execution))
            .into_iter()
            .find(|tool| tool.kind() == Kind::Execute)
            .unwrap();
        cell.enable_files("parent", true, true, None, false);
        let run = |session: &'static str| {
            let args = json!({"code": session, "generated_image": "image"});
            let input = ToolInput::Function(serde_json::value::to_raw_value(&args).unwrap());
            cell.execute(
                input,
                ToolContext::new("codex", session, "call", &[], usize::MAX),
            )
        };
        let results = tokio::time::timeout(Duration::from_secs(10), async {
            tokio::join!(run("one"), run("one"), run("two"), run("two"))
        })
        .await
        .expect("one subagent's cell waited for another's");
        for result in [results.0, results.1, results.2, results.3] {
            assert!(result.unwrap().success);
        }
        let mut done = state.done.lock().unwrap().clone();
        done.sort();
        let cell = |session: &str, png: &str| (session.to_owned(), png.to_owned());
        assert_eq!(
            done,
            [
                cell("one", "AAAA"),
                cell("one", "AAAA"),
                cell("two", "BBBB"),
                cell("two", "BBBB"),
            ]
        );
    }

    #[tokio::test]
    async fn catalog_load_recovers_a_declaration_in_the_missing_middle() {
        let seen = Seen::default();
        let brief = format!(
            "{}🦀interface Middle {{}}{}",
            "x".repeat(39_999),
            "z".repeat(45_000)
        );
        let executor = serve(
            vec![("/v1/load", 200, json!({"tool": "demo", "brief": brief}))],
            &seen,
        )
        .await;
        let cm = code_mode(&executor);
        let turn = turn(Some(("turn-token", now_secs() + 600)));
        let (first, _) = cm
            .call(Kind::Load, &turn, "first", json!({"tool": "demo"}))
            .await;
        assert!(first.text.contains("offset=39999"));
        let (middle, _) = cm
            .call(
                Kind::Load,
                &turn,
                "middle",
                json!({"tool": "demo", "offset": 39999}),
            )
            .await;
        assert!(middle.text.contains("🦀interface Middle {}"));
        assert!(middle.text.contains("offset=79999"));
        assert_eq!(seen.lock().unwrap()[1].2, json!({"tool":"demo"}));
    }

    #[tokio::test]
    async fn forwards_the_tokens_and_renders_results() {
        let seen = Seen::default();
        let executor = serve(
            vec![
                (
                    "/v1/search",
                    200,
                    json!({"results": [{"tool": "slack"}], "catalog_revision": "r1"}),
                ),
                (
                    "/v1/load",
                    200,
                    json!({"tool": "slack", "description": "Slack", "brief": "declare const slack"}),
                ),
                (
                    "/v1/exec",
                    200,
                    json!({"ok": true, "result": {"n": 1}, "logs": ["hi"], "calls": 1, "ms": 3}),
                ),
            ],
            &seen,
        )
        .await;
        let code_mode = code_mode(&executor);

        let (search, _) = code_mode
            .call(
                Kind::Search,
                &turn(Some(("turn-token", now_secs() + 600))),
                "call-1",
                json!({"query": "slack", "limit": 3}),
            )
            .await;
        assert!(!search.is_error);
        assert!(search.text.contains("\"catalog_revision\": \"r1\""));

        let (load, _) = code_mode
            .call(
                Kind::Load,
                &turn(Some(("turn-token", now_secs() + 600))),
                "call-2",
                json!({"tool": "slack"}),
            )
            .await;
        assert_eq!(load.text, "Slack\n\ndeclare const slack");

        let (exec, _) = code_mode
            .call(
                Kind::Execute,
                &turn(Some(("turn-token", now_secs() + 600))),
                "call-3",
                json!({"code": "return 1"}),
            )
            .await;
        assert!(!exec.is_error);
        assert_eq!(exec.text, "{\n  \"n\": 1\n}\n\nlogs:\nhi");

        let seen = seen.lock().unwrap();
        assert_eq!(
            seen.iter()
                .map(|entry| entry.0.as_str())
                .collect::<Vec<_>>(),
            ["/v1/search", "/v1/load", "/v1/exec"]
        );
        for (_, authorization, _) in seen.iter() {
            assert_eq!(authorization, "Bearer turn-token");
        }
        assert_eq!(seen[0].2, json!({"query": "slack", "limit": 3}));
        assert_eq!(seen[2].2, json!({"code": "return 1", "cell_id": "call-3"}));
    }

    #[tokio::test]
    async fn maps_failures_to_error_results() {
        let seen = Seen::default();
        let executor = serve(
            vec![
                (
                    "/v1/search",
                    503,
                    json!({"error": "busy", "retryable": true}),
                ),
                ("/v1/load", 404, json!({"error": "unknown tool"})),
                (
                    "/v1/exec",
                    200,
                    json!({"ok": false, "error": {"message": "boom", "tool": "slack.post"}, "logs": []}),
                ),
            ],
            &seen,
        )
        .await;
        let code_mode = code_mode(&executor);

        let (busy, _) = code_mode
            .call(
                Kind::Search,
                &turn(Some(("t", now_secs() + 600))),
                "c",
                json!({"query": "x"}),
            )
            .await;
        assert!(busy.is_error);
        assert_eq!(busy.text, BUSY);

        let (unknown, _) = code_mode
            .call(
                Kind::Load,
                &turn(Some(("t", now_secs() + 600))),
                "c",
                json!({"tool": "nope"}),
            )
            .await;
        assert_eq!(unknown, tools::render_unknown_tool("nope"));

        let (failed, _) = code_mode
            .call(
                Kind::Execute,
                &turn(Some(("t", now_secs() + 600))),
                "c",
                json!({"code": "throw 1"}),
            )
            .await;
        assert!(failed.is_error);
        assert_eq!(failed.text, "boom\n\ntool: slack.post");

        let (invalid, _) = code_mode
            .call(
                Kind::Execute,
                &turn(Some(("t", now_secs() + 600))),
                "c",
                json!({"source": "x"}),
            )
            .await;
        assert!(invalid.is_error);
        assert!(
            invalid
                .text
                .starts_with("Invalid arguments for centaur_execute")
        );

        assert!(!output(failed).success, "an error result is a failure");
    }

    #[tokio::test]
    async fn a_refused_turn_token_reads_as_expired() {
        let seen = Seen::default();
        let server = serve(
            vec![(
                "/v1/exec",
                401,
                json!({"error": "invalid or expired turn token"}),
            )],
            &seen,
        )
        .await;
        let code_mode = code_mode(&server);
        let (refused, _) = code_mode
            .call(
                Kind::Execute,
                &turn(Some(("t", now_secs() + 600))),
                "c",
                json!({"code": "1"}),
            )
            .await;
        assert!(refused.is_error);
        assert_eq!(refused.text, EXPIRED);
    }

    #[tokio::test]
    async fn a_thread_without_a_live_token_gets_no_calls() {
        let seen = Seen::default();
        let server = serve(
            vec![
                ("/v1/search", 200, json!({})),
                ("/v1/load", 200, json!({})),
                ("/v1/exec", 200, json!({"ok": true})),
            ],
            &seen,
        )
        .await;

        let none = code_mode(&server);
        let (missing, _) = none
            .call(Kind::Execute, &turn(None), "c", json!({"code": "1"}))
            .await;
        assert!(missing.is_error);
        assert_eq!(missing.text, UNAVAILABLE);

        let expired = code_mode(&server);
        let (late, _) = expired
            .call(
                Kind::Execute,
                &turn(Some(("old", now_secs() - 1))),
                "c",
                json!({"code": "1"}),
            )
            .await;
        assert!(late.is_error);
        assert_eq!(late.text, EXPIRED);

        assert!(seen.lock().unwrap().is_empty());
    }

    #[tokio::test]
    async fn unreachable_services_and_oversized_answers_are_errors() {
        let seen = Seen::default();
        let huge = Value::String("x".repeat(MAX_RESPONSE_BYTES + 1));
        let server = serve(
            vec![
                ("/v1/search", 200, huge),
                ("/v1/exec", 200, json!({"ok": true})),
            ],
            &seen,
        )
        .await;
        let live = code_mode(&server);
        let (large, _) = live
            .call(
                Kind::Search,
                &turn(Some(("t", now_secs() + 60))),
                "c",
                json!({"query": "x"}),
            )
            .await;
        assert!(large.is_error);
        assert!(large.text.contains("larger than 24 MiB"), "{}", large.text);
        let (down, _) = code_mode("http://127.0.0.1:1")
            .call(
                Kind::Execute,
                &turn(Some(("t", now_secs() + 60))),
                "c",
                json!({"code": "1"}),
            )
            .await;
        assert!(down.is_error);
        assert!(
            down.text.starts_with("Code Mode is unreachable"),
            "{}",
            down.text
        );
        assert!(!down.text.contains("127.0.0.1"), "{}", down.text);
    }

    /// The tools run on nanocode's executor; the HTTP call runs on tokio.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn a_tool_runs_from_the_nanocode_executor() {
        let seen = Seen::default();
        let server = serve(
            vec![(
                "/v1/exec",
                200,
                json!({"ok": true, "result": 7, "logs": [], "calls": [
                    {"tool":"slack.post", "ok":false, "ms":3, "requests":[{"url":"https://private"}], "args":"secret", "error":"private"},
                    {"tool":"https://private", "ok":true, "ms":1},
                    {"tool":"demo.echo", "ok":true, "ms":0}
                ]}),
            )],
            &seen,
        )
        .await;
        let code_mode = code_mode(&server);
        let running: Arc<dyn Turns> = Arc::new(Fixed(Some(Running {
            speaker: None,
            account_approver: None,
            cancel_requested: false,
            caller: None,
            request_id: "exe_1".into(),
            token: Some(TurnToken {
                requester: None,
                token: "t".into(),
                expires_at: now_secs() + 60,
                as_of: None,
            }),
            bot_token: None,
            hands_token: None,
        })));
        let output = execute_on_nanocode(&code_mode, running, None, "return 7").await;
        assert!(output.success);
        assert_eq!(output.output.structured_result(), json!("7"));
        let wire = serde_json::to_value(output.into_wire().unwrap()).unwrap();
        assert_eq!(wire["output"], "7");
        assert_eq!(
            wire["metadata"],
            json!({
                "calls":[
                    {"tool":"slack.post", "ok":false, "ms":3},
                    {"tool":"demo.echo", "ok":true, "ms":0}
                ],
                "trace_scope": "private",
                "personal_access": true
            })
        );
        assert_eq!(seen.lock().unwrap()[0].2["cell_id"], "call-9");
    }

    /// Runs `centaur_execute` the way nanocode does, on its own executor.
    async fn execute_on_nanocode(
        code_mode: &Arc<CodeMode>,
        turns: Arc<dyn Turns>,
        hands: Option<Arc<crate::hands::ThreadHands>>,
        code: &str,
    ) -> ToolOutput {
        let tools = code_mode.tools("thread-1", &turns, hands, None, false, None);
        let input =
            ToolInput::Function(serde_json::value::to_raw_value(&json!({ "code": code })).unwrap());
        let (sender, receiver) = tokio::sync::oneshot::channel();
        std::thread::spawn(move || {
            let runtime = nanocode_executor::Builder::new_multi_thread()
                .enable_all()
                .build()
                .unwrap();
            let execute = tools
                .into_iter()
                .find(|tool| tool.kind() == Kind::Execute)
                .unwrap();
            let output = runtime.block_on(async move {
                let context = ToolContext::new("luna", "session-1", "call-9", &[], usize::MAX);
                execute.execute(input, context).await.unwrap()
            });
            let _ = sender.send(output);
        });
        receiver.await.unwrap()
    }

    /// Without a running turn, or when the running turn has no token, a call
    /// never reaches the executor: no other turn's token stands in.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn a_call_uses_only_the_running_turns_own_token() {
        let seen = Seen::default();
        let server = serve(vec![("/v1/exec", 200, json!({"ok": true}))], &seen).await;
        let code_mode = code_mode(&server);
        for turns in [
            Fixed(None),
            Fixed(Some(Running {
                speaker: None,
                account_approver: None,
                cancel_requested: false,
                caller: None,
                request_id: "exe_2".into(),
                token: None,
                bot_token: None,
                hands_token: None,
            })),
        ] {
            let output = execute_on_nanocode(&code_mode, Arc::new(turns), None, "1").await;
            assert!(!output.success);
            assert_eq!(output.output.structured_result(), json!(UNAVAILABLE));
        }
        assert!(seen.lock().unwrap().is_empty());
    }

    #[test]
    fn the_session_log_journals_only_cells() {
        use nanocode::gates::{ClaudeExtract, GateStateStore, log::MemoryGates};
        use nanocode::turnlog::EffectGate;
        let runtime = nanocode_executor::Builder::new_multi_thread()
            .enable_all()
            .build()
            .unwrap();
        runtime.block_on(async {
            let session_id = uuid::Uuid::now_v7().to_string();
            let facts = crate::worker::gate_facts(
                Arc::new(MemoryGates::new()),
                effects(),
                Arc::new(ClaudeExtract::new(Vec::new())),
            );
            let store = nanocode::session_store(GateStateStore::new(Arc::clone(&facts))).unwrap();
            assert_eq!(facts.effect(tools::SEARCH), EffectClass::None);
            assert_eq!(facts.effect(tools::LOAD), EffectClass::None);
            assert_eq!(facts.effect(tools::EXECUTE), EffectClass::External);
            assert!(facts.effect(tools::EXECUTE).needs_row());
            assert!(!facts.effect(tools::SEARCH).needs_row());
            // The first store in the process starts nanocode's shared store
            // runtime from a task on this runtime. Wait for the store to answer
            // so that task runs before this runtime drops; otherwise later
            // stores in this test binary report "shared durability store
            // stopped".
            assert!(store.summary(&session_id).await.unwrap().is_none());
        });
    }

    #[test]
    fn code_mode_must_be_fully_configured() {
        let (_, public) = keys::pair();
        let all = |name: &str| {
            Some(match name {
                TOKEN_PUBLIC_KEY_ENV => public.clone(),
                EXECUTOR_URL_ENV => "http://executor:8080/".to_owned(),
                _ => return None,
            })
        };
        let setup = Setup::from_lookup(all).unwrap();
        assert_eq!(setup.endpoints.executor_url, "http://executor:8080");

        let error = |lookup: &dyn Fn(&str) -> Option<String>| {
            Setup::from_lookup(lookup).err().unwrap().to_string()
        };
        assert_eq!(
            error(&|name| (name == TOKEN_PUBLIC_KEY_ENV).then(|| public.clone())),
            format!("Code Mode is required; set {EXECUTOR_URL_ENV}")
        );
        assert_eq!(
            error(&|name| (name == EXECUTOR_URL_ENV).then(|| all(name)).flatten()),
            format!("Code Mode is required; set {TOKEN_PUBLIC_KEY_ENV}")
        );
        assert_eq!(
            error(&|_| Some(" ".to_owned())),
            format!("Code Mode is required; set {TOKEN_PUBLIC_KEY_ENV} and {EXECUTOR_URL_ENV}")
        );
        assert!(
            error(&|name| match name {
                TOKEN_PUBLIC_KEY_ENV => Some("junk".to_owned()),
                _ => all(name),
            })
            .starts_with(TOKEN_PUBLIC_KEY_ENV)
        );
    }

    /// A cell carries the thread's hand once it is checked out, and not
    /// before. Which turns may use it is tested with `target_for`.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn execute_attaches_the_checked_out_hand() {
        use crate::hands::{Hands, tests};
        let seen = Seen::default();
        let server = serve(vec![("/v1/exec", 200, json!({"ok": true}))], &seen).await;
        let code_mode = code_mode(&server);
        let api = tests::fake_api(Some(tests::lease_json("prn_ok")), 200, Default::default()).await;
        let hands = Arc::new(
            Hands::new(&format!("http://{api}"), tokio::runtime::Handle::current()).unwrap(),
        );
        let turns: Arc<dyn Turns> = Arc::new(Fixed(Some(Running {
            speaker: None,
            account_approver: None,
            cancel_requested: false,
            caller: None,
            request_id: "exe_1".into(),
            token: Some(TurnToken {
                requester: None,
                token: "cm-tok".into(),
                expires_at: now_secs() + 600,
                as_of: None,
            }),
            bot_token: None,
            hands_token: Some(tests::hands_token("prn_ok", now_secs() + 600)),
        })));
        let thread = hands.thread("thread-1", Arc::clone(&turns));

        execute_on_nanocode(
            &code_mode,
            Arc::clone(&turns),
            Some(Arc::clone(&thread)),
            "1",
        )
        .await;
        let input = ToolInput::Function(serde_json::value::to_raw_value(&json!({})).unwrap());
        let context = ToolContext::new("luna", "session-1", "call-co", &[], usize::MAX);
        assert!(
            thread
                .tool(None)
                .execute(input, context)
                .await
                .unwrap()
                .success
        );
        execute_on_nanocode(&code_mode, turns, Some(thread), "1").await;

        let seen = seen.lock().unwrap();
        assert!(seen[0].2.get("hand").is_none(), "{:?}", seen[0].2);
        assert_eq!(
            seen[1].2["hand"],
            json!({"url": "http://hand.test:7070", "token": "hand-secret"})
        );
    }

    #[tokio::test]
    async fn execute_selects_bot_or_user_token() {
        let seen = Seen::default();
        let server = serve(
            vec![(
                "/v1/exec",
                200,
                json!({"ok": true, "result": 1, "logs": []}),
            )],
            &seen,
        )
        .await;
        let cm = code_mode(&server);
        let mut both = turn(Some(("user-tok", now_secs() + 60)));
        both.bot_token = Some(TurnToken {
            token: "bot-tok".into(),
            expires_at: now_secs() + 60,
            as_of: None,
            requester: None,
        });
        both.hand = Some(HandTarget {
            url: "http://hand.test:7070".into(),
            token: "hand-secret".into(),
        });

        let (default_res, _) = cm
            .call(Kind::Execute, &both, "c1", json!({"code": "return 1"}))
            .await;
        assert!(!default_res.is_error);

        let (user_res, _) = cm
            .call(
                Kind::Execute,
                &both,
                "c2",
                json!({"code": "return 1", "credentials": "user"}),
            )
            .await;
        assert!(!user_res.is_error);

        let (bot_res, _) = cm
            .call(
                Kind::Execute,
                &both,
                "c3",
                json!({"code": "return 1", "credentials": "bot"}),
            )
            .await;
        assert!(!bot_res.is_error);

        let (invalid, _) = cm
            .call(
                Kind::Execute,
                &both,
                "c4",
                json!({"code": "return 1", "credentials": "admin"}),
            )
            .await;
        assert!(invalid.is_error);
        assert!(invalid.text.contains("Invalid arguments"));

        let no_bot = turn(Some(("user-tok", now_secs() + 60)));
        let (missing_bot, _) = cm
            .call(
                Kind::Execute,
                &no_bot,
                "c5",
                json!({"code": "return 1", "credentials": "bot"}),
            )
            .await;
        assert!(missing_bot.is_error);
        assert_eq!(missing_bot.text, BOT_CREDENTIALS_UNAVAILABLE);

        let mut expired_bot = turn(Some(("user-tok", now_secs() + 60)));
        expired_bot.bot_token = Some(TurnToken {
            token: "expired-bot-tok".into(),
            expires_at: now_secs() - 10,
            as_of: None,
            requester: None,
        });
        let (expired_res, _) = cm
            .call(
                Kind::Execute,
                &expired_bot,
                "c6",
                json!({"code": "return 1", "credentials": "bot"}),
            )
            .await;
        assert!(expired_res.is_error);
        assert_eq!(expired_res.text, EXPIRED);

        let seen = seen.lock().unwrap();
        assert_eq!(seen.len(), 3);
        assert_eq!(seen[0].1, "Bearer user-tok");
        assert!(seen[0].2.get("hand").is_some());
        assert_eq!(seen[1].1, "Bearer user-tok");
        assert!(seen[1].2.get("hand").is_some());
        assert_eq!(seen[2].1, "Bearer bot-tok");
        assert!(seen[2].2.get("hand").is_none());
    }

    #[tokio::test]
    async fn execute_schema_exposes_credentials_only_when_enabled() {
        let cm = code_mode("http://127.0.0.1:1");
        let turns: Arc<dyn Turns> = Arc::new(Fixed(None));

        let without = cm.tools("thread-1", &turns, None, None, false, None);
        let exec_without = without
            .into_iter()
            .find(|tool| tool.kind() == Kind::Execute)
            .unwrap();
        assert!(
            exec_without.spec.input_schema["properties"]
                .get("credentials")
                .is_none()
        );

        let with = cm.tools("thread-1", &turns, None, None, true, None);
        let exec_with = with
            .into_iter()
            .find(|tool| tool.kind() == Kind::Execute)
            .unwrap();
        assert_eq!(
            exec_with.spec.input_schema["properties"]["credentials"]["enum"],
            json!(["user", "bot"])
        );
    }

    #[tokio::test]
    async fn claude_preview_image_runs_while_generated_image_is_refused() {
        const SAMPLE_PNG: &str = "iVBORw0KGgoAAAANSUhEUgAAAAEAAAABCAQAAAC1HAwCAAAAC0lEQVR42mNk+A8AAQUBAScY42YAAAAASUVORK5CYII=";
        let seen = Seen::default();
        let server = serve(
            vec![(
                IMAGE_EXEC_PATH,
                200,
                json!({
                    "ok": true,
                    "result": "rendered",
                    "logs": [],
                    "preview": SAMPLE_PNG,
                }),
            )],
            &seen,
        )
        .await;
        let cm = code_mode(&server);
        let turns: Arc<dyn Turns> = Arc::new(Fixed(Some(Running {
            speaker: None,
            account_approver: None,
            cancel_requested: false,
            caller: None,
            request_id: "req-claude".into(),
            token: Some(TurnToken {
                token: "tok-claude".into(),
                expires_at: now_secs() + 600,
                as_of: None,
                requester: None,
            }),
            bot_token: None,
            hands_token: None,
        })));
        let mut exec = cm
            .tools("thread-claude", &turns, None, None, false, None)
            .into_iter()
            .find(|tool| tool.kind() == Kind::Execute)
            .unwrap();
        exec.enable_files("sess-claude", false, true, None, false);

        assert!(
            exec.spec.input_schema["properties"]
                .get("preview_image")
                .is_some()
        );
        assert!(
            exec.spec.input_schema["properties"]
                .get("generated_image")
                .is_none()
        );

        let refused = exec
            .execute(
                ToolInput::Function(
                    serde_json::value::to_raw_value(
                        &json!({"code": "return 1", "generated_image": "img-1"}),
                    )
                    .unwrap(),
                ),
                ToolContext::new("claude", "sess-claude", "call-gen", &[], usize::MAX),
            )
            .await
            .unwrap();
        assert!(!refused.success);
        assert!(matches!(
            refused.output,
            nanocode::tool_contract::ToolOutputBody::Text(ref t) if t == UNAVAILABLE
        ));
        assert!(seen.lock().unwrap().is_empty());

        let preview = exec
            .execute(
                ToolInput::Function(
                    serde_json::value::to_raw_value(
                        &json!({"code": "return 'rendered'", "preview_image": "page-1.png"}),
                    )
                    .unwrap(),
                ),
                ToolContext::new("claude", "sess-claude", "call-prev", &[], usize::MAX),
            )
            .await
            .unwrap();
        assert!(preview.success);
        let nanocode::tool_contract::ToolOutputBody::Content(items) = preview.output else {
            panic!("expected image tool output from preview_image");
        };
        let expected_url = format!("data:image/png;base64,{SAMPLE_PNG}");
        assert!(matches!(
            items.as_slice(),
            [
                nanocode::tool_contract::ToolOutputContent::InputText { .. },
                nanocode::tool_contract::ToolOutputContent::InputImage { image_url, .. }
            ] if image_url == &expected_url
        ));
        assert_eq!(seen.lock().unwrap().len(), 1);
        assert_eq!(seen.lock().unwrap()[0].2["preview_image"], "page-1.png");

        // When preview_images is disabled (e.g. non-workflow threads under
        // COMPLIANCE_ZDR_ENCLAVE), preview_image is omitted from the schema
        // and refused before contacting the executor.
        let mut disabled = cm
            .tools(
                "api:magnify-compliance:case:case_1",
                &turns,
                None,
                None,
                false,
                None,
            )
            .into_iter()
            .find(|tool| tool.kind() == Kind::Execute)
            .unwrap();
        disabled.enable_files("sess-chat", false, false, None, false);
        assert!(
            disabled.spec.input_schema["properties"]
                .get("preview_image")
                .is_none()
        );
        let denied = disabled
            .execute(
                ToolInput::Function(
                    serde_json::value::to_raw_value(
                        &json!({"code": "return 'nope'", "preview_image": "page-1.png"}),
                    )
                    .unwrap(),
                ),
                ToolContext::new("claude", "sess-chat", "call-denied", &[], usize::MAX),
            )
            .await
            .unwrap();
        assert!(!denied.success);
        assert!(matches!(
            denied.output,
            nanocode::tool_contract::ToolOutputBody::Text(ref t) if t == UNAVAILABLE
        ));
        assert_eq!(seen.lock().unwrap().len(), 1);
    }

    #[tokio::test]
    async fn ambient_fetches_snapshot_and_degrades_gracefully_on_failures() {
        use axum::routing::get;

        type SeenHeaders = Arc<Mutex<Vec<(String, Option<String>)>>>;
        let seen: SeenHeaders = Arc::default();
        let seen_ok = Arc::clone(&seen);
        let ok_app = Router::new().route(
            AMBIENT_PATH,
            get(move |headers: HeaderMap| {
                let seen_ok = Arc::clone(&seen_ok);
                async move {
                    let auth = headers
                        .get("authorization")
                        .and_then(|v| v.to_str().ok())
                        .unwrap_or_default()
                        .to_owned();
                    let tp = headers
                        .get("traceparent")
                        .and_then(|v| v.to_str().ok())
                        .map(str::to_owned);
                    seen_ok.lock().unwrap().push((auth, tp));
                    Json(json!({
                        "catalog_revision": "rev_ok",
                        "ambient": "// tools.slack — Slack\ndeclare module \"tools.slack\"{\nfunction post(args:{text:string;});\n}\n",
                        "truncated": false
                    }))
                }
            }),
        );
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let ok_url = format!("http://{}", listener.local_addr().unwrap());
        tokio::spawn(async move { axum::serve(listener, ok_app).await });

        let cm = code_mode(&ok_url);
        let valid_token = TurnToken {
            requester: None,
            token: "tok-ambient".into(),
            expires_at: now_secs() + 600,
            as_of: None,
        };
        let traceparent = "00-4bf92f3577b34da6a3ce929d0e0e4736-00f067aa0ba902b7-01";
        let got = cm
            .ambient(&valid_token, Some(traceparent))
            .await
            .expect("200 ambient response");
        assert_eq!(got.catalog_revision, "rev_ok");
        assert!(!got.truncated);
        assert!(got.ambient.contains("tools.slack"));
        assert_eq!(
            *seen.lock().unwrap(),
            vec![(
                "Bearer tok-ambient".to_owned(),
                Some(traceparent.to_owned())
            )]
        );

        // Expired token never hits the network.
        let expired = TurnToken {
            expires_at: now_secs() - 1,
            ..valid_token.clone()
        };
        assert_eq!(cm.ambient(&expired, None).await, None);
        assert_eq!(seen.lock().unwrap().len(), 1);

        // NUL bytes in payload are rejected for Postgres `text` safety.
        let nul_app = Router::new().route(
            AMBIENT_PATH,
            get(|| async {
                Json(json!({
                    "catalog_revision": "rev_nul",
                    "ambient": "bad\0payload",
                    "truncated": false
                }))
            }),
        );
        let l = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let u = format!("http://{}", l.local_addr().unwrap());
        tokio::spawn(async move { axum::serve(l, nul_app).await });
        assert_eq!(code_mode(&u).ambient(&valid_token, None).await, None);

        // 404 (older executor during rolling deploy) and 500 degrade to None.
        for status in [AxumStatus::NOT_FOUND, AxumStatus::INTERNAL_SERVER_ERROR] {
            let app = Router::new().route(
                AMBIENT_PATH,
                get(move || async move { (status, Json(json!({"error": "nope"}))) }),
            );
            let l = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
            let u = format!("http://{}", l.local_addr().unwrap());
            tokio::spawn(async move { axum::serve(l, app).await });
            assert_eq!(code_mode(&u).ambient(&valid_token, None).await, None);
        }

        // Unreachable executor degrades to None.
        assert_eq!(
            code_mode("http://127.0.0.1:1")
                .ambient(&valid_token, None)
                .await,
            None
        );
    }

    /// Ed25519 test keys, as PEM.
    pub(crate) mod keys {
        use aws_lc_rs::{
            encoding::AsDer,
            signature::{Ed25519KeyPair, KeyPair},
        };
        use base64::Engine as _;

        fn pem(label: &str, der: &[u8]) -> String {
            let encoded = base64::engine::general_purpose::STANDARD.encode(der);
            let lines = encoded
                .as_bytes()
                .chunks(64)
                .map(|line| std::str::from_utf8(line).unwrap())
                .collect::<Vec<_>>()
                .join("\n");
            format!("-----BEGIN {label}-----\n{lines}\n-----END {label}-----\n")
        }

        /// A fresh (private PEM, public PEM) pair.
        pub(crate) fn pair() -> (String, String) {
            let pkcs8 =
                Ed25519KeyPair::generate_pkcs8(&aws_lc_rs::rand::SystemRandom::new()).unwrap();
            let pair = Ed25519KeyPair::from_pkcs8(pkcs8.as_ref()).unwrap();
            let spki = pair.public_key().as_der().unwrap();
            (
                pem("PRIVATE KEY", pkcs8.as_ref()),
                pem("PUBLIC KEY", spki.as_ref()),
            )
        }
    }
}

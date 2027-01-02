//! The nanocode side of the brain. Each Centaur thread is a nanocode session
//! driven by a durable `TurnInbox` over its own session log; the log holds
//! every turn's lifecycle and events. nanocode brings its own executor, so all
//! of this runs on one dedicated thread and the HTTP server talks to it through
//! executor-agnostic channels.

mod dispatch;
#[cfg(test)]
pub(crate) use dispatch::LAST_AGENT_FINISHED;
pub(crate) mod stall;

use base64::{Engine as _, engine::general_purpose::URL_SAFE_NO_PAD};
use centaur_codemode_protocol::token::TurnClaims;
use centaur_session_core::{
    AppChat, ThreadKey,
    dispatch::{Dispatch, Receipt},
};
use std::{
    collections::HashMap,
    future::Future,
    pin::Pin,
    sync::{
        Arc, Mutex, Weak,
        atomic::{AtomicBool, AtomicU64, Ordering},
    },
    time::Duration,
};

use nanocode::{
    ClaudeClient, ClaudeHarness, CodexHarness, Lineage, ModelSelection, ModelTransport, Nanocode,
    OpenAi, Origin, ServiceTier, Thinking, Tools,
    antigravity::{self, AntigravityHarness, GoogleBuilder},
    backend::Prompt,
    claude::{ClaudeEnvironment, ClaudeTools},
    codex::transport::host::{
        self, ConnectedHost, HostConnectRequest, HostError, HostHttpResponse, HostTransport,
    },
    durability::{
        InitialSettings, Migrated, SessionRecord, SessionStore, Sql, SqlAccess, SqlDialect,
        SqlStatement, StateSummary, StoreError,
    },
    gates::{
        AntigravityExtract, ClaudeExtract, CodexExtract, Extract, GateConfig, GateFacts,
        GateStateStore, Policy as GatePolicy, SharedGates, Tools as GateTools, Window,
        log::{
            AtRisk, Codec, Dictionary, LEVEL_MIN, Level, MemoryGates, Session as GateSession,
            SqlGates, ThinkingRetention,
        },
    },
    http,
    session_host::{
        Driven, InboxError, InboxHost, LogEntry, LoggedEvent, MovedQueued, SessionLog, Submission,
        Submitted, TurnInbox, TurnRecord, TurnState,
    },
    tools::ToolExposure,
    turnlog::{EffectClass, EffectGate, Effects},
};
use nanocode_store_sql::{PgOptions, PgPool, PgSql};
use nanocode_store_sqlite::{Sqlite, Synchronous};
use opentelemetry_sdk::trace::SdkTracer;
use serde_json::{Map, Value, json, value::to_raw_value};
use tokio::sync::{mpsc, oneshot, watch};
use tracing::{info, warn};

use crate::{
    activity_summary::ActivityInput,
    admission::{self, Sender, same_principals},
    blocks::{self, Input},
    codemode::{self, CodeMode, Turns},
    hands, otel, prompt, user_input,
};

const PG_CONNECTIONS: usize = 8;
/// How long the inbox batches events before writing them to the log.
const LOG_WINDOW: Duration = Duration::from_millis(20);
/// How long an idle driver waits before checking for more work.
const DRIVE_POLL: Duration = Duration::from_millis(50);
/// Tells a test that a stop has found `exe_late_stop` running.
#[cfg(test)]
pub(crate) static STOP_CHECKED: tokio::sync::Notify = tokio::sync::Notify::const_new();
pub const PAGE_LIMIT: usize = 500;
const PAGE_BYTES: usize = 1024 * 1024;
/// How many times a turn interrupted by a crash is resumed before it fails,
/// so a turn that crashes the brain cannot crash-loop it.
const TURN_RESTARTS: u64 = 3;
const AS_OF_KEY: &str = "centaur.as_of";
const SHARED_FORMAT_KEY: &str = "centaur.shared_room_format";
const SHARED_FORMAT: u64 = 1;

type Error = Box<dyn std::error::Error + Send + Sync>;
type HostFuture<'a, T> = Pin<Box<dyn Future<Output = T> + Send + 'a>>;

#[derive(Clone, Copy, clap::ValueEnum)]
#[value(rename_all = "snake_case")]
pub enum AnthropicAuthMode {
    ApiKey,
    SubscriptionProxy,
}

#[derive(Clone, Copy, clap::ValueEnum)]
#[value(rename_all = "snake_case")]
pub enum CodexAuthMode {
    ApiKey,
    AccessToken,
}

#[derive(Clone, Copy)]
pub struct AllowedBackends {
    pub codex: bool,
    claude: bool,
    google: bool,
}

impl AllowedBackends {
    pub const ALL: Self = Self {
        codex: true,
        claude: true,
        google: true,
    };

    pub fn parse(
        raw: Option<&str>,
        anthropic_base_url: Option<&str>,
    ) -> Result<Self, &'static str> {
        let Some(raw) = raw else { return Ok(Self::ALL) };
        let mut allowed = Self {
            codex: false,
            claude: false,
            google: false,
        };
        for name in raw.split(',').map(str::trim) {
            match name {
                "codex" => allowed.codex = true,
                "claude" => allowed.claude = true,
                antigravity::FAMILY => allowed.google = true,
                _ => return Err("BRAIN_ALLOWED_BACKENDS expects codex, claude or antigravity"),
            }
        }
        if allowed.claude && !allowed.codex && !allowed.google {
            let valid = anthropic_base_url
                .and_then(|base| url::Url::parse(base).ok())
                .is_some_and(|url| {
                    url.scheme() == "https"
                        && url.username().is_empty()
                        && url.password().is_none()
                        && url.query().is_none()
                        && url.fragment().is_none()
                        && url
                            .host_str()
                            .is_some_and(|host| host.trim_end_matches('.') != "api.anthropic.com")
                });
            if !valid {
                return Err(
                    "BRAIN_ALLOWED_BACKENDS=claude requires a custom HTTPS ANTHROPIC_BASE_URL",
                );
            }
        }
        Ok(allowed)
    }

    pub fn check(self, model: &ModelSelection) -> Result<(), &'static str> {
        let permitted = match model.backend.as_str() {
            "codex" => self.codex,
            "claude" => self.claude,
            antigravity::FAMILY => self.google,
            _ => false,
        };
        if permitted {
            Ok(())
        } else {
            Err("model denied by BRAIN_ALLOWED_BACKENDS")
        }
    }
}

#[derive(Clone)]
pub struct Config {
    pub allowed: AllowedBackends,
    pub database_url: Option<String>,
    pub default_model: String,
    pub thinking: String,
    pub codex_fast_models: Vec<String>,
    pub openai: CodexClients,
    pub anthropic_base_url: Option<String>,
    pub anthropic_auth_mode: AnthropicAuthMode,
    pub gemini_base_url: Option<String>,
    /// The Code Mode tools every thread gets.
    pub code_mode: Arc<CodeMode>,
    /// Registers the hand tools on every thread when set.
    pub hands: Option<Arc<hands::Hands>>,
    /// When set, forwards committed turn events to the activity summary worker.
    pub activity_events: Option<mpsc::Sender<ActivityInput>>,
    /// When set, exports OpenTelemetry spans for turns, model calls, and tools.
    pub tracer: Option<SdkTracer>,
    /// Whether to include user prompt and assistant answer text on turn spans.
    pub capture_transcripts: bool,
    /// Whether to include bounded tool call arguments on tool spans.
    pub capture_tool_traces: bool,
}

/// A Centaur thread and the nanocode session that holds it.
#[derive(Clone, Debug)]
pub struct ThreadRef {
    pub key: String,
    pub session_id: String,
    /// The connector snapshot and custom prompt pinned by the first turn.
    /// Empty for neither, `None` until the first turn.
    pub system_prompt: Option<String>,
}

#[allow(clippy::large_enum_variant)]
pub enum Command {
    Dispatch {
        thread: ThreadRef,
        request_id: String,
        client_id: String,
        command: Dispatch,
        reply: oneshot::Sender<Result<Receipt, ThreadError>>,
    },
    Submit {
        thread: ThreadRef,
        request_id: String,
        input_line: Value,
        steer: bool,
        requester: Option<String>,
        /// The turn's verified Code Mode token, kept in its own metadata.
        tool_token: Option<Box<codemode::TurnToken>>,
        /// Optional verified Code Mode token for a named bot's own principal
        /// on 1:1 Slack DMs, kept next to `tool_token`.
        bot_tool_token: Option<Box<codemode::TurnToken>>,
        /// The turn's verified hands token, kept next to the Code Mode token.
        /// It carries the immutable identity a hand is bound to.
        hands_token: Option<codemode::HandsToken>,
        /// Only for steers: the same access, verified and bound to the running
        /// turn, which takes it once the steer has joined it.
        running_tokens: Option<Box<user_input::RefreshedTokens>>,
        /// Optional caller-supplied execution metadata for telemetry attribution.
        metadata: Option<Value>,
        /// Optional wall-clock duration budget for this turn, in milliseconds.
        max_duration_ms: Option<u64>,
        requester_user_id: Option<String>,
        /// Optional W3C `traceparent` header from the caller.
        traceparent: Option<String>,
        reply: oneshot::Sender<Result<SubmitOutcome, ThreadError>>,
    },
    Questions {
        thread: ThreadRef,
        op: user_input::Operation,
        reply: oneshot::Sender<Result<Value, ThreadError>>,
    },
    /// Check a decision's root without opening a thread or driving its queue.
    CheckSharedRoot {
        session_id: String,
        reply: oneshot::Sender<Result<(), ThreadError>>,
    },
    Interrupt {
        thread: ThreadRef,
        /// The only turn to stop. `None` stops whichever turn is running.
        execution_id: Option<String>,
        api_client_id: Option<String>,
        requester: Option<String>,
        reply: oneshot::Sender<Result<Option<String>, ThreadError>>,
    },
    Page {
        thread: ThreadRef,
        cursor: PageCursor,
        reply: oneshot::Sender<Result<Page, ThreadError>>,
    },
    Status {
        thread: ThreadRef,
        input: Option<String>,
        reply: oneshot::Sender<Result<ThreadStatus, ThreadError>>,
    },
    /// Durably append a host-generated event (activity summary or progress
    /// update) to an open thread if `request_id` is still running.
    AppendEvent {
        session_id: String,
        request_id: String,
        event_type: &'static str,
        payload: Value,
        reply: oneshot::Sender<Result<bool, String>>,
    },
}

// A change of speaker never transfers responsibility for rendering the answer.
#[derive(serde::Deserialize)]
struct TurnOrigin {
    caller: Option<centaur_session_core::TurnCaller>,
    speaker: Option<String>,
}

impl TurnOrigin {
    fn parse(metadata: &str) -> Result<Self, String> {
        serde_json::from_str(metadata).map_err(|e| e.to_string())
    }

    fn is_api_client(&self) -> bool {
        matches!(
            self.caller,
            Some(centaur_session_core::TurnCaller::ApiClient(_))
        )
    }
}

/// The turns a thread has not finished, from its durable log.
#[derive(Debug)]
pub struct ThreadStatus {
    pub receipt: Option<centaur_session_core::InputReceipt>,
    pub running: Option<String>,
    pub speaker: Option<String>,
    /// The original ingress remains fixed even if a teammate clears the speaker.
    pub caller: Option<centaur_session_core::TurnCaller>,
    pub queued: Vec<String>,
}

fn awaits_or_joined(record: &TurnRecord) -> Result<bool, String> {
    match record.state {
        TurnState::Queued => Ok(true),
        TurnState::Cancelled => {
            Ok(record.report().map_err(|e| e.to_string())?.get("steered")
                == Some(&Value::Bool(true)))
        }
        TurnState::Running | TurnState::Completed | TurnState::Failed => Ok(false),
    }
}

#[derive(Debug)]
pub struct SubmitOutcome {
    pub status: &'static str,
    pub created: bool,
    pub steered: bool,
    pub model: String,
    pub reasoning: String,
}

#[derive(Debug)]
pub enum ThreadError {
    NotFound,
    Forbidden,
    BadRequest(String),
    Conflict(String),
    Retired,
    NoActiveTurn,
    TargetEnded,
    SeparateTurn,
    Internal(String),
}

impl From<Error> for ThreadError {
    fn from(error: Error) -> Self {
        if error.is::<LegacySession>() {
            Self::Retired
        } else {
            Self::Internal(error.to_string())
        }
    }
}

pub(crate) type ThreadLog = SessionLog<dyn Sql>;

#[derive(Debug)]
struct LegacySession;

impl std::fmt::Display for LegacySession {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("This thread uses an older session format. Start a new thread.")
    }
}

impl std::error::Error for LegacySession {}

fn require_shared_root(record: Option<&SessionRecord>) -> Result<(), Error> {
    if record
        .and_then(|r| r.metadata.get(SHARED_FORMAT_KEY))
        .and_then(Value::as_u64)
        != Some(SHARED_FORMAT)
    {
        return Err(LegacySession.into());
    }
    Ok(())
}

pub enum PageCursor {
    Resume(u64), // Centaur event ID
    After(u64),  // Nanocode log sequence
}

pub struct Page {
    pub session_id: String,
    pub thread_announced: bool,
    pub events: Vec<LoggedEvent>,
    pub next_cursor: u64,
    pub has_more: bool,
    /// Changes whenever the session log gains events.
    pub wake: watch::Receiver<u64>,
}

pub fn spawn(
    config: Config,
    commands: mpsc::UnboundedReceiver<Command>,
) -> std::io::Result<std::thread::JoinHandle<()>> {
    // Owner lists and clicks go directly to Postgres, before a thread is
    // opened. Do not serve them until the old process's waiters are retired.
    let accounts = config.code_mode.account_host.is_some();
    let (ready, started) = std::sync::mpsc::channel();
    let worker = std::thread::Builder::new()
        .name("nanocode".into())
        .spawn(move || {
            let outcome = nanocode_executor::Builder::new_multi_thread()
                .enable_all()
                .build()
                .map_err(Error::from)
                .and_then(|runtime| runtime.block_on(run(config, commands, ready)));
            if let Err(error) = outcome {
                tracing::error!(%error, "nanocode worker stopped");
                std::process::exit(1);
            }
        })?;
    if accounts {
        started.recv().map_err(std::io::Error::other)?;
    }
    Ok(worker)
}

async fn run(
    config: Config,
    mut commands: mpsc::UnboundedReceiver<Command>,
    ready: std::sync::mpsc::Sender<()>,
) -> Result<(), Error> {
    let effects = if config.hands.is_some() {
        hands::effects()
    } else {
        codemode::effects()
    };
    let storage = open_storage(config.database_url.as_deref(), effects).await?;
    if config.code_mode.account_host.is_some() {
        // Brain is the single owner (Recreate). Neither a pending request
        // nor an unclaimed Allow has a surviving recipient after restart.
        storage
            .sql
            .transaction(
                "retire lost approval waiters",
                &[SqlStatement {
                    sql: "UPDATE account_call_approvals SET status = 'cancelled'
                          WHERE status IN ('pending', 'allowed') AND claimed_at IS NULL",
                    params: vec![],
                }],
            )
            .await?;
    }
    let _ = ready.send(());
    let brain = Arc::new(Brain {
        allowed: config.allowed,
        storage,
        default_model: parse_model(&config.default_model)?,
        thinking: config.thinking.parse()?,
        codex_fast_models: config.codex_fast_models,
        openai: config.openai,
        anthropic_base_url: config.anthropic_base_url,
        anthropic_auth_mode: config.anthropic_auth_mode,
        google: google(config.gemini_base_url.as_deref()),
        code_mode: config.code_mode,
        hands: config.hands,
        activity_events: config.activity_events,
        tracer: config.tracer,
        capture_transcripts: config.capture_transcripts,
        capture_tool_traces: config.capture_tool_traces,
        threads: Default::default(),
        opening: Default::default(),
        opened: watch::channel(0).0,
    });
    info!(model = %brain.default_model, thinking = ?brain.thinking, "brain ready");
    while let Some(command) = commands.recv().await {
        let brain = Arc::clone(&brain);
        nanocode_executor::spawn(async move { brain.handle(command).await });
    }
    Ok(())
}

struct Storage {
    sql: Arc<dyn Sql>,
    session_log_migrated: Migrated,
    gates: SharedGates,
    effects: Effects,
    has_legacy_log: bool,
    /// Keeps the ephemeral SQLite directory alive when `BRAIN_DATABASE_URL` is unset.
    _tempdir: Option<tempfile::TempDir>,
}

async fn open_storage(database_url: Option<&str>, effects: Effects) -> Result<Storage, Error> {
    let (sql, session_log_migrated, gates, has_legacy_log, tempdir): (
        Arc<dyn Sql>,
        Migrated,
        SharedGates,
        bool,
        Option<tempfile::TempDir>,
    ) = match database_url {
        #[cfg(test)]
        Some(url) if url.starts_with("sqlite:") => {
            let path = url.trim_start_matches("sqlite:");
            let sqlite = Arc::new(Sqlite::open(
                std::path::Path::new(path),
                Synchronous::Normal,
            )?);
            let migrated = SessionLog::migrate(&*sqlite).await?;
            let gates: SharedGates = Arc::new(MemoryGates::new());
            (sqlite, migrated, gates, false, None)
        }
        Some(url) => {
            let pool = PgPool::new(PgOptions::parse(url)?, PG_CONNECTIONS);
            let pg = Arc::new(PgSql::reading(pool.clone(), pool));
            let gates: SharedGates = Arc::new(SqlGates::log(Arc::clone(&pg)).await?);
            let migrated = SessionLog::migrate(&*pg).await?;
            let has_legacy_log = has_legacy_nanocode_log(&*pg).await?;
            (pg, migrated, gates, has_legacy_log, None)
        }
        None => {
            warn!("BRAIN_DATABASE_URL is unset; sessions do not survive a restart");
            let tempdir = tempfile::tempdir()?;
            let sqlite = Arc::new(Sqlite::open(
                &tempdir.path().join("session_log.sqlite"),
                Synchronous::Normal,
            )?);
            let migrated = SessionLog::migrate(&*sqlite).await?;
            let gates: SharedGates = Arc::new(MemoryGates::new());
            (sqlite, migrated, gates, false, Some(tempdir))
        }
    };
    migrate_brain_tables(sql.as_ref()).await?;
    Ok(Storage {
        sql,
        session_log_migrated,
        gates,
        effects,
        has_legacy_log,
        _tempdir: tempdir,
    })
}

struct Brain {
    allowed: AllowedBackends,
    storage: Storage,
    default_model: ModelSelection,
    thinking: Thinking,
    codex_fast_models: Vec<String>,
    openai: CodexClients,
    anthropic_base_url: Option<String>,
    anthropic_auth_mode: AnthropicAuthMode,
    /// Shared across sessions so `AntigravityHarness`'s internal `OnceCell`
    /// caches and single-flights Vertex AI `Endpoint` / ADC discovery, the
    /// `GoogleAuth` token source, and the HTTP client.
    google: AntigravityHarness,
    code_mode: Arc<CodeMode>,
    hands: Option<Arc<hands::Hands>>,
    activity_events: Option<mpsc::Sender<ActivityInput>>,
    tracer: Option<SdkTracer>,
    capture_transcripts: bool,
    capture_tool_traces: bool,
    threads: Mutex<HashMap<String, Arc<Thread>>>,
    /// Per-session locks so a thread is opened once without serializing
    /// unrelated sessions across DB or network I/O.
    opening: OpeningLocks,
    /// Bumped whenever a thread opens, so an event stream waiting for a
    /// thread's first turn looks again at once.
    opened: watch::Sender<u64>,
}

/// Per-session mutex map that cleans up entries once no caller references them.
#[derive(Default)]
struct OpeningLocks {
    locks: Mutex<HashMap<String, Weak<tokio::sync::Mutex<()>>>>,
}

struct OpeningEntry<'a> {
    lock: Option<Arc<tokio::sync::Mutex<()>>>,
    session_id: String,
    locks: &'a Mutex<HashMap<String, Weak<tokio::sync::Mutex<()>>>>,
}

impl OpeningLocks {
    fn entry(&self, session_id: &str) -> OpeningEntry<'_> {
        let mut locks = self
            .locks
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        let lock = locks
            .get(session_id)
            .and_then(Weak::upgrade)
            .unwrap_or_else(|| {
                let lock = Arc::new(tokio::sync::Mutex::new(()));
                locks.insert(session_id.to_owned(), Arc::downgrade(&lock));
                lock
            });
        OpeningEntry {
            lock: Some(lock),
            session_id: session_id.to_owned(),
            locks: &self.locks,
        }
    }
}

impl OpeningEntry<'_> {
    async fn lock(&self) -> tokio::sync::MutexGuard<'_, ()> {
        self.lock
            .as_ref()
            .expect("opening lock present until drop")
            .lock()
            .await
    }
}

impl Drop for OpeningEntry<'_> {
    fn drop(&mut self) {
        self.lock.take();
        let mut locks = self
            .locks
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        if locks
            .get(&self.session_id)
            .is_some_and(|weak| weak.strong_count() == 0)
        {
            locks.remove(&self.session_id);
        }
    }
}

/// Next action for [`Thread::drive`] after inspecting pending turns.
enum NextTurn {
    Dispatch(String),
    Idle,
    Resume,
    Run(String),
}

/// The interactive tools are part of the Nanocode session. A new turn in a
/// shared room may have a different speaker, client version or grant set.
#[derive(Clone, Copy, Default, Eq, PartialEq)]
struct InteractiveTools {
    questions: bool,
    accounts: bool,
}

impl InteractiveTools {
    fn has_accounts(metadata: Option<&Value>) -> bool {
        metadata
            .and_then(|m| m.get("account_approver"))
            .and_then(|a| a["accounts"].as_array())
            .is_some()
    }

    fn record(self, record: &mut SessionRecord) {
        if self.questions {
            record
                .metadata
                .insert("centaur.supports_user_input".into(), json!(true));
        }
        if self.accounts {
            record
                .metadata
                .insert("centaur.supports_account_calls".into(), json!(true));
        }
    }
}

/// How [`Brain::thread`] may open a thread that is not open yet.
enum Open {
    /// Only a thread whose nanocode session exists: reads never create one.
    Existing,
    /// Create the session if it is new, with this model and thinking level.
    /// Only a submitted turn creates a session, so it starts with the turn's
    /// model and thinking level.
    Create {
        model: Option<ModelSelection>,
        thinking: Option<Thinking>,
        as_of: Option<String>,
        interactive: InteractiveTools,
    },
}

/// The active nanocode runtime/session attached to a Centaur thread.
///
/// A thread's [`ThreadLog`] stays keyed on `Thread::session_id` for life, while
/// `ActiveSession` can switch in-place (for thinking changes) or swap to a child
/// nanocode session carrying the inherited transcript (when switching models or
/// native question tool exposure).
struct ActiveSession {
    interactive: InteractiveTools,
    session_id: String,
    model: ModelSelection,
    initial: Mutex<InitialSettings>,
    store: SessionStore,
    inbox: TurnInbox<ThreadLog>,
    host: Arc<Host>,
    execution: Option<codemode::ExecutionLock>,
    tracer: Option<Arc<otel::ThreadTracer>>,
    /// Kept alive for the inbox's lifetime.
    _runtime: Nanocode,
}

impl ActiveSession {
    fn initial_settings(&self) -> InitialSettings {
        *self
            .initial
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
    }

    fn set_thinking(&self, thinking: Thinking) {
        self.initial
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .thinking = thinking;
        if let Some(tracer) = &self.tracer {
            tracer.set_thinking(thinking.as_str());
        }
    }

    fn set_service_tier(&self, service_tier: ServiceTier) {
        self.initial
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .service_tier = service_tier;
    }
}

struct Active {
    session: Arc<ActiveSession>,
    dispatch: Option<dispatch::Handle>,
}

/// One Centaur thread: a durable [`ThreadLog`] and its active nanocode session.
struct Thread {
    questions: user_input::Questions,
    session_id: String,
    thread_key: String,
    pinned_prompt: Option<String>,
    as_of: Option<String>,
    log: Arc<ThreadLog>,
    wake: watch::Sender<u64>,
    last_forwarded_seq: Arc<AtomicU64>,
    driving: AtomicBool,
    capture_transcripts: bool,
    active: Mutex<Active>,
    /// Settings of the most recently accepted non-steer turn (used as fail-open
    /// defaults when a subsequent turn omits `model` / `reasoning`).
    latest_settings: Mutex<(ModelSelection, InitialSettings)>,
}

impl Thread {
    fn active_session(&self) -> Arc<ActiveSession> {
        Arc::clone(&self.live().session)
    }

    fn live(&self) -> std::sync::MutexGuard<'_, Active> {
        self.active
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
    }

    fn set_active_session(&self, session: Arc<ActiveSession>) {
        self.live().session = session;
    }

    fn latest_settings(&self) -> (ModelSelection, InitialSettings) {
        self.latest_settings
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .clone()
    }

    fn set_latest_settings(&self, model: ModelSelection, initial: InitialSettings) {
        *self
            .latest_settings
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner) = (model, initial);
    }
}

impl Brain {
    async fn handle(self: Arc<Self>, command: Command) {
        match command {
            Command::Dispatch {
                thread,
                request_id,
                client_id,
                command,
                reply,
            } => {
                let result = self
                    .dispatch_command(&thread, request_id, client_id, command)
                    .await;
                let _ = reply.send(result);
            }
            Command::Submit {
                thread,
                request_id,
                input_line,
                steer,
                requester,
                tool_token,
                bot_tool_token,
                hands_token,
                running_tokens,
                metadata,
                max_duration_ms,
                requester_user_id,
                traceparent,
                reply,
            } => {
                let outcome = self
                    .submit(
                        &thread,
                        &request_id,
                        &input_line,
                        steer,
                        requester,
                        tool_token.map(|token| *token),
                        bot_tool_token.map(|token| *token),
                        hands_token,
                        requester_user_id.as_deref(),
                        metadata.as_ref(),
                        max_duration_ms,
                        traceparent.as_deref(),
                        metadata
                            .as_ref()
                            .and_then(|m| m["steer_execution_id"].as_str()),
                    )
                    .await;
                // The steer is already part of the turn, so failing to renew
                // the turn's access does not undo it.
                if outcome.as_ref().is_ok_and(|outcome| outcome.steered)
                    && let Some(fresh) = &running_tokens
                    && let Some(joined) = self.open_thread(&thread.session_id)
                    && let Some((_, claims)) = &fresh.tool_token
                    && let Err(error) =
                        admission::renew(&joined.log, &claims.execution_id, fresh).await
                {
                    warn!(session_id = %thread.session_id, %error, "could not renew the steered turn's tokens");
                }
                let _ = reply.send(outcome);
            }
            Command::CheckSharedRoot { session_id, reply } => {
                let result = load_record(self.storage.sql.as_ref(), &session_id)
                    .await
                    .and_then(|root| require_shared_root(root.as_ref()));
                let _ = reply.send(result.map_err(ThreadError::from));
            }
            Command::Questions { thread, op, reply } => {
                let result = match self.thread(&thread, Open::Existing).await {
                    Ok(Some(thread)) => thread.questions.api(op).await,
                    Ok(None) if matches!(op, user_input::Operation::List) => {
                        Ok(json!({ "requests": [] }))
                    }
                    Ok(None) => Err(ThreadError::NotFound),
                    Err(e) => Err(e.into()),
                };
                let _ = reply.send(result);
            }
            Command::Interrupt {
                thread,
                execution_id,
                api_client_id,
                requester,
                reply,
            } => {
                let outcome = match self.thread(&thread, Open::Existing).await {
                    Ok(Some(thread)) => {
                        thread
                            .interrupt(execution_id, api_client_id, requester)
                            .await
                    }
                    Ok(None) => Ok(None),
                    Err(error) => Err(error.into()),
                };
                let _ = reply.send(outcome);
            }
            Command::Status {
                thread,
                input,
                reply,
            } => {
                let outcome = match self.thread(&thread, Open::Existing).await {
                    Ok(Some(thread)) => thread.status(input).await.map_err(ThreadError::Internal),
                    Ok(None) => Ok(ThreadStatus {
                        receipt: None,
                        running: None,
                        speaker: None,
                        caller: None,
                        queued: Vec::new(),
                    }),
                    Err(error) => Err(error.into()),
                };
                let _ = reply.send(outcome);
            }
            Command::Page {
                thread,
                cursor,
                reply,
            } => {
                // Subscribed first, so a thread opening after the lookup
                // still wakes the stream.
                let opened = self.opened.subscribe();
                let outcome = match self.thread(&thread, Open::Existing).await {
                    Ok(Some(open)) => open
                        .page(&self.code_mode, cursor)
                        .await
                        .map_err(ThreadError::Internal),
                    // No turn yet, so no events. The stream looks again when
                    // a thread opens.
                    Ok(None) => Ok(Page {
                        session_id: thread.session_id.clone(),
                        events: Vec::new(),
                        thread_announced: false,
                        next_cursor: match cursor {
                            PageCursor::After(seq) => seq,
                            PageCursor::Resume(_) => 0,
                        },
                        has_more: false,
                        wake: opened,
                    }),
                    Err(error) => Err(error.into()),
                };
                let _ = reply.send(outcome);
            }
            Command::AppendEvent {
                session_id,
                request_id,
                event_type,
                payload,
                reply,
            } => {
                let outcome = match self.open_thread(&session_id) {
                    Some(thread) => thread.append_event(&request_id, event_type, payload).await,
                    None => Ok(false),
                };
                let _ = reply.send(outcome);
            }
        }
    }

    #[allow(clippy::too_many_arguments)]
    async fn submit(
        self: &Arc<Self>,
        thread_ref: &ThreadRef,
        request_id: &str,
        input_line: &Value,
        steer: bool,
        requester: Option<String>,
        tool_token: Option<codemode::TurnToken>,
        bot_tool_token: Option<codemode::TurnToken>,
        hands_token: Option<codemode::HandsToken>,
        requester_user_id: Option<&str>,
        caller_metadata: Option<&Value>,
        max_duration_ms: Option<u64>,
        traceparent: Option<&str>,
        expected_execution: Option<&str>,
    ) -> Result<SubmitOutcome, ThreadError> {
        let line = serde_json::to_string(input_line)
            .map_err(|error| ThreadError::BadRequest(error.to_string()))?;
        let turn = match blocks::parse(&line).map_err(ThreadError::BadRequest)? {
            Input::User(turn) => *turn,
            _ => {
                return Err(ThreadError::BadRequest(
                    "input_line must be a user line".into(),
                ));
            }
        };
        let model = turn
            .model
            .as_deref()
            .and_then(|model| parse_model(model).ok());
        if let Some(model) = &model {
            self.allowed
                .check(model)
                .map_err(|message| ThreadError::BadRequest(message.into()))?;
        }
        let thinking = turn
            .reasoning
            .as_deref()
            .map(str::trim)
            .filter(|s| !s.is_empty())
            .and_then(|s| s.parse::<Thinking>().ok());
        let as_of = tool_token.as_ref().and_then(|token| token.as_of.clone());
        let open = if steer {
            Open::Existing
        } else {
            Open::Create {
                model: model.clone(),
                thinking,
                as_of,
                interactive: InteractiveTools {
                    questions: requester_user_id.is_some(),
                    accounts: InteractiveTools::has_accounts(caller_metadata),
                },
            }
        };
        let Some(thread) = self
            .thread(thread_ref, open)
            .await
            .map_err(ThreadError::from)?
        else {
            return Err(if steer {
                ThreadError::NoActiveTurn
            } else {
                ThreadError::Internal("the thread's system prompt is not pinned".into())
            });
        };
        let outcome = thread
            .submit(
                request_id,
                turn.prompt,
                turn.images,
                &thread_ref.key,
                steer,
                requester,
                tool_token,
                bot_tool_token,
                hands_token,
                requester_user_id,
                caller_metadata,
                max_duration_ms,
                turn.model.as_deref(),
                model,
                thinking,
                self.thinking,
                &self.codex_fast_models,
                traceparent,
                &turn.goal_text,
                turn.client_user_message_id.as_deref(),
                expected_execution,
            )
            .await?;
        if outcome.created
            && let Some(tx) = &self.activity_events
        {
            let _ = tx.try_send(ActivityInput::turn_goal(
                thread.session_id.clone(),
                request_id.to_owned(),
                &turn.goal_text,
            ));
        }
        thread.drive(self, thread_ref);
        Ok(outcome)
    }

    /// The open thread, opening it (and resuming its pending turns) if needed.
    /// `None` when `open` is [`Open::Existing`] and the thread has no session
    /// yet. A thread whose system prompt is not pinned has never had a turn,
    /// so it has none either.
    async fn thread(
        self: &Arc<Self>,
        thread: &ThreadRef,
        open: Open,
    ) -> Result<Option<Arc<Thread>>, Error> {
        let session_id = thread.session_id.clone();
        if let Some(open) = self.open_thread(&session_id) {
            return Ok(Some(open));
        }
        let Some(system_prompt) = thread.system_prompt.as_deref() else {
            return Ok(None);
        };
        let opening = self.opening.entry(&session_id);
        let _opening = opening.lock().await;
        if let Some(open) = self.open_thread(&session_id) {
            return Ok(Some(open));
        }
        let pinned_prompt = prompt::custom(Some(system_prompt));
        let Some(opened) = self
            .open(&session_id, &thread.key, open, pinned_prompt)
            .await?
        else {
            return Ok(None);
        };
        let opened = Arc::new(opened);
        self.threads
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .insert(session_id, Arc::clone(&opened));
        self.opened.send_modify(|count| *count += 1);
        opened.drive(self, thread);
        Ok(Some(opened))
    }

    fn open_thread(&self, session_id: &str) -> Option<Arc<Thread>> {
        self.threads
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .get(session_id)
            .cloned()
    }

    /// Open a thread's session with its pinned system prompt, or
    /// `None` for [`Open::Existing`] when the session does not exist.
    async fn open(
        &self,
        session_id: &str,
        thread_key: &str,
        open: Open,
        pinned_prompt: Option<String>,
    ) -> Result<Option<Thread>, Error> {
        let interactive = match &open {
            Open::Create { interactive, .. } => *interactive,
            Open::Existing => InteractiveTools::default(),
        };
        let initial_as_of = match &open {
            Open::Create { as_of, .. } => as_of.clone(),
            Open::Existing => None,
        };
        let log = Arc::new(SessionLog::new(
            Arc::clone(&self.storage.sql),
            session_id,
            &self.storage.session_log_migrated,
        ));
        // Recovery follows a turn's model switch and can resume pending work
        // even on a read. Only the original root can attest to the whole room.
        let shared = ThreadKey::parse(thread_key)?.is_shared_room();
        let sql = self.storage.sql.as_ref();
        let root = load_record(sql, session_id).await?;
        let recovered = if shared && root.is_none() {
            if self.storage.has_prior_history(session_id).await? {
                return Err(LegacySession.into());
            }
            None
        } else {
            if shared {
                require_shared_root(root.as_ref())?;
            }
            active_session_for_thread(&log, sql, root.as_ref(), self.thinking).await?
        };
        let (
            active_session_id,
            session_model,
            initial,
            latest_model,
            latest_initial,
            recovered_as_of,
        ) = match recovered {
            Some(recovered) => (
                recovered.active_session_id,
                recovered.active_model,
                recovered.active_initial,
                recovered.latest_model,
                recovered.latest_initial,
                recovered.as_of,
            ),
            None => {
                if self
                    .storage
                    .gates
                    .tip(&GateSession::new(session_id))
                    .await?
                    .is_some()
                {
                    if shared {
                        return Err(LegacySession.into());
                    }
                    return Err(format!(
                        "session {session_id} has gate history without a persisted summary"
                    )
                    .into());
                }
                match open {
                    Open::Create {
                        model,
                        thinking,
                        as_of,
                        ..
                    } => {
                        let model = model.unwrap_or_else(|| self.default_model.clone());
                        let settings = InitialSettings {
                            thinking: resolve_thinking(&model, thinking, self.thinking),
                            service_tier: codex_tier(&model, &self.codex_fast_models),
                        };
                        (
                            session_id.to_owned(),
                            model.clone(),
                            settings,
                            model,
                            settings,
                            as_of,
                        )
                    }
                    Open::Existing => return Ok(None),
                }
            }
        };
        self.allowed.check(&latest_model)?;
        if shared && root.is_none() {
            // Only Open::Create on an empty room reaches here. Never upgrade
            // an existing record, even if another process won the insert.
            let mut fresh = SessionRecord::root(session_id, session_model.clone(), None);
            fresh.initial = Some(initial);
            interactive.record(&mut fresh);
            fresh
                .metadata
                .insert(SHARED_FORMAT_KEY.into(), json!(SHARED_FORMAT));
            if let Some(as_of) = &initial_as_of {
                fresh.metadata.insert(AS_OF_KEY.into(), json!(as_of));
            }
            save_record(sql, &fresh, false).await?;
            require_shared_root(load_record(sql, session_id).await?.as_ref())?;
        }
        let (history, mut durable) = user_input::History::load(&log).await?;
        if durable == 0
            && !shared
            && self.storage.has_legacy_log
            && has_legacy_session(self.storage.sql.as_ref(), session_id).await?
        {
            durable = seed_cutover_seq(&log).await?;
        }
        let persisted = match recovered_as_of {
            Some(as_of) => Some(as_of),
            None => persisted_as_of(&log).await,
        };
        let as_of = persisted.or(initial_as_of);
        // Everything already in the log is durable; later events become
        // visible only once the host has committed them.
        let (wake, _) = watch::channel(durable);
        let last_forwarded_seq = Arc::new(AtomicU64::new(durable));
        let questions =
            user_input::Questions::start(log.clone(), wake.clone(), history, as_of.clone()).await?;
        let active = self
            .build_session(
                session_id,
                &active_session_id,
                thread_key,
                session_model,
                initial,
                as_of.as_deref(),
                pinned_prompt.as_deref(),
                Arc::clone(&log),
                wake.clone(),
                Arc::clone(&last_forwarded_seq),
                &questions,
                interactive,
                None,
            )
            .await?;
        if let Some(seq) =
            fail_exhausted_restarts(self.storage.sql.as_ref(), &log, session_id).await?
        {
            wake.send_if_modified(|latest| {
                let newer = seq > *latest;
                *latest = (*latest).max(seq);
                newer
            });
        }
        info!(
            session_id,
            active_session_id = %active.session_id,
            pinned_prompt = pinned_prompt.is_some(),
            "opened session"
        );
        Ok(Some(Thread {
            questions,
            session_id: session_id.to_owned(),
            thread_key: thread_key.to_owned(),
            pinned_prompt,
            as_of,
            log,
            wake,
            last_forwarded_seq,
            driving: AtomicBool::new(false),
            capture_transcripts: self.tracer.is_some() && self.capture_transcripts,
            active: Mutex::new(Active {
                session: Arc::new(active),
                dispatch: None,
            }),
            latest_settings: Mutex::new((latest_model, latest_initial)),
        }))
    }

    #[allow(clippy::too_many_arguments)]
    async fn build_session(
        &self,
        thread_session_id: &str,
        nanocode_session_id: &str,
        thread_key: &str,
        session_model: ModelSelection,
        initial: InitialSettings,
        as_of: Option<&str>,
        pinned_prompt: Option<&str>,
        log: Arc<ThreadLog>,
        wake: watch::Sender<u64>,
        last_forwarded_seq: Arc<AtomicU64>,
        questions: &user_input::Questions,
        interactive: InteractiveTools,
        override_record: Option<SessionRecord>,
    ) -> Result<ActiveSession, Error> {
        self.allowed.check(&session_model)?;
        if initial.service_tier == ServiceTier::Fast
            && self.openai.default.auth_mode() != nanocode::oai::OpenAiAuthMode::ChatGpt
        {
            return Err("resuming a Fast thread requires Codex subscription auth".into());
        }
        let existing = load_record(self.storage.sql.as_ref(), nanocode_session_id).await?;
        let interactive = existing
            .as_ref()
            .map_or(interactive, |record| InteractiveTools {
                questions: record
                    .metadata
                    .get("centaur.supports_user_input")
                    .and_then(Value::as_bool)
                    == Some(true),
                accounts: record
                    .metadata
                    .get("centaur.supports_account_calls")
                    .and_then(Value::as_bool)
                    == Some(true),
            });
        let questions_enabled = interactive.questions;
        let app_chat = ThreadKey::parse(thread_key)
            .ok()
            .and_then(|key| key.app_chat());
        let (facts, store) = self.storage.open_session_store(&session_model)?;
        let bot_credentials = blocks::is_named_bot_slack_dm(thread_key);
        let hands_on = self.hands.is_some() && as_of.is_none();
        let session_thinking = initial.thinking;
        // Direct function tools. By default nanocode offers only its own code
        // mode (`exec`, calling the tools from JavaScript) and refuses direct
        // calls.
        let mut tools = Tools::builder()
            .without_defaults()
            .effect_gate(Arc::clone(&facts) as Arc<dyn EffectGate>)
            .exposure(ToolExposure::DirectOnly);
        let tracer = self.tracer.clone().map(|tracer| {
            Arc::new(otel::ThreadTracer::new(
                tracer,
                thread_key,
                thread_session_id,
                session_model.as_str(),
                session_model.backend.as_str(),
                session_thinking.as_str(),
                self.capture_transcripts,
                self.capture_tool_traces,
            ))
        });
        let turns: Arc<dyn codemode::Turns> = log.clone();
        // Codex polls an entire batch even for tools that opt out of parallel calls.
        // Only checkout and cells share mutable state. Discovery can run alongside them.
        let execution = session_model
            .as_codex()
            .is_some()
            .then(codemode::ExecutionLock::default);
        let hands = self
            .hands
            .as_ref()
            .filter(|_| hands_on)
            .map(|hands| hands.thread(thread_key, Arc::clone(&turns)));
        let images = self
            .openai
            .subscription
            .as_ref()
            .filter(|_| as_of.is_none() && session_model.as_str() == "gpt-6.3-astra");
        let claude_preview = session_model.backend.as_str() == "claude"
            && crate::reply_files::claude_preview_allowed(
                crate::reply_files::compliance_zdr_enclave(),
                thread_key,
            );
        let preview_images = as_of.is_none() && (images.is_some() || claude_preview);
        let preview_max_data_url_bytes = (claude_preview && images.is_none())
            .then_some(crate::images::CLAUDE_PREVIEW_MAX_DATA_URL_BYTES);
        let delivery = crate::reply_files::Delivery::new(thread_key, as_of);
        for mut tool in self.code_mode.tools(
            thread_key,
            &turns,
            hands.clone(),
            tracer.clone(),
            bot_credentials,
            execution.as_ref(),
        ) {
            tool.enable_files(
                nanocode_session_id,
                images.is_some(),
                preview_images,
                preview_max_data_url_bytes,
                delivery == crate::reply_files::Delivery::Automatic,
            );
            tools = tools.tool(tool);
        }
        if interactive.accounts
            && as_of.is_none()
            && (thread_key.starts_with("slack:") || app_chat.is_some())
            && let Some(host) = self.code_mode.account_host.clone()
        {
            tools = tools.tool(crate::account_calls::AccountTool {
                mode: self.code_mode.clone(),
                host,
                log: turns.clone(),
                questions: questions.clone(),
                thread: thread_key.to_owned(),
                scope: thread_session_id.to_owned(),
                session: nanocode_session_id.to_owned(),
            });
        }
        let mut model_client = self.openai.default.clone();
        if let Some(client) = images {
            let slot = execution.clone().ok_or("Astra requires a Codex thread")?;
            model_client = subscription_model(client.clone(), Some(slot.clone()))?;
            tools = tools.tool(crate::images::Generate {
                turns,
                execution: slot,
                backend: crate::images::backend(client.clone()),
            });
        }
        if let Some(hands) = &hands {
            tools = tools.tool(hands.tool(execution.clone()));
        }
        if questions_enabled {
            tools = tools.tool(questions.tool(nanocode_session_id));
        }
        let tools = tools.build()?;
        let instructions: Arc<str> = prompt::compose_with_user_input(
            pinned_prompt,
            hands_on,
            as_of,
            bot_credentials,
            questions_enabled,
            app_chat == Some(AppChat::Personal),
            delivery,
        )
        .into();
        // Nanocode installs native defaults for missing Codex/Claude harnesses.
        // Guard their builders too, including subagents and restored sessions.
        let allowed = self.allowed;
        let mut builder = Nanocode::builder()
            .openai(
                CodexHarness::new(model_client)
                    .direct_subagents(true)
                    .configure({
                        let instructions = Arc::clone(&instructions);
                        move |builder| {
                            if !allowed.codex {
                                return Err(nanocode::NanocodeError::InvalidRequest(
                                    "Codex disabled".into(),
                                ));
                            }
                            Ok(builder
                                .service_tier(initial.service_tier)
                                .additional_instructions(Arc::clone(&instructions)))
                        }
                    }),
            )
            .claude(claude(
                allowed.claude,
                self.anthropic_base_url.as_deref(),
                self.anthropic_auth_mode,
                Arc::clone(&instructions),
                as_of,
            ))
            .tools(tools)
            .without_cua()
            .runner_management(false)
            .thinking(session_thinking)
            .durability(store.clone())
            .gate_turns(facts);
        if allowed.google {
            builder = builder.google(self.google.clone());
        }
        if session_model.backend.as_str() == antigravity::FAMILY {
            builder = builder.model_instructions(session_model.clone(), instructions);
        }
        let runtime = builder.build_async().await?;
        let host = Arc::new(Host {
            code_mode: self.code_mode.clone(),
            thread_key: thread_key.to_owned(),
            log: Arc::clone(&log),
            questions: questions.clone(),
            wake,
            last_forwarded_seq,
            session_id: thread_session_id.to_owned(),
            activity_events: self.activity_events.clone(),
            tracer: tracer.clone(),
        });
        let has_override = override_record.is_some();
        let mut record = match (override_record, existing.clone()) {
            (Some(record), _) => record,
            (None, Some(mut record)) => {
                if record.initial.is_none() {
                    record.initial = Some(initial);
                }
                record
            }
            (None, None) => {
                let mut record =
                    SessionRecord::root(nanocode_session_id, session_model.clone(), None);
                record.initial = Some(initial);
                record
            }
        };
        interactive.record(&mut record);
        if let Some(as_of) = as_of {
            record.metadata.insert(AS_OF_KEY.to_owned(), json!(as_of));
        }
        let needs_overwrite = has_override
            || existing
                .as_ref()
                .is_some_and(|prev| !prev.metadata.contains_key(AS_OF_KEY) && as_of.is_some());
        if existing.is_none() || needs_overwrite {
            save_record(self.storage.sql.as_ref(), &record, existing.is_some()).await?;
        }
        let inbox_host: Arc<dyn InboxHost> = host.clone();
        let (inbox, pump) = TurnInbox::open(
            (*runtime).clone(),
            &store,
            record,
            log,
            inbox_host,
            LOG_WINDOW,
        )
        .await?;
        nanocode_executor::spawn(pump);
        Ok(ActiveSession {
            interactive,
            session_id: nanocode_session_id.to_owned(),
            model: session_model,
            initial: Mutex::new(initial),
            store,
            inbox,
            host,
            execution,
            tracer,
            _runtime: runtime,
        })
    }

    /// Before running the next queued turn, apply any per-turn thinking or
    /// model switch requested by that turn. Returns the exact action the driver
    /// should take so `TurnInbox::drive` never picks up an unprepared turn.
    /// Fails open to the active session if applying the change fails.
    async fn prepare_next_turn(&self, thread: &Thread) -> NextTurn {
        let Ok(pending) = thread.log.pending().await else {
            // Never hand an unidentified dispatch to the ordinary tool-enabled inbox.
            return NextTurn::Idle;
        };
        if pending.is_empty() {
            let active = thread.active_session();
            if active
                .store
                .pending_turns(&active.session_id)
                .await
                .is_ok_and(|turns| !turns.is_empty())
            {
                return NextTurn::Resume;
            }
            return NextTurn::Idle;
        }
        let next = pending
            .iter()
            .find(|record| record.state == TurnState::Running)
            .unwrap_or(&pending[0]);
        if dispatch::is_dispatch(next.metadata.get()) {
            return NextTurn::Dispatch(next.request_id.clone());
        }
        if next.state == TurnState::Running {
            return NextTurn::Resume;
        }
        let next_id = next.request_id.clone();
        let Some((target_model, target_initial)) = turn_session_settings(next.metadata.get())
        else {
            return NextTurn::Run(next_id);
        };
        let active = thread.active_session();
        // A steer stays queued until the inbox that accepted it can withdraw it.
        // Switching sessions first would lose the receipt and run it again.
        for record in &pending {
            match active.inbox.steering(&record.request_id).await {
                // Withdraw this receipt before configuring an earlier queued
                // turn. That turn may need a different model or question tool.
                Ok(true) => return NextTurn::Run(record.request_id.clone()),
                Ok(false) => {}
                Err(error) => {
                    warn!(
                        session_id = %thread.session_id,
                        execution_id = %record.request_id,
                        %error,
                        "could not check steer receipt; resuming the active session"
                    );
                    return NextTurn::Resume;
                }
            }
        }
        let active_initial = active.initial_settings();
        let interactive = InteractiveTools {
            questions: user_input::requester(next.metadata.get()).is_some(),
            accounts: InteractiveTools::has_accounts(
                serde_json::from_str(next.metadata.get()).ok().as_ref(),
            ),
        };
        let bridge = match dispatch::bridge(thread).await {
            Ok(messages) => messages,
            Err(error) => {
                warn!(%error, "could not load recent dispatch answers");
                return Self::fail_unconfigured(
                    thread,
                    &next_id,
                    "could not load conversation history",
                )
                .await;
            }
        };
        if bridge.is_empty() && target_model == active.model && active.interactive == interactive {
            if target_initial.thinking != active_initial.thinking {
                match active
                    .inbox
                    .agent()
                    .set_thinking(target_initial.thinking)
                    .await
                {
                    Ok(()) => {
                        active.set_thinking(target_initial.thinking);
                        info!(
                            session_id = %thread.session_id,
                            model = %active.model,
                            from_thinking = ?active_initial.thinking,
                            to_thinking = ?target_initial.thinking,
                            "updated nanocode session thinking"
                        );
                    }
                    Err(error) => {
                        warn!(
                            session_id = %thread.session_id,
                            model = %active.model,
                            thinking = ?target_initial.thinking,
                            %error,
                            "failed to update nanocode session thinking; keeping prior setting"
                        );
                    }
                }
            }
            if target_initial.service_tier != active_initial.service_tier {
                match active
                    .inbox
                    .agent()
                    .set_service_tier(target_initial.service_tier)
                    .await
                {
                    Ok(()) => active.set_service_tier(target_initial.service_tier),
                    Err(error) => {
                        warn!(
                            session_id = %thread.session_id,
                            model = %active.model,
                            service_tier = ?target_initial.service_tier,
                            %error,
                            "failed to update nanocode service tier; keeping prior setting"
                        );
                    }
                }
            }
            return NextTurn::Run(next_id);
        }
        if let Err(error) = self
            .switch_session(
                thread,
                &active,
                &next_id,
                (&target_model, target_initial),
                interactive,
                &bridge,
            )
            .await
        {
            if !bridge.is_empty()
                || interactive != active.interactive
                || self.allowed.check(&target_model).is_err()
            {
                // Never run a denied queued model on the previous session.
                return Self::fail_unconfigured(
                    thread,
                    &next_id,
                    "could not configure this turn's model or question tool",
                )
                .await;
            }
            warn!(
                session_id = %thread.session_id,
                from_model = %active.model,
                to_model = %target_model,
                %error,
                "failed to switch nanocode session model; keeping prior session"
            );
        }
        NextTurn::Run(next_id)
    }

    async fn fail_unconfigured(thread: &Thread, id: &str, message: &str) -> NextTurn {
        let fields = Map::from_iter([("error".into(), json!(message))]);
        match thread.log.finish(id, TurnState::Failed, &fields).await {
            Ok(Some((_, event))) => thread.wake(event.seq),
            Ok(None) => {}
            Err(failure) => warn!(%failure, "could not finish unconfigured turn"),
        }
        NextTurn::Idle
    }

    async fn switch_session(
        &self,
        thread: &Thread,
        active: &ActiveSession,
        request_id: &str,
        (target_model, target_initial): (&ModelSelection, InitialSettings),
        interactive: InteractiveTools,
        bridge: &[nanocode_types_core::PromptMessage],
    ) -> Result<(), Error> {
        let sql = self.storage.sql.as_ref();
        // Nanocode checkpoints retain tool definitions. A capability change
        // needs the same fresh tool catalog and inherited transcript as a model switch.
        let next_session_id = switched_session_id(&thread.session_id, request_id);
        let override_record = if load_record(sql, &next_session_id).await?.is_some() {
            None
        } else {
            let _ = active.inbox.agent().flush().await;
            let mut transcript = active.inbox.agent().transcript().await?;
            transcript.extend_from_slice(bridge);
            let parent_lineage = match load_record(sql, &active.session_id).await? {
                Some(parent) => parent.lineage,
                None => Lineage::root(&active.session_id),
            };
            let mut record =
                SessionRecord::root(next_session_id.clone(), target_model.clone(), None)
                    .with_lineage(Lineage::child_of(
                        &parent_lineage,
                        &active.session_id,
                        Origin::Fork,
                    ))
                    .with_inherited_transcript(transcript);
            record.initial = Some(target_initial);
            Some(record)
        };
        let next_active = self
            .build_session(
                &thread.session_id,
                &next_session_id,
                &thread.thread_key,
                target_model.clone(),
                target_initial,
                thread.as_of.as_deref(),
                thread.pinned_prompt.as_deref(),
                Arc::clone(&thread.log),
                thread.wake.clone(),
                Arc::clone(&thread.last_forwarded_seq),
                &thread.questions,
                interactive,
                override_record,
            )
            .await?;
        thread.set_active_session(Arc::new(next_active));
        if let Some(execution) = &active.execution {
            execution.clear();
        }
        let _ = active.inbox.shutdown().await;
        info!(
            session_id = %thread.session_id,
            from_session_id = %active.session_id,
            to_session_id = %next_session_id,
            from_model = %active.model,
            to_model = %target_model,
            thinking = ?target_initial.thinking,
            "switched nanocode session model"
        );
        Ok(())
    }
}

/// The claims of a token that was verified before it was stored.
fn token_claims(token: &str) -> Option<TurnClaims> {
    let payload = token.split('.').nth(1)?;
    serde_json::from_slice(&URL_SAFE_NO_PAD.decode(payload).ok()?).ok()
}

/// Refuse a steer that would run on its own with less access than the turn it
/// was meant for, with someone else's, or with another turn's. Its tokens must
/// all name its own request, and the principals of the running turn.
fn check_steer_tokens(
    request_id: &str,
    requester: Option<&str>,
    running: &codemode::Running,
    tool: Option<&codemode::TurnToken>,
    bot: Option<&codemode::TurnToken>,
    hands: Option<&codemode::HandsToken>,
) -> Result<(), &'static str> {
    if (running.token.is_some() && tool.is_none())
        || (running.bot_token.is_some() && bot.is_none())
        || (running.hands_token.is_some() && hands.is_none())
    {
        return Err("steer has no access of its own");
    }
    let Some(tool) = tool else {
        return if bot.is_none() && hands.is_none() {
            Ok(())
        } else {
            Err("steer tokens do not belong together")
        };
    };
    if tool.requester.as_deref() != requester {
        return Err("steer token names another requester");
    }
    let own = |token: &str| token_claims(token).filter(|claims| claims.execution_id == request_id);
    let Some(claims) = own(&tool.token) else {
        return Err("steer token names another execution");
    };
    // The bot and hands tokens name one principal and nobody else.
    let bound = |token: &str, principal: &str| {
        own(token).is_some_and(|other| {
            other.requester.is_none()
                && same_principals(
                    &other,
                    &TurnClaims {
                        sub: principal.to_owned(),
                        fallback_principal: None,
                        ..claims.clone()
                    },
                )
        })
    };
    let bot_matches = match (bot, &claims.fallback_principal) {
        (None, None) => true,
        (Some(bot), Some(principal)) => bound(&bot.token, principal),
        _ => false,
    };
    if !bot_matches || !hands.is_none_or(|hands| bound(&hands.token, &claims.sub)) {
        return Err("steer tokens do not belong together");
    }
    let same_principals = running.token.as_ref().is_none_or(|token| {
        // Another person may join, so `admit` decides about the requester.
        token_claims(&token.token).is_some_and(|running| same_principals(&running, &claims))
    }) && running
        .hands_token
        .as_ref()
        .is_none_or(|hands| hands.principal == claims.sub);
    if !same_principals {
        return Err("steer token names another principal");
    }
    Ok(())
}

impl Thread {
    #[allow(clippy::too_many_arguments)]
    async fn submit(
        &self,
        request_id: &str,
        prompt: Prompt,
        images: blocks::ImageBudget,
        thread_key: &str,
        steer: bool,
        requester: Option<String>,
        tool_token: Option<codemode::TurnToken>,
        bot_tool_token: Option<codemode::TurnToken>,
        hands_token: Option<codemode::HandsToken>,
        requester_user_id: Option<&str>,
        caller_metadata: Option<&Value>,
        max_duration_ms: Option<u64>,
        requested_model_raw: Option<&str>,
        requested_model: Option<ModelSelection>,
        requested_thinking: Option<Thinking>,
        default_thinking: Thinking,
        codex_fast_models: &[String],
        traceparent: Option<&str>,
        goal_text: &str,
        client_user_message_id: Option<&str>,
        expected_execution: Option<&str>,
    ) -> Result<SubmitOutcome, ThreadError> {
        if self.as_of.as_deref() != tool_token.as_ref().and_then(|t| t.as_of.as_deref()) {
            return Err(ThreadError::BadRequest(
                "turn as_of does not match the session's pinned cutoff".into(),
            ));
        }
        let internal = |error: &dyn std::fmt::Display| ThreadError::Internal(error.to_string());
        let active = self.active_session();
        let (turn_model, turn_initial) = if steer {
            (active.model.clone(), active.initial_settings())
        } else {
            let (prior_model, prior_initial) = self.latest_settings();
            match requested_model {
                Some(model) => {
                    let initial = InitialSettings {
                        thinking: resolve_thinking(&model, requested_thinking, default_thinking),
                        service_tier: codex_tier(&model, codex_fast_models),
                    };
                    (model, initial)
                }
                None => {
                    let thinking = match requested_thinking {
                        Some(thinking) => {
                            resolve_thinking(&prior_model, Some(thinking), prior_initial.thinking)
                        }
                        // Slack's -rsn is per message. Bot, channel and router
                        // settings have already supplied any explicit effort.
                        None if caller_metadata.is_some_and(|m| m["slackbot_human"] == true) => {
                            resolve_thinking(&prior_model, None, default_thinking)
                        }
                        None => prior_initial.thinking,
                    };
                    (
                        prior_model,
                        InitialSettings {
                            thinking,
                            service_tier: prior_initial.service_tier,
                        },
                    )
                }
            }
        };
        let prompt = blocks::prepare_prompt(prompt, turn_model.backend.as_str())
            .await
            .map_err(|err| ThreadError::Internal(err.to_owned()))?;
        let caller = caller_metadata.and_then(centaur_session_core::TurnCaller::from_metadata);
        let speaker = caller_metadata
            .and_then(|m| m["turn_speaker"].as_str())
            .filter(|id| id.starts_with("prn_") && self.as_of.is_none())
            .filter(|_| {
                if thread_key.starts_with("slack:") {
                    return caller.is_some();
                }
                let Some(centaur_session_core::TurnCaller::ApiClient(id)) = &caller else {
                    return false;
                };
                ["p", "s"]
                    .iter()
                    .any(|kind| thread_key.starts_with(&format!("api:{id}:{kind}:")))
            });
        // Check the token and capture its turn id from the same log snapshot.
        // A refusal must leave no queued submission for the driver to pick up.
        let running = if steer {
            let running = self
                .log
                .running()
                .await
                .map_err(|error| internal(&error))?
                .ok_or(if expected_execution.is_some() {
                    ThreadError::TargetEnded
                } else {
                    ThreadError::NoActiveTurn
                })?;
            // The original target can end while the API resolves credentials.
            // Do not convert its correction into input for a different task.
            if expected_execution.is_some_and(|expected| expected != running.request_id) {
                return Err(ThreadError::TargetEnded);
            }
            let fields = caller_metadata.unwrap_or(&Value::Null);
            let sender = Sender::Message {
                requester: requester.as_deref(),
                caller: caller.as_ref(),
                approver: fields.get("account_approver"),
                teammate: fields["teammate"] == true,
            };
            if admission::admit(&self.log, &running, sender)
                .await
                .is_none()
            {
                // A team run records no access and takes no steers from anyone,
                // so it must not be reported as someone's private turn.
                let team = self
                    .live()
                    .dispatch
                    .as_ref()
                    .is_some_and(|run| run.request_id == running.request_id);
                return Err(if team {
                    ThreadError::NoActiveTurn
                } else {
                    ThreadError::SeparateTurn
                });
            }
            // The running turn can end or restart before it reads the steer,
            // which then runs on its own.
            check_steer_tokens(
                request_id,
                requester.as_deref(),
                &running,
                tool_token.as_ref(),
                bot_tool_token.as_ref(),
                hands_token.as_ref(),
            )
            .map_err(|reason| ThreadError::Conflict(reason.into()))?;
            // Waiting for children keeps the log running even when the root
            // has no control. Nanocode cannot steer that turn or a cancelled
            // one. Reject before persisting a tokenless standalone request.
            if running.cancel_requested
                || !active
                    .inbox
                    .agent()
                    .turn_controls()
                    .iter()
                    .any(|(id, _)| id == &running.request_id)
            {
                return Err(ThreadError::NoActiveTurn);
            }
            let clear_speaker = running.speaker.is_some() && running.speaker.as_deref() != speaker;
            Some((running.request_id, clear_speaker))
        } else {
            None
        };
        // The turn's Code Mode token lives in its own record, and only there.
        // A steer's stays unused unless it runs as a turn of its own:
        // nanocode stores, resumes, and retires it with this turn. A retry of
        // the same request keeps the first submission's metadata.
        let mut metadata = json!({
            "thread_key": thread_key,
            "session": {
                "model": turn_model,
                "thinking": turn_initial.thinking,
                "service_tier": turn_initial.service_tier,
            },
        });
        // A steer joins the running turn's binding and never brings its own. A
        // Slack turn that lost its tools still answers, without the account.
        let toolless = thread_key.starts_with("slack:") && tool_token.is_none();
        if !steer
            && !toolless
            && let Some(binding) = caller_metadata.and_then(|m| m.get("account_approver"))
        {
            let client = caller_metadata
                .and_then(|m| m.get("api_client_id"))
                .and_then(Value::as_str);
            let owner = binding["principal"].as_str().unwrap_or_default();
            let room = match client {
                Some(id) => {
                    !id.is_empty()
                        && thread_key.starts_with(&format!("api:{id}:"))
                        && ThreadKey::parse(thread_key).is_ok_and(|key| key.app_chat().is_some())
                }
                None => thread_key.starts_with("slack:"),
            };
            let may_ask = |id| crate::account_calls::may_ask(thread_key, id, owner);
            if !room
                || self.as_of.is_some()
                || !may_ask(requester.as_deref())
                || !tool_token
                    .as_ref()
                    .is_some_and(|t| may_ask(t.requester.as_deref()))
            {
                return Err(ThreadError::BadRequest("invalid account turn".into()));
            }
            metadata["account_approver"] = binding.clone();
            if let Some(fields) = metadata["account_approver"].as_object_mut() {
                fields.insert("input".into(), json!(client_user_message_id));
            } else {
                return Err(ThreadError::BadRequest("invalid account binding".into()));
            }
        }
        if let Some(speaker) = speaker {
            metadata["speaker"] = json!(speaker);
        }
        if let Some(caller) = caller {
            metadata["caller"] = json!(caller);
        }
        if let Some(id) = requester_user_id {
            metadata["requester_user_id"] = json!(id);
        }
        if let Some(token) = tool_token {
            metadata["tool_token"] = json!(token);
        }
        if let Some(token) = bot_tool_token {
            metadata["bot_tool_token"] = json!(token);
        }
        if let Some(token) = hands_token {
            metadata["hands_token"] = json!(token);
        }
        if !steer && let Some(max_duration_ms) = max_duration_ms.filter(|ms| *ms > 0) {
            metadata["max_duration_ms"] = json!(max_duration_ms);
        }
        if let Some(turn_metadata) = caller_metadata.and_then(otel::filter_turn_metadata) {
            metadata["turn_metadata"] = Value::Object(turn_metadata);
        }
        if let Some(model) = requested_model_raw.map(str::trim).filter(|s| !s.is_empty()) {
            metadata["model"] = json!(model);
        }
        if let Some(tp) =
            traceparent.filter(|tp| centaur_telemetry::parse_traceparent(tp).is_some())
        {
            metadata["traceparent"] = json!(tp.trim());
        }
        if self.capture_transcripts && !goal_text.trim().is_empty() {
            metadata["trace_input"] = json!(otel::bounded_span_value(goal_text.trim()));
        }
        // SessionLog commits this public subset and the queued event atomically.
        // An idempotent retry keeps the original speaker and client message ID.
        let mut payload = json!({
            "execution_id": request_id, "thread_key": thread_key,
            "text": goal_text, "steered": false,
        });
        if thread_key.starts_with("slack:") {
            let files = images.confirmed_files(&prompt);
            if !files.is_empty() {
                payload["image_file_ids"] = json!(files);
            }
        }
        if let Some(id) = client_user_message_id {
            payload["client_user_message_id"] = json!(id);
        }
        if let Some(fields) = caller_metadata {
            for (key, value) in centaur_session_core::public_user_message_metadata(fields) {
                payload[key] = value;
            }
        }
        metadata["public_input"] = json!({
            "type": "session.user_message", "payload": payload, "await_steer": steer
        });
        // The submission and its intended execution are one durable fact. A
        // move receipt alone cannot say which model request read the input.
        let target = running.as_ref().map(|(id, _)| id.as_str());
        if let Some(id) = target {
            metadata["steer_target"] = json!(id);
        }
        if steer && let Some(note) = caller_metadata.and_then(|m| m.get("magnify_note")) {
            metadata["public_input"]["magnify_note"] = note.clone();
        }
        let submission = Submission {
            request_id: request_id.to_owned(),
            prompt,
            hand: None,
            metadata: to_raw_value(&metadata).map_err(|error| internal(&error))?,
        };
        let (submitted, withdrawn) = if active.interactive.accounts {
            self.questions.submit(submission, target).await?
        } else {
            let submitted = self
                .log
                .submit(&submission)
                .await
                .map_err(|error| internal(&error))?;
            (submitted, None)
        };
        let record = match submitted {
            Submitted::Accepted { record, event } => {
                if !steer {
                    self.set_latest_settings(turn_model.clone(), turn_initial);
                }
                self.wake(event.seq);
                record
            }
            Submitted::Existing(record) => {
                let (existing_model, existing_initial) =
                    turn_session_settings(record.metadata.get())
                        .unwrap_or_else(|| (turn_model.clone(), turn_initial));
                return Ok(SubmitOutcome {
                    status: record.state.as_str(),
                    created: false,
                    steered: steer && awaits_or_joined(&record).map_err(ThreadError::Internal)?,
                    model: existing_model.as_str().to_owned(),
                    reasoning: existing_initial.thinking.as_str().to_owned(),
                });
            }
            Submitted::Conflict(_) => {
                return Err(ThreadError::Conflict(format!(
                    "request {request_id} was already submitted with different input"
                )));
            }
            Submitted::TooLarge { bytes, limit } => {
                return Err(ThreadError::BadRequest(format!(
                    "the turn is {bytes} bytes; the limit is {limit}"
                )));
            }
        };
        let mut steered = false;
        if let Some((running, clear_speaker)) = running {
            // Lets a test end the running turn exactly here.
            #[cfg(test)]
            while request_id == "exe_late_steer"
                && self.running().await.ok().flatten().as_ref() == Some(&running)
            {
                nanocode_executor::sleep(DRIVE_POLL).await;
            }
            // Once moved, the text can be consumed immediately. Clear first.
            // A turn that already ended leaves this queued input its own speaker.
            let may_join = !clear_speaker
                || admission::merge_running_metadata(
                    &self.log,
                    &running,
                    json!({"speaker":null}),
                    None,
                )
                .await
                .map_err(ThreadError::Internal)?;
            if may_join {
                let moved = self
                    .active_session()
                    .inbox
                    .move_queued(request_id, Some(&running))
                    .await;
                // Give Nanocode the input before unblocking the old proposal.
                if let Some(waiter) = withdrawn {
                    let _ = waiter.send(crate::account_calls::Resolution::Withdrawn);
                }
                steered = matches!(moved.map_err(|error| internal(&error))?, MovedQueued::Moved);
            }
            if steered
                && let Err(error) = self
                    .questions
                    .cancel_turn(
                        &running,
                        "question cancelled because a follow-up message arrived",
                    )
                    .await
            {
                warn!(
                    %error,
                    execution_id = %running,
                    "could not cancel pending questions after steer"
                );
            }
        }
        // A move is decided after acceptance. Show it immediately when possible.
        // If this marker is lost, the SDK lifecycle still settles the outcome.
        if steer {
            self.log_event(
                request_id,
                "session.steer_outcome",
                json!({"steered": steered}),
            )
            .await
            .map_err(ThreadError::Internal)?;
        }
        Ok(SubmitOutcome {
            status: record.state.as_str(),
            created: true,
            steered,
            model: turn_model.as_str().to_owned(),
            reasoning: turn_initial.thinking.as_str().to_owned(),
        })
    }

    async fn running(&self) -> Result<Option<String>, String> {
        let pending = self
            .log
            .pending()
            .await
            .map_err(|error| error.to_string())?;
        Ok(pending
            .into_iter()
            .find(|record| record.state == TurnState::Running)
            .map(|record| record.request_id))
    }

    // Resolve the original input, even if a different execution is active.
    // No turn content or credential crosses this boundary.
    async fn input_receipt(
        &self,
        input: &str,
    ) -> Result<Option<centaur_session_core::InputReceipt>, String> {
        use centaur_session_core::InputReceipt;
        let Some(record) = self.log.turn(input).await.map_err(|e| e.to_string())? else {
            return Ok(None);
        };
        let fields: Value =
            serde_json::from_str(record.metadata.get()).map_err(|e| e.to_string())?;
        let message_id = fields["public_input"]["payload"]["client_user_message_id"]
            .as_str()
            .ok_or("missing submitted message id")?
            .to_owned();
        let Some(target) = fields["steer_target"].as_str() else {
            return Ok(Some(InputReceipt::Start {
                client_message_id: message_id,
                started_by_api_client: TurnOrigin::parse(record.metadata.get())?.is_api_client(),
            }));
        };
        // Nanocode withdraws a consumed input as cancelled with steered=true.
        // Once an unread input runs on its own, that execution owns the reply.
        if !awaits_or_joined(&record)? {
            return Ok(Some(InputReceipt::Promoted {
                message_id,
                started_by_api_client: TurnOrigin::parse(record.metadata.get())?.is_api_client(),
            }));
        }
        let parent = self
            .log
            .turn(target)
            .await
            .map_err(|e| e.to_string())?
            .ok_or("missing steer target")?;
        Ok(Some(InputReceipt::Steer {
            message_id,
            target: target.to_owned(),
            started_by_api_client: TurnOrigin::parse(parent.metadata.get())?.is_api_client(),
        }))
    }

    async fn status(&self, input: Option<String>) -> Result<ThreadStatus, String> {
        let pending = self
            .log
            .pending()
            .await
            .map_err(|error| error.to_string())?;
        let mut status = ThreadStatus {
            receipt: match input {
                Some(id) => self.input_receipt(&id).await?,
                None => None,
            },
            running: None,
            speaker: None,
            caller: None,
            queued: Vec::new(),
        };
        for record in pending {
            match record.state {
                TurnState::Running => {
                    let owner = TurnOrigin::parse(record.metadata.get())?;
                    status.caller = owner.caller;
                    if !record.cancel_requested {
                        status.speaker = owner.speaker;
                    }
                    status.running = Some(record.request_id);
                }
                TurnState::Queued => status.queued.push(record.request_id),
                _ => {}
            }
        }
        Ok(status)
    }

    /// A stop that names a turn never reaches the turn after it.
    async fn interrupt(
        &self,
        execution_id: Option<String>,
        api_client_id: Option<String>,
        requester: Option<String>,
    ) -> Result<Option<String>, ThreadError> {
        let Some(turn) = self.log.running().await.map_err(ThreadError::Internal)? else {
            return Ok(None);
        };
        if execution_id
            .as_ref()
            .is_some_and(|id| *id != turn.request_id)
        {
            return Ok(None);
        }
        if let Some(requester) = requester {
            let running = turn.speaker.as_deref().or_else(|| {
                turn.token
                    .as_ref()
                    .and_then(|token| token.requester.as_deref())
            });
            if !centaur_session_core::TurnCaller::may_interrupt(
                running,
                turn.caller.as_ref(),
                &requester,
                api_client_id.as_deref(),
            ) {
                return Err(ThreadError::Forbidden);
            }
        } else if let Some(id) = api_client_id {
            if turn.caller != Some(centaur_session_core::TurnCaller::ApiClient(id.clone())) {
                return Err(ThreadError::Forbidden);
            }
            info!(api_client_id = %id, request_id = %turn.request_id, "API client requested interrupt");
        }
        let running = turn.request_id;
        let dispatch = self.live().dispatch.clone();
        if let Some(handle) = dispatch.filter(|h| h.request_id == running) {
            let stopped = handle.stop().await;
            // The named run ended before the stop reached it.
            if stopped.is_err()
                && execution_id.is_some()
                && self.running().await.map_err(ThreadError::Internal)? != Some(running.clone())
            {
                return Ok(None);
            }
            return stopped.map(|()| Some(running));
        }
        // Lets a test end the running turn exactly here.
        #[cfg(test)]
        if running == "exe_late_stop" {
            STOP_CHECKED.notify_one();
            while self.running().await.ok().flatten().as_ref() == Some(&running) {
                nanocode_executor::sleep(DRIVE_POLL).await;
            }
        }
        self.questions
            .cancel_turn(&running, "turn interrupted")
            .await
            .map_err(ThreadError::Internal)?;
        let cancelled = self
            .active_session()
            .inbox
            .cancel(&running, &Map::new())
            .await
            .map_err(|error| ThreadError::Internal(error.to_string()))?;
        // The cancel names this turn, which may have ended since the check.
        Ok(cancelled
            .is_some_and(|(record, _)| record.state == TurnState::Running)
            .then_some(running))
    }

    async fn append_event(
        &self,
        request_id: &str,
        event_type: &'static str,
        payload: Value,
    ) -> Result<bool, String> {
        if self.running().await?.as_deref() != Some(request_id) {
            return Ok(false);
        }
        self.log_event(request_id, event_type, payload).await?;
        Ok(true)
    }

    async fn log_event(
        &self,
        request_id: &str,
        event_type: &'static str,
        payload: Value,
    ) -> Result<(), String> {
        let body = json!({
            "type": event_type,
            "request_id": request_id,
            "payload": payload,
        });
        let entry = LogEntry {
            request_id: Some(request_id.to_owned()),
            event: to_raw_value(&body).map_err(|error| error.to_string())?,
        };
        let appended = self
            .log
            .append(&[entry])
            .await
            .map_err(|error| error.to_string())?;
        if let Some(seq) = appended.iter().map(|event| event.seq).max() {
            self.wake(seq);
        }
        Ok(())
    }

    async fn page(&self, code_mode: &CodeMode, cursor: PageCursor) -> Result<Page, String> {
        let after = match cursor {
            PageCursor::After(seq) => seq,
            PageCursor::Resume(id) => {
                let durable = *self.wake.borrow();
                replay_boundary(&self.log, id, durable)
                    .await
                    .map_err(|e| e.to_string())?
            }
        };
        let page = self
            .log
            .page_bounded(after, PAGE_LIMIT, PAGE_BYTES)
            .await
            .map_err(|error| error.to_string())?;
        // Serve only committed events: a client must never see an event that
        // a crash could take back.
        let durable = *self.wake.borrow();
        let complete = page.events.iter().all(|event| event.seq <= durable);
        let mut events = page
            .events
            .into_iter()
            .filter(|event| event.seq <= durable)
            .map(|event| event.expanded(&self.session_id))
            .collect::<Result<Vec<_>, _>>()
            .map_err(|error| error.to_string())?;
        project_inputs(&self.log, &mut events, Some((code_mode, &self.thread_key)))
            .await
            .map_err(|error| error.to_string())?;
        Ok(Page {
            session_id: self.session_id.clone(),
            thread_announced: after != 0,
            next_cursor: events.last().map_or(after, |event| event.seq),
            has_more: complete && page.has_more,
            events,
            wake: self.wake.subscribe(),
        })
    }

    fn wake(&self, seq: u64) {
        self.wake.send_if_modified(|latest| {
            let newer = seq > *latest;
            *latest = (*latest).max(seq);
            newer
        });
    }

    /// Return `(max_duration_ms, deadline_epoch_ms)` for a turn that carries a
    /// duration budget, persisting `deadline_epoch_ms` into `log_turns.metadata`
    /// the first time the turn is driven so Brain restarts keep the original
    /// deadline instead of resetting the clock.
    async fn ensure_turn_deadline(&self, request_id: &str) -> Result<Option<(u64, u64)>, String> {
        let Some(turn) = self
            .log
            .turn(request_id)
            .await
            .map_err(|error| error.to_string())?
        else {
            return Ok(None);
        };
        if turn.state.is_terminal() {
            return Ok(None);
        }
        let Some((max_duration_ms, existing_deadline)) = turn_duration_limit(turn.metadata.get())
        else {
            return Ok(None);
        };
        if let Some(deadline_epoch_ms) = existing_deadline {
            return Ok(Some((max_duration_ms, deadline_epoch_ms)));
        }
        let deadline_epoch_ms = now_epoch_ms().saturating_add(max_duration_ms);
        let patch = json!({ "deadline_epoch_ms": deadline_epoch_ms }).to_string();
        let update = SqlStatement {
            sql: self.log.host().dialect().pick(&[
                "UPDATE log_turns SET metadata = json_patch(metadata, ?3) \
                 WHERE scope = ?1 AND request_id = ?2 AND status IN ('queued', 'running') \
                 RETURNING request_id",
                "UPDATE log_turns SET metadata = (metadata::jsonb || $3::text::jsonb)::text \
                 WHERE scope = $1::text AND request_id = $2::text AND status IN ('queued', 'running') \
                 RETURNING request_id",
            ]),
            params: vec![self.log.scope(), request_id, &patch],
        };
        self.log
            .host()
            .run(SqlAccess::Write, "persist turn deadline", &[update])
            .await
            .map_err(|error| error.to_string())?;
        Ok(Some((max_duration_ms, deadline_epoch_ms)))
    }

    /// Fail a turn whose `max_duration_ms` budget has elapsed and cancel any
    /// live in-flight execution in the nanocode agent. Returns `true` only if
    /// this call transitioned the turn to `Failed`.
    async fn fail_timed_out_turn(
        &self,
        active: &ActiveSession,
        request_id: &str,
        max_duration_ms: u64,
    ) -> Result<bool, String> {
        let error = format!("execution exceeded max_duration_ms={max_duration_ms}");
        let fields = Map::from_iter([("error".to_owned(), json!(error))]);
        let Some((_, event)) = self
            .log
            .finish(request_id, TurnState::Failed, &fields)
            .await
            .map_err(|error| error.to_string())?
        else {
            return Ok(false);
        };
        let seq = event.seq;
        if let Err(publish_error) = active.host.publish(vec![event]).await {
            self.wake(seq);
            warn!(
                session_id = %self.session_id,
                execution_id = %request_id,
                %publish_error,
                "could not publish timed-out turn event"
            );
        }
        match active.inbox.agent().cancel_request(request_id).await {
            Ok(true) => {}
            Ok(false) => {
                // The main agent pass is no longer active (e.g., waiting on
                // subagents or a subagent completion pass, or expired across a
                // restart). Close active subagents and cancel any remaining
                // completion passes for this turn; never run this branch when
                // `cancel_request` returned `true` so we cannot touch a next
                // queued turn.
                if let Some(subagents) = active._runtime.subagents()
                    && let Err(close_error) = subagents.close_all(&active.session_id).await
                {
                    warn!(
                        session_id = %self.session_id,
                        execution_id = %request_id,
                        %close_error,
                        "could not close subagents on timed-out turn"
                    );
                }
                for (live_id, _) in active.inbox.agent().turn_controls() {
                    if (live_id == request_id
                        || live_id
                            .starts_with(nanocode::durability::facts::COMPLETION_REQUEST_PREFIX))
                        && let Err(cancel_error) =
                            active.inbox.agent().cancel_request(&live_id).await
                    {
                        warn!(
                            session_id = %self.session_id,
                            execution_id = %request_id,
                            live_request_id = %live_id,
                            %cancel_error,
                            "could not cancel timed-out completion request"
                        );
                    }
                }
            }
            Err(cancel_error) => {
                warn!(
                    session_id = %self.session_id,
                    execution_id = %request_id,
                    %cancel_error,
                    "could not cancel timed-out nanocode request"
                );
            }
        }
        Ok(true)
    }

    /// Run queued turns until the inbox is idle. One driver per thread.
    fn drive(self: &Arc<Self>, brain: &Arc<Brain>, thread_ref: &ThreadRef) {
        if self.driving.swap(true, Ordering::AcqRel) {
            return;
        }
        let thread = Arc::clone(self);
        let brain = Arc::clone(brain);
        let thread_ref = thread_ref.clone();
        nanocode_executor::spawn(async move {
            loop {
                let target = match brain.prepare_next_turn(&thread).await {
                    NextTurn::Idle => break,
                    NextTurn::Dispatch(id) => {
                        if let Err(error) = brain.drive_dispatch(&thread, &id).await {
                            warn!(%error, "could not finish dispatch");
                            break;
                        }
                        continue;
                    }
                    NextTurn::Resume => None,
                    NextTurn::Run(id) => Some(id),
                };
                let active = thread.active_session();
                let tracked_turn = match &target {
                    Some(id) => Some(id.clone()),
                    None => thread.running().await.ok().flatten(),
                };
                let mut deadline_guard = None;
                if let Some(turn_id) = tracked_turn {
                    match thread.ensure_turn_deadline(&turn_id).await {
                        Ok(Some((max_duration_ms, deadline_epoch_ms))) => {
                            let remaining_ms = deadline_epoch_ms.saturating_sub(now_epoch_ms());
                            if remaining_ms == 0 {
                                if let Err(error) = thread
                                    .fail_timed_out_turn(&active, &turn_id, max_duration_ms)
                                    .await
                                {
                                    warn!(
                                        session_id = %thread.session_id,
                                        request_id = %turn_id,
                                        %error,
                                        "failed to expire timed-out turn"
                                    );
                                }
                                continue;
                            }
                            let (cancel_tx, cancel_rx) = oneshot::channel::<()>();
                            let watch_thread = Arc::clone(&thread);
                            let watch_active = Arc::clone(&active);
                            nanocode_executor::spawn(async move {
                                let wait =
                                    nanocode_executor::sleep(Duration::from_millis(remaining_ms));
                                tokio::select! {
                                    _ = wait => {
                                        if let Err(error) = watch_thread
                                            .fail_timed_out_turn(
                                                &watch_active,
                                                &turn_id,
                                                max_duration_ms,
                                            )
                                            .await
                                        {
                                            warn!(
                                                session_id = %watch_thread.session_id,
                                                request_id = %turn_id,
                                                %error,
                                                "failed to enforce turn max_duration_ms"
                                            );
                                        }
                                    }
                                    _ = cancel_rx => {}
                                }
                            });
                            deadline_guard = Some(cancel_tx);
                        }
                        Ok(None) => {}
                        Err(error) => {
                            warn!(
                                session_id = %thread.session_id,
                                request_id = %turn_id,
                                %error,
                                "could not read or persist turn deadline"
                            );
                        }
                    }
                }
                let driven = active.inbox.drive(target.as_deref()).await;
                drop(deadline_guard);
                match driven {
                    Ok(Driven::Idle) => {
                        let pending = thread.log.pending().await;
                        if pending.is_ok_and(|pending| pending.is_empty()) {
                            break;
                        }
                        nanocode_executor::sleep(DRIVE_POLL).await;
                    }
                    Ok(Driven::Busy | Driven::Waiting(_)) => {
                        nanocode_executor::sleep(DRIVE_POLL).await
                    }
                    Ok(Driven::Interrupted(_)) | Err(InboxError::Events(_)) => {
                        // A stopped event pump cannot deliver a second attempt.
                        // Reopen through the normal restart budget even if no
                        // client is currently tailing the queued turns.
                        warn!(session_id = %thread.session_id, "retiring interrupted nanocode session");
                        let _ = active.inbox.shutdown().await;
                        {
                            let mut threads = brain
                                .threads
                                .lock()
                                .unwrap_or_else(std::sync::PoisonError::into_inner);
                            if threads
                                .get(&thread.session_id)
                                .is_some_and(|t| Arc::ptr_eq(t, &thread))
                            {
                                threads.remove(&thread.session_id);
                            }
                        }
                        thread.wake.send_modify(|_| {});
                        nanocode_executor::sleep(DRIVE_POLL).await;
                        if let Err(error) = brain.thread(&thread_ref, Open::Existing).await {
                            warn!(session_id = %thread.session_id, %error, "reopening interrupted session failed");
                        }
                        return;
                    }
                    Ok(Driven::Finished(record)) => {
                        if let Err(error) = thread
                            .questions
                            .cancel_turn(
                                &record.request_id,
                                "the turn ended before the question was answered",
                            )
                            .await
                        {
                            warn!(
                                %error,
                                execution_id = %record.request_id,
                                "could not close terminal turn's questions"
                            );
                        }
                    }
                    Ok(_) => {}
                    Err(error) => {
                        warn!(session_id = %thread.session_id, %error, "drive failed");
                        nanocode_executor::sleep(DRIVE_POLL).await;
                    }
                }
            }
            if let Some(execution) = &thread.active_session().execution {
                execution.clear();
            }
            thread.driving.store(false, Ordering::Release);
            // A turn submitted between the last check and the flag reset.
            if thread
                .log
                .pending()
                .await
                .is_ok_and(|pending| !pending.is_empty())
            {
                thread.drive(&brain, &thread_ref);
            }
        });
    }
}

/// Flushes the session log and wakes event streams up to the highest committed
/// sequence number, then forwards telemetry and activity-summary inputs.
struct Host {
    code_mode: Arc<codemode::CodeMode>,
    thread_key: String,
    log: Arc<SessionLog<dyn Sql>>,
    questions: user_input::Questions,
    /// The highest committed seq.
    wake: watch::Sender<u64>,
    /// The highest seq already forwarded to `activity_events`, tracked
    /// independently of `wake` so host-appended summary events advancing `wake`
    /// never cause published turn events to be skipped.
    last_forwarded_seq: Arc<AtomicU64>,
    session_id: String,
    activity_events: Option<mpsc::Sender<ActivityInput>>,
    tracer: Option<Arc<otel::ThreadTracer>>,
}

/// Returns `(request_id, completed)` when `body` is a turn's own non-steered
/// terminal `result` event (excluding subagent events and steered cancellations).
fn root_terminal_result<'a>(
    request_id: Option<&'a str>,
    body: &'a Value,
) -> Option<(&'a str, bool)> {
    if body["type"] == "result"
        && body["source"] != "subagent"
        && !(body["status"] == "cancelled" && body["steered"] == true)
    {
        let request_id = request_id.or_else(|| body["request_id"].as_str())?;
        Some((request_id, body["status"] == "completed"))
    } else {
        None
    }
}

impl InboxHost for Host {
    fn publish(&self, events: Vec<LoggedEvent>) -> HostFuture<'_, Result<(), String>> {
        Box::pin(async move {
            let Some(seq) = events.iter().map(|event| event.seq).max() else {
                return Ok(());
            };
            let terminal_results: Vec<(u64, String, bool)> = events
                .iter()
                .filter_map(|event| {
                    if event.seq == 0 || !event.event.get().contains("\"result\"") {
                        return None;
                    }
                    let expanded = event.expanded(&self.session_id).ok()?;
                    let body = serde_json::from_str::<Value>(expanded.event.get()).ok()?;
                    let (request_id, completed) =
                        root_terminal_result(expanded.request_id.as_deref(), &body)?;
                    Some((event.seq, request_id.to_owned(), completed))
                })
                .collect();
            let has_terminal_result = !terminal_results.is_empty();
            if seq > *self.wake.borrow() || has_terminal_result {
                self.log.flush().await.map_err(|error| error.to_string())?;
                // Cancel any still-pending questions for a terminal turn before
                // waking SSE streams so an immediate `GET /user-input/{id}`
                // sees `status: "cancelled"` and dismisses the Slack card.
                for (_, request_id, completed) in &terminal_results {
                    if let Some(pool) = self.code_mode.reply_pool.clone() {
                        let thread = self.thread_key.clone();
                        let execution = request_id.clone();
                        let success = *completed && crate::reply_files::enabled();
                        self.code_mode
                            .runtime
                            .spawn(async move {
                                crate::reply_files::finish(&pool, &thread, &execution, success)
                                    .await
                            })
                            .await
                            .map_err(|e| e.to_string())?
                            .map_err(|e| e.to_string())?;
                    }
                    if let Err(error) = self
                        .questions
                        .cancel_turn(
                            request_id,
                            "the turn ended before the question was answered",
                        )
                        .await
                    {
                        warn!(
                            %error,
                            execution_id = request_id,
                            "could not close terminal turn's questions"
                        );
                    }
                }
                self.wake.send_if_modified(|latest| {
                    let newer = seq > *latest;
                    *latest = (*latest).max(seq);
                    newer || has_terminal_result
                });
            }
            let prev_forwarded = self.last_forwarded_seq.fetch_max(seq, Ordering::AcqRel);
            for event in events {
                // Live-only telemetry events (`model.call.completed`,
                // `model.attempt.*`) arrive with `seq == 0`; durable events
                // (including `model.call.failed`) arrive with `seq > 0`.
                // Always forward a turn's own terminal `result` event even if a
                // concurrent streaming event advanced `last_forwarded_seq`
                // while `publish` awaited log/question/reply-file cleanup.
                let is_live_telemetry = event.seq == 0;
                let is_new_durable = event.seq > prev_forwarded;
                let is_terminal_result = event.seq > 0
                    && terminal_results
                        .iter()
                        .any(|(term_seq, _, _)| *term_seq == event.seq);
                if !is_live_telemetry && !is_new_durable && !is_terminal_result {
                    continue;
                }
                let needs_activity =
                    (is_new_durable || is_terminal_result) && self.activity_events.is_some();
                let raw = event.event.get();
                let maybe_model_telemetry = has_model_telemetry(raw);
                let needs_otel = self
                    .tracer
                    .as_ref()
                    .is_some_and(|tracer| tracer.needs_event(raw));
                if !needs_activity && !maybe_model_telemetry && !needs_otel {
                    continue;
                }
                let expanded = match event.expanded(&self.session_id) {
                    Ok(expanded) => expanded,
                    Err(error) => {
                        warn!(%error, session_id = %self.session_id, "failed to expand event");
                        continue;
                    }
                };
                let body: Value = serde_json::from_str(expanded.event.get()).unwrap_or_default();
                let request_id = expanded
                    .request_id
                    .as_deref()
                    .or_else(|| body["request_id"].as_str());
                let model_telemetry = maybe_model_telemetry
                    .then(|| parse_model_telemetry(&body))
                    .flatten();
                if let Some(telemetry) = &model_telemetry {
                    log_model_telemetry(&self.session_id, request_id, telemetry);
                }
                if needs_otel && let Some(tracer) = &self.tracer {
                    if body["type"] == "running" {
                        if let Some(request_id) = request_id {
                            let trace_meta = turn_trace_metadata(
                                &self.log,
                                request_id,
                                tracer.capture_transcripts(),
                            )
                            .await;
                            tracer.start_turn(
                                request_id,
                                expanded.created_at,
                                trace_meta.traceparent.as_deref(),
                                trace_meta.input.as_deref(),
                                trace_meta.model.as_deref(),
                                trace_meta.turn_metadata.as_ref(),
                            );
                        }
                    } else {
                        tracer.observe_event(
                            request_id,
                            expanded.created_at,
                            &body,
                            model_telemetry.as_ref(),
                        );
                    }
                }
                if needs_activity
                    && let Some(tx) = &self.activity_events
                    && let Some(input) = ActivityInput::from_logged(
                        &self.session_id,
                        expanded.seq,
                        expanded.request_id.as_deref(),
                        &body,
                    )
                {
                    let _ = tx.try_send(input);
                }
            }
            Ok(())
        })
    }
}

#[derive(Default)]
struct TurnTraceMetadata {
    traceparent: Option<String>,
    input: Option<String>,
    model: Option<String>,
    turn_metadata: Option<serde_json::Map<String, Value>>,
}

async fn turn_trace_metadata(
    log: &SessionLog<dyn Sql>,
    request_id: &str,
    capture_transcripts: bool,
) -> TurnTraceMetadata {
    let Ok(Some(record)) = log.turn(request_id).await else {
        return TurnTraceMetadata::default();
    };
    let Ok(metadata) = serde_json::from_str::<Value>(record.metadata.get()) else {
        return TurnTraceMetadata::default();
    };
    TurnTraceMetadata {
        traceparent: metadata["traceparent"].as_str().map(str::to_owned),
        input: capture_transcripts
            .then(|| metadata["trace_input"].as_str().map(str::to_owned))
            .flatten(),
        model: metadata["model"].as_str().map(str::to_owned),
        turn_metadata: metadata["turn_metadata"].as_object().cloned(),
    }
}

fn has_model_telemetry(raw: &str) -> bool {
    raw.contains("\"model.call.") || raw.contains("\"model.attempt.")
}

#[derive(Debug, PartialEq, Eq)]
pub(crate) enum ModelTelemetry<'a> {
    CallCompleted {
        call_index: Option<u64>,
        model: Option<&'a str>,
        status: Option<&'a str>,
        attempt: Option<u64>,
        retries: Option<u64>,
        duration_ns: Option<u64>,
        ttft_ms: Option<u64>,
        ttfo_ms: Option<u64>,
        tool_calls: Option<u64>,
        input_tokens: Option<u64>,
        cached_tokens: Option<u64>,
        cache_write_tokens: Option<u64>,
        output_tokens: Option<u64>,
        reasoning_tokens: Option<u64>,
    },
    CallFailed {
        call_index: Option<u64>,
        model: Option<&'a str>,
        duration_ns: Option<u64>,
        error: Option<&'a str>,
    },
    AttemptRetrying {
        call_index: Option<u64>,
        attempt: Option<u64>,
        next_attempt: Option<u64>,
        max_attempts: Option<u64>,
        delay_ms: Option<u64>,
        error_class: Option<&'a str>,
        server_requested_delay: Option<bool>,
        error: Option<&'a str>,
    },
    AttemptFailed {
        call_index: Option<u64>,
        attempt: Option<u64>,
        max_attempts: Option<u64>,
        duration_ms: Option<u64>,
        error_class: Option<&'a str>,
        retryable: Option<bool>,
        error: Option<&'a str>,
    },
}

pub(crate) fn parse_model_telemetry(body: &Value) -> Option<ModelTelemetry<'_>> {
    let event = if body["source"] == "agent" {
        &body["event"]
    } else if body["source"] == "subagent" && body["update"]["type"] == "event" {
        &body["update"]["event"]
    } else {
        return None;
    };
    let payload = &event["payload"];
    let ns_to_ms = |key: &str| payload[key].as_u64().map(|ns| ns / 1_000_000);
    let call_index = payload["call_index"]
        .as_u64()
        .or_else(|| payload["model_call_index"].as_u64());
    match event["type"].as_str()? {
        "model.call.completed" => {
            let attempt = payload["attempt"].as_u64();
            let usage = &payload["usage"];
            Some(ModelTelemetry::CallCompleted {
                call_index,
                model: payload["model"].as_str(),
                status: payload["status"].as_str(),
                attempt,
                retries: attempt.map(|a| a.saturating_sub(1)),
                duration_ns: payload["duration_ns"].as_u64(),
                ttft_ms: ns_to_ms("time_to_first_event_ns"),
                ttfo_ms: ns_to_ms("time_to_first_output_ns"),
                tool_calls: payload["tool_calls"].as_u64(),
                input_tokens: usage["input_tokens"].as_u64(),
                cached_tokens: usage
                    .pointer("/input_tokens_details/cached_tokens")
                    .and_then(Value::as_u64),
                cache_write_tokens: usage
                    .pointer("/input_tokens_details/cache_write_tokens")
                    .and_then(Value::as_u64),
                output_tokens: usage["output_tokens"].as_u64(),
                reasoning_tokens: usage
                    .pointer("/output_tokens_details/reasoning_tokens")
                    .and_then(Value::as_u64),
            })
        }
        "model.call.failed" => Some(ModelTelemetry::CallFailed {
            call_index,
            model: payload["model"].as_str(),
            duration_ns: payload["duration_ns"].as_u64(),
            error: payload["error"].as_str(),
        }),
        "model.attempt.retrying" => Some(ModelTelemetry::AttemptRetrying {
            call_index,
            attempt: payload["attempt"].as_u64(),
            next_attempt: payload["next_attempt"].as_u64(),
            max_attempts: payload["max_attempts"].as_u64(),
            delay_ms: ns_to_ms("delay_ns"),
            error_class: payload["error_class"].as_str(),
            server_requested_delay: payload["server_requested_delay"].as_bool(),
            error: payload["error"].as_str(),
        }),
        "model.attempt.failed" => Some(ModelTelemetry::AttemptFailed {
            call_index,
            attempt: payload["attempt"].as_u64(),
            max_attempts: payload["max_attempts"].as_u64(),
            duration_ms: ns_to_ms("duration_ns"),
            error_class: payload["error_class"].as_str(),
            retryable: payload["retryable"].as_bool(),
            error: payload["error"].as_str(),
        }),
        _ => None,
    }
}

fn log_model_telemetry(session_id: &str, request_id: Option<&str>, telemetry: &ModelTelemetry<'_>) {
    match *telemetry {
        ModelTelemetry::CallCompleted {
            call_index,
            model,
            status,
            attempt,
            retries,
            duration_ns,
            ttft_ms,
            ttfo_ms,
            tool_calls,
            input_tokens,
            cached_tokens,
            cache_write_tokens,
            output_tokens,
            reasoning_tokens,
        } => {
            let duration_ms = duration_ns.map(|ns| ns / 1_000_000);
            info!(
                session_id,
                request_id,
                call_index,
                model,
                status,
                attempt,
                retries,
                duration_ms,
                ttft_ms,
                ttfo_ms,
                tool_calls,
                input_tokens,
                cached_tokens,
                cache_write_tokens,
                output_tokens,
                reasoning_tokens,
                "nanocode model call completed"
            );
        }
        ModelTelemetry::CallFailed {
            call_index,
            model,
            duration_ns,
            error,
        } => {
            let duration_ms = duration_ns.map(|ns| ns / 1_000_000);
            warn!(
                session_id,
                request_id, call_index, model, duration_ms, error, "nanocode model call failed"
            );
        }
        ModelTelemetry::AttemptRetrying {
            call_index,
            attempt,
            next_attempt,
            max_attempts,
            delay_ms,
            error_class,
            server_requested_delay,
            error,
        } => {
            warn!(
                session_id,
                request_id,
                call_index,
                attempt,
                next_attempt,
                max_attempts,
                delay_ms,
                error_class,
                server_requested_delay,
                error,
                "nanocode model attempt retrying"
            );
        }
        ModelTelemetry::AttemptFailed {
            call_index,
            attempt,
            max_attempts,
            duration_ms,
            error_class,
            retryable,
            error,
        } => {
            warn!(
                session_id,
                request_id,
                call_index,
                attempt,
                max_attempts,
                duration_ms,
                error_class,
                retryable,
                error,
                "nanocode model attempt failed"
            );
        }
    }
}

/// Only skip a prefix of whole, settled turns. A queued request (including
/// a steer) may overlap an earlier turn, so keep the entire overlapping group
/// if any member is still open at the cursor. Never skip a partial event slot.
async fn replay_boundary(log: &ThreadLog, id: u64, durable: u64) -> Result<u64, Error> {
    use crate::projector::EVENTS_PER_ENTRY;
    let through = (id.saturating_add(1) / EVENTS_PER_ENTRY)
        .saturating_sub(1)
        .min(durable);
    if through == 0 {
        return Ok(0);
    }
    // Return just one sequence, without transferring turn bodies or history.
    // NULL/unknown bounds fence off the rest of the prefix. Both PostgreSQL
    // and SQLite accept numbered $ parameters, bound here as text.
    let through = through.to_string();
    let select = SqlStatement {
        sql: "WITH spans AS (
                SELECT lead(first_seq) OVER w AS next_start,
                       max(CASE WHEN first_seq > 0 AND last_seq > first_seq
                                AND status IN ('completed','failed','cancelled')
                           THEN last_seq ELSE 9223372036854775807 END) OVER w AS high
                FROM log_turns WHERE scope = $1
                WINDOW w AS (ORDER BY first_seq)
              )
              SELECT CAST(max(high) AS TEXT) FROM spans
              WHERE high <= CAST(CAST($2 AS TEXT) AS BIGINT)
                AND (next_start IS NULL OR high < next_start)",
        params: vec![log.scope(), &through],
    };
    let rows = log
        .host()
        .run(SqlAccess::Read, "read replay boundaries", &[select])
        .await?;
    let Some(end) = &rows[0][0][0] else {
        return Ok(0);
    };
    let end = end.parse::<u64>()?;

    // Queued turns can finish without running. Confirm the announcement
    // before skipping. Normally the first two entries are queued, running.
    let mut after = 0;
    while after < end {
        let limit = if after == 0 { 2 } else { PAGE_LIMIT };
        let page = log.page_bounded(after, limit, PAGE_BYTES).await?;
        for event in page.events {
            if event.seq > end {
                return Ok(0);
            }
            let body: Value = serde_json::from_str(event.event.get())?;
            if body["type"] == "running"
                && body["source"] != "subagent"
                && (event.request_id.is_some() || body["request_id"].is_string())
            {
                return Ok(end);
            }
        }
        if !page.has_more || page.next_cursor <= after {
            break;
        }
        after = page.next_cursor;
    }
    Ok(0)
}

/// Read public inputs and reply descriptors in one scoped lookup per page.
/// SessionLog::turn would also fetch prompts and results, once per turn.
/// Match both keys and the submission sequence before projecting.
/// With `replies`, completed turns on the page publish leftover drafts first.
async fn project_inputs(
    log: &ThreadLog,
    events: &mut [LoggedEvent],
    replies: Option<(&CodeMode, &str)>,
) -> Result<(), Error> {
    let mut queued = HashMap::new();
    let mut completed = HashMap::new();
    for event in events {
        // Only decode potential lifecycle entries. Agent output can also
        // contain the word "queued", including inside tool results.
        let raw = event.event.get();
        if raw.contains("\"result\"") {
            let body: Value = serde_json::from_str(raw)?;
            if body["type"] == "result"
                && body["status"] == "completed"
                && body["source"] != "subagent"
                && let Some(id) = event.request_id.as_deref()
            {
                completed.insert(id, &mut event.event);
                continue;
            }
        }
        if raw.contains("\"queued\"") && serde_json::from_str::<Value>(raw)?["type"] == "queued" {
            let id = event
                .request_id
                .as_deref()
                .ok_or("queued turn is missing its id")?;
            queued.insert(id, (event.seq, &mut event.event));
        }
    }
    if queued.is_empty() && completed.is_empty() {
        return Ok(());
    }
    if !completed.is_empty()
        && crate::reply_files::enabled()
        && let Some((code_mode, thread)) = replies
        && let Some(pool) = code_mode.reply_pool.clone()
    {
        let thread = thread.to_owned();
        let ids: Vec<String> = completed.keys().map(|id| (*id).to_owned()).collect();
        code_mode
            .runtime
            .spawn(async move { crate::reply_files::finish_completed(&pool, &thread, &ids).await })
            .await??;
    }
    let ids = serde_json::to_string(&queued.keys().chain(completed.keys()).collect::<Vec<_>>())?;
    let select = SqlStatement {
        sql: log.host().dialect().pick(&[
            "SELECT request_id, CAST(first_seq AS TEXT), json_extract(metadata, '$.public_input'), json_extract(metadata,'$.reply_files')
             FROM log_turns WHERE scope = ?1 AND request_id IN (SELECT value FROM json_each(?2))",
            "SELECT request_id, first_seq::text, (metadata::json -> 'public_input')::text, (metadata::json -> 'reply_files')::text
             FROM log_turns WHERE scope = $1::text AND request_id IN
             (SELECT json_array_elements_text($2::text::json))",
        ]),
        params: vec![log.scope(), &ids],
    };
    let rows = log
        .host()
        .run(SqlAccess::Read, "read queued user messages", &[select])
        .await?;
    for row in &rows[0] {
        let [Some(id), Some(seq), message, files] = row.as_slice() else {
            return Err("invalid queued user message row".into());
        };
        if let Some(event) = completed.remove(id.as_str()) {
            if let Some(files) = files
                && crate::reply_files::enabled()
            {
                let mut body: Value = serde_json::from_str(event.get())?;
                body["reply_files"] = serde_json::from_str(files)?;
                *event = to_raw_value(&body)?;
            }
            if !queued.contains_key(id.as_str()) {
                continue;
            }
        }
        let Some((first, body)) = queued.remove(id.as_str()) else {
            return Err("unexpected queued user message".into());
        };
        if first != seq.parse::<u64>()? {
            return Err("queued user message sequence mismatch".into());
        }
        // Older turns use a separate session.user_message entry.
        if let Some(message) = message {
            *body = serde_json::from_str(message)?;
        }
    }
    if !queued.is_empty() {
        return Err("missing queued turn".into());
    }
    Ok(())
}

#[derive(serde::Deserialize)]
struct TurnSessionSettings {
    model: ModelSelection,
    thinking: Thinking,
    #[serde(default)]
    service_tier: ServiceTier,
}

#[derive(serde::Deserialize)]
struct TurnSettings {
    session: TurnSessionSettings,
    public_input: Option<InputKind>,
}

#[derive(serde::Deserialize)]
struct InputKind {
    #[serde(default)]
    await_steer: bool,
}

impl TurnSettings {
    fn selected(self) -> (ModelSelection, InitialSettings) {
        (
            self.session.model,
            InitialSettings {
                thinking: self.session.thinking,
                service_tier: self.session.service_tier,
            },
        )
    }
}

pub(super) fn turn_session_settings(
    raw_metadata: &str,
) -> Option<(ModelSelection, InitialSettings)> {
    serde_json::from_str::<TurnSettings>(raw_metadata)
        .ok()
        .map(TurnSettings::selected)
}

fn resolve_thinking(
    model: &ModelSelection,
    requested: Option<Thinking>,
    fallback: Thinking,
) -> Thinking {
    let caps = model.capabilities(ModelTransport::Native);
    if let Some(thinking) = requested
        && caps.supports_thinking(thinking)
    {
        return thinking;
    }
    if caps.supports_thinking(fallback) {
        return fallback;
    }
    model.default_thinking()
}

/// Deterministic RFC 9562 UUIDv7 for a child nanocode session created when a
/// turn switches models, so Codex's UUIDv7 check and crash recovery both work
/// without extra tables.
fn switched_session_id(thread_session_id: &str, request_id: &str) -> String {
    let name = format!("centaur:switch:{thread_session_id}:{request_id}");
    let mut bytes = *uuid::Uuid::new_v5(&uuid::Uuid::NAMESPACE_OID, name.as_bytes()).as_bytes();
    if let Ok(root) = uuid::Uuid::parse_str(thread_session_id) {
        bytes[..6].copy_from_slice(&root.as_bytes()[..6]);
    }
    bytes[6] = (bytes[6] & 0x0f) | 0x70;
    bytes[8] = (bytes[8] & 0x3f) | 0x80;
    uuid::Uuid::from_bytes(bytes).to_string()
}

struct RecoveredThread {
    active_session_id: String,
    active_model: ModelSelection,
    active_initial: InitialSettings,
    latest_model: ModelSelection,
    latest_initial: InitialSettings,
    as_of: Option<String>,
}

async fn active_session_for_thread(
    log: &ThreadLog,
    sql: &dyn Sql,
    root_record: Option<&SessionRecord>,
    default_thinking: Thinking,
) -> Result<Option<RecoveredThread>, Error> {
    let thread_session_id = log.scope();
    let root_as_of = root_record
        .and_then(|record| record.metadata.get(AS_OF_KEY))
        .and_then(Value::as_str)
        .map(str::to_owned);
    let (first_model, first_initial, as_of) = match (first_settings(log).await?, root_record) {
        (Some((model, initial, turn_as_of)), _) => (model, initial, root_as_of.or(turn_as_of)),
        (None, Some(record)) => {
            let initial = record.initial.unwrap_or(InitialSettings {
                thinking: default_thinking,
                service_tier: ServiceTier::default(),
            });
            return Ok(Some(RecoveredThread {
                active_session_id: thread_session_id.to_owned(),
                active_model: record.model.clone(),
                active_initial: initial,
                latest_model: record.model.clone(),
                latest_initial: initial,
                as_of: root_as_of,
            }));
        }
        (None, None) => return Ok(None),
    };
    let select = SqlStatement {
        sql: log.host().dialect().pick(&[
            "SELECT request_id, metadata, result FROM log_turns WHERE scope = ?1 ORDER BY first_seq DESC",
            "SELECT request_id, metadata, result FROM log_turns WHERE scope = $1::text ORDER BY first_seq DESC",
        ]),
        params: vec![log.scope()],
    };
    let rows = log
        .host()
        .run(SqlAccess::Read, "read thread session settings", &[select])
        .await?;
    let mut latest = None;
    let mut active = None;
    for row in &rows[0] {
        let [Some(request_id), Some(metadata), result] = row.as_slice() else {
            continue;
        };
        // Match submit: a steer inherits the active model for this request,
        // but cannot overwrite a later default chosen by a queued turn.
        let settings = serde_json::from_str::<TurnSettings>(metadata).ok();
        let steer = settings
            .as_ref()
            .and_then(|s| s.public_input.as_ref())
            .is_some_and(|input| input.await_steer);
        let parsed = settings.map(TurnSettings::selected);
        if latest.is_none() && !steer {
            latest = parsed.clone();
        }
        if active.is_some() {
            if latest.is_some() {
                break;
            }
            continue;
        }
        if let Some(sid) = result
            .as_deref()
            .and_then(|raw| serde_json::from_str::<Value>(raw).ok())
            .and_then(|value| {
                value
                    .pointer("/ok/session_id")
                    .and_then(Value::as_str)
                    .filter(|s| !s.is_empty())
                    .map(str::to_owned)
            })
        {
            let record = load_record(sql, &sid).await?;
            let model = record
                .as_ref()
                .map(|r| r.model.clone())
                .or_else(|| parsed.as_ref().map(|(m, _)| m.clone()))
                .unwrap_or_else(|| first_model.clone());
            let initial = parsed
                .map(|(_, i)| i)
                .or_else(|| record.and_then(|r| r.initial))
                .unwrap_or(first_initial);
            active = Some((sid, model, initial));
            continue;
        }
        let candidate = switched_session_id(thread_session_id, request_id);
        if let Some(record) = load_record(sql, &candidate).await? {
            let initial = record
                .initial
                .or_else(|| parsed.map(|(_, i)| i))
                .unwrap_or(first_initial);
            active = Some((candidate, record.model, initial));
        }
    }
    let (active_session_id, active_model, active_initial) = active.unwrap_or_else(|| {
        (
            thread_session_id.to_owned(),
            first_model.clone(),
            first_initial,
        )
    });
    let (latest_model, latest_initial) = latest.unwrap_or((first_model, first_initial));
    Ok(Some(RecoveredThread {
        active_session_id,
        active_model,
        active_initial,
        latest_model,
        latest_initial,
        as_of,
    }))
}

// SessionLog holds the first accepted turn's effective settings even before
// a driver starts or when reopening a pre-SqlGates SessionLog thread.
async fn first_settings(
    log: &ThreadLog,
) -> Result<Option<(ModelSelection, InitialSettings, Option<String>)>, Error> {
    #[derive(serde::Deserialize)]
    struct Metadata {
        tool_token: Option<codemode::TurnToken>,
        session: Option<TurnSessionSettings>,
        responses_eval_session: Option<serde::de::IgnoredAny>,
    }
    let select = SqlStatement {
        sql: log.host().dialect().pick(&[
            "SELECT metadata FROM log_turns WHERE scope = ?1 ORDER BY first_seq ASC LIMIT 1",
            "SELECT metadata FROM log_turns WHERE scope = $1::text ORDER BY first_seq ASC LIMIT 1",
        ]),
        params: vec![log.scope()],
    };
    let rows = log
        .host()
        .run(SqlAccess::Read, "read first session settings", &[select])
        .await?;
    let Some(raw) = rows
        .first()
        .and_then(|rows| rows.first())
        .and_then(|row| row.first())
        .and_then(|cell| cell.as_deref())
    else {
        return Ok(None);
    };
    let metadata: Metadata = serde_json::from_str(raw)?;
    // Restricted sessions must never resume with ordinary tool access.
    if metadata.responses_eval_session.is_some() {
        return Err(LegacySession.into());
    }
    let Some(session) = metadata.session else {
        return Ok(None);
    };
    Ok(Some((
        session.model,
        InitialSettings {
            thinking: session.thinking,
            service_tier: session.service_tier,
        },
        metadata.tool_token.and_then(|token| token.as_of),
    )))
}

/// Only Iron Proxy may attach the brokered bearer and matching account ID.
/// Nanocode requires a host transport layer for gateway-managed auth.
#[derive(Default)]
struct CodexProxy {
    image_view: Option<codemode::ExecutionLock>,
}

impl http::Layer for CodexProxy {
    fn send<'a>(
        &'a self,
        request: http::Request,
        next: http::Next<'a>,
    ) -> http::BoxFuture<'a, Result<http::Response, http::Error>> {
        if request.method != nanocode_http::Method::POST
            || request.url != "https://chatgpt.com/backend-api/codex/responses"
            || request.headers.contains_key("authorization")
            || request.headers.contains_key("chatgpt-account-id")
        {
            return Box::pin(async { Err(http::Error::new("invalid subscription proxy request")) });
        }
        // The SDK names the requesting session here as it does in `ToolContext`.
        // `session-id` is the root's, even for a subagent.
        let slot = self.image_view.as_ref().and_then(|view| {
            let session = request.headers.get("thread-id")?;
            Some(view.slot(std::str::from_utf8(session.as_bytes()).ok()?))
        });
        if !request
            .headers
            .get("x-openai-internal-codex-responses-lite")
            .is_some_and(|value| value.as_bytes() == b"true")
        {
            return Box::pin(async move {
                if let Some(slot) = slot {
                    *slot.lock().await = None;
                }
                next.send(request).await
            });
        }
        Box::pin(async move {
            let mut request = request;
            let compressed = match request
                .headers
                .get("content-encoding")
                .map(|h| h.as_bytes())
            {
                None | Some(b"identity") => false,
                Some(b"zstd") => true,
                _ => return Err(http::Error::new("unexpected Responses Lite encoding")),
            };
            let body = request.body.collect().await?;
            let capture = slot.is_some();
            let (converted, view) = nanocode::platform::spawn_blocking(move || {
                let mut view = None;
                let converted = astra_body(&body, compressed, capture.then_some(&mut view))?;
                Ok::<_, Error>((converted, view))
            })
            .await
            .map_err(|_| http::Error::new("Responses Lite encoding interrupted"))?
            .map_err(|_| http::Error::new("invalid Responses Lite request"))?;
            if let Some(slot) = slot {
                *slot.lock().await = view;
            }
            if let Some(body) = converted {
                request
                    .headers
                    .remove("x-openai-internal-codex-responses-lite");
                request.headers.remove("x-codex-beta-features");
                request.headers.remove("content-length");
                request.body = body.into();
            }
            next.send(request).await
        })
    }
}

// The SDK renders nominal Codex models as Lite (with parallel_tool_calls=false).
// The subscription backend accepts concurrent tool declarations on ordinary Responses.
pub(super) fn astra_body(
    body: &[u8],
    compressed: bool,
    view: Option<&mut crate::images::View>,
) -> Result<Option<Vec<u8>>, Error> {
    #[derive(serde::Deserialize)]
    struct Options<'a> {
        model: Option<&'a str>,
        service_tier: Option<&'a str>,
        #[serde(borrow)]
        input: Option<&'a serde_json::value::RawValue>,
        previous_response_id: Option<serde::de::IgnoredAny>,
        compaction_trigger: Option<serde::de::IgnoredAny>,
        store: Option<bool>,
    }

    let json = if compressed {
        nanocode_zstd::StreamingDecoder::default().decompress_reuse(
            body,
            Default::default(),
            None,
        )?
    } else {
        body.to_vec()
    };
    let options: Options<'_> = serde_json::from_slice(&json)?;
    let images = view.is_some();
    if let Some(view) = view {
        *view = options
            .input
            .filter(|_| {
                options.model == Some("gpt-6.3-astra")
                    && options.store == Some(false)
                    && options.previous_response_id.is_none()
                    && options.compaction_trigger.is_none()
            })
            .and_then(crate::images::capture);
    }
    if options.model != Some("gpt-6.3-astra") || options.service_tier != Some("priority") {
        return Ok(None);
    }
    let Some(mut converted) = crate::astra::ordinary(&json, images)? else {
        return Ok(None);
    };
    if compressed {
        converted = nanocode_zstd::compress(&converted, 3)?;
    }
    Ok(Some(converted))
}

// Only used by Brain's durable TurnInbox. The SDK asks after selecting
// and draining a resumable generation, never for a losing hedge or side query.
struct CodexHost {
    client: nanocode_http::Client,
    proxy: Option<CodexProxy>,
    stall_limit: Duration,
    stalled: stall::Stalled,
}

impl http::Sender for CodexHost {
    fn send(
        &self,
        request: http::Request,
    ) -> http::BoxFuture<'_, Result<http::Response, http::Error>> {
        Box::pin(async move {
            let sender = nanocode_http::ClientSender::new(&self.client);
            match &self.proxy {
                Some(proxy) => {
                    // Host transport bypasses the native ChatGPT zstd encoder.
                    let mut request = request;
                    let body = request.body.collect().await?;
                    request.body = nanocode::platform::spawn_blocking(move || {
                        nanocode_zstd::compress(&body, 3)
                    })
                    .await
                    .map_err(|_| http::Error::new("Codex compression interrupted"))?
                    .map_err(|_| http::Error::new("Codex compression failed"))?
                    .into();
                    request
                        .headers
                        .insert("content-encoding", "zstd".parse().unwrap());
                    http::Layer::send(proxy, request, http::Next::new(&sender)).await
                }
                None => http::Sender::send(&sender, request).await,
            }
        })
    }
}

impl HostTransport for CodexHost {
    fn connect<'a>(
        &'a self,
        _: HostConnectRequest<'a>,
    ) -> HostFuture<'a, Result<ConnectedHost, HostError>> {
        Box::pin(async { Err(HostError::new("Codex requires HTTPS")) })
    }

    fn http_body<'a>(
        &'a self,
        request: HostConnectRequest<'a>,
        body: nanocode_http::layer::RequestBody,
    ) -> HostFuture<'a, Result<HostHttpResponse, HostError>> {
        Box::pin(async move {
            let mut response = host::send_http_body(self, request, body).await?;
            if request.endpoint().ends_with("/responses") {
                response.body = Box::new(stall::Watched::new(
                    response.body,
                    self.stall_limit,
                    request.thread_id(),
                    &self.stalled,
                ));
            }
            Ok(response)
        })
    }

    fn interrupt_on_premature_generation_end(&self, _: &str) -> bool {
        // Driven::Interrupted reopens the same turn under TURN_RESTARTS.
        true
    }

    fn sleep<'a>(&'a self, _: &'a str, duration: Duration) -> HostFuture<'a, ()> {
        Box::pin(nanocode_executor::sleep(duration))
    }
}

#[derive(Clone)]
pub struct CodexClients {
    default: OpenAi,
    subscription: Option<nanocode_http::Client>,
}

fn subscription_model(
    client: nanocode_http::Client,
    image_view: Option<codemode::ExecutionLock>,
) -> Result<OpenAi, Error> {
    Ok(
        OpenAi::builder(nanocode::oai::OpenAiAuth::host_managed_chatgpt())
            .host_transport(CodexHost {
                client,
                proxy: Some(CodexProxy { image_view }),
                stall_limit: stall::LIMIT,
                stalled: stall::Stalled::default(),
            })
            .transport(nanocode::oai::transport::ResponsesTransport::Https)
            .websocket_warmup(false)
            .build()?,
    )
}

fn subscription_client() -> Result<nanocode_http::Client, Error> {
    Ok(nanocode_http::Client::builder()
        .https_only(true)
        .redirect(nanocode_http::redirect::Policy::none())
        .build()?)
}

pub fn openai_client(base_url: Option<&str>, mode: CodexAuthMode) -> Result<CodexClients, Error> {
    openai_client_with(base_url, mode, stall::LIMIT)
}

/// `stall_limit` applies to API-key clients; tests shorten it.
pub(crate) fn openai_client_with(
    base_url: Option<&str>,
    mode: CodexAuthMode,
    stall_limit: Duration,
) -> Result<CodexClients, Error> {
    let builder = match mode {
        CodexAuthMode::ApiKey => {
            let key =
                std::env::var("OPENAI_API_KEY").unwrap_or_else(|_| "OPENAI_API_KEY".to_owned());
            let mut builder = OpenAi::builder(key);
            if let Some(base_url) = base_url {
                builder = builder.api_base_url(base_url.trim_end_matches('/'));
            }
            builder
        }
        CodexAuthMode::AccessToken => {
            if base_url.is_some_and(|url| !url.trim().is_empty()) {
                return Err("CODEX_AUTH_MODE=access_token cannot use OPENAI_BASE_URL".into());
            }
            let client = subscription_client()?;
            return Ok(CodexClients {
                default: subscription_model(client.clone(), None)?,
                subscription: Some(client),
            });
        }
    };
    // Explicit HTTPS selects full history replay for stateless Responses calls.
    Ok(CodexClients {
        default: builder
            .host_transport(CodexHost {
                client: nanocode_http::client(),
                proxy: None,
                stall_limit,
                stalled: stall::Stalled::default(),
            })
            .transport(nanocode::oai::transport::ResponsesTransport::Https)
            .websocket_warmup(false)
            .build()?,
        subscription: None,
    })
}

/// Read `as_of` from any pending turn's persisted metadata as a fallback when
/// `SessionRecord.metadata` does not yet carry `AS_OF_KEY`.
async fn persisted_as_of(log: &SessionLog<dyn Sql>) -> Option<String> {
    #[derive(Default, serde::Deserialize)]
    struct Metadata {
        #[serde(default)]
        tool_token: Option<codemode::TurnToken>,
    }
    let pending = log.pending().await.ok()?;
    pending.into_iter().find_map(|record| {
        serde_json::from_str::<Metadata>(record.metadata.get())
            .ok()
            .and_then(|meta| meta.tool_token)
            .and_then(|token| token.as_of)
    })
}

fn claude_client(base_url: Option<&str>, mode: AnthropicAuthMode) -> ClaudeClient {
    let base = base_url
        .unwrap_or("https://api.anthropic.com/v1")
        .trim_end_matches('/');
    match mode {
        AnthropicAuthMode::ApiKey => {
            let key = std::env::var("ANTHROPIC_API_KEY")
                .unwrap_or_else(|_| "ANTHROPIC_API_KEY".to_owned());
            ClaudeClient::with_api_key(format!("{base}/messages"), key)
        }
        AnthropicAuthMode::SubscriptionProxy => ClaudeClient::with_auth_headers(
            ClaudeClient::http_client(),
            format!("{base}/messages?beta=true"),
            Default::default(),
        )
        .subscription_compatibility(),
    }
}

/// The thread's instructions are the session's project instructions, which
/// follow the base system prompt. That replaces the environment nanocode
/// would derive from the process's working directory, which the brain's
/// agents cannot reach anyway.
///
/// When `as_of` is set, nanocode's built-in `WebSearch` and `WebFetch` tools
/// are stripped so the session cannot bypass time-bounded connectors, and the
/// environment date is pinned to the cutoff day.
fn claude(
    enabled: bool,
    base_url: Option<&str>,
    mode: AnthropicAuthMode,
    instructions: Arc<str>,
    as_of: Option<&str>,
) -> ClaudeHarness {
    let as_of_date = as_of.map(|value| value.get(..10).unwrap_or(value).to_owned());
    // Without direct tools nanocode runs Claude in Code Mode only, which
    // drops the brain's direct-only tools and sends the model none.
    ClaudeHarness::new(claude_client(base_url, mode))
        .direct_tools_for(|_| true)
        .direct_subagents(true)
        .configure(move |mut builder| {
            if !enabled {
                return Err(nanocode::NanocodeError::InvalidRequest(
                    "Claude disabled".into(),
                ));
            }
            let mut env = ClaudeEnvironment::new().project_instructions(instructions.to_string());
            if let Some(date) = &as_of_date {
                env = env.date(date.clone());
                builder = builder.tools_adapter(|catalog| {
                    let catalog = Arc::new(catalog);
                    let mut filtered = ClaudeTools::new();
                    for definition in catalog.definitions() {
                        if matches!(definition.name.as_str(), "WebSearch" | "WebFetch") {
                            continue;
                        }
                        let name = definition.name.clone();
                        let catalog = Arc::clone(&catalog);
                        filtered =
                            filtered.tool_with_context(definition, move |input, invocation| {
                                let catalog = Arc::clone(&catalog);
                                let name = name.clone();
                                async move { catalog.execute(&name, input, invocation).await }
                            });
                    }
                    Ok(filtered)
                });
            }
            Ok(builder.environment(env))
        })
}

/// Google / Antigravity harness for Gemini models (`gemini-4-neon`, etc.).
/// Without a `GEMINI_BASE_URL` override, nanocode discovers Google credentials
/// from the environment (`AGY_LLM_GATEWAY_URL`, `GOOGLE_GENAI_USE_VERTEXAI`,
/// `GEMINI_API_KEY` / `GOOGLE_API_KEY`, or Vertex AI ADC).
fn google(base_url: Option<&str>) -> AntigravityHarness {
    let mut harness = AntigravityHarness::new()
        .direct_tools_for(|_| true)
        .direct_subagents(true);
    if let Some(base_url) = base_url {
        let key = std::env::var("GEMINI_API_KEY")
            .or_else(|_| std::env::var("GOOGLE_API_KEY"))
            .unwrap_or_else(|_| "GEMINI_API_KEY".to_owned());
        harness = harness.endpoint(antigravity::Endpoint {
            base_url: base_url.trim_end_matches('/').to_owned(),
            auth: antigravity::Auth::ApiKey(key),
            user_agent: String::new(),
            route: antigravity::Route::GeminiApi,
            notice: None,
        });
    }
    harness
}

fn codex_tier(model: &ModelSelection, fast_models: &[String]) -> ServiceTier {
    ServiceTier::from_fast_mode(
        model.as_codex().is_some() && fast_models.iter().any(|id| id == model.as_str()),
    )
}

/// Parse a model name into a nanocode [`ModelSelection`].
///
/// Routes `neon` (alias for `gemini-4-neon`), `hydrogen` (alias for
/// `gemini-4-hydrogen`), `gemini*`, `antigravity/<model>`, and `google/<model>`
/// to nanocode's Antigravity backend; delegates all other names to nanocode's
/// built-in OpenAI/Claude parser.
pub(crate) fn parse_model(value: &str) -> Result<ModelSelection, &'static str> {
    let trimmed = value.trim();
    if trimmed.is_empty() {
        return Err("model identities must not be empty");
    }
    if let Some((prefix, rest)) = trimmed.split_once('/')
        && (prefix.eq_ignore_ascii_case(antigravity::FAMILY)
            || prefix.eq_ignore_ascii_case("google"))
    {
        let model = rest.trim();
        if model.is_empty() {
            return Err("model identities must not be empty");
        }
        return Ok(AntigravityHarness::selection(model));
    }
    if trimmed.eq_ignore_ascii_case("neon") {
        return Ok(AntigravityHarness::selection(antigravity::DEFAULT_MODEL));
    }
    if trimmed.eq_ignore_ascii_case("hydrogen") {
        return Ok(AntigravityHarness::selection("gemini-4-hydrogen"));
    }
    if trimmed.to_ascii_lowercase().starts_with("gemini") {
        return Ok(AntigravityHarness::selection(trimmed));
    }
    trimmed.parse()
}

struct BrainEffects(Effects);

impl GateTools for BrainEffects {
    fn effect(&self, tool: &str) -> EffectClass {
        self.0.of(tool)
    }
}

fn extract_for_model(model: &ModelSelection) -> Arc<dyn Extract> {
    match model.backend.as_str() {
        "codex" => Arc::new(CodexExtract::new(false, Vec::new())),
        family if family == antigravity::FAMILY => Arc::new(AntigravityExtract::new(Vec::new())),
        _ => Arc::new(ClaudeExtract::new(Vec::new())),
    }
}

pub(crate) fn gate_facts(
    store: SharedGates,
    effects: Effects,
    extract: Arc<dyn Extract>,
) -> Arc<GateFacts> {
    let level = Level::new(LEVEL_MIN).expect("minimum zstd level is valid");
    Arc::new(GateFacts::new(GateConfig {
        store,
        policy: GatePolicy {
            codec: Codec::Zstd {
                level,
                dictionary: Dictionary::GATELOG_V1,
            },
            at_risk: AtRisk::STANDARD,
            seen: Window::Turns(1),
            thinking: ThinkingRetention::Session,
        },
        extract,
        tools: Arc::new(BrainEffects(effects)),
        workspace: None,
    }))
}

impl Storage {
    /// A missing summary is also possible on older storage layouts. Probe
    /// for history without reading prompts, interpreting turns or replaying events.
    async fn has_prior_history(&self, session_id: &str) -> Result<bool, Error> {
        let sql = self.sql.as_ref();
        let query = sql.dialect().pick(&[
            "SELECT '1' WHERE EXISTS (SELECT 1 FROM log_turns WHERE scope = ?1)
                            OR EXISTS (SELECT 1 FROM log_chunks WHERE scope = ?1)",
            "SELECT '1' WHERE EXISTS (SELECT 1 FROM log_turns WHERE scope = $1::text)
                            OR EXISTS (SELECT 1 FROM log_chunks WHERE scope = $1::text)",
        ]);
        if sql_scalar(sql, "check_session_log", query, vec![session_id])
            .await?
            .is_some()
            || (self.has_legacy_log && has_legacy_session(sql, session_id).await?)
        {
            return Ok(true);
        }
        // Pre-SqlGates Postgres sessions can have only a SqlStore checkpoint.
        Ok(sql.dialect() == SqlDialect::Postgres
            && sql_scalar(
                sql,
                "check_legacy_sqlstore",
                "SELECT '1' WHERE to_regclass('states') IS NOT NULL",
                Vec::new(),
            )
            .await?
            .is_some()
            && sql_scalar(
                sql,
                "check_legacy_checkpoint",
                "SELECT '1' FROM states WHERE id = $1::text",
                vec![session_id],
            )
            .await?
            .is_some())
    }

    fn open_session_store(
        &self,
        model: &ModelSelection,
    ) -> Result<(Arc<GateFacts>, SessionStore), Error> {
        let facts = gate_facts(
            Arc::clone(&self.gates),
            self.effects.clone(),
            extract_for_model(model),
        );
        let store = nanocode::session_store(GateStateStore::new(Arc::clone(&facts)))?;
        Ok((facts, store))
    }
}

async fn sql_scalar(
    sql: &dyn Sql,
    op: &'static str,
    query: &'static str,
    params: Vec<&str>,
) -> Result<Option<String>, StoreError> {
    let results = sql
        .transaction(op, &[SqlStatement { sql: query, params }])
        .await?;
    Ok(results
        .into_iter()
        .next()
        .and_then(|rows| rows.into_iter().next())
        .and_then(|row| row.into_iter().next())
        .flatten())
}

async fn migrate_brain_tables(sql: &dyn Sql) -> Result<(), StoreError> {
    let stmts = [
        SqlStatement {
            sql: "CREATE TABLE IF NOT EXISTS centaur_session_summaries (session_id TEXT PRIMARY KEY, body TEXT NOT NULL)",
            params: Vec::new(),
        },
        SqlStatement {
            sql: "CREATE TABLE IF NOT EXISTS centaur_turn_restarts (session_id TEXT NOT NULL, request_id TEXT NOT NULL, restarts BIGINT NOT NULL, PRIMARY KEY (session_id, request_id))",
            params: Vec::new(),
        },
    ];
    sql.transaction("migrate_centaur_brain_tables", &stmts)
        .await
        .map(|_| ())
}

/// Persists a session's [`SessionRecord`] in `centaur_session_summaries`.
/// `SqlGates::log` (nanocode's Postgres layout) reports `keeps_records() == false`,
/// so `centaur-brain` stores the record here to recover model, thinking, and
/// `as_of` across restarts.
async fn save_record(sql: &dyn Sql, record: &SessionRecord, overwrite: bool) -> Result<(), Error> {
    let query = match (sql.dialect() == SqlDialect::Postgres, overwrite) {
        (true, true) => {
            "INSERT INTO centaur_session_summaries (session_id, body) VALUES ($1::text, $2::text) ON CONFLICT (session_id) DO UPDATE SET body = EXCLUDED.body"
        }
        (false, true) => {
            "INSERT INTO centaur_session_summaries (session_id, body) VALUES (?1, ?2) ON CONFLICT (session_id) DO UPDATE SET body = excluded.body"
        }
        (true, false) => {
            "INSERT INTO centaur_session_summaries (session_id, body) VALUES ($1::text, $2::text) ON CONFLICT (session_id) DO NOTHING"
        }
        (false, false) => {
            "INSERT INTO centaur_session_summaries (session_id, body) VALUES (?1, ?2) ON CONFLICT (session_id) DO NOTHING"
        }
    };
    let body = serde_json::to_string(&StateSummary {
        value: serde_json::to_string(record)?,
        ..StateSummary::default()
    })?;
    sql_scalar(
        sql,
        "write_centaur_session_summary",
        query,
        vec![&record.session_id, &body],
    )
    .await?;
    Ok(())
}

async fn load_record(sql: &dyn Sql, session_id: &str) -> Result<Option<SessionRecord>, Error> {
    let query = if sql.dialect() == SqlDialect::Postgres {
        "SELECT body FROM centaur_session_summaries WHERE session_id = $1::text"
    } else {
        "SELECT body FROM centaur_session_summaries WHERE session_id = ?1"
    };
    let Some(body) =
        sql_scalar(sql, "read_centaur_session_summary", query, vec![session_id]).await?
    else {
        return Ok(None);
    };
    let summary: StateSummary = serde_json::from_str(&body)?;
    Ok(Some(serde_json::from_str(&summary.value)?))
}

async fn bump_turn_restarts(
    sql: &dyn Sql,
    session_id: &str,
    request_id: &str,
) -> Result<u64, Error> {
    let query = if sql.dialect() == SqlDialect::Postgres {
        "INSERT INTO centaur_turn_restarts (session_id, request_id, restarts) VALUES ($1::text, $2::text, 1) ON CONFLICT (session_id, request_id) DO UPDATE SET restarts = centaur_turn_restarts.restarts + 1 RETURNING CAST(restarts AS TEXT)"
    } else {
        "INSERT INTO centaur_turn_restarts (session_id, request_id, restarts) VALUES (?1, ?2, 1) ON CONFLICT (session_id, request_id) DO UPDATE SET restarts = centaur_turn_restarts.restarts + 1 RETURNING CAST(restarts AS TEXT)"
    };
    let text = sql_scalar(
        sql,
        "bump_centaur_turn_restarts",
        query,
        vec![session_id, request_id],
    )
    .await?
    .ok_or("bump_turn_restarts returned no row")?;
    Ok(text.parse::<u64>()?)
}

/// Fail any turn that was already `Running` when this session opened and has
/// exceeded [`TURN_RESTARTS`] crash resumptions, preventing a poisoned turn
/// from crash-looping the brain across pod restarts. Returns the highest seq
/// appended if any turn was failed.
async fn fail_exhausted_restarts(
    sql: &dyn Sql,
    log: &SessionLog<dyn Sql>,
    session_id: &str,
) -> Result<Option<u64>, Error> {
    let mut max_seq = None;
    for turn in log.pending().await? {
        if turn.state != TurnState::Running {
            continue;
        }
        let restarts = bump_turn_restarts(sql, session_id, &turn.request_id).await?;
        if restarts > TURN_RESTARTS {
            warn!(
                session_id,
                request_id = %turn.request_id,
                restarts,
                "failing turn after exceeding crash restart limit"
            );
            let mut fields = Map::new();
            fields.insert(
                "error".to_owned(),
                json!(format!(
                    "turn interrupted by {restarts} restarts; giving up after {TURN_RESTARTS}"
                )),
            );
            if let Some((_, event)) = log
                .finish(&turn.request_id, TurnState::Failed, &fields)
                .await?
            {
                max_seq = Some(max_seq.map_or(event.seq, |cur: u64| cur.max(event.seq)));
            }
        }
    }
    Ok(max_seq)
}

fn now_epoch_ms() -> u64 {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .unwrap_or_default()
        .as_millis()
        .min(u128::from(u64::MAX)) as u64
}

fn turn_duration_limit(metadata: &str) -> Option<(u64, Option<u64>)> {
    let value: Value = serde_json::from_str(metadata).ok()?;
    let max_duration_ms = value
        .get("max_duration_ms")?
        .as_u64()
        .filter(|ms| *ms > 0)?;
    let deadline_epoch_ms = value.get("deadline_epoch_ms").and_then(Value::as_u64);
    Some((max_duration_ms, deadline_epoch_ms))
}

async fn has_legacy_nanocode_log(sql: &dyn Sql) -> Result<bool, Error> {
    let val = sql_scalar(
        sql,
        "check_legacy_nanocode_log",
        "SELECT CASE WHEN to_regclass('nanocode_log') IS NOT NULL THEN '1' ELSE '0' END",
        Vec::new(),
    )
    .await?;
    Ok(val.is_some_and(|v| v == "1"))
}

/// `SessionLog` seq seeded for a pre-cutover session that has rows in
/// `nanocode_log`. Legacy `OneLog` allocated event seqs in 16,384-seq blocks
/// independent of `nanocode_log.seq` row numbers, so seeding at `1 << 32`
/// guarantees new `event.id`s (`seq * 64 ≈ 2.75e11`, well within JS
/// `MAX_SAFE_INTEGER`) are strictly above any `lastEventId` cached by
/// `slackbotv2`.
const CUTOVER_SEQ_FLOOR: u64 = 1 << 32;

async fn seed_cutover_seq(log: &SessionLog<dyn Sql>) -> Result<u64, Error> {
    let marker = LoggedEvent {
        seq: CUTOVER_SEQ_FLOOR,
        request_id: None,
        created_at: 0,
        event: to_raw_value(&json!({"type": "centaur.cutover"}))?,
    };
    Ok(log.import_events(0, &[marker]).await?)
}

async fn has_legacy_session(sql: &dyn Sql, session_id: &str) -> Result<bool, Error> {
    let val = sql_scalar(
        sql,
        "has_legacy_nanocode_session",
        "SELECT '1' FROM nanocode_log WHERE scope = $1::text LIMIT 1",
        vec![session_id],
    )
    .await?;
    Ok(val.is_some())
}

#[cfg(test)]
pub(crate) mod tests {
    use super::*;
    use crate::admission::renewed_tokens;
    use centaur_codemode_protocol::token::ToolPolicy;

    #[test]
    fn fast_matches_only_the_selected_codex_model() {
        let astra = parse_model("gpt-6.3-astra").unwrap();
        let models = ["gpt-6.3-astra".to_string()];
        assert_eq!(codex_tier(&astra, &[]), ServiceTier::Standard);
        assert_eq!(codex_tier(&astra, &models), ServiceTier::Fast);
        for id in [
            "astra",
            "gpt-6.2-astra",
            "gpt-6.3-astra-fast",
            "claude-fable-5-2",
            "google/gpt-6.3-astra",
        ] {
            assert_eq!(
                codex_tier(&parse_model(id).unwrap(), &models),
                ServiceTier::Standard,
                "{id}"
            );
        }
    }

    #[test]
    fn codex_access_token_uses_the_subscription_transport_only() {
        use nanocode::oai::{OpenAiAuthMode, ResponsesHistory, transport::ResponsesTransport};

        let client = openai_client(None, CodexAuthMode::AccessToken)
            .unwrap()
            .default;
        let config = client.config();
        assert_eq!(client.auth_mode(), OpenAiAuthMode::ChatGpt);
        assert_eq!(config.api_base_url, "https://chatgpt.com/backend-api/codex");
        assert_eq!(config.responses_transport, ResponsesTransport::Https);
        assert_eq!(config.responses_history, ResponsesHistory::FullReplay);
        assert!(
            config
                .host_transport
                .as_ref()
                .unwrap()
                .interrupt_on_premature_generation_end("session")
        );
        assert!(!config.websocket_warmup && !config.store_responses);
        assert!(
            openai_client(Some("https://other.example/v1"), CodexAuthMode::AccessToken).is_err()
        );

        let api = openai_client(Some("https://regional.example/v1/"), CodexAuthMode::ApiKey)
            .unwrap()
            .default;
        assert_eq!(api.auth_mode(), OpenAiAuthMode::ApiKey);
        assert_eq!(api.config().api_base_url, "https://regional.example/v1");
    }

    #[tokio::test]
    async fn codex_proxy_only_forwards_credential_free_responses_posts() {
        use nanocode::http::{self, Layer};
        struct Reject;
        impl http::Sender for Reject {
            fn send(
                &self,
                _: http::Request,
            ) -> http::BoxFuture<'_, Result<http::Response, http::Error>> {
                Box::pin(async { Err(http::Error::new("reached proxy")) })
            }
        }
        let request = http::Request {
            url: "https://chatgpt.com/backend-api/codex/responses".into(),
            method: nanocode_http::Method::POST,
            headers: Default::default(),
            body: Default::default(),
        };
        let send = async |req| {
            CodexProxy::default()
                .send(req, http::Next::new(&Reject))
                .await
                .err()
                .unwrap()
                .to_string()
        };
        assert_eq!(send(request.clone()).await, "reached proxy");
        for header in ["authorization", "chatgpt-account-id"] {
            let mut local = request.clone();
            local.headers.insert(header, "unexpected".parse().unwrap());
            assert_ne!(send(local).await, "reached proxy");
        }
        let mut wrong = request.clone();
        wrong.url = "https://api.openai.com/v1/responses".into();
        assert_ne!(send(wrong).await, "reached proxy");
        let mut wrong = request;
        wrong.method = nanocode_http::Method::GET;
        assert_ne!(send(wrong).await, "reached proxy");
    }

    /// A subagent's running cell must not hold up its parent's model request,
    /// and neither session's request may replace the other's images.
    #[tokio::test]
    async fn codex_proxy_keeps_each_sessions_images_apart() {
        use nanocode::http::{self, Layer};
        struct Accept;
        impl http::Sender for Accept {
            fn send(
                &self,
                _: http::Request,
            ) -> http::BoxFuture<'_, Result<http::Response, http::Error>> {
                Box::pin(async { Err(http::Error::new("sent")) })
            }
        }
        let execution = codemode::ExecutionLock::default();
        let proxy = CodexProxy {
            image_view: Some(execution.clone()),
        };
        let send = async |thread: &str, content: Value| {
            let mut request = http::Request {
                url: "https://chatgpt.com/backend-api/codex/responses".into(),
                method: nanocode_http::Method::POST,
                headers: Default::default(),
                body: serde_json::to_vec(&json!({
                    "model": "gpt-6.3-astra", "store": false,
                    "input": [{"type": "message", "role": "user", "content": content}]
                }))
                .unwrap()
                .into(),
            };
            for (name, value) in [
                ("session-id", "parent"),
                ("thread-id", thread),
                ("x-openai-internal-codex-responses-lite", "true"),
            ] {
                request.headers.insert(name, value.parse().unwrap());
            }
            let sent = proxy.send(request, http::Next::new(&Accept));
            let error = tokio::time::timeout(Duration::from_secs(5), sent)
                .await
                .expect("the request waited for another session")
                .err()
                .unwrap();
            assert_eq!(error.to_string(), "sent");
        };
        let running = execution.slot("child").lock_owned().await;
        let image = json!([{"type": "input_image", "image_url": "data:image/png;base64,AA=="}]);
        send("parent", image).await;
        drop(running);
        send("child", json!([{"type": "input_text", "text": "hi"}])).await;
        assert!(execution.slot("parent").lock().await.is_some());
        assert!(execution.slot("child").lock().await.is_none());
    }

    #[tokio::test]
    async fn subscription_proxy_messages_request() {
        use axum::{Router, extract::Request, http::StatusCode, routing::post};

        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let base = format!("http://{}/v1/", listener.local_addr().unwrap());
        let (send, received) = oneshot::channel();
        let send = Arc::new(Mutex::new(Some(send)));
        let app = Router::new().fallback(post(async move |request: Request| {
            send.lock()
                .unwrap()
                .take()
                .unwrap()
                .send((request.uri().clone(), request.headers().clone()))
                .unwrap();
            StatusCode::BAD_REQUEST
        }));
        let server = tokio::spawn(async move { axum::serve(listener, app).await });
        tokio::task::spawn_blocking(move || {
            nanocode_executor::Builder::new_multi_thread()
                .enable_all()
                .build()
                .unwrap()
                .block_on(async {
                    let client =
                        claude_client(Some(&base), AnthropicAuthMode::SubscriptionProxy);
                    assert!(client.uses_subscription());
                    let request = serde_json::from_value(json!({
                        "model": "claude-fable-5-2",
                        "max_tokens": 8,
                        "messages": [{"role": "user", "content": [{"type": "text", "text": "hello"}]}]
                    }))
                    .unwrap();
                    assert!(client.create(&request).await.is_err());
                });
        })
        .await
        .unwrap();
        server.abort();
        let (uri, headers) = received.await.unwrap();
        assert_eq!(uri, "/v1/messages?beta=true");
        assert!(!headers.contains_key("x-api-key"));
        assert!(!headers.contains_key("authorization"));
        assert!(
            headers
                .get_all("anthropic-beta")
                .iter()
                .any(|value| value.to_str().unwrap().contains("oauth-2025-04-20"))
        );
    }

    #[test]
    fn security_backend_policy_checks_resolved_aliases() {
        let claude =
            AllowedBackends::parse(Some("claude"), Some("https://proxy.example/v1")).unwrap();
        let multi = AllowedBackends::parse(Some("codex, antigravity"), None).unwrap();
        for raw in [
            "luna",
            "gpt-6.3-astra",
            "neon",
            "google/gemini",
            "hydrogen",
            "claude-sonnet-4-6",
        ] {
            let model = parse_model(raw).unwrap();
            assert_eq!(claude.check(&model).is_ok(), raw.starts_with("claude"));
            assert_eq!(multi.check(&model).is_ok(), !raw.starts_with("claude"));
            assert!(
                AllowedBackends::parse(None, None)
                    .unwrap()
                    .check(&model)
                    .is_ok()
            );
        }
        for raw in ["", "claude,", "unknown"] {
            assert!(AllowedBackends::parse(Some(raw), None).is_err());
        }
        assert!(AllowedBackends::parse(Some("claude"), None).is_err());
    }

    #[test]
    fn parse_model_routes_neon_and_gemini_to_antigravity() {
        let neon = parse_model("neon").unwrap();
        assert_eq!(neon.backend.as_str(), antigravity::FAMILY);
        assert_eq!(neon.as_str(), "gemini-4-neon");

        let explicit = parse_model("gemini-4-neon").unwrap();
        assert_eq!(explicit.backend.as_str(), antigravity::FAMILY);
        assert_eq!(explicit.as_str(), "gemini-4-neon");

        let prefixed = parse_model("antigravity/gemini-4-neon").unwrap();
        assert_eq!(prefixed.backend.as_str(), antigravity::FAMILY);
        assert_eq!(prefixed.as_str(), "gemini-4-neon");

        let google_prefixed = parse_model("google/gemini-4-neon").unwrap();
        assert_eq!(google_prefixed.backend.as_str(), antigravity::FAMILY);
        assert_eq!(google_prefixed.as_str(), "gemini-4-neon");

        let hydrogen = parse_model("hydrogen").unwrap();
        assert_eq!(hydrogen.backend.as_str(), antigravity::FAMILY);
        assert_eq!(hydrogen.as_str(), "gemini-4-hydrogen");

        let explicit_hydrogen = parse_model("gemini-4-hydrogen").unwrap();
        assert_eq!(explicit_hydrogen.backend.as_str(), antigravity::FAMILY);
        assert_eq!(explicit_hydrogen.as_str(), "gemini-4-hydrogen");

        let prefixed_hydrogen = parse_model("antigravity/gemini-4-hydrogen").unwrap();
        assert_eq!(prefixed_hydrogen.backend.as_str(), antigravity::FAMILY);
        assert_eq!(prefixed_hydrogen.as_str(), "gemini-4-hydrogen");

        let google_hydrogen = parse_model("google/gemini-4-hydrogen").unwrap();
        assert_eq!(google_hydrogen.backend.as_str(), antigravity::FAMILY);
        assert_eq!(google_hydrogen.as_str(), "gemini-4-hydrogen");

        let luna = parse_model("luna").unwrap();
        assert_eq!(luna.backend.as_str(), "codex");

        let claude = parse_model("claude-sonnet-4-6").unwrap();
        assert_eq!(claude.backend.as_str(), "claude");

        assert!(parse_model("").is_err());
        assert!(parse_model("antigravity/").is_err());
    }

    #[test]
    fn parse_model_telemetry_extracts_completed_failed_and_retries() {
        let completed = json!({
            "source": "agent",
            "event": {
                "type": "model.call.completed",
                "payload": {
                    "call_index": 2,
                    "model": "gpt-5.4",
                    "status": "completed",
                    "attempt": 3,
                    "duration_ns": 12_345_000_000_u64,
                    "time_to_first_event_ns": 1_500_000_000_u64,
                    "time_to_first_output_ns": 4_200_000_000_u64,
                    "tool_calls": 1,
                    "usage": {
                        "input_tokens": 50_000,
                        "input_tokens_details": {
                            "cached_tokens": 42_000,
                            "cache_write_tokens": 1_000
                        },
                        "output_tokens": 900,
                        "output_tokens_details": {
                            "reasoning_tokens": 600
                        }
                    }
                }
            }
        });
        assert!(has_model_telemetry(&completed.to_string()));
        assert_eq!(
            parse_model_telemetry(&completed),
            Some(ModelTelemetry::CallCompleted {
                call_index: Some(2),
                model: Some("gpt-5.4"),
                status: Some("completed"),
                attempt: Some(3),
                retries: Some(2),
                duration_ns: Some(12_345_000_000),
                ttft_ms: Some(1_500),
                ttfo_ms: Some(4_200),
                tool_calls: Some(1),
                input_tokens: Some(50_000),
                cached_tokens: Some(42_000),
                cache_write_tokens: Some(1_000),
                output_tokens: Some(900),
                reasoning_tokens: Some(600),
            })
        );

        let retrying = json!({
            "source": "agent",
            "event": {
                "type": "model.attempt.retrying",
                "payload": {
                    "model_call_index": 2,
                    "attempt": 1,
                    "next_attempt": 2,
                    "max_attempts": 5,
                    "delay_ns": 2_500_000_000_u64,
                    "error_class": "rate_limit",
                    "server_requested_delay": true,
                    "error": "429 Too Many Requests"
                }
            }
        });
        assert!(has_model_telemetry(&retrying.to_string()));
        assert_eq!(
            parse_model_telemetry(&retrying),
            Some(ModelTelemetry::AttemptRetrying {
                call_index: Some(2),
                attempt: Some(1),
                next_attempt: Some(2),
                max_attempts: Some(5),
                delay_ms: Some(2_500),
                error_class: Some("rate_limit"),
                server_requested_delay: Some(true),
                error: Some("429 Too Many Requests"),
            })
        );

        let failed = json!({
            "source": "agent",
            "event": {
                "type": "model.call.failed",
                "payload": {
                    "call_index": 3,
                    "model": "claude-sonnet-4-6",
                    "duration_ns": 5_000_000_000_u64,
                    "error": "upstream 503"
                }
            }
        });
        assert!(has_model_telemetry(&failed.to_string()));
        assert_eq!(
            parse_model_telemetry(&failed),
            Some(ModelTelemetry::CallFailed {
                call_index: Some(3),
                model: Some("claude-sonnet-4-6"),
                duration_ns: Some(5_000_000_000),
                error: Some("upstream 503"),
            })
        );

        let delta = json!({
            "source": "agent",
            "event": {
                "type": "assistant.delta",
                "payload": { "text": "hello" }
            }
        });
        assert!(!has_model_telemetry(&delta.to_string()));
        assert_eq!(parse_model_telemetry(&delta), None);
    }

    pub(crate) fn run_on_executor<F: Future<Output = ()>>(fut: F) {
        nanocode_executor::Builder::new_multi_thread()
            .enable_all()
            .build()
            .unwrap()
            .block_on(fut);
    }

    async fn test_storage(path: &std::path::Path) -> Storage {
        let sql: Arc<dyn Sql> = Arc::new(Sqlite::open(path, Synchronous::Normal).unwrap());
        let session_log_migrated = SessionLog::migrate(sql.as_ref()).await.unwrap();
        migrate_brain_tables(sql.as_ref()).await.unwrap();
        Storage {
            sql,
            session_log_migrated,
            gates: Arc::new(MemoryGates::new()),
            effects: codemode::effects(),
            has_legacy_log: false,
            _tempdir: None,
        }
    }

    /// `ExecutionLock` pairs a tool call with the model request that made it by
    /// session, so nanocode must name sessions alike in both, subagents included.
    #[test]
    fn nanocode_names_each_session_alike_in_tool_calls_and_requests() {
        use nanocode::tool_contract::{
            Tool, ToolCallFuture, ToolContext, ToolDefinition, ToolInput, ToolOutput, ToolResult,
        };
        type Names = Arc<Mutex<Vec<String>>>;
        struct Probe(Names);
        impl Tool for Probe {
            fn definition(&self) -> ToolDefinition {
                ToolDefinition::function("centaur_execute", "", json!({"type": "object"}))
            }
            fn execute<'a, 'b, 'f>(
                &'a self,
                _: ToolInput,
                context: ToolContext<'b>,
            ) -> ToolCallFuture<'f, ToolResult>
            where
                'a: 'f,
                'b: 'f,
                Self: 'f,
            {
                self.0.lock().unwrap().push(context.session_id().into());
                Box::pin(async { Ok(ToolOutput::text("ok")) })
            }
        }
        struct Record(CodexHost, Names);
        impl HostTransport for Record {
            fn connect<'a>(
                &'a self,
                request: HostConnectRequest<'a>,
            ) -> HostFuture<'a, Result<ConnectedHost, HostError>> {
                self.0.connect(request)
            }
            fn http_body<'a>(
                &'a self,
                request: HostConnectRequest<'a>,
                body: nanocode_http::layer::RequestBody,
            ) -> HostFuture<'a, Result<HostHttpResponse, HostError>> {
                let headers = request.http_headers().unwrap();
                let name = headers["thread-id"].to_str().unwrap().to_owned();
                self.1.lock().unwrap().push(name);
                self.0.http_body(request, body)
            }
            fn sleep<'a>(&'a self, id: &'a str, duration: Duration) -> HostFuture<'a, ()> {
                self.0.sleep(id, duration)
            }
        }

        let server = tokio::runtime::Runtime::new().unwrap();
        let (url, _) = server.block_on(crate::server::tests::model_server(None));
        run_on_executor(async {
            let (calls, requests) = (Names::default(), Names::default());
            let client = OpenAi::builder("test")
                .api_base_url(&url)
                .host_transport(Record(
                    CodexHost {
                        client: nanocode_http::client(),
                        proxy: None,
                        stall_limit: stall::LIMIT,
                        stalled: stall::Stalled::default(),
                    },
                    Arc::clone(&requests),
                ))
                .transport(nanocode::oai::transport::ResponsesTransport::Https)
                .websocket_warmup(false)
                .build()
                .unwrap();
            let tools = Tools::builder()
                .without_defaults()
                .exposure(ToolExposure::DirectOnly)
                .tool(Probe(Arc::clone(&calls)));
            let runtime = Nanocode::builder()
                .openai(CodexHarness::new(client))
                .tools(tools.build().unwrap())
                .without_cua()
                .runner_management(false)
                .build_async()
                .await
                .unwrap();
            let (parent, _parent_events) = runtime
                .spawn()
                .harness_model(parse_model("luna").unwrap())
                .build()
                .await
                .unwrap();
            let (child, _child_events) = parent.spawn().await.unwrap();
            for agent in [&parent, &child] {
                agent.prompt("go").await.unwrap().result().await.unwrap();
            }
            let (parent, child) = (parent.session_id(), child.session_id());
            assert_ne!(parent, child);
            assert_eq!(*calls.lock().unwrap(), [parent, child]);
            assert_eq!(*requests.lock().unwrap(), [parent, parent, child, child]);
        });
    }

    #[test]
    fn reopening_question_log_cancels_lost_waiters_once_and_keeps_answers() {
        use crate::user_input::{History, Operation, Questions};
        use centaur_session_core::user_input::{
            SESSION_USER_INPUT_REQUESTED_EVENT, SESSION_USER_INPUT_RESOLVED_EVENT,
        };
        run_on_executor(async {
            let dir = tempfile::tempdir().unwrap();
            let storage = test_storage(&dir.path().join("questions.sqlite")).await;
            let log = Arc::new(ThreadLog::new(
                storage.sql.clone(),
                "questions",
                &storage.session_log_migrated,
            ));
            let mut entries = Vec::new();
            for id in ["open", "done"] {
                let request = json!({
                    "request_id": id,
                    "execution_id": "exe",
                    "status": "pending",
                    "requester_user_id": "U1",
                    "questions": [{"id": "scope", "question": "Choose"}]
                });
                entries.push(LogEntry {
                    request_id: Some("exe".into()),
                    event: to_raw_value(&json!({
                        "type": SESSION_USER_INPUT_REQUESTED_EVENT,
                        "payload": request
                    }))
                    .unwrap(),
                });
            }
            entries.push(LogEntry {
                request_id: Some("exe".into()),
                event: to_raw_value(&json!({
                    "type": SESSION_USER_INPUT_RESOLVED_EVENT,
                    "payload": {
                        "request_id": "done",
                        "execution_id": "exe",
                        "status": "resolved",
                        "reason": "answered"
                    },
                    "answers": {"scope": {"answers": ["UI"]}}
                }))
                .unwrap(),
            });
            log.append(&entries).await.unwrap();
            for _ in 0..2 {
                let (history, seq) = History::load(&log).await.unwrap();
                let q = Questions::start(log.clone(), watch::channel(seq).0, history, None)
                    .await
                    .unwrap();
                assert_eq!(
                    q.api(Operation::List).await.unwrap(),
                    json!({"requests": []})
                );
                assert_eq!(
                    q.api(Operation::Get {
                        id: "open".into(),
                        include_turn_tokens: false,
                    })
                    .await
                    .unwrap()["status"],
                    "cancelled"
                );
                assert_eq!(
                    q.api(Operation::Get {
                        id: "done".into(),
                        include_turn_tokens: false,
                    })
                    .await
                    .unwrap()["answers"],
                    json!({"scope": {"answers": ["UI"]}})
                );
                assert_eq!(log.page(0, PAGE_LIMIT).await.unwrap().events.len(), 4);
            }
        });
    }

    #[test]
    fn bounded_replay_matches_full_projection_at_every_cursor() {
        use crate::projector::{EVENTS_PER_ENTRY, Entry, Projector, StreamEvent};

        async fn project(log: &ThreadLog, start: u64, bounded: bool) -> (Vec<StreamEvent>, usize) {
            let mut projector = Projector::resume(log.scope(), "thread", start != 0);
            let mut after = start;
            let mut events = Vec::new();
            let mut pages = 0;
            loop {
                let mut page = if bounded {
                    log.page_bounded(after, PAGE_LIMIT, PAGE_BYTES)
                        .await
                        .unwrap()
                } else {
                    log.page(after, PAGE_LIMIT).await.unwrap()
                };
                pages += 1;
                project_inputs(log, &mut page.events, None).await.unwrap();
                for item in page.events {
                    let item = item.expanded(log.scope()).unwrap();
                    events.extend(projector.project(&Entry {
                        seq: item.seq,
                        request_id: item.request_id.as_deref(),
                        created_at_ms: item.created_at,
                        body: &serde_json::from_str(item.event.get()).unwrap(),
                    }));
                }
                if !page.has_more {
                    return (events, pages);
                }
                assert!(page.next_cursor > after);
                after = page.next_cursor;
            }
        }

        run_on_executor(async {
            let dir = tempfile::tempdir().unwrap();
            let storage = test_storage(&dir.path().join("resume.sqlite")).await;
            let log = ThreadLog::new(storage.sql, "resume", &storage.session_log_migrated);
            let submit = async |id: &str, steer: bool| {
                let submission = Submission {
                    request_id: id.into(),
                    prompt: Prompt::new(id),
                    hand: None,
                    metadata: to_raw_value(&json!({"public_input":{
                        "type":"session.user_message","payload":{"text":id},"await_steer":steer
                    }}))
                    .unwrap(),
                };
                log.submit(&submission).await.unwrap();
            };
            let append = async |id: &str, body: Value| {
                log.append(&[LogEntry {
                    request_id: Some(id.into()),
                    event: to_raw_value(&body).unwrap(),
                }])
                .await
                .unwrap()[0]
                    .seq
            };
            let finish = async |id: &str, state| {
                log.finish(id, state, &Map::new())
                    .await
                    .unwrap()
                    .unwrap()
                    .1
                    .seq
            };
            let last_id = |seq| (seq + 1) * EVENTS_PER_ENTRY - 1;
            let boundary = async |id| replay_boundary(&log, id, u64::MAX).await.unwrap();

            submit("never-started", false).await;
            let cancelled = finish("never-started", TurnState::Cancelled).await;
            assert_eq!(boundary(last_id(cancelled)).await, 0);
            for turn in ["one", "two"] {
                submit(turn, false).await;
                log.start(turn).await.unwrap();
                finish(turn, TurnState::Completed).await;
            }
            let settled = log.turn("two").await.unwrap().unwrap().last_seq.unwrap();
            assert_eq!(boundary(0).await, 0);
            assert_eq!(boundary(last_id(settled)).await, settled);
            assert!(boundary(settled * EVENTS_PER_ENTRY).await < settled);
            assert!(replay_boundary(&log, u64::MAX, settled - 1).await.unwrap() < settled);

            submit("active", false).await;
            log.start("active").await.unwrap();
            let child = |id, state: &str| {
                json!({"source":"subagent","update":{
                    "type":"status","id":id,"status":{"state":state}
                }})
            };
            let question = |kind: &str, id: &str| {
                json!({"type":format!("session.user_input.{kind}"),
                "payload":{"request_id":id,"execution_id":"active"}})
            };
            append("active", child(8, "running")).await;
            append("active", child(9, "running")).await;
            append("active", question("requested", "q1")).await;
            submit("steer", true).await;
            let mid = append(
                "active",
                json!({"source":"agent","event":{
                    "type":"assistant.delta","payload":{"text":"hello"}
                }}),
            )
            .await;
            assert_eq!(boundary(last_id(mid)).await, settled);
            let (mut live, _) = project(&log, 0, false).await;
            let cursor = mid * EVENTS_PER_ENTRY;
            let (mut replay, _) = project(&log, boundary(cursor).await, true).await;
            live.retain(|e| e.id > cursor);
            replay.retain(|e| e.id > cursor);
            assert!(!live.is_empty());
            assert_eq!(live, replay);
            append(
                "steer",
                json!({"type":"session.steer_outcome","payload":{"steered":true}}),
            )
            .await;
            let digest = log.turn("steer").await.unwrap().unwrap().digest;
            log.withdraw_steered("steer", &digest)
                .await
                .unwrap()
                .unwrap();
            append("active", question("resolved", "q1")).await;
            append("active", question("resolved", "q1")).await;
            append("active", child(9, "completed")).await;
            append("active", child(8, "completed")).await;
            append("active", question("requested", "q2")).await;
            submit("next", true).await;
            let terminal = finish("active", TurnState::Failed).await;
            // The queued request overlaps the failed turn. Its pending
            // public input must survive until running resolves the steer.
            assert_eq!(boundary(last_id(terminal)).await, settled);
            log.start("next").await.unwrap();
            let (full, _) = project(&log, 0, false).await;
            assert!(full.iter().any(|e| e.data.contains("subagent-2")));
            assert!(full.iter().any(|e| e.data.contains("\"steered\":true")));
            assert_eq!(
                full.iter()
                    .filter(|e| e.event_type == "session.user_input.resolved")
                    .count(),
                2
            );
            for cursor in
                full.iter()
                    .map(|e| e.id)
                    .chain([last_id(settled), last_id(mid), last_id(terminal)])
            {
                let start = boundary(cursor).await;
                let (mut resumed, _) = project(&log, start, true).await;
                resumed.retain(|e| e.id > cursor);
                assert_eq!(
                    resumed,
                    full.iter()
                        .filter(|e| e.id > cursor)
                        .cloned()
                        .collect::<Vec<_>>(),
                    "cursor {cursor}"
                );
            }

            // Fewer than 500 entries but more than two byte budgets, with
            // distinct progress on both sides of each sealed chunk boundary.
            let entries: Vec<_> = (0..160)
                .map(|n| LogEntry {
                    request_id: Some("next".into()),
                    event: to_raw_value(&json!({"type":"session.progress_update",
                    "payload":{"index":n},"padding":"x".repeat(14000)}))
                    .unwrap(),
                })
                .collect();
            log.append(&entries).await.unwrap();
            finish("next", TurnState::Completed).await;
            let (mut expected, pages) = project(&log, 0, false).await;
            assert_eq!(pages, 1);
            let cursor = last_id(terminal);
            expected.retain(|e| e.id > cursor);
            assert_eq!(
                expected
                    .iter()
                    .filter(|e| e.event_type == "session.progress_update")
                    .count(),
                160
            );
            let (mut resumed, pages) = project(&log, boundary(cursor).await, true).await;
            assert!(pages >= 3);
            resumed.retain(|e| e.id > cursor);
            assert_eq!(resumed, expected);
        });
    }

    #[test]
    fn committed_input_survives_reopen_without_a_second_append() {
        run_on_executor(async {
            let dir = tempfile::tempdir().unwrap();
            let storage = test_storage(&dir.path().join("committed.sqlite")).await;
            let open = |id: &str| {
                ThreadLog::new(
                    Arc::clone(&storage.sql),
                    id.to_owned(),
                    &storage.session_log_migrated,
                )
            };
            let submission = |id: &str, thinking: Thinking| Submission {
                request_id: id.to_owned(),
                prompt: Prompt::new(id),
                hand: None,
                metadata: to_raw_value(&json!({
                    "session": {
                        "model": parse_model("claude-fable-5-2").unwrap(),
                        "thinking": thinking,
                    }
                }))
                .unwrap(),
            };
            let mut turn = submission("same-id", Thinking::Medium);
            let input = json!({"type":"session.user_message","payload":{"text":"original"}});
            turn.metadata =
                to_raw_value(&json!({"public_input": input, "tool_token":"private"})).unwrap();
            {
                let log = open("one");
                log.submit(&submission("legacy", Thinking::Medium))
                    .await
                    .unwrap();
                log.submit(&turn).await.unwrap();
                log.finish("same-id", TurnState::Completed, &Map::new())
                    .await
                    .unwrap();
            }
            turn.metadata =
                to_raw_value(&json!({"public_input":{"payload":{"text":"other"}}})).unwrap();
            open("two").submit(&turn).await.unwrap();
            let log = open("one");
            assert!(matches!(
                log.submit(&turn).await.unwrap(),
                Submitted::Existing(_)
            ));
            let mut events = log.page(0, PAGE_LIMIT).await.unwrap().events;
            let mut wrong = events[1].clone();
            wrong.seq += 1;
            assert!(project_inputs(&log, &mut [wrong], None).await.is_err());
            project_inputs(&log, &mut events, None).await.unwrap();
            let bodies: Vec<Value> = events
                .iter()
                .map(|e| serde_json::from_str(e.event.get()).unwrap())
                .collect();
            assert_eq!(bodies[0]["type"], "queued"); // Legacy public event keeps its original cursor.
            assert_eq!(bodies[1], input);
            assert_eq!(bodies[2]["type"], "result");
        });
    }

    #[test]
    fn retired_restricted_threads_cannot_resume_as_ordinary_sessions() {
        run_on_executor(async {
            let dir = tempfile::tempdir().unwrap();
            let storage = test_storage(&dir.path().join("retired.sqlite")).await;
            let log = ThreadLog::new(
                Arc::clone(&storage.sql),
                uuid::Uuid::now_v7().to_string(),
                &storage.session_log_migrated,
            );
            let turn = Submission {
                request_id: "retired".into(),
                prompt: Prompt::new("retired"),
                hand: None,
                metadata: to_raw_value(&json!({
                    "responses_eval_session": {"model": "gpt-6.3-astra"}
                }))
                .unwrap(),
            };
            log.submit(&turn).await.unwrap();
            let Err(error) = first_settings(&log).await else {
                panic!("retired session was accepted");
            };
            assert!(matches!(ThreadError::from(error), ThreadError::Retired));
        });
    }

    #[test]
    fn retired_shared_roots_block_replay_dispatch_and_decisions_without_driving_the_log() {
        with_steer_brain(async |brain, mut room| {
            room.key = "api:acl_test:s:room".into();
            let sql = brain.storage.sql.as_ref();
            let root = SessionRecord::root(&room.session_id, brain.default_model.clone(), None);
            save_record(sql, &root, false).await.unwrap();
            let log = ThreadLog::new(
                Arc::clone(&brain.storage.sql),
                room.session_id.clone(),
                &brain.storage.session_log_migrated,
            );
            for id in ["running", "queued"] {
                log.submit(&Submission {
                    request_id: id.into(),
                    prompt: Prompt::new(id),
                    hand: None,
                    metadata: to_raw_value(&json!({
                        (SHARED_FORMAT_KEY): SHARED_FORMAT,
                        "session": {"model": brain.default_model, "thinking": "low"},
                        "dispatch": {"mode": "compare", "speaker_id": "one"}
                    }))
                    .unwrap(),
                })
                .await
                .unwrap();
            }
            log.start("running").await.unwrap().unwrap();
            // Neither turn metadata nor a switched session can bless an old root.
            let mut child = SessionRecord::root(
                switched_session_id(&room.session_id, "queued"),
                brain.default_model.clone(),
                None,
            );
            child
                .metadata
                .insert(SHARED_FORMAT_KEY.into(), json!(SHARED_FORMAT));
            save_record(sql, &child, false).await.unwrap();

            let (reply, answer) = oneshot::channel();
            brain
                .clone()
                .handle(Command::Page {
                    thread: room.clone(),
                    cursor: PageCursor::Resume(0),
                    reply,
                })
                .await;
            assert!(matches!(answer.await.unwrap(), Err(ThreadError::Retired)));
            let (reply, answer) = oneshot::channel();
            brain
                .clone()
                .handle(Command::CheckSharedRoot {
                    session_id: room.session_id.clone(),
                    reply,
                })
                .await;
            assert!(matches!(answer.await.unwrap(), Err(ThreadError::Retired)));
            let result = brain
                .dispatch_command(
                    &room,
                    "new".into(),
                    "acl_test".into(),
                    Dispatch::Start {
                        mode: centaur_session_core::dispatch::Mode::Compare,
                        speaker_id: "one".into(),
                        client_message_id: "new".into(),
                        text: "follow up".into(),
                    },
                )
                .await;
            assert!(matches!(result, Err(ThreadError::Retired)));
            assert!(brain.open_thread(&room.session_id).is_none());
            assert!(log.turn("new").await.unwrap().is_none());
            assert_eq!(
                log.turn("running").await.unwrap().unwrap().state,
                TurnState::Running
            );
            assert_eq!(
                log.turn("queued").await.unwrap().unwrap().state,
                TurnState::Queued
            );
            let saved = load_record(sql, &room.session_id).await.unwrap().unwrap();
            assert_eq!(saved.metadata, root.metadata);
        });
    }

    #[test]
    fn a_shared_log_without_a_root_is_never_adopted() {
        with_steer_brain(async |brain, mut room| {
            for key in ["C123:1.2", "slack:bot:ea:T1:C123:1.2"] {
                room.key = key.into();
                room.session_id = uuid::Uuid::now_v7().to_string();
                let log = ThreadLog::new(
                    Arc::clone(&brain.storage.sql),
                    room.session_id.clone(),
                    &brain.storage.session_log_migrated,
                );
                if key.starts_with("slack:") {
                    seed_cutover_seq(&log).await.unwrap();
                } else {
                    log.submit(&Submission {
                        request_id: "old".into(),
                        prompt: Prompt::new("old"),
                        hand: None,
                        metadata: to_raw_value(&json!({})).unwrap(),
                    })
                    .await
                    .unwrap();
                }
                let create = Open::Create {
                    model: None,
                    thinking: None,
                    as_of: None,
                    interactive: InteractiveTools::default(),
                };
                for open in [Open::Existing, create] {
                    let Err(error) = brain.thread(&room, open).await else {
                        panic!("adopted {key}");
                    };
                    assert!(matches!(ThreadError::from(error), ThreadError::Retired));
                }
                assert!(
                    load_record(brain.storage.sql.as_ref(), &room.session_id)
                        .await
                        .unwrap()
                        .is_none()
                );
            }
        });
    }

    #[test]
    fn only_new_shared_roots_get_a_format_and_reopen_with_the_same_tools() {
        with_steer_brain(async |brain, _| {
            let sql = brain.storage.sql.as_ref();
            for (key, shared) in [
                ("slack:T1:C123:1.2", true),
                ("api:acl_test:s:room", true),
                ("slack:bot:ea:T1:D123:1.2", false),
                ("api:acl_test:p:personal", false),
                ("api:acl_test:case:one:inq_1", false),
                ("wf:task:agent:summary", false),
            ] {
                let id = uuid::Uuid::now_v7().to_string();
                assert!(
                    brain
                        .open(&id, key, Open::Existing, None)
                        .await
                        .unwrap()
                        .is_none()
                );
                assert!(load_record(sql, &id).await.unwrap().is_none());
                let create = Open::Create {
                    model: None,
                    thinking: None,
                    as_of: None,
                    interactive: InteractiveTools {
                        questions: true,
                        accounts: false,
                    },
                };
                for open in [create, Open::Existing] {
                    let thread = brain.open(&id, key, open, None).await.unwrap().unwrap();
                    let active = thread.active_session();
                    assert!(active.interactive.questions);
                    let _ = active.inbox.shutdown().await;
                    let record = load_record(sql, &id).await.unwrap().unwrap();
                    assert_eq!(
                        record.metadata.get(SHARED_FORMAT_KEY).cloned(),
                        shared.then(|| json!(SHARED_FORMAT)),
                        "{key}"
                    );
                }
                if shared {
                    let mut record = load_record(sql, &id).await.unwrap().unwrap();
                    record.metadata.insert(SHARED_FORMAT_KEY.into(), json!("1"));
                    save_record(sql, &record, true).await.unwrap();
                    let Err(error) = brain.open(&id, key, Open::Existing, None).await else {
                        panic!("accepted invalid format in {key}");
                    };
                    assert!(matches!(ThreadError::from(error), ThreadError::Retired));
                }
            }
        });
    }

    #[test]
    fn cutover_marker_advances_session_log_seq_without_emitting_events() {
        run_on_executor(async {
            let dir = tempfile::tempdir().unwrap();
            let storage = test_storage(&dir.path().join("cutover.sqlite")).await;
            let log = SessionLog::new(
                Arc::clone(&storage.sql),
                "sess-cutover",
                &storage.session_log_migrated,
            );

            assert_eq!(seed_cutover_seq(&log).await.unwrap(), CUTOVER_SEQ_FLOOR);
            assert_eq!(
                user_input::History::load(&log).await.unwrap().1,
                CUTOVER_SEQ_FLOOR
            );

            let appended = log
                .append(&[LogEntry {
                    request_id: Some("req-1".to_owned()),
                    event: to_raw_value(&json!({"type": "running", "request_id": "req-1"}))
                        .unwrap(),
                }])
                .await
                .unwrap();
            assert!(appended[0].seq > CUTOVER_SEQ_FLOOR);

            let mut projector = crate::projector::Projector::new("sess-cutover", "slack:C1:1.0");
            let projected: Vec<_> = log
                .page(0, 10)
                .await
                .unwrap()
                .events
                .into_iter()
                .flat_map(|event| {
                    let body: Value = serde_json::from_str(event.event.get()).unwrap();
                    projector.project(&crate::projector::Entry {
                        seq: event.seq,
                        request_id: event.request_id.as_deref(),
                        created_at_ms: event.created_at,
                        body: &body,
                    })
                })
                .collect();
            assert!(!projected.is_empty());
            assert!(
                projected
                    .iter()
                    .all(|e| e.id >= appended[0].seq * crate::projector::EVENTS_PER_ENTRY)
            );
        });
    }

    #[test]
    fn session_log_has_private_call_detects_root_and_subagent_entries() {
        use crate::codemode::Turns as _;
        run_on_executor(async {
            let dir = tempfile::tempdir().unwrap();
            let storage = test_storage(&dir.path().join("private-log.sqlite")).await;

            // 1. Subagent shared call alone stays non-private.
            let shared_log = SessionLog::new(
                Arc::clone(&storage.sql),
                "sess-subagent-shared",
                &storage.session_log_migrated,
            );
            shared_log
                .append(&[LogEntry {
                    request_id: Some("req-1".to_owned()),
                    event: to_raw_value(&json!({
                        "source": "subagent",
                        "update": {
                            "type": "event",
                            "event": {
                                "type": "tool.result",
                                "payload": {
                                    "tool": "centaur_execute",
                                    "result": { "metadata": { "trace_scope": "shared" } }
                                }
                            }
                        }
                    }))
                    .unwrap(),
                }])
                .await
                .unwrap();
            assert!(!shared_log.has_private_call().await);

            // 2. Subagent private call marks the session log private.
            let subagent_priv_log = SessionLog::new(
                Arc::clone(&storage.sql),
                "sess-subagent-priv",
                &storage.session_log_migrated,
            );
            subagent_priv_log
                .append(&[LogEntry {
                    request_id: Some("req-1".to_owned()),
                    event: to_raw_value(&json!({
                        "source": "subagent",
                        "update": {
                            "type": "event",
                            "event": {
                                "type": "tool.result",
                                "payload": {
                                    "tool": "centaur_execute",
                                    "result": { "metadata": { "trace_scope": "private" } }
                                }
                            }
                        }
                    }))
                    .unwrap(),
                }])
                .await
                .unwrap();
            assert!(subagent_priv_log.has_private_call().await);

            // 3. Root agent private call still marks the session log private.
            let root_priv_log = SessionLog::new(
                Arc::clone(&storage.sql),
                "sess-root-priv",
                &storage.session_log_migrated,
            );
            root_priv_log
                .append(&[LogEntry {
                    request_id: Some("req-1".to_owned()),
                    event: to_raw_value(&json!({
                        "source": "agent",
                        "event": {
                            "type": "tool.result",
                            "payload": {
                                "tool": "centaur_execute",
                                "result": { "metadata": { "trace_scope": "private" } }
                            }
                        }
                    }))
                    .unwrap(),
                }])
                .await
                .unwrap();
            assert!(root_priv_log.has_private_call().await);
        });
    }

    #[test]
    fn session_record_survives_restart() {
        run_on_executor(async {
            let dir = tempfile::tempdir().unwrap();
            let db_path = dir.path().join("restart.sqlite");
            let session_id = uuid::Uuid::now_v7().to_string();
            let model = parse_model("claude-sonnet-4-6").unwrap();

            {
                let storage = test_storage(&db_path).await;
                let mut record = SessionRecord::root(&session_id, model.clone(), None);
                record.initial = Some(InitialSettings {
                    thinking: Thinking::High,
                    service_tier: ServiceTier::default(),
                });
                record
                    .metadata
                    .insert(AS_OF_KEY.to_owned(), json!("2025-01-01"));
                save_record(storage.sql.as_ref(), &record, false)
                    .await
                    .unwrap();
            }

            {
                let storage = test_storage(&db_path).await;
                let recovered = load_record(storage.sql.as_ref(), &session_id)
                    .await
                    .unwrap()
                    .expect("session record must survive restart");
                assert_eq!(recovered.model, model);
                assert_eq!(recovered.initial.map(|i| i.thinking), Some(Thinking::High));
                assert_eq!(
                    recovered.metadata.get(AS_OF_KEY),
                    Some(&json!("2025-01-01"))
                );
            }
        });
    }

    #[test]
    fn exhausted_crash_restarts_fail_running_turn() {
        run_on_executor(async {
            let dir = tempfile::tempdir().unwrap();
            let storage = test_storage(&dir.path().join("restarts.sqlite")).await;
            let session_id = "sess-crash-loop";
            let log = SessionLog::new(
                Arc::clone(&storage.sql),
                session_id,
                &storage.session_log_migrated,
            );

            log.submit(&Submission {
                request_id: "req-poison".to_owned(),
                prompt: Prompt::new("crash me"),
                hand: None,
                metadata: to_raw_value(&json!({})).unwrap(),
            })
            .await
            .unwrap();
            log.start("req-poison").await.unwrap();

            for _ in 0..TURN_RESTARTS {
                fail_exhausted_restarts(storage.sql.as_ref(), &log, session_id)
                    .await
                    .unwrap();
                assert_eq!(
                    log.turn("req-poison").await.unwrap().unwrap().state,
                    TurnState::Running
                );
            }
            fail_exhausted_restarts(storage.sql.as_ref(), &log, session_id)
                .await
                .unwrap();
            assert_eq!(
                log.turn("req-poison").await.unwrap().unwrap().state,
                TurnState::Failed
            );
        });
    }

    #[test]
    fn opening_locks_serialize_same_session_without_blocking_others() {
        run_on_executor(async {
            let opening = Arc::new(OpeningLocks::default());

            // Hold session A's opening lock.
            let entry_a1 = opening.entry("sess-a");
            let guard_a1 = entry_a1.lock().await;

            // Session B opens concurrently without blocking on session A.
            {
                let entry_b = opening.entry("sess-b");
                let _guard_b = entry_b.lock().await;
            }
            assert!(!opening.locks.lock().unwrap().contains_key("sess-b"));

            // A second caller for session A waits until the first releases.
            let acquired_a2 = Arc::new(AtomicBool::new(false));
            let opening_a2 = Arc::clone(&opening);
            let flag_a2 = Arc::clone(&acquired_a2);
            let (entered_tx, entered_rx) = oneshot::channel();
            let waiter = nanocode_executor::spawn(async move {
                let entry_a2 = opening_a2.entry("sess-a");
                let _ = entered_tx.send(());
                let _guard_a2 = entry_a2.lock().await;
                flag_a2.store(true, Ordering::Release);
            });
            entered_rx.await.unwrap();
            nanocode_executor::sleep(Duration::from_millis(20)).await;
            assert!(!acquired_a2.load(Ordering::Acquire));

            // A cancelled waiter for session A does not leak its entry.
            let cancelled = {
                let entry_a3 = opening.entry("sess-a");
                drop(entry_a3);
                true
            };
            assert!(cancelled);

            // Releasing session A lets the queued waiter proceed and cleans up.
            drop(guard_a1);
            drop(entry_a1);
            waiter.await.unwrap();
            assert!(acquired_a2.load(Ordering::Acquire));
            assert!(opening.locks.lock().unwrap().is_empty());
        });
    }

    #[test]
    fn a_steer_on_a_question_enabled_turn_stays_in_the_active_inbox() {
        check_steer_with_queued_turn(false);
    }

    #[test]
    fn accepted_steer_is_withdrawn_before_an_earlier_turn_switches_sessions() {
        check_steer_with_queued_turn(true);
    }

    fn with_steer_brain(test: impl AsyncFnOnce(Arc<Brain>, ThreadRef)) {
        let runtime = tokio::runtime::Runtime::new().unwrap();
        let (url, code_mode) = runtime.block_on(async {
            let (url, _) = crate::server::tests::model_server(None).await;
            (url, codemode::tests::code_mode("http://127.0.0.1:1"))
        });
        run_on_executor(async {
            let brain = Arc::new(Brain {
                allowed: AllowedBackends::ALL,
                storage: open_storage(None, codemode::effects()).await.unwrap(),
                default_model: parse_model("luna").unwrap(),
                thinking: Thinking::Low,
                codex_fast_models: Vec::new(),
                openai: openai_client(Some(&url), CodexAuthMode::ApiKey).unwrap(),
                anthropic_base_url: None,
                anthropic_auth_mode: AnthropicAuthMode::ApiKey,
                google: google(None),
                code_mode,
                hands: None,
                activity_events: None,
                tracer: None,
                capture_transcripts: false,
                capture_tool_traces: false,
                threads: Default::default(),
                opening: Default::default(),
                opened: watch::channel(0).0,
            });
            let root = ThreadRef {
                key: "slack:T:C:1".into(),
                session_id: uuid::Uuid::now_v7().to_string(),
                system_prompt: Some(String::new()),
            };
            test(brain, root).await;
        });
    }

    fn test_claims(id: &str, requester: Option<&str>) -> TurnClaims {
        TurnClaims {
            iss: String::new(),
            aud: String::new(),
            sub: "prn_channel".into(),
            fallback_principal: None,
            requester: requester.map(str::to_owned),
            thread_key: "slack:T:C:1".into(),
            execution_id: id.into(),
            tools: ToolPolicy::default(),
            as_of: None,
            private_hosts: None,
            iat: 0,
            exp: i64::MAX,
        }
    }

    /// A stored token. The server verified it, so nothing here reads the signature.
    fn test_token(claims: &TurnClaims) -> codemode::TurnToken {
        let payload = URL_SAFE_NO_PAD.encode(serde_json::to_vec(claims).unwrap());
        codemode::TurnToken {
            requester: claims.requester.clone(),
            token: format!("e30.{payload}.sig"),
            expires_at: claims.exp,
            as_of: claims.as_of.clone(),
        }
    }

    fn test_hands_token(claims: &TurnClaims) -> codemode::HandsToken {
        codemode::HandsToken {
            token: test_token(claims).token,
            expires_at: claims.exp,
            principal: claims.sub.clone(),
        }
    }

    #[test]
    fn a_steer_needs_a_whole_token_set_of_its_own() {
        let bot = |id: &str| TurnClaims {
            sub: "prn_bot".into(),
            ..test_claims(id, None)
        };
        let tool = |id: &str| TurnClaims {
            fallback_principal: Some("prn_bot".into()),
            ..test_claims(id, Some("prn_ada"))
        };
        let running = codemode::Running {
            speaker: None,
            account_approver: None,
            cancel_requested: false,
            caller: None,
            request_id: "exe_1".into(),
            token: Some(test_token(&tool("exe_1"))),
            bot_token: Some(test_token(&bot("exe_1"))),
            hands_token: Some(test_hands_token(&test_claims("exe_1", None))),
        };
        let check =
            |tool: Option<TurnClaims>, bot: Option<TurnClaims>, hands: Option<TurnClaims>| {
                check_steer_tokens(
                    "exe_2",
                    Some("prn_ada"),
                    &running,
                    tool.as_ref().map(test_token).as_ref(),
                    bot.as_ref().map(test_token).as_ref(),
                    hands.as_ref().map(test_hands_token).as_ref(),
                )
            };
        let hands = |id: &str| test_claims(id, None);
        let all = || (tool("exe_2"), bot("exe_2"), hands("exe_2"));
        let (t, b, h) = all();
        assert_eq!(check(Some(t), Some(b), Some(h)), Ok(()));

        // Tool token carries `Some(private_hosts)` while bot and hands tokens carry `None`
        // (and grants may change between turn start and steer). Steer must still succeed.
        let (mut t, b, h) = all();
        t.private_hosts = Some(vec!["gmail.googleapis.com".into()]);
        let running_with_hosts = codemode::Running {
            token: Some(test_token(&TurnClaims {
                private_hosts: Some(vec![]),
                ..tool("exe_1")
            })),
            ..running.clone()
        };
        assert_eq!(
            check_steer_tokens(
                "exe_2",
                Some("prn_ada"),
                &running_with_hosts,
                Some(&test_token(&t)),
                Some(&test_token(&b)),
                Some(&test_hands_token(&h)),
            ),
            Ok(())
        );

        let (t, b, h) = all();
        for (tool, bot, hands) in [
            (None, Some(b.clone()), Some(h.clone())),
            (Some(t.clone()), None, Some(h.clone())),
            (Some(t), Some(b), None),
        ] {
            assert_eq!(
                check(tool, bot, hands),
                Err("steer has no access of its own")
            );
        }

        type Change = fn(&mut TurnClaims, &mut TurnClaims, &mut TurnClaims);
        let mixed = "steer tokens do not belong together";
        let changes: [(Change, &str); 12] = [
            (
                |t, _, _| t.requester = Some("prn_grace".into()),
                "steer token names another requester",
            ),
            (
                |t, _, _| t.execution_id = "exe_1".into(),
                "steer token names another execution",
            ),
            (|_, b, _| b.execution_id = "exe_1".into(), mixed),
            (|_, _, h| h.execution_id = "exe_1".into(), mixed),
            (|_, b, _| b.sub = "prn_other".into(), mixed),
            (|_, b, _| b.requester = Some("prn_ada".into()), mixed),
            (|_, _, h| h.sub = "prn_other".into(), mixed),
            (|_, _, h| h.requester = Some("prn_ada".into()), mixed),
            (
                |t, b, _| {
                    (t.as_of, b.as_of) = (
                        Some("2026-01-01T00:00:00Z".into()),
                        Some("2026-01-01T00:00:00Z".into()),
                    )
                },
                mixed,
            ),
            (|t, _, _| t.fallback_principal = None, mixed),
            (
                |t, _, h| (t.sub, h.sub) = ("prn_other".into(), "prn_other".into()),
                "steer token names another principal",
            ),
            (
                |t, b, _| {
                    (t.fallback_principal, b.sub) = (Some("prn_new".into()), "prn_new".into())
                },
                "steer token names another principal",
            ),
        ];
        for (index, (change, reason)) in changes.into_iter().enumerate() {
            let (mut t, mut b, mut h) = all();
            change(&mut t, &mut b, &mut h);
            assert_eq!(check(Some(t), Some(b), Some(h)), Err(reason), "{index}");
        }
    }

    #[test]
    fn a_turn_takes_only_newer_tokens_for_the_same_access() {
        let policy = |names: &[&str]| {
            ToolPolicy::from_allowlist(names.iter().map(|name| (*name).to_owned()).collect())
        };
        let claims = |sub: &str, requester: Option<&str>, exp: i64| TurnClaims {
            sub: sub.into(),
            exp,
            tools: policy(&["linear", "slack"]),
            ..test_claims("exe_1", requester)
        };
        let tool = |exp: i64| TurnClaims {
            fallback_principal: Some("prn_bot".into()),
            ..claims("prn_channel", Some("prn_ada"), exp)
        };
        let metadata = json!({
            "tool_token": test_token(&tool(100)),
            "bot_tool_token": test_token(&claims("prn_bot", None, 100)),
            "hands_token": test_hands_token(&claims("prn_channel", None, 100)),
        });
        let renew = |metadata: &Value, change: fn(&mut [TurnClaims; 3])| {
            let mut new = [
                tool(200),
                claims("prn_bot", None, 200),
                claims("prn_channel", None, 200),
            ];
            change(&mut new);
            let [tool, bot, hands] = new;
            let fresh = user_input::RefreshedTokens {
                tool_token: Some((test_token(&tool), tool)),
                bot_tool_token: Some((test_token(&bot), bot)),
                hands_token: Some((test_hands_token(&hands), hands)),
            };
            renewed_tokens(metadata, &fresh)
                .keys()
                .cloned()
                .collect::<Vec<_>>()
        };
        let all = ["bot_tool_token", "hands_token", "tool_token"];
        assert_eq!(renew(&metadata, |_| {}), all);
        // Renewing a tool token whose `private_hosts` changed (or went from None to Some)
        // still renews the full token set.
        let metadata_with_hosts = json!({
            "tool_token": test_token(&TurnClaims {
                private_hosts: Some(vec![]),
                ..tool(100)
            }),
            "bot_tool_token": test_token(&claims("prn_bot", None, 100)),
            "hands_token": test_hands_token(&claims("prn_channel", None, 100)),
        });
        assert_eq!(
            renew(&metadata_with_hosts, |[t, ..]| {
                t.private_hosts = Some(vec!["gmail.googleapis.com".into()]);
            }),
            all
        );
        // A tool revoked since the turn started goes away.
        assert_eq!(
            renew(&metadata, |[t, ..]| t.tools =
                ToolPolicy::from_allowlist(vec!["slack".into()])),
            all
        );
        // Any other identity renews nothing, hands included.
        let others: [fn(&mut [TurnClaims; 3]); 5] = [
            |[t, ..]| t.sub = "prn_other".into(),
            |[t, ..]| t.fallback_principal = None,
            |[t, ..]| t.requester = Some("prn_grace".into()),
            |[t, ..]| t.as_of = Some("2026-01-01T00:00:00Z".into()),
            |[t, ..]| t.execution_id = "exe_2".into(),
        ];
        for change in others {
            assert!(renew(&metadata, change).is_empty());
        }
        // A token that could call more, or expires sooner, is left alone.
        let wider: [fn(&mut [TurnClaims; 3]); 3] = [
            |[t, ..]| t.tools.allowlist = None,
            |[t, ..]| t.tools = ToolPolicy::from_allowlist(vec!["slack".into(), "new".into()]),
            |[t, ..]| t.exp = 50,
        ];
        for change in wider {
            assert_eq!(renew(&metadata, change), ["bot_tool_token", "hands_token"]);
        }
        // A turn never gains a kind of access it did not start with.
        let bare = json!({"tool_token": metadata["tool_token"]});
        assert_eq!(renew(&bare, |_| {}), ["tool_token"]);
        assert!(renew(&json!({"hands_token": metadata["hands_token"]}), |_| {}).is_empty());

        let blocked = |name: &str| ToolPolicy {
            allowlist: None,
            blocklist: Some(vec![name.into()]),
        };
        assert!(blocked("a").is_subset_of(&ToolPolicy::default()));
        assert!(policy(&["b"]).is_subset_of(&blocked("a")));
        assert!(!policy(&["a"]).is_subset_of(&blocked("a")));
        assert!(!blocked("b").is_subset_of(&blocked("a")));
    }

    #[test]
    fn only_the_verified_person_can_steer_their_account_turn() {
        with_steer_brain(async |brain, mut root| {
            root.key = "api:acl_test:s:room".into();
            let input =
                json!({"type":"user","message":{"content":[{"type":"text","text":"draft"}]}});
            let token = test_token(&test_claims("bound", None));
            let mut metadata = json!({"api_client_id":"acl_other","account_approver":{
                "principal":"prn_ada","email":"test@example.com","expires_at":i64::MAX
            }});
            let submit = async |id: &str, fields: &Value| {
                brain
                    .submit(
                        &root,
                        id,
                        &input,
                        false,
                        None,
                        Some(token.clone()),
                        None,
                        None,
                        None,
                        Some(fields),
                        None,
                        None,
                        None,
                    )
                    .await
            };
            assert!(matches!(
                submit("wrong", &metadata).await,
                Err(ThreadError::BadRequest(_))
            ));
            metadata["api_client_id"] = json!("acl_test");
            let thread = brain.open_thread(&root.session_id).unwrap();
            // Start the persisted turn without racing a model response.
            thread
                .submit(
                    "bound",
                    Prompt::new("draft"),
                    blocks::ImageBudget::default(),
                    &root.key,
                    false,
                    None,
                    Some(token.clone()),
                    None,
                    None,
                    None,
                    Some(&metadata),
                    None,
                    None,
                    None,
                    None,
                    brain.thinking,
                    &brain.codex_fast_models,
                    None,
                    "draft",
                    None,
                    None,
                )
                .await
                .unwrap();
            thread.log.start("bound").await.unwrap().unwrap();
            let shared = json!({"api_client_id":"acl_test"});
            let teammate =
                json!({"api_client_id":"acl_test","account_approver":{"principal":"prn_grace"}});
            let malformed = json!({"api_client_id":"acl_test","account_approver":{}});
            let steer = async |fields: Option<&Value>| {
                brain
                    .submit(
                        &root,
                        "follow",
                        &input,
                        true,
                        None,
                        Some(test_token(&test_claims("follow", None))),
                        None,
                        None,
                        None,
                        fields,
                        None,
                        None,
                        None,
                    )
                    .await
            };
            for fields in [None, Some(&shared), Some(&teammate), Some(&malformed)] {
                let result = steer(fields).await;
                assert!(
                    matches!(result, Err(ThreadError::SeparateTurn)),
                    "{result:?}"
                );
            }
            // The same person passes the account check. This turn was started
            // without a live agent, so only the missing control stops them.
            let own =
                json!({"api_client_id":"acl_test","account_approver":{"principal":"prn_ada"}});
            let result = steer(Some(&own)).await;
            assert!(
                matches!(result, Err(ThreadError::NoActiveTurn)),
                "{result:?}"
            );
            assert!(thread.log.turn("follow").await.unwrap().is_none());
            // Their turn can end just before a teammate's starts. That turn has no
            // binding when the teammate has no accounts, and still is not theirs.
            let room = ThreadRef {
                key: "api:acl_test:s:other".into(),
                session_id: uuid::Uuid::now_v7().to_string(),
                system_prompt: Some(String::new()),
            };
            let other = brain
                .thread(
                    &room,
                    Open::Create {
                        model: None,
                        thinking: None,
                        as_of: None,
                        interactive: InteractiveTools::default(),
                    },
                )
                .await
                .unwrap()
                .unwrap();
            other
                .submit(
                    "unbound",
                    Prompt::new("draft"),
                    blocks::ImageBudget::default(),
                    &room.key,
                    false,
                    None,
                    None,
                    None,
                    None,
                    None,
                    Some(&shared),
                    None,
                    None,
                    None,
                    None,
                    brain.thinking,
                    &brain.codex_fast_models,
                    None,
                    "draft",
                    None,
                    None,
                )
                .await
                .unwrap();
            other.log.start("unbound").await.unwrap().unwrap();
            let mut late = own.clone();
            late["teammate"] = json!(true);
            let result = brain
                .submit(
                    &room,
                    "late",
                    &input,
                    true,
                    None,
                    None,
                    None,
                    None,
                    None,
                    Some(&late),
                    None,
                    None,
                    None,
                )
                .await;
            assert!(
                matches!(result, Err(ThreadError::SeparateTurn)),
                "{result:?}"
            );
            assert!(other.log.turn("late").await.unwrap().is_none());
        });
    }

    #[test]
    fn a_steer_without_a_root_control_leaves_no_queued_turn() {
        with_steer_brain(async |brain, root| {
            let thread = brain
                .thread(
                    &root,
                    Open::Create {
                        model: None,
                        thinking: None,
                        as_of: None,
                        interactive: InteractiveTools::default(),
                    },
                )
                .await
                .unwrap()
                .unwrap();
            nanocode_executor::timeout(Duration::from_secs(5), async {
                while thread.driving.load(Ordering::Acquire) {
                    nanocode_executor::sleep(DRIVE_POLL).await;
                }
            })
            .await
            .unwrap();
            // Between the root pass and child completion the log is still
            // running, but there is no root control for move_queued to steer.
            thread
                .log
                .submit(&Submission {
                    request_id: "parent".into(),
                    prompt: Prompt::new("delegate"),
                    hand: None,
                    metadata: to_raw_value(&json!({
                        "tool_token": test_token(&test_claims("parent", Some("prn_ada")))
                    }))
                    .unwrap(),
                })
                .await
                .unwrap();
            thread.log.start("parent").await.unwrap().unwrap();
            let result = brain
                .submit(
                    &root,
                    "follow",
                    &json!({"type":"user","message":{"content":[{"type":"text","text":"follow"}]}}),
                    true,
                    Some("prn_ada".into()),
                    Some(test_token(&test_claims("follow", Some("prn_ada")))),
                    None,
                    None,
                    None,
                    None,
                    None,
                    None,
                    None,
                )
                .await;
            assert!(
                matches!(result, Err(ThreadError::NoActiveTurn)),
                "{result:?}"
            );
            assert!(thread.log.turn("follow").await.unwrap().is_none());

            // A teammate cannot make the same personal turn shared.
            let result = brain
                .submit(
                    &root,
                    "follow",
                    &json!({"type":"user","message":{"content":[{"type":"text","text":"follow"}]}}),
                    true,
                    Some("prn_ben".into()),
                    Some(test_token(&test_claims("follow", Some("prn_ben")))),
                    None,
                    None,
                    None,
                    Some(&json!({"teammate": true})),
                    None,
                    None,
                    None,
                )
                .await;
            assert!(
                matches!(result, Err(ThreadError::SeparateTurn)),
                "{result:?}"
            );
            let running = thread.log.running().await.unwrap().unwrap();
            assert_eq!(running.token.unwrap().requester.as_deref(), Some("prn_ada"));
        });
    }

    fn check_steer_with_queued_turn(queue_first: bool) {
        with_steer_brain(async |brain, root| {
            let submit = async |id: &str, text: &str, steer: bool| {
                let input =
                    json!({"type":"user","message":{"content":[{"type":"text","text":text}]}});
                let token = Some(test_token(&test_claims(id, Some("prn_ada"))));
                brain
                    .submit(
                        &root,
                        id,
                        &input,
                        steer,
                        steer.then(|| "prn_ada".into()),
                        token,
                        None,
                        None,
                        (!steer && id != "queued").then_some("U1"),
                        None,
                        None,
                        None,
                        None,
                    )
                    .await
                    .unwrap()
            };
            submit("first", "Help choose", false).await;
            let thread = brain.open_thread(&root.session_id).unwrap();
            let active = thread.active_session();
            assert_eq!(active.session_id, root.session_id);
            assert!(active.interactive.questions);

            // The model parks on request_user_input until the steer cancels it.
            nanocode_executor::timeout(Duration::from_secs(20), async {
                loop {
                    let list = thread
                        .questions
                        .api(user_input::Operation::List)
                        .await
                        .unwrap();
                    if list["requests"][0].is_object() {
                        break;
                    }
                    nanocode_executor::sleep(DRIVE_POLL).await;
                }
            })
            .await
            .expect("first turn asks a question");
            if queue_first {
                submit("queued", "Continue without questions", false).await;
            }
            assert!(submit("steer", "decision withdrawn", true).await.steered);

            let wait_for_idle = async || {
                nanocode_executor::timeout(Duration::from_secs(20), async {
                    while thread.driving.load(Ordering::Acquire) {
                        nanocode_executor::sleep(DRIVE_POLL).await;
                    }
                })
                .await
                .expect("inbox drained");
            };
            wait_for_idle().await;
            assert_eq!(
                thread.log.turn("first").await.unwrap().unwrap().state,
                TurnState::Completed
            );
            let page = thread
                .page(&brain.code_mode, PageCursor::After(0))
                .await
                .unwrap();
            let mut withdrawn = false;
            for event in page
                .events
                .iter()
                .filter(|e| e.request_id.as_deref() == Some("steer"))
            {
                let body: Value = serde_json::from_str(event.event.get()).unwrap();
                assert!(!matches!(
                    body["type"].as_str(),
                    Some("running" | "run.started")
                ));
                if body["type"] == "result" {
                    assert_eq!(body["status"], "cancelled");
                    assert_eq!(body["steered"], true);
                    withdrawn = true;
                }
            }
            assert!(withdrawn);
            if queue_first {
                assert_eq!(
                    thread.log.turn("queued").await.unwrap().unwrap().state,
                    TurnState::Completed
                );
                assert!(!thread.active_session().interactive.questions);
                return;
            }
            assert!(Arc::ptr_eq(&active, &thread.active_session()));

            submit("next", "Confirm decision withdrawn", false).await;
            wait_for_idle().await;
            assert_eq!(
                thread.log.turn("next").await.unwrap().unwrap().state,
                TurnState::Completed
            );
            assert!(Arc::ptr_eq(&active, &thread.active_session()));
        });
    }

    #[test]
    fn active_session_for_thread_recovers_switched_session_across_reopen() {
        run_on_executor(async {
            let dir = tempfile::tempdir().unwrap();
            let storage = test_storage(&dir.path().join("switch_recover.sqlite")).await;
            let id = uuid::Uuid::now_v7().to_string();
            let log = ThreadLog::new(
                Arc::clone(&storage.sql),
                id.clone(),
                &storage.session_log_migrated,
            );
            let make_sub = |req: &str, model: &str, thinking: Thinking| Submission {
                request_id: req.into(),
                prompt: Prompt::new(format!("prompt {req}")),
                hand: None,
                metadata: to_raw_value(&json!({
                    "session": {
                        "model": parse_model(model).unwrap(),
                        "thinking": thinking,
                    }
                }))
                .unwrap(),
            };

            // Turn 1 completed on root session; Turn 2 queued (not switched yet).
            log.submit(&make_sub("t1", "claude-sonnet-5-5", Thinking::Low))
                .await
                .unwrap();
            let mut ok = Map::new();
            ok.insert(
                "ok".into(),
                json!({"session_id": id, "model": "claude-sonnet-5-5", "message": "hi"}),
            );
            log.finish("t1", TurnState::Completed, &ok).await.unwrap();
            log.submit(&make_sub("t2", "gpt-6.3-astra", Thinking::High))
                .await
                .unwrap();

            let before_switch =
                active_session_for_thread(&log, storage.sql.as_ref(), None, Thinking::Low)
                    .await
                    .unwrap()
                    .unwrap();
            assert_eq!(before_switch.active_session_id, id);
            assert_eq!(before_switch.active_model.as_str(), "claude-sonnet-5-5");
            assert_eq!(before_switch.latest_model.as_str(), "gpt-6.3-astra");
            assert_eq!(before_switch.latest_initial.thinking, Thinking::High);

            // A steer submitted to the active session after a model switch was
            // queued carries the old model. It never chose a new default.
            let mut steer = make_sub("folded", "claude-sonnet-5-5", Thinking::Low);
            let mut metadata: Value = serde_json::from_str(steer.metadata.get()).unwrap();
            metadata["public_input"] = json!({"await_steer":true});
            steer.metadata = to_raw_value(&metadata).unwrap();
            log.submit(&steer).await.unwrap();
            log.finish("folded", TurnState::Completed, &Map::new())
                .await
                .unwrap();
            let reopened =
                active_session_for_thread(&log, storage.sql.as_ref(), None, Thinking::Low)
                    .await
                    .unwrap()
                    .unwrap();
            assert_eq!(reopened.active_session_id, id);
            assert_eq!(reopened.latest_model.as_str(), "gpt-6.3-astra");
            assert_eq!(reopened.latest_initial.thinking, Thinking::High);

            // Turn 2 created its switched session in centaur_session_summaries before crashing.
            let sid2 = switched_session_id(&id, "t2");
            let mut switched_record =
                SessionRecord::root(sid2.clone(), parse_model("gpt-6.3-astra").unwrap(), None)
                    .with_lineage(Lineage::child_of(&Lineage::root(&id), &id, Origin::Fork));
            switched_record.initial = Some(InitialSettings {
                thinking: Thinking::High,
                service_tier: ServiceTier::Standard,
            });
            save_record(storage.sql.as_ref(), &switched_record, true)
                .await
                .unwrap();

            let during_switch =
                active_session_for_thread(&log, storage.sql.as_ref(), None, Thinking::Low)
                    .await
                    .unwrap()
                    .unwrap();
            assert_eq!(during_switch.active_session_id, sid2);
            assert_eq!(during_switch.active_model.as_str(), "gpt-6.3-astra");
            assert_eq!(during_switch.active_initial.thinking, Thinking::High);

            // Turn 2 finishes on sid2 and Turn 3 is queued without switching models.
            let mut ok2 = Map::new();
            ok2.insert(
                "ok".into(),
                json!({"session_id": sid2, "model": "gpt-6.3-astra", "message": "done"}),
            );
            log.finish("t2", TurnState::Completed, &ok2).await.unwrap();
            log.submit(&make_sub("t3", "gpt-6.3-astra", Thinking::High))
                .await
                .unwrap();

            let after_complete =
                active_session_for_thread(&log, storage.sql.as_ref(), None, Thinking::Low)
                    .await
                    .unwrap()
                    .unwrap();
            assert_eq!(after_complete.active_session_id, sid2);
            assert_eq!(after_complete.active_model.as_str(), "gpt-6.3-astra");
            assert_eq!(after_complete.active_initial.thinking, Thinking::High);
        });
    }
}

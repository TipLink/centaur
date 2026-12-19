//! The nanocode side of the brain. Each Centaur thread is a nanocode session
//! driven by a durable `TurnInbox` over its own session log; the log holds
//! every turn's lifecycle and events. nanocode brings its own executor, so all
//! of this runs on one dedicated thread and the HTTP server talks to it through
//! executor-agnostic channels.

use std::{
    collections::HashMap,
    sync::{
        Arc, Mutex,
        atomic::{AtomicBool, AtomicU64, Ordering},
    },
    time::Duration,
};

use nanocode::{
    ClaudeClient, ClaudeHarness, CodexHarness, HostFuture, Lineage, ModelSelection, ModelTransport,
    Nanocode, OpenAi, Origin, ServiceTier, Thinking, Tools,
    antigravity::{self, AntigravityHarness, GoogleBuilder},
    backend::Prompt,
    claude::{ClaudeEnvironment, ClaudeTools},
    durability::{
        InitialSettings, Migrated, SessionRecord, SessionStore, Sql, SqlAccess, SqlStatement,
        TurnStatus,
    },
    http,
    session_host::{
        Driven, InboxError, InboxHost, LogEntry, LoggedEvent, MovedQueued, SessionLog, Submission,
        Submitted, TurnInbox, TurnState,
    },
    tools::ToolExposure,
};
use nanocode_store_sql::{PgLimits, PgOptions, PgPool, PgSql};
use opentelemetry_sdk::trace::SdkTracer;
use serde_json::{Map, Value, json, value::to_raw_value};
use tokio::sync::{mpsc, oneshot, watch};
use tracing::{info, warn};

use crate::{
    activity_summary::ActivityInput,
    blocks::{self, Input},
    codemode::{self, CodeMode, Turns},
    hands, otel, prompt,
};

const PG_CONNECTIONS: usize = 8;
/// How long the inbox batches events before writing them to the log.
const LOG_WINDOW: Duration = Duration::from_millis(20);
/// How long an idle driver waits before checking for more work.
const DRIVE_POLL: Duration = Duration::from_millis(50);
pub const PAGE_LIMIT: usize = 500;
/// How many times a turn interrupted by a crash is resumed before it fails,
/// so a turn that crashes the brain cannot crash-loop it.
const TURN_RESTARTS: u64 = 3;
type Error = Box<dyn std::error::Error + Send + Sync>;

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

#[derive(Clone)]
pub struct Config {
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
    Submit {
        thread: ThreadRef,
        request_id: String,
        input_line: Value,
        steer: bool,
        requester: Option<String>,
        /// The turn's verified Code Mode token, kept in its own metadata.
        tool_token: Option<Box<codemode::TurnToken>>,
        /// The turn's verified hands token, kept next to the Code Mode token.
        /// It carries the immutable identity a hand is bound to.
        hands_token: Option<codemode::HandsToken>,
        /// Optional caller-supplied execution metadata for telemetry attribution.
        metadata: Option<Value>,
        /// Optional W3C `traceparent` header from the caller.
        traceparent: Option<String>,
        reply: oneshot::Sender<Result<SubmitOutcome, ThreadError>>,
    },
    Interrupt {
        thread: ThreadRef,
        reply: oneshot::Sender<Result<Option<String>, ThreadError>>,
    },
    Page {
        thread: ThreadRef,
        after: u64,
        reply: oneshot::Sender<Result<Page, String>>,
    },
    Status {
        thread: ThreadRef,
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

/// The turns a thread has not finished, from its durable log.
#[derive(Debug)]
pub struct ThreadStatus {
    pub running: Option<String>,
    pub queued: Vec<String>,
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
    BadRequest(String),
    Conflict(String),
    Internal(String),
}

impl From<Error> for ThreadError {
    fn from(error: Error) -> Self {
        if error.is::<LegacySession>() {
            Self::Conflict(error.to_string())
        } else {
            Self::Internal(error.to_string())
        }
    }
}

pub struct Page {
    pub session_id: String,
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
    std::thread::Builder::new()
        .name("nanocode".into())
        .spawn(move || {
            let outcome = nanocode_executor::Builder::new_multi_thread()
                .enable_all()
                .build()
                .map_err(Error::from)
                .and_then(|runtime| runtime.block_on(run(config, commands)));
            if let Err(error) = outcome {
                tracing::error!(%error, "nanocode worker stopped");
                std::process::exit(1);
            }
        })
}

async fn run(config: Config, mut commands: mpsc::UnboundedReceiver<Command>) -> Result<(), Error> {
    let brain = Arc::new(Brain {
        thread_logs: thread_logs(config.database_url.as_deref()).await?,
        default_model: parse_model(&config.default_model)?,
        thinking: config.thinking.parse()?,
        codex_fast_models: config.codex_fast_models,
        openai: config.openai,
        anthropic_base_url: config.anthropic_base_url,
        anthropic_auth_mode: config.anthropic_auth_mode,
        gemini_base_url: config.gemini_base_url,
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

pub(crate) type ThreadLog = SessionLog<dyn Sql + Send + Sync>;
pub(crate) struct ThreadLogs {
    sql: Arc<dyn Sql + Send + Sync>,
    migrated: Migrated,
    store: SessionStore,
    has_legacy_logs: bool,
}

#[derive(Debug)]
struct LegacySession;

impl std::fmt::Display for LegacySession {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("This thread uses an older session format. Start a new thread.")
    }
}
impl std::error::Error for LegacySession {}

impl ThreadLogs {
    // Never resubmit a legacy turn against an empty inbox. The two stores
    // deliberately share only the Centaur thread-to-session mapping.
    async fn is_legacy(&self, id: &str) -> Result<bool, Error> {
        if !self.has_legacy_logs {
            return Ok(false);
        }
        let rows = self
            .sql
            .transaction(
                "check legacy session",
                &[SqlStatement {
                    sql: "SELECT 'old'::text
                  WHERE EXISTS (SELECT FROM nanocode.nanocode_log WHERE scope = $1::text)
                     OR EXISTS (SELECT FROM nanocode.nanocode_checkpoint WHERE scope = $1::text)",
                    params: vec![id],
                }],
            )
            .await?;
        Ok(!rows[0].is_empty())
    }
}

struct Brain {
    thread_logs: ThreadLogs,
    default_model: ModelSelection,
    thinking: Thinking,
    codex_fast_models: Vec<String>,
    openai: CodexClients,
    anthropic_base_url: Option<String>,
    anthropic_auth_mode: AnthropicAuthMode,
    gemini_base_url: Option<String>,
    code_mode: Arc<CodeMode>,
    hands: Option<Arc<hands::Hands>>,
    activity_events: Option<mpsc::Sender<ActivityInput>>,
    tracer: Option<SdkTracer>,
    capture_transcripts: bool,
    capture_tool_traces: bool,
    threads: Mutex<HashMap<String, Arc<Thread>>>,
    /// Serializes opening, so a thread is opened once.
    opening: tokio::sync::Mutex<()>,
    /// Bumped whenever a thread opens, so an event stream waiting for a
    /// thread's first turn looks again at once.
    opened: watch::Sender<u64>,
}

/// Next action for [`Thread::drive`] after inspecting pending turns.
enum NextTurn {
    Idle,
    Resume,
    Run(String),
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
    },
}

/// The active nanocode runtime/session attached to a Centaur thread.
///
/// A thread's [`ThreadLog`] stays keyed on `Thread::session_id` for life, while
/// `ActiveSession` can switch in-place (for thinking changes) or swap to a child
/// nanocode session carrying the inherited transcript (when switching models).
struct ActiveSession {
    session_id: String,
    model: ModelSelection,
    initial: Mutex<InitialSettings>,
    inbox: TurnInbox<ThreadLog>,
    image_view: Option<codemode::ExecutionLock>,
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

/// One Centaur thread: a durable [`ThreadLog`] and its active nanocode session.
struct Thread {
    session_id: String,
    thread_key: String,
    pinned_prompt: Option<String>,
    as_of: Option<String>,
    log: Arc<ThreadLog>,
    wake: watch::Sender<u64>,
    last_forwarded_seq: Arc<AtomicU64>,
    driving: AtomicBool,
    capture_transcripts: bool,
    active: Mutex<Arc<ActiveSession>>,
    /// Settings of the most recently accepted non-steer turn (used as fail-open
    /// defaults when a subsequent turn omits `model` / `reasoning`).
    latest_settings: Mutex<(ModelSelection, InitialSettings)>,
}

impl Thread {
    fn active_session(&self) -> Arc<ActiveSession> {
        Arc::clone(
            &self
                .active
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner),
        )
    }

    fn set_active_session(&self, session: Arc<ActiveSession>) {
        *self
            .active
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner) = session;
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
            Command::Submit {
                thread,
                request_id,
                input_line,
                steer,
                requester,
                tool_token,
                hands_token,
                metadata,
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
                        hands_token,
                        metadata.as_ref(),
                        traceparent.as_deref(),
                    )
                    .await;
                let _ = reply.send(outcome);
            }
            Command::Interrupt { thread, reply } => {
                let outcome = match self.thread(&thread, Open::Existing).await {
                    Ok(Some(thread)) => thread.interrupt().await.map_err(ThreadError::Internal),
                    Ok(None) => Ok(None),
                    Err(error) => Err(ThreadError::from(error)),
                };
                let _ = reply.send(outcome);
            }
            Command::Status { thread, reply } => {
                let outcome = match self.thread(&thread, Open::Existing).await {
                    Ok(Some(thread)) => thread.status().await.map_err(ThreadError::Internal),
                    Ok(None) => Ok(ThreadStatus {
                        running: None,
                        queued: Vec::new(),
                    }),
                    Err(error) => Err(ThreadError::from(error)),
                };
                let _ = reply.send(outcome);
            }
            Command::Page {
                thread,
                after,
                reply,
            } => {
                // Subscribed first, so a thread opening after the lookup
                // still wakes the stream.
                let opened = self.opened.subscribe();
                let outcome = match self.thread(&thread, Open::Existing).await {
                    Ok(Some(open)) => open.page(after).await,
                    // No turn yet, so no events. The stream looks again when
                    // a thread opens.
                    Ok(None) => Ok(Page {
                        session_id: thread.session_id.clone(),
                        events: Vec::new(),
                        next_cursor: after,
                        has_more: false,
                        wake: opened,
                    }),
                    Err(error) => Err(error.to_string()),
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
        hands_token: Option<codemode::HandsToken>,
        caller_metadata: Option<&Value>,
        traceparent: Option<&str>,
    ) -> Result<SubmitOutcome, ThreadError> {
        let line = serde_json::to_string(input_line)
            .map_err(|error| ThreadError::BadRequest(error.to_string()))?;
        let turn = match blocks::parse(&line).map_err(ThreadError::BadRequest)? {
            Input::User(turn) => turn,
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
            }
        };
        let Some(thread) = self
            .thread(thread_ref, open)
            .await
            .map_err(ThreadError::from)?
        else {
            return Err(if steer {
                ThreadError::Conflict("no running turn to steer".into())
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
                hands_token,
                caller_metadata,
                turn.model.as_deref(),
                model,
                thinking,
                self.thinking,
                &self.codex_fast_models,
                traceparent,
                &turn.goal_text,
                turn.client_user_message_id.as_deref(),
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
        thread_ref: &ThreadRef,
        open: Open,
    ) -> Result<Option<Arc<Thread>>, Error> {
        let session_id = thread_ref.session_id.clone();
        if let Some(open) = self.open_thread(&session_id) {
            return Ok(Some(open));
        }
        let Some(system_prompt) = thread_ref.system_prompt.as_deref() else {
            return Ok(None);
        };
        let _opening = self.opening.lock().await;
        if let Some(open) = self.open_thread(&session_id) {
            return Ok(Some(open));
        }
        let pinned_prompt = prompt::custom(Some(system_prompt));
        let Some(thread) = self
            .open(&session_id, &thread_ref.key, open, pinned_prompt)
            .await?
        else {
            return Ok(None);
        };
        let thread = Arc::new(thread);
        self.threads
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .insert(session_id, Arc::clone(&thread));
        self.opened.send_modify(|opened| *opened += 1);
        thread.drive(self, thread_ref);
        Ok(Some(thread))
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
        if self.thread_logs.is_legacy(session_id).await? {
            return Err(LegacySession.into());
        }
        let store = &self.thread_logs.store;
        let log = Arc::new(ThreadLog::new(
            Arc::clone(&self.thread_logs.sql),
            session_id,
            &self.thread_logs.migrated,
        ));
        let (active_session_id, session_model, initial, latest_model, latest_initial, as_of) =
            match active_session_for_thread(&log, store, session_id).await? {
                Some(recovered) => (
                    recovered.active_session_id,
                    recovered.active_model,
                    recovered.active_initial,
                    recovered.latest_model,
                    recovered.latest_initial,
                    recovered.as_of,
                ),
                None => {
                    if store.summary(session_id).await?.is_some() {
                        return Err("session has model history but no durable inbox".into());
                    }
                    match open {
                        Open::Create {
                            model,
                            thinking,
                            as_of,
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
        check_restart_budget(&log, store, &active_session_id).await?;
        let (wake, _) = watch::channel(0);
        let last_forwarded_seq = Arc::new(AtomicU64::new(0));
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
                None,
            )
            .await?;
        info!(
            session_id,
            active_session_id = %active.session_id,
            pinned_prompt = pinned_prompt.is_some(),
            "opened session"
        );
        Ok(Some(Thread {
            session_id: session_id.to_owned(),
            thread_key: thread_key.to_owned(),
            pinned_prompt,
            as_of,
            log,
            wake,
            last_forwarded_seq,
            driving: AtomicBool::new(false),
            capture_transcripts: self.tracer.is_some() && self.capture_transcripts,
            active: Mutex::new(Arc::new(active)),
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
        override_record: Option<SessionRecord>,
    ) -> Result<ActiveSession, Error> {
        if initial.service_tier == ServiceTier::Fast
            && self.openai.default.auth_mode() != nanocode::oai::OpenAiAuthMode::ChatGpt
        {
            return Err("resuming a Fast thread requires Codex subscription auth".into());
        }
        let store = &self.thread_logs.store;
        let hands_on = self.hands.is_some() && as_of.is_none();
        let session_thinking = initial.thinking;
        // Direct function tools. By default nanocode offers only its own code
        // mode (`exec`, calling the tools from JavaScript) and refuses direct
        // calls; with direct tools, the subagent tools are direct functions
        // too.
        let mut tools = Tools::builder()
            .without_defaults()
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
            .then(|| Arc::new(tokio::sync::Mutex::new(None)));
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
        for mut tool in self.code_mode.tools(
            thread_key,
            &turns,
            hands.clone(),
            tracer.clone(),
            execution.as_ref(),
        ) {
            if images.is_some() {
                tool.enable_images();
            }
            tools = tools.tool(tool);
        }
        let mut model_client = self.openai.default.clone();
        let mut image_view = None;
        if let Some(client) = images {
            let slot = execution.clone().ok_or("Astra requires a Codex thread")?;
            image_view = Some(slot.clone());
            model_client = subscription_model(client.clone(), image_view.clone())?;
            tools = tools.tool(crate::images::Generate {
                turns,
                execution: slot,
                backend: crate::images::backend(client.clone()),
            });
        }
        if let Some(hands) = &hands {
            tools = tools.tool(hands.tool(execution));
        }
        let tools = tools.build()?;
        let instructions: Arc<str> = prompt::compose(pinned_prompt, hands_on, as_of).into();
        let mut builder = Nanocode::builder()
            .openai(CodexHarness::new(model_client).configure({
                let instructions = Arc::clone(&instructions);
                move |builder| {
                    Ok(builder
                        .service_tier(initial.service_tier)
                        .additional_instructions(Arc::clone(&instructions)))
                }
            }))
            .claude(claude(
                self.anthropic_base_url.as_deref(),
                self.anthropic_auth_mode,
                Arc::clone(&instructions),
                as_of,
            ))
            .google(google(self.gemini_base_url.as_deref()))
            .tools(tools)
            .without_cua()
            .runner_management(false)
            .thinking(session_thinking)
            .durability(store.clone())
            .without_subagents();
        if session_model.backend.as_str() == antigravity::FAMILY {
            builder = builder.model_instructions(session_model.clone(), instructions);
        }
        let runtime = builder.build_async().await?;
        let host = Arc::new(Host {
            log: Arc::clone(&log),
            wake,
            last_forwarded_seq,
            session_id: thread_session_id.to_owned(),
            activity_events: self.activity_events.clone(),
            tracer: tracer.clone(),
        });
        let record = override_record.unwrap_or_else(|| {
            let mut record = SessionRecord::root(nanocode_session_id, session_model.clone(), None);
            record.initial = Some(initial);
            record
        });
        let (inbox, pump) =
            TurnInbox::open((*runtime).clone(), store, record, log, host, LOG_WINDOW).await?;
        nanocode_executor::spawn(pump);
        Ok(ActiveSession {
            session_id: nanocode_session_id.to_owned(),
            model: session_model,
            initial: Mutex::new(initial),
            inbox,
            image_view,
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
            return NextTurn::Resume;
        };
        if pending.is_empty() {
            let active_id = thread.active_session().session_id.clone();
            if self
                .thread_logs
                .store
                .pending_turns(&active_id)
                .await
                .is_ok_and(|turns| !turns.is_empty())
            {
                return NextTurn::Resume;
            }
            return NextTurn::Idle;
        }
        if pending
            .iter()
            .any(|record| record.state == TurnState::Running)
        {
            return NextTurn::Resume;
        }
        let next = &pending[0];
        let next_id = next.request_id.clone();
        let Some((target_model, target_initial)) = turn_session_settings(next.metadata.get())
        else {
            return NextTurn::Run(next_id);
        };
        let active = thread.active_session();
        let active_initial = active.initial_settings();
        if target_model == active.model {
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
            .switch_session(thread, &active, &next_id, &target_model, target_initial)
            .await
        {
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

    async fn switch_session(
        &self,
        thread: &Thread,
        active: &ActiveSession,
        request_id: &str,
        target_model: &ModelSelection,
        target_initial: InitialSettings,
    ) -> Result<(), Error> {
        let store = &self.thread_logs.store;
        let next_session_id = switched_session_id(&thread.session_id, request_id);
        let override_record = if store.summary(&next_session_id).await?.is_some() {
            None
        } else {
            let _ = active.inbox.agent().flush().await;
            let transcript = active.inbox.agent().transcript().await?;
            let parent_lineage = match store.record(&active.session_id).await? {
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
                override_record,
            )
            .await?;
        thread.set_active_session(Arc::new(next_active));
        if let Some(slot) = &active.image_view {
            *slot.lock().await = None;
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
        hands_token: Option<codemode::HandsToken>,
        caller_metadata: Option<&Value>,
        requested_model_raw: Option<&str>,
        requested_model: Option<ModelSelection>,
        requested_thinking: Option<Thinking>,
        default_thinking: Thinking,
        codex_fast_models: &[String],
        traceparent: Option<&str>,
        goal_text: &str,
        client_user_message_id: Option<&str>,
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
        // Check the token and capture its turn id from the same log snapshot.
        // A refusal must leave no queued submission for the driver to pick up.
        let running = if steer {
            let running = self
                .log
                .running()
                .await
                .map_err(|error| internal(&error))?
                .ok_or_else(|| ThreadError::Conflict("no running turn to steer".into()))?;
            if requester != running.token.and_then(|token| token.requester) {
                return Err(ThreadError::Conflict(
                    "steer requester differs from running turn".into(),
                ));
            }
            Some(running.request_id)
        } else {
            None
        };
        // Tokens belong only to this turn. The SDK retains metadata for
        // idempotent retries, but only the running turn can use a token.
        let mut metadata = json!({
            "thread_key": thread_key,
            "session": { "model": turn_model, "thinking": turn_initial.thinking, "service_tier": turn_initial.service_tier },
        });
        if let Some(token) = tool_token {
            metadata["tool_token"] = json!(token);
        }
        if let Some(token) = hands_token {
            metadata["hands_token"] = json!(token);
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
            for key in [
                "source",
                "platform",
                "principal_id",
                "slack_user_id",
                "slack_team_id",
                "slack_display_name",
                "user_id",
                "user_name",
            ] {
                if let Some(value) = fields[key].as_str().filter(|s| !s.is_empty()) {
                    payload[key] = json!(value);
                }
            }
        }
        metadata["public_input"] = json!({
            "type": "session.user_message", "payload": payload, "await_steer": steer
        });
        let submission = Submission {
            request_id: request_id.to_owned(),
            prompt,
            hand: None,
            metadata: to_raw_value(&metadata).map_err(|error| internal(&error))?,
        };
        let submitted = self
            .log
            .submit(&submission)
            .await
            .map_err(|error| internal(&error))?;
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
                    steered: false,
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
        if let Some(running) = running {
            steered = matches!(
                self.active_session()
                    .inbox
                    .move_queued(request_id, Some(&running))
                    .await
                    .map_err(|error| internal(&error))?,
                MovedQueued::Moved
            );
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

    async fn status(&self) -> Result<ThreadStatus, String> {
        let pending = self
            .log
            .pending()
            .await
            .map_err(|error| error.to_string())?;
        let mut status = ThreadStatus {
            running: None,
            queued: Vec::new(),
        };
        for record in pending {
            match record.state {
                TurnState::Running => status.running = Some(record.request_id),
                TurnState::Queued => status.queued.push(record.request_id),
                _ => {}
            }
        }
        Ok(status)
    }

    async fn interrupt(&self) -> Result<Option<String>, String> {
        let Some(running) = self.running().await? else {
            return Ok(None);
        };
        self.active_session()
            .inbox
            .cancel(&running, &Map::new())
            .await
            .map_err(|error| error.to_string())?;
        Ok(Some(running))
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

    async fn page(&self, after: u64) -> Result<Page, String> {
        // Subscribe first so a commit during the read cannot leave the
        // stream asleep until its next poll. SessionLog pages include only
        // committed rows from the database, including after a restart.
        let wake = self.wake.subscribe();
        let page = self
            .log
            .page(after, PAGE_LIMIT)
            .await
            .map_err(|error| error.to_string())?;
        let mut events = page
            .events
            .into_iter()
            .map(|event| event.expanded(&self.session_id))
            .collect::<Result<Vec<_>, _>>()
            .map_err(|error| error.to_string())?;
        project_inputs(&self.log, &mut events)
            .await
            .map_err(|error| error.to_string())?;
        Ok(Page {
            session_id: self.session_id.clone(),
            next_cursor: page.next_cursor,
            has_more: page.has_more,
            events,
            wake,
        })
    }

    fn wake(&self, seq: u64) {
        self.wake.send_if_modified(|latest| {
            let newer = seq > *latest;
            *latest = (*latest).max(seq);
            newer
        });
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
                    NextTurn::Resume => None,
                    NextTurn::Run(id) => Some(id),
                };
                let active = thread.active_session();
                match active.inbox.drive(target.as_deref()).await {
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
                    Ok(Driven::Finished(_) | Driven::Resumed(_)) => {}
                    Err(error) => {
                        warn!(session_id = %thread.session_id, %error, "drive failed");
                        nanocode_executor::sleep(DRIVE_POLL).await;
                    }
                }
            }
            if let Some(slot) = &thread.active_session().image_view {
                *slot.lock().await = None;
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

/// Flush the inbox before publishing the corresponding event cursor.
struct Host {
    log: Arc<ThreadLog>,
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

impl InboxHost for Host {
    fn publish(&self, events: Vec<LoggedEvent>) -> HostFuture<'_, Result<(), String>> {
        Box::pin(async move {
            let Some(seq) = events.iter().map(|event| event.seq).max() else {
                return Ok(());
            };
            if seq > *self.wake.borrow() {
                self.log.flush().await.map_err(|error| error.to_string())?;
                self.wake.send_if_modified(|latest| {
                    let newer = seq > *latest;
                    *latest = (*latest).max(seq);
                    newer
                });
            }
            let prev_forwarded = self.last_forwarded_seq.fetch_max(seq, Ordering::AcqRel);
            for event in events {
                // Live-only telemetry events (`model.call.completed`,
                // `model.attempt.*`) arrive with `seq == 0`; durable events
                // (including `model.call.failed`) arrive with `seq > 0`.
                let is_live_telemetry = event.seq == 0;
                let is_new_durable = event.seq > prev_forwarded;
                if !is_live_telemetry && !is_new_durable {
                    continue;
                }
                let needs_activity = is_new_durable && self.activity_events.is_some();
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
    log: &ThreadLog,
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

/// Read only the public input, in one scoped lookup per page containing
/// submissions. SessionLog::turn would also fetch prompts and results, once
/// per turn. Match both keys and the first sequence before projecting.
async fn project_inputs(log: &ThreadLog, events: &mut [LoggedEvent]) -> Result<(), Error> {
    let mut queued = HashMap::new();
    for event in events {
        // Only decode potential lifecycle entries. Agent output can also
        // contain the word "queued", including inside tool results.
        let raw = event.event.get();
        if raw.contains("\"queued\"") && serde_json::from_str::<Value>(raw)?["type"] == "queued" {
            let id = event
                .request_id
                .as_deref()
                .ok_or("queued turn is missing its id")?;
            queued.insert(id, (event.seq, &mut event.event));
        }
    }
    if queued.is_empty() {
        return Ok(());
    }
    let ids = serde_json::to_string(&queued.keys().collect::<Vec<_>>())?;
    let select = SqlStatement {
        sql: log.host().dialect().pick(&[
            "SELECT request_id, CAST(first_seq AS TEXT), json_extract(metadata, '$.public_input')
             FROM log_turns WHERE scope = ?1 AND request_id IN (SELECT value FROM json_each(?2))",
            "SELECT request_id, first_seq::text, (metadata::json -> 'public_input')::text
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
        let [Some(id), Some(seq), message] = row.as_slice() else {
            return Err("invalid queued user message row".into());
        };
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

fn turn_session_settings(raw_metadata: &str) -> Option<(ModelSelection, InitialSettings)> {
    #[derive(serde::Deserialize)]
    struct Wrapper {
        session: Option<TurnSessionSettings>,
    }
    let wrapper: Wrapper = serde_json::from_str(raw_metadata).ok()?;
    let session = wrapper.session?;
    Some((
        session.model,
        InitialSettings {
            thinking: session.thinking,
            service_tier: session.service_tier,
        },
    ))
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
    store: &SessionStore,
    thread_session_id: &str,
) -> Result<Option<RecoveredThread>, Error> {
    let Some((first_model, first_initial, as_of)) = first_settings(log).await? else {
        return Ok(None);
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
        let parsed = turn_session_settings(metadata);
        if latest.is_none() {
            latest = parsed.clone();
        }
        if active.is_some() {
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
            let record = store.record(&sid).await?;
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
        if let Some(record) = store.record(&candidate).await? {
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

// The SDK lists a session only after its first checkpoint. SessionLog
// already holds the accepted prompt and its effective settings before that,
// even if the process exits before the driver starts.
async fn first_settings(
    log: &ThreadLog,
) -> Result<Option<(ModelSelection, InitialSettings, Option<String>)>, Error> {
    #[derive(serde::Deserialize)]
    struct Metadata {
        tool_token: Option<codemode::TurnToken>,
        session: Option<TurnSessionSettings>,
        responses_eval_session: Option<serde::de::IgnoredAny>,
    }
    let page = log.page(0, 1).await?;
    let Some(first) = page.events.first() else {
        return Ok(None);
    };
    let id = first
        .request_id
        .as_deref()
        .ok_or("first session event has no turn")?;
    let first = log.turn(id).await?.ok_or("first session turn is missing")?;
    let metadata: Metadata = serde_json::from_str(first.metadata.get())?;
    // Restricted sessions must never resume with ordinary tool access.
    if metadata.responses_eval_session.is_some() {
        return Err(LegacySession.into());
    }
    let session = metadata.session.ok_or("missing first session settings")?;
    Ok(Some((
        session.model,
        InitialSettings {
            thinking: session.thinking,
            service_tier: session.service_tier,
        },
        metadata.tool_token.and_then(|token| token.as_of),
    )))
}

// Keep the existing restart budget using the lifecycle events already in SessionLog.
// Only repeated starts of the same unfinished request count. Leave cancellation
// to TurnInbox, and never charge an interrupted turn to the next queued prompt.
async fn check_restart_budget(
    log: &ThreadLog,
    store: &SessionStore,
    session_id: &str,
) -> Result<(), Error> {
    for turn in log.pending().await? {
        if turn.state != TurnState::Running || turn.cancel_requested {
            continue;
        }
        let id = &turn.request_id;
        let mut starts = 0_u64;
        let mut cursor = turn.first_seq;
        loop {
            let page = log.turn_page(id, cursor, PAGE_LIMIT).await?;
            for entry in page.events {
                let body: Value = serde_json::from_str(entry.event.get())?;
                if body["type"] == "running" {
                    starts += 1;
                } else if body["source"] == "agent"
                    && matches!(
                        body["event"]["type"].as_str(),
                        Some("assistant.message" | "tool.call" | "tool.result")
                    )
                {
                    starts = 1;
                }
            }
            if !page.has_more {
                break;
            }
            cursor = page.next_cursor;
        }
        if starts <= TURN_RESTARTS {
            continue;
        }
        // The checkpoint can be terminal before the inbox publishes its
        // receipt. Let TurnInbox replay that result without running it again.
        if store.summary(session_id).await?.is_some()
            && store
                .turn(session_id, id)
                .await?
                .is_some_and(|t| t.status != TurnStatus::Pending)
        {
            continue;
        }
        let message = format!("the turn restarted {TURN_RESTARTS} times without progress");
        let fields = Map::from_iter([("error".to_owned(), Value::String(message))]);
        log.finish(id, TurnState::Failed, &fields).await?;
    }
    Ok(())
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
        if !request
            .headers
            .get("x-openai-internal-codex-responses-lite")
            .is_some_and(|value| value.as_bytes() == b"true")
        {
            return Box::pin(async move {
                if let Some(slot) = &self.image_view {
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
            let capture = self.image_view.is_some();
            let (fixed, view) = nanocode::platform::spawn_blocking(move || {
                let mut view = None;
                let fixed = lite_body(&body, compressed, capture.then_some(&mut view))?;
                Ok::<_, Error>((fixed, view))
            })
            .await
            .map_err(|_| http::Error::new("Responses Lite encoding interrupted"))?
            .map_err(|_| http::Error::new("invalid Responses Lite request"))?;
            if let Some(slot) = &self.image_view {
                *slot.lock().await = view;
            }
            if let Some((body, ordinary)) = fixed {
                if ordinary {
                    request
                        .headers
                        .remove("x-openai-internal-codex-responses-lite");
                    request.headers.remove("x-codex-beta-features");
                }
                request.headers.remove("content-length");
                request.body = body.into();
            }
            next.send(request).await
        })
    }
}

// The SDK renders nominal Codex models as Lite. The subscription backend
// accepts concurrent tool declarations only on ordinary Responses.
pub(super) fn lite_body(
    body: &[u8],
    compressed: bool,
    view: Option<&mut crate::images::View>,
) -> Result<Option<(Vec<u8>, bool)>, Error> {
    #[derive(serde::Deserialize)]
    struct Options<'a> {
        model: Option<&'a str>,
        service_tier: Option<&'a str>,
        #[serde(borrow)]
        parallel_tool_calls: &'a serde_json::value::RawValue,
        #[serde(borrow)]
        input: Option<&'a serde_json::value::RawValue>,
        previous_response_id: Option<serde::de::IgnoredAny>,
        compaction_trigger: Option<serde::de::IgnoredAny>,
        store: Option<bool>,
    }

    let mut json = if compressed {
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
    let flag = options.parallel_tool_calls.get();
    if flag != "true" {
        return Ok(None);
    }
    let converted =
        if options.model == Some("gpt-6.3-astra") && options.service_tier == Some("priority") {
            crate::astra::ordinary(&json, images)?
        } else {
            None
        };
    let ordinary = converted.is_some();
    if let Some(body) = converted {
        json = body;
    } else {
        // Borrow the parsed top-level token so tool schemas, prompts and numbers
        // retain their exact bytes, even when they contain the same field name.
        let range = json
            .subslice_range(flag.as_bytes())
            .ok_or("unbound Lite option")?;
        json.splice(range, b"false".iter().copied());
    }
    if compressed {
        json = nanocode_zstd::compress(&json, 3)?;
    }
    Ok(Some((json, ordinary)))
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
            .http_client(client)
            .http_layer(CodexProxy { image_view })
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
            .transport(nanocode::oai::transport::ResponsesTransport::Https)
            .websocket_warmup(false)
            .build()?,
        subscription: None,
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
        .configure(move |mut builder| {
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
    let mut harness = AntigravityHarness::new().direct_tools_for(|_| true);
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

// Both SDK migrators use unqualified names. On first install they stage
// and DROP events, turns and blobs. Check the role's dedicated search path
// and refuse to adopt unrelated tables before running either migrator.
async fn check_brain_schema(host: &dyn Sql) -> Result<bool, Error> {
    let scan = SqlStatement {
        sql: "SELECT current_schemas(false)::text,
                     to_regclass('events')::text, to_regclass('turns')::text,
                     to_regclass('blobs')::text,
                     to_regclass('nanocode_log')::text, to_regclass('nanocode_checkpoint')::text,
                     to_regclass('nanocode_formats')::text,
                     count(*) FILTER (WHERE relname IN ('log_turns','log_parts','log_chunks','log_heads'))::text,
                     count(*) FILTER (WHERE relname IN ('states','owners','records','state_records'))::text
              FROM pg_class WHERE relnamespace = to_regnamespace('nanocode')",
        params: vec![],
    };
    let rows = host.transaction("check brain schema", &[scan]).await?;
    let [
        Some(path),
        None,
        None,
        None,
        log,
        checkpoint,
        formats,
        Some(inbox),
        Some(store),
    ] = rows[0][0].as_slice()
    else {
        return Err(
            "brain schema contains a reserved migration name (events, turns or blobs)".into(),
        );
    };
    if path != "{nanocode}" || log.is_some() != checkpoint.is_some() {
        return Err("unexpected brain search path or incomplete legacy log".into());
    }
    // The two SDK stores migrate independently. A restart between them is
    // safe. Partial or unversioned installations must not be silently reused.
    let mut logged = false;
    let mut recorded = false;
    if formats.is_some() {
        let versions = SqlStatement {
            sql: "SELECT component FROM nanocode_formats WHERE component IN ('session_log','records')",
            params: vec![],
        };
        let components = host.transaction("check brain formats", &[versions]).await?;
        for row in &components[0] {
            match row[0].as_deref() {
                Some("session_log") => logged = true,
                Some("records") => recorded = true,
                _ => {}
            }
        }
    }
    if inbox != if logged { "4" } else { "0" } || store != if recorded { "4" } else { "0" } {
        return Err("incomplete or unversioned brain storage".into());
    }
    Ok(log.is_some())
}

async fn thread_logs(database_url: Option<&str>) -> Result<ThreadLogs, Error> {
    let mut has_legacy_logs = false;
    let sql: Arc<dyn Sql + Send + Sync> = if let Some(url) = database_url {
        let pool = PgPool::limited(PgOptions::parse(url)?, PG_CONNECTIONS, PgLimits::default());
        let host = Arc::new(PgSql::reading(pool.clone(), pool));
        has_legacy_logs = check_brain_schema(&*host).await?;
        host
    } else {
        use nanocode_store_sqlite::{Sqlite, Synchronous};
        warn!("BRAIN_DATABASE_URL is unset; sessions do not survive a restart");
        let local = Sqlite::open(std::path::Path::new(":memory:"), Synchronous::Normal)?;
        Arc::new(local)
    };
    let migrated = ThreadLog::migrate(&*sql).await?;
    let mut state = nanocode::durability::SqlStore::shared(Arc::clone(&sql));
    state.migrate().await?;
    let store = nanocode::session_store(state)?;
    Ok(ThreadLogs {
        sql,
        migrated,
        store,
        has_legacy_logs,
    })
}

#[cfg(test)]
mod tests {
    use super::*;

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

    #[test]
    fn codex_proxy_corrects_only_the_top_level_lite_option() {
        use nanocode::http::Layer;
        struct Capture(Mutex<Option<http::Request>>);
        impl http::Sender for Capture {
            fn send(
                &self,
                request: http::Request,
            ) -> http::BoxFuture<'_, Result<http::Response, http::Error>> {
                *self.0.lock().unwrap() = Some(request);
                Box::pin(async { Err(http::Error::new("captured")) })
            }
        }

        let runtime = nanocode_executor::Builder::new_multi_thread()
            .enable_all()
            .build()
            .unwrap();
        let input = r#"{"input":[{"parallel_tool_calls":true,"text":"🦀 \"parallel_tool_calls\":true","id":123456789012345678901234567890}],"parallel_tool_calls" : true,"service_tier":"priority","stream":true}"#;
        let fixed = input.replace(" : true", " : false");
        for compressed in [true, false] {
            for (lite, body, expected) in [
                (true, input, fixed.as_str()),
                (true, fixed.as_str(), fixed.as_str()),
                (false, input, input),
            ] {
                let mut request = http::Request {
                    url: "https://chatgpt.com/backend-api/codex/responses".into(),
                    method: nanocode_http::Method::POST,
                    headers: Default::default(),
                    body: Default::default(),
                };
                if lite {
                    request.headers.insert(
                        "x-openai-internal-codex-responses-lite",
                        "true".parse().unwrap(),
                    );
                }
                let encoded = if compressed {
                    request
                        .headers
                        .insert("content-encoding", "zstd".parse().unwrap());
                    nanocode_zstd::compress(body.as_bytes(), 3).unwrap()
                } else {
                    body.as_bytes().to_vec()
                };
                request
                    .headers
                    .insert("content-length", encoded.len().to_string().parse().unwrap());
                request.body = encoded.clone().into();
                let capture = Capture(Mutex::new(None));
                let _ = runtime
                    .block_on(CodexProxy::default().send(request, http::Next::new(&capture)));
                let sent = capture.0.into_inner().unwrap().unwrap();
                let bytes = sent.body.as_bytes().unwrap();
                if body == expected {
                    assert_eq!(bytes.as_ref(), encoded);
                } else {
                    assert!(!sent.headers.contains_key("content-length"));
                }
                assert_eq!(sent.headers.contains_key("content-encoding"), compressed);
                let decoded = if compressed {
                    nanocode_zstd::StreamingDecoder::default()
                        .decompress_reuse(bytes, Default::default(), None)
                        .unwrap()
                } else {
                    bytes.to_vec()
                };
                assert_eq!(decoded, expected.as_bytes());
            }
        }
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

    fn submission(id: &str, effort: Thinking) -> Submission {
        Submission {
            request_id: id.into(),
            prompt: Prompt::new(format!("question {id}")),
            hand: None,
            metadata: to_raw_value(&json!({
                "session": {
                    "model": parse_model("claude-fable-5-2").unwrap(),
                    "thinking": effort,
                }
            }))
            .unwrap(),
        }
    }

    #[test]
    fn committed_input_survives_reopen_without_a_second_append() {
        let runtime = nanocode_executor::Builder::new_multi_thread()
            .enable_all()
            .build()
            .unwrap();
        runtime.block_on(async {
            let logs = thread_logs(None).await.unwrap();
            let open =
                |id: &str| ThreadLog::new(Arc::clone(&logs.sql), id.to_owned(), &logs.migrated);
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
            assert!(project_inputs(&log, &mut [wrong]).await.is_err());
            project_inputs(&log, &mut events).await.unwrap();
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
        let runtime = nanocode_executor::Builder::new_multi_thread()
            .enable_all()
            .build()
            .unwrap();
        runtime.block_on(async {
            let logs = thread_logs(None).await.unwrap();
            let log = ThreadLog::new(
                Arc::clone(&logs.sql),
                uuid::Uuid::now_v7().to_string(),
                &logs.migrated,
            );
            let mut turn = submission("retired", Thinking::High);
            turn.metadata =
                to_raw_value(&json!({"responses_eval_session": {"model":"gpt-6.3-astra"}}))
                    .unwrap();
            log.submit(&turn).await.unwrap();
            let Err(error) = first_settings(&log).await else {
                panic!("retired session was accepted");
            };
            assert!(matches!(ThreadError::from(error), ThreadError::Conflict(_)));
        });
    }

    #[test]
    fn the_first_accepted_turn_pins_settings_even_before_a_driver_starts() {
        let runtime = nanocode_executor::Builder::new_multi_thread()
            .enable_all()
            .build()
            .unwrap();
        runtime.block_on(async {
            let logs = thread_logs(None).await.unwrap();
            let id = uuid::Uuid::now_v7().to_string();
            let mut first = submission("first", Thinking::Medium);
            let cutoff = "2025-06-15T00:00:00Z";
            let mut meta: Value = serde_json::from_str(first.metadata.get()).unwrap();
            meta["tool_token"] = json!({"token":"fixture", "expires_at":1, "as_of":cutoff});
            first.metadata = to_raw_value(&meta).unwrap();
            {
                let log = ThreadLog::new(Arc::clone(&logs.sql), id.clone(), &logs.migrated);
                assert!(first_settings(&log).await.unwrap().is_none());
                assert!(matches!(
                    log.submit(&first).await.unwrap(),
                    Submitted::Accepted { .. }
                ));
                log.submit(&submission("second", Thinking::High))
                    .await
                    .unwrap();
            }
            let log = ThreadLog::new(Arc::clone(&logs.sql), id, &logs.migrated);
            for _ in 0..2 {
                let settings = first_settings(&log).await.unwrap().unwrap();
                assert_eq!(settings.0.as_str(), "claude-fable-5-2");
                assert_eq!(settings.1.thinking, Thinking::Medium);
                assert_eq!(settings.1.service_tier, ServiceTier::Standard);
                assert_eq!(settings.2.as_deref(), Some(cutoff));
                assert!(matches!(
                    log.submit(&first).await.unwrap(),
                    Submitted::Existing(_)
                ));
                let mut other = first.clone();
                other.prompt = Prompt::new("different");
                assert!(matches!(
                    log.submit(&other).await.unwrap(),
                    Submitted::Conflict(_)
                ));
                log.finish("first", TurnState::Completed, &Map::new())
                    .await
                    .unwrap();
            }
        });
    }

    #[test]
    fn resumed_tools_use_only_the_running_turns_original_grants() {
        let runtime = nanocode_executor::Builder::new_multi_thread()
            .enable_all()
            .build()
            .unwrap();
        runtime.block_on(async {
            let logs = thread_logs(None).await.unwrap();
            let id = uuid::Uuid::now_v7().to_string();
            let open = || ThreadLog::new(Arc::clone(&logs.sql), id.clone(), &logs.migrated);
            let log = open();
            let grant = |name: &str| {
                let mut turn = submission("first", Thinking::High);
                turn.metadata = to_raw_value(&json!({
                    "tool_token": {"requester": name, "token":name, "expires_at": 100},
                    "hands_token": {"token":name, "principal":"channel", "expires_at": 100}
                }))
                .unwrap();
                turn
            };
            log.submit(&grant("original")).await.unwrap();
            log.start("first").await.unwrap().unwrap();
            log.submit(&submission("next", Thinking::High))
                .await
                .unwrap();
            drop(log);

            let log = open();
            assert!(matches!(
                log.submit(&grant("replacement")).await.unwrap(),
                Submitted::Existing(_)
            ));
            let running = log.running().await.unwrap().unwrap();
            assert_eq!(running.request_id, "first");
            let token = running.token.unwrap();
            assert_eq!(token.requester.as_deref(), Some("original"));
            assert_eq!(token.token, "original");
            assert_eq!(running.hands_token.unwrap().token, "original");
            log.finish("first", TurnState::Completed, &Map::new())
                .await
                .unwrap();
            assert!(log.running().await.unwrap().is_none());
            log.start("next").await.unwrap().unwrap();
            let next = log.running().await.unwrap().unwrap();
            assert!(next.token.is_none() && next.hands_token.is_none());
        });
    }

    #[test]
    fn replay_sees_only_committed_events_without_a_process_local_cursor() {
        let runtime = nanocode_executor::Builder::new_multi_thread()
            .enable_all()
            .build()
            .unwrap();
        runtime.block_on(async {
            let logs = thread_logs(None).await.unwrap();
            let id = uuid::Uuid::now_v7().to_string();
            let open = || ThreadLog::new(Arc::clone(&logs.sql), id.clone(), &logs.migrated);
            let log = open();
            log.submit(&submission("first", Thinking::High))
                .await
                .unwrap();
            let start = log.page(0, PAGE_LIMIT).await.unwrap().next_cursor;
            let staged = log
                .stage(&[LogEntry {
                    request_id: Some("first".to_owned()),
                    event: to_raw_value(&json!({"type": "progress"})).unwrap(),
                }])
                .await
                .unwrap();
            let live = log.page(start, PAGE_LIMIT).await.unwrap();
            drop(log);
            let replay = open().page(start, PAGE_LIMIT).await.unwrap();
            assert_eq!(replay.events.len(), 1);
            assert_eq!(replay.next_cursor, live.next_cursor);
            assert_eq!(replay.events[0].event.get(), live.events[0].event.get());
            assert_eq!(replay.next_cursor, staged[0].seq);
        });
    }

    #[test]
    fn repeated_crashes_exhaust_only_the_interrupted_turn() {
        let runtime = nanocode_executor::Builder::new_multi_thread()
            .enable_all()
            .build()
            .unwrap();
        runtime.block_on(async {
            let logs = thread_logs(None).await.unwrap();
            let id = uuid::Uuid::now_v7().to_string();
            let log = ThreadLog::new(Arc::clone(&logs.sql), id.clone(), &logs.migrated);
            log.submit(&submission("first", Thinking::High))
                .await
                .unwrap();
            log.submit(&submission("next", Thinking::High))
                .await
                .unwrap();
            for _ in 0..TURN_RESTARTS {
                log.start("first").await.unwrap().unwrap();
                check_restart_budget(&log, &logs.store, &id).await.unwrap();
                assert_eq!(
                    log.turn("first").await.unwrap().unwrap().state,
                    TurnState::Running
                );
            }
            log.start("first").await.unwrap().unwrap();
            check_restart_budget(&log, &logs.store, &id).await.unwrap();
            let cursor = log.page(0, PAGE_LIMIT).await.unwrap().next_cursor;
            assert_eq!(
                log.turn("first").await.unwrap().unwrap().state,
                TurnState::Failed
            );
            assert_eq!(
                log.turn("next").await.unwrap().unwrap().state,
                TurnState::Queued
            );
            check_restart_budget(&log, &logs.store, &id).await.unwrap();
            assert_eq!(log.page(0, PAGE_LIMIT).await.unwrap().next_cursor, cursor);
        });
    }

    #[test]
    fn durable_progress_resets_the_restart_count_and_cancellation_precedes_failure() {
        let runtime = nanocode_executor::Builder::new_multi_thread()
            .enable_all()
            .build()
            .unwrap();
        runtime.block_on(async {
            let logs = thread_logs(None).await.unwrap();
            let id = uuid::Uuid::now_v7().to_string();
            let log = ThreadLog::new(Arc::clone(&logs.sql), id.clone(), &logs.migrated);
            log.submit(&submission("first", Thinking::Medium))
                .await
                .unwrap();
            for _ in 0..TURN_RESTARTS {
                log.start("first").await.unwrap().unwrap();
            }
            log.append(&[LogEntry {
                request_id: Some("first".to_owned()),
                event: to_raw_value(&json!({"source":"agent","event":{"type":"tool.result"}}))
                    .unwrap(),
            }])
            .await
            .unwrap();
            log.start("first").await.unwrap().unwrap();
            check_restart_budget(&log, &logs.store, &id).await.unwrap();
            assert_eq!(
                log.turn("first").await.unwrap().unwrap().state,
                TurnState::Running
            );
            for _ in 0..TURN_RESTARTS {
                log.start("first").await.unwrap().unwrap();
            }
            log.cancel("first", &Map::new()).await.unwrap().unwrap();
            check_restart_budget(&log, &logs.store, &id).await.unwrap();
            let first = log.turn("first").await.unwrap().unwrap();
            assert!(first.cancel_requested);
            assert_ne!(first.state, TurnState::Failed);
        });
    }

    #[test]
    fn active_session_for_thread_recovers_switched_session_across_reopen() {
        let runtime = nanocode_executor::Builder::new_multi_thread()
            .enable_all()
            .build()
            .unwrap();
        runtime.block_on(async {
            let logs = thread_logs(None).await.unwrap();
            let id = uuid::Uuid::now_v7().to_string();
            let log = ThreadLog::new(Arc::clone(&logs.sql), id.clone(), &logs.migrated);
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

            let before_switch = active_session_for_thread(&log, &logs.store, &id)
                .await
                .unwrap()
                .unwrap();
            assert_eq!(before_switch.active_session_id, id);
            assert_eq!(before_switch.active_model.as_str(), "claude-sonnet-5-5");
            assert_eq!(before_switch.latest_model.as_str(), "gpt-6.3-astra");
            assert_eq!(before_switch.latest_initial.thinking, Thinking::High);

            // Turn 2 created its switched session in SessionStore before crashing.
            let sid2 = switched_session_id(&id, "t2");
            let mut switched_record =
                SessionRecord::root(sid2.clone(), parse_model("gpt-6.3-astra").unwrap(), None)
                    .with_lineage(Lineage::child_of(&Lineage::root(&id), &id, Origin::Fork));
            switched_record.initial = Some(InitialSettings {
                thinking: Thinking::High,
                service_tier: ServiceTier::Standard,
            });
            logs.store.session(switched_record).await.unwrap();

            let during_switch = active_session_for_thread(&log, &logs.store, &id)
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

            let after_complete = active_session_for_thread(&log, &logs.store, &id)
                .await
                .unwrap()
                .unwrap();
            assert_eq!(after_complete.active_session_id, sid2);
            assert_eq!(after_complete.active_model.as_str(), "gpt-6.3-astra");
            assert_eq!(after_complete.active_initial.thinking, Thinking::High);
        });
    }
}

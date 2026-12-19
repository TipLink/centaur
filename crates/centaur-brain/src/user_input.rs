//! Native blocking user-input questions (`request_user_input`) for `centaur-brain`.
//!
//! Each thread owns one serialized mailbox actor on `nanocode_executor` that
//! orders new questions, HTTP reads/answers, and cancellations directly against
//! the thread's durable [`ThreadLog`] (zero extra SQL tables). A per-thread
//! async gate serializes concurrent tool calls so at most one question card is
//! ever open on a thread at once.

use std::{collections::HashMap, sync::Arc};

use centaur_codemode_protocol::tools::ToolSpec;
use centaur_session_core::user_input::{
    MAX_USER_INPUT_REQUESTS_PER_TURN, QUESTION_GUIDANCE, SESSION_USER_INPUT_REQUESTED_EVENT,
    SESSION_USER_INPUT_RESOLVED_EVENT, SessionUserInputRequest as Request, UserInputAnswers,
    UserInputQuestion, redact_user_input_questions, validate_user_input_answers,
    validate_user_input_questions,
};
use nanocode::{
    session_host::{LogEntry, TurnState},
    tool_contract::{
        Tool, ToolCallFuture, ToolContext, ToolDefinition, ToolInput, ToolOutput, ToolResult,
    },
};
use serde::Deserialize;
use serde_json::{Value, json, value::to_raw_value};
use tokio::sync::{Mutex, mpsc, oneshot, watch};

use crate::worker::{PAGE_LIMIT, ThreadError, ThreadLog};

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
    pub answers: UserInputAnswers,
}

pub enum Operation {
    List,
    Get(String),
    Answer(String, Answer),
}

type Waiter = oneshot::Sender<Result<UserInputAnswers, String>>;

enum Message {
    Open(String, Vec<UserInputQuestion>, Waiter),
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
    history: History,
    waiters: HashMap<String, Waiter>,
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
            json!({
                "type": SESSION_USER_INPUT_RESOLVED_EVENT,
                "request_id": execution,
                "answers": request.answers,
                "payload": {
                    "execution_id": execution,
                    "request_id": request.request_id,
                    "status": request.status,
                    "reason": if request.answers.is_some() { "answered" } else { "cancelled" },
                }
            })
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

    async fn api(&mut self, op: Operation) -> Result<Value, ThreadError> {
        let get = |id: &str| {
            self.history
                .requests
                .get(id)
                .cloned()
                .ok_or(ThreadError::NotFound)
        };
        match op {
            Operation::List => {
                let pending: Vec<&Request> = self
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
                    .collect();
                Ok(json!({ "requests": pending }))
            }
            Operation::Get(id) => Ok(json!(get(&id)?)),
            Operation::Answer(id, submission) => {
                let request = get(&id)?;
                if request.requester_user_id.as_deref() != Some(&submission.responder_user_id)
                    || submission.responder_user_id.trim().is_empty()
                {
                    return Err(ThreadError::Forbidden);
                }
                if request.execution_id != submission.execution_id {
                    return Err(ThreadError::Conflict(
                        "request belongs to another execution".into(),
                    ));
                }
                validate_user_input_answers(&request.questions, &submission.answers)
                    .map_err(ThreadError::BadRequest)?;
                if request
                    .answers
                    .as_ref()
                    .is_some_and(|existing| existing != &submission.answers)
                {
                    return Err(ThreadError::Conflict(
                        "different answers were already submitted".into(),
                    ));
                }
                if request.status == "resolved"
                    && request.answers.as_ref() == Some(&submission.answers)
                {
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
                let active = self
                    .log
                    .turn(&submission.execution_id)
                    .await
                    .map_err(|e| ThreadError::Internal(e.to_string()))?
                    .is_some_and(|r| r.state == TurnState::Running && !r.cancel_requested);
                if !active {
                    let _ = self
                        .finish(request, None, "execution is no longer active")
                        .await;
                    return Err(ThreadError::Conflict(
                        "execution is no longer active".into(),
                    ));
                }
                Ok(json!(
                    self.finish(request, Some(submission.answers), "")
                        .await
                        .map_err(ThreadError::Internal)?
                ))
            }
        }
    }
}

fn wake_at(wake: &watch::Sender<u64>, seq: u64) {
    wake.send_if_modified(|latest| {
        let newer = seq > *latest;
        *latest = (*latest).max(seq);
        newer
    });
}

impl Questions {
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
    ) -> Result<Self, String> {
        let mut journal = Journal {
            log,
            wake,
            history,
            waiters: HashMap::new(),
        };
        // A previous process's tool futures cannot consume answers.
        journal
            .cancel(None, "question was cancelled after restart")
            .await?;
        let (tx, mut rx) = mpsc::unbounded_channel();
        nanocode_executor::spawn(async move {
            while let Some(msg) = rx.recv().await {
                match msg {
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
mod tests {
    use super::*;
    use centaur_session_core::user_input::UserInputAnswer;
    use nanocode::{backend::Prompt, durability::Sql, session_host::Submission};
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
            metadata: to_raw_value(&json!({"requester_user_id": enabled.then_some("U1")})).unwrap(),
        })
        .await
        .unwrap();
        log.start("exe").await.unwrap().unwrap();
        let (history, seq) = History::load(&log).await.unwrap();
        let questions = Questions::start(log.clone(), watch::channel(seq).0, history)
            .await
            .unwrap();
        (dir, log, questions)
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
                            .api(Operation::Answer(
                                id,
                                Answer {
                                    execution_id: "exe".into(),
                                    responder_user_id: "U1".into(),
                                    answers: answers.clone(),
                                },
                            ))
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
                questions.api(Operation::Get(first_id)).await.unwrap()["status"],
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
                .api(Operation::Answer(
                    second_id,
                    Answer {
                        execution_id: "exe".into(),
                        responder_user_id: "U1".into(),
                        answers: answer,
                    },
                ))
                .await
                .unwrap();
            assert_eq!(resolved["status"], "resolved");
            let out = waiting.await.unwrap();
            assert!(out.success);
        });
    }
}

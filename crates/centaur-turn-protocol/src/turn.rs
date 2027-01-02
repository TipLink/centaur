use std::collections::HashMap;
use std::path::PathBuf;

use serde_json::Value;

use crate::Result;
use crate::event::{NormalizedContent, NormalizedEvent, NormalizedToolResult};
use crate::protocol::{
    AgentMessageDeltaNotification, CommandAction, CommandExecutionSource, CommandExecutionStatus,
    DynamicToolCallOutputContentItem, DynamicToolCallStatus, ErrorNotification,
    ItemCompletedNotification, ItemStartedNotification, MessagePhase,
    ReasoningTextDeltaNotification, ServerNotification, SessionSource, Thread, ThreadItem,
    ThreadStartedNotification, ThreadStatus, Turn, TurnCompletedNotification, TurnError,
    TurnItemsView, TurnStartedNotification, TurnStatus, UserInput,
};
use crate::util::{absolute_path, now_millis, now_secs, stable_id, suffix_delta};

#[derive(Debug, Clone)]
pub struct BridgeConfig {
    pub thread_id: String,
    pub turn_id: String,
    pub cwd: PathBuf,
    pub cli_version: String,
    pub model_provider: String,
}

impl BridgeConfig {
    pub fn new(thread_id: impl Into<String>, turn_id: impl Into<String>) -> Self {
        Self {
            thread_id: thread_id.into(),
            turn_id: turn_id.into(),
            cwd: std::env::current_dir().unwrap_or_else(|_| PathBuf::from("/")),
            cli_version: "claude-code".to_string(),
            model_provider: "anthropic".to_string(),
        }
    }
}

#[derive(Debug, Clone)]
pub struct CodexTurnNormalizer {
    thread_id: String,
    turn_id: String,
    cwd: PathBuf,
    cli_version: String,
    model_provider: String,
    thread_started: bool,
    turn_started: bool,
    completed: bool,
    turn_started_at: i64,
    last_error: Option<String>,
    text_by_item_id: HashMap<String, String>,
    reasoning_by_item_id: HashMap<String, String>,
    tool_calls_by_raw_id: HashMap<String, ToolCallState>,
    started_items: HashMap<String, ThreadItem>,
    completed_items: Vec<ThreadItem>,
    user_message_count: usize,
}

#[derive(Debug, Clone)]
struct ToolCallState {
    item_id: String,
    tool: String,
    arguments: Value,
    projection: ToolProjection,
}

#[derive(Debug, Clone)]
enum ToolProjection {
    CommandExecution { command: String },
    DynamicToolCall,
}

impl CodexTurnNormalizer {
    pub fn new(config: BridgeConfig) -> Self {
        Self {
            thread_id: config.thread_id,
            turn_id: config.turn_id,
            cwd: config.cwd,
            cli_version: config.cli_version,
            model_provider: config.model_provider,
            thread_started: false,
            turn_started: false,
            completed: false,
            turn_started_at: now_secs(),
            last_error: None,
            text_by_item_id: HashMap::new(),
            reasoning_by_item_id: HashMap::new(),
            tool_calls_by_raw_id: HashMap::new(),
            started_items: HashMap::new(),
            completed_items: Vec::new(),
            user_message_count: 0,
        }
    }

    pub fn thread_id(&self) -> &str {
        &self.thread_id
    }

    pub fn turn_id(&self) -> &str {
        &self.turn_id
    }

    pub fn thread_snapshot(&self) -> Result<Thread> {
        self.thread()
    }

    pub fn turn_snapshot(&self, status: TurnStatus) -> Turn {
        Turn {
            id: self.turn_id.clone(),
            items: if status == TurnStatus::InProgress {
                Vec::new()
            } else {
                self.completed_items.clone()
            },
            items_view: TurnItemsView::Full,
            status,
            error: None,
            started_at: Some(self.turn_started_at),
            completed_at: None,
            duration_ms: None,
        }
    }

    pub fn start_notifications(
        &mut self,
        include_thread_started: bool,
    ) -> Result<Vec<ServerNotification>> {
        let mut out = Vec::new();
        if !include_thread_started {
            self.thread_started = true;
        }
        self.ensure_started(&mut out)?;
        Ok(out)
    }

    pub fn process_event(&mut self, event: &NormalizedEvent) -> Result<Vec<ServerNotification>> {
        let mut out = Vec::new();

        if let NormalizedEvent::Ignored = event {
            return Ok(out);
        }

        if let Some(session_id) = event.session_id()
            && !self.thread_started
        {
            self.thread_id = session_id.to_string();
        }

        self.ensure_started(&mut out)?;

        match event {
            NormalizedEvent::SessionStarted { .. } => {}
            NormalizedEvent::AgentMessageStarted {
                item_id,
                stop_reason,
            } => {
                let phase = phase_from_stop_reason(stop_reason.as_deref());
                self.start_agent_message_item(item_id, phase, &mut out);
            }
            NormalizedEvent::AssistantMessage {
                partial,
                stop_reason,
                content,
            } => {
                let phase = phase_from_stop_reason(stop_reason.as_deref());
                for item in content {
                    match item {
                        NormalizedContent::AgentText { item_id, text } => {
                            self.emit_agent_text(item_id, text, *partial, phase.clone(), &mut out);
                        }
                        NormalizedContent::ReasoningText { item_id, text } => {
                            self.emit_reasoning_text(item_id, text, *partial, &mut out);
                        }
                        NormalizedContent::ToolUse {
                            raw_id,
                            tool,
                            arguments,
                        } => {
                            if !partial {
                                self.emit_tool_use(raw_id, tool, arguments.clone(), &mut out)?;
                            }
                        }
                    }
                }
            }
            NormalizedEvent::AgentTextDelta { item_id, delta } => {
                self.emit_agent_text_delta(item_id, delta, &mut out);
            }
            NormalizedEvent::ReasoningTextDelta { item_id, delta } => {
                self.emit_reasoning_text_delta(item_id, delta, &mut out);
            }
            NormalizedEvent::ToolResults(results) => {
                for result in results {
                    self.emit_tool_result(result, &mut out)?;
                }
            }
            NormalizedEvent::TokenUsage { .. } => {}
            NormalizedEvent::Result { error } => {
                if let Some(error) = error {
                    self.last_error = Some(error.clone());
                }
            }
            NormalizedEvent::Error { message } => {
                self.last_error = Some(message.clone());
                out.push(self.error_notification(message.clone()));
            }
            NormalizedEvent::Ignored => {}
        }

        Ok(out)
    }

    pub fn emit_user_message(
        &mut self,
        client_id: Option<String>,
        content: Vec<UserInput>,
    ) -> Result<Vec<ServerNotification>> {
        let mut out = Vec::new();
        if content.is_empty() {
            return Ok(out);
        }
        self.ensure_started(&mut out)?;
        self.user_message_count += 1;
        let item = ThreadItem::UserMessage {
            id: format!("{}-user-{}", self.turn_id, self.user_message_count),
            client_id,
            content,
        };
        self.completed_items.push(item.clone());
        out.push(self.item_started(item.clone()));
        out.push(self.item_completed(item));
        Ok(out)
    }

    pub fn finish_turn(&mut self, failed: Option<String>) -> Result<Option<ServerNotification>> {
        if self.completed {
            return Ok(None);
        }
        let error = failed.or_else(|| self.last_error.clone());
        let status = if error.is_some() {
            TurnStatus::Failed
        } else {
            TurnStatus::Completed
        };
        self.finish_turn_with_status(status, error)
    }

    pub fn finish_turn_interrupted(&mut self) -> Result<Option<ServerNotification>> {
        self.finish_turn_with_status(TurnStatus::Interrupted, None)
    }

    fn finish_turn_with_status(
        &mut self,
        status: TurnStatus,
        error: Option<String>,
    ) -> Result<Option<ServerNotification>> {
        if self.completed {
            return Ok(None);
        }
        self.completed = true;
        let completed_at = now_secs();
        Ok(Some(ServerNotification::TurnCompleted(
            TurnCompletedNotification {
                thread_id: self.thread_id.clone(),
                turn: Turn {
                    id: self.turn_id.clone(),
                    items: self.completed_items.clone(),
                    items_view: TurnItemsView::Full,
                    status,
                    error: error.map(|message| TurnError {
                        message,
                        codex_error_info: None,
                        additional_details: None,
                    }),
                    started_at: Some(self.turn_started_at),
                    completed_at: Some(completed_at),
                    duration_ms: Some((completed_at - self.turn_started_at).max(0) * 1000),
                },
            },
        )))
    }

    fn ensure_started(&mut self, out: &mut Vec<ServerNotification>) -> Result<()> {
        if !self.thread_started {
            self.thread_started = true;
            out.push(ServerNotification::ThreadStarted(
                ThreadStartedNotification {
                    thread: self.thread()?,
                },
            ));
        }
        if !self.turn_started {
            self.turn_started = true;
            out.push(ServerNotification::TurnStarted(TurnStartedNotification {
                thread_id: self.thread_id.clone(),
                turn: Turn {
                    id: self.turn_id.clone(),
                    items: Vec::new(),
                    items_view: TurnItemsView::Full,
                    status: TurnStatus::InProgress,
                    error: None,
                    started_at: Some(self.turn_started_at),
                    completed_at: None,
                    duration_ms: None,
                },
            }));
        }
        Ok(())
    }

    fn thread(&self) -> Result<Thread> {
        let cwd = absolute_path(self.cwd.clone())?;
        let now = now_secs();
        Ok(Thread {
            id: self.thread_id.clone(),
            session_id: self.thread_id.clone(),
            forked_from_id: None,
            preview: String::new(),
            ephemeral: false,
            model_provider: self.model_provider.clone(),
            created_at: self.turn_started_at,
            updated_at: now,
            status: ThreadStatus::Idle,
            path: None,
            cwd,
            cli_version: self.cli_version.clone(),
            source: SessionSource::AppServer,
            thread_source: None,
            agent_nickname: None,
            agent_role: None,
            git_info: None,
            name: None,
            turns: Vec::new(),
        })
    }

    fn start_agent_message_item(
        &mut self,
        item_id: &str,
        phase: Option<MessagePhase>,
        out: &mut Vec<ServerNotification>,
    ) {
        if self.started_items.contains_key(item_id) {
            return;
        }
        let item = ThreadItem::AgentMessage {
            id: item_id.to_string(),
            text: String::new(),
            phase,
            memory_citation: None,
        };
        self.started_items.insert(item_id.to_string(), item.clone());
        out.push(self.item_started(item));
    }

    fn emit_agent_text(
        &mut self,
        item_id: &str,
        text: &str,
        partial: bool,
        phase: Option<MessagePhase>,
        out: &mut Vec<ServerNotification>,
    ) {
        self.start_agent_message_item(item_id, phase.clone(), out);

        let previous = self
            .text_by_item_id
            .get(item_id)
            .cloned()
            .unwrap_or_default();
        let delta = suffix_delta(&previous, text);
        if !delta.is_empty() {
            out.push(ServerNotification::AgentMessageDelta(
                AgentMessageDeltaNotification {
                    thread_id: self.thread_id.clone(),
                    turn_id: self.turn_id.clone(),
                    item_id: item_id.to_string(),
                    delta,
                },
            ));
            self.text_by_item_id
                .insert(item_id.to_string(), text.to_string());
        }

        if !partial {
            let final_text = text.to_string();
            self.text_by_item_id.remove(item_id);
            let item = ThreadItem::AgentMessage {
                id: item_id.to_string(),
                text: final_text,
                phase,
                memory_citation: None,
            };
            self.completed_items.push(item.clone());
            out.push(self.item_completed(item));
        }
    }

    fn emit_agent_text_delta(
        &mut self,
        item_id: &str,
        delta: &str,
        out: &mut Vec<ServerNotification>,
    ) {
        if delta.is_empty() {
            return;
        }
        self.start_agent_message_item(item_id, None, out);
        out.push(ServerNotification::AgentMessageDelta(
            AgentMessageDeltaNotification {
                thread_id: self.thread_id.clone(),
                turn_id: self.turn_id.clone(),
                item_id: item_id.to_string(),
                delta: delta.to_string(),
            },
        ));
        self.text_by_item_id
            .entry(item_id.to_string())
            .and_modify(|text| text.push_str(delta))
            .or_insert_with(|| delta.to_string());
    }

    fn emit_reasoning_text(
        &mut self,
        item_id: &str,
        text: &str,
        partial: bool,
        out: &mut Vec<ServerNotification>,
    ) {
        let previous = self
            .reasoning_by_item_id
            .get(item_id)
            .cloned()
            .unwrap_or_default();
        let final_text = if text.is_empty() && !previous.is_empty() {
            previous.clone()
        } else {
            text.to_string()
        };

        if final_text.is_empty() && !self.started_items.contains_key(item_id) {
            return;
        }

        if !self.started_items.contains_key(item_id) {
            let item = ThreadItem::Reasoning {
                id: item_id.to_string(),
                summary: Vec::new(),
                content: Vec::new(),
            };
            self.started_items.insert(item_id.to_string(), item.clone());
            out.push(self.item_started(item));
        }

        let delta = suffix_delta(&previous, &final_text);
        if !delta.is_empty() {
            out.push(ServerNotification::ReasoningTextDelta(
                ReasoningTextDeltaNotification {
                    thread_id: self.thread_id.clone(),
                    turn_id: self.turn_id.clone(),
                    item_id: item_id.to_string(),
                    delta,
                    content_index: 0,
                },
            ));
            self.reasoning_by_item_id
                .insert(item_id.to_string(), final_text.clone());
        }

        if !partial {
            self.reasoning_by_item_id.remove(item_id);
            let item = ThreadItem::Reasoning {
                id: item_id.to_string(),
                summary: Vec::new(),
                content: vec![final_text],
            };
            self.completed_items.push(item.clone());
            out.push(self.item_completed(item));
        }
    }

    fn emit_reasoning_text_delta(
        &mut self,
        item_id: &str,
        delta: &str,
        out: &mut Vec<ServerNotification>,
    ) {
        if delta.is_empty() {
            return;
        }
        if !self.started_items.contains_key(item_id) {
            let item = ThreadItem::Reasoning {
                id: item_id.to_string(),
                summary: Vec::new(),
                content: Vec::new(),
            };
            self.started_items.insert(item_id.to_string(), item.clone());
            out.push(self.item_started(item));
        }
        out.push(ServerNotification::ReasoningTextDelta(
            ReasoningTextDeltaNotification {
                thread_id: self.thread_id.clone(),
                turn_id: self.turn_id.clone(),
                item_id: item_id.to_string(),
                delta: delta.to_string(),
                content_index: 0,
            },
        ));
        self.reasoning_by_item_id
            .entry(item_id.to_string())
            .and_modify(|text| text.push_str(delta))
            .or_insert_with(|| delta.to_string());
    }

    fn emit_tool_use(
        &mut self,
        raw_id: &str,
        tool: &str,
        arguments: Value,
        out: &mut Vec<ServerNotification>,
    ) -> Result<()> {
        let item_id = stable_id(raw_id, "tool-call");
        let projection = tool_projection(tool, &arguments);
        self.tool_calls_by_raw_id.insert(
            raw_id.to_string(),
            ToolCallState {
                item_id: item_id.clone(),
                tool: tool.to_string(),
                arguments: arguments.clone(),
                projection: projection.clone(),
            },
        );
        if self.started_items.contains_key(&item_id) {
            return Ok(());
        }
        let item = match projection {
            ToolProjection::CommandExecution { command } => self.command_execution_item(
                item_id.clone(),
                command,
                CommandExecutionStatus::InProgress,
                None,
                None,
            )?,
            ToolProjection::DynamicToolCall => ThreadItem::DynamicToolCall {
                id: item_id.clone(),
                namespace: None,
                tool: tool.to_string(),
                arguments,
                status: DynamicToolCallStatus::InProgress,
                content_items: None,
                success: None,
                duration_ms: None,
            },
        };
        self.started_items.insert(item_id, item.clone());
        out.push(self.item_started(item));
        Ok(())
    }

    fn emit_tool_result(
        &mut self,
        result: &NormalizedToolResult,
        out: &mut Vec<ServerNotification>,
    ) -> Result<()> {
        let fallback_item_id = stable_id(&result.tool_use_id, "tool-call");
        let state = self
            .tool_calls_by_raw_id
            .remove(&result.tool_use_id)
            .unwrap_or_else(|| ToolCallState {
                item_id: fallback_item_id,
                tool: result.tool_use_id.clone(),
                arguments: Value::Null,
                projection: ToolProjection::DynamicToolCall,
            });
        if !self.started_items.contains_key(&state.item_id) {
            let started = match &state.projection {
                ToolProjection::CommandExecution { command } => self.command_execution_item(
                    state.item_id.clone(),
                    command.clone(),
                    CommandExecutionStatus::InProgress,
                    None,
                    None,
                )?,
                ToolProjection::DynamicToolCall => ThreadItem::DynamicToolCall {
                    id: state.item_id.clone(),
                    namespace: None,
                    tool: state.tool.clone(),
                    arguments: state.arguments.clone(),
                    status: DynamicToolCallStatus::InProgress,
                    content_items: None,
                    success: None,
                    duration_ms: None,
                },
            };
            self.started_items
                .insert(state.item_id.clone(), started.clone());
            out.push(self.item_started(started));
        }

        let item = match state.projection {
            ToolProjection::CommandExecution { command } => {
                let (aggregated_output, exit_code) = command_result_output_and_exit_code(result);
                let failed = result.is_error || exit_code.is_some_and(|code| code != 0);
                self.command_execution_item(
                    state.item_id,
                    command,
                    if failed {
                        CommandExecutionStatus::Failed
                    } else {
                        CommandExecutionStatus::Completed
                    },
                    Some(aggregated_output),
                    exit_code,
                )?
            }
            ToolProjection::DynamicToolCall => ThreadItem::DynamicToolCall {
                id: state.item_id,
                namespace: None,
                tool: state.tool,
                arguments: state.arguments,
                status: if result.is_error {
                    DynamicToolCallStatus::Failed
                } else {
                    DynamicToolCallStatus::Completed
                },
                content_items: Some(vec![DynamicToolCallOutputContentItem::InputText {
                    text: result.content.clone(),
                }]),
                success: Some(!result.is_error),
                duration_ms: None,
            },
        };
        self.completed_items.push(item.clone());
        out.push(self.item_completed(item));
        Ok(())
    }

    fn command_execution_item(
        &self,
        item_id: String,
        command: String,
        status: CommandExecutionStatus,
        aggregated_output: Option<String>,
        exit_code: Option<i32>,
    ) -> Result<ThreadItem> {
        let cwd = absolute_path(self.cwd.clone())?;
        Ok(ThreadItem::CommandExecution {
            id: item_id,
            command: command.clone(),
            cwd,
            process_id: None,
            source: CommandExecutionSource::Agent,
            status,
            command_actions: vec![CommandAction::Unknown { command }],
            aggregated_output,
            exit_code,
            duration_ms: None,
        })
    }

    fn item_started(&self, item: ThreadItem) -> ServerNotification {
        ServerNotification::ItemStarted(ItemStartedNotification {
            item,
            thread_id: self.thread_id.clone(),
            turn_id: self.turn_id.clone(),
            started_at_ms: now_millis(),
        })
    }

    fn item_completed(&self, item: ThreadItem) -> ServerNotification {
        ServerNotification::ItemCompleted(ItemCompletedNotification {
            item,
            thread_id: self.thread_id.clone(),
            turn_id: self.turn_id.clone(),
            completed_at_ms: now_millis(),
        })
    }

    fn error_notification(&self, message: String) -> ServerNotification {
        ServerNotification::Error(ErrorNotification {
            error: TurnError {
                message,
                codex_error_info: None,
                additional_details: None,
            },
            will_retry: false,
            thread_id: self.thread_id.clone(),
            turn_id: self.turn_id.clone(),
        })
    }
}

/// Classifies an assistant message by its stop reason: `tool_use` means more
/// work follows in the same turn (commentary), while `end_turn`/`stop_sequence`
/// terminate the turn (final answer). Unknown reasons stay unphased so
/// downstream keeps its compatibility behavior.
fn phase_from_stop_reason(stop_reason: Option<&str>) -> Option<MessagePhase> {
    match stop_reason {
        Some("tool_use") => Some(MessagePhase::Commentary),
        Some("end_turn" | "stop_sequence") => Some(MessagePhase::FinalAnswer),
        _ => None,
    }
}

fn tool_projection(tool: &str, arguments: &Value) -> ToolProjection {
    if matches!(tool, "Bash" | "bash" | "shell_command")
        && let Some(command) = arguments.get("command").and_then(Value::as_str)
    {
        return ToolProjection::CommandExecution {
            command: command.to_string(),
        };
    }
    ToolProjection::DynamicToolCall
}

fn command_result_output_and_exit_code(result: &NormalizedToolResult) -> (String, Option<i32>) {
    if !result.is_error {
        return (result.content.clone(), Some(result.exit_code.unwrap_or(0)));
    }
    let (output, parsed_exit_code) = strip_exit_code_prefix(&result.content);
    (output, result.exit_code.or(parsed_exit_code))
}

fn strip_exit_code_prefix(content: &str) -> (String, Option<i32>) {
    let Some(rest) = content.strip_prefix("Exit code ") else {
        return (content.to_string(), None);
    };
    let Some((code_text, output)) = rest.split_once('\n') else {
        return match rest.trim().parse::<i32>() {
            Ok(code) => (String::new(), Some(code)),
            Err(_) => (content.to_string(), None),
        };
    };
    match code_text.trim().parse::<i32>() {
        Ok(code) => (output.to_string(), Some(code)),
        Err(_) => (content.to_string(), None),
    }
}

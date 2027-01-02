use serde_json::Value;

#[derive(Debug, Clone)]
pub enum NormalizedEvent {
    SessionStarted {
        session_id: Option<String>,
    },
    /// Announces an agent message before its text deltas so the item starts with
    /// the phase implied by `stop_reason` (deltas carry no phase of their own).
    AgentMessageStarted {
        item_id: String,
        stop_reason: Option<String>,
    },
    AssistantMessage {
        partial: bool,
        stop_reason: Option<String>,
        content: Vec<NormalizedContent>,
    },
    AgentTextDelta {
        item_id: String,
        delta: String,
    },
    ReasoningTextDelta {
        item_id: String,
        delta: String,
    },
    ToolResults(Vec<NormalizedToolResult>),
    TokenUsage {
        usage: NormalizedTokenUsage,
    },
    Result {
        error: Option<String>,
    },
    Error {
        message: String,
    },
    Ignored,
}

impl NormalizedEvent {
    pub fn session_id(&self) -> Option<&str> {
        match self {
            Self::SessionStarted {
                session_id: Some(session_id),
            } => Some(session_id),
            _ => None,
        }
    }

    pub fn is_terminal(&self) -> bool {
        matches!(self, Self::Result { .. } | Self::Error { .. })
    }

    /// Bounds the error text a harness reports itself (its error `result`,
    /// its `error` event), which can be as long as whatever it failed on.
    pub fn with_bounded_error(self) -> Self {
        match self {
            Self::Result { error: Some(error) } => Self::Result {
                error: Some(crate::error::bounded_message(&error)),
            },
            Self::Error { message } => Self::Error {
                message: crate::error::bounded_message(&message),
            },
            event => event,
        }
    }

    pub fn token_usage(&self) -> Option<&NormalizedTokenUsage> {
        match self {
            Self::TokenUsage { usage } => Some(usage),
            _ => None,
        }
    }

    pub fn is_terminal_assistant_stop(&self) -> bool {
        matches!(
            self,
            Self::AssistantMessage {
                partial: false,
                stop_reason: Some(stop_reason),
                ..
            } if is_terminal_assistant_stop_reason(stop_reason)
        )
    }
}

fn is_terminal_assistant_stop_reason(reason: &str) -> bool {
    matches!(
        reason,
        "end_turn" | "stop_sequence" | "max_tokens" | "refusal"
    )
}

#[derive(Debug, Clone)]
pub enum NormalizedContent {
    AgentText {
        item_id: String,
        text: String,
    },
    ReasoningText {
        item_id: String,
        text: String,
    },
    ToolUse {
        raw_id: String,
        tool: String,
        arguments: Value,
    },
}

#[derive(Debug, Clone)]
pub struct NormalizedToolResult {
    pub tool_use_id: String,
    pub content: String,
    pub is_error: bool,
    pub exit_code: Option<i32>,
}

#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct NormalizedTokenUsage {
    pub model: Option<String>,
    pub input_tokens: Option<i64>,
    pub output_tokens: Option<i64>,
    pub cache_creation_input_tokens: Option<i64>,
    pub cache_read_input_tokens: Option<i64>,
    pub reasoning_output_tokens: Option<i64>,
    pub total_tokens: Option<i64>,
}

impl NormalizedTokenUsage {
    pub fn has_counts(&self) -> bool {
        self.input_tokens.is_some()
            || self.output_tokens.is_some()
            || self.cache_creation_input_tokens.is_some()
            || self.cache_read_input_tokens.is_some()
            || self.reasoning_output_tokens.is_some()
            || self.total_tokens.is_some()
    }
}

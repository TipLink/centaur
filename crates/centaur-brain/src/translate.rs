//! Translates nanocode agent events into the Codex app-server notifications
//! every Centaur harness speaks, through the shared turn normalizer.
//! Tool calls become Codex `mcpToolCall` items, which the normalizer does not
//! model, so this writes them in the app-server wire shape itself.

use std::collections::{HashMap, HashSet};

use centaur_turn_protocol::{
    BridgeConfig, CodexTurnNormalizer, NormalizedContent, NormalizedEvent,
    notification_to_wire_value, protocol::ServerNotification,
};
use serde_json::{Value, json};
use tracing::warn;

/// The MCP server name renderers show for the Code Mode tools.
const CODE_MODE_SERVER: &str = "centaur";
/// The server name of any other nanocode tool.
const NANOCODE_SERVER: &str = "nanocode";

/// One turn's translation state.
pub struct Turn {
    pub(crate) started_at_ms: u64,
    normalizer: CodexTurnNormalizer,
    agent_messages: HashSet<String>,
    /// Tool calls started and not yet completed, by call id.
    tool_calls: HashMap<String, ToolCall>,
    /// Tool calls already completed, so a replayed result is not repeated.
    tools_done: HashSet<String>,
    finished: bool,
}

struct ToolCall {
    tool: String,
    arguments: Value,
    started_at_ms: u64,
}

/// Subagent coordination tools. The subagent's own trace shows its task and result.
pub(crate) fn is_coordination(tool: &Value) -> bool {
    matches!(
        tool.as_str(),
        Some(
            crate::account_calls::NAME
                | "spawn_agent"
                | "send_agent_message"
                | "list_agents"
                | "wait_agent"
                | "interrupt_agent"
                | "close_agent"
        )
    )
}

impl Turn {
    /// Start a turn, returning it with its opening lines (`turn/started`,
    /// preceded by `thread/started` when `announce_thread`).
    pub fn start(
        thread_id: &str,
        turn_id: &str,
        announce_thread: bool,
        at_ms: u64,
    ) -> (Self, Vec<String>) {
        let mut config = BridgeConfig::new(thread_id, turn_id);
        config.cli_version = "centaur-brain".to_owned();
        config.model_provider = "nanocode".to_owned();
        let mut normalizer = CodexTurnNormalizer::new(config);
        let opening = normalizer.start_notifications(announce_thread);
        let turn = Self {
            started_at_ms: at_ms,
            normalizer,
            agent_messages: HashSet::new(),
            tool_calls: HashMap::new(),
            tools_done: HashSet::new(),
            finished: false,
        };
        (
            turn,
            lines(opening.map_err(|error| error.to_string()), at_ms, at_ms),
        )
    }

    /// Translate one nanocode agent event of this turn, given its wire type
    /// (`assistant.delta`, `run.completed`, ...), payload, and log time.
    pub fn event(&mut self, kind: &str, payload: &Value, at_ms: u64) -> Vec<String> {
        let mut process = |event: &NormalizedEvent| {
            lines(
                self.normalizer
                    .process_event(event)
                    .map_err(|error| error.to_string()),
                self.started_at_ms,
                at_ms,
            )
        };
        let text = |key: &str| payload[key].as_str().unwrap_or_default().to_owned();
        let mut out = Vec::new();
        match kind {
            "assistant.delta" => {
                let item_id = text("item_id");
                if self.agent_messages.insert(item_id.clone()) {
                    out.extend(process(&NormalizedEvent::AgentMessageStarted {
                        item_id: item_id.clone(),
                        stop_reason: stop_reason(payload),
                    }));
                }
                out.extend(process(&NormalizedEvent::AgentTextDelta {
                    item_id,
                    delta: text("text"),
                }));
            }
            "assistant.message" => {
                let item_id = text("item_id");
                self.agent_messages.insert(item_id.clone());
                out.extend(process(&NormalizedEvent::AssistantMessage {
                    partial: false,
                    stop_reason: stop_reason(payload),
                    content: vec![NormalizedContent::AgentText {
                        item_id,
                        text: text("text"),
                    }],
                }));
            }
            "reasoning.summary.delta" => {
                let item_id = payload["item_id"].as_str().map_or_else(
                    || format!("reasoning-{}", payload["model_call_index"]),
                    str::to_owned,
                );
                out.extend(process(&NormalizedEvent::ReasoningTextDelta {
                    item_id,
                    delta: text("text"),
                }));
            }
            "run.error" if payload["observational"] != true => {
                // Recorded for the turn's end; a nanocode run error is not
                // terminal on its own, so it is not an app-server `error`.
                let message = payload["message"]
                    .as_str()
                    .or_else(|| payload["error"].as_str())
                    .unwrap_or("run error")
                    .to_owned();
                out.extend(process(&NormalizedEvent::Result {
                    error: Some(message),
                }));
            }
            // Native questions have their own durable, redacted public events.
            // A generic tool item would copy raw arguments and answers into chat.
            "tool.call" | "tool.result" if payload["tool"] == crate::user_input::NAME => {}
            // Each subagent has its own item, so its coordination calls would repeat it.
            "tool.call" | "tool.result" if is_coordination(&payload["tool"]) => {}
            "tool.call" => out.extend(self.tool_started(payload, at_ms)),
            "tool.result" => out.extend(self.tool_completed(payload, at_ms)),
            // Do not finish the turn on `run.completed` or `run.failed`: a
            // durable turn with subagents can run multiple passes (the initial
            // pass plus `subagent-completion:...` continuation passes) under
            // the same request id before the log records its terminal `result`.
            _ => {}
        }
        out
    }

    /// End the turn as completed, unless it already ended.
    pub fn complete(&mut self, at_ms: u64) -> Vec<String> {
        self.finish(at_ms, Ok(None))
    }

    /// End the turn as failed, unless it already ended.
    pub fn fail(&mut self, error: &str, at_ms: u64) -> Vec<String> {
        self.finish(at_ms, Ok(Some(scrub(error))))
    }

    /// End the turn as interrupted, unless it already ended.
    pub fn interrupt(&mut self, at_ms: u64) -> Vec<String> {
        self.finish(at_ms, Err(()))
    }

    /// `Ok(error)` completes (or fails, with an error); `Err(())` interrupts.
    fn finish(&mut self, at_ms: u64, outcome: Result<Option<String>, ()>) -> Vec<String> {
        if self.finished {
            return Vec::new();
        }
        self.finished = true;
        // A call the turn ended during never completes on its own.
        let mut out = Vec::new();
        let mut open = self.tool_calls.drain().collect::<Vec<_>>();
        // Calls may share a log timestamp. Never assign their event IDs in hash order.
        open.sort_by(|(a, x), (b, y)| (x.started_at_ms, a).cmp(&(y.started_at_ms, b)));
        for (id, call) in open {
            let at_ms = call.started_at_ms;
            let mut item = self.tool_item(
                &id,
                &call,
                "failed",
                Value::Null,
                json!({"message": "the turn ended before the tool call finished"}),
                None,
            );
            if is_shared_builtin_tool(&call.tool) {
                item["traceScope"] = json!("shared");
            } else if call.tool == "centaur_execute" {
                item["traceScope"] = json!("private");
            }
            out.push(self.item_notification("item/completed", item, at_ms));
        }
        let finished = match outcome {
            Ok(error) => self.normalizer.finish_turn(error),
            Err(()) => self.normalizer.finish_turn_interrupted(),
        };
        out.extend(lines(
            finished
                .map(|notification| notification.into_iter().collect())
                .map_err(|error| error.to_string()),
            self.started_at_ms,
            at_ms,
        ));
        out
    }

    /// `item/started` for a `tool.call` (`{call_id, tool, arguments}`).
    fn tool_started(&mut self, payload: &Value, at_ms: u64) -> Vec<String> {
        let Some(id) = payload["call_id"].as_str() else {
            return Vec::new();
        };
        if self.finished || self.tools_done.contains(id) || self.tool_calls.contains_key(id) {
            return Vec::new();
        }
        let call = ToolCall {
            tool: payload["tool"].as_str().unwrap_or("tool").to_owned(),
            arguments: scrub_value(&arguments(&payload["arguments"])),
            started_at_ms: at_ms,
        };
        let mut item = self.tool_item(id, &call, "inProgress", Value::Null, Value::Null, None);
        if let Some(scope) = start_trace_scope(&call.tool, &call.arguments) {
            item["traceScope"] = json!(scope);
        }
        self.tool_calls.insert(id.to_owned(), call);
        vec![self.item_notification("item/started", item, at_ms)]
    }

    /// `item/completed` for a `tool.result` (`{call_id, tool, status,
    /// duration_ns, result}`).
    fn tool_completed(&mut self, payload: &Value, at_ms: u64) -> Vec<String> {
        let Some(id) = payload["call_id"].as_str() else {
            return Vec::new();
        };
        if self.finished || !self.tools_done.insert(id.to_owned()) {
            return Vec::new();
        }
        let mut out = Vec::new();
        let call = match self.tool_calls.remove(id) {
            Some(call) => call,
            None => {
                // A result whose call this projection never saw.
                let call = ToolCall {
                    tool: payload["tool"].as_str().unwrap_or("tool").to_owned(),
                    arguments: Value::Null,
                    started_at_ms: at_ms,
                };
                let item = self.tool_item(id, &call, "inProgress", Value::Null, Value::Null, None);
                out.push(self.item_notification("item/started", item, at_ms));
                call
            }
        };
        // Gate log replay carries ToolOutputWire in result. Direct events
        // carry the body in result and metadata alongside it.
        let result = &payload["result"];
        let execute = call.tool == "centaur_execute";
        let (body, metadata) =
            if execute && result["success"].is_boolean() && result.get("output").is_some() {
                (&result["output"], &result["metadata"])
            } else {
                (result, &payload["metadata"])
            };
        let text = scrub(&result_text(body));
        let duration_ms = payload["duration_ns"]
            .as_u64()
            .map(|nanos| nanos / 1_000_000)
            .unwrap_or_else(|| at_ms.saturating_sub(call.started_at_ms));
        let mut item = if payload["status"] == "completed" {
            self.tool_item(
                id,
                &call,
                "completed",
                json!({"content": [{"type": "text", "text": text}], "structuredContent": null}),
                Value::Null,
                Some(duration_ms),
            )
        } else {
            let message = if text.is_empty() {
                format!(
                    "the tool call was {}",
                    payload["status"].as_str().unwrap_or("failed")
                )
            } else {
                text
            };
            self.tool_item(
                id,
                &call,
                "failed",
                Value::Null,
                json!({"message": message}),
                Some(duration_ms),
            )
        };
        if execute && let Some(activity) = crate::codemode::operation_metadata(metadata) {
            item["codeMode"] = activity;
        }
        if let Some(scope) = completed_trace_scope(&call.tool, &call.arguments, metadata) {
            item["traceScope"] = json!(scope);
        }
        out.push(self.item_notification("item/completed", item, at_ms));
        out
    }

    fn tool_item(
        &self,
        id: &str,
        call: &ToolCall,
        status: &str,
        result: Value,
        error: Value,
        duration_ms: Option<u64>,
    ) -> Value {
        let server = if call.tool.starts_with("centaur_") {
            CODE_MODE_SERVER
        } else {
            NANOCODE_SERVER
        };
        json!({
            "type": "mcpToolCall",
            "id": id,
            "server": server,
            "tool": call.tool,
            "status": status,
            "arguments": call.arguments,
            "result": result,
            "error": error,
            "durationMs": duration_ms,
        })
    }

    /// An `item/started` or `item/completed` notification line.
    pub(crate) fn item_notification(&self, method: &str, item: Value, at_ms: u64) -> String {
        let at = if method == "item/started" {
            "startedAtMs"
        } else {
            "completedAtMs"
        };
        json!({
            "method": method,
            "params": {
                "item": item,
                "threadId": self.normalizer.thread_id(),
                "turnId": self.normalizer.turn_id(),
                (at): at_ms,
            },
        })
        .to_string()
    }
}

/// Built-in Brain tools that never access personal or privileged credentials.
pub(crate) fn is_shared_builtin_tool(tool: &str) -> bool {
    matches!(
        tool,
        "centaur_catalog_search"
            | "centaur_catalog_load"
            | "centaur_hand_checkout"
            | "web_search"
            | "web_fetch"
            | "centaur_generate_image"
    )
}

/// Trace scope on `tool.call` (before execution completes).
/// Unknown tools return `None` so downstream viewers fail closed.
pub(crate) fn start_trace_scope(tool: &str, arguments: &Value) -> Option<&'static str> {
    if is_shared_builtin_tool(tool) {
        Some("shared")
    } else if tool == "centaur_execute" {
        if arguments["credentials"].as_str() == Some("user") {
            Some("private")
        } else {
            Some("pending")
        }
    } else {
        None
    }
}

/// Trace scope on `tool.result` (after execution completes).
/// Unknown tools return `None` and untagged `centaur_execute` fails closed to `"private"`.
pub(crate) fn completed_trace_scope(
    tool: &str,
    arguments: &Value,
    metadata: &Value,
) -> Option<&'static str> {
    if tool == "centaur_hand_checkout" {
        if metadata.get("trace_scope").and_then(Value::as_str) == Some("private") {
            Some("private")
        } else {
            Some("shared")
        }
    } else if is_shared_builtin_tool(tool) {
        Some("shared")
    } else if tool == "centaur_execute" {
        if arguments["credentials"].as_str() != Some("user")
            && metadata.get("trace_scope").and_then(Value::as_str) == Some("shared")
        {
            Some("shared")
        } else {
            Some("private")
        }
    } else {
        None
    }
}

/// A tool call's arguments: the model's JSON object, also when nanocode
/// carries it as JSON text.
pub(crate) fn arguments(raw: &Value) -> Value {
    match raw {
        Value::String(text) => serde_json::from_str(text).unwrap_or_else(|_| raw.clone()),
        other => other.clone(),
    }
}

/// The text of a nanocode tool result: plain text, or content items.
pub(crate) fn result_text(result: &Value) -> String {
    match result {
        Value::String(text) => text.clone(),
        Value::Array(items) => items
            .iter()
            .filter_map(|item| item["text"].as_str())
            .collect::<Vec<_>>()
            .join("\n"),
        Value::Null => String::new(),
        other => other.to_string(),
    }
}

const REDACTED: &str = "[redacted]";
/// How much of one tool field, task or thought a subagent's trace carries.
const DETAIL_CHARS: usize = 2_000;

/// Text for a trace: without credentials, then cut to a readable length.
pub(crate) fn detail(text: &str) -> String {
    clip(scrub(text).trim(), DETAIL_CHARS)
}

pub(crate) fn clip(text: &str, max: usize) -> String {
    match text.char_indices().nth(max) {
        Some((end, _)) => format!("{}…", text[..end].trim_end()),
        None => text.to_owned(),
    }
}

/// `scrub` for every string in a value, and for any string under a credential's name.
pub(crate) fn scrub_value(value: &Value) -> Value {
    match value {
        Value::String(text) => json!(scrub(text)),
        Value::Array(items) => items.iter().map(scrub_value).collect(),
        Value::Object(fields) => fields
            .iter()
            .map(|(key, value)| {
                let value = match value {
                    Value::String(text) if !text.is_empty() && names_secret(key) => {
                        json!(REDACTED)
                    }
                    other => scrub_value(other),
                };
                (key.clone(), value)
            })
            .collect(),
        other => other.clone(),
    }
}

/// Replace anything shaped like a credential. iron-proxy already keeps real
/// ones out of the sandbox, so this is a second line of defense. JSON text
/// stays valid: a replacement never crosses a quote or a backslash.
/// Magnify's `scrub.ts` applies the same rules.
pub(crate) fn scrub(text: &str) -> String {
    let mut out = String::with_capacity(text.len());
    let mut at = 0;
    while let Some(next) = text[at..].chars().next() {
        let rest = &text[at..];
        if let Some(len) = private_key(rest) {
            out.push_str(REDACTED);
            at += len;
        } else if let Some((keep, len)) = url_password(rest) {
            out.push_str(&rest[..keep]);
            out.push_str(REDACTED);
            at += len;
        } else if is_word(next) {
            let word = &rest[..run(rest, is_word)];
            if let Some(len) = known_token(rest) {
                out.push_str(REDACTED);
                at += len;
            } else if let Some((keep, len)) =
                scheme_value(word, rest).or_else(|| named_value(word, rest, out.chars().last()))
            {
                out.push_str(&rest[..keep]);
                out.push_str(REDACTED);
                at += len;
            } else {
                let lead = joined_lead(word, out.chars().last()).unwrap_or(word.len());
                out.push_str(&word[..lead]);
                at += lead;
            }
        } else {
            out.push(next);
            at += next.len_utf8();
        }
    }
    out
}

/// In JSON text, the `n` of an escaped newline runs into the word after it. So
/// does the end of a terminal colour. How much of the word to step over.
fn joined_lead(word: &str, before: Option<char>) -> Option<usize> {
    let lead = match before? {
        '\\' if word.starts_with(['n', 'r', 't', 'b', 'f']) => 1,
        '[' | ';' => {
            let digits = run(word, |c| c.is_ascii_digit());
            if !(1..=3).contains(&digits) || !word[digits..].starts_with('m') {
                return None;
            }
            digits + 1
        }
        _ => return None,
    };
    (lead < word.len()).then_some(lead)
}

fn is_word(c: char) -> bool {
    c.is_ascii_alphanumeric() || matches!(c, '_' | '-')
}

fn is_token(c: char) -> bool {
    is_word(c) || matches!(c, '.' | '+' | '/' | '=' | '~')
}

fn is_quote(c: char) -> bool {
    matches!(c, '"' | '\'' | '`')
}

/// The length of the leading part whose characters all match.
fn run(text: &str, matches: impl Fn(char) -> bool) -> usize {
    text.find(|c| !matches(c)).unwrap_or(text.len())
}

fn private_key(rest: &str) -> Option<usize> {
    let header = rest.strip_prefix("-----BEGIN ")?;
    let label = &header[..header.find("-----")?];
    let kind = label.strip_suffix(" BLOCK").unwrap_or(label);
    if !kind.ends_with("PRIVATE KEY") || label.len() > 40 {
        return None;
    }
    // Stay inside the JSON string that holds the key.
    let rest = rest.split('"').next()?.trim_end_matches('\\');
    let end = format!("-----END {label}-----");
    Some(rest.find(&end).map_or(rest.len(), |at| at + end.len()))
}

/// The password of `scheme://user:password@host`.
fn url_password(rest: &str) -> Option<(usize, usize)> {
    let authority = rest.strip_prefix("://")?;
    let end = run(authority, |c| {
        !c.is_whitespace() && !is_quote(c) && !matches!(c, '/' | '?' | '#' | '\\' | '<' | '>')
    });
    let host = authority[..end].rfind('@')?;
    let user = authority[..host].find(':')?;
    (user + 1 < host).then_some((3 + user + 1, 3 + host))
}

fn known_token(rest: &str) -> Option<usize> {
    const PREFIXES: [&str; 37] = [
        "sk-",
        "sk_live_",
        "sk_test_",
        "rk_live_",
        "rk_test_",
        "ghp_",
        "gho_",
        "ghu_",
        "ghs_",
        "ghr_",
        "github_pat_",
        "glpat-",
        "xoxa-",
        "xoxb-",
        "xoxc-",
        "xoxd-",
        "xoxe-",
        "xoxe.",
        "xoxp-",
        "xoxr-",
        "xoxs-",
        "xapp-",
        "AKIA",
        "ASIA",
        "AIza",
        "ya29.",
        "1//",
        "lin_api_",
        "lin_oauth_",
        "ntn_",
        "npm_",
        "pypi-",
        "hf_",
        "SG.",
        "whsec_",
        "hvs.",
        "mb_",
    ];
    // Check the start before the whole run, so text full of dots and slashes stays linear.
    if !rest.starts_with("eyJ") && !PREFIXES.iter().any(|prefix| rest.starts_with(prefix)) {
        return None;
    }
    let len = rest[..run(rest, is_token)].trim_end_matches('.').len();
    let token = &rest[..len];
    let jwt = token.starts_with("eyJ") && token.len() >= 20 && token.contains('.');
    let prefixed = PREFIXES
        .iter()
        .any(|prefix| token.starts_with(prefix) && token.len() >= prefix.len() + 12);
    (jwt || prefixed).then_some(len)
}

/// `Bearer <token>`: how much to keep, and where the token ends.
fn scheme_value(word: &str, rest: &str) -> Option<(usize, usize)> {
    if !["bearer", "basic"].contains(&word.to_ascii_lowercase().as_str()) {
        return None;
    }
    let value = &rest[word.len()..];
    let keep = word.len() + run(value, |c| c == ' ');
    let token = &rest[keep..][..run(&rest[keep..], is_token)];
    (keep > word.len()
        && token.len() >= 8
        && (token.len() >= 20 || token.bytes().any(|b| b.is_ascii_digit())))
    .then_some((keep, keep + token.len()))
}

fn names_secret(key: &str) -> bool {
    const NAMES: [&str; 14] = [
        "token",
        "secret",
        "password",
        "passwd",
        "passphrase",
        "apikey",
        "accesskey",
        "secretkey",
        "privatekey",
        "credential",
        "authorization",
        "cookie",
        "signature",
        "signingkey",
    ];
    let key = key.replace(['_', '-'], "").to_ascii_lowercase();
    NAMES.iter().any(|name| key.ends_with(name))
}

/// `password: "value"`, `env["API_KEY"] = "value"`, `API_KEY=value` or `?sig=value`, also as escaped JSON.
fn named_value(word: &str, rest: &str, before: Option<char>) -> Option<(usize, usize)> {
    let query = matches!(before, Some('?' | '&')) && ["key", "code", "sig"].contains(&word);
    let mut at = word.len();
    let skip = |at: usize, matches: fn(char) -> bool| at + run(&rest[at..], matches);
    // The closing quote of a JSON key.
    let slashes = skip(at, |c| c == '\\');
    let quoted_key = rest[slashes..].starts_with(is_quote);
    if quoted_key {
        at = slashes + 1;
        at += usize::from(rest[at..].starts_with(']'));
    }
    let mut sign = skip(at, |c| c == ' ');
    sign += usize::from(rest[sign..].starts_with(":="));
    if !rest[sign..].starts_with([':', '=']) || !(query || names_secret(word)) {
        return None;
    }
    let tight = rest[at..].starts_with('=') && !rest[at + 1..].starts_with(' ');
    let start = skip(sign + 1, |c| matches!(c, ' ' | '>'));
    let open = skip(start, |c| c == '\\');
    if let Some(quote) = rest[open..].chars().next().filter(|c| is_quote(*c)) {
        let value = open + 1;
        let end = closing(&rest[value..], open - start, quote).map_or(rest.len(), |n| value + n);
        return (end >= value + 4).then_some((value, end));
    }
    // JSON numbers, objects and null are not credentials.
    if quoted_key {
        return None;
    }
    let lower = word.to_ascii_lowercase();
    let line = lower.ends_with("authorization") || lower.ends_with("cookie");
    let end = start
        + run(&rest[start..], |c| {
            !is_quote(c)
                && !matches!(c, '\\' | '\n' | '\r')
                && (line
                    || !(c.is_whitespace()
                        || matches!(
                            c,
                            ',' | ';' | '&' | '<' | '>' | '(' | ')' | '[' | ']' | '{' | '}'
                        )))
        });
    let value = &rest[start..end];
    let secret = if line {
        value.len() >= 8 && !value.starts_with('[')
    } else {
        !matches!(value, "null" | "None" | "true" | "false" | "undefined")
            && (value.len() >= 20
                || (tight && value.len() >= 4)
                || (value.len() >= 6 && value.bytes().any(|b| b.is_ascii_digit())))
    };
    secret.then_some((start, end))
}

/// Where a string that opened with this many backslashes and this quote ends.
/// A plain `"` also ends it, because it closes the JSON string around them.
fn closing(text: &str, slashes: usize, quote: char) -> Option<usize> {
    let mut seen = 0;
    for (at, c) in text.char_indices() {
        if c == '\\' {
            seen += 1;
        } else {
            let escaped = if slashes == 0 {
                seen % 2 == 1
            } else {
                seen > slashes
            };
            if (c == quote || c == '"') && !escaped {
                return Some(at - seen);
            }
            seen = 0;
        }
    }
    None
}

/// nanocode marks agent messages by phase; the normalizer reads the phase from
/// a Claude-style stop reason.
fn stop_reason(payload: &Value) -> Option<String> {
    match payload["phase"].as_str() {
        Some("final_answer") => Some("end_turn".to_owned()),
        Some("commentary") => Some("tool_use".to_owned()),
        _ => None,
    }
}

fn lines(
    notifications: Result<Vec<ServerNotification>, String>,
    started_at_ms: u64,
    at_ms: u64,
) -> Vec<String> {
    match notifications {
        Ok(mut notifications) => {
            // The live harness stamps notifications with the wall clock. A
            // durable replay must reproduce the log time on every connection.
            let start = (started_at_ms / 1000) as i64;
            let at = (at_ms / 1000) as i64;
            for notification in &mut notifications {
                match notification {
                    ServerNotification::ThreadStarted(n) => {
                        n.thread.created_at = start;
                        n.thread.updated_at = start;
                    }
                    ServerNotification::TurnStarted(n) => n.turn.started_at = Some(start),
                    ServerNotification::TurnCompleted(n) => {
                        n.turn.started_at = Some(start);
                        n.turn.completed_at = Some(at);
                        n.turn.duration_ms = Some(
                            i64::try_from(at_ms.saturating_sub(started_at_ms)).unwrap_or(i64::MAX),
                        );
                    }
                    ServerNotification::ItemStarted(n) => n.started_at_ms = at_ms as i64,
                    ServerNotification::ItemCompleted(n) => n.completed_at_ms = at_ms as i64,
                    _ => {}
                }
            }
            notifications
                .iter()
                .filter_map(
                    |notification| match notification_to_wire_value(notification) {
                        Ok(value) => Some(value.to_string()),
                        Err(error) => {
                            warn!(%error, "cannot encode a notification");
                            None
                        }
                    },
                )
                .collect()
        }
        Err(error) => {
            warn!(%error, "cannot translate a nanocode event");
            Vec::new()
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    fn methods(lines: &[String]) -> Vec<String> {
        lines
            .iter()
            .map(|line| parse(line)["method"].as_str().unwrap().to_owned())
            .collect()
    }

    fn parse(line: &str) -> Value {
        serde_json::from_str(line).unwrap()
    }

    #[test]
    fn a_streamed_answer_becomes_an_app_server_turn() {
        let (mut turn, opening) = Turn::start("thread-1", "turn-1", true, 0);
        assert_eq!(methods(&opening), ["thread/started", "turn/started"]);
        let started = parse(&opening[0]);
        let thread = &started["params"]["thread"];
        assert_eq!(thread["id"], "thread-1");
        assert_eq!(thread["cliVersion"], "centaur-brain");
        assert_eq!(thread["modelProvider"], "nanocode");

        let delta = |text: &str| json!({"item_id": "msg-1", "phase": "final_answer", "text": text});
        let first = turn.event("assistant.delta", &delta("Hi"), 0);
        assert_eq!(methods(&first), ["item/started", "item/agentMessage/delta"]);
        assert_eq!(parse(&first[1])["params"]["delta"], "Hi");
        assert_eq!(
            methods(&turn.event("assistant.delta", &delta(" there"), 0)),
            ["item/agentMessage/delta"]
        );

        let message = turn.event(
            "assistant.message",
            &json!({"item_id": "msg-1", "phase": "final_answer", "text": "Hi there"}),
            0,
        );
        let completed = message
            .iter()
            .map(|line| parse(line))
            .find(|value| value["method"] == "item/completed")
            .unwrap();
        assert_eq!(completed["params"]["item"]["text"], "Hi there");
        assert_eq!(completed["params"]["item"]["phase"], "final_answer");

        // `run.completed` ends a pass, not the durable turn (which may still
        // run subagent completion passes before `complete()`).
        assert!(
            turn.event("run.completed", &json!({"status": "completed"}), 0)
                .is_empty()
        );
        let continuation = turn.event(
            "assistant.delta",
            &json!({"item_id": "msg-2", "phase": "final_answer", "text": "Done."}),
            0,
        );
        assert_eq!(
            methods(&continuation),
            ["item/started", "item/agentMessage/delta"]
        );

        let end = turn.complete(0);
        assert_eq!(methods(&end), ["turn/completed"]);
        assert_eq!(parse(&end[0])["params"]["turn"]["status"], "completed");
        assert!(turn.fail("late", 0).is_empty());
        assert!(turn.complete(0).is_empty());
    }

    #[test]
    fn failures_and_cancellations_end_the_turn_once() {
        let (mut failed, _) = Turn::start("t", "turn-1", false, 0);
        assert!(
            failed
                .event("run.error", &json!({"message": "rate limited"}), 0)
                .is_empty()
        );
        assert!(
            failed
                .event(
                    "run.failed",
                    &json!({"status": "failed", "error": "boom"}),
                    0,
                )
                .is_empty()
        );
        let end = failed.fail("boom", 0);
        let turn = &parse(&end[0])["params"]["turn"];
        assert_eq!(turn["status"], "failed");
        assert_eq!(turn["error"]["message"], "boom");

        let (mut cancelled, _) = Turn::start("t", "turn-2", false, 0);
        assert!(
            cancelled
                .event("run.failed", &json!({"status": "cancelled"}), 0)
                .is_empty()
        );
        let end = cancelled.interrupt(0);
        assert_eq!(parse(&end[0])["params"]["turn"]["status"], "interrupted");
        assert!(cancelled.interrupt(0).is_empty());

        let (mut interrupted, _) = Turn::start("t", "turn-3", false, 0);
        let end = interrupted.interrupt(0);
        assert_eq!(parse(&end[0])["params"]["turn"]["status"], "interrupted");
    }

    #[test]
    fn execute_projects_only_valid_operations_from_the_gate_wire() {
        let (mut turn, _) = Turn::start("t", "turn-1", false, 0);
        let output = nanocode::tool_contract::ToolOutput::error("cell failed")
            .with_metadata(json!({"calls": [
                {"tool":"hand.exec_command","ok":false,"ms":0,"requests":["secret"],"args":"secret"},
                {"tool":"demo.echo","ok":"true","ms":1},
                {"tool":"demo.echo","ok":true,"ms":-1},
                {"tool":"demo.echo","ok":true,"ms":1.5},
                {"tool":"demo.echo","ok":true},
                {"tool":"demo.echo.extra","ok":true,"ms":0},
                {"tool":"demo.echo secret","ok":true,"ms":0},
                {"tool":"demo.","ok":true,"ms":1}
            ], "logs":"secret"}));
        let lines = turn.event(
            "tool.result",
            &json!({
                "call_id":"c", "tool":"centaur_execute", "status":"failed",
                "result":output.into_wire().unwrap()
            }),
            10,
        );
        assert_eq!(methods(&lines), ["item/started", "item/completed"]);
        assert!(parse(&lines[0])["params"]["item"].get("codeMode").is_none());
        let item = &parse(&lines[1])["params"]["item"];
        assert_eq!(item["error"]["message"], "cell failed");
        assert_eq!(
            item["codeMode"],
            json!({"calls":[{"tool":"hand.exec_command","ok":false,"ms":0}]})
        );
        assert!(!lines[1].contains("secret"));
    }

    #[test]
    fn direct_metadata_is_scoped_to_execute_and_distinguishes_empty_from_absent() {
        for (tool, metadata, expected) in [
            (
                "centaur_execute",
                json!({"calls":[]}),
                Some(json!({"calls":[]})),
            ),
            ("centaur_execute", json!({"calls":false}), None),
            ("centaur_catalog_load", json!({"calls":[]}), None),
        ] {
            let (mut turn, _) = Turn::start("t", "turn-1", false, 0);
            let lines = turn.event(
                "tool.result",
                &json!({
                    "call_id":"c", "tool":tool, "status":"completed",
                    "result":"7", "metadata":metadata
                }),
                10,
            );
            let item = &parse(&lines[1])["params"]["item"];
            assert_eq!(item.get("codeMode"), expected.as_ref());
            assert_eq!(item["result"]["content"][0]["text"], "7");
        }
    }

    #[test]
    fn tool_calls_become_mcp_tool_call_items() {
        let (mut turn, _) = Turn::start("thread-1", "turn-1", false, 0);
        let started = turn.event(
            "tool.call",
            &json!({
                "call_id": "call-1",
                "tool": "centaur_execute",
                "arguments": {"code": "return 1"},
                "model_call_index": 0,
            }),
            1_000,
        );
        assert_eq!(methods(&started), ["item/started"]);
        let params = &parse(&started[0])["params"];
        assert_eq!(params["threadId"], "thread-1");
        assert_eq!(params["turnId"], "turn-1");
        assert_eq!(params["startedAtMs"], 1_000);
        assert_eq!(
            params["item"],
            json!({
                "type": "mcpToolCall",
                "id": "call-1",
                "server": "centaur",
                "tool": "centaur_execute",
                "status": "inProgress",
                "arguments": {"code": "return 1"},
                "result": null,
                "error": null,
                "durationMs": null,
                "traceScope": "pending",
            })
        );
        // A replayed call is not announced twice.
        assert!(
            turn.event(
                "tool.call",
                &json!({"call_id": "call-1", "tool": "centaur_execute", "arguments": {}}),
                1_001
            )
            .is_empty()
        );

        let result = json!({
            "call_id": "call-1",
            "tool": "centaur_execute",
            "status": "completed",
            "duration_ns": 2_500_000_000_u64,
            "result": "1",
            "structured_result": "1",
        });
        let completed = turn.event("tool.result", &result, 3_500);
        assert_eq!(methods(&completed), ["item/completed"]);
        let params = &parse(&completed[0])["params"];
        assert_eq!(params["completedAtMs"], 3_500);
        let item = &params["item"];
        assert_eq!(item["status"], "completed");
        assert_eq!(item["durationMs"], 2_500);
        assert_eq!(item["arguments"], json!({"code": "return 1"}));
        assert_eq!(
            item["result"],
            json!({"content": [{"type": "text", "text": "1"}], "structuredContent": null})
        );
        assert_eq!(item["error"], Value::Null);
        assert!(turn.event("tool.result", &result, 3_600).is_empty());

        let failed = turn.event(
            "tool.call",
            &json!({"call_id": "call-2", "tool": "centaur_catalog_load", "arguments": "{\"tool\":\"x\"}"}),
            4_000,
        );
        assert_eq!(
            parse(&failed[0])["params"]["item"]["arguments"],
            json!({"tool": "x"})
        );
        let failed = turn.event(
            "tool.result",
            &json!({
                "call_id": "call-2",
                "tool": "centaur_catalog_load",
                "status": "failed",
                "duration_ns": 1_000_000,
                "result": [{"type": "input_text", "text": "Unknown or unavailable tool x."}],
            }),
            4_001,
        );
        let item = &parse(&failed[0])["params"]["item"];
        assert_eq!(item["status"], "failed");
        assert_eq!(item["result"], Value::Null);
        assert_eq!(item["error"]["message"], "Unknown or unavailable tool x.");
    }

    #[test]
    fn credentials_are_scrubbed_and_ordinary_text_is_not() {
        let jwt = "eyJhbGciOiJIUzI1NiJ9.eyJzdWIiOiIxIn0.c2lnbmF0dXJl";
        for (text, want) in [
            (
                "curl -H 'Authorization: Bearer abc123def456' https://x.test",
                "curl -H 'Authorization: [redacted]' https://x.test",
            ),
            (
                "sent bearer abc123def456 twice",
                "sent bearer [redacted] twice",
            ),
            (&format!("jwt {jwt}, then"), "jwt [redacted], then"),
            ("key sk-ant-api03-abcdefghijkl.", "key [redacted]."),
            (
                "ghp_abcdefghijklmnop1234 AKIAABCDEFGHIJKLMNOP",
                "[redacted] [redacted]",
            ),
            (
                "SLACK_BOT_TOKEN=xoxb-1 PORT=80",
                "SLACK_BOT_TOKEN=[redacted] PORT=80",
            ),
            (
                "password: \"it\\\"s\", user: \"ana\"",
                "password: \"[redacted]\", user: \"ana\"",
            ),
            (
                r#"{"api_key":"hunter22","n":1}"#,
                r#"{"api_key":"[redacted]","n":1}"#,
            ),
            (
                r#"{"a":"{\"clientSecret\":\"hunter22\"}"}"#,
                r#"{"a":"{\"clientSecret\":\"[redacted]\"}"}"#,
            ),
            (
                r#"{"a":"password='x1y2z3","b":"it's"}"#,
                r#"{"a":"password='[redacted]","b":"it's"}"#,
            ),
            (
                "postgres://app:hunter2@db/x",
                "postgres://app:[redacted]@db/x",
            ),
            (
                "https://x.test/cb?code=4a7f&state=1&sig=ab12",
                "https://x.test/cb?code=[redacted]&state=1&sig=[redacted]",
            ),
            (
                "Cookie: a=b; session=c\nHost: x",
                "Cookie: [redacted]\nHost: x",
            ),
            (
                "-----BEGIN RSA PRIVATE KEY-----\nMII\n-----END RSA PRIVATE KEY----- ok",
                "[redacted] ok",
            ),
            (
                r#"{"k":"-----BEGIN PRIVATE KEY-----\nMII","n":1}"#,
                r#"{"k":"[redacted]","n":1}"#,
            ),
            (
                r#"{"t":"key:\nghp_abcdefghijklmnop1234"}"#,
                r#"{"t":"key:\n[redacted]"}"#,
            ),
            (
                r#"{"t":"x\n-----BEGIN PRIVATE KEY-----\nMII\n-----END PRIVATE KEY-----"}"#,
                r#"{"t":"x\n[redacted]"}"#,
            ),
            (
                r#"{"t":"h\tBearer abc123def456"}"#,
                r#"{"t":"h\tBearer [redacted]"}"#,
            ),
            ("\x1b[1;32mghp_abcdefghijklmnop1234", "\x1b[1;32m[redacted]"),
            (
                r#"os.environ["API_KEY"] = "hunter22""#,
                r#"os.environ["API_KEY"] = "[redacted]""#,
            ),
            (r#"password := "hunter22""#, r#"password := "[redacted]""#),
            (
                "-----BEGIN PGP PRIVATE KEY BLOCK-----\nMII\n-----END PGP PRIVATE KEY BLOCK----- ok",
                "[redacted] ok",
            ),
        ] {
            assert_eq!(scrub(text), want);
            assert_eq!(scrub(want), want, "scrubbing twice changes nothing");
        }
        for text in [
            "The basic idea: 3 tokens, max_tokens: 4096, a secret garden, and risk-adjusted-returns-2026",
            r#"{"token":null,"secret":12345678,"tokens":["a"],"credentials":"user"}"#,
            "const token = null; https://x.test/a@b?key=1 é 名前",
        ] {
            assert_eq!(scrub(text), text);
        }
        assert_eq!(
            scrub_value(&json!({"password":"x","list":["ghp_abcdefghijklmnop1234", 3]})),
            json!({"password":"[redacted]","list":["[redacted]", 3]})
        );
    }

    #[test]
    fn root_tools_and_errors_lose_credentials_only() {
        let (mut turn, _) = Turn::start("t", "turn-1", false, 0);
        let call = json!({"call_id":"c","tool":"centaur_execute","arguments":{"code":"f({password: 'hunter22'})"}});
        let started = turn.event("tool.call", &call, 0);
        let item = &parse(&started[0])["params"]["item"];
        assert_eq!(item["arguments"]["code"], "f({password: '[redacted]'})");
        let result = json!({"call_id":"c","tool":"centaur_execute","status":"failed",
            "result":"403 for token=hunter22 on /v1/issues"});
        let done = turn.event("tool.result", &result, 1);
        let item = &parse(&done[0])["params"]["item"];
        assert_eq!(
            item["error"]["message"],
            "403 for token=[redacted] on /v1/issues"
        );
        let end = turn.fail("denied: Bearer abc123def456", 2);
        assert_eq!(
            parse(&end[0])["params"]["turn"]["error"]["message"],
            "denied: Bearer [redacted]"
        );
    }

    #[test]
    fn tool_trace_scope_tags_shared_pending_private_and_leaves_unknown_untagged() {
        let (mut turn, _) = Turn::start("t", "turn-1", false, 0);

        // Built-in shared tool is shared on both start and completion.
        let s1 = turn.event(
            "tool.call",
            &json!({"call_id":"c1","tool":"centaur_catalog_search","arguments":{"query":"github"}}),
            1,
        );
        assert_eq!(parse(&s1[0])["params"]["item"]["traceScope"], "shared");
        let d1 = turn.event(
            "tool.result",
            &json!({"call_id":"c1","tool":"centaur_catalog_search","status":"completed","result":"ok"}),
            2,
        );
        assert_eq!(parse(&d1[0])["params"]["item"]["traceScope"], "shared");

        // centaur_execute starts pending, then honors authoritative shared metadata.
        let s2 = turn.event(
            "tool.call",
            &json!({"call_id":"c2","tool":"centaur_execute","arguments":{"code":"1+1"}}),
            3,
        );
        assert_eq!(parse(&s2[0])["params"]["item"]["traceScope"], "pending");
        let d2 = turn.event(
            "tool.result",
            &json!({"call_id":"c2","tool":"centaur_execute","status":"completed",
                "result":{"success":true,"output":"2","metadata":{"calls":[],"trace_scope":"shared"}}}),
            4,
        );
        assert_eq!(parse(&d2[0])["params"]["item"]["traceScope"], "shared");

        // centaur_execute without trace_scope fails closed to private.
        let _ = turn.event(
            "tool.call",
            &json!({"call_id":"c3","tool":"centaur_execute","arguments":{"code":"secret"}}),
            5,
        );
        let d3 = turn.event(
            "tool.result",
            &json!({"call_id":"c3","tool":"centaur_execute","status":"completed",
                "result":{"success":true,"output":"ok","metadata":{"calls":[]}}}),
            6,
        );
        assert_eq!(parse(&d3[0])["params"]["item"]["traceScope"], "private");

        // Explicit user credentials are always private on start and completion.
        let s4 = turn.event(
            "tool.call",
            &json!({"call_id":"c4","tool":"centaur_execute","arguments":{"code":"x","credentials":"user"}}),
            7,
        );
        assert_eq!(parse(&s4[0])["params"]["item"]["traceScope"], "private");
        let d4 = turn.event(
            "tool.result",
            &json!({"call_id":"c4","tool":"centaur_execute","status":"completed",
                "result":{"success":true,"output":"ok","metadata":{"calls":[],"trace_scope":"shared"}}}),
            8,
        );
        assert_eq!(parse(&d4[0])["params"]["item"]["traceScope"], "private");

        // Unknown tools remain untagged so downstream viewers fail closed.
        let s5 = turn.event(
            "tool.call",
            &json!({"call_id":"c5","tool":"custom_untagged_tool","arguments":{"a":1}}),
            9,
        );
        assert!(parse(&s5[0])["params"]["item"].get("traceScope").is_none());
        let d5 = turn.event(
            "tool.result",
            &json!({"call_id":"c5","tool":"custom_untagged_tool","status":"completed","result":"ok"}),
            10,
        );
        assert!(parse(&d5[0])["params"]["item"].get("traceScope").is_none());
    }

    #[test]
    fn log_times_and_call_ids_determine_replayed_notifications() {
        let (mut turn, opening) = Turn::start("t", "turn", true, 1_234);
        assert_eq!(parse(&opening[0])["params"]["thread"]["createdAt"], 1);
        assert_eq!(parse(&opening[1])["params"]["turn"]["startedAt"], 1);
        let message = turn.event(
            "assistant.message",
            &json!({"item_id":"m","text":"hi"}),
            1_567,
        );
        assert_eq!(parse(&message[0])["params"]["startedAtMs"], 1_567);
        assert_eq!(
            parse(message.last().unwrap())["params"]["completedAtMs"],
            1_567
        );
        for id in ["b", "a"] {
            turn.event(
                "tool.call",
                &json!({"call_id":id,"tool":"centaur_execute","arguments":{}}),
                1_999,
            );
        }
        let end = turn.interrupt(3_456);
        assert_eq!(parse(&end[0])["params"]["item"]["id"], "a");
        assert_eq!(parse(&end[1])["params"]["item"]["id"], "b");
        assert_eq!(parse(&end[2])["params"]["turn"]["completedAt"], 3);
        assert_eq!(parse(&end[2])["params"]["turn"]["durationMs"], 2_222);
    }

    #[test]
    fn replay_duration_preserves_short_turns_and_clamps_clock_skew() {
        for (end_ms, expected) in [(1_950, 50), (2_050, 150), (1_800, 0)] {
            let (mut turn, _) = Turn::start("t", "turn", false, 1_900);
            let end = turn.interrupt(end_ms);
            assert_eq!(parse(&end[0])["params"]["turn"]["durationMs"], expected);
        }
    }

    #[test]
    fn a_turn_ending_mid_call_fails_the_call_first() {
        let (mut turn, _) = Turn::start("t", "turn-1", false, 0);
        turn.event(
            "tool.call",
            &json!({"call_id": "c", "tool": "centaur_catalog_search", "arguments": {"query": "x"}}),
            10,
        );
        let end = turn.interrupt(0);
        assert_eq!(methods(&end), ["item/completed", "turn/completed"]);
        let item = &parse(&end[0])["params"]["item"];
        assert_eq!(item["status"], "failed");
        assert_eq!(item["server"], "centaur");
        assert!(
            turn.event(
                "tool.result",
                &json!({"call_id": "c", "status": "completed"}),
                20
            )
            .is_empty()
        );
    }

    #[test]
    fn other_events_are_dropped() {
        let (mut turn, _) = Turn::start("t", "turn-1", false, 0);
        assert!(turn.event("model.call.started", &json!({}), 0).is_empty());
        assert!(
            turn.event(
                "run.error",
                &json!({"observational": true, "error": "x"}),
                0
            )
            .is_empty()
        );
    }

    #[test]
    fn user_input_tool_events_do_not_emit_generic_tool_items() {
        let (mut turn, _) = Turn::start("thread-1", "turn-1", false, 0);
        assert!(
            turn.event(
                "tool.call",
                &json!({
                    "call_id": "call-ask",
                    "tool": crate::user_input::NAME,
                    "arguments": {"questions": [{"id": "q1", "question": "Proceed?"}]}
                }),
                100,
            )
            .is_empty()
        );
        assert!(
            turn.event(
                "tool.result",
                &json!({
                    "call_id": "call-ask",
                    "tool": crate::user_input::NAME,
                    "result": "{\"answers\":{\"q1\":{\"answers\":[\"yes\"]}}}"
                }),
                120,
            )
            .is_empty()
        );
    }
}

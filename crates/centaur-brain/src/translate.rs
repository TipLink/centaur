//! Translates nanocode agent events into the Codex app-server notifications
//! every Centaur harness speaks, through harness-server's turn normalizer.
//! Tool calls become Codex `mcpToolCall` items, which the normalizer does not
//! model, so this writes them in the app-server wire shape itself.

use std::collections::{HashMap, HashSet};

use harness_server::{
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

/// Subagent coordination tools; their payloads carry delegated prompts and results.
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
            // Coordination calls contain delegated prompts and private child results.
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
        self.finish(at_ms, Ok(Some(error.to_owned())))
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
            let item = self.tool_item(
                &id,
                &call,
                "failed",
                Value::Null,
                json!({"message": "the turn ended before the tool call finished"}),
                None,
            );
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
            arguments: arguments(&payload["arguments"]),
            started_at_ms: at_ms,
        };
        let item = self.tool_item(id, &call, "inProgress", Value::Null, Value::Null, None);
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
        let text = result_text(body);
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

/// A tool call's arguments: the model's JSON object, also when nanocode
/// carries it as JSON text.
fn arguments(raw: &Value) -> Value {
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
        assert_eq!(parse(&opening[0])["params"]["thread"]["id"], "thread-1");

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

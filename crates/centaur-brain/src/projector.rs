//! Projects a nanocode session log into the session event stream Centaur
//! clients read: `session.execution_started`, `session.output.line` (Codex
//! app-server notifications), `session.first_token`, and one terminal event
//! per turn. The log is the only state, so any replica can serve any cursor.

use std::collections::{HashMap, HashSet};

use centaur_activity_summary::{SESSION_ACTIVITY_SUMMARY_EVENT, SESSION_PROGRESS_UPDATE_EVENT};
use centaur_session_core::user_input::{
    SESSION_USER_INPUT_REQUESTED_EVENT, SESSION_USER_INPUT_RESOLVED_EVENT,
};
use serde_json::{Value, json};

use crate::translate::Turn;

mod subagent;
use subagent::Subagent;

/// Events derived from one log entry share its seq; the low bits order them.
pub const EVENTS_PER_ENTRY: u64 = 64;

/// One event on the Centaur session stream.
#[derive(Clone, Debug, PartialEq)]
pub struct StreamEvent {
    pub id: u64,
    pub event_type: &'static str,
    /// The raw line for `session.output.line`; one-line JSON otherwise.
    pub data: String,
    pub execution_id: String,
    pub terminal: bool,
}

/// One entry of the nanocode session log, already expanded.
pub struct Entry<'a> {
    pub seq: u64,
    pub request_id: Option<&'a str>,
    pub created_at_ms: u64,
    pub body: &'a Value,
}

pub struct Projector {
    session_id: String,
    thread_key: String,
    thread_announced: bool,
    turns: HashMap<String, Running>,
    active_turn: Option<String>,
    subagent_turns: HashMap<u64, Subagent>,
    pending_steers: HashMap<String, Value>,
    /// Report each steer read once, with a note only for cross-client messages.
    pending_deliveries: HashMap<String, Option<Value>>,
    open_user_inputs: HashMap<String, Vec<String>>,
    resolved_user_inputs: HashSet<String>,
}

struct Running {
    turn: Turn,
    first_token: bool,
    pending_account_call: bool,
    open_agents: std::collections::BTreeMap<String, Value>,
    model: Option<String>,
    reasoning_effort: Option<String>,
}

#[derive(Clone, Copy, PartialEq, serde::Serialize, serde::Deserialize)]
#[serde(rename_all = "lowercase")]
pub(crate) enum RelayAction {
    Finish,
    Continue,
    Reset,
}

/// Weave and Swarm: displayable facts only. Never forward a model event, prompt,
/// provider error, private draft, thinking, or raw tool output here. An Auto
/// child adds scrubbed, bounded detail to its own steps in `subagent.rs`.
#[derive(serde::Serialize, serde::Deserialize)]
#[serde(tag = "kind", rename_all = "camelCase", deny_unknown_fields)]
pub(crate) enum DispatchStep {
    Started {
        sources: Vec<String>,
    },
    Call {
        model: Option<String>,
        effort: Option<String>,
    },
    Thinking,
    #[serde(rename_all = "camelCase")]
    CallEnd {
        ok: bool,
        duration_ms: Option<u64>,
        input_tokens: Option<u64>,
        output_tokens: Option<u64>,
        reasoning_tokens: Option<u64>,
    },
    Drafting,
    Retrying,
    Resumed,
    Received {
        #[serde(rename = "messageId")]
        message_id: Option<String>,
    },
    Update {
        text: String,
    },
    Selected {
        action: RelayAction,
        source: String,
        text: String,
    },
    Completed {
        text: Option<String>,
    },
    Failed,
    Cancelled,
}

impl DispatchStep {
    pub(crate) fn call(payload: &Value) -> Self {
        let model = match payload["model"].as_str() {
            Some("gpt-6.3-astra" | "gpt-6.2-astra") => Some("Astra"),
            Some("gpt-6-luna") => Some("Luna"),
            Some("gemini-4-carbon" | "gemini-4-carbon-high") => Some("Carbon"),
            Some("gemini-4-neon") => Some("Neon"),
            Some("gemini-4-hydrogen") => Some("Hydrogen"),
            Some("claude-opus-5-6") => Some("Opus"),
            Some("claude-fable-5-2") => Some("Fable"),
            Some("claude-sonnet-4-6") => Some("Sonnet"),
            _ => None,
        };
        let effort = payload["effort"].as_str().filter(|e| {
            matches!(
                *e,
                "minimal" | "low" | "medium" | "high" | "xhigh" | "ultra" | "persistent" | "max"
            )
        });
        Self::Call {
            model: model.map(str::to_owned),
            effort: effort.map(str::to_owned),
        }
    }

    pub(crate) fn call_end(payload: &Value, ok: bool) -> Self {
        let usage = &payload["usage"];
        Self::CallEnd {
            ok,
            duration_ms: payload["duration_ns"].as_u64().map(|ns| ns / 1_000_000),
            input_tokens: usage["input_tokens"].as_u64(),
            output_tokens: usage["output_tokens"].as_u64(),
            reasoning_tokens: usage["output_tokens_details"]["reasoning_tokens"].as_u64(),
        }
    }
}

impl Running {
    fn dispatch(&mut self, out: &mut Out, input: &Value, at_ms: u64) {
        let Some(id) = input["nodeId"].as_str() else {
            return;
        };
        let status = match input["state"].as_str() {
            Some("running") => "inProgress",
            Some("completed") => "completed",
            Some("cancelled" | "failed") => "failed",
            _ => return,
        };
        let mut previous = self.open_agents.remove(id).unwrap_or(Value::Null);
        let mut trace = match previous.get_mut("trace").map(Value::take) {
            Some(Value::Array(trace)) => trace,
            _ => Vec::new(),
        };
        let step = serde_json::from_value::<DispatchStep>(input["step"].clone())
            .ok()
            .or_else(|| match input["state"].as_str() {
                Some("cancelled") => Some(DispatchStep::Cancelled),
                Some("failed") => Some(DispatchStep::Failed),
                _ => None,
            });
        let delta = step.map(|step| {
            let mut item = json!(step);
            item["atMs"] = json!(at_ms);
            item["sequence"] = json!(out.next_id());
            item
        });
        // Finalizing a cancelled turn also goes through here, with its last public snapshot.
        let progress = if input["activity"].is_object() {
            &input["activity"]
        } else {
            input
        };
        let started = previous["activity"]["startedAtMs"]
            .as_u64()
            .or_else(|| progress["startedAtMs"].as_u64())
            .unwrap_or(at_ms);
        let mut agent = json!({
            "nodeId":id,"parentId":input["parentId"],"mode":input["mode"],
            "label":input["label"],"role":input["role"],"state":input["state"],
            "canSteer":input["state"]=="running" && input["canSteer"]==true,
            "activity": {
                "startedAtMs": started, "updatedAtMs": at_ms,
                "inputs": progress["inputs"].as_u64().unwrap_or(0),
                "calls": progress["calls"].as_u64().unwrap_or(0),
                "received": progress["received"].as_u64().unwrap_or(0),
                "drafting": progress["drafting"]==true, "retrying": progress["retrying"]==true,
            },
        });
        // In flight, serialize only this entry's additions. Move the accumulated
        // trace back into the projector until we send the terminal snapshot.
        if status == "inProgress" {
            let mut saved = agent.clone();
            trace.extend(delta.iter().cloned());
            saved["trace"] = Value::Array(trace);
            self.open_agents.insert(id.to_owned(), saved);
            agent["trace"] = Value::Array(delta.into_iter().collect());
        } else {
            trace.extend(delta);
            agent["trace"] = Value::Array(trace);
        }
        self.agent_item(out, id, status, agent, at_ms);
    }

    fn agent_item(&self, out: &mut Out, id: &str, status: &str, agent: Value, at_ms: u64) {
        let open = status == "inProgress";
        let item = json!({
            "type":"dynamicToolCall","namespace":"brain","tool":"Subagent",
            "id":format!("subagent-{id}"), "status":status,"agent":agent,"traceDelta":open,
            "arguments":{},"contentItems":null,"success":(!open).then_some(status=="completed"),
        });
        out.lines(vec![self.turn.item_notification(
            if open {
                "item/started"
            } else {
                "item/completed"
            },
            item,
            at_ms,
        )]);
    }

    fn add_settings(&self, payload: &mut Value) {
        if let Some(model) = &self.model {
            payload["model"] = json!(model);
        }
        if let Some(effort) = &self.reasoning_effort {
            payload["reasoning_effort"] = json!(effort);
        }
    }
}

impl Projector {
    pub fn new(session_id: &str, thread_key: &str) -> Self {
        Self {
            session_id: session_id.to_owned(),
            thread_key: thread_key.to_owned(),
            thread_announced: false,
            turns: HashMap::new(),
            active_turn: None,
            subagent_turns: HashMap::new(),
            pending_steers: HashMap::new(),
            pending_deliveries: HashMap::new(),
            open_user_inputs: HashMap::new(),
            resolved_user_inputs: HashSet::new(),
        }
    }

    /// At a settled boundary children, steers and questions have closed.
    /// Question IDs are unique per request. Only the thread opening persists.
    pub fn resume(session_id: &str, thread_key: &str, thread_announced: bool) -> Self {
        Self {
            thread_announced,
            ..Self::new(session_id, thread_key)
        }
    }

    /// The stream events one log entry yields, in order.
    pub fn project(&mut self, entry: &Entry<'_>) -> Vec<StreamEvent> {
        if entry.body["source"] == "subagent" {
            return self.subagent(entry);
        }
        let Some(request_id) = entry
            .request_id
            .or_else(|| entry.body["request_id"].as_str())
        else {
            return Vec::new();
        };
        let mut out = Out::new(entry.seq, request_id);
        let kind = entry.body["type"].as_str();
        // The outcome marker and the lifecycle can arrive in either order.
        // Emit once, at the resolving entry's cursor, even across pages.
        if matches!(kind, Some("session.steer_outcome" | "running" | "result"))
            && let Some(mut message) = self.pending_steers.remove(request_id)
        {
            message["steered"] = json!(match kind {
                Some("session.steer_outcome") => entry.body["payload"]["steered"] == true,
                Some("result") =>
                    entry.body["status"] == "cancelled" && entry.body["steered"] == true,
                _ => false,
            });
            out.push("session.user_message", message.to_string(), false);
        }
        match kind {
            Some("session.user_message") => {
                // A queued turn has not started yet, and a folded steer never will.
                if let Some(mut payload) = entry.body["payload"].as_object().cloned() {
                    payload.insert("created_at_ms".into(), json!(entry.created_at_ms));
                    if entry.body["await_steer"] == true {
                        self.pending_steers
                            .insert(request_id.to_owned(), Value::Object(payload));
                        self.pending_deliveries.insert(
                            request_id.to_owned(),
                            entry.body.get("magnify_note").cloned(),
                        );
                    } else {
                        out.push(
                            "session.user_message",
                            Value::Object(payload).to_string(),
                            false,
                        );
                    }
                }
            }
            Some("running") => self.start(&mut out, request_id, entry.created_at_ms),
            Some("dispatch.node") => {
                if let Some(running) = self.turns.get_mut(request_id) {
                    running.dispatch(&mut out, &entry.body["payload"], entry.created_at_ms);
                }
            }
            Some("result") => self.finish(&mut out, request_id, entry.body, entry.created_at_ms),
            Some(crate::account_calls::EVENT) => {
                if let Some(running) = self.turns.get_mut(request_id) {
                    running.pending_account_call = entry.body["payload"]["pending"] == true;
                    // Project state, never the private card or its owner.
                    out.push(
                        crate::account_calls::EVENT,
                        json!({"pending": running.pending_account_call}).to_string(),
                        false,
                    );
                }
            }
            Some(SESSION_ACTIVITY_SUMMARY_EVENT) => {
                if self.turns.contains_key(request_id)
                    && let Some(payload) = entry.body.get("payload")
                {
                    out.push(SESSION_ACTIVITY_SUMMARY_EVENT, payload.to_string(), false);
                }
            }
            Some(SESSION_PROGRESS_UPDATE_EVENT) => {
                if self.turns.contains_key(request_id)
                    && let Some(payload) = entry.body.get("payload")
                {
                    out.push(SESSION_PROGRESS_UPDATE_EVENT, payload.to_string(), false);
                }
            }
            Some(SESSION_USER_INPUT_REQUESTED_EVENT) => {
                if self.turns.contains_key(request_id)
                    && let Some(payload) = entry.body.get("payload")
                    && let Some(question_request_id) =
                        payload.get("request_id").and_then(Value::as_str)
                    && !self.resolved_user_inputs.contains(question_request_id)
                {
                    let open = self
                        .open_user_inputs
                        .entry(request_id.to_owned())
                        .or_default();
                    if !open.iter().any(|existing| existing == question_request_id) {
                        open.push(question_request_id.to_owned());
                        out.push(
                            SESSION_USER_INPUT_REQUESTED_EVENT,
                            payload.to_string(),
                            false,
                        );
                    }
                }
            }
            Some(SESSION_USER_INPUT_RESOLVED_EVENT) => {
                if self.turns.contains_key(request_id)
                    && let Some(payload) = entry.body.get("payload")
                    && let Some(question_request_id) =
                        payload.get("request_id").and_then(Value::as_str)
                    && self
                        .resolved_user_inputs
                        .insert(question_request_id.to_owned())
                {
                    if let Some(open) = self.open_user_inputs.get_mut(request_id) {
                        open.retain(|existing| existing != question_request_id);
                    }
                    out.push(
                        SESSION_USER_INPUT_RESOLVED_EVENT,
                        payload.to_string(),
                        false,
                    );
                }
            }
            _ if entry.body["source"] == "agent" => {
                self.agent(&mut out, request_id, entry);
            }
            _ => {}
        }
        out.events
    }

    fn start(&mut self, out: &mut Out, request_id: &str, at_ms: u64) {
        if self.turns.contains_key(request_id) {
            // A resumed turn logs `running` again; it is the same execution.
            return;
        }
        out.push(
            "session.execution_started",
            json!({"execution_id": request_id, "thread_key": self.thread_key}).to_string(),
            false,
        );
        let (turn, opening) =
            Turn::start(&self.session_id, request_id, !self.thread_announced, at_ms);
        self.thread_announced = true;
        // A message that runs on its own joined nothing.
        self.pending_deliveries.remove(request_id);
        out.lines(opening);
        self.active_turn = Some(request_id.to_owned());
        self.turns.insert(
            request_id.to_owned(),
            Running {
                turn,
                first_token: false,
                pending_account_call: false,
                open_agents: Default::default(),
                model: None,
                reasoning_effort: None,
            },
        );
    }

    fn agent(&mut self, out: &mut Out, request_id: &str, entry: &Entry<'_>) {
        let Some(running) = self.turns.get_mut(request_id) else {
            return;
        };
        let event = &entry.body["event"];
        let kind = event["type"].as_str().unwrap_or_default();
        let payload = &event["payload"];
        // The backend reports what it actually applied after "running".
        // Queued settings can differ if a session switch failed.
        if kind == "run.started" {
            let label = |key: &str| {
                payload[key]
                    .as_str()
                    .filter(|s| !s.trim().is_empty())
                    .map(str::to_owned)
            };
            running.model = label("model");
            running.reasoning_effort = label("effort");
        }
        out.lines(running.turn.event(kind, payload, entry.created_at_ms));
        // An accepted message can still miss the turn. This one was read.
        if kind == "run.steered"
            && let Some(steer_id) = payload["message_id"].as_str()
            && let Some(note) = self.pending_deliveries.remove(steer_id)
        {
            let mut delivery = json!({
                "execution_id": request_id,
                "thread_key": self.thread_key,
                "steer_id": steer_id,
            });
            if let Some(note) = note {
                delivery["magnify_note"] = note;
            }
            out.push("session.steering_delivered", delivery.to_string(), false);
        }
        if !running.first_token
            && kind == "assistant.delta"
            // Providers that do not mark phases stream only answer text.
            && payload["phase"] != "commentary"
            && payload["text"]
                .as_str()
                .is_some_and(|text| !text.is_empty())
        {
            running.first_token = true;
            let mut first_token = json!({
                "execution_id": request_id,
                "thread_key": self.thread_key,
                "harness_type": "nanocode",
                "latency_ms": entry.created_at_ms.saturating_sub(running.turn.started_at_ms),
            });
            running.add_settings(&mut first_token);
            out.push("session.first_token", first_token.to_string(), false);
        }
    }

    fn finish(&mut self, out: &mut Out, request_id: &str, body: &Value, at_ms: u64) {
        let status = body["status"].as_str().unwrap_or_default();
        if status == "cancelled" && body["steered"] == true {
            // Folded into the running turn: there is no separate execution.
            return;
        }
        let mut running = self.turns.remove(request_id);
        if self.active_turn.as_deref() == Some(request_id) {
            self.active_turn = None;
        }
        self.subagent_turns
            .retain(|_, child| child.owner != request_id);
        // Close any still-open question cards ahead of the terminal event so
        // scoped SSE clients always dismiss cards even if a turn fails before
        // drop cleanup writes a resolved entry.
        if let Some(open) = self.open_user_inputs.remove(request_id) {
            for question_request_id in open {
                if self
                    .resolved_user_inputs
                    .insert(question_request_id.clone())
                {
                    out.push(
                        SESSION_USER_INPUT_RESOLVED_EVENT,
                        json!({
                            "request_id": question_request_id,
                            "execution_id": request_id,
                            "status": "cancelled",
                            "reason": "cancelled",
                        })
                        .to_string(),
                        false,
                    );
                }
            }
        }
        if let Some(running) = &mut running {
            // Interrupting a paused tool drops its future before it can emit
            // the second invalidation. Let viewers fetch the terminal status.
            if running.pending_account_call {
                out.push(
                    crate::account_calls::EVENT,
                    json!({"pending": false}).to_string(),
                    false,
                );
            }
            for id in running.open_agents.keys().cloned().collect::<Vec<_>>() {
                let mut node = running.open_agents[&id].clone();
                node["state"] = json!(if status == "cancelled" {
                    "cancelled"
                } else {
                    "failed"
                });
                running.dispatch(out, &node, at_ms);
            }
            if status == "completed"
                && body["ok"]["dispatch"] == true
                && let Some(answer) = body["ok"]["message"].as_str()
            {
                out.lines(running.turn.event("assistant.message", &json!({
                    "phase":"final_answer","item_id":format!("answer-{request_id}"),"text":answer,
                }),at_ms));
            }
        }
        let mut base = json!({"execution_id": request_id, "thread_key": self.thread_key});
        if let Some(running) = &running {
            running.add_settings(&mut base);
        }
        match status {
            "completed" => {
                let files = body["reply_files"].as_array().filter(|a| !a.is_empty());
                if let Some(files) = files {
                    base["attachments"] = json!(files);
                }
                if let Some(running) = &mut running {
                    let mut lines = running.turn.complete(at_ms);
                    if let Some(files) = files {
                        for line in &mut lines {
                            if let Ok(mut notification) = serde_json::from_str::<Value>(line)
                                && notification["method"] == "turn/completed"
                            {
                                notification["params"]["turn"]["attachments"] = json!(files);
                                *line = notification.to_string();
                            }
                        }
                    }
                    out.lines(lines);
                }
                let mut payload = base;
                payload["completion_reason"] = json!("turn_completed");
                if let Some(text) = body.pointer("/ok/message").and_then(Value::as_str) {
                    payload["result_text"] = json!(text);
                }
                out.push("session.execution_completed", payload.to_string(), true);
            }
            "cancelled" => {
                if let Some(running) = &mut running {
                    out.lines(running.turn.interrupt(at_ms));
                }
                let mut payload = base;
                payload["reason"] = json!("turn_interrupted");
                out.push("session.execution_cancelled", payload.to_string(), true);
            }
            _ => {
                let error = body["error"].as_str().map_or_else(
                    || format!("turn ended as {status}"),
                    crate::translate::scrub,
                );
                if let Some(running) = &mut running {
                    out.lines(running.turn.fail(&error, at_ms));
                }
                let mut payload = base;
                payload["error"] = json!(error);
                out.push("session.execution_failed", payload.to_string(), true);
            }
        }
    }
}

struct Out {
    seq: u64,
    request_id: String,
    events: Vec<StreamEvent>,
}

impl Out {
    fn new(seq: u64, request_id: &str) -> Self {
        Self {
            seq,
            request_id: request_id.to_owned(),
            events: Vec::new(),
        }
    }

    fn next_id(&self) -> u64 {
        self.seq * EVENTS_PER_ENTRY + self.events.len() as u64
    }

    fn push(&mut self, event_type: &'static str, data: String, terminal: bool) {
        let index = self.events.len() as u64;
        assert!(
            index < EVENTS_PER_ENTRY,
            "one log entry derived more than {EVENTS_PER_ENTRY} events"
        );
        self.events.push(StreamEvent {
            id: self.next_id(),
            event_type,
            data,
            execution_id: self.request_id.clone(),
            terminal,
        });
    }

    fn lines(&mut self, lines: Vec<String>) {
        for line in lines {
            self.push("session.output.line", line, false);
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn entry<'a>(seq: u64, request_id: &'a str, at: u64, body: &'a Value) -> Entry<'a> {
        Entry {
            seq,
            request_id: Some(request_id),
            created_at_ms: at,
            body,
        }
    }

    #[test]
    fn account_approval_refresh_never_projects_private_details() {
        let mut projector = Projector::new("session", "thread");
        let private = json!({"type":crate::account_calls::EVENT,
            "payload":{"pending":true,"request":"private","payload_hash":"private"}});
        assert!(projector.project(&entry(1, "turn", 0, &private)).is_empty());
        projector.project(&entry(2, "turn", 1, &json!({"type":"running"})));
        let events = projector.project(&entry(3, "turn", 2, &private));
        assert_eq!(events.len(), 1);
        assert_eq!(events[0].event_type, crate::account_calls::EVENT);
        assert_eq!(events[0].data, json!({"pending":true}).to_string());
        assert!(!events[0].terminal);
    }

    #[test]
    fn an_interrupted_account_call_refreshes_views_before_the_stream_ends() {
        for status in ["cancelled", "failed"] {
            for settled in [false, true] {
                let mut projector = Projector::new("session", "thread");
                let change = |pending: bool| json!({"type":crate::account_calls::EVENT,"payload":{"pending":pending}});
                projector.project(&entry(1, "turn", 0, &json!({"type":"running"})));
                projector.project(&entry(2, "turn", 1, &change(true)));
                if settled {
                    projector.project(&entry(3, "turn", 2, &change(false)));
                }
                let result = json!({"type":"result","status":status});
                let events = projector.project(&entry(4, "turn", 3, &result));
                assert!(events.last().unwrap().terminal);
                let mut refreshes = events
                    .iter()
                    .filter(|e| e.event_type == crate::account_calls::EVENT);
                if !settled {
                    let refresh = refreshes.next().expect("pending decision must close");
                    assert!(!refresh.terminal);
                    assert_eq!(refresh.data, json!({"pending":false}).to_string());
                }
                assert!(refreshes.next().is_none());
            }
        }
    }

    #[test]
    fn steer_replay_resolves_once_at_the_first_definitive_entry() {
        let input =
            json!({"type":"session.user_message","await_steer":true,"payload":{"text":"hello"}});
        let moved = json!({"type":"session.steer_outcome","payload":{"steered":true}});
        for (outcome, steered) in [
            (moved.clone(), true),
            (
                json!({"type":"session.steer_outcome","payload":{"steered":false}}),
                false,
            ),
            (
                json!({"type":"result","status":"cancelled","steered":true}),
                true,
            ),
            (json!({"type":"result","status":"cancelled"}), false),
            (json!({"type":"running"}), false),
        ] {
            let mut projector = Projector::new("session", "thread");
            assert!(projector.project(&entry(1, "b", 100, &input)).is_empty());
            let events = projector.project(&entry(5, "b", 200, &outcome));
            assert_eq!(events[0].id, 5 * EVENTS_PER_ENTRY);
            assert_eq!(events[0].event_type, "session.user_message");
            assert_eq!(
                serde_json::from_str::<Value>(&events[0].data).unwrap(),
                json!({"text":"hello","steered":steered,"created_at_ms":100})
            );
            assert!(projector.project(&entry(6, "b", 300, &moved)).is_empty());
        }
    }

    #[test]
    fn slack_steer_delivery_does_not_require_a_magnify_note() {
        let mut projector = Projector::new("session", "thread");
        let input =
            json!({"type":"session.user_message","await_steer":true,"payload":{"text":"hello"}});
        let read = agent("run.steered", json!({"steer_index":1,"message_id":"b"}));
        projector.project(&entry(1, "a", 0, &json!({"type":"running"})));
        projector.project(&entry(2, "b", 1, &input));
        let delivered: Vec<_> = (3..=4)
            .flat_map(|seq| projector.project(&entry(seq, "a", seq, &read)))
            .filter(|event| event.event_type == "session.steering_delivered")
            .collect();
        assert_eq!(delivered.len(), 1);
        assert_eq!(
            serde_json::from_str::<Value>(&delivered[0].data).unwrap(),
            json!({"execution_id":"a","thread_key":"thread","steer_id":"b"})
        );
    }

    #[test]
    fn a_note_from_magnify_appears_once_when_the_running_turn_reads_the_message() {
        let note = json!({"name":"Alpha","text":"hello","url":"https://magnify.example.test"});
        let mut input =
            json!({"type":"session.user_message","await_steer":true,"payload":{"text":"hello"}});
        input["magnify_note"] = note.clone();
        let running = json!({"type":"running"});
        let moved = json!({"type":"session.steer_outcome","payload":{"steered":true}});
        let folded = json!({"type":"result","status":"cancelled","steered":true});
        let read = agent("run.steered", json!({"steer_index":1,"message_id":"b"}));
        let notes = |projector: &mut Projector, entries: &[(&str, &Value)]| {
            projector.project(&entry(1, "a", 0, &running));
            projector.project(&entry(2, "b", 1, &input));
            (3..)
                .zip(entries)
                .flat_map(|(seq, (id, body))| projector.project(&entry(seq, id, seq, body)))
                .filter(|event| event.event_type == "session.steering_delivered")
                .collect::<Vec<_>>()
        };
        // The turn can read it before or after either marker, and a resumed turn repeats the read.
        for order in [
            [("b", &moved), ("a", &read), ("b", &folded), ("a", &read)],
            [("a", &read), ("b", &moved), ("a", &read), ("b", &folded)],
            [("b", &folded), ("a", &read), ("a", &read), ("b", &moved)],
        ] {
            let told = notes(&mut Projector::new("session", "thread"), &order);
            assert_eq!(told.len(), 1);
            assert_eq!(told[0].execution_id, "a");
            assert_eq!(
                serde_json::from_str::<Value>(&told[0].data).unwrap(),
                json!({"execution_id":"a","thread_key":"thread","steer_id":"b","magnify_note":note})
            );
        }
        // Accepted, but the turn ended first, so it ran on its own.
        let done = json!({"type":"result","status":"completed"});
        let alone = [("b", &moved), ("a", &done), ("b", &running), ("b", &read)];
        assert!(notes(&mut Projector::new("session", "thread"), &alone).is_empty());
    }

    fn agent(kind: &str, payload: Value) -> Value {
        json!({"source": "agent", "event": {"seq": 1, "type": kind, "payload": payload}})
    }

    fn kinds(events: &[StreamEvent]) -> Vec<String> {
        events
            .iter()
            .map(|event| {
                if event.event_type == "session.output.line" {
                    serde_json::from_str::<Value>(&event.data).unwrap()["method"]
                        .as_str()
                        .unwrap()
                        .to_owned()
                } else {
                    event.event_type.to_owned()
                }
            })
            .collect()
    }

    #[test]
    fn backend_settings_enrich_existing_events_without_moving_cursors() {
        let mut projector = Projector::new("sess", "thread");
        let running = json!({"type": "running"});
        projector.project(&entry(1, "a", 0, &running));
        let started = agent(
            "run.started",
            json!({
                "model": "gpt-5.4", "effort": "xhigh", "workspace": "private"
            }),
        );
        assert!(projector.project(&entry(2, "a", 1, &started)).is_empty());
        let child = json!({"source": "subagent", "update": {
            "type": "event", "event": {"type": "run.started", "payload": {
                "model": "child", "effort": "low"
            }}
        }});
        projector.project(&entry(3, "a", 2, &child));
        assert!(projector.project(&entry(4, "a", 3, &running)).is_empty());

        let delta = agent("assistant.delta", json!({"item_id": "m", "text": "Hi"}));
        let streamed = projector.project(&entry(5, "a", 4, &delta));
        let result = json!({"type": "result", "status": "completed"});
        let end = projector.project(&entry(6, "a", 5, &result));
        assert_eq!(streamed[2].event_type, "session.first_token");
        assert_eq!(streamed[2].id, 5 * EVENTS_PER_ENTRY + 2);
        assert_eq!(end[1].event_type, "session.execution_completed");
        assert_eq!(end[1].id, 6 * EVENTS_PER_ENTRY + 1);
        for event in [&streamed[2], &end[1]] {
            let data: Value = serde_json::from_str(&event.data).unwrap();
            assert_eq!(data["model"], "gpt-5.4");
            assert_eq!(data["reasoning_effort"], "xhigh");
            assert!(data.get("workspace").is_none());
        }

        projector.project(&entry(7, "b", 6, &running));
        let failed = json!({"type": "result", "status": "failed"});
        let end = projector.project(&entry(8, "b", 7, &failed));
        let data: Value = serde_json::from_str(&end.last().unwrap().data).unwrap();
        assert!(data.get("model").is_none());
        assert!(data.get("reasoning_effort").is_none());
    }

    #[test]
    fn terminal_settings_are_independently_optional_without_a_first_token() {
        for (status, labels, expected, absent) in [
            (
                "failed",
                json!({"model": "gemini", "effort": null}),
                ("model", "gemini"),
                "reasoning_effort",
            ),
            (
                "cancelled",
                json!({"model": " ", "effort": "8192"}),
                ("reasoning_effort", "8192"),
                "model",
            ),
        ] {
            let mut projector = Projector::new("sess", "thread");
            projector.project(&entry(1, "a", 0, &json!({"type": "running"})));
            projector.project(&entry(2, "a", 1, &agent("run.started", labels)));
            let result = json!({"type": "result", "status": status});
            let end = projector.project(&entry(3, "a", 2, &result));
            let event = end.last().unwrap();
            assert!(event.terminal);
            let data: Value = serde_json::from_str(&event.data).unwrap();
            assert_eq!(data[expected.0], expected.1);
            assert!(data.get(absent).is_none());
        }
    }

    #[test]
    fn a_completed_turn_projects_the_client_stream() {
        let mut projector = Projector::new("sess", "slack:T:C:1");
        let queued = json!({"type": "queued", "request_id": "exe_1"});
        assert!(
            projector
                .project(&entry(1, "exe_1", 1_000, &queued))
                .is_empty()
        );

        let running = json!({"type": "running", "request_id": "exe_1"});
        let started = projector.project(&entry(2, "exe_1", 1_000, &running));
        assert_eq!(
            kinds(&started),
            [
                "session.execution_started",
                "thread/started",
                "turn/started"
            ]
        );
        assert_eq!(
            started.iter().map(|event| event.id).collect::<Vec<_>>(),
            [128, 129, 130]
        );

        let delta = agent(
            "assistant.delta",
            json!({"item_id": "m", "phase": "final_answer", "text": "Hi"}),
        );
        let streamed = projector.project(&entry(3, "exe_1", 1_250, &delta));
        assert_eq!(
            kinds(&streamed),
            [
                "item/started",
                "item/agentMessage/delta",
                "session.first_token"
            ]
        );
        let first_token: Value = serde_json::from_str(&streamed[2].data).unwrap();
        assert_eq!(first_token["latency_ms"], 250);
        let commentary = agent(
            "assistant.delta",
            json!({"item_id": "c", "phase": "commentary", "text": "Looking"}),
        );
        let mut thinking = Projector::new("sess", "t");
        thinking.project(&entry(1, "exe_9", 0, &running));
        assert!(
            thinking
                .project(&entry(2, "exe_9", 10, &commentary))
                .iter()
                .all(|event| event.event_type != "session.first_token")
        );
        let unmarked = agent("assistant.delta", json!({"item_id": "u", "text": "Hi"}));
        assert!(
            thinking
                .project(&entry(3, "exe_9", 20, &unmarked))
                .iter()
                .any(|event| event.event_type == "session.first_token")
        );
        assert!(
            projector
                .project(&entry(4, "exe_1", 1_300, &delta))
                .iter()
                .all(|event| event.event_type != "session.first_token")
        );

        let result = json!({"type": "result", "request_id": "exe_1", "status": "completed", "ok": {"message": "Hi"}});
        let end = projector.project(&entry(5, "exe_1", 1_400, &result));
        assert_eq!(
            kinds(&end),
            ["turn/completed", "session.execution_completed"]
        );
        assert!(end[1].terminal);
        let completed: Value = serde_json::from_str(&end[1].data).unwrap();
        assert_eq!(completed["result_text"], "Hi");
        assert_eq!(completed["execution_id"], "exe_1");

        let second = json!({"type": "running", "request_id": "exe_2"});
        let next = projector.project(&entry(6, "exe_2", 2_000, &second));
        assert_eq!(kinds(&next), ["session.execution_started", "turn/started"]);
    }

    #[test]
    fn failures_cancellations_and_steers() {
        let mut projector = Projector::new("sess", "t");
        let running = json!({"type": "running", "request_id": "a"});
        projector.project(&entry(1, "a", 0, &running));
        let failed =
            json!({"type": "result", "request_id": "a", "status": "failed", "error": "boom"});
        let end = projector.project(&entry(2, "a", 0, &failed));
        assert_eq!(kinds(&end), ["turn/completed", "session.execution_failed"]);
        let payload: Value = serde_json::from_str(&end[1].data).unwrap();
        assert_eq!(payload["error"], "boom");

        let queued_then_cancelled =
            json!({"type": "result", "request_id": "b", "status": "cancelled", "cancelled": true});
        let end = projector.project(&entry(3, "b", 0, &queued_then_cancelled));
        assert_eq!(kinds(&end), ["session.execution_cancelled"]);

        let steered = json!({"type": "result", "request_id": "c", "status": "cancelled", "cancelled": true, "steered": true});
        assert!(projector.project(&entry(4, "c", 0, &steered)).is_empty());
    }

    #[test]
    fn projects_activity_summary_and_progress_update_entries() {
        let mut projector = Projector::new("sess", "slack:T:C:1");
        let running = json!({"type": "running", "request_id": "exe_1"});
        projector.project(&entry(1, "exe_1", 1_000, &running));

        let summary_entry = json!({
            "type": SESSION_ACTIVITY_SUMMARY_EVENT,
            "request_id": "exe_1",
            "payload": {
                "execution_id": "exe_1",
                "model": "gpt-5.4-nano",
                "source_event_id": 128,
                "summary": "I'm tracing the vault yield"
            }
        });
        let events = projector.project(&entry(3, "exe_1", 2_000, &summary_entry));
        assert_eq!(events.len(), 1);
        assert_eq!(events[0].id, 3 * EVENTS_PER_ENTRY);
        assert_eq!(events[0].event_type, SESSION_ACTIVITY_SUMMARY_EVENT);
        assert_eq!(events[0].execution_id, "exe_1");
        assert!(!events[0].terminal);
        let parsed: Value = serde_json::from_str(&events[0].data).unwrap();
        assert_eq!(parsed["summary"], "I'm tracing the vault yield");

        let progress_entry = json!({
            "type": SESSION_PROGRESS_UPDATE_EVENT,
            "request_id": "exe_1",
            "payload": {
                "created_at_ms": 2_500,
                "elapsed_secs": 65,
                "execution_id": "exe_1",
                "model": "gpt-5.4-nano",
                "text": "I found the vault contract; now tracing its yield."
            }
        });
        let events = projector.project(&entry(4, "exe_1", 2_500, &progress_entry));
        assert_eq!(events.len(), 1);
        assert_eq!(events[0].id, 4 * EVENTS_PER_ENTRY);
        assert_eq!(events[0].event_type, SESSION_PROGRESS_UPDATE_EVENT);
        assert!(!events[0].terminal);
        let parsed: Value = serde_json::from_str(&events[0].data).unwrap();
        assert_eq!(
            parsed["text"],
            "I found the vault contract; now tracing its yield."
        );

        // Entries appended after a turn finishes are never emitted past its terminal event.
        let result = json!({"type": "result", "request_id": "exe_1", "status": "completed"});
        projector.project(&entry(5, "exe_1", 3_000, &result));
        assert!(
            projector
                .project(&entry(6, "exe_1", 3_100, &summary_entry))
                .is_empty()
        );
        assert!(
            projector
                .project(&entry(7, "exe_1", 3_200, &progress_entry))
                .is_empty()
        );
    }

    #[test]
    fn projects_safe_subagent_lifecycle_numbered_per_turn() {
        let mut projector = Projector::new("session-1", "slack:T:C:1");
        let mut seq = 0;
        let mut step = |request_id: Option<&str>, body: Value| {
            seq += 1;
            projector.project(&Entry {
                seq,
                request_id,
                created_at_ms: 1000 + seq,
                body: &body,
            })
        };
        let status = |id: u64, state: &str| {
            json!({"source":"subagent","update":{"type":"status","id":id,
                "status":{"state":state,"output":"private","error":"private"}}})
        };
        let card = |events: Vec<StreamEvent>| {
            assert_eq!(events.len(), 1);
            assert!(!events[0].data.contains("private"));
            let item =
                serde_json::from_str::<Value>(&events[0].data).unwrap()["params"]["item"].clone();
            (
                events[0].execution_id.clone(),
                item["id"].as_str().unwrap().to_owned(),
                item["status"].as_str().unwrap().to_owned(),
            )
        };
        let want =
            |exe: &str, id: &str, status: &str| (exe.to_owned(), id.to_owned(), status.to_owned());
        assert!(
            step(None, status(5, "running")).is_empty(),
            "no active turn"
        );
        step(Some("exe_1"), json!({"type":"running"}));
        for update in [
            json!({"type":"added","agent":{"id":6,"task":"Read it","role":"reader","workspace":"private"}}),
            json!({"type":"event","id":6,"event":{"type":"tool.call","payload":{"text":"private"}}}),
            json!({"type":"message","message":{"body":"private"}}),
        ] {
            assert!(step(None, json!({"source":"subagent","update":update})).is_empty());
        }
        assert_eq!(
            card(step(None, status(6, "running"))),
            want("exe_1", "subagent-1", "inProgress")
        );
        assert!(step(None, status(6, "running")).is_empty());
        assert_eq!(
            card(step(None, status(7, "running"))),
            want("exe_1", "subagent-2", "inProgress")
        );
        assert_eq!(
            card(step(None, status(7, "interrupted"))),
            want("exe_1", "subagent-2", "failed")
        );
        assert_eq!(
            card(step(
                None,
                json!({"source":"subagent","update":{"type":"completion","id":6,"revision":1,"status":{"state":"completed","output":"Read."}}})
            )),
            want("exe_1", "subagent-1", "completed")
        );
        for state in ["completed", "pending", "closing", "closed"] {
            assert!(step(None, status(6, state)).is_empty(), "{state}");
        }
        // `added` repeats when a child is messaged; it must not reopen the card.
        assert!(
            step(
                None,
                json!({"source":"subagent","update":{"type":"added","agent":{"id":6}}})
            )
            .is_empty()
        );
        assert_eq!(
            card(step(None, status(6, "running"))),
            want("exe_1", "subagent-1", "inProgress")
        );
        step(Some("exe_1"), json!({"type":"result","status":"completed"}));
        assert!(
            step(None, status(6, "completed")).is_empty(),
            "late event after the turn"
        );
        step(Some("exe_2"), json!({"type":"running"}));
        assert!(
            step(None, status(6, "closed")).is_empty(),
            "late terminal in the next turn"
        );
        assert_eq!(
            card(step(None, status(7, "running"))),
            want("exe_2", "subagent-1", "inProgress")
        );
    }

    #[test]
    fn projects_user_input_events_and_cancels_dangling_requests_before_terminal_event() {
        let mut projector = Projector::new("sess-1", "slack:C1:1");
        projector.project(&entry(1, "exe_1", 1_000, &json!({"type": "running"})));

        let req_1 = json!({
            "type": SESSION_USER_INPUT_REQUESTED_EVENT,
            "request_id": "exe_1",
            "payload": {
                "request_id": "11111111-1111-4111-8111-111111111111",
                "execution_id": "exe_1",
                "requester_user_id": "U1",
                "status": "pending",
                "questions": [{"id": "q1", "question": "Deploy?"}]
            }
        });
        let events = projector.project(&entry(2, "exe_1", 1_100, &req_1));
        assert_eq!(kinds(&events), [SESSION_USER_INPUT_REQUESTED_EVENT]);
        assert!(!events[0].terminal);
        // Duplicate requested entries are suppressed.
        assert!(
            projector
                .project(&entry(3, "exe_1", 1_101, &req_1))
                .is_empty()
        );

        let res_1 = json!({
            "type": SESSION_USER_INPUT_RESOLVED_EVENT,
            "request_id": "exe_1",
            "payload": {
                "request_id": "11111111-1111-4111-8111-111111111111",
                "execution_id": "exe_1",
                "status": "resolved",
                "reason": "answered"
            }
        });
        let resolved = projector.project(&entry(4, "exe_1", 1_200, &res_1));
        assert_eq!(kinds(&resolved), [SESSION_USER_INPUT_RESOLVED_EVENT]);
        assert!(
            projector
                .project(&entry(5, "exe_1", 1_201, &res_1))
                .is_empty()
        );

        // Second request stays pending when the turn fails: finish() synthesizes a
        // cancelled resolution event ahead of turn/completed + execution_failed.
        let req_2 = json!({
            "type": SESSION_USER_INPUT_REQUESTED_EVENT,
            "request_id": "exe_1",
            "payload": {
                "request_id": "22222222-2222-4222-8222-222222222222",
                "execution_id": "exe_1",
                "requester_user_id": "U1",
                "status": "pending",
                "questions": [{"id": "q2", "question": "Continue?"}]
            }
        });
        assert_eq!(
            kinds(&projector.project(&entry(6, "exe_1", 1_300, &req_2))),
            [SESSION_USER_INPUT_REQUESTED_EVENT]
        );

        let failed =
            json!({"type": "result", "request_id": "exe_1", "status": "failed", "error": "boom"});
        let end = projector.project(&entry(7, "exe_1", 1_400, &failed));
        assert_eq!(
            kinds(&end),
            [
                SESSION_USER_INPUT_RESOLVED_EVENT,
                "turn/completed",
                "session.execution_failed"
            ]
        );
        let auto_cancelled: Value = serde_json::from_str(&end[0].data).unwrap();
        assert_eq!(
            auto_cancelled["request_id"],
            "22222222-2222-4222-8222-222222222222"
        );
        assert_eq!(auto_cancelled["status"], "cancelled");
        assert_eq!(auto_cancelled["reason"], "cancelled");
        assert!(end[0].id < end[1].id && end[1].id < end[2].id);
    }
}

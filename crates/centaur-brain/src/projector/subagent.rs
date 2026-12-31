//! Auto keeps its ordinary root stream. Build each child's timeline from the
//! durable log: its role, task, thinking summaries and tool calls, scrubbed of
//! credentials and cut short. Clients decide who may read the details.
use super::{DispatchStep as Step, Entry, Out, Projector, StreamEvent};
use crate::translate::{
    clip, completed_trace_scope, detail, is_coordination, result_text, scrub, start_trace_scope,
};
use serde_json::{Value, json};
use std::collections::{HashMap, HashSet};
use uuid::Uuid;

pub(super) struct Subagent {
    pub(super) owner: String,
    number: usize,
    title: String,
    task: Option<String>,
    node: Uuid,
    parent: Option<Uuid>,
    running: bool,
    trace: Vec<Value>,
    calls: usize,
    thinking: bool,
    /// The current thought, until the model moves on to something else.
    thought: String,
    drafting: bool,
    retrying: bool,
    tools: HashMap<String, usize>,
    user_tools: HashSet<String>,
}

const TITLE_CHARS: usize = 48;
// Enough to fill a trace's text after scrubbing, however long the model thinks.
const THOUGHT_BYTES: usize = 16 * 1024;

// Common roles share one title. Any other role is the model's own words, on one line.
fn job_title(role: Option<&str>) -> String {
    let role = scrub(role.unwrap_or_default())
        .replace(['_', '-'], " ")
        .split(|c: char| c.is_whitespace() || c.is_control())
        .filter(|word| !word.is_empty())
        .collect::<Vec<_>>()
        .join(" ");
    let title = match role.to_ascii_lowercase().as_str() {
        "thread research" | "thread researcher" | "slack researcher" => "Thread research",
        "issue review" | "issue reviewer" | "ticket reviewer" => "Issue review",
        "code review" | "code reviewer" => "Code review",
        "fact check" | "fact checker" | "verifier" | "verification" => "Fact check",
        "research" | "researcher" | "explorer" => "Research",
        "analysis" | "analyst" | "data analyst" => "Analysis",
        "investigation" | "investigator" | "debugger" => "Investigation",
        "review" | "reviewer" | "critic" => "Review",
        "testing" | "tester" | "test engineer" => "Testing",
        "planning" | "planner" => "Planning",
        "implementation" | "implementer" | "developer" | "builder" => "Implementation",
        "writing" | "writer" | "editor" => "Writing",
        "" => "Agent",
        _ => {
            let mut letters = role.chars();
            let first = letters.next().into_iter().flat_map(char::to_uppercase);
            return clip(&first.chain(letters).collect::<String>(), TITLE_CHARS);
        }
    };
    title.to_owned()
}

impl Projector {
    pub(super) fn subagent(&mut self, entry: &Entry<'_>) -> Vec<StreamEvent> {
        let update = &entry.body["update"];
        let kind = update["type"].as_str();
        let added = kind == Some("added");
        let descriptor = if added { &update["agent"] } else { update };
        let Some(id) = descriptor["id"].as_u64() else {
            return vec![];
        };
        let state = update["status"]["state"].as_str();
        let start = matches!(kind, Some("status" | "completion")) && state == Some("running");
        if (added || start)
            && !self.subagent_turns.contains_key(&id)
            && let Some(owner) = self.active_turn.clone()
        {
            // Raw IDs and the workspace stay private. Use a repeatable
            // identity scoped to this execution.
            let number = self.subagent_turns.len() + 1;
            let parent = descriptor["parent"]
                .as_u64()
                .and_then(|id| self.subagent_turns.get(&id))
                .filter(|a| a.owner == owner)
                .map(|a| a.node);
            let node = Uuid::new_v5(
                &Uuid::NAMESPACE_OID,
                format!("centaur:{}:{owner}:child:{number}", self.session_id).as_bytes(),
            );
            self.subagent_turns.insert(
                id,
                Subagent {
                    owner,
                    number,
                    title: job_title(descriptor["role"].as_str()),
                    task: descriptor["task"]
                        .as_str()
                        .map(detail)
                        .filter(|task| !task.is_empty()),
                    node,
                    parent,
                    running: false,
                    trace: Vec::new(),
                    calls: 0,
                    thinking: false,
                    thought: String::new(),
                    drafting: false,
                    retrying: false,
                    tools: HashMap::new(),
                    user_tools: HashSet::new(),
                },
            );
        }
        let Some(child) = self.subagent_turns.get_mut(&id) else {
            return vec![];
        };
        let Some(parent) = self.turns.get(&child.owner) else {
            return vec![];
        };
        let (state, step) = match kind {
            Some("status" | "completion") if child.running != start => match state {
                Some("running") => ("running", json!(Step::Started { sources: vec![] })),
                Some("completed") => {
                    let text = Some(detail(&result_text(&update["status"]["output"])));
                    let text = text.filter(|text| !text.is_empty());
                    ("completed", json!(Step::Completed { text }))
                }
                Some("interrupted" | "closed") => ("cancelled", json!(Step::Cancelled)),
                Some("failed") => {
                    let mut step = json!(Step::Failed);
                    let error = detail(&result_text(&update["status"]["error"]));
                    if !error.is_empty() {
                        step["text"] = json!(error);
                    }
                    ("failed", step)
                }
                _ => return vec![],
            },
            Some("event") if child.running => {
                let Some(step) = child.activity(&update["event"]) else {
                    return vec![];
                };
                ("running", step)
            }
            _ => return vec![],
        };
        child.running = state == "running";
        let mut out = Out::new(entry.seq, &child.owner);
        let known = child.trace.len();
        // A finished thought comes first. This entry has one event, so the
        // cursors after it are free to order its steps.
        let thought = if step["kind"] == "thinking" {
            None
        } else {
            child.take_thought()
        };
        for (index, mut step) in thought.into_iter().chain([step]).enumerate() {
            step["atMs"] = json!(entry.created_at_ms);
            step["sequence"] = json!(out.next_id() + index as u64);
            child.trace.push(step);
        }
        let trace = if child.running {
            &child.trace[known..]
        } else {
            &child.trace
        };
        let agent = json!({
            "mode":"auto","role":"subagent","nodeId":child.node,"parentId":child.parent,
            "label":child.title,"task":child.task,"ordinal":child.number,"state":state,"canSteer":false,
            "trace":trace,
            "activity":{
                "startedAtMs":child.trace[0]["atMs"],"updatedAtMs":entry.created_at_ms,
                "calls":child.calls,"inputs":0,"received":0,
                "drafting":child.drafting,"retrying":child.retrying,
            }
        });
        let status = if child.running {
            "inProgress"
        } else if state == "completed" {
            "completed"
        } else {
            "failed"
        };
        // Identity stays stable across a new model call and reconnects.
        parent.agent_item(
            &mut out,
            &child.number.to_string(),
            status,
            agent,
            entry.created_at_ms,
        );
        out.events
    }
}

impl Subagent {
    fn take_thought(&mut self) -> Option<Value> {
        let mut thought = std::mem::take(&mut self.thought);
        if thought.len() >= THOUGHT_BYTES {
            // The last word may be half of a credential.
            let end = thought.rfind(char::is_whitespace).unwrap_or(0);
            thought.truncate(end);
        }
        let text = detail(&thought);
        (!text.is_empty()).then(|| json!({"kind":"thinking","text":text}))
    }

    fn activity(&mut self, event: &Value) -> Option<Value> {
        let payload = &event["payload"];
        let step = match event["type"].as_str()? {
            "model.call.started" => {
                self.calls += 1;
                self.thinking = false;
                self.drafting = false;
                self.retrying = false;
                Step::call(payload)
            }
            "model.call.completed" | "model.call.failed" => {
                Step::call_end(payload, event["type"] == "model.call.completed")
            }
            "reasoning.summary.delta" => {
                if self.thought.len() < THOUGHT_BYTES {
                    self.thought
                        .push_str(payload["text"].as_str().unwrap_or_default());
                }
                // Say at once that the model is thinking. The text follows whole,
                // so a credential split across deltas cannot slip through.
                if self.thinking {
                    return None;
                }
                self.thinking = true;
                Step::Thinking
            }
            "assistant.delta" | "assistant.message" if !self.drafting => {
                self.drafting = true;
                Step::Drafting
            }
            "model.attempt.retrying" if !self.retrying => {
                // The next attempt thinks again from the start.
                self.thought.clear();
                self.thinking = false;
                self.drafting = false;
                self.retrying = true;
                Step::Retrying
            }
            "model.attempt.started" if self.retrying => {
                self.retrying = false;
                Step::Resumed
            }
            "tool.call" | "tool.result" => {
                return self.tool(payload, event["type"] == "tool.result");
            }
            _ => return None,
        };
        Some(json!(step))
    }

    fn tool(&mut self, payload: &Value, done: bool) -> Option<Value> {
        // A question has its own events, another subagent its own trace, and a
        // submitted result is the text of the completion.
        if payload["tool"] == crate::user_input::NAME
            || payload["tool"] == "submit_result"
            || is_coordination(&payload["tool"])
        {
            return None;
        }
        let raw_tool = payload["tool"].as_str()?;
        let name = match raw_tool {
            "centaur_execute" => "execute",
            "centaur_catalog_load" => "load",
            "centaur_catalog_search" => "search",
            "centaur_hand_checkout" => "checkout",
            "web_search" => "webSearch",
            "web_fetch" => "webFetch",
            other if is_tool_name(other) => other,
            _ => "tool",
        };
        let id = payload["call_id"].as_str()?;
        let next = self.tools.len() + 1;
        let number = *self.tools.entry(id.to_owned()).or_insert(next);
        let mut step = json!({"kind":"tool","name":name,"number":number});
        if !done && let Some(input) = tool_input(&payload["arguments"]) {
            step["input"] = json!(input);
        }
        if !done
            && name == "execute"
            && let Some(account @ ("user" | "bot")) = payload["arguments"]["credentials"].as_str()
        {
            if account == "user" {
                self.user_tools.insert(id.to_owned());
            }
            step["credentials"] = json!(account);
        }
        if !done && let Some(scope) = start_trace_scope(raw_tool, &payload["arguments"]) {
            step["traceScope"] = json!(scope);
        }
        if done {
            step["ok"] = json!(payload["status"] == "completed");
            step["durationMs"] = json!(payload["duration_ns"].as_u64().map(|ns| ns / 1_000_000));
            let result = &payload["result"];
            let (body, metadata) =
                if result["success"].is_boolean() && result.get("output").is_some() {
                    (&result["output"], &result["metadata"])
                } else {
                    (result, &payload["metadata"])
                };
            if name == "execute"
                && let Some(mut activity) = crate::codemode::operation_metadata(metadata)
            {
                step["calls"] = activity["calls"].take();
            }
            let args = if self.user_tools.remove(id) {
                json!({"credentials": "user"})
            } else {
                Value::Null
            };
            if let Some(scope) = completed_trace_scope(raw_tool, &args, metadata) {
                step["traceScope"] = json!(scope);
            }
            let text = result_text(body);
            let shown = detail(&text);
            if step["ok"] == false {
                step["error"] = json!(if shown.is_empty() {
                    format!(
                        "the tool call was {}",
                        payload["status"].as_str().unwrap_or("failed")
                    )
                } else {
                    shown
                });
            } else if !shown.is_empty() {
                step["output"] = json!(shown);
            }
            if step["ok"] == true && matches!(name, "execute" | "search" | "load") {
                result_facts(&mut step, &text);
            }
        }
        Some(step)
    }
}

fn is_tool_name(name: &str) -> bool {
    name.len() <= 64
        && name.starts_with(|c: char| c.is_ascii_alphabetic())
        && name
            .bytes()
            .all(|b| b.is_ascii_alphanumeric() || matches!(b, b'_' | b'-' | b'.'))
}

/// The one string that says what a call does (code, a query, a URL), or all its arguments.
fn tool_input(raw: &Value) -> Option<String> {
    let mut input = crate::translate::arguments(raw);
    if let Some(fields) = input.as_object_mut() {
        fields.remove("credentials");
    }
    let input = crate::translate::scrub_value(&input);
    let text = match &input {
        Value::Null => return None,
        Value::String(text) => text.clone(),
        Value::Object(fields) if fields.is_empty() => return None,
        Value::Object(fields) => match (&fields.get("code"), fields.values().next()) {
            (Some(Value::String(code)), _) => code.clone(),
            (_, Some(Value::String(only))) if fields.len() == 1 => only.clone(),
            _ => input.to_string(),
        },
        other => other.to_string(),
    };
    Some(detail(&text)).filter(|text| !text.is_empty())
}

// Mirror the root's public Code Mode facts. A result can contain a log
// suffix or a truncation marker. Neither is a result that we can count.
fn result_facts(step: &mut Value, text: &str) {
    if let Some(tokens) = text
        .strip_prefix("Warning: truncated output (original token count: ")
        .and_then(|s| s.split_once(")\n"))
        .and_then(|(n, _)| n.parse::<u64>().ok())
    {
        step["truncatedFromTokens"] = json!(tokens);
        return;
    }
    if step["name"] == "load" {
        return;
    }
    let body = text.split_once("\n\nlogs:\n").map_or(text, |(s, _)| s);
    let Ok(result) = serde_json::from_str::<Value>(body) else {
        return;
    };
    if step["name"] == "search" {
        if let Some(items) = result["results"].as_array() {
            step["resultCount"] = json!(items.len());
        }
        return;
    }
    let kind = match result {
        Value::Array(items) => {
            step["resultCount"] = json!(items.len());
            "array"
        }
        Value::Object(ref fields) => {
            collection_facts(step, &result);
            step["resultCount"] = json!(fields.len());
            "object"
        }
        Value::Null => "null",
        Value::Bool(_) => "boolean",
        Value::Number(_) => "number",
        Value::String(_) => "string",
    };
    step["resultType"] = json!(kind);
}

// Count only recognizable response collections. Parent and child clients
// share these units. Unknown shapes retain their generic field/item count.
// Never forward a result key, ID, cursor, record or free-form string.
fn collection_facts(step: &mut Value, body: &Value) {
    fn more(v: &Value) -> bool {
        [
            "has_more",
            "hasMore",
            "hasNextPage",
            "incomplete_search",
            "truncated",
            "page_limit_reached",
        ]
        .iter()
        .any(|k| v[*k] == true)
            || [
                "next_cursor",
                "nextCursor",
                "next_page_token",
                "nextPageToken",
            ]
            .iter()
            .any(|k| v[*k].as_str().is_some_and(|s| !s.is_empty()))
    }
    let content = if body["results"].is_object() {
        &body["results"]
    } else {
        body
    };
    let mut paged = more(body) || more(content) || more(&content["pageInfo"]);
    let mut counts = vec![];
    for (kind, keys) in [
        ("rows", &["rows", "values", "raw_values"][..]),
        ("tabs", &["sheets", "tabs"]),
        ("issues", &["issues"]),
        ("documents", &["documents"]),
        ("files", &["files"]),
        ("messages", &["messages"]),
        ("events", &["events"]),
        ("records", &["records"]),
        ("results", &["results", "matches"]),
        ("errors", &["errors"]),
    ] {
        for &key in keys {
            let list = &content[key];
            let Some(values) = list.as_array().or_else(|| list["nodes"].as_array()) else {
                continue;
            };
            if key == "values" && values.first().is_some_and(|v| !v.is_array()) {
                continue;
            }
            let unit = if key == "values" && content["majorDimension"] == "COLUMNS" {
                "columns"
            } else {
                kind
            };
            counts.push(json!({"kind":unit, "count":values.len()}));
            paged |= more(&list["pageInfo"]);
            break;
        }
    }
    if !counts.is_empty() {
        step["metrics"] = Value::Array(counts);
    }
    if paged {
        step["hasMore"] = json!(true);
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    /// The cut text and its ellipsis.
    const DETAIL_LIMIT: usize = 2_001;

    #[test]
    fn child_result_facts_exclude_values_logs_and_partial_results() {
        for (name, text, want) in [
            (
                "execute",
                "[\"private\", 2]\n\nlogs:\nprivate",
                json!({"resultType":"array","resultCount":2}),
            ),
            (
                "execute",
                r#"{"private":"private"}"#,
                json!({"resultType":"object","resultCount":1}),
            ),
            (
                "execute",
                "Warning: truncated output (original token count: 3072)\n[]",
                json!({"truncatedFromTokens":3072}),
            ),
            ("execute", "{partial", json!({})),
            (
                "execute",
                r#"{"results":{"messages":[{"text":"private"},{"text":"private"}],"next_cursor":"private"}}"#,
                json!({"resultType":"object","resultCount":1,"metrics":[{"kind":"messages","count":2}],"hasMore":true}),
            ),
            (
                "execute",
                r#"{"issues":{"nodes":[],"pageInfo":{"hasNextPage":true}},"rows":[[]],"raw_values":[[]],"private":"private"}"#,
                json!({"resultType":"object","resultCount":4,"metrics":[{"kind":"rows","count":1},{"kind":"issues","count":0}],"hasMore":true}),
            ),
            (
                "execute",
                r#"{"values":["private"],"has_more":"private","nextPageToken":""}"#,
                json!({"resultType":"object","resultCount":3}),
            ),
            (
                "search",
                r#"{"results":[],"next":"private"}"#,
                json!({"resultCount":0}),
            ),
            ("load", "private", json!({})),
        ] {
            let mut step = json!({"name":name});
            result_facts(&mut step, text);
            step.as_object_mut().unwrap().remove("name");
            assert_eq!(step, want);
        }
    }

    #[test]
    fn job_names_are_one_short_line_without_credentials() {
        assert_eq!(super::job_title(Some("Thread-research")), "Thread research");
        assert_eq!(super::job_title(Some("code reviewer")), "Code review");
        assert_eq!(super::job_title(Some("Animation")), "Animation");
        assert_eq!(
            super::job_title(Some("  payout_path\n\u{7}reviewer ")),
            "Payout path reviewer"
        );
        assert_eq!(
            super::job_title(Some("check ghp_abcdefghijklmnop1234")),
            "Check [redacted]"
        );
        assert_eq!(super::job_title(Some(&"é".repeat(90))).chars().count(), 49);
        for input in [None, Some(""), Some(" \n")] {
            assert_eq!(super::job_title(input), "Agent");
        }
    }

    #[test]
    fn long_details_are_cut_and_a_failed_child_says_why() {
        let mut projector = Projector::new("s", "chat");
        projector.project(&Entry {
            seq: 1,
            request_id: Some("turn"),
            created_at_ms: 1,
            body: &json!({"type":"running"}),
        });
        let event = |kind: &str, payload: Value| json!({"type":"event","id":1,"event":{"type":kind,"payload":payload}});
        let long = "word ".repeat(9_000);
        let agent = [
            json!({"type":"added","agent":{"id":1,"role":"Animation","task":long}}),
            json!({"type":"status","id":1,"status":{"state":"running"}}),
            event(
                "reasoning.summary.delta",
                json!({"text":"dropped by the retry"}),
            ),
            event("model.attempt.retrying", json!({})),
            event("reasoning.summary.delta", json!({"text":long})),
            event(
                "tool.call",
                json!({"call_id":"c","tool":"web_fetch","arguments":{"url":long}}),
            ),
            event(
                "tool.result",
                json!({"call_id":"c","tool":"web_fetch","status":"cancelled"}),
            ),
            json!({"type":"completion","id":1,"status":{"state":"failed","error":"out of quota"}}),
        ]
        .iter()
        .enumerate()
        .flat_map(|(i, update)| {
            projector.project(&Entry {
                seq: i as u64 + 2,
                request_id: None,
                created_at_ms: 2,
                body: &json!({"source":"subagent","update":update}),
            })
        })
        .last()
        .map(|e| serde_json::from_str::<Value>(&e.data).unwrap()["params"]["item"]["agent"].take())
        .unwrap();
        let size = |v: &Value| v.as_str().unwrap().chars().count();
        assert!((1_990..=DETAIL_LIMIT).contains(&size(&agent["task"])));
        let steps = agent["trace"].as_array().unwrap();
        let thoughts = steps
            .iter()
            .filter(|s| s["kind"] == "thinking" && s.get("text").is_some());
        assert_eq!(
            thoughts.map(|s| size(&s["text"])).collect::<Vec<_>>(),
            [size(&agent["task"])]
        );
        let tools = steps
            .iter()
            .filter(|s| s["kind"] == "tool")
            .collect::<Vec<_>>();
        assert!(size(&tools[0]["input"]) <= DETAIL_LIMIT);
        assert_eq!(tools[1]["error"], "the tool call was cancelled");
        assert_eq!(steps.last().unwrap()["text"], "out of quota");
    }

    #[test]
    fn nested_auto_activity_survives_replay_without_private_fields_or_credentials() {
        let events = vec![
            json!({"type":"added","agent":{"id":24,"role":"payout_watcher","task":"Watch it","workspace":"private"}}),
            json!({"type":"status","id":24,"status":{"state":"running"}}),
            json!({"type":"added","agent":{"id":30,"parent":24,"role":"Issue_reviewer","task":"Review OPS-412 with token=private1"}}),
            json!({"type":"status","id":30,"status":{"state":"running"}}),
            json!({"type":"event","id":30,"event":{"type":"model.call.started","payload":{"model":"gpt-6.3-astra","effort":"medium","prompt_cache_key":"private"}}}),
            json!({"type":"event","id":30,"event":{"type":"reasoning.summary.delta","payload":{"text":"Compare the Bearer pri"}}}),
            json!({"type":"event","id":30,"event":{"type":"reasoning.summary.delta","payload":{"text":"vate123 replies."}}}),
            json!({"type":"event","id":30,"event":{"type":"assistant.message","payload":{"text":"private"}}}),
            json!({"type":"event","id":30,"event":{"type":"model.call.completed","payload":{"duration_ns":345678901,"usage":{
                "input_tokens":150,"output_tokens":40,"output_tokens_details":{"reasoning_tokens":20,"private":"private"}}}}}),
            json!({"type":"event","id":30,"event":{"type":"tool.call","payload":{"call_id":"private","tool":"centaur_execute","arguments":{"code":"slack.search({api_key: 'private'})","credentials":"user"}}}}),
            json!({"type":"event","id":30,"event":{"type":"tool.result","payload":{"call_id":"private","tool":"centaur_execute","status":"completed","duration_ns":21789000,
                "result":{"success":true,"output":"{\"password\":\"private\",\"hits\":2}","metadata":{"calls":[{"tool":"slack.search","ok":true,"ms":16,"output":"private"},{"tool":"invalid.private.input","ok":false,"ms":1}]}}}}}),
            json!({"type":"event","id":30,"event":{"type":"tool.call","payload":{"tool":"fs_read","call_id":"private2","arguments":{"path":"notes.md"}}}}),
            json!({"type":"event","id":30,"event":{"type":"tool.call","payload":{"tool":"spawn_agent","call_id":"private","arguments":"private"}}}),
            json!({"type":"event","id":30,"event":{"type":"tool.result","payload":{"tool":"fs_read","call_id":"private2","status":"failed","result":"notes.md: no such file"}}}),
            json!({"type":"event","id":30,"event":{"type":"tool.call","payload":{"tool":crate::user_input::NAME,"call_id":"private3","arguments":"private"}}}),
            json!({"type":"completion","id":30,"status":{"state":"completed","output":"Two replies match."}}),
            json!({"type":"event","id":30,"event":{"type":"tool.call","payload":{"tool":"centaur_execute","call_id":"late"}}}),
            json!({"type":"status","id":24,"status":{"state":"interrupted","error":"private"}}),
        ];
        let replay = |turn: &str| {
            let mut projector = Projector::new("s", "chat");
            projector.project(&Entry {
                seq: 1,
                request_id: Some(turn),
                created_at_ms: 1,
                body: &json!({"type":"running"}),
            });
            events
                .iter()
                .enumerate()
                .flat_map(|(i, update)| {
                    projector.project(&Entry {
                        seq: i as u64 + 2,
                        request_id: None,
                        created_at_ms: 1000 + i as u64,
                        body: &json!({"source":"subagent","update":update}),
                    })
                })
                .map(|e| {
                    assert!(
                        !e.data
                            .replace("\"traceScope\":\"private\"", "")
                            .contains("private")
                    );
                    serde_json::from_str::<Value>(&e.data).unwrap()["params"]["item"]["agent"]
                        .take()
                })
                .collect::<Vec<_>>()
        };
        let frames = replay("first");
        assert_eq!(frames, replay("first"));
        assert_ne!(frames[0]["nodeId"], replay("second")[0]["nodeId"]);
        assert_eq!(frames.len(), 12);
        assert!(
            frames
                .iter()
                .filter(|a| a["state"] == "running")
                .all(|a| (1..=2).contains(&a["trace"].as_array().unwrap().len()))
        );
        let child = &frames[10];
        assert_eq!(child["parentId"], frames[0]["nodeId"]);
        assert_eq!(frames[0]["label"], "Payout watcher");
        assert_eq!(frames[0]["task"], "Watch it");
        assert_eq!(child["task"], "Review OPS-412 with token=[redacted]");
        assert_eq!(child["label"], "Issue review");
        assert_eq!(child["ordinal"], 2);
        assert_eq!(child["canSteer"], false);
        assert_eq!(child["state"], "completed");
        assert_eq!(frames[11]["state"], "cancelled");
        let steps = child["trace"].as_array().unwrap();
        assert!(
            steps
                .windows(2)
                .all(|s| s[1]["sequence"].as_u64() > s[0]["sequence"].as_u64())
        );
        assert_eq!(
            steps
                .iter()
                .map(|s| s["kind"].as_str().unwrap())
                .collect::<Vec<_>>(),
            [
                "started",
                "call",
                "thinking",
                "thinking",
                "drafting",
                "callEnd",
                "tool",
                "tool",
                "tool",
                "tool",
                "completed"
            ]
        );
        assert_eq!(steps[1]["model"], "Astra");
        assert!(steps[2].get("text").is_none());
        assert_eq!(steps[3]["text"], "Compare the Bearer [redacted] replies.");
        assert_eq!(steps[5]["reasoningTokens"], 20);
        assert_eq!(
            steps.iter().find(|s| s["kind"] == "tool").unwrap()["credentials"],
            "user"
        );
        assert_eq!(steps[5]["durationMs"], 345);
        assert_eq!(steps[6]["number"], steps[7]["number"]);
        assert_eq!(steps[6]["input"], "slack.search({api_key: '[redacted]'})");
        assert_eq!(steps[7]["output"], r#"{"password":"[redacted]","hits":2}"#);
        assert_eq!(steps[8]["name"], "fs_read");
        assert_eq!(steps[8]["input"], "notes.md");
        assert_eq!(steps[9]["error"], "notes.md: no such file");
        assert!(steps[9].get("output").is_none());
        assert_eq!(steps[10]["text"], "Two replies match.");
        assert_eq!(
            steps[7]["calls"],
            json!([{"tool":"slack.search","ok":true,"ms":16}])
        );
    }
}

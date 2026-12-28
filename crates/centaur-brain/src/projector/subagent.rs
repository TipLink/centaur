//! Auto keeps its ordinary root stream. Build each child's public timeline
//! from the durable log, without replaying its private event payloads.
use super::{DispatchStep as Step, Entry, Out, Projector, StreamEvent};
use serde_json::{Value, json};
use std::collections::HashMap;
use uuid::Uuid;

pub(super) struct Subagent {
    pub(super) owner: String,
    number: usize,
    title: &'static str,
    node: Uuid,
    parent: Option<Uuid>,
    running: bool,
    trace: Vec<Value>,
    calls: usize,
    thinking: bool,
    drafting: bool,
    retrying: bool,
    tools: HashMap<String, usize>,
}

// Role and task are arbitrary, private model output. Only emit a host-owned
// title on an exact role match. Never publish a fragment of the descriptor.
fn job_title(role: Option<&str>) -> &'static str {
    let role = role
        .unwrap_or_default()
        .trim()
        .to_ascii_lowercase()
        .replace(['_', '-'], " ");
    match role.as_str() {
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
        _ => "Agent",
    }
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
            // The descriptor (including task, role, raw IDs and workspace)
            // is private. Use a repeatable identity scoped to this execution.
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
                    node,
                    parent,
                    running: false,
                    trace: Vec::new(),
                    calls: 0,
                    thinking: false,
                    drafting: false,
                    retrying: false,
                    tools: HashMap::new(),
                },
            );
        }
        let Some(child) = self.subagent_turns.get_mut(&id) else {
            return vec![];
        };
        let Some(parent) = self.turns.get(&child.owner) else {
            return vec![];
        };
        let (state, mut step) = match kind {
            Some("status" | "completion") if child.running != start => match state {
                Some("running") => ("running", json!(Step::Started { sources: vec![] })),
                Some("completed") => ("completed", json!(Step::Completed { text: None })),
                Some("interrupted" | "closed") => ("cancelled", json!(Step::Cancelled)),
                Some("failed") => ("failed", json!(Step::Failed)),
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
        step["atMs"] = json!(entry.created_at_ms);
        step["sequence"] = json!(out.next_id());
        child.trace.push(step);
        let trace = if child.running {
            &child.trace[child.trace.len() - 1..]
        } else {
            &child.trace
        };
        let agent = json!({
            "mode":"auto","role":"subagent","nodeId":child.node,"parentId":child.parent,
            "label":child.title,"ordinal":child.number,"state":state,"canSteer":false,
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
            // A phase change, never the content of the model's reasoning.
            "reasoning.summary.delta" if !self.thinking => {
                self.thinking = true;
                Step::Thinking
            }
            "assistant.delta" | "assistant.message" if !self.drafting => {
                self.drafting = true;
                Step::Drafting
            }
            "model.attempt.retrying" if !self.retrying => {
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
        // No copied arguments, source text, untrusted tool names, questions,
        // errors, outputs, workspace paths, or coordination messages.
        let name = match payload["tool"].as_str()? {
            "centaur_execute" => "execute",
            "centaur_catalog_load" => "load",
            "centaur_catalog_search" => "search",
            "centaur_hand_checkout" => "checkout",
            "web_search" => "webSearch",
            "web_fetch" => "webFetch",
            _ => return None,
        };
        let id = payload["call_id"].as_str()?;
        let next = self.tools.len() + 1;
        let number = *self.tools.entry(id.to_owned()).or_insert(next);
        let mut step = json!({"kind":"tool","name":name,"number":number});
        if !done
            && name == "execute"
            && let Some(account @ ("user" | "bot")) = payload["arguments"]["credentials"].as_str()
        {
            step["credentials"] = json!(account);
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
            if step["ok"] == true && matches!(name, "execute" | "search" | "load") {
                result_facts(&mut step, &crate::translate::result_text(body));
            }
        }
        Some(step)
    }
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
    fn only_public_job_names_can_be_projected() {
        assert_eq!(super::job_title(Some("Thread-research")), "Thread research");
        assert_eq!(super::job_title(Some("code reviewer")), "Code review");
        for input in [
            None,
            Some(""),
            Some("reviewer: private"),
            Some("private researcher"),
            Some("review\\nprivate"),
        ] {
            assert_eq!(super::job_title(input), "Agent");
        }
    }

    #[test]
    fn nested_auto_activity_survives_replay_without_private_fields() {
        let events = vec![
            json!({"type":"added","agent":{"id":24,"role":"private","task":"private"}}),
            json!({"type":"status","id":24,"status":{"state":"running"}}),
            json!({"type":"added","agent":{"id":30,"parent":24,"role":"Issue_reviewer","task":"private"}}),
            json!({"type":"status","id":30,"status":{"state":"running"}}),
            json!({"type":"event","id":30,"event":{"type":"model.call.started","payload":{"model":"gpt-6.3-astra","effort":"medium","prompt_cache_key":"private"}}}),
            json!({"type":"event","id":30,"event":{"type":"reasoning.summary.delta","payload":{"text":"private"}}}),
            json!({"type":"event","id":30,"event":{"type":"reasoning.summary.delta","payload":{"text":"private more"}}}),
            json!({"type":"event","id":30,"event":{"type":"assistant.message","payload":{"text":"private"}}}),
            json!({"type":"event","id":30,"event":{"type":"model.call.completed","payload":{"duration_ns":345678901,"usage":{
                "input_tokens":150,"output_tokens":40,"output_tokens_details":{"reasoning_tokens":20,"private":"private"}}}}}),
            json!({"type":"event","id":30,"event":{"type":"tool.call","payload":{"call_id":"private","tool":"centaur_execute","arguments":{"code":"private","credentials":"user"}}}}),
            json!({"type":"event","id":30,"event":{"type":"tool.result","payload":{"call_id":"private","tool":"centaur_execute","status":"completed","duration_ns":21789000,
                "result":{"success":true,"output":"private","metadata":{"calls":[{"tool":"slack.search","ok":true,"ms":16,"output":"private"},{"tool":"invalid.private.input","ok":false,"ms":1}]}}}}}),
            json!({"type":"event","id":30,"event":{"type":"tool.call","payload":{"tool":"private","call_id":"private"}}}),
            json!({"type":"event","id":30,"event":{"type":"tool.call","payload":{"tool":"spawn_agent","call_id":"private","arguments":"private"}}}),
            json!({"type":"completion","id":30,"status":{"state":"completed","output":"private"}}),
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
                    assert!(!e.data.contains("private"));
                    serde_json::from_str::<Value>(&e.data).unwrap()["params"]["item"]["agent"]
                        .take()
                })
                .collect::<Vec<_>>()
        };
        let frames = replay("first");
        assert_eq!(frames, replay("first"));
        assert_ne!(frames[0]["nodeId"], replay("second")[0]["nodeId"]);
        assert_eq!(frames.len(), 10);
        assert!(
            frames
                .iter()
                .filter(|a| a["state"] == "running")
                .all(|a| a["trace"].as_array().unwrap().len() == 1)
        );
        let child = &frames[8];
        assert_eq!(child["parentId"], frames[0]["nodeId"]);
        assert_eq!(frames[0]["label"], "Agent");
        assert_eq!(child["label"], "Issue review");
        assert_eq!(child["ordinal"], 2);
        assert_eq!(child["canSteer"], false);
        assert_eq!(child["state"], "completed");
        assert_eq!(frames[9]["state"], "cancelled");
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
                "drafting",
                "callEnd",
                "tool",
                "tool",
                "completed"
            ]
        );
        assert_eq!(steps[1]["model"], "Astra");
        assert_eq!(steps[4]["reasoningTokens"], 20);
        assert_eq!(
            steps.iter().find(|s| s["kind"] == "tool").unwrap()["credentials"],
            "user"
        );
        assert_eq!(steps[4]["durationMs"], 345);
        assert_eq!(steps[5]["number"], steps[6]["number"]);
        assert_eq!(
            steps[6]["calls"],
            json!([{"tool":"slack.search","ok":true,"ms":16}])
        );
    }
}

mod support;

use std::collections::HashMap;
use std::io::{BufRead, BufReader, Read, Write};
use std::path::{Path, PathBuf};
use std::process::{Child, ChildStdin, Command, ExitStatus, Stdio};
use std::sync::mpsc::{self, Receiver, RecvTimeoutError};
use std::thread::{self, JoinHandle};
use std::time::{Duration, Instant};

use serde_json::{Value, json};
use uuid::Uuid;

use support::write_executable;

const LONG_PROMPT: &str = "Write exactly 24 lines. Each line must be 'LONG_STREAM_DELTA_LINE_N: abcdefghijklmnopqrstuvwxyz 0123456789' where N is 01 through 24. Do not use markdown, bullets, tools, or extra text.";

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Harness {
    ClaudeCode,
    Amp,
    Codex,
}

impl Harness {
    fn name(self) -> &'static str {
        match self {
            Self::ClaudeCode => "claude-code",
            Self::Amp => "amp",
            Self::Codex => "codex",
        }
    }

    fn args(self) -> &'static [&'static str] {
        match self {
            Self::ClaudeCode => &["claude-code", "--mode", "jsonrpc"],
            Self::Amp => &["amp", "--mode", "jsonrpc"],
            Self::Codex => &["codex", "--mode", "jsonrpc"],
        }
    }

    fn blocks_args(self) -> &'static [&'static str] {
        match self {
            Self::ClaudeCode => &["claude-code"],
            Self::Amp => &["amp"],
            Self::Codex => &["codex"],
        }
    }

    fn command_override_env(self) -> Option<&'static str> {
        match self {
            Self::ClaudeCode => Some("CENTAUR_CLAUDE_APP_BRIDGE_COMMAND"),
            Self::Amp => Some("CENTAUR_AMP_APP_BRIDGE_COMMAND"),
            Self::Codex => None,
        }
    }

    fn thread_start_params(self) -> Value {
        match self {
            Self::ClaudeCode => {
                let model = std::env::var("CENTAUR_REAL_CLAUDE_MODEL")
                    .or_else(|_| std::env::var("CLAUDE_MODEL"))
                    .unwrap_or_else(|_| "sonnet".to_string());
                json!({ "model": model })
            }
            Self::Amp => {
                let model = std::env::var("AMP_MODE").unwrap_or_else(|_| "deep".to_string());
                json!({ "model": model })
            }
            Self::Codex => {
                let mut params = json!({
                    "approvalPolicy": "never",
                    "sandbox": "danger-full-access",
                });
                let model = std::env::var("CODEX_SMOKE_MODEL")
                    .or_else(|_| std::env::var("CODEX_MODEL"))
                    .ok();
                if let Some(model) = model {
                    params["model"] = Value::String(model);
                }
                params
            }
        }
    }
}

#[test]
fn fake_claude_app_server_streams_codex_v2_notifications() {
    let fake_claude = concat!(
        "printf '%s\\n' ",
        "'{\"type\":\"system\",\"subtype\":\"init\",\"session_id\":\"claude-session\"}' ",
        "'{\"type\":\"assistant\",\"is_partial\":true,\"message\":{\"id\":\"msg_1\",\"content\":[{\"type\":\"text\",\"text\":\"hel\"}]}}' ",
        "'{\"type\":\"assistant\",\"is_partial\":true,\"message\":{\"id\":\"msg_1\",\"content\":[{\"type\":\"text\",\"text\":\"hello\"}]}}' ",
        "'{\"type\":\"assistant\",\"is_partial\":false,\"message\":{\"id\":\"msg_1\",\"content\":[{\"type\":\"text\",\"text\":\"hello\"}]}}' ",
        "'{\"type\":\"result\",\"subtype\":\"success\",\"result\":\"hello\"}'"
    );

    let run = run_bridge_turn(BridgeTurnConfig {
        harness: Harness::ClaudeCode,
        command_override: Some(fake_claude.to_string()),
        prompt: "say hello".to_string(),
        timeout: Duration::from_secs(10),
    });

    assert_completed_turn(&run.turn);
    assert_eq!(run.turn.text_from_deltas, "hello");
    assert_codex_v2_turn(&run.turn);
}

const QUESTION_CLI: &str = r#"#!/usr/bin/env python3
import json, os, sys
claude = os.environ['FAKE_QUESTION_HARNESS'] == 'claude-code'
turn = 0
with open(os.environ['FAKE_QUESTION_LOG']+'.requests','a') as log: log.write(json.dumps({'argv':sys.argv[1:]})+'\n')
def emit(value):
    print(json.dumps(value), flush=True)
def finished():
    if claude:
        emit({'type':'assistant','message':{'id':'answer-'+str(turn),'role':'assistant','content':[{'type':'text','text':'Continued original task'}],'stop_reason':'end_turn'}})
        emit({'type':'result','subtype':'success','result':'Continued original task'})
    else:
        emit({'method':'turn/completed','params':{'threadId':'question-thread','turn':{'id':'turn-'+str(turn),'items':[],'status':'completed','error':None}}})
for line in sys.stdin:
    value = json.loads(line)
    with open(os.environ['FAKE_QUESTION_LOG']+'.requests','a') as log: log.write(json.dumps(value)+'\n')
    method = value.get('method')
    if method == 'initialize': emit({'id':value['id'],'result':{}})
    elif method in ('thread/start','thread/resume'):
        emit({'id':value['id'],'result':{'thread':{'id':'question-thread'},'model':'fake'}})
    elif (claude and value.get('type') == 'user') or method == 'turn/start':
        turn += 1
        question = {'header':'Project','question':'Which project?','options':[{'label':'Alpha','description':'First fit'},{'label':'Beta','description':'Second fit'}],'multiSelect':False}
        if 'missing header' in line:
            del question['header']
        if claude:
            emit({'type':'control_request','request_id':'native-reused-id','request':{'subtype':'can_use_tool','tool_name':'AskUserQuestion','tool_use_id':'tool-'+str(turn),'input':{'questions':[question]}}})
        else:
            question['id'] = 'project'
            # Exercise requests that arrive before the turn/start response.
            emit({'id':7,'method':'item/tool/requestUserInput','params':{'threadId':'question-thread','turnId':'turn-'+str(turn),'itemId':'tool-'+str(turn),'isBlocking':False,'questions':[question]}})
            emit({'id':value['id'],'result':{'turn':{'id':'turn-'+str(turn)}}})
    elif (claude and value.get('type') == 'control_response') or (('result' in value or 'error' in value) and value.get('id') == 7):
        with open(os.environ['FAKE_QUESTION_LOG'],'a') as log: log.write(json.dumps(value)+'\n')
        finished()
    elif method == 'turn/interrupt':
        emit({'id':value['id'],'result':{}})
        emit({'method':'turn/completed','params':{'threadId':'question-thread','turn':{'id':'turn-'+str(turn),'items':[],'status':'interrupted','error':None}}})
"#;

fn question_bridge(harness: Harness) -> (BridgeProcess, PathBuf, PathBuf) {
    let script = temp_path("native-question-cli.py");
    let log = temp_path("native-question-responses.jsonl");
    write_executable(&script, QUESTION_CLI);
    let process = BridgeProcess::spawn_harness_blocks_envs(
        harness,
        Some(format!("python3 {}", script.display())),
        Some(("CODEX_BIN", script.to_str().unwrap())),
        &[
            ("FAKE_QUESTION_HARNESS", harness.name()),
            ("FAKE_QUESTION_LOG", log.to_str().unwrap()),
        ],
    );
    (process, script, log)
}

fn read_question_method(process: &mut BridgeProcess, method: &str) -> Value {
    let deadline = Instant::now() + Duration::from_secs(10);
    loop {
        let value = process.read_json(deadline);
        if value["method"] == method {
            return value;
        }
    }
}

fn assert_native_questions_resume_once(harness: Harness) {
    let (mut process, script, log) = question_bridge(harness);
    let mut previous = Value::Null;
    for execution in ["execution-1", "execution-2"] {
        process.send(json!({"type":"user","text":"Create the ticket and PR", "trace_metadata":{"execution_id":execution,"supports_user_input":true}}));
        let request = read_question_method(&mut process, "item/tool/requestUserInput");
        assert_eq!(
            request["params"]["isBlocking"],
            matches!(harness, Harness::ClaudeCode)
        );
        assert_eq!(request["id"], request["params"]["requestId"]);
        assert_ne!(request["id"], previous["request_id"]);
        let question_id = request["params"]["questions"][0]["id"].as_str().unwrap();
        let answer = json!({"type":"user_input_response","request_id":request["id"],"execution_id":execution,"answers":{question_id:{"answers":["Custom project"]}}});
        let mut wrong_execution = answer.clone();
        wrong_execution["execution_id"] = json!("other-execution");
        process.send(wrong_execution);
        if !previous.is_null() {
            previous["execution_id"] = json!(execution);
            process.send(previous.clone());
            let stale = read_question_method(&mut process, "serverRequest/resolved");
            assert_eq!(stale["params"]["requestId"], previous["request_id"]);
            assert_eq!(stale["params"]["reason"], "cancelled");
        }
        process.send(answer.clone());
        process.send(answer.clone());
        let resolved = read_question_method(&mut process, "serverRequest/resolved");
        assert_eq!(resolved["params"]["requestId"], request["id"]);
        let terminal = read_question_method(&mut process, "turn/completed");
        assert_eq!(terminal["params"]["turn"]["status"], "completed");
        previous = answer;
    }
    process.finish_successfully();
    let responses = read_requests(&log);
    assert_eq!(
        responses.len(),
        2,
        "duplicate/stale answer reached native CLI"
    );
    for response in responses {
        let native_answers = if matches!(harness, Harness::ClaudeCode) {
            assert_eq!(response["response"]["response"]["behavior"], "allow");
            response["response"]["response"]["updatedInput"]["answers"]["Which project?"].clone()
        } else {
            response["result"]["answers"]["project"]["answers"][0].clone()
        };
        assert_eq!(native_answers, "Custom project");
    }
    let _ = std::fs::remove_file(format!("{}.requests", log.display()));
    let _ = std::fs::remove_file(script);
    let _ = std::fs::remove_file(log);
}

#[test]
fn codex_question_capability_change_resumes_the_same_thread() {
    let (mut process, script, log) = question_bridge(Harness::Codex);
    process.send(json!({"type":"user","text":"Interactive task","trace_metadata":{"execution_id":"first","supports_user_input":true}}));
    let question = read_question_method(&mut process, "item/tool/requestUserInput");
    process.send(json!({"type":"user_input_response","request_id":question["id"],"execution_id":"first","answers":{"project":{"answers":["Alpha"]}}}));
    read_question_method(&mut process, "turn/completed");
    process.send(json!({"type":"user","text":"Continue without UI","trace_metadata":{"execution_id":"second","supports_user_input":false}}));
    read_question_method(&mut process, "turn/completed");
    process.finish_successfully();
    let requests_path = PathBuf::from(format!("{}.requests", log.display()));
    let requests = read_requests(&requests_path);
    assert_eq!(
        requests
            .iter()
            .filter(|request| request["method"] == "thread/start")
            .count(),
        1
    );
    let resume = requests
        .iter()
        .find(|request| request["method"] == "thread/resume")
        .expect("capability change must resume context");
    assert_eq!(resume["params"]["threadId"], "question-thread");
    let turns: Vec<_> = requests
        .iter()
        .filter(|request| request["method"] == "turn/start")
        .collect();
    assert_eq!(turns.len(), 2);
    assert!(
        turns[0]["params"]["input"][0]["text"]
            .as_str()
            .is_some_and(|text| text.contains("native question tool"))
    );
    assert_eq!(turns[0]["params"]["input"][1]["text"], "Interactive task");
    assert_eq!(turns[1]["params"]["input"].as_array().unwrap().len(), 1);
    assert_eq!(
        turns[1]["params"]["input"][0]["text"],
        "Continue without UI"
    );
    assert!(
        requests
            .iter()
            .all(|request| request["params"].get("developerInstructions").is_none())
    );
    let launches = requests
        .iter()
        .filter_map(|request| request["argv"].as_array())
        .collect::<Vec<_>>();
    assert_eq!(launches.len(), 2);
    assert!(launches[0].contains(&json!("features.default_mode_request_user_input=true")));
    assert!(launches[1].contains(&json!("features.default_mode_request_user_input=false")));
    let _ = std::fs::remove_file(script);
    let _ = std::fs::remove_file(log);
    let _ = std::fs::remove_file(requests_path);
}

#[test]
fn fake_claude_native_questions_resume_once_and_reject_stale_answers() {
    assert_native_questions_resume_once(Harness::ClaudeCode);
}

#[test]
fn fake_codex_native_questions_resume_once_and_reject_stale_answers() {
    assert_native_questions_resume_once(Harness::Codex);
}

#[test]
fn native_questions_are_cancelled_when_the_turn_is_interrupted() {
    for harness in [Harness::ClaudeCode, Harness::Codex] {
        let (mut process, script, log) = question_bridge(harness);
        process.send(json!({"type":"user","text":"Ask a question", "trace_metadata":{"execution_id":"execution","supports_user_input":true}}));
        let question = read_question_method(&mut process, "item/tool/requestUserInput");
        process.send(json!({"type":"interrupt"}));
        let resolved = read_question_method(&mut process, "serverRequest/resolved");
        assert_eq!(resolved["params"]["requestId"], question["id"]);
        assert_eq!(resolved["params"]["reason"], "cancelled");
        assert_eq!(
            read_question_method(&mut process, "turn/completed")["params"]["turn"]["status"],
            "interrupted"
        );
        process.finish_successfully();
        assert!(!log.exists(), "interruption answered the native tool");
        let _ = std::fs::remove_file(format!("{}.requests", log.display()));
        let _ = std::fs::remove_file(script);
    }
}

#[test]
fn native_questions_are_denied_when_the_ingress_has_not_opted_in() {
    assert_native_questions_denied(json!({
        "type": "user",
        "text": "Unattended task",
        "trace_metadata": {"execution_id": "execution"}
    }));
}

#[test]
fn native_questions_still_require_a_header_when_the_ingress_opts_in() {
    assert_native_questions_denied(json!({
        "type": "user",
        "text": "missing header",
        "trace_metadata": {"execution_id": "execution", "supports_user_input": true}
    }));
}

fn assert_native_questions_denied(input: Value) {
    for harness in [Harness::ClaudeCode, Harness::Codex] {
        let (mut process, script, log) = question_bridge(harness);
        process.send(input.clone());
        assert_eq!(
            read_question_method(&mut process, "turn/completed")["params"]["turn"]["status"],
            "completed"
        );
        let output = process.finish_successfully();
        assert!(
            !output
                .iter()
                .any(|line| line.contains("item/tool/requestUserInput"))
        );
        let responses = read_requests(&log);
        assert_eq!(responses.len(), 1);
        if matches!(harness, Harness::ClaudeCode) {
            assert_eq!(responses[0]["response"]["response"]["behavior"], "deny");
        } else {
            assert_eq!(responses[0]["error"]["code"], -32000);
        }
        let _ = std::fs::remove_file(format!("{}.requests", log.display()));
        let _ = std::fs::remove_file(script);
        let _ = std::fs::remove_file(log);
    }
}

#[test]
fn fake_claude_app_server_completes_on_stop_sequence_without_result() {
    let fake_claude = concat!(
        "printf '%s\\n' ",
        "'{\"type\":\"system\",\"subtype\":\"init\",\"session_id\":\"claude-session\"}' ",
        "'{\"type\":\"stream_event\",\"event\":{\"type\":\"message_start\",\"message\":{\"id\":\"msg_1\",\"stop_reason\":null,\"content\":[]}}}' ",
        "'{\"type\":\"stream_event\",\"event\":{\"type\":\"content_block_start\",\"index\":0,\"content_block\":{\"type\":\"text\",\"text\":\"\"}}}' ",
        "'{\"type\":\"stream_event\",\"event\":{\"type\":\"content_block_delta\",\"index\":0,\"delta\":{\"type\":\"text_delta\",\"text\":\"fable answer\"}}}' ",
        "'{\"type\":\"assistant\",\"message\":{\"id\":\"msg_1\",\"stop_reason\":null,\"content\":[{\"type\":\"text\",\"text\":\"fable answer\"}]}}' ",
        "'{\"type\":\"stream_event\",\"event\":{\"type\":\"message_delta\",\"delta\":{\"stop_reason\":\"stop_sequence\"}}}'"
    );

    let run = run_bridge_turn(BridgeTurnConfig {
        harness: Harness::ClaudeCode,
        command_override: Some(fake_claude.to_string()),
        prompt: "say hello".to_string(),
        timeout: Duration::from_secs(10),
    });

    assert_completed_turn(&run.turn);
    assert_eq!(run.turn.text_from_deltas, "fable answer");
    assert_codex_v2_turn(&run.turn);
}

#[test]
fn fake_claude_completes_on_terminal_stop_while_process_outlives_the_turn() {
    // The real CLI does not exit after a turn — harness-server keeps it (and
    // its stdin) alive for the next one. When the stream stops at the
    // message_delta stop reason with no trailing `result`, the settle window
    // must complete the turn instead of waiting on the live process forever
    // (the fable "thinking..." hang).
    let fake_claude = concat!(
        "printf '%s\\n' ",
        "'{\"type\":\"system\",\"subtype\":\"init\",\"session_id\":\"claude-session\"}' ",
        "'{\"type\":\"stream_event\",\"event\":{\"type\":\"message_start\",\"message\":{\"id\":\"msg_1\",\"stop_reason\":null,\"content\":[]}}}' ",
        "'{\"type\":\"stream_event\",\"event\":{\"type\":\"content_block_start\",\"index\":0,\"content_block\":{\"type\":\"text\",\"text\":\"\"}}}' ",
        "'{\"type\":\"stream_event\",\"event\":{\"type\":\"content_block_delta\",\"index\":0,\"delta\":{\"type\":\"text_delta\",\"text\":\"fable answer\"}}}' ",
        "'{\"type\":\"assistant\",\"message\":{\"id\":\"msg_1\",\"stop_reason\":null,\"content\":[{\"type\":\"text\",\"text\":\"fable answer\"}]}}' ",
        "'{\"type\":\"stream_event\",\"event\":{\"type\":\"message_delta\",\"delta\":{\"stop_reason\":\"end_turn\"}}}'",
        "; sleep 60"
    );

    let run = run_bridge_turn(BridgeTurnConfig {
        harness: Harness::ClaudeCode,
        command_override: Some(fake_claude.to_string()),
        prompt: "say hello".to_string(),
        timeout: Duration::from_secs(10),
    });

    assert_completed_turn(&run.turn);
    assert_eq!(run.turn.text_from_deltas, "fable answer");
    assert_codex_v2_turn(&run.turn);
}

#[test]
fn fake_claude_trailing_result_settles_the_turn_and_does_not_poison_the_next() {
    // The native `result` trails the message_delta stop reason in real CLI
    // output. The stop must not complete the turn so eagerly that the result
    // is left buffered, where the next turn would read it as its own instant
    // terminal and complete with no content.
    let fake_claude = concat!(
        "printf '%s\\n' '{\"type\":\"system\",\"subtype\":\"init\",\"session_id\":\"claude-session\"}'; ",
        "IFS= read -r _; ",
        "printf '%s\\n' ",
        "'{\"type\":\"stream_event\",\"event\":{\"type\":\"message_start\",\"message\":{\"id\":\"msg_1\",\"stop_reason\":null,\"content\":[]}}}' ",
        "'{\"type\":\"stream_event\",\"event\":{\"type\":\"content_block_start\",\"index\":0,\"content_block\":{\"type\":\"text\",\"text\":\"\"}}}' ",
        "'{\"type\":\"stream_event\",\"event\":{\"type\":\"content_block_delta\",\"index\":0,\"delta\":{\"type\":\"text_delta\",\"text\":\"first answer\"}}}' ",
        "'{\"type\":\"assistant\",\"message\":{\"id\":\"msg_1\",\"stop_reason\":null,\"content\":[{\"type\":\"text\",\"text\":\"first answer\"}]}}' ",
        "'{\"type\":\"stream_event\",\"event\":{\"type\":\"message_delta\",\"delta\":{\"stop_reason\":\"end_turn\"}}}' ",
        "'{\"type\":\"stream_event\",\"event\":{\"type\":\"message_stop\"}}' ",
        "'{\"type\":\"result\",\"subtype\":\"success\",\"result\":\"first answer\"}'; ",
        "IFS= read -r _; ",
        "printf '%s\\n' ",
        "'{\"type\":\"assistant\",\"is_partial\":false,\"message\":{\"id\":\"msg_2\",\"content\":[{\"type\":\"text\",\"text\":\"second answer\"}]}}' ",
        "'{\"type\":\"result\",\"subtype\":\"success\",\"result\":\"second answer\"}'; ",
        "sleep 60"
    );

    let run = run_bridge_two_turns(BridgeTwoTurnConfig {
        harness: Harness::ClaudeCode,
        command_override: Some(fake_claude.to_string()),
        first_prompt: "first".to_string(),
        second_prompt: "second".to_string(),
        timeout: Duration::from_secs(10),
    });

    assert_completed_turn(&run.turns[0]);
    assert_eq!(run.turns[0].text_from_deltas, "first answer");
    assert_completed_turn(&run.turns[1]);
    assert_eq!(run.turns[1].text_from_deltas, "second answer");
}

#[test]
fn fake_claude_background_agent_follow_up_completes_the_turn() {
    background_task_follow_up("Agent", "local_agent", json!({}));
}

#[test]
fn fake_claude_monitor_follow_up_completes_the_turn() {
    background_task_follow_up("Monitor", "local_bash", json!({}));
}

#[test]
fn fake_claude_bounded_background_command_delivers_follow_up_in_the_original_turn() {
    background_task_follow_up(
        "Bash",
        "local_bash",
        json!({"command":"sleep 3", "run_in_background":true, "timeout":60000}),
    );
}

fn background_task_follow_up(tool: &str, task_type: &str, input: Value) {
    // Claude Code ends the launching turn with its own `result`, then runs a
    // follow-up turn once the background agent notifies (here after 3s, longer
    // than the settle window). The follow-up's answer belongs to this turn.
    let fake_claude = concat!(
        "printf '%s\\n' '{\"type\":\"system\",\"subtype\":\"init\",\"session_id\":\"claude-session\"}'; ",
        "IFS= read -r _; ",
        "printf '%s\\n' ",
        "'{\"type\":\"assistant\",\"message\":{\"id\":\"msg_launch\",\"content\":[{\"type\":\"tool_use\",\"id\":\"toolu_launch\",\"name\":\"__TOOL__\",\"input\":__INPUT__}]}}' ",
        "'{\"type\":\"system\",\"subtype\":\"task_started\",\"task_id\":\"a1\",\"tool_use_id\":\"toolu_launch\",\"description\":\"Research\",\"is_backgrounded\":true,\"task_type\":\"__TASK_TYPE__\"}' ",
        "'{\"type\":\"user\",\"message\":{\"content\":[{\"type\":\"tool_result\",\"tool_use_id\":\"toolu_launch\",\"content\":\"Background task started.\"}]}}' ",
        "'{\"type\":\"stream_event\",\"event\":{\"type\":\"message_start\",\"message\":{\"id\":\"msg_1\",\"content\":[]}}}' ",
        "'{\"type\":\"assistant\",\"message\":{\"id\":\"msg_1\",\"content\":[{\"type\":\"text\",\"text\":\"Started research.\"}]}}' ",
        "'{\"type\":\"stream_event\",\"event\":{\"type\":\"message_delta\",\"delta\":{\"stop_reason\":\"end_turn\"}}}' ",
        "'{\"type\":\"result\",\"subtype\":\"success\",\"result\":\"Started research.\"}'; ",
        "sleep 3; printf '%s\\n' ",
        "'{\"type\":\"system\",\"subtype\":\"task_notification\",\"task_id\":\"a1\",\"status\":\"completed\",\"summary\":\"found it\"}' ",
        "'{\"type\":\"stream_event\",\"event\":{\"type\":\"message_start\",\"message\":{\"id\":\"msg_2\",\"content\":[]}}}' ",
        "'{\"type\":\"assistant\",\"message\":{\"id\":\"msg_2\",\"content\":[{\"type\":\"text\",\"text\":\"The answer.\"}]}}' ",
        "'{\"type\":\"stream_event\",\"event\":{\"type\":\"message_delta\",\"delta\":{\"stop_reason\":\"end_turn\"}}}' ",
        "'{\"type\":\"result\",\"subtype\":\"success\",\"result\":\"The answer.\"}'; ",
        "sleep 60"
    )
    .replace("__TOOL__", tool)
    .replace("__TASK_TYPE__", task_type)
    .replace("__INPUT__", &input.to_string());

    let run = run_bridge_turn(BridgeTurnConfig {
        harness: Harness::ClaudeCode,
        command_override: Some(fake_claude),
        prompt: "research".to_string(),
        timeout: Duration::from_secs(15),
    });

    assert_completed_turn(&run.turn);
    assert_eq!(run.turn.text_from_deltas, "Started research.The answer.");
    assert_codex_v2_turn(&run.turn);
    if tool == "Bash" {
        let notifications: Vec<Value> = run
            .stdout_lines
            .iter()
            .map(|line| serde_json::from_str(line).unwrap())
            .collect();
        for method in ["item/started", "item/completed"] {
            let command = notifications
                .iter()
                .find(|value| {
                    value["method"] == method
                        && value["params"]["item"]["tool"] == "BackgroundCommand"
                })
                .expect("bounded command lifecycle item");
            assert_eq!(command["params"]["turnId"], run.turn.turn_id);
        }
        assert_eq!(
            notifications
                .iter()
                .filter(|value| value["method"] == "turn/completed")
                .count(),
            1
        );
    }
}

#[test]
fn fake_claude_unbounded_background_server_does_not_hold_the_turn() {
    // The fake server remains alive and waits for another input. Holding the
    // first turn would deadlock rather than yield a second user turn.
    let fake_claude = concat!(
        "IFS= read -r _; printf '%s\\n' ",
        "'{\"type\":\"assistant\",\"message\":{\"id\":\"launch\",\"content\":[{\"type\":\"tool_use\",\"id\":\"server\",\"name\":\"Bash\",\"input\":{\"command\":\"serve\",\"run_in_background\":true}}]}}' ",
        "'{\"type\":\"system\",\"subtype\":\"task_started\",\"task_id\":\"server-task\",\"tool_use_id\":\"server\",\"is_backgrounded\":true,\"task_type\":\"local_bash\"}' ",
        "'{\"type\":\"assistant\",\"message\":{\"id\":\"ready\",\"content\":[{\"type\":\"text\",\"text\":\"Server ready.\"}]}}' ",
        "'{\"type\":\"result\",\"subtype\":\"success\",\"result\":\"Server ready.\"}'; ",
        "IFS= read -r _; printf '%s\\n' ",
        "'{\"type\":\"assistant\",\"message\":{\"id\":\"next\",\"content\":[{\"type\":\"text\",\"text\":\"Second answer.\"}]}}' ",
        "'{\"type\":\"result\",\"subtype\":\"success\",\"result\":\"Second answer.\"}'; sleep 60"
    );
    let run = run_bridge_two_turns(BridgeTwoTurnConfig {
        harness: Harness::ClaudeCode,
        command_override: Some(fake_claude.to_string()),
        first_prompt: "start server".to_string(),
        second_prompt: "continue".to_string(),
        timeout: Duration::from_secs(10),
    });
    assert_completed_turn(&run.turns[0]);
    assert_eq!(run.turns[0].text_from_deltas, "Server ready.");
    assert_completed_turn(&run.turns[1]);
    assert_eq!(run.turns[1].text_from_deltas, "Second answer.");
}

#[test]
fn fake_claude_turn_ending_with_live_background_agent_does_not_poison_the_next() {
    background_task_ending_does_not_poison_the_next("Agent", "local_agent", json!({}), false);
}

#[test]
fn fake_claude_bounded_background_command_error_does_not_poison_the_next_turn() {
    background_task_ending_does_not_poison_the_next(
        "Bash",
        "local_bash",
        json!({"command":"sleep 1", "run_in_background":true, "timeout":60000}),
        false,
    );
}

#[test]
fn fake_claude_bounded_background_command_cancellation_does_not_poison_the_next_turn() {
    background_task_ending_does_not_poison_the_next(
        "Bash",
        "local_bash",
        json!({"command":"sleep 1", "run_in_background":true, "timeout":60000}),
        true,
    );
}

fn background_task_ending_does_not_poison_the_next(
    tool: &str,
    task_type: &str,
    input: Value,
    interrupt: bool,
) {
    // An error result ends the turn while a background agent still runs. Its
    // later follow-up must not be read as the next turn's answer: the process
    // is stopped and the next turn resumes in a fresh one.
    let marker = temp_path("fake-claude-respawned");
    let fake_claude = format!(
        concat!(
            "printf '%s\\n' '{{\"type\":\"system\",\"subtype\":\"init\",\"session_id\":\"claude-session\"}}'; ",
            "IFS= read -r _; ",
            "if [ -e {marker} ]; then printf '%s\\n' ",
            "'{{\"type\":\"assistant\",\"is_partial\":false,\"message\":{{\"id\":\"msg_3\",\"content\":[{{\"type\":\"text\",\"text\":\"second answer\"}}]}}}}' ",
            "'{{\"type\":\"result\",\"subtype\":\"success\",\"result\":\"second answer\"}}'; sleep 60; fi; ",
            "touch {marker}; printf '%s\\n' ",
            "'{{\"type\":\"assistant\",\"message\":{{\"id\":\"launch\",\"content\":[{{\"type\":\"tool_use\",\"id\":\"launch-tool\",\"name\":\"{tool}\",\"input\":{input}}}]}}}}' ",
            "'{{\"type\":\"system\",\"subtype\":\"task_started\",\"task_id\":\"a1\",\"tool_use_id\":\"launch-tool\",\"is_backgrounded\":true,\"task_type\":\"{task_type}\"}}'; ",
            "{ending}",
            "sleep 1; printf '%s\\n' ",
            "'{{\"type\":\"system\",\"subtype\":\"task_notification\",\"task_id\":\"a1\",\"status\":\"completed\"}}' ",
            "'{{\"type\":\"assistant\",\"is_partial\":false,\"message\":{{\"id\":\"msg_2\",\"content\":[{{\"type\":\"text\",\"text\":\"stale follow-up\"}}]}}}}' ",
            "'{{\"type\":\"result\",\"subtype\":\"success\",\"result\":\"stale follow-up\"}}'; ",
            "sleep 60"
        ),
        marker = shell_quote(&marker),
        tool = tool,
        input = input,
        task_type = task_type,
        ending = if interrupt {
            ""
        } else {
            "printf '%s\\n' '{\"type\":\"result\",\"subtype\":\"error_during_execution\",\"is_error\":true}'; "
        },
    );

    let timeout = Duration::from_secs(10);
    let mut bridge = BridgeProcess::spawn_harness(Harness::ClaudeCode, Some(fake_claude), None);
    let thread_id = bridge.initialize_and_start_thread(Harness::ClaudeCode, timeout);
    if interrupt {
        bridge.send(json!({"id":3,"method":"turn/start","params":{
            "threadId":thread_id,"input":[{"type":"text","text":"first","text_elements":[]}]
        }}));
        let deadline = Instant::now() + timeout;
        loop {
            let value = bridge.read_json(deadline);
            if value["method"] == "item/started"
                && value["params"]["item"]["tool"] == "BackgroundCommand"
            {
                bridge.send(json!({"id":4,"method":"turn/interrupt","params":{
                    "threadId":thread_id,"turnId":value["params"]["turnId"]
                }}));
                break;
            }
            assert_ne!(value["method"], "turn/completed", "command was not held");
        }
        loop {
            let value = bridge.read_json(deadline);
            if value["method"] == "turn/completed" {
                assert_eq!(value["params"]["turn"]["status"], "interrupted");
                break;
            }
        }
    } else {
        let failed = bridge.run_turn(&thread_id, 3, "first", None, timeout);
        assert_eq!(failed.terminal_status.as_deref(), Some("failed"));
    }
    let second = bridge.run_turn(&thread_id, 5, "second", None, timeout);
    bridge.finish_successfully();
    let _ = std::fs::remove_file(&marker);

    assert_completed_turn(&second);
    assert_eq!(second.text_from_deltas, "second answer");
}

#[test]
fn fake_claude_subagent_sidechain_stop_does_not_complete_the_turn() {
    // A Task subagent's sidechain messages end with their own end_turn while
    // the parent turn keeps running (here: 3s of quiet before the main chain
    // resumes, longer than the settle window). The sidechain stop must not
    // complete the turn or leak subagent text into it.
    let fake_claude = concat!(
        "printf '%s\\n' ",
        "'{\"type\":\"system\",\"subtype\":\"init\",\"session_id\":\"claude-session\"}' ",
        "'{\"type\":\"stream_event\",\"event\":{\"type\":\"message_start\",\"message\":{\"id\":\"msg_1\",\"stop_reason\":null,\"content\":[]}}}' ",
        "'{\"type\":\"stream_event\",\"event\":{\"type\":\"content_block_start\",\"index\":0,\"content_block\":{\"type\":\"text\",\"text\":\"\"}}}' ",
        "'{\"type\":\"stream_event\",\"event\":{\"type\":\"content_block_delta\",\"index\":0,\"delta\":{\"type\":\"text_delta\",\"text\":\"Delegating.\"}}}' ",
        "'{\"type\":\"assistant\",\"message\":{\"id\":\"msg_1\",\"stop_reason\":null,\"content\":[{\"type\":\"text\",\"text\":\"Delegating.\"},{\"type\":\"tool_use\",\"id\":\"toolu_task\",\"name\":\"Task\",\"input\":{\"prompt\":\"look it up\"}}]}}' ",
        "'{\"type\":\"stream_event\",\"event\":{\"type\":\"message_delta\",\"delta\":{\"stop_reason\":\"tool_use\"}}}' ",
        "'{\"type\":\"stream_event\",\"event\":{\"type\":\"message_start\",\"message\":{\"id\":\"msg_sub\",\"stop_reason\":null,\"content\":[]}},\"parent_tool_use_id\":\"toolu_task\"}' ",
        "'{\"type\":\"stream_event\",\"event\":{\"type\":\"content_block_start\",\"index\":0,\"content_block\":{\"type\":\"text\",\"text\":\"\"}},\"parent_tool_use_id\":\"toolu_task\"}' ",
        "'{\"type\":\"stream_event\",\"event\":{\"type\":\"content_block_delta\",\"index\":0,\"delta\":{\"type\":\"text_delta\",\"text\":\"sub answer\"}},\"parent_tool_use_id\":\"toolu_task\"}' ",
        "'{\"type\":\"assistant\",\"message\":{\"id\":\"msg_sub\",\"stop_reason\":null,\"content\":[{\"type\":\"text\",\"text\":\"sub answer\"}]},\"parent_tool_use_id\":\"toolu_task\"}' ",
        "'{\"type\":\"stream_event\",\"event\":{\"type\":\"message_delta\",\"delta\":{\"stop_reason\":\"end_turn\"}},\"parent_tool_use_id\":\"toolu_task\"}'",
        "; sleep 3; printf '%s\\n' ",
        "'{\"type\":\"user\",\"message\":{\"content\":[{\"type\":\"tool_result\",\"tool_use_id\":\"toolu_task\",\"content\":\"sub answer\",\"is_error\":false}]}}' ",
        "'{\"type\":\"stream_event\",\"event\":{\"type\":\"message_start\",\"message\":{\"id\":\"msg_2\",\"stop_reason\":null,\"content\":[]}}}' ",
        "'{\"type\":\"stream_event\",\"event\":{\"type\":\"content_block_start\",\"index\":0,\"content_block\":{\"type\":\"text\",\"text\":\"\"}}}' ",
        "'{\"type\":\"stream_event\",\"event\":{\"type\":\"content_block_delta\",\"index\":0,\"delta\":{\"type\":\"text_delta\",\"text\":\"main answer\"}}}' ",
        "'{\"type\":\"assistant\",\"message\":{\"id\":\"msg_2\",\"stop_reason\":null,\"content\":[{\"type\":\"text\",\"text\":\"main answer\"}]}}' ",
        "'{\"type\":\"stream_event\",\"event\":{\"type\":\"message_delta\",\"delta\":{\"stop_reason\":\"end_turn\"}}}' ",
        "'{\"type\":\"result\",\"subtype\":\"success\",\"result\":\"main answer\"}'"
    );

    let run = run_bridge_turn(BridgeTurnConfig {
        harness: Harness::ClaudeCode,
        command_override: Some(fake_claude.to_string()),
        prompt: "delegate then answer".to_string(),
        timeout: Duration::from_secs(15),
    });

    assert_completed_turn(&run.turn);
    assert!(
        run.turn.text_from_deltas.contains("main answer"),
        "main-chain answer missing: {:?}",
        run.turn.text_from_deltas
    );
    assert!(
        !run.turn.text_from_deltas.contains("sub answer"),
        "sidechain text leaked into the turn: {:?}",
        run.turn.text_from_deltas
    );
    assert_codex_v2_turn(&run.turn);
}

/// A fake Claude Code 2.1.325 that echoes each prompt it takes in and answers
/// `Answer <prompt>`. The prompt text picks what else it does:
/// - `notification`: delivers a background task's notification mid-answer;
/// - `resumed`, `synthetic`, `synthetic-stream`, `synthetic-stream-text`,
///   `stale-answer`: first settles the session it resumed, ending in a
///   `result` of its own (and a suggestion for it) before it dequeues the
///   prompt, then echoes another message before the prompt's;
/// - `slow`: leaves time for a steer between its answer and its `result`;
/// - `unparseable`: writes a main-chain line the server cannot read;
/// - `sidechain`: writes subagent lines the server cannot read;
/// - `failing`: ends with an error `result` as long as what it failed on.
const RESUMED_SESSION_CLI: &str = r#"#!/usr/bin/env python3
import json, os, sys, time
START, END = 'START-SECRET-7f3a', 'END-SECRET-9c1e'
NOTIFICATION = START + '<task-notification>\n<task-id>a1</task-id>\n<status>stopped</status>\n<summary>' + 'internal ' * 2500 + '</summary>\n</task-notification>' + END
SETTLES_FIRST = ('resumed', 'synthetic', 'synthetic-stream', 'synthetic-stream-text', 'stale-answer')
with open(os.environ['FAKE_RESUMED_STARTS'], 'a') as starts:
    starts.write('start\n')
if os.environ.get('FAKE_RESUMED_ARGV'):
    with open(os.environ['FAKE_RESUMED_ARGV'], 'w') as argv:
        json.dump(sys.argv[1:], argv)
def emit(value):
    print(json.dumps(value), flush=True)
def stream(event, **fields):
    emit({'type':'stream_event','event':event,**fields})
def notification(**fields):
    emit({'type':'user','message':{'role':'user','content':NOTIFICATION},'parent_tool_use_id':None,**fields})
def streamed_message(ident, model, text, stop):
    head = {'id':ident,'model':model}
    stream({'type':'message_start','message':{**head,'content':[]}})
    stream({'type':'content_block_start','index':0,'content_block':{'type':'text','text':''}})
    stream({'type':'content_block_delta','index':0,'delta':{'type':'text_delta','text':text}})
    emit({'type':'assistant','message':{**head,'stop_reason':None,'content':[{'type':'text','text':text}]}})
    stream({'type':'content_block_stop','index':0})
    stream({'type':'message_delta','delta':{'stop_reason':stop}})
    stream({'type':'message_stop'})
def own_result(text):
    result = {'type':'result','subtype':'success','is_error':False}
    if text:
        result['result'] = text
    emit(result)
    emit({'type':'prompt_suggestion','session_id':'resumed-session','suggestion':'Stale suggestion'})
turn = 0
for raw in sys.stdin:
    prompt = json.loads(raw)
    if prompt.get('type') != 'user':
        continue
    turn += 1
    mode = prompt['message']['content'][0]['text']
    emit({'type':'system','subtype':'init','session_id':'resumed-session'})
    if mode in SETTLES_FIRST:
        notification(isReplay=True, uuid='orphaned-notification')
        if mode == 'synthetic':
            emit({'type':'assistant','message':{'id':'synthetic','model':'<synthetic>','stop_reason':'stop_sequence','content':[{'type':'text','text':'No response requested.'}]}})
            own_result('No response requested.')
        elif mode.startswith('synthetic-stream'):
            streamed_message('synthetic', '<synthetic>', 'No response requested.', 'stop_sequence')
            own_result('No response requested.' if mode.endswith('-text') else None)
        elif mode == 'stale-answer':
            streamed_message('stale', 'claude-fable-5', 'Stale answer', 'end_turn')
            own_result('Stale answer')
        else:
            own_result(None)
        emit({'type':'user','isReplay':True,'uuid':'another-message','message':prompt['message']})
        time.sleep(0.3)
    # Claude Code gives a message sent without a uuid one of its own.
    emit({'type':'user','isReplay':True,'uuid':prompt.get('uuid', 'assigned-'+str(turn)),'message':prompt['message']})
    if mode == 'unparseable':
        emit({'type':'assistant','message':NOTIFICATION})
        continue
    if mode == 'failing':
        emit({'type':'result','subtype':'error_during_execution','is_error':True,'result':NOTIFICATION})
        continue
    if mode == 'sidechain':
        deep = '{"a":' * 200 + '0' + '}' * 200
        print('{"type":"assistant","parent_tool_use_id":"toolu_task","message":{"id":"msg_deep","content":[{"type":"tool_use","id":"t1","name":"Bash","input":' + deep + '}]}}', flush=True)
        emit({'type':'assistant','parent_tool_use_id':'toolu_task','message':NOTIFICATION})
        emit({'type':'user','parent_tool_use_id':'toolu_task','message':{'role':'user','content':[7, NOTIFICATION]}})
        stream({'type':'content_block_delta','delta':NOTIFICATION}, parent_tool_use_id='toolu_task')
    message = {'id':'answer-'+str(turn),'model':'claude-fable-5','content':[]}
    emit({'type':'stream_event','event':{'type':'message_start','message':message}})
    emit({'type':'assistant','message':{**message,'stop_reason':None,'content':[{'type':'text','text':'Answer '+mode}]}})
    if mode == 'notification':
        notification(isReplay=True, uuid='notification-1')
        notification()
        emit({'type':'user','message':{'role':'user','content':None}})
    emit({'type':'stream_event','event':{'type':'message_delta','delta':{'stop_reason':'end_turn'}}})
    if mode == 'slow':
        time.sleep(1)
    emit({'type':'result','subtype':'success','result':'Answer '+mode})
    emit({'type':'prompt_suggestion','session_id':'resumed-session','suggestion':'After '+mode})
"#;

/// Markers at each end of the fake's unreadable payload.
const REJECTED_PAYLOAD_MARKERS: [&str; 2] = ["START-SECRET-7f3a", "END-SECRET-9c1e"];

/// How the server is told to read the fake Claude Code's stream.
#[derive(Clone, Copy, Debug, PartialEq)]
enum PromptReplay {
    /// As a command that replaces the CLI: not known to echo the prompt, so
    /// the model's output also shows the prompt was taken in.
    NotExpected,
    /// As the native CLI (`--replay-user-messages`): nothing before the echo
    /// of the prompt is the prompt's answer.
    Expected,
}

fn resumed_session_bridge(blocks: bool, replay: PromptReplay) -> (BridgeProcess, PathBuf, PathBuf) {
    let script = temp_path("resumed-session-cli.py");
    let starts = temp_path("resumed-session-starts.log");
    std::fs::write(&script, RESUMED_SESSION_CLI).unwrap();
    let command = Some(format!("exec python3 {}", script.display()));
    let env = Some(("FAKE_RESUMED_STARTS", starts.to_str().unwrap()));
    let expect_replay: &[(&str, &str)] = match replay {
        PromptReplay::NotExpected => &[],
        PromptReplay::Expected => &[("CENTAUR_CLAUDE_EXPECT_USER_REPLAY", "1")],
    };
    let args = if blocks {
        Harness::ClaudeCode.blocks_args()
    } else {
        Harness::ClaudeCode.args()
    };
    let bridge = BridgeProcess::spawn_harness_with_args(
        Harness::ClaudeCode,
        args,
        command,
        env,
        expect_replay,
    );
    (bridge, script, starts)
}

fn agent_message_phases(lines: &[String]) -> Vec<(String, String)> {
    lines
        .iter()
        .filter_map(|line| {
            let value: Value = serde_json::from_str(line).unwrap();
            let item = &value["params"]["item"];
            (value["method"] == "item/completed" && item["type"] == "agentMessage").then(|| {
                (
                    item["text"].as_str().unwrap().to_string(),
                    item["phase"].as_str().unwrap_or_default().to_string(),
                )
            })
        })
        .collect()
}

#[test]
fn fake_claude_task_notification_with_string_content_does_not_fail_the_turn() {
    // Claude Code 2.1.325 delivers a background task's notification as a user
    // message whose `content` is a plain string. The line used to fail to
    // parse, which failed the turn and stopped the process.
    for replay in [PromptReplay::NotExpected, PromptReplay::Expected] {
        let (mut bridge, script, starts) = resumed_session_bridge(false, replay);
        let timeout = Duration::from_secs(10);
        let thread_id = bridge.initialize_and_start_thread(Harness::ClaudeCode, timeout);
        let turn = bridge.run_turn(&thread_id, 3, "notification", None, timeout);
        let lines = bridge.finish_successfully();

        assert_completed_turn(&turn);
        assert_eq!(turn.text_from_deltas, "Answer notification");
        assert_codex_v2_turn(&turn);
        assert!(
            !turn.methods.contains(&"error".to_string()),
            "{:?}",
            turn.methods
        );
        // The notification is not a tool boundary: the text before it is still
        // the final answer, not commentary.
        assert_eq!(
            agent_message_phases(&lines),
            [(
                "Answer notification".to_string(),
                "final_answer".to_string()
            )]
        );
        assert!(lines.iter().all(|line| !line.contains("task-notification")));
        let _ = std::fs::remove_file(script);
        let _ = std::fs::remove_file(starts);
    }
}

/// The previous process died with background tasks running. The resumed
/// session settles that with a `result` of its own, and only then dequeues
/// the prompt. Read as the turn's end, that `result` completed the turn empty
/// (and opened the suggestion window, which discards the answer); so did
/// Claude Code's own "No response requested." message read as the answer.
fn resumed_session_answers_the_prompt_once(replay: PromptReplay, suggestions: bool) {
    let mut modes = vec![
        "resumed",
        "synthetic",
        "synthetic-stream",
        "synthetic-stream-text",
    ];
    if replay == PromptReplay::Expected {
        // Only the echo tells the model's stale output from its answer.
        modes.push("stale-answer");
    }
    for mode in modes {
        let context = format!("{mode} {replay:?} suggestions={suggestions}");
        let (mut bridge, script, starts) = resumed_session_bridge(true, replay);
        let mut turns = Vec::new();
        for prompt in [mode, "plain"] {
            let mut user = suggestion_user(prompt, suggestions);
            user["trace_metadata"]["execution_id"] = json!(format!("execution-{prompt}"));
            turns.push(bridge.run_blocks_user_line(user, Duration::from_secs(10)));
        }
        let lines = bridge.finish_successfully();

        for (turn, prompt) in turns.iter().zip([mode, "plain"]) {
            assert_completed_turn(turn);
            assert_eq!(
                turn.text_from_deltas,
                format!("Answer {prompt}"),
                "{context}"
            );
            assert_eq!(turn.turn_completed_count, 1, "{context}");
        }
        assert_eq!(
            agent_message_phases(&lines),
            [
                (format!("Answer {mode}"), "final_answer".to_string()),
                ("Answer plain".to_string(), "final_answer".to_string()),
            ],
            "{context}"
        );
        // Each suggestion follows its own answer's `result`: the earlier
        // `result` opened no suggestion window.
        let suggested: Vec<(String, String)> = suggestion_notifications(&lines)
            .iter()
            .map(|suggestion| {
                (
                    suggestion["params"]["turnId"].as_str().unwrap().to_string(),
                    suggestion["params"]["suggestion"]
                        .as_str()
                        .unwrap()
                        .to_string(),
                )
            })
            .collect();
        let expected = if suggestions {
            vec![
                (turns[0].turn_id.clone(), format!("After {mode}")),
                (turns[1].turn_id.clone(), "After plain".to_string()),
            ]
        } else {
            Vec::new()
        };
        assert_eq!(suggested, expected, "{context}");
        for stale in ["No response requested", "Stale answer", "Stale suggestion"] {
            assert!(
                lines.iter().all(|line| !line.contains(stale)),
                "{context}: {stale:?} reached the client"
            );
        }
        // The process answered the prompt, so it is kept for the next turn.
        assert_eq!(
            std::fs::read_to_string(&starts).unwrap(),
            "start\n",
            "{context}"
        );
        let _ = std::fs::remove_file(script);
        let _ = std::fs::remove_file(starts);
    }
}

#[test]
fn fake_claude_result_of_a_resumed_session_before_its_prompt_does_not_complete_the_turn() {
    resumed_session_answers_the_prompt_once(PromptReplay::Expected, true);
}

#[test]
fn fake_claude_result_of_a_resumed_session_opens_no_suggestion_window_when_disabled() {
    resumed_session_answers_the_prompt_once(PromptReplay::Expected, false);
}

#[test]
fn fake_claude_own_message_of_a_resumed_session_is_not_the_answer_of_a_cli_that_does_not_echo() {
    resumed_session_answers_the_prompt_once(PromptReplay::NotExpected, true);
}

#[test]
fn fake_claude_own_message_of_a_resumed_session_is_not_the_answer_without_suggestions() {
    resumed_session_answers_the_prompt_once(PromptReplay::NotExpected, false);
}

#[test]
fn fake_claude_started_as_the_native_cli_must_echo_the_prompt_before_anything_answers_it() {
    // No command replaces the CLI here: the server starts `CLAUDE_BIN` with
    // its own arguments, as it starts Claude Code in a sandbox. That CLI
    // echoes each prompt, so the echo is required without being asked for.
    use std::os::unix::fs::PermissionsExt;

    let script = temp_path("native-claude-cli.py");
    let starts = temp_path("native-claude-starts.log");
    let argv_log = temp_path("native-claude-argv.json");
    std::fs::write(&script, RESUMED_SESSION_CLI).unwrap();
    std::fs::set_permissions(&script, std::fs::Permissions::from_mode(0o755)).unwrap();
    let mut bridge = BridgeProcess::spawn_harness_with_args(
        Harness::ClaudeCode,
        Harness::ClaudeCode.blocks_args(),
        None,
        Some(("CLAUDE_BIN", script.to_str().unwrap())),
        &[
            ("FAKE_RESUMED_STARTS", starts.to_str().unwrap()),
            ("FAKE_RESUMED_ARGV", argv_log.to_str().unwrap()),
        ],
    );
    // The model's own stale output comes before the echo; only a server that
    // waits for the echo can tell it from the answer.
    let turn = bridge.run_blocks_user_line(
        suggestion_user("stale-answer", true),
        Duration::from_secs(10),
    );
    let lines = bridge.finish_successfully();

    assert_completed_turn(&turn);
    assert_eq!(turn.text_from_deltas, "Answer stale-answer");
    assert_eq!(
        agent_message_phases(&lines),
        [(
            "Answer stale-answer".to_string(),
            "final_answer".to_string()
        )]
    );
    let suggestions = suggestion_notifications(&lines);
    assert_eq!(suggestions.len(), 1, "{suggestions:?}");
    assert_eq!(suggestions[0]["params"]["suggestion"], "After stale-answer");
    // The flag that makes the CLI echo is what the requirement rests on.
    let argv: Vec<String> =
        serde_json::from_str(&std::fs::read_to_string(&argv_log).unwrap()).unwrap();
    let _ = std::fs::remove_file(argv_log);
    assert!(
        argv.iter().any(|arg| arg == "--replay-user-messages"),
        "{argv:?}"
    );
    let _ = std::fs::remove_file(script);
    let _ = std::fs::remove_file(starts);
}

/// A fake native Claude Code that keeps sessions as the CLI does: it writes
/// a transcript under `~/.claude/projects` once a prompt is taken in, and
/// refuses to resume a session it has no transcript for. It logs each start's
/// arguments and answers `New <prompt>` or `Continued <prompt>`.
///
/// `FAKE_SESSION_FAILS` makes a resumed session fail each turn after it has
/// reported its session id, as Claude Code does on a session it loaded and
/// cannot run: `result` fails before the prompt is read, `exit` stops the
/// process there, `api` reads the prompt and reports that the model refused
/// the conversation, `control` does the same after a stream event that is no
/// output of the model, and `answered` fails only after the model wrote.
const SAVED_SESSION_CLI: &str = r#"#!/usr/bin/env python3
import json, os, sys
argv = sys.argv[1:]
with open(os.environ['FAKE_SESSION_ARGV'], 'a') as log:
    log.write(json.dumps(argv) + '\n')
def value_of(flag):
    return argv[argv.index(flag) + 1] if flag in argv else None
resumed = value_of('--resume')
session = resumed or value_of('--session-id')
failure = os.environ.get('FAKE_SESSION_FAILS') if resumed else None
transcript = os.path.join(os.environ['HOME'], '.claude', 'projects', '-fake-workspace', session + '.jsonl')
if resumed and (os.environ.get('FAKE_SESSION_REFUSES_RESUME') or not os.path.isfile(transcript)):
    sys.stderr.write('No conversation found with session ID: ' + resumed + '\n')
    sys.exit(1)
def emit(value):
    print(json.dumps(value), flush=True)
turn = 0
for raw in sys.stdin:
    prompt = json.loads(raw)
    if prompt.get('type') != 'user':
        continue
    turn += 1
    emit({'type':'system','subtype':'init','session_id':session})
    if failure == 'result':
        emit({'type':'result','subtype':'error_during_execution','is_error':True,'result':'The session could not be loaded.'})
        continue
    if failure == 'exit':
        sys.stderr.write('The session could not be loaded.\n')
        sys.exit(1)
    os.makedirs(os.path.dirname(transcript), exist_ok=True)
    with open(transcript, 'a') as saved:
        saved.write(raw)
    emit({'type':'user','isReplay':True,'uuid':prompt['uuid'],'message':prompt['message']})
    if failure == 'control':
        emit({'type':'stream_event','event':{'type':'ping'}})
    if failure in ('api', 'control'):
        refused = 'API Error: 400 messages: tool_use ids were found without tool_result blocks'
        notice = {'id':'notice-'+str(turn),'model':'<synthetic>','content':[]}
        emit({'type':'stream_event','event':{'type':'message_start','message':notice}})
        emit({'type':'assistant','message':{**notice,'stop_reason':'stop_sequence','content':[{'type':'text','text':refused}]}})
        emit({'type':'stream_event','event':{'type':'message_stop'}})
        emit({'type':'result','subtype':'success','is_error':True,'result':refused})
        continue
    text = ('Continued ' if resumed else 'New ') + prompt['message']['content'][0]['text']
    message = {'id':'answer-'+str(turn),'model':'claude-fable-5','content':[]}
    emit({'type':'stream_event','event':{'type':'message_start','message':message}})
    emit({'type':'assistant','message':{**message,'stop_reason':None,'content':[{'type':'text','text':text}]}})
    if failure == 'answered':
        emit({'type':'result','subtype':'error_during_execution','is_error':True,'result':'API Error: 529 Overloaded'})
        continue
    emit({'type':'stream_event','event':{'type':'message_delta','delta':{'stop_reason':'end_turn'}}})
    emit({'type':'result','subtype':'success','result':text})
"#;

/// A sandbox home for the fake native Claude Code, and the harness-server
/// processes that run in it one after another, as a sandbox's pods do.
struct SavedSessionSandbox {
    home: PathBuf,
    script: PathBuf,
    argv_log: PathBuf,
}

impl SavedSessionSandbox {
    fn new() -> Self {
        let home = temp_path("saved-session-home");
        std::fs::create_dir_all(&home).unwrap();
        let script = home.join("claude.py");
        write_executable(&script, SAVED_SESSION_CLI);
        let argv_log = home.join("argv.jsonl");
        Self {
            home,
            script,
            argv_log,
        }
    }

    /// Starts a server as the sandbox entrypoint does after a pod start.
    fn server(&self, extra_envs: &[(&str, &str)]) -> BridgeProcess {
        let mut envs = vec![
            ("HOME", self.home.to_str().unwrap()),
            ("CLAUDE_CONFIG_DIR", ""),
            ("CENTAUR_PERSISTENT_STATE", "1"),
            ("FAKE_SESSION_ARGV", self.argv_log.to_str().unwrap()),
        ];
        envs.extend_from_slice(extra_envs);
        BridgeProcess::spawn_harness_with_args(
            Harness::ClaudeCode,
            Harness::ClaudeCode.blocks_args(),
            None,
            Some(("CLAUDE_BIN", self.script.to_str().unwrap())),
            &envs,
        )
    }

    /// One server process answering one prompt.
    fn answer(&self, prompt: &str, extra_envs: &[(&str, &str)]) -> TurnCapture {
        let mut server = self.server(extra_envs);
        let turn = server.run_blocks_user_turn(prompt, Duration::from_secs(10));
        server.finish_successfully();
        turn
    }

    /// The arguments of every fake CLI start so far.
    fn starts(&self) -> Vec<Vec<String>> {
        std::fs::read_to_string(&self.argv_log)
            .unwrap_or_default()
            .lines()
            .map(|line| serde_json::from_str(line).unwrap())
            .collect()
    }

    fn record(&self) -> PathBuf {
        self.home.join(".claude/centaur-harness-session.json")
    }
}

impl Drop for SavedSessionSandbox {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(&self.home);
    }
}

fn flag_value<'a>(argv: &'a [String], flag: &str) -> Option<&'a str> {
    let index = argv.iter().position(|arg| arg == flag)?;
    argv.get(index + 1).map(String::as_str)
}

#[test]
fn fake_claude_session_continues_in_the_next_server_on_persistent_state() {
    let sandbox = SavedSessionSandbox::new();

    let first = sandbox.answer("first", &[]);
    assert_completed_turn(&first);
    assert_eq!(first.text_from_deltas, "New first");

    // The pod was replaced: a new server, the same state volume.
    let second = sandbox.answer("second", &[]);
    assert_completed_turn(&second);
    assert_eq!(second.text_from_deltas, "Continued second");
    let third = sandbox.answer("third", &[]);
    assert_eq!(third.text_from_deltas, "Continued third");

    let starts = sandbox.starts();
    assert_eq!(starts.len(), 3, "{starts:?}");
    let session = flag_value(&starts[0], "--session-id").expect("first start names its session");
    assert_eq!(flag_value(&starts[0], "--resume"), None, "{starts:?}");
    for later in &starts[1..] {
        assert_eq!(flag_value(later, "--resume"), Some(session), "{starts:?}");
        assert_eq!(flag_value(later, "--session-id"), None, "{starts:?}");
    }
}

#[test]
fn fake_claude_saved_session_without_a_transcript_starts_a_new_session() {
    let sandbox = SavedSessionSandbox::new();

    assert_eq!(sandbox.answer("first", &[]).text_from_deltas, "New first");
    std::fs::remove_dir_all(sandbox.home.join(".claude/projects")).unwrap();

    // Asking Claude Code to resume would fail the turn; the server does not ask.
    let second = sandbox.answer("second", &[]);
    assert_completed_turn(&second);
    assert_eq!(second.text_from_deltas, "New second");

    let starts = sandbox.starts();
    assert_eq!(starts.len(), 2, "{starts:?}");
    assert_eq!(flag_value(&starts[1], "--resume"), None, "{starts:?}");
    assert_ne!(
        flag_value(&starts[1], "--session-id"),
        flag_value(&starts[0], "--session-id"),
        "{starts:?}"
    );
}

#[test]
fn fake_claude_saved_session_that_does_not_continue_is_forgotten() {
    let sandbox = SavedSessionSandbox::new();

    assert_eq!(sandbox.answer("first", &[]).text_from_deltas, "New first");

    let mut server = sandbox.server(&[("FAKE_SESSION_REFUSES_RESUME", "1")]);
    let refused = server.run_blocks_user_turn("second", Duration::from_secs(10));
    assert_eq!(refused.terminal_status.as_deref(), Some("failed"));
    assert!(
        !sandbox.record().exists(),
        "the record outlived the refusal"
    );
    // One turn is lost to the refusal, not every turn after it.
    let third = server.run_blocks_user_turn("third", Duration::from_secs(10));
    server.finish_successfully();
    assert_completed_turn(&third);
    assert_eq!(third.text_from_deltas, "New third");

    let starts = sandbox.starts();
    assert_eq!(starts.len(), 3, "{starts:?}");
    let first_session = flag_value(&starts[0], "--session-id").unwrap();
    assert_eq!(flag_value(&starts[1], "--resume"), Some(first_session));
    assert_eq!(flag_value(&starts[2], "--resume"), None, "{starts:?}");
    let new_session = flag_value(&starts[2], "--session-id").unwrap();
    assert_ne!(new_session, first_session);

    // The new session is the one a later server continues.
    assert_eq!(
        sandbox.answer("fourth", &[]).text_from_deltas,
        "Continued fourth"
    );
    assert_eq!(
        flag_value(&sandbox.starts()[3], "--resume"),
        Some(new_session)
    );
}

#[test]
fn fake_claude_saved_session_that_fails_after_reporting_itself_is_forgotten() {
    // Claude Code reports the session it loaded before it reads the prompt.
    // That report must not keep a session that then cannot run: every later
    // turn would resume it and fail the same way, in this pod and the next.
    // Nor may a stream event that is not the model's output (`control`): a
    // ping ahead of the API's refusal says nothing for the session.
    for failure in ["result", "exit", "api", "control"] {
        let sandbox = SavedSessionSandbox::new();

        assert_eq!(sandbox.answer("first", &[]).text_from_deltas, "New first");

        let mut server = sandbox.server(&[("FAKE_SESSION_FAILS", failure)]);
        let failed = server.run_blocks_user_turn("second", Duration::from_secs(10));
        assert_eq!(
            failed.terminal_status.as_deref(),
            Some("failed"),
            "{failure}"
        );
        assert!(
            !sandbox.record().exists(),
            "{failure}: the record outlived the failed session"
        );
        // The next turn starts a session of its own instead of resuming.
        let third = server.run_blocks_user_turn("third", Duration::from_secs(10));
        server.finish_successfully();
        assert_completed_turn(&third);
        assert_eq!(third.text_from_deltas, "New third", "{failure}");

        let starts = sandbox.starts();
        assert_eq!(starts.len(), 3, "{failure}: {starts:?}");
        let first_session = flag_value(&starts[0], "--session-id").unwrap();
        assert_eq!(flag_value(&starts[1], "--resume"), Some(first_session));
        assert_eq!(
            flag_value(&starts[2], "--resume"),
            None,
            "{failure}: {starts:?}"
        );
        let new_session = flag_value(&starts[2], "--session-id").unwrap();
        assert_ne!(new_session, first_session, "{failure}");

        // A later pod continues the new session, not the one that failed.
        assert_eq!(
            sandbox
                .answer("fourth", &[("FAKE_SESSION_FAILS", failure)])
                .terminal_status
                .as_deref(),
            Some("failed"),
            "{failure}: the fake fails every resumed session"
        );
        assert_eq!(
            flag_value(&sandbox.starts()[3], "--resume"),
            Some(new_session),
            "{failure}"
        );
    }
}

#[test]
fn fake_claude_saved_session_that_answered_before_failing_is_kept() {
    let sandbox = SavedSessionSandbox::new();

    assert_eq!(sandbox.answer("first", &[]).text_from_deltas, "New first");

    // The model wrote in the continued session before the turn failed, so
    // the session itself works and the conversation is worth keeping.
    let mut server = sandbox.server(&[("FAKE_SESSION_FAILS", "answered")]);
    let failed = server.run_blocks_user_turn("second", Duration::from_secs(10));
    server.finish_successfully();
    assert_eq!(failed.terminal_status.as_deref(), Some("failed"));
    assert_eq!(failed.text_from_deltas, "Continued second");
    assert!(sandbox.record().exists());

    assert_eq!(
        sandbox.answer("third", &[]).text_from_deltas,
        "Continued third"
    );
    let starts = sandbox.starts();
    assert_eq!(starts.len(), 3, "{starts:?}");
    let first_session = flag_value(&starts[0], "--session-id").unwrap();
    for later in &starts[1..] {
        assert_eq!(flag_value(later, "--resume"), Some(first_session));
    }
}

#[test]
fn fake_claude_session_is_not_saved_without_persistent_state() {
    let sandbox = SavedSessionSandbox::new();
    let ephemeral = [("CENTAUR_PERSISTENT_STATE", "0")];

    assert_eq!(
        sandbox.answer("first", &ephemeral).text_from_deltas,
        "New first"
    );
    assert!(!sandbox.record().exists());
    assert_eq!(
        sandbox.answer("second", &ephemeral).text_from_deltas,
        "New second"
    );

    let starts = sandbox.starts();
    assert_eq!(flag_value(&starts[1], "--resume"), None, "{starts:?}");

    // A record left by an earlier pod is not read there either.
    sandbox.answer("third", &[]);
    assert!(sandbox.record().exists());
    assert_eq!(
        sandbox.answer("fourth", &ephemeral).text_from_deltas,
        "New fourth"
    );
}

#[test]
fn fake_claude_held_steer_is_not_completed_by_a_result_before_it_is_taken_in() {
    // A steer that arrives after the final message continues the turn as the
    // next prompt, which must be taken in before a `result` can answer it.
    for (replay, steer_mode) in [
        (PromptReplay::NotExpected, "resumed"),
        (PromptReplay::Expected, "resumed"),
        (PromptReplay::Expected, "stale-answer"),
    ] {
        let context = format!("{steer_mode} {replay:?}");
        let (mut bridge, script, starts) = resumed_session_bridge(true, replay);
        bridge.send(suggestion_user("slow", false));
        let first = read_final_suggestion_answer(&mut bridge);
        let mut steer = suggestion_user(steer_mode, false);
        steer["trace_metadata"]["action"] = json!("steer_active_execution");
        steer["client_user_message_id"] = json!("steer-message-1");
        bridge.send(steer);
        let second = read_final_suggestion_answer(&mut bridge);
        let done = read_question_method(&mut bridge, "turn/completed");
        let lines = bridge.finish_successfully();

        assert_eq!(first["params"]["item"]["text"], "Answer slow", "{context}");
        assert_eq!(
            second["params"]["item"]["text"],
            format!("Answer {steer_mode}"),
            "{context}"
        );
        assert_eq!(second["params"]["turnId"], first["params"]["turnId"]);
        assert_eq!(done["params"]["turn"]["id"], first["params"]["turnId"]);
        assert_eq!(done["params"]["turn"]["status"], "completed", "{context}");
        let completed = lines
            .iter()
            .filter(|line| {
                serde_json::from_str::<Value>(line).unwrap()["method"] == "turn/completed"
            })
            .count();
        assert_eq!(completed, 1, "the steer's answer belongs to its turn");
        assert_eq!(std::fs::read_to_string(&starts).unwrap(), "start\n");
        let _ = std::fs::remove_file(script);
        let _ = std::fs::remove_file(starts);
    }
}

fn error_notifications(lines: &[String]) -> Vec<String> {
    lines
        .iter()
        .filter_map(|line| {
            let value: Value = serde_json::from_str(line).unwrap();
            (value["method"] == "error").then(|| {
                value["params"]["error"]["message"]
                    .as_str()
                    .unwrap()
                    .to_string()
            })
        })
        .collect()
}

#[test]
fn fake_claude_unparseable_line_fails_the_turn_without_quoting_it() {
    // A parse error quotes the value it failed on. The whole 20 KB line used
    // to become the turn's error, and from there the reply to the user; cut
    // to a bound, it still carried the start and the end of that value.
    for blocks in [false, true] {
        let (mut bridge, script, starts) = resumed_session_bridge(blocks, PromptReplay::Expected);
        let timeout = Duration::from_secs(10);
        let turn = if blocks {
            bridge.run_blocks_user_line(suggestion_user("unparseable", false), timeout)
        } else {
            let thread_id = bridge.initialize_and_start_thread(Harness::ClaudeCode, timeout);
            bridge.run_turn(&thread_id, 3, "unparseable", None, timeout)
        };
        let (lines, stderr) = bridge.finish_with_stderr();

        assert_eq!(turn.terminal_status.as_deref(), Some("failed"));
        let mut errors = error_notifications(&lines);
        assert_eq!(errors.len(), 1, "{errors:?}");
        errors.push(turn.terminal_error.clone().expect("turn error"));
        for error in errors {
            assert_eq!(error, "JSON error: invalid data");
        }
        // Nothing of the rejected value is written anywhere: not on the wire,
        // and not in the server's own log.
        for output in lines.iter().chain([&stderr]) {
            for leaked in REJECTED_PAYLOAD_MARKERS
                .into_iter()
                .chain(["task-notification", "internal"])
            {
                assert!(!output.contains(leaked), "{leaked:?} in {output}");
            }
        }
        assert!(lines.iter().all(|line| line.len() < 2_000));
        let _ = std::fs::remove_file(script);
        let _ = std::fs::remove_file(starts);
    }
}

#[test]
fn fake_claude_error_result_text_is_bounded() {
    // Claude Code's own error `result` can be as long as what it failed on.
    let (mut bridge, script, starts) = resumed_session_bridge(true, PromptReplay::Expected);
    let turn =
        bridge.run_blocks_user_line(suggestion_user("failing", false), Duration::from_secs(10));
    let lines = bridge.finish_successfully();

    assert_eq!(turn.terminal_status.as_deref(), Some("failed"));
    let error = turn.terminal_error.clone().expect("turn error");
    assert_eq!(error.chars().count(), 512, "{error}");
    assert!(error.contains(" ... (truncated) ... "), "{error}");
    assert!(lines.iter().all(|line| line.len() < 2_000));
    let _ = std::fs::remove_file(script);
    let _ = std::fs::remove_file(starts);
}

#[test]
fn fake_claude_malformed_sidechain_event_does_not_fail_the_turn() {
    // A subagent's events are dropped, so one this server cannot read must
    // not fail the turn that launched the subagent.
    for replay in [PromptReplay::NotExpected, PromptReplay::Expected] {
        let (mut bridge, script, starts) = resumed_session_bridge(false, replay);
        let timeout = Duration::from_secs(10);
        let thread_id = bridge.initialize_and_start_thread(Harness::ClaudeCode, timeout);
        let turn = bridge.run_turn(&thread_id, 3, "sidechain", None, timeout);
        let lines = bridge.finish_successfully();

        assert_completed_turn(&turn);
        assert_eq!(turn.text_from_deltas, "Answer sidechain", "{replay:?}");
        assert_codex_v2_turn(&turn);
        assert!(error_notifications(&lines).is_empty(), "{replay:?}");
        for marker in REJECTED_PAYLOAD_MARKERS {
            assert!(lines.iter().all(|line| !line.contains(marker)));
        }
        let _ = std::fs::remove_file(script);
        let _ = std::fs::remove_file(starts);
    }
}

#[test]
fn fake_claude_pre_replay_question_is_rejected_without_reaching_the_turn() {
    let script = temp_path("pre-replay-question-cli.py");
    let log = temp_path("pre-replay-question-control.jsonl");
    let cli = r#"#!/usr/bin/env python3
import json, os, sys
def emit(value):
    print(json.dumps(value), flush=True)
def question_control(req_id, tool_id, prompt):
    return {
        'type': 'control_request',
        'request_id': req_id,
        'request': {
            'subtype': 'can_use_tool',
            'tool_name': 'AskUserQuestion',
            'tool_use_id': tool_id,
            'input': {
                'questions': [{
                    'header': 'Scope',
                    'question': prompt,
                    'options': [
                        {'label': 'Alpha', 'description': 'First'},
                        {'label': 'Beta', 'description': 'Second'},
                    ],
                    'multiSelect': False,
                }]
            },
        },
    }
prompt = None
for raw in sys.stdin:
    msg = json.loads(raw)
    if msg.get('type') == 'user':
        prompt = msg
        emit({'type': 'system', 'subtype': 'init', 'session_id': 'q-session'})
        # Stale question before the new prompt's uuid is echoed.
        emit(question_control('stale-q', 'tool-stale', 'Stale question?'))
        break
for raw in sys.stdin:
    msg = json.loads(raw)
    if msg.get('type') == 'control_response':
        with open(os.environ['FAKE_PRE_REPLAY_LOG'], 'a') as f:
            f.write(json.dumps(msg) + '\n')
        req_id = msg['response']['request_id']
        if req_id == 'stale-q':
            # Now acknowledge the real prompt and ask a real question.
            emit({'type': 'user', 'isReplay': True, 'uuid': prompt['uuid'], 'message': prompt['message']})
            emit(question_control('real-q', 'tool-real', 'Real question?'))
        elif req_id == 'real-q':
            emit({'type': 'assistant', 'message': {'id': 'a1', 'model': 'claude-fable-5', 'stop_reason': 'end_turn', 'content': [{'type': 'text', 'text': 'Answered real question'}]}})
            emit({'type': 'result', 'subtype': 'success', 'result': 'Answered real question'})
            break
"#;
    std::fs::write(&script, cli).unwrap();
    let mut bridge = BridgeProcess::spawn_harness_with_args(
        Harness::ClaudeCode,
        Harness::ClaudeCode.blocks_args(),
        Some(format!("exec python3 {}", script.display())),
        Some(("FAKE_PRE_REPLAY_LOG", log.to_str().unwrap())),
        &[("CENTAUR_CLAUDE_EXPECT_USER_REPLAY", "1")],
    );
    bridge.send(json!({
        "type": "user",
        "text": "continue",
        "trace_metadata": {
            "execution_id": "exec-pre-replay-q",
            "supports_user_input": true,
        },
    }));
    // The first (and only) question surfaced to the client must be the post-echo one.
    let request = read_question_method(&mut bridge, "item/tool/requestUserInput");
    assert_eq!(request["params"]["itemId"], "tool-real");
    assert_eq!(
        request["params"]["questions"][0]["question"],
        "Real question?"
    );
    let qid = request["params"]["questions"][0]["id"].as_str().unwrap();
    bridge.send(json!({
        "type": "user_input_response",
        "request_id": request["id"],
        "execution_id": "exec-pre-replay-q",
        "answers": { qid: { "answers": ["Alpha"] } },
    }));
    let done = read_question_method(&mut bridge, "turn/completed");
    assert_eq!(done["params"]["turn"]["status"], "completed");
    let lines = bridge.finish_successfully();
    let question_events: Vec<Value> = lines
        .iter()
        .map(|l| serde_json::from_str::<Value>(l).unwrap())
        .filter(|v| v["method"] == "item/tool/requestUserInput")
        .collect();
    assert_eq!(question_events.len(), 1, "{question_events:?}");

    let responses: Vec<Value> = std::fs::read_to_string(&log)
        .unwrap()
        .lines()
        .map(|l| serde_json::from_str(l).unwrap())
        .collect();
    assert_eq!(responses.len(), 2, "{responses:?}");
    assert_eq!(responses[0]["response"]["request_id"], "stale-q");
    assert_eq!(responses[0]["response"]["response"]["behavior"], "deny");
    assert_eq!(responses[1]["response"]["request_id"], "real-q");
    assert_eq!(responses[1]["response"]["response"]["behavior"], "allow");

    let _ = std::fs::remove_file(script);
    let _ = std::fs::remove_file(log);
}

#[test]
fn fake_claude_background_task_started_after_the_final_stop_keeps_the_turn_open() {
    // The message that launched a background agent stops (`end_turn`) before
    // Claude Code reports the agent started. The stop armed the fallback
    // completion, which stayed armed while the turn was held for the agent
    // and ended the turn 2s into the wait, dropping the follow-up's answer.
    let fake_claude = concat!(
        "printf '%s\\n' '{\"type\":\"system\",\"subtype\":\"init\",\"session_id\":\"claude-session\"}'; ",
        "IFS= read -r _; ",
        "printf '%s\\n' ",
        "'{\"type\":\"assistant\",\"message\":{\"id\":\"msg_1\",\"stop_reason\":\"end_turn\",\"content\":[{\"type\":\"text\",\"text\":\"Started research.\"}]}}' ",
        "'{\"type\":\"system\",\"subtype\":\"task_started\",\"task_id\":\"a1\",\"description\":\"Research\",\"is_backgrounded\":true,\"task_type\":\"local_agent\"}' ",
        "'{\"type\":\"result\",\"subtype\":\"success\",\"result\":\"Started research.\"}'; ",
        "sleep 2.8; printf '%s\\n' ",
        "'{\"type\":\"system\",\"subtype\":\"task_notification\",\"task_id\":\"a1\",\"status\":\"completed\",\"summary\":\"found it\"}' ",
        "'{\"type\":\"stream_event\",\"event\":{\"type\":\"message_start\",\"message\":{\"id\":\"msg_2\",\"content\":[]}}}' ",
        "'{\"type\":\"assistant\",\"message\":{\"id\":\"msg_2\",\"content\":[{\"type\":\"text\",\"text\":\"The answer.\"}]}}' ",
        "'{\"type\":\"stream_event\",\"event\":{\"type\":\"message_delta\",\"delta\":{\"stop_reason\":\"end_turn\"}}}' ",
        "'{\"type\":\"result\",\"subtype\":\"success\",\"result\":\"The answer.\"}'; ",
        "sleep 60"
    );

    let started = Instant::now();
    let run = run_bridge_turn(BridgeTurnConfig {
        harness: Harness::ClaudeCode,
        command_override: Some(fake_claude.to_string()),
        prompt: "research".to_string(),
        timeout: Duration::from_secs(15),
    });

    assert_completed_turn(&run.turn);
    assert_eq!(run.turn.text_from_deltas, "Started research.The answer.");
    assert_eq!(run.turn.turn_completed_count, 1);
    assert!(
        started.elapsed() >= Duration::from_millis(2_800),
        "the turn ended before the follow-up: {:?}",
        started.elapsed()
    );
    assert_codex_v2_turn(&run.turn);
}

#[test]
fn fake_codex_blocks_mode_uses_openrouter_provider_when_model_is_configured() {
    let fake_codex = temp_path("fake-openrouter-codex.sh");
    let fake_codex_log = temp_path("fake-openrouter-codex-requests.jsonl");
    let script = fake_codex_app_server_script(&fake_codex_log);
    write_executable(&fake_codex, script);

    let mut bridge = BridgeProcess::spawn_harness_blocks_envs(
        Harness::Codex,
        None,
        Some((
            "CODEX_BIN",
            fake_codex.to_str().expect("utf-8 fake codex path"),
        )),
        &[("OPENROUTER_MODEL", "openrouter/auto")],
    );
    let turn = bridge.run_blocks_user_turn("say openrouter blocks", Duration::from_secs(10));
    bridge.finish_successfully();

    assert_completed_turn(&turn);
    assert_codex_v2_turn(&turn);

    let requests = std::fs::read_to_string(&fake_codex_log).expect("read fake codex request log");
    let requests: Vec<Value> = requests
        .lines()
        .map(|line| serde_json::from_str(line).expect("fake codex request JSON"))
        .collect();
    let thread_start = requests
        .iter()
        .find(|value| value.get("method").and_then(Value::as_str) == Some("thread/start"))
        .unwrap_or_else(|| panic!("blocks mode did not send thread/start; requests={requests:?}"));
    assert_eq!(
        thread_start
            .pointer("/params/modelProvider")
            .and_then(Value::as_str),
        Some("openrouter")
    );
    assert_eq!(
        thread_start
            .pointer("/params/model")
            .and_then(Value::as_str),
        Some("openrouter/auto"),
        "the thread must start on the turn's model, not switch to it on the first turn"
    );
    let turn_start = requests
        .iter()
        .find(|value| value.get("method").and_then(Value::as_str) == Some("turn/start"))
        .unwrap_or_else(|| panic!("blocks mode did not send turn/start; requests={requests:?}"));
    assert_eq!(
        turn_start.pointer("/params/model").and_then(Value::as_str),
        Some("openrouter/auto")
    );

    let _ = std::fs::remove_file(fake_codex);
    let _ = std::fs::remove_file(fake_codex_log);
}

#[test]
fn fake_codex_blocks_mode_uses_openrouter_provider_for_explicit_model_slug() {
    let fake_codex = temp_path("fake-openrouter-flag-codex.sh");
    let fake_codex_log = temp_path("fake-openrouter-flag-codex-requests.jsonl");
    let script = fake_codex_app_server_script(&fake_codex_log);
    write_executable(&fake_codex, script);

    let mut bridge = BridgeProcess::spawn_harness_blocks(
        Harness::Codex,
        None,
        Some((
            "CODEX_BIN",
            fake_codex.to_str().expect("utf-8 fake codex path"),
        )),
    );
    let turn = bridge.run_blocks_user_turn_with_model(
        "say explicit openrouter blocks",
        Some("anthropic/claude-fable-5"),
        Duration::from_secs(10),
    );
    bridge.finish_successfully();

    assert_completed_turn(&turn);
    assert_codex_v2_turn(&turn);

    let requests = std::fs::read_to_string(&fake_codex_log).expect("read fake codex request log");
    let requests: Vec<Value> = requests
        .lines()
        .map(|line| serde_json::from_str(line).expect("fake codex request JSON"))
        .collect();
    let thread_start = requests
        .iter()
        .find(|value| value.get("method").and_then(Value::as_str) == Some("thread/start"))
        .unwrap_or_else(|| panic!("blocks mode did not send thread/start; requests={requests:?}"));
    assert_eq!(
        thread_start
            .pointer("/params/modelProvider")
            .and_then(Value::as_str),
        Some("openrouter")
    );
    assert_eq!(
        thread_start
            .pointer("/params/model")
            .and_then(Value::as_str),
        Some("anthropic/claude-fable-5"),
        "the thread must start on the turn's model, not switch to it on the first turn"
    );
    let turn_start = requests
        .iter()
        .find(|value| value.get("method").and_then(Value::as_str) == Some("turn/start"))
        .unwrap_or_else(|| panic!("blocks mode did not send turn/start; requests={requests:?}"));
    assert_eq!(
        turn_start.pointer("/params/model").and_then(Value::as_str),
        Some("anthropic/claude-fable-5")
    );

    let _ = std::fs::remove_file(fake_codex);
    let _ = std::fs::remove_file(fake_codex_log);
}

#[test]
fn fake_codex_blocks_mode_resumes_thread_on_the_configured_model() {
    let fake_codex = temp_path("fake-resume-model-codex.sh");
    let fake_codex_log = temp_path("fake-resume-model-codex-requests.jsonl");
    let script = fake_codex_app_server_script(&fake_codex_log);
    write_executable(&fake_codex, script);

    let mut bridge = BridgeProcess::spawn_harness_blocks_envs(
        Harness::Codex,
        None,
        Some((
            "CODEX_BIN",
            fake_codex.to_str().expect("utf-8 fake codex path"),
        )),
        &[
            ("CODEX_CONTINUE_THREAD_ID", "thread-1"),
            ("CODEX_MODEL", "gpt-test-model"),
        ],
    );
    let turn = bridge.run_blocks_user_turn("say resumed blocks", Duration::from_secs(10));
    bridge.finish_successfully();

    assert_completed_turn(&turn);
    assert_codex_v2_turn(&turn);

    let requests = std::fs::read_to_string(&fake_codex_log).expect("read fake codex request log");
    let requests: Vec<Value> = requests
        .lines()
        .map(|line| serde_json::from_str(line).expect("fake codex request JSON"))
        .collect();
    let thread_resume = requests
        .iter()
        .find(|value| value.get("method").and_then(Value::as_str) == Some("thread/resume"))
        .unwrap_or_else(|| panic!("blocks mode did not send thread/resume; requests={requests:?}"));
    assert_eq!(
        thread_resume
            .pointer("/params/model")
            .and_then(Value::as_str),
        Some("gpt-test-model"),
        "the resumed thread must run on the turn's model, not switch to it on the first turn"
    );
    let turn_start = requests
        .iter()
        .find(|value| value.get("method").and_then(Value::as_str) == Some("turn/start"))
        .unwrap_or_else(|| panic!("blocks mode did not send turn/start; requests={requests:?}"));
    assert_eq!(
        turn_start.pointer("/params/model").and_then(Value::as_str),
        Some("gpt-test-model")
    );

    let _ = std::fs::remove_file(fake_codex);
    let _ = std::fs::remove_file(fake_codex_log);
}

#[test]
fn fake_codex_blocks_mode_uses_bedrock_provider_when_selected() {
    let fake_codex = temp_path("fake-bedrock-codex.sh");
    let fake_codex_log = temp_path("fake-bedrock-codex-requests.jsonl");
    let script = fake_codex_app_server_script(&fake_codex_log);
    write_executable(&fake_codex, script);

    let mut bridge = BridgeProcess::spawn_harness_blocks(
        Harness::Codex,
        None,
        Some((
            "CODEX_BIN",
            fake_codex.to_str().expect("utf-8 fake codex path"),
        )),
    );
    // The `--bedrock` Slack flag rides the blocks `provider` field; it must pin
    // codex's `amazon-bedrock` provider even though the Bedrock model id carries
    // no `/` slug (which would otherwise route nowhere special).
    let user_line = json!({
        "type": "user",
        "thread_key": "slack:C123:123.456",
        "provider": "amazon-bedrock",
        "model": "anthropic.claude-sonnet-4-5",
        "message": {
            "role": "user",
            "content": [{"type": "text", "text": "say bedrock blocks"}],
        },
    });
    let turn = bridge.run_blocks_user_line(user_line, Duration::from_secs(10));
    bridge.finish_successfully();

    assert_completed_turn(&turn);
    assert_codex_v2_turn(&turn);

    let requests = std::fs::read_to_string(&fake_codex_log).expect("read fake codex request log");
    let requests: Vec<Value> = requests
        .lines()
        .map(|line| serde_json::from_str(line).expect("fake codex request JSON"))
        .collect();
    let thread_start = requests
        .iter()
        .find(|value| value.get("method").and_then(Value::as_str) == Some("thread/start"))
        .unwrap_or_else(|| panic!("blocks mode did not send thread/start; requests={requests:?}"));
    assert_eq!(
        thread_start
            .pointer("/params/modelProvider")
            .and_then(Value::as_str),
        Some("amazon-bedrock")
    );
    let turn_start = requests
        .iter()
        .find(|value| value.get("method").and_then(Value::as_str) == Some("turn/start"))
        .unwrap_or_else(|| panic!("blocks mode did not send turn/start; requests={requests:?}"));
    assert_eq!(
        turn_start.pointer("/params/model").and_then(Value::as_str),
        Some("anthropic.claude-sonnet-4-5")
    );

    let _ = std::fs::remove_file(fake_codex);
    let _ = std::fs::remove_file(fake_codex_log);
}

#[test]
fn fake_amp_app_server_streams_codex_v2_notifications() {
    let fake_amp = concat!(
        "printf '%s\\n' ",
        "'{\"type\":\"system\",\"subtype\":\"init\",\"session_id\":\"T-amp-session\"}' ",
        "'{\"type\":\"assistant\",\"is_partial\":true,\"message\":{\"id\":\"msg_1\",\"content\":[{\"type\":\"text\",\"text\":\"am\"}]}}' ",
        "'{\"type\":\"assistant\",\"is_partial\":true,\"message\":{\"id\":\"msg_1\",\"content\":[{\"type\":\"text\",\"text\":\"amp\"}]}}' ",
        "'{\"type\":\"assistant\",\"is_partial\":false,\"message\":{\"id\":\"msg_1\",\"content\":[{\"type\":\"text\",\"text\":\"amp\"}]}}' ",
        "'{\"type\":\"result\",\"subtype\":\"success\",\"result\":\"amp\"}'"
    );

    let run = run_bridge_turn(BridgeTurnConfig {
        harness: Harness::Amp,
        command_override: Some(fake_amp.to_string()),
        prompt: "say amp".to_string(),
        timeout: Duration::from_secs(10),
    });

    assert_completed_turn(&run.turn);
    assert_eq!(run.turn.text_from_deltas, "amp");
    assert_codex_v2_turn(&run.turn);
}

const SUGGESTION_CLI: &str = r#"#!/usr/bin/env python3
import json, os, pathlib, sys, threading, time
generation = 0
def emit(value):
    print(json.dumps(value), flush=True)
def suggest(text, session='suggestion-session'):
    emit({'type':'prompt_suggestion', 'session_id':session, 'suggestion':text, 'uuid':'native-id'})
def later(text, delay, owner, cancel):
    time.sleep(delay)
    if not cancel or owner == generation:
        suggest(text)
for raw in sys.stdin:
    value = json.loads(raw)
    if value.get('type') != 'user':
        continue
    generation += 1
    if generation == 1:
        emit({'type':'system','subtype':'init','session_id':'suggestion-session'})
    mode = value['message']['content'][0]['text']
    if mode == 'early':
        suggest('Old prediction before the result')
    emit({'type':'assistant','message':{'id':'answer-'+str(generation),'role':'assistant','content':[{'type':'text','text':'Answer '+mode}],'stop_reason':'end_turn'}})
    if mode == 'next':
        time.sleep(0.4)
    emit({'type':'result','subtype':'success','result':'Answer '+mode})
    if mode == 'delayed':
        deadline = time.monotonic() + 8
        while not pathlib.Path(os.environ['FAKE_SUGGESTION_RELEASE']).exists() and time.monotonic() < deadline:
            time.sleep(0.01)
        suggest('Foreign prediction', 'another-session')
        suggest('')
        suggest('x'*501)
        suggest('Run the tests')
        suggest('Duplicate prediction')
    elif mode == 'queued':
        threading.Thread(target=later, args=('Superseded prediction', 0.2, generation, True), daemon=True).start()
    elif mode == 'late':
        threading.Thread(target=later, args=('Prediction after deadline', 2.2, generation, False), daemon=True).start()
    elif mode == 'next':
        suggest('Next answer prediction')
    elif mode == 'closed':
        os.close(1)
        time.sleep(60)
"#;

fn suggestion_bridge() -> (BridgeProcess, PathBuf, PathBuf) {
    let script = temp_path("native-suggestion-cli.py");
    let release = temp_path("native-suggestion-release");
    std::fs::write(&script, SUGGESTION_CLI).unwrap();
    let bridge = BridgeProcess::spawn_harness_blocks(
        Harness::ClaudeCode,
        Some(format!("exec python3 {}", script.display())),
        Some(("FAKE_SUGGESTION_RELEASE", release.to_str().unwrap())),
    );
    (bridge, script, release)
}

fn suggestion_user(mode: &str, enabled: bool) -> Value {
    json!({
        "type":"user",
        "thread_key":"slack:T123:D123:123.456",
        "trace_metadata":{"supports_prompt_suggestions":enabled},
        "text":mode,
    })
}

fn suggestion_notifications(lines: &[String]) -> Vec<Value> {
    lines
        .iter()
        .filter_map(|line| {
            let value: Value = serde_json::from_str(line).unwrap();
            (value["method"] == "turn/promptSuggestion").then_some(value)
        })
        .collect()
}

fn read_final_suggestion_answer(bridge: &mut BridgeProcess) -> Value {
    let deadline = Instant::now() + Duration::from_secs(10);
    loop {
        let value = bridge.read_json(deadline);
        assert_ne!(
            value["method"], "turn/completed",
            "answer must flush before completion"
        );
        if value["method"] == "item/completed" && value["params"]["item"]["type"] == "agentMessage"
        {
            return value;
        }
    }
}

#[test]
fn fake_claude_prompt_suggestion_follows_the_visible_answer_before_completion() {
    let (mut bridge, script, release) = suggestion_bridge();
    bridge.send(suggestion_user("delayed", true));
    let answer = read_final_suggestion_answer(&mut bridge);
    // The native fixture cannot emit its suggestion until the final answer
    // has reached this client: no buffering the answer behind prediction.
    std::fs::write(&release, "continue").unwrap();
    let suggestion = read_question_method(&mut bridge, "turn/promptSuggestion");
    assert_eq!(suggestion["params"]["suggestion"], "Run the tests");
    assert_eq!(
        suggestion["params"]["threadId"],
        answer["params"]["threadId"]
    );
    assert_eq!(suggestion["params"]["turnId"], answer["params"]["turnId"]);
    let done = read_question_method(&mut bridge, "turn/completed");
    assert_eq!(done["params"]["turn"]["status"], "completed");
    let lines = bridge.finish_successfully();
    assert_eq!(suggestion_notifications(&lines).len(), 1);
    let _ = std::fs::remove_file(script);
    let _ = std::fs::remove_file(release);
}

#[test]
fn fake_claude_prompt_suggestion_is_optional_and_requires_a_native_result() {
    for mode in ["none", "early"] {
        let (mut bridge, script, _) = suggestion_bridge();
        let turn = bridge.run_blocks_user_line(suggestion_user(mode, true), Duration::from_secs(5));
        assert_completed_turn(&turn);
        assert_eq!(turn.text_from_deltas, format!("Answer {mode}"));
        assert!(suggestion_notifications(&bridge.finish_successfully()).is_empty());
        let _ = std::fs::remove_file(script);
    }
}

#[test]
fn fake_claude_prompt_suggestion_disabled_completes_without_waiting() {
    let (mut bridge, script, _) = suggestion_bridge();
    bridge.send(suggestion_user("delayed", false));
    read_final_suggestion_answer(&mut bridge);
    // The fixture is still waiting for a release marker that is never sent.
    let done = bridge.read_blocks_turn(Instant::now() + Duration::from_secs(1));
    assert_completed_turn(&done);
    assert!(suggestion_notifications(&bridge.finish_successfully()).is_empty());
    let _ = std::fs::remove_file(script);
}

#[test]
fn fake_claude_prompt_suggestion_tail_is_interruptible() {
    let (mut bridge, script, _) = suggestion_bridge();
    bridge.send(suggestion_user("none", true));
    read_final_suggestion_answer(&mut bridge);
    thread::sleep(Duration::from_millis(100));
    bridge.send(json!({"type":"interrupt"}));
    let done = read_question_method(&mut bridge, "turn/completed");
    assert_eq!(done["params"]["turn"]["status"], "interrupted");
    assert!(suggestion_notifications(&bridge.finish_successfully()).is_empty());
    let _ = std::fs::remove_file(script);
}

#[test]
fn fake_claude_prompt_suggestion_eof_does_not_wait_for_a_live_child() {
    let (mut bridge, script, _) = suggestion_bridge();
    bridge.send(suggestion_user("closed", true));
    read_final_suggestion_answer(&mut bridge);
    let done = bridge.read_blocks_turn(Instant::now() + Duration::from_secs(1));
    assert_completed_turn(&done);
    assert!(suggestion_notifications(&bridge.finish_successfully()).is_empty());
    let _ = std::fs::remove_file(script);
}

#[test]
fn fake_claude_queued_input_supersedes_the_old_prompt_suggestion() {
    let (mut bridge, script, _) = suggestion_bridge();
    bridge.send(suggestion_user("queued", true));
    read_final_suggestion_answer(&mut bridge);
    bridge.send(suggestion_user("queued", true));
    bridge.send(suggestion_user("next", true));
    let first = read_question_method(&mut bridge, "turn/completed");
    assert_eq!(first["params"]["turn"]["status"], "completed");
    assert!(suggestion_notifications(&bridge.stdout_lines).is_empty());
    let second = read_question_method(&mut bridge, "turn/completed");
    assert_eq!(second["params"]["turn"]["status"], "completed");
    assert!(suggestion_notifications(&bridge.stdout_lines).is_empty());
    let suggestion = read_question_method(&mut bridge, "turn/promptSuggestion");
    let third = read_question_method(&mut bridge, "turn/completed");
    assert_ne!(
        first["params"]["turn"]["id"],
        second["params"]["turn"]["id"]
    );
    assert_eq!(
        suggestion["params"]["turnId"],
        third["params"]["turn"]["id"]
    );
    assert_eq!(suggestion["params"]["suggestion"], "Next answer prediction");
    assert_eq!(
        suggestion_notifications(&bridge.finish_successfully()).len(),
        1
    );
    let _ = std::fs::remove_file(script);
}

#[test]
fn fake_claude_runtime_steer_during_suggestion_tail_finishes_in_the_same_turn() {
    let (mut bridge, script, _) = suggestion_bridge();
    bridge.send(suggestion_user("queued", true));
    let first = read_final_suggestion_answer(&mut bridge);
    let mut steer = suggestion_user("next", true);
    steer["trace_metadata"]["action"] = json!("steer_active_execution");
    bridge.send(steer);
    let second = read_final_suggestion_answer(&mut bridge);
    assert_eq!(first["params"]["turnId"], second["params"]["turnId"]);
    let suggestion = read_question_method(&mut bridge, "turn/promptSuggestion");
    assert_eq!(suggestion["params"]["suggestion"], "Next answer prediction");
    let done = read_question_method(&mut bridge, "turn/completed");
    assert_eq!(done["params"]["turn"]["id"], first["params"]["turnId"]);
    assert_eq!(done["params"]["turn"]["status"], "completed");
    let lines = bridge.finish_successfully();
    assert_eq!(suggestion_notifications(&lines).len(), 1);
    let turns_started = lines
        .iter()
        .filter(|line| serde_json::from_str::<Value>(line).unwrap()["method"] == "turn/started")
        .count();
    assert_eq!(
        turns_started, 1,
        "consumed steer must not run again from queue"
    );
    let _ = std::fs::remove_file(script);
}

#[test]
fn fake_claude_runtime_steer_after_suggestion_tail_keeps_its_queued_fallback() {
    let (mut bridge, script, _) = suggestion_bridge();
    let first = bridge.run_blocks_user_line(suggestion_user("none", true), Duration::from_secs(5));
    assert_completed_turn(&first);
    let mut steer = suggestion_user("next", true);
    steer["trace_metadata"]["action"] = json!("steer_active_execution");
    let second = bridge.run_blocks_user_line(steer, Duration::from_secs(5));
    assert_completed_turn(&second);
    assert_eq!(second.text_from_deltas, "Answer next");
    assert_ne!(first.turn_id, second.turn_id);
    let suggestions = suggestion_notifications(&bridge.finish_successfully());
    assert_eq!(suggestions.len(), 1);
    assert_eq!(suggestions[0]["params"]["turnId"], second.turn_id);
    let _ = std::fs::remove_file(script);
}

#[test]
fn fake_claude_prompt_suggestion_after_deadline_cannot_poison_the_next_answer() {
    let (mut bridge, script, _) = suggestion_bridge();
    let first = bridge.run_blocks_user_line(suggestion_user("late", true), Duration::from_secs(5));
    assert_completed_turn(&first);
    let second = bridge.run_blocks_user_line(suggestion_user("next", true), Duration::from_secs(5));
    assert_completed_turn(&second);
    let suggestions = suggestion_notifications(&bridge.finish_successfully());
    assert_eq!(suggestions.len(), 1);
    assert_eq!(suggestions[0]["params"]["turnId"], second.turn_id);
    assert_eq!(
        suggestions[0]["params"]["suggestion"],
        "Next answer prediction"
    );
    let _ = std::fs::remove_file(script);
}

#[test]
fn fake_claude_blocks_mode_accepts_user_blocks_by_default() {
    let fake_claude = concat!(
        "printf '%s\\n' ",
        "'{\"type\":\"system\",\"subtype\":\"init\",\"session_id\":\"claude-session\"}' ",
        "'{\"type\":\"assistant\",\"is_partial\":true,\"message\":{\"id\":\"msg_1\",\"content\":[{\"type\":\"text\",\"text\":\"blo\"}]}}' ",
        "'{\"type\":\"assistant\",\"is_partial\":true,\"message\":{\"id\":\"msg_1\",\"content\":[{\"type\":\"text\",\"text\":\"blocks\"}]}}' ",
        "'{\"type\":\"assistant\",\"is_partial\":false,\"message\":{\"id\":\"msg_1\",\"content\":[{\"type\":\"text\",\"text\":\"blocks\"}]}}' ",
        "'{\"type\":\"result\",\"subtype\":\"success\",\"result\":\"blocks\"}'"
    );

    let run = run_blocks_turn(BridgeTurnConfig {
        harness: Harness::ClaudeCode,
        command_override: Some(fake_claude.to_string()),
        prompt: "say blocks".to_string(),
        timeout: Duration::from_secs(10),
    });

    assert_completed_turn(&run.turn);
    assert_eq!(run.turn.text_from_deltas, "blocks");
    assert_codex_v2_turn(&run.turn);
    assert!(
        run.stdout_lines
            .iter()
            .all(|line| response_id(&serde_json::from_str(line).expect("JSON stdout")).is_none()),
        "blocks mode should emit notifications only, not JSON-RPC responses"
    );
}

#[test]
fn blocks_mode_runs_session_prompt_hooks_once_before_the_harness_starts() {
    // A real overlay hook prints to stdout, which must never reach the protocol
    // channel. The fake composer records each run and copies the hook output it
    // is given into the prompt the fake harness reads.
    let overlay = temp_path("session-prompt-overlay");
    let hook = overlay.join("services/sandbox/hooks/session-prompt.sh");
    std::fs::create_dir_all(hook.parent().expect("hook dir")).expect("create hook dir");
    std::fs::write(&hook, "printf hooked\n").expect("write hook");
    let prompt = temp_path("session-prompt.md");
    let runs = temp_path("session-prompt-runs.log");
    let composer = temp_path("fake-compose-system-prompt.sh");
    write_executable(
        &composer,
        format!(
            concat!(
                "#!/bin/sh\n",
                "echo \"$1 $2 $3\" >> {runs}\n",
                "cat \"$4\" > {prompt}\n",
                "echo not-json\n"
            ),
            runs = shell_quote(&runs),
            prompt = shell_quote(&prompt),
        ),
    );
    let fake_claude = format!(
        concat!(
            "text=$(cat {prompt}); ",
            "printf '%s\\n' ",
            "'{{\"type\":\"system\",\"subtype\":\"init\",\"session_id\":\"claude-session\"}}' ",
            "\"{{\\\"type\\\":\\\"assistant\\\",\\\"is_partial\\\":false,\\\"message\\\":{{\\\"id\\\":\\\"msg_1\\\",\\\"content\\\":[{{\\\"type\\\":\\\"text\\\",\\\"text\\\":\\\"$text\\\"}}]}}}}\" ",
            "\"{{\\\"type\\\":\\\"result\\\",\\\"subtype\\\":\\\"success\\\",\\\"result\\\":\\\"$text\\\"}}\""
        ),
        prompt = shell_quote(&prompt),
    );
    let overlay_path = overlay.to_string_lossy().into_owned();
    let composer_path = composer.to_string_lossy().into_owned();

    let mut bridge = BridgeProcess::spawn_harness_blocks_envs(
        Harness::ClaudeCode,
        Some(fake_claude),
        None,
        &[
            ("CENTAUR_OVERLAY_REPO_DIRS", &overlay_path),
            ("CENTAUR_COMPOSE_SYSTEM_PROMPT_BIN", &composer_path),
        ],
    );
    let first = bridge.run_blocks_user_turn("first", Duration::from_secs(10));
    let second = bridge.run_blocks_user_turn("second", Duration::from_secs(10));
    bridge.finish_successfully();

    assert_completed_turn(&first);
    assert_eq!(first.text_from_deltas, "hooked");
    assert_completed_turn(&second);
    assert_eq!(
        std::fs::read_to_string(&runs).expect("composer runs"),
        "--target-prompt AGENTS.md --session-prompt\n"
    );
    for path in [&prompt, &runs, &composer] {
        let _ = std::fs::remove_file(path);
    }
    let _ = std::fs::remove_dir_all(&overlay);
}

#[test]
fn blocks_mode_recomposes_the_prompt_without_hook_output() {
    // A warm sandbox composes its prompt at boot; an overlay prompt changed
    // since then must still reach the first turn, even with no hook to run.
    let overlay = temp_path("session-prompt-no-hook-overlay");
    std::fs::create_dir_all(&overlay).expect("create overlay dir");
    let prompt = temp_path("session-prompt-no-hook.md");
    std::fs::write(&prompt, "boot").expect("write boot prompt");
    let runs = temp_path("session-prompt-no-hook-runs.log");
    let composer = temp_path("fake-compose-system-prompt-no-hook.sh");
    write_executable(
        &composer,
        format!(
            concat!(
                "#!/bin/sh\n",
                "echo \"$*\" >> {runs}\n",
                "printf recomposed > {prompt}\n"
            ),
            runs = shell_quote(&runs),
            prompt = shell_quote(&prompt),
        ),
    );
    let fake_claude = format!(
        concat!(
            "text=$(cat {prompt}); ",
            "printf '%s\\n' ",
            "'{{\"type\":\"system\",\"subtype\":\"init\",\"session_id\":\"claude-session\"}}' ",
            "\"{{\\\"type\\\":\\\"assistant\\\",\\\"is_partial\\\":false,\\\"message\\\":{{\\\"id\\\":\\\"msg_1\\\",\\\"content\\\":[{{\\\"type\\\":\\\"text\\\",\\\"text\\\":\\\"$text\\\"}}]}}}}\" ",
            "\"{{\\\"type\\\":\\\"result\\\",\\\"subtype\\\":\\\"success\\\",\\\"result\\\":\\\"$text\\\"}}\""
        ),
        prompt = shell_quote(&prompt),
    );
    let overlay_path = overlay.to_string_lossy().into_owned();
    let composer_path = composer.to_string_lossy().into_owned();

    let mut bridge = BridgeProcess::spawn_harness_blocks_envs(
        Harness::ClaudeCode,
        Some(fake_claude),
        None,
        &[
            ("CENTAUR_OVERLAY_REPO_DIRS", &overlay_path),
            ("CENTAUR_COMPOSE_SYSTEM_PROMPT_BIN", &composer_path),
        ],
    );
    let first = bridge.run_blocks_user_turn("first", Duration::from_secs(10));
    bridge.finish_successfully();

    assert_completed_turn(&first);
    assert_eq!(first.text_from_deltas, "recomposed");
    assert_eq!(
        std::fs::read_to_string(&runs).expect("composer runs"),
        "--target-prompt AGENTS.md\n"
    );
    for path in [&prompt, &runs, &composer] {
        let _ = std::fs::remove_file(path);
    }
    let _ = std::fs::remove_dir_all(&overlay);
}

#[test]
fn fake_claude_blocks_mode_applies_reasoning_effort_per_turn() {
    // Claude Code outlives each turn, so the blocks `reasoning` field reaches it
    // in-band as an `apply_flag_settings` control request ahead of the user
    // message. A turn without reasoning restores the configured default once.
    let stdin_log = temp_path("fake-claude-effort-stdin.jsonl");
    let fake_claude = format!(
        concat!(
            "printf '%s\\n' '{{\"type\":\"system\",\"subtype\":\"init\",\"session_id\":\"claude-session\"}}'; ",
            "while IFS= read -r line; do ",
            "printf '%s\\n' \"$line\" >> '{log}'; ",
            "case \"$line\" in ",
            "*'\"type\":\"control_request\"'*) ",
            "printf '%s\\n' '{{\"type\":\"control_response\",\"response\":{{\"subtype\":\"success\"}}}}' ;; ",
            "*) printf '%s\\n' ",
            "'{{\"type\":\"assistant\",\"is_partial\":false,\"message\":{{\"id\":\"msg_1\",\"content\":[{{\"type\":\"text\",\"text\":\"effort\"}}]}}}}' ",
            "'{{\"type\":\"result\",\"subtype\":\"success\",\"result\":\"effort\"}}' ;; ",
            "esac; done"
        ),
        log = stdin_log.display()
    );

    let mut bridge =
        BridgeProcess::spawn_harness_blocks(Harness::ClaudeCode, Some(fake_claude), None);
    for (text, reasoning) in [
        ("think hard", Some("MAX")),
        ("default", None),
        ("again", None),
    ] {
        let mut user_line = json!({
            "type": "user",
            "thread_key": "slack:C123:123.456",
            "message": {
                "role": "user",
                "content": [{"type": "text", "text": text}],
            },
        });
        if let Some(reasoning) = reasoning {
            user_line["reasoning"] = json!(reasoning);
        }
        let turn = bridge.run_blocks_user_line(user_line, Duration::from_secs(10));
        assert_completed_turn(&turn);
        assert_eq!(turn.text_from_deltas, "effort");
    }
    bridge.finish_successfully();

    let stdin = std::fs::read_to_string(&stdin_log).expect("read fake claude stdin log");
    let lines: Vec<Value> = stdin
        .lines()
        .map(|line| serde_json::from_str(line).expect("fake claude stdin JSON"))
        .collect();
    let summary: Vec<Value> = lines
        .iter()
        .map(|line| match line["type"].as_str() {
            Some("control_request") => line["request"].clone(),
            _ => line["message"]["content"][0]["text"].clone(),
        })
        .collect();
    assert_eq!(
        summary,
        vec![
            json!({"subtype": "apply_flag_settings", "settings": {"effortLevel": "max"}}),
            json!("think hard"),
            json!({"subtype": "apply_flag_settings", "settings": {"effortLevel": null}}),
            json!("default"),
            json!("again"),
        ],
        "stdin={stdin}"
    );

    let _ = std::fs::remove_file(stdin_log);
}

#[test]
fn fake_amp_blocks_mode_accepts_user_blocks_by_default() {
    let fake_amp = concat!(
        "printf '%s\\n' ",
        "'{\"type\":\"system\",\"subtype\":\"init\",\"session_id\":\"T-amp-session\"}' ",
        "'{\"type\":\"assistant\",\"is_partial\":true,\"message\":{\"id\":\"msg_1\",\"content\":[{\"type\":\"text\",\"text\":\"bl\"}]}}' ",
        "'{\"type\":\"assistant\",\"is_partial\":true,\"message\":{\"id\":\"msg_1\",\"content\":[{\"type\":\"text\",\"text\":\"block amp\"}]}}' ",
        "'{\"type\":\"assistant\",\"is_partial\":false,\"message\":{\"id\":\"msg_1\",\"content\":[{\"type\":\"text\",\"text\":\"block amp\"}]}}' ",
        "'{\"type\":\"result\",\"subtype\":\"success\",\"result\":\"block amp\"}'"
    );

    let run = run_blocks_turn(BridgeTurnConfig {
        harness: Harness::Amp,
        command_override: Some(fake_amp.to_string()),
        prompt: "say block amp".to_string(),
        timeout: Duration::from_secs(10),
    });

    assert_completed_turn(&run.turn);
    assert_eq!(run.turn.text_from_deltas, "block amp");
    assert_codex_v2_turn(&run.turn);
}

#[test]
fn fake_claude_blocks_mode_interrupts_back_to_back_stop() {
    let fake_claude = concat!(
        "printf '%s\\n' ",
        "'{\"type\":\"system\",\"subtype\":\"init\",\"session_id\":\"claude-session\"}'; ",
        "while IFS= read -r _; do sleep 60; done"
    );

    let mut bridge = BridgeProcess::spawn_harness_blocks(
        Harness::ClaudeCode,
        Some(fake_claude.to_string()),
        None,
    );
    let turn = bridge.run_blocks_interrupted_turn("hang until stopped", Duration::from_secs(10));
    bridge.finish_successfully();

    assert_eq!(turn.terminal_status.as_deref(), Some("interrupted"));
    assert!(
        turn.methods.contains(&"turn/started".to_string()),
        "missing turn/started; got {:?}",
        turn.methods
    );
    assert!(
        turn.methods.contains(&"turn/completed".to_string()),
        "missing turn/completed; got {:?}",
        turn.methods
    );
}

#[test]
fn fake_codex_blocks_mode_spawns_app_server_and_translates_user_blocks() {
    let fake_codex = temp_path("fake-codex.sh");
    let fake_codex_log = temp_path("fake-codex-requests.jsonl");
    let script = fake_codex_app_server_script(&fake_codex_log);
    write_executable(&fake_codex, script);

    let mut bridge = BridgeProcess::spawn_harness_blocks(
        Harness::Codex,
        None,
        Some((
            "CODEX_BIN",
            fake_codex.to_str().expect("utf-8 fake codex path"),
        )),
    );
    let turn = bridge.run_blocks_user_turn("say codex blocks", Duration::from_secs(10));
    let stdout_lines = bridge.finish_successfully();

    assert_completed_turn(&turn);
    assert_eq!(turn.text_from_deltas, "codex blocks");
    assert_codex_v2_turn(&turn);
    assert!(
        stdout_lines
            .iter()
            .all(|line| response_id(&serde_json::from_str(line).expect("JSON stdout")).is_none()),
        "blocks mode should emit notifications only, not JSON-RPC responses"
    );

    let requests = std::fs::read_to_string(&fake_codex_log).expect("read fake codex request log");
    let requests: Vec<Value> = requests
        .lines()
        .map(|line| serde_json::from_str(line).expect("fake codex request JSON"))
        .collect();
    assert!(
        requests
            .iter()
            .any(|value| value.get("method").and_then(Value::as_str) == Some("thread/start")),
        "blocks mode should start a Codex app-server thread; requests={requests:?}"
    );
    let turn_start = requests
        .iter()
        .find(|value| value.get("method").and_then(Value::as_str) == Some("turn/start"))
        .unwrap_or_else(|| panic!("blocks mode did not send turn/start; requests={requests:?}"));
    assert_eq!(
        turn_start
            .pointer("/params/threadId")
            .and_then(Value::as_str),
        Some("thread-1")
    );
    assert_eq!(
        turn_start
            .pointer("/params/input/0/text")
            .and_then(Value::as_str),
        Some("say codex blocks")
    );

    let _ = std::fs::remove_file(fake_codex);
    let _ = std::fs::remove_file(fake_codex_log);
}

#[test]
fn fake_codex_blocks_mode_queues_active_turns_in_order() {
    let fake_codex = temp_path("fake-queued-codex.sh");
    let fake_codex_log = temp_path("fake-queued-codex-requests.jsonl");
    let script = fake_codex_app_server_script(&fake_codex_log);
    write_executable(&fake_codex, script);

    let mut bridge = BridgeProcess::spawn_harness_blocks_envs(
        Harness::Codex,
        None,
        Some((
            "CODEX_BIN",
            fake_codex.to_str().expect("utf-8 fake codex path"),
        )),
        &[("FAKE_CODEX_TURN_DELAY", "0.2")],
    );
    for prompt in ["first queued turn", "second queued turn"] {
        bridge.send(json!({
            "type": "user",
            "thread_key": "slack:C123:123.456",
            "trace_metadata": {
                "source": "slackbotv2",
                "action": "execute"
            },
            "message": {
                "role": "user",
                "content": [{"type": "text", "text": prompt}],
            },
        }));
    }

    let deadline = Instant::now() + Duration::from_secs(10);
    let first = bridge.read_blocks_turn(deadline);
    let second = bridge.read_blocks_turn(deadline);
    bridge.finish_successfully();

    assert_completed_turn(&first);
    assert_completed_turn(&second);

    let requests = std::fs::read_to_string(&fake_codex_log).expect("read fake codex request log");
    let turn_starts: Vec<Value> = requests
        .lines()
        .map(|line| serde_json::from_str(line).expect("fake codex request JSON"))
        .filter(|value: &Value| value.get("method").and_then(Value::as_str) == Some("turn/start"))
        .collect();
    assert_eq!(turn_starts.len(), 2, "both queued turns must execute");
    assert_eq!(
        turn_starts[0]
            .pointer("/params/input/0/text")
            .and_then(Value::as_str),
        Some("first queued turn")
    );
    assert_eq!(
        turn_starts[1]
            .pointer("/params/input/0/text")
            .and_then(Value::as_str),
        Some("second queued turn")
    );

    let _ = std::fs::remove_file(fake_codex);
    let _ = std::fs::remove_file(fake_codex_log);
}

#[test]
fn fake_codex_blocks_mode_interrupts_active_turn() {
    let fake_codex = temp_path("fake-interruptible-codex.sh");
    let fake_codex_log = temp_path("fake-interruptible-codex-requests.jsonl");
    let script = fake_codex_interruptible_app_server_script(&fake_codex_log);
    write_executable(&fake_codex, script);

    let mut bridge = BridgeProcess::spawn_harness_blocks(
        Harness::Codex,
        None,
        Some((
            "CODEX_BIN",
            fake_codex.to_str().expect("utf-8 fake codex path"),
        )),
    );
    let turn = bridge.run_blocks_interrupted_turn("hang until stopped", Duration::from_secs(10));
    let stdout_lines = bridge.finish_successfully();

    assert_eq!(turn.terminal_status.as_deref(), Some("interrupted"));
    assert!(
        turn.methods.contains(&"turn/started".to_string()),
        "missing turn/started; got {:?}",
        turn.methods
    );
    assert!(
        turn.methods.contains(&"turn/completed".to_string()),
        "missing turn/completed; got {:?}",
        turn.methods
    );
    assert!(
        stdout_lines
            .iter()
            .all(|line| response_id(&serde_json::from_str(line).expect("JSON stdout")).is_none()),
        "blocks mode should emit notifications only, not JSON-RPC responses"
    );

    let requests = std::fs::read_to_string(&fake_codex_log).expect("read fake codex request log");
    let requests: Vec<Value> = requests
        .lines()
        .map(|line| serde_json::from_str(line).expect("fake codex request JSON"))
        .collect();
    let interrupt = requests
        .iter()
        .find(|value| value.get("method").and_then(Value::as_str) == Some("turn/interrupt"))
        .unwrap_or_else(|| {
            panic!("blocks mode did not send turn/interrupt; requests={requests:?}")
        });
    assert_eq!(
        interrupt
            .pointer("/params/threadId")
            .and_then(Value::as_str),
        Some("thread-1")
    );
    assert_eq!(
        interrupt.pointer("/params/turnId").and_then(Value::as_str),
        Some("turn-1")
    );

    let _ = std::fs::remove_file(fake_codex);
    let _ = std::fs::remove_file(fake_codex_log);
}

#[test]
fn fake_codex_blocks_mode_steers_active_turn() {
    let fake_codex = temp_path("fake-steerable-codex.sh");
    let fake_codex_log = temp_path("fake-steerable-codex-requests.jsonl");
    let script = fake_codex_app_server_script(&fake_codex_log);
    write_executable(&fake_codex, script);

    let mut bridge = BridgeProcess::spawn_harness_blocks_envs(
        Harness::Codex,
        None,
        Some((
            "CODEX_BIN",
            fake_codex.to_str().expect("utf-8 fake codex path"),
        )),
        &[("FAKE_CODEX_WAIT_FOR_STEER", "1")],
    );
    let turn = bridge.run_blocks_steered_turn(
        "start a long turn",
        "use this steering update",
        Duration::from_secs(10),
    );
    bridge.finish_successfully();

    assert_completed_turn(&turn);
    assert_eq!(turn.text_from_deltas, "steered");

    let requests = std::fs::read_to_string(&fake_codex_log).expect("read fake codex request log");
    let requests: Vec<Value> = requests
        .lines()
        .map(|line| serde_json::from_str(line).expect("fake codex request JSON"))
        .collect();
    let turn_starts = requests
        .iter()
        .filter(|value| value.get("method").and_then(Value::as_str) == Some("turn/start"))
        .count();
    let steers: Vec<&Value> = requests
        .iter()
        .filter(|value| value.get("method").and_then(Value::as_str) == Some("turn/steer"))
        .collect();
    assert_eq!(turn_starts, 1, "steering must not start a second turn");
    assert_eq!(steers.len(), 1, "expected one native turn/steer request");
    assert_eq!(
        steers[0]
            .pointer("/params/expectedTurnId")
            .and_then(Value::as_str),
        Some("turn-1")
    );
    assert_eq!(
        steers[0]
            .pointer("/params/input/0/text")
            .and_then(Value::as_str),
        Some("use this steering update")
    );
    assert_eq!(
        steers[0]
            .pointer("/params/clientUserMessageId")
            .and_then(Value::as_str),
        Some("steer-message-1")
    );

    let _ = std::fs::remove_file(fake_codex);
    let _ = std::fs::remove_file(fake_codex_log);
}

/// A fake Claude Code that logs its stdin, answers the first prompt, and
/// handles the steer it receives as `steer_body` (shell) describes.
fn fake_claude_steer_script(log: &std::path::Path, steer_body: &str) -> String {
    format!(
        concat!(
            "printf '%s\\n' '{{\"type\":\"system\",\"subtype\":\"init\",\"session_id\":\"claude-session\"}}'; ",
            "IFS= read -r prompt; printf '%s\\n' \"$prompt\" >> '{log}'; ",
            "printf '%s\\n' '{{\"type\":\"stream_event\",\"event\":{{\"type\":\"message_start\",\"message\":{{\"id\":\"msg_1\",\"content\":[]}}}}}}'; ",
            "IFS= read -r steer; printf '%s\\n' \"$steer\" >> '{log}'; ",
            "uuid=$(printf '%s' \"$steer\" | sed -n 's/.*\"uuid\":\"\\([^\"]*\\)\".*/\\1/p'); ",
            "replay=\"{{\\\"type\\\":\\\"user\\\",\\\"isReplay\\\":true,\\\"uuid\\\":\\\"$uuid\\\",\\\"message\\\":{{\\\"role\\\":\\\"user\\\",\\\"content\\\":[{{\\\"type\\\":\\\"text\\\",\\\"text\\\":\\\"steer\\\"}}]}}}}\"; ",
            "{steer_body} ",
            "while IFS= read -r line; do printf '%s\\n' \"$line\" >> '{log}'; done"
        ),
        log = log.display(),
        steer_body = steer_body,
    )
}

fn logged_lines(log: &std::path::Path) -> Vec<Value> {
    std::fs::read_to_string(log)
        .expect("read fake stdin log")
        .lines()
        .map(|line| serde_json::from_str(line).expect("fake stdin JSON"))
        .collect()
}

#[test]
fn fake_claude_blocks_mode_folds_a_steer_into_the_active_turn() {
    // Claude Code takes the steer in at its next tool result and echoes it,
    // then ends the turn with one `result` answering both.
    let log = temp_path("fake-claude-fold-stdin.jsonl");
    let fake_claude = fake_claude_steer_script(
        &log,
        concat!(
            "printf '%s\\n' \"$replay\" ",
            "'{\"type\":\"assistant\",\"is_partial\":false,\"message\":{\"id\":\"msg_1\",\"stop_reason\":\"end_turn\",\"content\":[{\"type\":\"text\",\"text\":\"did both\"}]}}' ",
            "'{\"type\":\"result\",\"subtype\":\"success\",\"result\":\"did both\"}';"
        ),
    );
    let mut bridge =
        BridgeProcess::spawn_harness_blocks(Harness::ClaudeCode, Some(fake_claude), None);
    let turn = bridge.run_blocks_steered_turn("start", "also this", Duration::from_secs(10));
    bridge.finish_successfully();

    assert_completed_turn(&turn);
    assert_eq!(turn.text_from_deltas, "did both");
    assert_eq!(turn.turn_completed_count, 1);
    assert_eq!(
        turn.user_message_client_ids,
        vec![None, Some("steer-message-1".to_string())]
    );
    let lines = logged_lines(&log);
    assert_eq!(lines.len(), 2, "stdin={lines:?}");
    assert_eq!(lines[1]["message"]["content"][0]["text"], "also this");
    assert!(
        lines[1]["uuid"]
            .as_str()
            .is_some_and(|uuid| !uuid.is_empty())
    );
    let _ = std::fs::remove_file(log);
}

#[test]
fn fake_claude_blocks_mode_keeps_a_follow_up_steer_answer_in_the_turn() {
    // No tool result is left to carry the steer, so Claude Code ends its turn
    // and answers the steer in a follow-up turn of its own; both belong to
    // the one Centaur turn (and so to the api-rs execution).
    let log = temp_path("fake-claude-follow-up-stdin.jsonl");
    let fake_claude = fake_claude_steer_script(
        &log,
        concat!(
            "printf '%s\\n' ",
            "'{\"type\":\"assistant\",\"is_partial\":false,\"message\":{\"id\":\"msg_1\",\"stop_reason\":\"end_turn\",\"content\":[{\"type\":\"text\",\"text\":\"first part\"}]}}' ",
            "'{\"type\":\"result\",\"subtype\":\"success\",\"result\":\"first part\"}' ",
            "'{\"type\":\"system\",\"subtype\":\"init\",\"session_id\":\"claude-session\"}' ",
            "\"$replay\" ",
            "'{\"type\":\"stream_event\",\"event\":{\"type\":\"message_start\",\"message\":{\"id\":\"msg_2\",\"content\":[]}}}' ",
            "'{\"type\":\"assistant\",\"is_partial\":false,\"message\":{\"id\":\"msg_2\",\"stop_reason\":\"end_turn\",\"content\":[{\"type\":\"text\",\"text\":\"steered\"}]}}' ",
            "'{\"type\":\"result\",\"subtype\":\"success\",\"result\":\"steered\"}';"
        ),
    );
    let mut bridge =
        BridgeProcess::spawn_harness_blocks(Harness::ClaudeCode, Some(fake_claude), None);
    let turn = bridge.run_blocks_steered_turn("start", "also this", Duration::from_secs(10));
    bridge.finish_successfully();

    assert_completed_turn(&turn);
    assert_eq!(turn.turn_completed_count, 1);
    assert!(turn.text_from_deltas.contains("first part"), "{turn:?}");
    assert!(turn.text_from_deltas.ends_with("steered"), "{turn:?}");
    assert_eq!(
        turn.user_message_client_ids,
        vec![None, Some("steer-message-1".to_string())]
    );
    let _ = std::fs::remove_file(log);
}

#[test]
fn fake_claude_blocks_mode_resets_turn_state_when_a_held_steer_respawns_the_process() {
    // The errored turn leaves a native steer unanswered, so the process is
    // replaced. The held steer's answer must not be swallowed by that dead
    // process's outstanding-steer state.
    let log = temp_path("fake-claude-held-steer-respawn-stdin.jsonl");
    let fake_claude = format!(
        concat!(
            "printf '%s\\n' '{{\"type\":\"system\",\"subtype\":\"init\",\"session_id\":\"claude-session\"}}'; ",
            "while IFS= read -r line; do printf '%s\\n' \"$line\" >> '{log}'; ",
            "case \"$line\" in ",
            "*'\"text\":\"steer one\"'*) ",
            "printf '%s\\n' '{{\"type\":\"assistant\",\"is_partial\":false,\"message\":{{\"id\":\"msg_1\",\"stop_reason\":\"end_turn\",\"content\":[{{\"type\":\"text\",\"text\":\"first part\"}}]}}}}'; ",
            "sleep 0.5; ",
            "printf '%s\\n' '{{\"type\":\"result\",\"subtype\":\"error_during_execution\",\"is_error\":true,\"result\":\"boom\"}}';; ",
            "*'\"text\":\"steer two\"'*) ",
            "printf '%s\\n' '{{\"type\":\"assistant\",\"is_partial\":false,\"message\":{{\"id\":\"msg_2\",\"stop_reason\":\"end_turn\",\"content\":[{{\"type\":\"text\",\"text\":\"steered\"}}]}}}}'; ",
            "printf '%s\\n' '{{\"type\":\"result\",\"subtype\":\"success\",\"result\":\"steered\"}}';; ",
            "esac; done"
        ),
        log = log.display(),
    );
    let mut bridge =
        BridgeProcess::spawn_harness_blocks(Harness::ClaudeCode, Some(fake_claude), None);
    bridge.send(json!({
        "type": "user",
        "thread_key": "slack:C123:123.456",
        "trace_metadata": {"source": "slackbotv2", "action": "execute"},
        "message": {"role": "user", "content": [{"type": "text", "text": "start"}]},
    }));
    bridge.send(json!({
        "type": "user",
        "thread_key": "slack:C123:123.456",
        "trace_metadata": {"source": "session.append_messages", "action": "steer_active_execution"},
        "client_user_message_id": "steer-message-1",
        "message": {"role": "user", "content": [{"type": "text", "text": "steer one"}]},
    }));
    // The first steer is native; this one arrives after Claude Code's final
    // assistant message and is held for the next native turn.
    std::thread::sleep(Duration::from_millis(250));
    bridge.send(json!({
        "type": "user",
        "thread_key": "slack:C123:123.456",
        "trace_metadata": {"source": "session.append_messages", "action": "steer_active_execution"},
        "client_user_message_id": "steer-message-2",
        "message": {"role": "user", "content": [{"type": "text", "text": "steer two"}]},
    }));
    let turn = bridge.read_blocks_turn(Instant::now() + Duration::from_secs(10));
    bridge.finish_successfully();

    assert_eq!(turn.terminal_status.as_deref(), Some("failed"));
    assert_eq!(turn.terminal_error.as_deref(), Some("boom"), "{turn:?}");
    assert_eq!(turn.turn_completed_count, 1);
    assert_eq!(turn.text_from_deltas, "first partsteered");
    assert_eq!(
        turn.user_message_client_ids,
        vec![
            None,
            Some("steer-message-1".to_string()),
            Some("steer-message-2".to_string())
        ]
    );
    let lines = logged_lines(&log);
    assert_eq!(lines.len(), 3, "stdin={lines:?}");
    assert_eq!(lines[1]["message"]["content"][0]["text"], "steer one");
    assert_eq!(lines[2]["message"]["content"][0]["text"], "steer two");
    let _ = std::fs::remove_file(log);
}

#[test]
fn fake_claude_blocks_mode_gives_a_process_respawned_for_a_held_steer_the_turns_effort() {
    // Effort is applied in-band and a new process runs its default. A held
    // steer that continues the turn on a replacement process used to be
    // written to it without the turn's effort.
    let log = temp_path("fake-claude-held-steer-effort-stdin.jsonl");
    let fake_claude = format!(
        concat!(
            "printf '%s\\n' '{{\"type\":\"spawn\"}}' >> '{log}'; ",
            "printf '%s\\n' '{{\"type\":\"system\",\"subtype\":\"init\",\"session_id\":\"claude-session\"}}'; ",
            "while IFS= read -r line; do printf '%s\\n' \"$line\" >> '{log}'; ",
            "case \"$line\" in ",
            "*'\"text\":\"steer one\"'*) ",
            "printf '%s\\n' '{{\"type\":\"assistant\",\"is_partial\":false,\"message\":{{\"id\":\"msg_1\",\"stop_reason\":\"end_turn\",\"content\":[{{\"type\":\"text\",\"text\":\"first part\"}}]}}}}'; ",
            "sleep 1; ",
            "printf '%s\\n' '{{\"type\":\"result\",\"subtype\":\"error_during_execution\",\"is_error\":true,\"result\":\"boom\"}}';; ",
            "*'\"text\":\"steer two\"'*) ",
            "printf '%s\\n' '{{\"type\":\"assistant\",\"is_partial\":false,\"message\":{{\"id\":\"msg_2\",\"stop_reason\":\"end_turn\",\"content\":[{{\"type\":\"text\",\"text\":\"steered\"}}]}}}}'; ",
            "printf '%s\\n' '{{\"type\":\"result\",\"subtype\":\"success\",\"result\":\"steered\"}}';; ",
            "esac; done"
        ),
        log = log.display(),
    );
    let mut bridge =
        BridgeProcess::spawn_harness_blocks(Harness::ClaudeCode, Some(fake_claude), None);
    bridge.send(json!({
        "type": "user",
        "thread_key": "slack:C123:123.456",
        "trace_metadata": {"source": "slackbotv2", "action": "execute"},
        "reasoning": "max",
        "message": {"role": "user", "content": [{"type": "text", "text": "start"}]},
    }));
    let steer = |text: &str, client_id: &str| {
        json!({
            "type": "user",
            "thread_key": "slack:C123:123.456",
            "trace_metadata": {"source": "session.append_messages", "action": "steer_active_execution"},
            "client_user_message_id": client_id,
            "message": {"role": "user", "content": [{"type": "text", "text": text}]},
        })
    };
    // The first steer is native and is never echoed, so the process cannot be
    // reused. The second arrives after Claude Code's final assistant message
    // and is held for the next native turn, on a new process.
    bridge.send(steer("steer one", "steer-message-1"));
    let first = read_final_suggestion_answer(&mut bridge);
    assert_eq!(first["params"]["item"]["text"], "first part");
    bridge.send(steer("steer two", "steer-message-2"));
    let second = read_final_suggestion_answer(&mut bridge);
    assert_eq!(second["params"]["item"]["text"], "steered");
    let done = read_question_method(&mut bridge, "turn/completed");
    bridge.finish_successfully();

    assert_eq!(done["params"]["turn"]["id"], first["params"]["turnId"]);
    assert_eq!(done["params"]["turn"]["status"], "failed");
    assert_eq!(done["params"]["turn"]["error"]["message"], "boom");
    let effort = json!({"subtype": "apply_flag_settings", "settings": {"effortLevel": "max"}});
    let stdin: Vec<Value> = logged_lines(&log)
        .iter()
        .map(|line| match line["type"].as_str() {
            Some("spawn") => json!("spawn"),
            Some("control_request") => line["request"].clone(),
            _ => line["message"]["content"][0]["text"].clone(),
        })
        .collect();
    assert_eq!(
        stdin,
        vec![
            json!("spawn"),
            effort.clone(),
            json!("start"),
            json!("steer one"),
            // The replacement process: effort first, then its prompt.
            json!("spawn"),
            effort,
            json!("steer two"),
        ]
    );
    let _ = std::fs::remove_file(log);
}

#[test]
fn fake_amp_blocks_mode_continues_the_turn_with_a_held_steer() {
    // Amp's turn ends at its terminal stop, so a steer waits for it and is
    // sent as Amp's next native turn, which this turn continues into.
    let log = temp_path("fake-amp-held-steer-stdin.jsonl");
    let fake_amp = format!(
        concat!(
            "printf '%s\\n' '{{\"type\":\"system\",\"subtype\":\"init\",\"session_id\":\"T-amp-session\"}}'; ",
            "IFS= read -r prompt; printf '%s\\n' \"$prompt\" >> '{log}'; ",
            "sleep 1; ",
            "printf '%s\\n' '{{\"type\":\"assistant\",\"is_partial\":false,\"message\":{{\"id\":\"msg_1\",\"stop_reason\":\"end_turn\",\"content\":[{{\"type\":\"text\",\"text\":\"first part\"}}]}}}}'; ",
            "IFS= read -r steer; printf '%s\\n' \"$steer\" >> '{log}'; ",
            "printf '%s\\n' '{{\"type\":\"assistant\",\"is_partial\":false,\"message\":{{\"id\":\"msg_2\",\"stop_reason\":\"end_turn\",\"content\":[{{\"type\":\"text\",\"text\":\"steered\"}}]}}}}'; ",
            "while IFS= read -r line; do printf '%s\\n' \"$line\" >> '{log}'; done"
        ),
        log = log.display(),
    );
    let mut bridge = BridgeProcess::spawn_harness_blocks(Harness::Amp, Some(fake_amp), None);
    let turn = bridge.run_blocks_steered_turn("start", "also this", Duration::from_secs(10));
    bridge.finish_successfully();

    assert_completed_turn(&turn);
    assert_eq!(turn.turn_completed_count, 1);
    assert_eq!(turn.text_from_deltas, "first partsteered");
    assert_eq!(
        turn.user_message_client_ids,
        vec![None, Some("steer-message-1".to_string())]
    );
    let lines = logged_lines(&log);
    assert_eq!(lines.len(), 2, "stdin={lines:?}");
    assert!(
        lines[1].get("steer").is_none(),
        "held steer is a plain turn"
    );
    assert_eq!(lines[1]["message"]["content"][0]["text"], "also this");
    let _ = std::fs::remove_file(log);
}

#[test]
fn fake_amp_blocks_mode_runs_multiple_held_steers_one_native_turn_at_a_time() {
    // A second held steer must wait for the first one's native turn instead of
    // being written to an Amp process that already answered the first.
    let log = temp_path("fake-amp-held-steers-stdin.jsonl");
    let fake_amp = format!(
        concat!(
            "printf '%s\\n' '{{\"type\":\"system\",\"subtype\":\"init\",\"session_id\":\"T-amp-session\"}}'; ",
            "IFS= read -r prompt; printf '%s\\n' \"$prompt\" >> '{log}'; ",
            "sleep 1; ",
            "printf '%s\\n' '{{\"type\":\"assistant\",\"is_partial\":false,\"message\":{{\"id\":\"msg_1\",\"stop_reason\":\"end_turn\",\"content\":[{{\"type\":\"text\",\"text\":\"first part\"}}]}}}}'; ",
            "IFS= read -r steer; printf '%s\\n' \"$steer\" >> '{log}'; ",
            "printf '%s\\n' '{{\"type\":\"assistant\",\"is_partial\":false,\"message\":{{\"id\":\"msg_2\",\"stop_reason\":\"end_turn\",\"content\":[{{\"type\":\"text\",\"text\":\"steered one\"}}]}}}}'; ",
            "IFS= read -r steer; printf '%s\\n' \"$steer\" >> '{log}'; ",
            "printf '%s\\n' '{{\"type\":\"assistant\",\"is_partial\":false,\"message\":{{\"id\":\"msg_3\",\"stop_reason\":\"end_turn\",\"content\":[{{\"type\":\"text\",\"text\":\"steered two\"}}]}}}}'; ",
            "while IFS= read -r line; do printf '%s\\n' \"$line\" >> '{log}'; done"
        ),
        log = log.display(),
    );
    let mut bridge = BridgeProcess::spawn_harness_blocks(Harness::Amp, Some(fake_amp), None);
    bridge.send(json!({
        "type": "user",
        "thread_key": "slack:C123:123.456",
        "trace_metadata": {"source": "slackbotv2", "action": "execute"},
        "message": {"role": "user", "content": [{"type": "text", "text": "start"}]},
    }));
    for (index, steer) in ["also this", "and this"].into_iter().enumerate() {
        bridge.send(json!({
            "type": "user",
            "thread_key": "slack:C123:123.456",
            "trace_metadata": {"source": "session.append_messages", "action": "steer_active_execution"},
            "client_user_message_id": format!("steer-message-{}", index + 1),
            "message": {"role": "user", "content": [{"type": "text", "text": steer}]},
        }));
    }
    let turn = bridge.read_blocks_turn(Instant::now() + Duration::from_secs(10));
    bridge.finish_successfully();

    assert_completed_turn(&turn);
    assert_eq!(turn.turn_completed_count, 1);
    assert_eq!(turn.text_from_deltas, "first partsteered onesteered two");
    assert_eq!(
        turn.user_message_client_ids,
        vec![
            None,
            Some("steer-message-1".to_string()),
            Some("steer-message-2".to_string())
        ]
    );
    let lines = logged_lines(&log);
    assert_eq!(lines.len(), 3, "stdin={lines:?}");
    for (line, steer) in lines[1..].iter().zip(["also this", "and this"]) {
        assert!(line.get("steer").is_none(), "held steer is a plain turn");
        assert_eq!(line["message"]["content"][0]["text"], steer);
    }
    let _ = std::fs::remove_file(log);
}

#[test]
fn fake_codex_blocks_mode_forwards_traceparent_to_app_server_requests() {
    let fake_codex = temp_path("fake-codex-trace.sh");
    let fake_codex_log = temp_path("fake-codex-trace-requests.jsonl");
    let script = fake_codex_app_server_script(&fake_codex_log);
    write_executable(&fake_codex, script);

    let traceparent = "00-0123456789abcdef0123456789abcdef-0123456789abcdef-01";
    let mut bridge = BridgeProcess::spawn_harness_blocks(
        Harness::Codex,
        None,
        Some((
            "CODEX_BIN",
            fake_codex.to_str().expect("utf-8 fake codex path"),
        )),
    );
    let turn = bridge.run_blocks_user_line(
        json!({
            "type": "user",
            "thread_key": "slack:C123:123.456",
            "traceparent": traceparent,
            "message": {
                "role": "user",
                "content": [{"type": "text", "text": "say codex blocks"}],
            },
        }),
        Duration::from_secs(10),
    );
    bridge.finish_successfully();

    assert_completed_turn(&turn);
    let requests = std::fs::read_to_string(&fake_codex_log).expect("read fake codex request log");
    let requests: Vec<Value> = requests
        .lines()
        .map(|line| serde_json::from_str(line).expect("fake codex request JSON"))
        .collect();
    for method in ["initialize", "thread/start", "turn/start"] {
        let request = requests
            .iter()
            .find(|value| value.get("method").and_then(Value::as_str) == Some(method))
            .unwrap_or_else(|| panic!("missing {method}; requests={requests:?}"));
        assert_eq!(
            request
                .pointer("/trace/traceparent")
                .and_then(Value::as_str),
            Some(traceparent),
            "{method} request should carry traceparent"
        );
    }

    let _ = std::fs::remove_file(fake_codex);
    let _ = std::fs::remove_file(fake_codex_log);
}

#[test]
fn fake_codex_blocks_mode_restores_thread_effort_after_a_one_turn_override() {
    let fake_codex = temp_path("fake-codex-effort.sh");
    let fake_codex_log = temp_path("fake-codex-effort-requests.jsonl");
    let script = fake_codex_app_server_script(&fake_codex_log).replace(
        r#""result":{"thread":{"id":"thread-1"}}"#,
        r#""result":{"thread":{"id":"thread-1"},"reasoningEffort":"low"}"#,
    );
    write_executable(&fake_codex, script);

    let mut bridge = BridgeProcess::spawn_harness_blocks(
        Harness::Codex,
        None,
        Some((
            "CODEX_BIN",
            fake_codex.to_str().expect("utf-8 fake codex path"),
        )),
    );
    let mut input = json!({
        "type": "user",
        "thread_key": "slack:C123:123.456",
        "message": {"role": "user", "content": [{"type": "text", "text": "say codex blocks"}]},
    });
    let follow_up = input.clone();
    input["reasoning"] = json!("max");
    assert_completed_turn(&bridge.run_blocks_user_line(input, Duration::from_secs(10)));
    assert_completed_turn(&bridge.run_blocks_user_line(follow_up, Duration::from_secs(10)));
    bridge.finish_successfully();

    let requests = std::fs::read_to_string(&fake_codex_log).expect("read fake codex request log");
    let efforts: Vec<_> = requests
        .lines()
        .map(|line| serde_json::from_str::<Value>(line).expect("fake codex request JSON"))
        .filter(|request| request["method"] == "turn/start")
        .map(|request| request["params"]["effort"].clone())
        .collect();
    assert_eq!(efforts, [json!("max"), json!("low")]);

    let _ = std::fs::remove_file(fake_codex);
    let _ = std::fs::remove_file(fake_codex_log);
}

#[test]
fn fake_amp_final_only_assistant_message_is_chunked_into_codex_deltas() {
    let expected = expected_long_text();
    let system = json!({
        "type": "system",
        "subtype": "init",
        "session_id": "T-amp-session",
    })
    .to_string();
    let assistant = json!({
        "type": "assistant",
        "message": {
            "id": "msg_1",
            "content": [{"type": "text", "text": expected}],
        },
    })
    .to_string();
    let result = json!({
        "type": "result",
        "subtype": "success",
        "result": expected,
    })
    .to_string();
    let fake_amp = format!(
        "printf '%s\\n' {} {} {}",
        shell_quote_str(&system),
        shell_quote_str(&assistant),
        shell_quote_str(&result)
    );

    let run = run_bridge_turn(BridgeTurnConfig {
        harness: Harness::Amp,
        command_override: Some(fake_amp),
        prompt: "write long text".to_string(),
        timeout: Duration::from_secs(10),
    });

    assert_completed_turn(&run.turn);
    assert_eq!(run.turn.text_from_deltas, expected);
    assert!(
        run.turn.agent_delta_count > 1,
        "Amp final-only assistant text should be expanded into multiple Codex deltas"
    );
    assert_codex_v2_turn(&run.turn);
}

#[test]
fn fake_harness_process_is_started_once_across_two_turns() {
    let start_log = temp_path("harness-starts.log");
    let command = format!(
        "printf 'start\\n' >> {}; \
         printf '%s\\n' '{{\"type\":\"system\",\"subtype\":\"init\",\"session_id\":\"fake-session\"}}'; \
         while IFS= read -r _; do \
           printf '%s\\n' '{{\"type\":\"assistant\",\"is_partial\":false,\"message\":{{\"id\":\"msg_1\",\"content\":[{{\"type\":\"text\",\"text\":\"turn\"}}]}}}}'; \
           printf '%s\\n' '{{\"type\":\"result\",\"subtype\":\"success\",\"result\":\"turn\"}}'; \
         done",
        shell_quote(start_log.as_path())
    );

    let run = run_bridge_two_turns(BridgeTwoTurnConfig {
        harness: Harness::ClaudeCode,
        command_override: Some(command),
        first_prompt: "first".to_string(),
        second_prompt: "second".to_string(),
        timeout: Duration::from_secs(10),
    });

    assert_completed_turn(&run.turns[0]);
    assert_completed_turn(&run.turns[1]);
    assert_eq!(run.turns[0].text_from_deltas, "turn");
    assert_eq!(run.turns[1].text_from_deltas, "turn");

    let starts = std::fs::read_to_string(&start_log).expect("read start log");
    assert_eq!(
        starts.lines().count(),
        1,
        "underlying harness process should be spawned once per thread"
    );
    let _ = std::fs::remove_file(start_log);
}

#[test]
fn turn_interrupt_kills_harness_process_and_finishes_turn() {
    let start_log = temp_path("harness-interrupt-starts.log");
    let marker = temp_path("harness-interrupt-marker");
    let command = format!(
        "printf 'start\\n' >> {start_log}; \
         trap 'printf \"killed\\n\" >> {start_log}; exit 143' TERM INT; \
         printf '%s\\n' '{{\"type\":\"system\",\"subtype\":\"init\",\"session_id\":\"fake-session\"}}'; \
         while IFS= read -r _; do \
           if [ -f {marker} ]; then \
             printf '%s\\n' '{{\"type\":\"assistant\",\"is_partial\":false,\"message\":{{\"id\":\"msg_1\",\"content\":[{{\"type\":\"text\",\"text\":\"fresh turn\"}}]}}}}'; \
             printf '%s\\n' '{{\"type\":\"result\",\"subtype\":\"success\",\"result\":\"fresh turn\"}}'; \
           else \
             sleep 60; \
           fi; \
         done",
        start_log = shell_quote(start_log.as_path()),
        marker = shell_quote(marker.as_path())
    );
    let mut bridge = BridgeProcess::spawn_harness(Harness::ClaudeCode, Some(command), None);
    let thread_id =
        bridge.initialize_and_start_thread(Harness::ClaudeCode, Duration::from_secs(10));

    let interrupted = bridge.run_interrupted_turn(
        &thread_id,
        3,
        4,
        "hang until stopped",
        Duration::from_secs(10),
    );
    assert_eq!(interrupted.terminal_status.as_deref(), Some("interrupted"));

    std::fs::write(&marker, b"fresh turn ready").expect("write fresh-turn marker");
    let fresh = bridge.run_turn(
        &thread_id,
        5,
        "run after interrupt",
        None,
        Duration::from_secs(10),
    );
    assert_completed_turn(&fresh);
    assert_eq!(fresh.text_from_deltas, "fresh turn");
    let _ = bridge.child.kill();
    let _ = bridge.child.wait();
    let _ = std::fs::remove_file(start_log);
    let _ = std::fs::remove_file(marker);
}

#[test]
fn turn_interrupt_rejects_wrong_thread_and_turn_without_killing_process() {
    let start_log = temp_path("harness-rejected-interrupt-starts.log");
    let command = format!(
        "printf 'start\\n' >> {start_log}; \
         printf '%s\\n' '{{\"type\":\"system\",\"subtype\":\"init\",\"session_id\":\"fake-session\"}}'; \
         while IFS= read -r _; do sleep 60; done",
        start_log = shell_quote(start_log.as_path()),
    );
    let mut bridge = BridgeProcess::spawn_harness(Harness::ClaudeCode, Some(command), None);
    let thread_id =
        bridge.initialize_and_start_thread(Harness::ClaudeCode, Duration::from_secs(10));

    let interrupted = bridge.run_turn_with_rejected_interrupts(
        &thread_id,
        &start_log,
        3,
        4,
        5,
        6,
        "hang until stopped",
        Duration::from_secs(10),
    );
    assert_eq!(interrupted.terminal_status.as_deref(), Some("interrupted"));

    let starts = std::fs::read_to_string(&start_log).expect("read start log");
    assert_eq!(
        starts.lines().count(),
        1,
        "rejected interrupts must not kill and restart the harness before the valid interrupt"
    );
    let _ = bridge.child.kill();
    let _ = bridge.child.wait();
    let _ = std::fs::remove_file(start_log);
}

#[test]
#[ignore = "runs real Claude Code and Codex/Amp-style networked binaries"]
fn real_claude_code_long_streaming_is_anchored_to_native_cli() {
    require_command("claude", &["--version"]);
    let expected = expected_long_text();
    let native = run_native_anthropic(Harness::ClaudeCode, LONG_PROMPT, Duration::from_secs(240));
    eprintln!(
        "native claude summary: stream_text_delta_count={} assistant_events={} final_bytes={}",
        native.stream_text_delta_count,
        native.assistant_event_count,
        native.final_text().len()
    );
    assert_eq!(native.final_text().trim(), expected);
    assert!(
        native.stream_text_delta_count > 1,
        "native Claude Code did not stream multiple text deltas; raw stdout={:?}",
        native.stdout_lines
    );

    let wrapped = run_bridge_turn(BridgeTurnConfig {
        harness: Harness::ClaudeCode,
        command_override: None,
        prompt: LONG_PROMPT.to_string(),
        timeout: Duration::from_secs(240),
    });
    assert_completed_turn(&wrapped.turn);
    assert_eq!(wrapped.turn.text_from_deltas.trim(), expected);
    assert!(
        wrapped.turn.agent_delta_count > 1,
        "wrapper collapsed native Claude Code streaming into one delta; stdout={:?}",
        wrapped.stdout_lines
    );
    assert_delta_reconstruction(&wrapped.turn);
}

#[test]
#[ignore = "runs real Amp and may make network/auth calls"]
fn real_amp_long_streaming_is_anchored_to_native_cli() {
    require_command("amp", &["--version"]);
    let expected = expected_long_text();
    let native = run_native_anthropic(Harness::Amp, LONG_PROMPT, Duration::from_secs(240));
    eprintln!(
        "native amp summary: stream_text_delta_count={} assistant_events={} final_bytes={}",
        native.stream_text_delta_count,
        native.assistant_event_count,
        native.final_text().len()
    );
    assert_eq!(native.final_text().trim(), expected);

    let wrapped = run_bridge_turn(BridgeTurnConfig {
        harness: Harness::Amp,
        command_override: None,
        prompt: LONG_PROMPT.to_string(),
        timeout: Duration::from_secs(240),
    });
    assert_completed_turn(&wrapped.turn);
    assert_eq!(wrapped.turn.text_from_deltas.trim(), expected);
    assert_delta_reconstruction(&wrapped.turn);

    assert!(
        wrapped.turn.agent_delta_count > 1,
        "Amp wrapper should expose Codex text deltas even when native Amp emits final assistant text; native_stream_text_delta_count={}",
        native.stream_text_delta_count
    );
}

#[test]
#[ignore = "runs real Codex app-server and may make network/auth calls"]
fn real_codex_long_streaming_uses_native_app_server_chunks() {
    let expected = expected_long_text();
    let direct = run_direct_codex_app_server_turn(LONG_PROMPT, Duration::from_secs(240));
    assert_completed_turn(&direct.turn);
    assert_eq!(direct.turn.text_from_deltas.trim(), expected);
    assert!(
        direct.turn.agent_delta_count > 10,
        "native Codex app-server did not stream the long reply in many chunks"
    );
    assert_delta_reconstruction(&direct.turn);

    let wrapped = run_bridge_turn(BridgeTurnConfig {
        harness: Harness::Codex,
        command_override: None,
        prompt: LONG_PROMPT.to_string(),
        timeout: Duration::from_secs(240),
    });
    assert_completed_turn(&wrapped.turn);
    assert_eq!(wrapped.turn.text_from_deltas.trim(), expected);
    assert!(
        wrapped.turn.agent_delta_count > 10,
        "Codex wrapper should preserve upstream app-server chunking"
    );
    assert_delta_reconstruction(&wrapped.turn);
}

#[test]
#[ignore = "runs real harness binaries and may make network/auth calls"]
fn real_harnesses_basic_steer_and_resume() {
    for harness in [Harness::ClaudeCode, Harness::Amp, Harness::Codex] {
        let marker = format!("REAL_STEER_{}", Uuid::new_v4().simple());
        let run = run_bridge_steered_turn(BridgeSteerConfig {
            harness,
            command_override: None,
            start_prompt:
                "Before answering, run a shell command that sleeps for 8 seconds. If a steering update arrives while you are waiting, follow it. Otherwise reply exactly INITIAL."
                    .to_string(),
            steer_prompt: format!("Steering update: reply exactly {marker} and nothing else."),
            timeout: Duration::from_secs(240),
        });
        assert_completed_turn(&run.turn);
        assert_eq!(run.steer_response, Some(run.turn.turn_id.clone()));
        assert!(
            run.turn.text_from_deltas.contains(&marker),
            "{} did not apply steering; text={:?}",
            harness.name(),
            run.turn.text_from_deltas
        );
        assert_delta_reconstruction(&run.turn);

        let marker = format!("REAL_CTX_{}", Uuid::new_v4().simple());
        let turns = run_bridge_two_turns(BridgeTwoTurnConfig {
            harness,
            command_override: None,
            first_prompt: format!(
                "Remember this exact marker for the next turn: {marker}. Do not use tools. Reply exactly TURN1_OK."
            ),
            second_prompt: format!(
                "Without using tools, what exact marker did I ask you to remember in the previous turn? Reply exactly TURN2_MARKER_{marker}."
            ),
            timeout: Duration::from_secs(300),
        });
        assert_completed_turn(&turns.turns[0]);
        assert_completed_turn(&turns.turns[1]);
        assert!(
            turns.turns[1].text_from_deltas.contains(&marker),
            "{} did not preserve context across resume; turn2={:?}",
            harness.name(),
            turns.turns[1].text_from_deltas
        );
        assert_delta_reconstruction(&turns.turns[0]);
        assert_delta_reconstruction(&turns.turns[1]);
    }
}

#[derive(Debug)]
struct BridgeTurnConfig {
    harness: Harness,
    command_override: Option<String>,
    prompt: String,
    timeout: Duration,
}

#[derive(Debug)]
struct BridgeTwoTurnConfig {
    harness: Harness,
    command_override: Option<String>,
    first_prompt: String,
    second_prompt: String,
    timeout: Duration,
}

#[derive(Debug)]
struct BridgeSteerConfig {
    harness: Harness,
    command_override: Option<String>,
    start_prompt: String,
    steer_prompt: String,
    timeout: Duration,
}

#[derive(Debug)]
struct BridgeRun {
    stdout_lines: Vec<String>,
    turn: TurnCapture,
}

#[derive(Debug)]
struct BridgeTwoTurnRun {
    turns: Vec<TurnCapture>,
}

#[derive(Debug)]
struct BridgeSteerRun {
    turn: TurnCapture,
    steer_response: Option<String>,
}

#[derive(Debug, Default, Clone)]
struct TurnCapture {
    turn_id: String,
    methods: Vec<String>,
    text_from_deltas: String,
    agent_delta_count: usize,
    reasoning_delta_count: usize,
    completed_agent_items: HashMap<String, String>,
    delta_text_by_item: HashMap<String, String>,
    terminal_status: Option<String>,
    terminal_error: Option<String>,
    /// `clientId` of each completed userMessage item, in order.
    user_message_client_ids: Vec<Option<String>>,
    turn_completed_count: usize,
}

fn run_bridge_turn(config: BridgeTurnConfig) -> BridgeRun {
    let mut bridge = BridgeProcess::spawn_harness(config.harness, config.command_override, None);
    let thread_id = bridge.initialize_and_start_thread(config.harness, config.timeout);
    let turn = bridge.run_turn(&thread_id, 3, &config.prompt, None, config.timeout);
    let stdout_lines = bridge.finish_successfully();
    BridgeRun { stdout_lines, turn }
}

fn run_blocks_turn(config: BridgeTurnConfig) -> BridgeRun {
    let mut bridge =
        BridgeProcess::spawn_harness_blocks(config.harness, config.command_override, None);
    let turn = bridge.run_blocks_user_turn(&config.prompt, config.timeout);
    let stdout_lines = bridge.finish_successfully();
    BridgeRun { stdout_lines, turn }
}

fn run_bridge_two_turns(config: BridgeTwoTurnConfig) -> BridgeTwoTurnRun {
    let mut bridge = BridgeProcess::spawn_harness(config.harness, config.command_override, None);
    let thread_id = bridge.initialize_and_start_thread(config.harness, config.timeout);
    let first = bridge.run_turn(&thread_id, 3, &config.first_prompt, None, config.timeout);
    bridge.resume_thread(&thread_id, 4, config.timeout);
    let second = bridge.run_turn(&thread_id, 5, &config.second_prompt, None, config.timeout);
    bridge.finish_successfully();
    BridgeTwoTurnRun {
        turns: vec![first, second],
    }
}

fn run_bridge_steered_turn(config: BridgeSteerConfig) -> BridgeSteerRun {
    let mut bridge = BridgeProcess::spawn_harness(config.harness, config.command_override, None);
    let thread_id = bridge.initialize_and_start_thread(config.harness, config.timeout);
    let mut steer_response = None;
    let turn = bridge.run_turn(
        &thread_id,
        3,
        &config.start_prompt,
        Some(SteerPlan {
            request_id: 4,
            prompt: config.steer_prompt,
            response_turn_id: &mut steer_response,
        }),
        config.timeout,
    );
    bridge.finish_successfully();
    BridgeSteerRun {
        turn,
        steer_response,
    }
}

fn run_direct_codex_app_server_turn(prompt: &str, timeout: Duration) -> BridgeRun {
    let bin = codex_bin();
    let mut command = Command::new(bin);
    command
        .args(["app-server", "--listen", "stdio://"])
        .stdin(Stdio::piped())
        .stdout(Stdio::piped())
        .stderr(Stdio::piped());
    let mut bridge = BridgeProcess::spawn_command(command);
    let thread_id = bridge.initialize_and_start_thread(Harness::Codex, timeout);
    let turn = bridge.run_turn(&thread_id, 3, prompt, None, timeout);
    let stdout_lines = bridge.finish_successfully();
    BridgeRun { stdout_lines, turn }
}

struct SteerPlan<'a> {
    request_id: i64,
    prompt: String,
    response_turn_id: &'a mut Option<String>,
}

struct BridgeProcess {
    child: Child,
    stdin: Option<ChildStdin>,
    line_rx: Receiver<std::io::Result<String>>,
    stdout_reader: JoinHandle<()>,
    stderr_reader: JoinHandle<String>,
    stdout_lines: Vec<String>,
}

impl BridgeProcess {
    fn spawn_harness(
        harness: Harness,
        command_override: Option<String>,
        extra_env: Option<(&str, &str)>,
    ) -> Self {
        Self::spawn_harness_with_args(harness, harness.args(), command_override, extra_env, &[])
    }

    fn spawn_harness_blocks(
        harness: Harness,
        command_override: Option<String>,
        extra_env: Option<(&str, &str)>,
    ) -> Self {
        Self::spawn_harness_with_args(
            harness,
            harness.blocks_args(),
            command_override,
            extra_env,
            &[],
        )
    }

    fn spawn_harness_blocks_envs(
        harness: Harness,
        command_override: Option<String>,
        extra_env: Option<(&str, &str)>,
        extra_envs: &[(&str, &str)],
    ) -> Self {
        Self::spawn_harness_with_args(
            harness,
            harness.blocks_args(),
            command_override,
            extra_env,
            extra_envs,
        )
    }

    fn spawn_harness_with_args(
        harness: Harness,
        args: &'static [&'static str],
        command_override: Option<String>,
        extra_env: Option<(&str, &str)>,
        extra_envs: &[(&str, &str)],
    ) -> Self {
        let bin = env!("CARGO_BIN_EXE_harness-server");
        let mut command = Command::new(bin);
        command
            .args(args)
            .stdin(Stdio::piped())
            .stdout(Stdio::piped())
            .stderr(Stdio::piped());

        for env_key in [
            "CENTAUR_CLAUDE_APP_BRIDGE_COMMAND",
            "CENTAUR_CLAUDE_EXPECT_USER_REPLAY",
            "CENTAUR_AMP_APP_BRIDGE_COMMAND",
            "CENTAUR_COMPOSE_SYSTEM_PROMPT_BIN",
            "CENTAUR_OVERLAY_REPO_DIRS",
            "CODEX_MODEL",
            "CODEX_MODEL_PROVIDER",
            "FAKE_CODEX_TURN_DELAY",
            "FAKE_CODEX_WAIT_FOR_STEER",
            "OPENROUTER_MODEL",
        ] {
            command.env_remove(env_key);
        }
        if let Some(env_key) = harness.command_override_env()
            && let Some(raw) = command_override
        {
            command.env(env_key, raw);
        }
        if let Some((key, value)) = extra_env {
            command.env(key, value);
        }
        for (key, value) in extra_envs {
            command.env(key, value);
        }

        Self::spawn_command(command)
    }

    fn spawn_command(mut command: Command) -> Self {
        let mut child = command.spawn().expect("spawn app server process");
        let stdin = child.stdin.take().expect("stdin");
        let stdout = child.stdout.take().expect("stdout");
        let stderr = child.stderr.take().expect("stderr");
        let (line_tx, line_rx) = mpsc::channel();
        let stdout_reader = thread::spawn(move || {
            for raw in BufReader::new(stdout).lines() {
                let should_stop = raw.is_err();
                if line_tx.send(raw).is_err() || should_stop {
                    break;
                }
            }
        });
        let stderr_reader = thread::spawn(move || {
            let mut buf = String::new();
            let _ = BufReader::new(stderr).read_to_string(&mut buf);
            buf
        });

        Self {
            child,
            stdin: Some(stdin),
            line_rx,
            stdout_reader,
            stderr_reader,
            stdout_lines: Vec::new(),
        }
    }

    fn initialize_and_start_thread(&mut self, harness: Harness, timeout: Duration) -> String {
        self.send(json!({
            "id": 1,
            "method": "initialize",
            "params": {
                "clientInfo": {"name": "cargo-test", "title": null, "version": "0"},
                "capabilities": null,
            },
        }));
        self.send(json!({
            "id": 2,
            "method": "thread/start",
            "params": harness.thread_start_params(),
        }));

        let deadline = Instant::now() + timeout;
        loop {
            let value = self.read_json(deadline);
            if response_id(&value) == Some(2) {
                return value
                    .pointer("/result/thread/id")
                    .and_then(Value::as_str)
                    .unwrap_or_else(|| panic!("thread/start did not return thread id: {value}"))
                    .to_string();
            }
        }
    }

    fn resume_thread(&mut self, thread_id: &str, request_id: i64, timeout: Duration) {
        self.send(json!({
            "id": request_id,
            "method": "thread/resume",
            "params": {
                "threadId": thread_id,
                "excludeTurns": false,
            },
        }));

        let deadline = Instant::now() + timeout;
        loop {
            let value = self.read_json(deadline);
            if response_id(&value) == Some(request_id) {
                let resumed = value
                    .pointer("/result/thread/id")
                    .and_then(Value::as_str)
                    .unwrap_or_else(|| panic!("thread/resume did not return thread id: {value}"));
                assert_eq!(resumed, thread_id, "thread/resume returned wrong thread");
                return;
            }
        }
    }

    fn run_turn(
        &mut self,
        thread_id: &str,
        request_id: i64,
        prompt: &str,
        mut steer: Option<SteerPlan<'_>>,
        timeout: Duration,
    ) -> TurnCapture {
        self.send(json!({
            "id": request_id,
            "method": "turn/start",
            "params": {
                "threadId": thread_id,
                "input": [{"type": "text", "text": prompt, "text_elements": []}],
            },
        }));

        let deadline = Instant::now() + timeout;
        let mut capture = TurnCapture::default();
        let mut steer_sent = false;
        let mut turn_started = false;

        loop {
            let value = self.read_json(deadline);
            if let Some(id) = response_id(&value) {
                if id == request_id {
                    capture.turn_id = value
                        .pointer("/result/turn/id")
                        .and_then(Value::as_str)
                        .unwrap_or_else(|| panic!("turn/start did not return turn id: {value}"))
                        .to_string();
                } else if let Some(plan) = steer.as_mut()
                    && id == plan.request_id
                {
                    *plan.response_turn_id = value
                        .pointer("/result/turnId")
                        .and_then(Value::as_str)
                        .map(str::to_string);
                }
                continue;
            }

            if let Some(method) = value.get("method").and_then(Value::as_str) {
                assert_notification_thread_id(&value, thread_id);
                capture.consume_notification(method, &value);
                if method == "turn/started"
                    && capture.turn_id.is_empty()
                    && let Some(turn_id) = value.pointer("/params/turn/id").and_then(Value::as_str)
                {
                    capture.turn_id = turn_id.to_string();
                }
                if method == "turn/started" {
                    turn_started = true;
                }
                if let Some(plan) = steer.as_ref()
                    && !steer_sent
                    && turn_started
                    && !capture.turn_id.is_empty()
                {
                    self.send(json!({
                        "id": plan.request_id,
                        "method": "turn/steer",
                        "params": {
                            "threadId": thread_id,
                            "expectedTurnId": capture.turn_id,
                            "input": [{"type": "text", "text": plan.prompt, "text_elements": []}],
                        },
                    }));
                    steer_sent = true;
                }
                if method == "turn/completed" {
                    break;
                }
            }
        }

        capture
    }

    fn run_interrupted_turn(
        &mut self,
        thread_id: &str,
        request_id: i64,
        interrupt_request_id: i64,
        prompt: &str,
        timeout: Duration,
    ) -> TurnCapture {
        self.send(json!({
            "id": request_id,
            "method": "turn/start",
            "params": {
                "threadId": thread_id,
                "input": [{"type": "text", "text": prompt, "text_elements": []}],
            },
        }));

        let deadline = Instant::now() + timeout;
        let mut capture = TurnCapture::default();
        let mut interrupt_sent = false;
        let mut interrupt_acknowledged = false;

        loop {
            let value = self.read_json(deadline);
            if let Some(id) = response_id(&value) {
                if id == request_id {
                    capture.turn_id = value
                        .pointer("/result/turn/id")
                        .and_then(Value::as_str)
                        .unwrap_or_else(|| panic!("turn/start did not return turn id: {value}"))
                        .to_string();
                } else if id == interrupt_request_id {
                    interrupt_acknowledged = true;
                }
                continue;
            }

            if let Some(method) = value.get("method").and_then(Value::as_str) {
                assert_notification_thread_id(&value, thread_id);
                capture.consume_notification(method, &value);
                if method == "turn/started"
                    && capture.turn_id.is_empty()
                    && let Some(turn_id) = value.pointer("/params/turn/id").and_then(Value::as_str)
                {
                    capture.turn_id = turn_id.to_string();
                }
                if method == "turn/started" && !interrupt_sent {
                    self.send(json!({
                        "id": interrupt_request_id,
                        "method": "turn/interrupt",
                        "params": {
                            "threadId": thread_id,
                            "turnId": capture.turn_id,
                        },
                    }));
                    interrupt_sent = true;
                }
                if method == "turn/completed" {
                    assert!(
                        interrupt_acknowledged,
                        "turn completed before interrupt response"
                    );
                    break;
                }
            }
        }

        capture
    }

    #[allow(clippy::too_many_arguments)]
    /// Interrupts only after the harness has written `started_marker`, so a
    /// slow spawn cannot be killed before it records its start.
    fn run_turn_with_rejected_interrupts(
        &mut self,
        thread_id: &str,
        started_marker: &Path,
        request_id: i64,
        wrong_thread_interrupt_request_id: i64,
        wrong_turn_interrupt_request_id: i64,
        valid_interrupt_request_id: i64,
        prompt: &str,
        timeout: Duration,
    ) -> TurnCapture {
        self.send(json!({
            "id": request_id,
            "method": "turn/start",
            "params": {
                "threadId": thread_id,
                "input": [{"type": "text", "text": prompt, "text_elements": []}],
            },
        }));

        let deadline = Instant::now() + timeout;
        let mut capture = TurnCapture::default();
        let mut wrong_thread_interrupt_sent = false;
        let mut wrong_thread_interrupt_rejected = false;
        let mut wrong_turn_interrupt_sent = false;
        let mut wrong_turn_interrupt_rejected = false;
        let mut valid_interrupt_sent = false;
        let mut valid_interrupt_acknowledged = false;

        loop {
            let value = self.read_json_allowing_error(deadline);
            if let Some(id) = response_id(&value) {
                if id == request_id {
                    capture.turn_id = value
                        .pointer("/result/turn/id")
                        .and_then(Value::as_str)
                        .unwrap_or_else(|| panic!("turn/start did not return turn id: {value}"))
                        .to_string();
                } else if id == wrong_thread_interrupt_request_id {
                    assert!(
                        value.get("error").is_some(),
                        "wrong-thread interrupt should be rejected: {value}"
                    );
                    wrong_thread_interrupt_rejected = true;
                    self.send(json!({
                        "id": wrong_turn_interrupt_request_id,
                        "method": "turn/interrupt",
                        "params": {
                            "threadId": thread_id,
                            "turnId": "wrong-turn",
                        },
                    }));
                    wrong_turn_interrupt_sent = true;
                } else if id == wrong_turn_interrupt_request_id {
                    assert!(
                        value.get("error").is_some(),
                        "wrong-turn interrupt should be rejected: {value}"
                    );
                    wrong_turn_interrupt_rejected = true;
                    self.send(json!({
                        "id": valid_interrupt_request_id,
                        "method": "turn/interrupt",
                        "params": {
                            "threadId": thread_id,
                            "turnId": capture.turn_id,
                        },
                    }));
                    valid_interrupt_sent = true;
                } else if id == valid_interrupt_request_id {
                    assert!(
                        value.get("error").is_none(),
                        "valid interrupt should be acknowledged: {value}"
                    );
                    valid_interrupt_acknowledged = true;
                }
                continue;
            }

            if let Some(method) = value.get("method").and_then(Value::as_str) {
                assert_notification_thread_id(&value, thread_id);
                capture.consume_notification(method, &value);
                if method == "turn/started"
                    && capture.turn_id.is_empty()
                    && let Some(turn_id) = value.pointer("/params/turn/id").and_then(Value::as_str)
                {
                    capture.turn_id = turn_id.to_string();
                }
                if method == "turn/started"
                    && !wrong_thread_interrupt_sent
                    && !capture.turn_id.is_empty()
                {
                    while !started_marker.exists() {
                        assert!(
                            Instant::now() < deadline,
                            "harness never wrote {}",
                            started_marker.display()
                        );
                        std::thread::sleep(Duration::from_millis(10));
                    }
                    self.send(json!({
                        "id": wrong_thread_interrupt_request_id,
                        "method": "turn/interrupt",
                        "params": {
                            "threadId": "wrong-thread",
                            "turnId": capture.turn_id,
                        },
                    }));
                    wrong_thread_interrupt_sent = true;
                }
                if method == "turn/completed" {
                    assert!(
                        wrong_thread_interrupt_rejected,
                        "turn completed before wrong-thread interrupt rejection"
                    );
                    assert!(
                        wrong_turn_interrupt_sent && wrong_turn_interrupt_rejected,
                        "turn completed before wrong-turn interrupt rejection"
                    );
                    assert!(valid_interrupt_sent, "valid interrupt was never sent");
                    assert!(
                        valid_interrupt_acknowledged,
                        "turn completed before valid interrupt response"
                    );
                    break;
                }
            }
        }

        capture
    }

    fn run_blocks_user_turn(&mut self, prompt: &str, timeout: Duration) -> TurnCapture {
        self.run_blocks_user_turn_with_model(prompt, None, timeout)
    }

    fn run_blocks_user_turn_with_model(
        &mut self,
        prompt: &str,
        model: Option<&str>,
        timeout: Duration,
    ) -> TurnCapture {
        let mut input = json!({
            "type": "user",
            "thread_key": "slack:C123:123.456",
            "trace_metadata": {
                "source": "slackbotv2",
                "action": "execute"
            },
            "message": {
                "role": "user",
                "content": [{"type": "text", "text": prompt}],
            },
        });
        if let Some(model) = model {
            input["model"] = Value::String(model.to_string());
        }
        self.run_blocks_user_line(input, timeout)
    }

    fn run_blocks_user_line(&mut self, user_line: Value, timeout: Duration) -> TurnCapture {
        self.send(user_line);
        self.read_blocks_turn(Instant::now() + timeout)
    }

    fn read_blocks_turn(&mut self, deadline: Instant) -> TurnCapture {
        let mut capture = TurnCapture::default();

        loop {
            let value = self.read_json(deadline);
            assert!(
                response_id(&value).is_none(),
                "blocks mode emitted JSON-RPC response: {value}"
            );
            if let Some(method) = value.get("method").and_then(Value::as_str) {
                capture.consume_notification(method, &value);
                if method == "turn/started"
                    && capture.turn_id.is_empty()
                    && let Some(turn_id) = value.pointer("/params/turn/id").and_then(Value::as_str)
                {
                    capture.turn_id = turn_id.to_string();
                }
                if method == "turn/completed" {
                    break;
                }
            }
        }

        capture
    }

    fn run_blocks_interrupted_turn(&mut self, prompt: &str, timeout: Duration) -> TurnCapture {
        self.send(json!({
            "type": "user",
            "thread_key": "slack:C123:123.456",
            "trace_metadata": {
                "source": "slackbotv2",
                "action": "execute"
            },
            "message": {
                "role": "user",
                "content": [{"type": "text", "text": prompt}],
            },
        }));
        self.send(json!({
            "type": "interrupt",
            "thread_key": "slack:C123:123.456",
            "trace_metadata": {
                "source": "test",
                "action": "interrupt_active_execution"
            }
        }));

        let deadline = Instant::now() + timeout;
        let mut capture = TurnCapture::default();

        loop {
            let value = self.read_json(deadline);
            assert!(
                response_id(&value).is_none(),
                "blocks mode emitted JSON-RPC response: {value}"
            );
            if let Some(method) = value.get("method").and_then(Value::as_str) {
                capture.consume_notification(method, &value);
                if method == "turn/started"
                    && capture.turn_id.is_empty()
                    && let Some(turn_id) = value.pointer("/params/turn/id").and_then(Value::as_str)
                {
                    capture.turn_id = turn_id.to_string();
                }
                if method == "turn/completed" {
                    break;
                }
            }
        }

        capture
    }

    fn run_blocks_steered_turn(
        &mut self,
        prompt: &str,
        steer_prompt: &str,
        timeout: Duration,
    ) -> TurnCapture {
        self.send(json!({
            "type": "user",
            "thread_key": "slack:C123:123.456",
            "trace_metadata": {
                "source": "slackbotv2",
                "action": "execute"
            },
            "message": {
                "role": "user",
                "content": [{"type": "text", "text": prompt}],
            },
        }));
        self.send(json!({
            "type": "user",
            "thread_key": "slack:C123:123.456",
            "trace_metadata": {
                "source": "session.append_messages",
                "action": "steer_active_execution"
            },
            "client_user_message_id": "steer-message-1",
            "message": {
                "role": "user",
                "content": [{"type": "text", "text": steer_prompt}],
            },
        }));

        let deadline = Instant::now() + timeout;
        let mut capture = TurnCapture::default();
        loop {
            let value = self.read_json(deadline);
            assert!(
                response_id(&value).is_none(),
                "blocks mode emitted JSON-RPC response: {value}"
            );
            if let Some(method) = value.get("method").and_then(Value::as_str) {
                capture.consume_notification(method, &value);
                if method == "turn/started"
                    && capture.turn_id.is_empty()
                    && let Some(turn_id) = value.pointer("/params/turn/id").and_then(Value::as_str)
                {
                    capture.turn_id = turn_id.to_string();
                }
                if method == "turn/completed" {
                    break;
                }
            }
        }
        capture
    }

    fn send(&mut self, value: Value) {
        eprintln!("stdin JSON: {value}");
        let stdin = self.stdin.as_mut().expect("stdin still open");
        serde_json::to_writer(&mut *stdin, &value).expect("write JSON");
        stdin.write_all(b"\n").expect("write newline");
        stdin.flush().expect("flush");
    }

    fn read_json(&mut self, deadline: Instant) -> Value {
        self.read_json_checked(deadline, false)
    }

    fn read_json_allowing_error(&mut self, deadline: Instant) -> Value {
        self.read_json_checked(deadline, true)
    }

    fn read_json_checked(&mut self, deadline: Instant, allow_error: bool) -> Value {
        loop {
            let now = Instant::now();
            assert!(now < deadline, "timed out waiting for app-server stdout");
            let wait_for = deadline
                .saturating_duration_since(now)
                .min(Duration::from_secs(1));
            match self.line_rx.recv_timeout(wait_for) {
                Ok(Ok(line)) => {
                    eprintln!("stdout JSON: {line}");
                    self.stdout_lines.push(line.clone());
                    let value: Value =
                        serde_json::from_str(line.trim()).expect("valid JSON stdout line");
                    validate_jsonrpc_value(&value, allow_error);
                    return value;
                }
                Ok(Err(error)) => panic!("read app-server stdout: {error}"),
                Err(RecvTimeoutError::Timeout) => continue,
                Err(RecvTimeoutError::Disconnected) => {
                    panic!("app-server stdout disconnected before expected response")
                }
            }
        }
    }

    fn finish_successfully(self) -> Vec<String> {
        self.finish_with_stderr().0
    }

    /// The server's stdout lines and everything it wrote to stderr.
    fn finish_with_stderr(mut self) -> (Vec<String>, String) {
        let _ = self.stdin.take();
        let status = self.child.wait().expect("wait app-server process");
        self.stdout_reader.join().expect("join stdout reader");
        let stderr = self.stderr_reader.join().expect("join stderr reader");
        assert!(
            status.success(),
            "app-server exited with {status}; stderr={stderr}; stdout={:?}",
            self.stdout_lines
        );
        if !stderr.trim().is_empty() {
            eprintln!("stderr:\n{stderr}");
        }
        (self.stdout_lines, stderr)
    }
}

impl TurnCapture {
    fn consume_notification(&mut self, method: &str, value: &Value) {
        self.methods.push(method.to_string());
        match method {
            "item/agentMessage/delta" => {
                let params = value.get("params").expect("delta params");
                let item_id = params
                    .get("itemId")
                    .and_then(Value::as_str)
                    .expect("delta itemId");
                let delta = params
                    .get("delta")
                    .and_then(Value::as_str)
                    .expect("delta text");
                self.agent_delta_count += 1;
                self.text_from_deltas.push_str(delta);
                self.delta_text_by_item
                    .entry(item_id.to_string())
                    .and_modify(|text| text.push_str(delta))
                    .or_insert_with(|| delta.to_string());
            }
            method if method.starts_with("item/reasoning/") => {
                self.reasoning_delta_count += 1;
            }
            "item/completed" => {
                let item = value
                    .get("params")
                    .and_then(|params| params.get("item"))
                    .expect("completed item");
                if item.get("type").and_then(Value::as_str) == Some("userMessage") {
                    self.user_message_client_ids.push(
                        item.get("clientId")
                            .and_then(Value::as_str)
                            .map(str::to_string),
                    );
                }
                if item.get("type").and_then(Value::as_str) == Some("agentMessage") {
                    let item_id = item
                        .get("id")
                        .and_then(Value::as_str)
                        .expect("agent item id");
                    let text = item
                        .get("text")
                        .and_then(Value::as_str)
                        .expect("agent item text");
                    self.completed_agent_items
                        .insert(item_id.to_string(), text.to_string());
                }
            }
            "turn/completed" => {
                self.turn_completed_count += 1;
                self.terminal_status = value
                    .pointer("/params/turn/status")
                    .and_then(Value::as_str)
                    .map(str::to_string);
                self.terminal_error = value
                    .pointer("/params/turn/error/message")
                    .and_then(Value::as_str)
                    .map(str::to_string);
            }
            _ => {}
        }
    }
}

#[derive(Debug)]
struct NativeRun {
    stdout_lines: Vec<String>,
    stderr: String,
    stream_text_delta_count: usize,
    text_from_stream_deltas: String,
    final_assistant_text: String,
    assistant_event_count: usize,
}

impl NativeRun {
    fn final_text(&self) -> &str {
        if self.text_from_stream_deltas.is_empty() {
            &self.final_assistant_text
        } else {
            &self.text_from_stream_deltas
        }
    }
}

fn run_native_anthropic(harness: Harness, prompt: &str, timeout: Duration) -> NativeRun {
    let mut command = match harness {
        Harness::ClaudeCode => {
            let bin = std::env::var("CLAUDE_BIN").unwrap_or_else(|_| "claude".to_string());
            let mut command = Command::new(bin);
            let model =
                std::env::var("CENTAUR_REAL_CLAUDE_MODEL").unwrap_or_else(|_| "sonnet".to_string());
            command.args([
                "--print",
                "--input-format",
                "stream-json",
                "--output-format",
                "stream-json",
                "--verbose",
                "--include-partial-messages",
                "--dangerously-skip-permissions",
                "--permission-mode",
                "bypassPermissions",
                "--model",
                &model,
                "--session-id",
                &Uuid::new_v4().to_string(),
            ]);
            command
        }
        Harness::Amp => {
            let bin = std::env::var("AMP_BIN").unwrap_or_else(|_| "amp".to_string());
            let mut command = Command::new(bin);
            let mode = std::env::var("AMP_MODE").unwrap_or_else(|_| "deep".to_string());
            command.args([
                "--no-ide",
                "--no-notifications",
                "--no-color",
                "--dangerously-allow-all",
                "--execute",
                "--stream-json",
                "--stream-json-input",
                "--stream-json-thinking",
                "--mode",
                &mode,
            ]);
            command
        }
        Harness::Codex => panic!("native anthropic runner does not support Codex"),
    };
    command
        .stdin(Stdio::piped())
        .stdout(Stdio::piped())
        .stderr(Stdio::piped());
    let mut process = RawProcess::spawn(command);
    process.send(json!({
        "type": "user",
        "message": {
            "role": "user",
            "content": [{"type": "text", "text": prompt}],
        },
    }));
    let output = process.collect_until_exit(timeout);
    assert!(
        output.status.success(),
        "native {} failed with {}; stderr={}; stdout={:?}",
        harness.name(),
        output.status,
        output.stderr,
        output.stdout_lines
    );

    let mut run = NativeRun {
        stdout_lines: output.stdout_lines,
        stderr: output.stderr,
        stream_text_delta_count: 0,
        text_from_stream_deltas: String::new(),
        final_assistant_text: String::new(),
        assistant_event_count: 0,
    };
    for line in &run.stdout_lines {
        eprintln!("native {} stdout JSON: {line}", harness.name());
        let value: Value = serde_json::from_str(line).expect("native JSON stdout");
        match value.get("type").and_then(Value::as_str) {
            Some("stream_event") => {
                let event = value.get("event").unwrap_or(&Value::Null);
                if event.get("type").and_then(Value::as_str) == Some("content_block_delta") {
                    let delta = event.get("delta").unwrap_or(&Value::Null);
                    if delta.get("type").and_then(Value::as_str) == Some("text_delta")
                        && let Some(text) = delta.get("text").and_then(Value::as_str)
                    {
                        run.stream_text_delta_count += 1;
                        run.text_from_stream_deltas.push_str(text);
                    }
                }
            }
            Some("assistant") => {
                run.assistant_event_count += 1;
                if value
                    .get("is_partial")
                    .and_then(Value::as_bool)
                    .is_some_and(|partial| !partial)
                    || !value.get("is_partial").is_some()
                {
                    run.final_assistant_text = assistant_text_from_message(&value["message"]);
                }
            }
            _ => {}
        }
    }
    if !run.stderr.trim().is_empty() {
        eprintln!("native {} stderr:\n{}", harness.name(), run.stderr);
    }
    run
}

struct RawProcess {
    child: Child,
    stdin: Option<ChildStdin>,
    line_rx: Receiver<std::io::Result<String>>,
    stdout_reader: JoinHandle<()>,
    stderr_reader: JoinHandle<String>,
}

struct RawOutput {
    status: ExitStatus,
    stdout_lines: Vec<String>,
    stderr: String,
}

impl RawProcess {
    fn spawn(mut command: Command) -> Self {
        let mut child = command.spawn().expect("spawn native process");
        let stdin = child.stdin.take().expect("native stdin");
        let stdout = child.stdout.take().expect("native stdout");
        let stderr = child.stderr.take().expect("native stderr");
        let (line_tx, line_rx) = mpsc::channel();
        let stdout_reader = thread::spawn(move || {
            for raw in BufReader::new(stdout).lines() {
                let should_stop = raw.is_err();
                if line_tx.send(raw).is_err() || should_stop {
                    break;
                }
            }
        });
        let stderr_reader = thread::spawn(move || {
            let mut buf = String::new();
            let _ = BufReader::new(stderr).read_to_string(&mut buf);
            buf
        });
        Self {
            child,
            stdin: Some(stdin),
            line_rx,
            stdout_reader,
            stderr_reader,
        }
    }

    fn send(&mut self, value: Value) {
        let stdin = self.stdin.as_mut().expect("native stdin still open");
        serde_json::to_writer(&mut *stdin, &value).expect("write native stdin JSON");
        stdin.write_all(b"\n").expect("write native stdin newline");
        stdin.flush().expect("flush native stdin");
    }

    fn collect_until_exit(mut self, timeout: Duration) -> RawOutput {
        let _ = self.stdin.take();
        let deadline = Instant::now() + timeout;
        let mut stdout_lines = Vec::new();
        let status = loop {
            while let Ok(line) = self.line_rx.try_recv() {
                stdout_lines.push(line.expect("native stdout line"));
            }
            if let Some(status) = self.child.try_wait().expect("poll native process") {
                break status;
            }
            if Instant::now() >= deadline {
                let _ = self.child.kill();
                let status = self.child.wait().expect("wait killed native process");
                panic!(
                    "native process timed out after {timeout:?}; status={status}; stdout={stdout_lines:?}"
                );
            }
            match self.line_rx.recv_timeout(Duration::from_millis(100)) {
                Ok(line) => stdout_lines.push(line.expect("native stdout line")),
                Err(RecvTimeoutError::Timeout) => {}
                Err(RecvTimeoutError::Disconnected) => {}
            }
        };
        self.stdout_reader
            .join()
            .expect("join native stdout reader");
        while let Ok(line) = self.line_rx.try_recv() {
            stdout_lines.push(line.expect("native stdout line"));
        }
        let stderr = self
            .stderr_reader
            .join()
            .expect("join native stderr reader");
        RawOutput {
            status,
            stdout_lines,
            stderr,
        }
    }
}

/// Checks the JSON-RPC envelope of a line of app-server stdout. Payload shapes
/// are checked against the Codex types in `crates/harness-server-conformance`.
fn validate_jsonrpc_value(value: &Value, allow_error: bool) {
    let has_id = value.get("id").is_some();
    if value.get("method").is_some() {
        assert!(
            !has_id || value["method"] == "item/tool/requestUserInput",
            "app-server emitted unexpected request: {value}"
        );
        assert!(
            value.get("params").is_some_and(Value::is_object),
            "notification without params: {value}"
        );
    } else if let Some(error) = value.get("error") {
        assert!(has_id, "JSON-RPC error without id: {value}");
        assert!(allow_error, "app-server returned JSON-RPC error: {error}");
    } else {
        assert!(
            has_id && value.get("result").is_some(),
            "not a JSON-RPC message: {value}"
        );
    }
}

fn response_id(value: &Value) -> Option<i64> {
    value.get("id").and_then(Value::as_i64)
}

fn assert_notification_thread_id(value: &Value, expected_thread_id: &str) {
    if let Some(actual) = value.pointer("/params/threadId").and_then(Value::as_str) {
        assert_eq!(actual, expected_thread_id, "notification threadId mismatch");
    }
    if value.get("method").and_then(Value::as_str) == Some("thread/started")
        && let Some(actual) = value.pointer("/params/thread/id").and_then(Value::as_str)
    {
        assert_eq!(
            actual, expected_thread_id,
            "thread/started thread.id mismatch"
        );
    }
}

fn assert_codex_v2_turn(turn: &TurnCapture) {
    assert!(
        turn.methods
            .contains(&"item/agentMessage/delta".to_string()),
        "missing text delta; got {:?}",
        turn.methods
    );
    assert!(
        turn.methods.contains(&"item/completed".to_string()),
        "missing item/completed; got {:?}",
        turn.methods
    );
    assert!(
        turn.methods.contains(&"turn/completed".to_string()),
        "missing turn/completed; got {:?}",
        turn.methods
    );
    assert_delta_reconstruction(turn);
}

fn assert_completed_turn(turn: &TurnCapture) {
    assert_eq!(
        turn.terminal_status.as_deref(),
        Some("completed"),
        "terminal error: {:?}; methods={:?}",
        turn.terminal_error,
        turn.methods
    );
}

fn assert_delta_reconstruction(turn: &TurnCapture) {
    assert!(
        !turn.delta_text_by_item.is_empty(),
        "turn emitted no agent text deltas; methods={:?}",
        turn.methods
    );
    for (item_id, delta_text) in &turn.delta_text_by_item {
        let completed = turn
            .completed_agent_items
            .get(item_id)
            .unwrap_or_else(|| panic!("agent item {item_id} emitted deltas but never completed"));
        assert_eq!(
            completed, delta_text,
            "agent item {item_id} completed text does not equal concatenated deltas"
        );
    }
}

fn assistant_text_from_message(message: &Value) -> String {
    message
        .get("content")
        .and_then(Value::as_array)
        .map(|blocks| {
            blocks
                .iter()
                .filter(|block| block.get("type").and_then(Value::as_str) == Some("text"))
                .filter_map(|block| block.get("text").and_then(Value::as_str))
                .collect::<Vec<_>>()
                .join("")
        })
        .unwrap_or_default()
}

fn expected_long_text() -> String {
    (1..=24)
        .map(|line| {
            format!("LONG_STREAM_DELTA_LINE_{line:02}: abcdefghijklmnopqrstuvwxyz 0123456789")
        })
        .collect::<Vec<_>>()
        .join("\n")
}

fn require_command(bin: &str, args: &[&str]) {
    let output = Command::new(bin)
        .args(args)
        .output()
        .unwrap_or_else(|error| panic!("{bin} must be installed and on PATH: {error}"));
    assert!(
        output.status.success(),
        "{bin} version check failed: status={}; stderr={}",
        output.status,
        String::from_utf8_lossy(&output.stderr)
    );
}

fn codex_bin() -> String {
    if let Ok(bin) = std::env::var("CODEX_BIN") {
        return bin;
    }
    for bin in ["codex", "/Applications/Codex.app/Contents/Resources/codex"] {
        let Ok(output) = Command::new(bin).args(["app-server", "--help"]).output() else {
            continue;
        };
        let stdout = String::from_utf8_lossy(&output.stdout);
        let stderr = String::from_utf8_lossy(&output.stderr);
        if output.status.success() && (stdout.contains("--listen") || stderr.contains("--listen")) {
            return bin.to_string();
        }
    }
    "codex".to_string()
}

#[test]
fn fake_codex_handles_resolved_and_unresolved_citations_in_both_modes() {
    let raw = "é [source](https://example.com)citeturn0search0 andcite:ship:turn1search2:walking: done";
    for (blocks, with_sources) in [(false, false), (false, true), (true, false), (true, true)] {
        let expected = if with_sources {
            "é [source](https://example.com) [1](https://example.com/native) and [2](https://example.com/other) done"
        } else {
            "é [source](https://example.com) and done"
        };
        let fake_codex = temp_path("fake-citation-codex.sh");
        let log = temp_path("fake-citation-codex-requests.jsonl");
        let delta = json!({"method": "item/agentMessage/delta", "params": {
            "threadId": "thread-1", "turnId": "turn-1", "itemId": "answer-1", "delta": "codex blocks",
        }});
        let scripted_delta = "{\"method\":\"item/agentMessage/delta\",\"params\":{\"threadId\":\"thread-1\",\"turnId\":\"turn-1\",\"itemId\":\"answer-1\",\"delta\":\"codex blocks\"}}";
        let mut chunks = raw
            .chars()
            .map(|character| {
                let mut delta = delta.clone();
                delta["params"]["delta"] = character.to_string().into();
                format!("printf '%s\\n' '{delta}'")
            })
            .collect::<Vec<_>>()
            .join("\n");
        let sources = json!({"type": "webSearch", "id": "search-1", "query": "query", "action": {
            "type": "search", "query": "query", "queries": null,
        }, "results": [
            {"type": "text_result", "ref_id": "turn0search0", "url": "https://example.com/native", "title": "Native"},
            {"type": "text_result", "ref_id": "turn1search2", "url": "https://example.com/other", "title": "Other"},
        ]});
        if with_sources {
            let mut started_item = sources.clone();
            started_item["results"] = Value::Null;
            let started = json!({"method": "item/started", "params": {
                "threadId": "thread-1", "turnId": "turn-1", "item": started_item, "startedAtMs": 1,
            }});
            let completed = json!({"method": "item/completed", "params": {
                "threadId": "thread-1", "turnId": "turn-1", "item": sources, "completedAtMs": 2,
            }});
            chunks = format!("printf '%s\\n' '{started}' '{completed}'\n{chunks}");
        }
        let mut script = fake_codex_app_server_script(&log)
            .replace(&format!("printf '%s\\n' '{scripted_delta}'"), &chunks)
            .replace("codex blocks", raw);
        if with_sources {
            script = script.replace(
                "\"items\":[{\"type\":\"agentMessage\"",
                &format!("\"items\":[{sources},{{\"type\":\"agentMessage\""),
            );
        }
        write_executable(&fake_codex, script);
        let extra_env = Some(("CODEX_BIN", fake_codex.to_str().unwrap()));
        let mut bridge = if blocks {
            BridgeProcess::spawn_harness_blocks(Harness::Codex, None, extra_env)
        } else {
            BridgeProcess::spawn_harness(Harness::Codex, None, extra_env)
        };
        let timeout = Duration::from_secs(10);
        let thread_id = if blocks {
            None
        } else {
            Some(bridge.initialize_and_start_thread(Harness::Codex, timeout))
        };
        for request_id in [3, 4] {
            let turn = if let Some(thread_id) = &thread_id {
                bridge.run_turn(thread_id, request_id, "say hello", None, timeout)
            } else {
                bridge.run_blocks_user_turn("say hello", timeout)
            };
            assert_completed_turn(&turn);
            assert_codex_v2_turn(&turn);
            assert_eq!(turn.text_from_deltas, expected);
            assert_eq!(turn.completed_agent_items["answer-1"], expected);
        }
        let lines = bridge.finish_successfully();
        let terminals = lines
            .iter()
            .map(|line| serde_json::from_str::<Value>(line).unwrap())
            .filter(|value| value["method"] == "turn/completed")
            .collect::<Vec<_>>();
        assert_eq!(terminals.len(), 2);
        for terminal in terminals {
            let items = terminal["params"]["turn"]["items"].as_array().unwrap();
            let answer = items
                .iter()
                .find(|item| item["type"] == "agentMessage")
                .unwrap();
            assert_eq!(answer["text"], expected);
            if with_sources {
                assert_eq!(items[0], sources);
            }
        }
        std::fs::remove_file(fake_codex).unwrap();
        std::fs::remove_file(log).unwrap();
    }
}

/// The shared fake app-server, plus prompt-triggered exits for recovery tests.
fn spawn_fake_codex_recovery(name: &str) -> (BridgeProcess, PathBuf, PathBuf) {
    let fake_codex = temp_path(&format!("{name}.sh"));
    let log = temp_path(&format!("{name}-requests.jsonl"));
    let script = fake_codex_app_server_script(&log)
        .replace(
            "request_id() {",
            "echo $$ > \"$log.pid\"\nprintf '%s\\n' \"$*\" >> \"$log.args\"\n\nrequest_id() {",
        )
        .replace(
            "    *'\"method\":\"turn/start\"'*)\n",
            "    *'\"method\":\"turn/start\"'*)\n      case \"$line\" in *'die mid turn'*) exit 7;; esac\n",
        )
        .replace(
            "      fi\n      ;;",
            "      fi\n      case \"$line\" in *'exit after turn'*) exit 0;; esac\n      ;;",
        );
    write_executable(&fake_codex, script);
    let bridge = BridgeProcess::spawn_harness_blocks(
        Harness::Codex,
        None,
        Some(("CODEX_BIN", fake_codex.to_str().unwrap())),
    );
    (bridge, fake_codex, log)
}

/// Makes the fake app-server report each thread's provider, give every fork a
/// new id (`<parent>.<provider>`), and stream a turn only on the thread it was
/// started on, so a harness that keeps using a stale thread id never completes.
fn track_fake_codex_thread_providers(fake_codex: &Path) {
    let script = std::fs::read_to_string(fake_codex).unwrap();
    let provider =
        r#"provider=$(printf '%s' "$line" | sed -n 's/.*"modelProvider":"\([^" ]*\)".*/\1/p')"#;
    let thread = r#"tid=$(printf '%s' "$line" | sed -n 's/.*"threadId":"\([^"]*\)".*/\1/p')"#;
    let script = script
        .replace(
            "    *'\"method\":\"thread/start\"'*)\n      id=$(request_id \"$line\")\n      printf '{\"id\":%s,\"result\":{\"thread\":{\"id\":\"thread-1\"}}}\\n' \"$id\"\n",
            &format!(
                "    *'\"method\":\"thread/start\"'*)\n      id=$(request_id \"$line\")\n      {provider}\n      printf '{{\"id\":%s,\"result\":{{\"thread\":{{\"id\":\"thread-1\"}},\"modelProvider\":\"%s\"}}}}\\n' \"$id\" \"$provider\"\n"
            ),
        )
        .replace(
            "    *'\"method\":\"thread/resume\"'*|*'\"method\":\"thread/fork\"'*)\n      id=$(request_id \"$line\")\n      printf '{\"id\":%s,\"result\":{\"thread\":{\"id\":\"thread-1\"}}}\\n' \"$id\"\n",
            &format!(
                "    *'\"method\":\"thread/resume\"'*|*'\"method\":\"thread/fork\"'*)\n      id=$(request_id \"$line\")\n      {provider}\n      {thread}\n      case \"$line\" in *'\"method\":\"thread/fork\"'*) tid=\"$tid.$provider\";; esac\n      printf '{{\"id\":%s,\"result\":{{\"thread\":{{\"id\":\"%s\"}},\"modelProvider\":\"%s\"}}}}\\n' \"$id\" \"$tid\" \"$provider\"\n"
            ),
        );
    let turn_start = "    *'\"method\":\"turn/start\"'*)\n";
    let turn_steer = "    *'\"method\":\"turn/steer\"'*)\n";
    let (head, rest) = script.split_once(turn_start).unwrap();
    let (turn, tail) = rest.split_once(turn_steer).unwrap();
    let turn = turn.replace(r#""threadId":"thread-1""#, r#""threadId":"'"$tid"'""#);
    let script = format!("{head}{turn_start}      {thread}\n{turn}{turn_steer}{tail}");
    assert!(
        script.contains("tid=\"$tid.$provider\""),
        "fake app-server fork patch did not apply"
    );
    write_executable(fake_codex, script);
}

fn read_requests(log: &Path) -> Vec<Value> {
    std::fs::read_to_string(log)
        .unwrap()
        .lines()
        .map(|line| serde_json::from_str(line).unwrap())
        .collect()
}

fn count_method(requests: &[Value], method: &str) -> usize {
    requests.iter().filter(|v| v["method"] == method).count()
}

/// Waits until the fake app-server has exited (a zombie counts: the harness reaps it).
fn wait_for_fake_codex_exit(log: &Path) {
    let pid_path = format!("{}.pid", log.display());
    let pid = std::fs::read_to_string(pid_path).unwrap();
    let deadline = Instant::now() + Duration::from_secs(5);
    loop {
        let output = Command::new("ps")
            .args(["-o", "stat=", "-p", pid.trim()])
            .output()
            .unwrap();
        let stat = String::from_utf8_lossy(&output.stdout);
        if stat.trim().is_empty() || stat.trim().starts_with('Z') {
            return;
        }
        assert!(Instant::now() < deadline, "fake codex did not exit");
        thread::sleep(Duration::from_millis(10));
    }
}

#[test]
fn fake_codex_blocks_mode_switches_provider_by_forking_the_thread() {
    let (mut bridge, fake_codex, log) = spawn_fake_codex_recovery("fake-provider-switch");
    track_fake_codex_thread_providers(&fake_codex);
    let user_line = |provider: &str, model: &str, text: &str| {
        json!({
            "type": "user", "provider": provider, "model": model,
            "message": {"role": "user", "content": [{"type": "text", "text": text}]},
        })
    };
    for (provider, model, text) in [
        ("original", "original-model", "continue"),
        ("other", "other-model", "continue"),
        // The app-server exits after this turn, so the next one must resume the fork.
        ("other", "other-model", "exit after turn"),
        ("other", "other-model", "continue"),
        ("openai", "default-model", "continue"),
    ] {
        assert_completed_turn(
            &bridge.run_blocks_user_line(user_line(provider, model, text), Duration::from_secs(10)),
        );
        if text == "exit after turn" {
            wait_for_fake_codex_exit(&log);
        }
    }
    bridge.finish_successfully();
    let requests = read_requests(&log);
    let thread_ids = |method: &str| {
        requests
            .iter()
            .filter(|request| request["method"] == method)
            .map(|request| request["params"]["threadId"].as_str().unwrap().to_owned())
            .collect::<Vec<_>>()
    };
    assert_eq!(count_method(&requests, "initialize"), 4);
    assert_eq!(count_method(&requests, "thread/start"), 1);
    // Codex rejects resuming a thread on another provider; a switch forks it,
    // and every later request uses the fork's id.
    assert_eq!(thread_ids("thread/fork"), ["thread-1", "thread-1.other"]);
    assert_eq!(thread_ids("thread/resume"), ["thread-1.other"]);
    assert_eq!(
        thread_ids("turn/start"),
        [
            "thread-1",
            "thread-1.other",
            "thread-1.other",
            "thread-1.other",
            "thread-1.other.openai",
        ]
    );
    let fork = requests
        .iter()
        .find(|request| request["method"] == "thread/fork")
        .unwrap();
    assert_eq!(fork["params"]["modelProvider"], "other");
    assert_eq!(fork["params"]["model"], "other-model");
    // Codex admits input only on the provider its app-server was launched on.
    let launches = std::fs::read_to_string(format!("{}.args", log.display())).unwrap();
    assert_eq!(
        launches.lines().collect::<Vec<_>>(),
        [
            r#"app-server --listen stdio:// -c model_provider="original" -c features.default_mode_request_user_input=false"#,
            r#"app-server --listen stdio:// -c model_provider="other" -c features.default_mode_request_user_input=false"#,
            r#"app-server --listen stdio:// -c model_provider="other" -c features.default_mode_request_user_input=false"#,
            r#"app-server --listen stdio:// -c model_provider="openai" -c features.default_mode_request_user_input=false"#,
        ]
    );
    let _ = std::fs::remove_file(format!("{}.args", log.display()));
    let _ = std::fs::remove_file(fake_codex);
    let _ = std::fs::remove_file(log);
}

#[test]
fn fake_codex_blocks_mode_resolves_default_provider_for_a_new_model_without_provider() {
    let (mut bridge, fake_codex, log) = spawn_fake_codex_recovery("fake-provider-default");
    track_fake_codex_thread_providers(&fake_codex);
    let user_line = |provider: Option<&str>, model: Option<&str>| {
        let mut line = json!({
            "type": "user",
            "message": {"role": "user", "content": [{"type": "text", "text": "continue"}]},
        });
        if let Some(provider) = provider {
            line["provider"] = json!(provider);
        }
        if let Some(model) = model {
            line["model"] = json!(model);
        }
        line
    };
    for (provider, model) in [
        (Some("private"), Some("private-model")),
        // Same model, no provider: stays on the thread's provider.
        (None, Some("private-model")),
        (None, None),
        // New model, no provider: the harness resolves its default route.
        (None, Some("default-model")),
        (None, Some("default-model")),
    ] {
        assert_completed_turn(
            &bridge.run_blocks_user_line(user_line(provider, model), Duration::from_secs(10)),
        );
    }
    bridge.finish_successfully();
    let requests = read_requests(&log);
    assert_eq!(count_method(&requests, "thread/start"), 1);
    assert_eq!(count_method(&requests, "thread/fork"), 1);
    assert_eq!(count_method(&requests, "turn/start"), 5);
    let fork = requests
        .iter()
        .find(|request| request["method"] == "thread/fork")
        .unwrap();
    assert_eq!(fork["params"]["modelProvider"], "openai");
    assert_eq!(fork["params"]["model"], "default-model");
    let _ = std::fs::remove_file(fake_codex);
    let _ = std::fs::remove_file(log);
}

#[test]
fn fake_codex_blocks_mode_does_not_send_turn_if_provider_resume_is_unconfirmed() {
    let (mut bridge, fake_codex, log) = spawn_fake_codex_recovery("fake-provider-unconfirmed");
    assert_completed_turn(&bridge.run_blocks_user_turn("first", Duration::from_secs(10)));
    bridge.send(json!({
        "type": "user", "provider": "other", "model": "other-model",
        "message": {"role": "user", "content": [{"type": "text", "text": "must not run"}]},
    }));
    let value = bridge.read_json(Instant::now() + Duration::from_secs(10));
    assert_eq!(value["method"], "error", "{value}");
    assert!(
        value["params"]["error"]["message"]
            .as_str()
            .unwrap()
            .contains("did not switch"),
        "{value}"
    );
    assert_eq!(value["params"]["willRetry"], false);
    assert_eq!(count_method(&read_requests(&log), "turn/start"), 1);
    assert_completed_turn(
        &bridge.run_blocks_user_turn("continue original", Duration::from_secs(10)),
    );
    bridge.finish_successfully();
    assert_eq!(count_method(&read_requests(&log), "thread/start"), 1);
    assert_eq!(count_method(&read_requests(&log), "turn/start"), 2);
    let _ = std::fs::remove_file(fake_codex);
    let _ = std::fs::remove_file(log);
}

#[test]
fn fake_codex_blocks_mode_resumes_thread_after_app_server_exits_between_turns() {
    let (mut bridge, fake_codex, log) = spawn_fake_codex_recovery("fake-idle-exit-codex");
    for _ in 0..2 {
        let turn = bridge.run_blocks_user_turn("exit after turn", Duration::from_secs(10));
        assert_completed_turn(&turn);
        wait_for_fake_codex_exit(&log);
    }
    let turn = bridge.run_blocks_user_turn("after restart", Duration::from_secs(10));
    bridge.finish_successfully();
    assert_completed_turn(&turn);

    let requests = read_requests(&log);
    assert_eq!(count_method(&requests, "thread/start"), 1);
    assert_eq!(count_method(&requests, "turn/start"), 3);
    let start = requests
        .iter()
        .find(|v| v["method"] == "thread/start")
        .unwrap();
    let resumes: Vec<_> = requests
        .iter()
        .filter(|v| v["method"] == "thread/resume")
        .collect();
    assert_eq!(resumes.len(), 2);
    for resume in resumes {
        assert_eq!(resume["params"]["threadId"], "thread-1");
        assert_eq!(
            resume["params"]["modelProvider"],
            start["params"]["modelProvider"]
        );
    }
    let _ = std::fs::remove_file(fake_codex);
    let _ = std::fs::remove_file(log);
}

#[test]
fn fake_codex_blocks_mode_fails_disconnected_turn_without_replay_then_resumes() {
    let (mut bridge, fake_codex, log) = spawn_fake_codex_recovery("fake-mid-turn-exit-codex");
    assert_completed_turn(&bridge.run_blocks_user_turn("first", Duration::from_secs(10)));

    bridge.send(json!({
        "type": "user",
        "message": {"role": "user", "content": [{"type": "text", "text": "die mid turn"}]},
    }));
    let deadline = Instant::now() + Duration::from_secs(10);
    loop {
        let value = bridge.read_json(deadline);
        assert_ne!(
            value["method"], "turn/completed",
            "disconnected turn must not succeed"
        );
        if value["method"] == "error" {
            assert_eq!(value["params"]["willRetry"], false);
            break;
        }
    }

    let turn = bridge.run_blocks_user_turn("after restart", Duration::from_secs(10));
    bridge.finish_successfully();
    assert_completed_turn(&turn);

    let requests = read_requests(&log);
    assert_eq!(count_method(&requests, "thread/start"), 1);
    assert_eq!(count_method(&requests, "thread/resume"), 1);
    let prompts: Vec<_> = requests
        .iter()
        .filter(|v| v["method"] == "turn/start")
        .map(|v| v["params"]["input"][0]["text"].as_str().unwrap())
        .collect();
    assert_eq!(prompts, ["first", "die mid turn", "after restart"]);
    let _ = std::fs::remove_file(fake_codex);
    let _ = std::fs::remove_file(log);
}

fn fake_codex_app_server_script(log_path: &Path) -> String {
    let mut script = String::new();
    script.push_str("#!/bin/sh\n");
    script.push_str("log=");
    script.push_str(&shell_quote(log_path));
    script.push_str(
        r#"
touch "$log"
if [ "${1:-}" = "app-server" ] && [ "${2:-}" = "--help" ]; then
  printf '%s\n' '--listen stdio://'
  exit 0
fi
if [ "${1:-}" != "app-server" ]; then
  printf '%s\n' 'expected app-server command' >&2
  exit 64
fi

request_id() {
  printf '%s' "$1" | sed -n 's/.*"id":\([0-9][0-9]*\).*/\1/p'
}

while IFS= read -r line; do
  printf '%s\n' "$line" >> "$log"
  case "$line" in
    *'"method":"initialize"'*)
      id=$(request_id "$line")
      printf '{"id":%s,"result":{"userAgent":"fake-codex"}}\n' "$id"
      ;;
    *'"method":"thread/start"'*)
      id=$(request_id "$line")
      printf '{"id":%s,"result":{"thread":{"id":"thread-1"}}}\n' "$id"
      ;;
    *'"method":"thread/resume"'*|*'"method":"thread/fork"'*)
      id=$(request_id "$line")
      printf '{"id":%s,"result":{"thread":{"id":"thread-1"}}}\n' "$id"
      ;;
    *'"method":"turn/start"'*)
      id=$(request_id "$line")
      printf '{"id":%s,"result":{"turn":{"id":"turn-1"}}}\n' "$id"
      printf '%s\n' '{"method":"turn/started","params":{"threadId":"thread-1","turn":{"id":"turn-1","items":[],"itemsView":"full","status":"inProgress","error":null,"startedAt":1,"completedAt":null,"durationMs":null}}}'
      if [ -n "${FAKE_CODEX_TURN_DELAY:-}" ]; then
        sleep "$FAKE_CODEX_TURN_DELAY"
      fi
      if [ "${FAKE_CODEX_WAIT_FOR_STEER:-}" != "1" ]; then
        printf '%s\n' '{"method":"item/agentMessage/delta","params":{"threadId":"thread-1","turnId":"turn-1","itemId":"answer-1","delta":"codex blocks"}}'
        printf '%s\n' '{"method":"item/completed","params":{"threadId":"thread-1","turnId":"turn-1","item":{"type":"agentMessage","id":"answer-1","text":"codex blocks","phase":null,"memoryCitation":null},"completedAtMs":2}}'
        printf '%s\n' '{"method":"turn/completed","params":{"threadId":"thread-1","turn":{"id":"turn-1","items":[{"type":"agentMessage","id":"answer-1","text":"codex blocks","phase":null,"memoryCitation":null}],"itemsView":"full","status":"completed","error":null,"startedAt":1,"completedAt":2,"durationMs":1}}}'
      fi
      ;;
    *'"method":"turn/steer"'*)
      id=$(request_id "$line")
      printf '{"id":%s,"result":{"turnId":"turn-1"}}\n' "$id"
      printf '%s\n' '{"method":"item/agentMessage/delta","params":{"threadId":"thread-1","turnId":"turn-1","itemId":"answer-1","delta":"steered"}}'
      printf '%s\n' '{"method":"item/completed","params":{"threadId":"thread-1","turnId":"turn-1","item":{"type":"agentMessage","id":"answer-1","text":"steered","phase":null,"memoryCitation":null},"completedAtMs":2}}'
      printf '%s\n' '{"method":"turn/completed","params":{"threadId":"thread-1","turn":{"id":"turn-1","items":[{"type":"agentMessage","id":"answer-1","text":"steered","phase":null,"memoryCitation":null}],"itemsView":"full","status":"completed","error":null,"startedAt":1,"completedAt":2,"durationMs":1}}}'
      ;;
    *)
      printf '%s\n' "unexpected request: $line" >&2
      exit 65
      ;;
  esac
done
"#,
    );
    script
}

fn fake_codex_interruptible_app_server_script(log_path: &Path) -> String {
    let mut script = String::new();
    script.push_str("#!/bin/sh\n");
    script.push_str("log=");
    script.push_str(&shell_quote(log_path));
    script.push_str(
        r#"
touch "$log"
if [ "${1:-}" = "app-server" ] && [ "${2:-}" = "--help" ]; then
  printf '%s\n' '--listen stdio://'
  exit 0
fi
if [ "${1:-}" != "app-server" ]; then
  printf '%s\n' 'expected app-server command' >&2
  exit 64
fi

request_id() {
  printf '%s' "$1" | sed -n 's/.*"id":\([0-9][0-9]*\).*/\1/p'
}

while IFS= read -r line; do
  printf '%s\n' "$line" >> "$log"
  case "$line" in
    *'"method":"initialize"'*)
      id=$(request_id "$line")
      printf '{"id":%s,"result":{"userAgent":"fake-codex"}}\n' "$id"
      ;;
    *'"method":"thread/start"'*)
      id=$(request_id "$line")
      printf '{"id":%s,"result":{"thread":{"id":"thread-1"}}}\n' "$id"
      ;;
    *'"method":"turn/start"'*)
      id=$(request_id "$line")
      printf '{"id":%s,"result":{"turn":{"id":"turn-1"}}}\n' "$id"
      printf '%s\n' '{"method":"turn/started","params":{"threadId":"thread-1","turn":{"id":"turn-1","items":[],"itemsView":"full","status":"inProgress","error":null,"startedAt":1,"completedAt":null,"durationMs":null}}}'
      ;;
    *'"method":"turn/interrupt"'*)
      id=$(request_id "$line")
      printf '{"id":%s,"result":{}}\n' "$id"
      printf '%s\n' '{"method":"turn/completed","params":{"threadId":"thread-1","turn":{"id":"turn-1","items":[],"itemsView":"full","status":"interrupted","error":null,"startedAt":1,"completedAt":2,"durationMs":1}}}'
      ;;
    *)
      printf '%s\n' "unexpected request: $line" >&2
      exit 65
      ;;
  esac
done
"#,
    );
    script
}

fn temp_path(name: &str) -> PathBuf {
    std::env::temp_dir().join(format!(
        "harness-server-{name}-{}-{}",
        std::process::id(),
        Uuid::new_v4().simple()
    ))
}

fn shell_quote(path: &Path) -> String {
    let raw = path.to_string_lossy();
    shell_quote_str(&raw)
}

fn shell_quote_str(raw: &str) -> String {
    format!("'{}'", raw.replace('\'', "'\\''"))
}

#[test]
fn fake_codex_blocks_mode_filters_child_and_stale_notifications_across_queued_turns() {
    // Codex 0.160.1 emits child-agent output on the parent's app-server pipe.
    // Replay those shapes before the RPC response, during the turn, and after
    // its completion so they cannot answer or complete a later execution.
    let fake_codex = temp_path("fake-child-codex.sh");
    let log = temp_path("fake-child-codex-requests.jsonl");
    let replay = include_str!("fixtures/codex/child_notifications.jsonl")
        .lines()
        .map(|line| format!("printf '%s\\n' '{line}'"))
        .collect::<Vec<_>>()
        .join("\n");
    let parent_collab = json!({"method": "item/completed", "params": {
        "threadId": "thread-1", "turnId": "turn-1", "completedAtMs": 2,
        "item": {
            "type": "collabAgentToolCall", "id": "spawn-child", "tool": "spawnAgent",
            "status": "completed", "senderThreadId": "thread-1", "receiverThreadIds": ["child"],
            "prompt": "review", "model": null, "reasoningEffort": null, "agentsStates": {},
        },
    }});
    let script = fake_codex_app_server_script(&log)
        .replace(
            r#"      printf '{"id":%s,"result":{"turn":{"id":"turn-1"}}}\n' "$id""#,
            &format!(
                r#"{replay}
      printf '{{"id":%s,"result":{{"turn":{{"id":"turn-1"}}}}}}\n' "$id"
{replay}"#,
            ),
        )
        .replace(
            "      if [ -n \"${FAKE_CODEX_TURN_DELAY:-}\" ]; then",
            &format!("{replay}\nprintf '%s\\n' '{parent_collab}'\n      if [ -n \"${{FAKE_CODEX_TURN_DELAY:-}}\" ]; then"),
        )
        .replace(
            "      fi\n      ;;",
            &format!("      fi\n{replay}\n      ;;"),
        );
    write_executable(&fake_codex, script);
    let mut bridge = BridgeProcess::spawn_harness_blocks(
        Harness::Codex,
        None,
        Some(("CODEX_BIN", fake_codex.to_str().unwrap())),
    );
    for prompt in ["first queued turn", "second queued turn"] {
        bridge.send(json!({
            "type": "user", "thread_key": "slack:C123:123.456",
            "trace_metadata": {"source": "slackbotv2", "action": "execute"},
            "message": {"role": "user", "content": [{"type": "text", "text": prompt}]},
        }));
    }
    let deadline = Instant::now() + Duration::from_secs(10);
    for _ in 0..2 {
        let turn = bridge.read_blocks_turn(deadline);
        assert_completed_turn(&turn);
        assert_codex_v2_turn(&turn);
        assert_eq!(turn.text_from_deltas, "codex blocks");
        assert_eq!(turn.completed_agent_items.len(), 1);
    }
    let lines = bridge.finish_successfully();
    let events = lines
        .iter()
        .map(|line| serde_json::from_str::<Value>(line).unwrap())
        .collect::<Vec<_>>();
    assert_eq!(
        events
            .iter()
            .filter(|event| event["method"] == "turn/completed")
            .count(),
        2
    );
    assert_eq!(
        events
            .iter()
            .filter(|event| event["params"]["item"]["id"] == "spawn-child")
            .count(),
        2
    );
    for event in events {
        if let Some(thread) = event.pointer("/params/threadId") {
            assert_eq!(thread, "thread-1");
        }
        if let Some(turn) = event
            .pointer("/params/turnId")
            .or_else(|| event.pointer("/params/turn/id"))
        {
            assert_eq!(turn, "turn-1");
        }
    }
    std::fs::remove_file(fake_codex).unwrap();
    std::fs::remove_file(log).unwrap();
}

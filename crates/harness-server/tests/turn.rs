//! Exercise the public adapter API with native stream events.
use harness_server::anthropic::AnthropicStreamEvent;
use harness_server::protocol::{ServerNotification, UserInput};
use harness_server::{BridgeConfig, CodexTurnNormalizer, notification_to_jsonrpc};
use serde_json::{Value, json};

fn normalizer() -> CodexTurnNormalizer {
    CodexTurnNormalizer::new(BridgeConfig::new("T-local", "turn-1"))
}

fn process_anthropic(
    normalizer: &mut CodexTurnNormalizer,
    event: Value,
) -> Vec<ServerNotification> {
    let event: AnthropicStreamEvent = serde_json::from_value(event).unwrap();
    normalizer.process_event(&event.into()).unwrap()
}

#[test]
fn user_message_emits_started_and_completed_items() {
    let mut normalizer = normalizer();
    normalizer.start_notifications(false).unwrap();

    let events = normalizer
        .emit_user_message(
            Some("client-user-1".to_string()),
            vec![UserInput::Text {
                text: "steer now".to_string(),
                text_elements: Vec::new(),
            }],
        )
        .unwrap();

    let methods: Vec<String> = events
        .iter()
        .map(|notification| notification_to_jsonrpc(notification).unwrap().method)
        .collect();
    assert_eq!(methods, vec!["item/started", "item/completed"]);

    let started = notification_to_jsonrpc(&events[0]).unwrap().params.unwrap();
    assert_eq!(started["item"]["type"], "userMessage");
    assert_eq!(started["item"]["clientId"], "client-user-1");
    assert_eq!(started["item"]["content"][0]["text"], "steer now");

    let completed = notification_to_jsonrpc(&events[1]).unwrap().params.unwrap();
    assert_eq!(completed["item"], started["item"]);

    let turn = normalizer.finish_turn(None).unwrap().unwrap();
    let completed_turn = notification_to_jsonrpc(&turn).unwrap().params.unwrap();
    assert_eq!(completed_turn["turn"]["items"][0], started["item"]);
}

#[test]
fn partial_text_streams_codex_agent_message_deltas() {
    let mut normalizer = normalizer();

    let events = process_anthropic(
        &mut normalizer,
        json!({
            "type": "assistant",
            "is_partial": true,
            "message": {
                "id": "msg_1",
                "content": [{"type": "text", "text": "hel"}]
            }
        }),
    );
    let methods: Vec<String> = events
        .iter()
        .map(|notification| notification_to_jsonrpc(notification).unwrap().method)
        .collect();

    assert_eq!(
        methods,
        vec![
            "thread/started",
            "turn/started",
            "item/started",
            "item/agentMessage/delta",
        ]
    );
    let delta = notification_to_jsonrpc(&events[3]).unwrap().params.unwrap();
    assert_eq!(delta["delta"], "hel");
    assert_eq!(delta["itemId"], "msg_1");

    let events = process_anthropic(
        &mut normalizer,
        json!({
            "type": "assistant",
            "is_partial": true,
            "message": {
                "id": "msg_1",
                "content": [{"type": "text", "text": "hello"}]
            }
        }),
    );
    assert_eq!(events.len(), 1);
    let rpc = notification_to_jsonrpc(&events[0]).unwrap();
    assert_eq!(rpc.method, "item/agentMessage/delta");
    assert_eq!(rpc.params.unwrap()["delta"], "lo");
}

#[test]
fn final_text_emits_typed_item_completed() {
    let mut normalizer = normalizer();
    process_anthropic(
        &mut normalizer,
        json!({
            "type": "system",
            "subtype": "init",
            "session_id": "claude-session-1"
        }),
    );
    let events = process_anthropic(
        &mut normalizer,
        json!({
            "type": "assistant",
            "is_partial": false,
            "message": {
                "id": "msg_1",
                "content": [{"type": "text", "text": "final answer"}]
            }
        }),
    );
    let item_completed = events
        .iter()
        .find(|event| matches!(event, ServerNotification::ItemCompleted(_)))
        .expect("final text should complete an item");

    let rpc = notification_to_jsonrpc(item_completed).unwrap();
    assert_eq!(rpc.method, "item/completed");
    let params = rpc.params.unwrap();
    assert_eq!(params["threadId"], "claude-session-1");
    assert_eq!(params["item"]["type"], "agentMessage");
    assert_eq!(params["item"]["text"], "final answer");
}

#[test]
fn stop_reason_projects_agent_message_phase() {
    let mut normalizer = normalizer();
    let events = process_anthropic(
        &mut normalizer,
        json!({
            "type": "assistant",
            "is_partial": false,
            "message": {
                "id": "msg_1",
                "stop_reason": "tool_use",
                "content": [{"type": "text", "text": "Let me check."}]
            }
        }),
    );
    let started = notification_to_jsonrpc(&events[2]).unwrap().params.unwrap();
    assert_eq!(started["item"]["type"], "agentMessage");
    assert_eq!(started["item"]["phase"], "commentary");
    let completed = notification_to_jsonrpc(&events[4]).unwrap().params.unwrap();
    assert_eq!(completed["item"]["phase"], "commentary");

    let events = process_anthropic(
        &mut normalizer,
        json!({
            "type": "assistant",
            "is_partial": false,
            "message": {
                "id": "msg_2",
                "stop_reason": "end_turn",
                "content": [{"type": "text", "text": "DONE"}]
            }
        }),
    );
    let completed = events
        .iter()
        .find_map(|event| {
            let rpc = notification_to_jsonrpc(event).unwrap();
            (rpc.method == "item/completed").then(|| rpc.params.unwrap())
        })
        .expect("final text should complete an item");
    assert_eq!(completed["item"]["phase"], "final_answer");
    assert_eq!(completed["item"]["text"], "DONE");
}

#[test]
fn finish_turn_uses_codex_turn_completed_shape() {
    let mut normalizer = normalizer();
    process_anthropic(
        &mut normalizer,
        json!({
            "type": "assistant",
            "is_partial": false,
            "message": {
                "id": "msg_1",
                "content": [{"type": "text", "text": "done"}]
            }
        }),
    );
    let done = normalizer.finish_turn(None).unwrap().unwrap();
    let rpc = notification_to_jsonrpc(&done).unwrap();
    assert_eq!(rpc.method, "turn/completed");
    let params = rpc.params.unwrap();
    assert_eq!(params["turn"]["status"], "completed");
    assert_eq!(params["turn"]["items"][0]["type"], "agentMessage");
    assert_eq!(params["turn"]["items"][0]["text"], "done");
}

#[test]
fn non_bash_tool_use_and_result_share_one_dynamic_tool_item() {
    let mut normalizer = normalizer();
    let events = process_anthropic(
        &mut normalizer,
        json!({
            "type": "assistant",
            "message": {
                "id": "msg_1",
                "content": [{
                    "type": "tool_use",
                    "id": "toolu_1",
                    "name": "Read",
                    "input": {"file_path": "README.md"}
                }]
            }
        }),
    );

    let methods: Vec<String> = events
        .iter()
        .map(|notification| notification_to_jsonrpc(notification).unwrap().method)
        .collect();
    assert_eq!(
        methods,
        vec!["thread/started", "turn/started", "item/started"]
    );
    let started = notification_to_jsonrpc(&events[2]).unwrap().params.unwrap();
    assert_eq!(started["item"]["type"], "dynamicToolCall");
    assert_eq!(started["item"]["id"], "toolu_1");
    assert_eq!(started["item"]["tool"], "Read");
    assert_eq!(started["item"]["status"], "inProgress");

    let events = process_anthropic(
        &mut normalizer,
        json!({
            "type": "user",
            "message": {
                "content": [{
                    "type": "tool_result",
                    "tool_use_id": "toolu_1",
                    "content": "ok",
                    "is_error": false
                }]
            }
        }),
    );

    assert_eq!(events.len(), 1);
    let completed = notification_to_jsonrpc(&events[0]).unwrap();
    assert_eq!(completed.method, "item/completed");
    let params = completed.params.unwrap();
    assert_eq!(params["item"]["type"], "dynamicToolCall");
    assert_eq!(params["item"]["id"], "toolu_1");
    assert_eq!(params["item"]["tool"], "Read");
    assert_eq!(params["item"]["status"], "completed");
    assert_eq!(params["item"]["success"], true);
    assert_eq!(params["item"]["arguments"]["file_path"], "README.md");
    assert_eq!(params["item"]["contentItems"][0]["type"], "inputText");
    assert_eq!(params["item"]["contentItems"][0]["text"], "ok");
}

#[test]
fn bash_tool_use_projects_to_command_execution_item() {
    let mut normalizer = normalizer();
    let events = process_anthropic(
        &mut normalizer,
        json!({
            "type": "assistant",
            "message": {
                "id": "msg_1",
                "content": [{
                    "type": "tool_use",
                    "id": "toolu_1",
                    "name": "Bash",
                    "input": {"command": "printf ok"}
                }]
            }
        }),
    );

    let started = notification_to_jsonrpc(&events[2]).unwrap().params.unwrap();
    assert_eq!(started["item"]["type"], "commandExecution");
    assert_eq!(started["item"]["id"], "toolu_1");
    assert_eq!(started["item"]["command"], "printf ok");
    assert_eq!(started["item"]["source"], "agent");
    assert_eq!(started["item"]["status"], "inProgress");
    assert_eq!(started["item"]["commandActions"][0]["type"], "unknown");
    assert_eq!(started["item"]["commandActions"][0]["command"], "printf ok");

    let events = process_anthropic(
        &mut normalizer,
        json!({
            "type": "user",
            "message": {
                "content": [{
                    "type": "tool_result",
                    "tool_use_id": "toolu_1",
                    "content": "ok",
                    "is_error": false
                }]
            }
        }),
    );

    assert_eq!(events.len(), 1);
    let completed = notification_to_jsonrpc(&events[0]).unwrap();
    assert_eq!(completed.method, "item/completed");
    let params = completed.params.unwrap();
    assert_eq!(params["item"]["type"], "commandExecution");
    assert_eq!(params["item"]["id"], "toolu_1");
    assert_eq!(params["item"]["command"], "printf ok");
    assert_eq!(params["item"]["status"], "completed");
    assert_eq!(params["item"]["aggregatedOutput"], "ok");
    assert_eq!(params["item"]["exitCode"], 0);
}

#[test]
fn failed_bash_tool_use_preserves_exit_code() {
    let mut normalizer = normalizer();
    process_anthropic(
        &mut normalizer,
        json!({
            "type": "assistant",
            "message": {
                "id": "msg_1",
                "content": [{
                    "type": "tool_use",
                    "id": "toolu_1",
                    "name": "Bash",
                    "input": {"command": "sh -lc 'exit 7'"}
                }]
            }
        }),
    );

    let events = process_anthropic(
        &mut normalizer,
        json!({
            "type": "user",
            "message": {
                "content": [{
                    "type": "tool_result",
                    "tool_use_id": "toolu_1",
                    "content": "Exit code 7\nFAIL_STDOUTFAIL_STDERR",
                    "is_error": true
                }]
            }
        }),
    );

    let completed = notification_to_jsonrpc(&events[0]).unwrap();
    let params = completed.params.unwrap();
    assert_eq!(params["item"]["type"], "commandExecution");
    assert_eq!(params["item"]["status"], "failed");
    assert_eq!(params["item"]["aggregatedOutput"], "FAIL_STDOUTFAIL_STDERR");
    assert_eq!(params["item"]["exitCode"], 7);
}

#[test]
fn bash_tool_result_prefers_runtime_stdout_stderr() {
    let mut normalizer = normalizer();
    process_anthropic(
        &mut normalizer,
        json!({
            "type": "assistant",
            "message": {
                "id": "msg_1",
                "content": [{
                    "type": "tool_use",
                    "id": "toolu_1",
                    "name": "Bash",
                    "input": {"command": "printf 'alpha\\nbeta\\ngamma\\n'"}
                }]
            }
        }),
    );

    let events = process_anthropic(
        &mut normalizer,
        json!({
            "type": "user",
            "message": {
                "content": [{
                    "type": "tool_result",
                    "tool_use_id": "toolu_1",
                    "content": "alpha\nbeta\ngamma",
                    "is_error": false
                }]
            },
            "tool_use_result": {
                "stdout": "alpha\nbeta\ngamma\n",
                "stderr": "",
                "exit_code": 0
            }
        }),
    );

    let completed = notification_to_jsonrpc(&events[0]).unwrap();
    let params = completed.params.unwrap();
    assert_eq!(params["item"]["type"], "commandExecution");
    assert_eq!(params["item"]["status"], "completed");
    assert_eq!(params["item"]["aggregatedOutput"], "alpha\nbeta\ngamma\n");
    assert_eq!(params["item"]["exitCode"], 0);
}

#[test]
fn amp_shell_command_projects_to_command_execution_item() {
    let mut normalizer = normalizer();
    process_anthropic(
        &mut normalizer,
        json!({
            "type": "assistant",
            "message": {
                "id": "msg_1",
                "content": [{
                    "type": "tool_use",
                    "id": "TU-1",
                    "name": "shell_command",
                    "input": {
                        "command": "printf HARNESS_TOOL_OK",
                        "workdir": "/tmp",
                        "timeout_ms": 30000
                    }
                }]
            }
        }),
    );

    let events = process_anthropic(
        &mut normalizer,
        json!({
            "type": "user",
            "message": {
                "content": [{
                    "type": "tool_result",
                    "tool_use_id": "TU-1",
                    "content": "{\"output\":\"HARNESS_TOOL_OK\",\"exitCode\":0}",
                    "is_error": false
                }]
            }
        }),
    );

    let completed = notification_to_jsonrpc(&events[0]).unwrap();
    let params = completed.params.unwrap();
    assert_eq!(params["item"]["type"], "commandExecution");
    assert_eq!(params["item"]["command"], "printf HARNESS_TOOL_OK");
    assert_eq!(params["item"]["status"], "completed");
    assert_eq!(params["item"]["aggregatedOutput"], "HARNESS_TOOL_OK");
    assert_eq!(params["item"]["exitCode"], 0);
}

#[test]
fn amp_shell_command_nonzero_exit_code_is_failed_even_without_is_error() {
    let mut normalizer = normalizer();
    process_anthropic(
        &mut normalizer,
        json!({
            "type": "assistant",
            "message": {
                "id": "msg_1",
                "content": [{
                    "type": "tool_use",
                    "id": "TU-1",
                    "name": "shell_command",
                    "input": {"command": "sh -lc 'exit 7'"}
                }]
            }
        }),
    );

    let events = process_anthropic(
        &mut normalizer,
        json!({
            "type": "user",
            "message": {
                "content": [{
                    "type": "tool_result",
                    "tool_use_id": "TU-1",
                    "content": "{\"output\":\"FAIL_STDOUTFAIL_STDERR\",\"exitCode\":7}",
                    "is_error": false
                }]
            }
        }),
    );

    let completed = notification_to_jsonrpc(&events[0]).unwrap();
    let params = completed.params.unwrap();
    assert_eq!(params["item"]["type"], "commandExecution");
    assert_eq!(params["item"]["status"], "failed");
    assert_eq!(params["item"]["aggregatedOutput"], "FAIL_STDOUTFAIL_STDERR");
    assert_eq!(params["item"]["exitCode"], 7);
}

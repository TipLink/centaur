//! Exercise the real provider drivers using synthetic loopback SSE endpoints.
use super::*;
use std::sync::Arc;

const KEY: &str = "api:client:s:room";
type Captures = tokio::sync::mpsc::UnboundedReceiver<(String, Value)>;

fn captured(seen: &mut Captures) -> Vec<(String, Value)> {
    std::iter::from_fn(|| seen.try_recv().ok()).collect()
}

fn answer(text: &str) -> String {
    let usage = json!({"input_tokens":10,"input_tokens_details":{"cached_tokens":0},"output_tokens":4,
        "output_tokens_details":{"reasoning_tokens":0},"total_tokens":14});
    let response = |status: &str, output: Value| json!({"id":"resp_1","object":"response","model":"gpt-6.3-astra","status":status,"output":output,"usage":usage});
    let part = json!({"type":"output_text","text":text,"annotations":[]});
    let message = |status: &str, content: Value| json!({"type":"message","id":"msg_1","role":"assistant","phase":"final_answer","status":status,"content":content});
    [
        json!({"type":"response.created","response":response("in_progress",json!([]))}),
        json!({"type":"response.output_item.added","output_index":0,"item":message("in_progress",json!([]))}),
        json!({"type":"response.output_text.delta","item_id":"msg_1","output_index":0,"content_index":0,"delta":text}),
        json!({"type":"response.output_item.done","output_index":0,"item":message("completed",json!([part]))}),
        json!({"type":"response.completed","response":response("completed",json!([message("completed",json!([part]))]))}),
    ].into_iter().enumerate().map(|(i,mut event)|{
        event["sequence_number"]=json!(i);
        format!("event: {}\ndata: {event}\n\n",event["type"].as_str().unwrap())
    }).collect()
}

fn claude_answer(text: &str) -> String {
    [
        json!({"type":"message_start","message":{"id":"msg_1","type":"message","role":"assistant","model":"claude-opus-5-6","content":[],"stop_reason":null,"stop_sequence":null,"usage":{"input_tokens":1,"output_tokens":1}}}),
        json!({"type":"content_block_start","index":0,"content_block":{"type":"text","text":""}}),
        json!({"type":"content_block_delta","index":0,"delta":{"type":"text_delta","text":text}}),
        json!({"type":"content_block_stop","index":0}),
        json!({"type":"message_delta","delta":{"stop_reason":"end_turn","stop_sequence":null},"usage":{"output_tokens":1}}),
        json!({"type":"message_stop"}),
    ].into_iter().map(|e|format!("event: {}\ndata: {e}\n\n", e["type"].as_str().unwrap())).collect()
}

async fn providers(
    gate: Option<Arc<tokio::sync::Semaphore>>,
    failures: &'static [&'static str],
) -> (Brain, Captures) {
    let (captured, bodies) = tokio::sync::mpsc::unbounded_channel();
    let app = Router::new().fallback(move |uri: axum::http::Uri, Json(body): Json<Value>| {
        let gate = gate.clone();
        let captured = captured.clone();
        async move {
            let path = uri.path();
            let input = body.to_string();
            let judge = input.contains("Synthesize one answer");
            let checkpoint = input.contains("Choose one starting artifact");
            let revision = input.contains("Develop a better standalone solution");
            let followup = input.contains("Continue your own attempt");
            let public = input.contains("Trace the launch");
            let provider = if path.ends_with("messages") {"three"} else if path.contains("gemini-4-carbon") {"two"} else {"one"};
            let answer_text = if checkpoint {
                let pick = if failures.contains(&"invalid-pick") { 0 } else { 1 };
                let revised = input.contains("revision-");
                let continued = input.contains("followup-");
                let more = !failures.contains(&"stop-early") && !revised
                    && (!failures.contains(&"exploring") || !continued);
                let viable = !failures.contains(&"exploring");
                let stalled = !failures.contains(&"plateau") || continued;
                if failures.contains(&"malformed") || (failures.contains(&"bad-second") && revised) {
                    json!({"pick":pick,"more":true,"reason":"missing gate"}).to_string()
                } else {
                    json!({"pick":pick,"more":more,"viable":viable,"stalled":stalled,"reason":"It addresses support costs."}).to_string()
                }
            } else if judge { "One synthesis".into() }
            else if public {
                let role = if revision {"revision"} else if followup {"followup"} else {"proposal"};
                format!("{}\n{}\nRESULT\n{role}-{provider}",json!({"progress":"Checking demand."}),json!({"progress":"Found a gap."}))
            } else if revision { format!("revision-{provider}") }
            else if followup { format!("followup-{provider}") }
            else { format!("private-{provider}") };
            let _ = captured.send((path.into(),body));
            if failures.iter().any(|&model| if judge { model=="judge" } else if checkpoint { model=="selector" } else { path.contains(model) }) {
                return StatusCode::BAD_REQUEST.into_response();
            }
            if let Some(gate) = gate { gate.acquire().await.unwrap().forget(); }
            let stream = if path.ends_with("messages") { claude_answer(&answer_text) }
                else if path.contains("gemini-4-carbon") {
                    let chunk=json!({"candidates":[{"content":{"role":"model","parts":[{"text":answer_text}]},"finishReason":"STOP"}],"usageMetadata":{"promptTokenCount":12,"candidatesTokenCount":4,"totalTokenCount":16}});
                    format!("data: {chunk}\n\n")
                } else {answer(&answer_text)};
            ([("content-type","text/event-stream")],stream).into_response()
        }
    });
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let url = format!("http://{}/v1", listener.local_addr().unwrap());
    tokio::spawn(async move { axum::serve(listener, app).await });
    (brain_with(&url, "http://127.0.0.1:1", None).await, bodies)
}

async fn send(brain: &Brain, id: &str, command: Value) -> (u16, Value) {
    let request = json!({"client_id":"client","request_id":id,"command":command});
    let response = brain
        .client
        .post(format!("{}/v1/threads/{KEY}/dispatch", brain.url))
        .header(AUTHORIZATION, brain.auth_header(KEY))
        .json(&request)
        .send()
        .await
        .unwrap();
    (
        response.status().as_u16(),
        response.json().await.unwrap_or_default(),
    )
}

fn start(mode: &str) -> Value {
    json!({"op":"start","mode":mode,"speaker_id":"person","client_message_id":"msg","text":"Give a recommendation"})
}

#[test]
fn dispatch_without_a_writable_home() {
    // Isolate the environment from parallel tests. A regular file rejects
    // directory creation even when CI runs as root.
    let binary = std::env::current_exe().unwrap();
    let result = std::process::Command::new(&binary)
        .env("NANOCODE_HOME", &binary)
        .args([
            "--exact",
            "server::tests::dispatch::compare_and_swarm_use_a_fresh_persistent_judge",
        ])
        .output()
        .unwrap();
    let report = String::from_utf8_lossy(&result.stdout);
    assert!(
        result.status.success() && report.contains("1 passed"),
        "{report}"
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 3)]
async fn compare_and_swarm_use_a_fresh_persistent_judge() {
    for (mode, count) in [("compare", 4), ("swarm", 9)] {
        let (brain, mut seen) = providers(None, &[]).await;
        assert_eq!(
            send(&brain, "run", start(mode)).await,
            (200, json!({"op":"start","execution_id":"run","mode":mode}))
        );
        let stream = events(&brain, KEY, "run").await;
        let calls = captured(&mut seen);
        assert_eq!(calls.len(), count, "{mode}: {stream}");
        for agent in updates(&stream).filter(|a| a["state"] == "running") {
            assert!(agent["trace"].as_array().unwrap().len() <= 1);
        }
        let finished: Vec<_> = updates(&stream)
            .filter(|n| n["state"] == "completed")
            .collect();
        assert_eq!(finished.len(), count);
        for (i, node) in finished.iter().enumerate() {
            assert_eq!(node["canSteer"], false);
            let activity = &node["activity"];
            let started = &node["trace"][0];
            assert_eq!(started["kind"], "started");
            let sources = started["sources"].as_array().unwrap();
            assert_eq!(sources.len(), activity["inputs"].as_u64().unwrap() as usize);
            for id in sources {
                assert!(finished[..i].iter().any(|earlier| earlier["nodeId"] == *id));
            }
            assert_eq!(activity["calls"], 1, "{node}");
            assert_eq!(activity["drafting"], true);
            assert_eq!(activity["received"], 0);
            assert_eq!(
                activity["inputs"],
                match node["role"].as_str() {
                    Some("judge") if mode == "compare" => 3,
                    Some("judge") => 4,
                    Some("relay") => 1,
                    Some("selector") if node["nodeId"] == finished[3]["nodeId"] => 3,
                    Some("selector") => 4,
                    _ => 0,
                }
            );
            assert!(
                activity["updatedAtMs"].as_u64().unwrap()
                    >= activity["startedAtMs"].as_u64().unwrap()
            );
        }
        for (path, body) in &calls[..count - 1] {
            if path.ends_with("messages") {
                assert_eq!(body["model"], "claude-opus-5-6");
                assert_eq!(body["output_config"]["effort"], "medium");
            } else if path.contains("gemini-4-carbon") {
                assert_eq!(
                    body["generationConfig"]["thinkingConfig"]["thinkingLevel"],
                    if mode == "swarm" { "HIGH" } else { "MEDIUM" }
                );
            } else {
                assert_eq!(body["model"], ASTRA_MODEL);
                if body.to_string().contains("Choose one starting artifact") {
                    assert!(body.to_string().contains("<persistent_mode>"));
                } else {
                    assert_eq!(
                        body["reasoning"]["effort"],
                        if mode == "swarm" { "xhigh" } else { "medium" }
                    );
                }
            }
            assert!(body.to_string().contains("Give a recommendation"));
        }
        assert_eq!(
            calls
                .iter()
                .filter(|(_, body)| body
                    .to_string()
                    .contains("Develop a better standalone solution"))
                .count(),
            if mode == "swarm" { 3 } else { 0 }
        );
        let judge = &calls.last().unwrap().1;
        assert_eq!(judge["model"], ASTRA_MODEL);
        assert_eq!(
            nanocode::Thinking::from_request_value(judge["reasoning"]["effort"].as_str().unwrap())
                .unwrap(),
            nanocode::Thinking::Persistent
        );
        assert!(judge["input"].to_string().contains("<persistent_mode>"));
        let input = judge["input"].to_string();
        assert!(input.contains("Synthesize one answer"));
        for private in ["private-one", "private-two", "private-three"] {
            if mode == "compare" {
                assert_eq!(input.matches(private).count(), 1);
            }
            assert!(!stream.contains(private));
        }
        assert!(
            !input.contains("gemini-4-carbon")
                && !input.contains("claude-opus")
                && !input.contains("nodeId")
        );
        if mode == "swarm" {
            assert_eq!(input.matches("private-").count(), 1);
            assert_eq!(input.matches("revision-").count(), 3);
            assert!(!input.contains("It addresses support costs."));
        }
        assert!(stream.contains("One synthesis"));
        assert_eq!(
            stream.matches("event: session.execution_completed").count(),
            1
        );
        for (_, body) in &calls {
            assert!(body["tools"].as_array().is_none_or(|t| t.is_empty()));
            for tool in body["input"]
                .as_array()
                .into_iter()
                .flatten()
                .flat_map(|i| i["tools"].as_array().into_iter().flatten())
                .flat_map(|n| n["tools"].as_array().into_iter().flatten())
            {
                assert_eq!(tool["name"], "update_up_next");
            }
        }
    }
}

const ASTRA_MODEL: &str = "gpt-6.3-astra";

fn updates(stream: &str) -> impl Iterator<Item = Value> + '_ {
    stream
        .lines()
        .filter_map(|line| serde_json::from_str::<Value>(line.strip_prefix("data: ")?).ok())
        .filter_map(|v| v.pointer("/params/item/agent").cloned())
}

async fn active(brain: &Brain, n: usize) -> Vec<Value> {
    snapshot(brain, |nodes| {
        nodes.iter().filter(|node| node["canSteer"] == true).count() == n
    })
    .await
}

async fn snapshot(brain: &Brain, ready: impl Fn(&[Value]) -> bool) -> Vec<Value> {
    let mut response = brain
        .client
        .get(format!("{}/v1/threads/{KEY}/events", brain.url))
        .header(AUTHORIZATION, brain.auth_header(KEY))
        .send()
        .await
        .unwrap();
    let mut buf = String::new();
    tokio::time::timeout(Duration::from_secs(10), async {
        loop {
            let chunk = response.chunk().await.unwrap().unwrap();
            buf.push_str(std::str::from_utf8(&chunk).unwrap());
            let mut nodes = std::collections::BTreeMap::new();
            for node in updates(&buf) {
                nodes.insert(node["nodeId"].as_str().unwrap().to_owned(), node);
            }
            let nodes: Vec<_> = nodes.into_values().collect();
            if ready(&nodes) {
                return nodes;
            }
        }
    })
    .await
    .expect("live agent notifications")
}

fn direction(target: &str, id: &str, text: &str) -> Value {
    json!({"op":"steer","node_id":target,"speaker_id":"person","client_message_id":id,"execution_id":"run","text":text})
}

#[tokio::test(flavor = "multi_thread", worker_threads = 3)]
async fn steer_one_worker_per_provider_and_never_restart_a_finished_agent() {
    let gate = Arc::new(tokio::sync::Semaphore::new(0));
    let (brain, mut seen) = providers(Some(gate.clone()), &[]).await;
    assert_eq!(send(&brain, "run", start("swarm")).await.0, 200);
    let nodes = active(&brain, 3).await;
    assert_eq!(nodes.len(), 3);
    for (number, label) in ["Astra", "Carbon", "Opus"].iter().enumerate() {
        let worker = nodes.iter().find(|n| n["label"] == *label).unwrap();
        let target = worker["nodeId"].as_str().unwrap();
        let note = direction(
            target,
            &format!("note-{number}"),
            &format!("specific-{number}"),
        );
        let mut other = note.clone();
        other["speaker_id"] = json!("someone-else");
        assert_eq!(send(&brain, "run", other).await.0, 403);
        let mut stale = note.clone();
        stale["execution_id"] = json!("previous");
        assert_eq!(send(&brain, "run", stale).await.0, 409);
        let receipt = send(&brain, "run", note.clone()).await;
        assert_eq!(receipt.0, 200);
        assert_eq!(
            receipt.1["recipients"],
            json!([{"node_id":target,"status":"admitted"}]),
            "provider {label}"
        );
        assert_eq!(send(&brain, "run", note.clone()).await, receipt);
        let mut reused = note.clone();
        reused["text"] = json!("different");
        assert_eq!(send(&brain, "run", reused).await.0, 409);
    }
    let broadcast = send(
        &brain,
        "run",
        direction("all", "note-all", "global-direction"),
    )
    .await;
    assert_eq!(broadcast.0, 200);
    assert_eq!(
        broadcast.1["recipients"]
            .as_array()
            .unwrap()
            .iter()
            .filter(|r| r["status"] == "admitted")
            .count(),
        3
    );
    gate.add_permits(60);
    let stream = events(&brain, KEY, "run").await;
    assert!(stream.contains("One synthesis"));
    assert!(!stream.contains("specific-"));
    let initial: Vec<_> = updates(&stream)
        .filter(|n| n["state"] == "completed" && n["role"] == "candidate")
        .collect();
    assert_eq!(initial.len(), 3);
    for node in initial {
        assert_eq!(node["activity"]["received"], 2);
    }
    assert_eq!(
        send(&brain, "run", direction("all", "late", "late steer"))
            .await
            .0,
        409
    );
    assert_eq!(send(&brain, "run", start("swarm")).await.0, 200);
    assert_eq!(send(&brain, "run", start("compare")).await.0, 409);
    assert_eq!(stream, events(&brain, KEY, "run").await);
    let calls = captured(&mut seen);
    for (number, provider) in ["responses", "gemini-4-carbon", "messages"]
        .iter()
        .enumerate()
    {
        let marker = format!("specific-{number}");
        let addressed: Vec<_> = calls
            .iter()
            .filter(|(_, body)| body.to_string().contains(&marker))
            .collect();
        assert!(addressed.iter().any(|(path, body)| path.contains(provider)
            && body.to_string().contains("Propose an independent answer")));
        assert!(addressed.iter().all(|(path, body)| path.contains(provider)
            && body.to_string().contains("Propose an independent answer")));
    }
    assert!(
        calls
            .last()
            .unwrap()
            .1
            .to_string()
            .contains("global-direction")
    );
    assert_eq!(brain.submit(KEY, "next", None).await.0, 200);
    assert!(
        events(&brain, KEY, "next")
            .await
            .contains("event: session.execution_completed")
    );
    let followup = captured(&mut seen);
    assert_eq!(followup.len(), 1);
    let history = followup[0].1["input"].to_string();
    assert_eq!(history.matches("global-direction").count(), 1);
    assert!(!history.contains("specific-") && !history.contains("late steer"));
}

#[tokio::test(flavor = "multi_thread", worker_threads = 3)]
async fn relay_then_judge_take_direct_notes_while_inactive_recipients_stay_closed() {
    let gate = Arc::new(tokio::sync::Semaphore::new(0));
    let (brain, mut seen) = providers(Some(gate.clone()), &[]).await;
    assert_eq!(send(&brain, "run", start("swarm")).await.0, 200);
    let first = active(&brain, 3).await;
    let worker = first.iter().find(|n| n["role"] == "candidate").unwrap()["nodeId"]
        .as_str()
        .unwrap();
    let mut take = async |n| {
        for _ in 0..n {
            tokio::time::timeout(Duration::from_secs(10), seen.recv())
                .await
                .unwrap()
                .unwrap();
        }
    };
    take(3).await;
    gate.add_permits(3);
    take(1).await;
    let checkpoint = snapshot(&brain, |nodes| {
        nodes
            .iter()
            .any(|n| n["role"] == "selector" && n["canSteer"] == true)
    })
    .await;
    let selector = checkpoint.iter().find(|n| n["role"] == "selector").unwrap()["nodeId"]
        .as_str()
        .unwrap();
    let (code, received) = send(
        &brain,
        "run",
        direction(selector, "checkpoint-note", "prioritize support costs"),
    )
    .await;
    assert_eq!(code, 200);
    assert_eq!(received["recipients"][0]["status"], "admitted");
    gate.add_permits(2);
    take(4).await;
    let relays = snapshot(&brain, |nodes| {
        nodes
            .iter()
            .filter(|n| n["role"] == "relay" && n["canSteer"] == true)
            .count()
            == 3
    })
    .await;
    let relay = relays
        .iter()
        .find(|n| n["role"] == "relay" && n["label"] == "Carbon")
        .unwrap()["nodeId"]
        .as_str()
        .unwrap();
    let check = async |target: &str, id: &str, status: &str| {
        let (code, receipt) = send(&brain, "run", direction(target, id, "private direction")).await;
        assert_eq!(code, 200);
        assert_eq!(
            receipt["recipients"],
            json!([{"node_id":target,"status":status}])
        );
    };
    check(worker, "late-worker", "not_delivered").await;
    check(relay, "relay-note", "admitted").await;
    gate.add_permits(5);
    take(3).await;
    let last = snapshot(&brain, |nodes| {
        nodes
            .iter()
            .any(|n| n["role"] == "judge" && n["canSteer"] == true)
    })
    .await;
    let judge = last.iter().find(|n| n["role"] == "judge").unwrap()["nodeId"]
        .as_str()
        .unwrap();
    check(relay, "late-relay", "not_delivered").await;
    check(judge, "judge-note", "admitted").await;
    gate.add_permits(4);
    let stream = events(&brain, KEY, "run").await;
    assert!(!stream.contains("private direction"));
    let finished: Vec<_> = updates(&stream)
        .filter(|n| n["state"] == "completed")
        .collect();
    assert_eq!(finished.len(), 9);
    for node in finished {
        let recipient =
            node["nodeId"] == relay || node["nodeId"] == judge || node["nodeId"] == selector;
        assert_eq!(node["activity"]["received"], u32::from(recipient));
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 3)]
async fn stopping_closes_every_worker_and_never_launches_the_judge() {
    let gate = Arc::new(tokio::sync::Semaphore::new(0));
    let (brain, mut seen) = providers(Some(gate.clone()), &[]).await;
    assert_eq!(send(&brain, "run", start("swarm")).await.0, 200);
    let _ = active(&brain, 3).await;
    let interrupt = async |caller: &str| {
        brain
            .client
            .post(format!("{}/v1/threads/{KEY}/interrupt", brain.url))
            .header(AUTHORIZATION, brain.auth_header(KEY))
            .json(&json!({"api_client_id":caller}))
            .send()
            .await
            .unwrap()
            .status()
    };
    assert_eq!(interrupt("foreign").await, 403);
    assert_eq!(interrupt("client").await, 200);
    gate.add_permits(60);
    let stream = events(&brain, KEY, "run").await;
    assert_eq!(stream.matches("\"state\":\"cancelled\"").count(), 3);
    assert!(stream.contains("event: session.execution_cancelled"));
    assert!(!stream.contains("One synthesis"));
    assert!(captured(&mut seen).len() <= 3);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 3)]
async fn stop_preserves_finished_and_failed_workers_in_both_modes() {
    for mode in ["compare", "swarm"] {
        let gate = Arc::new(tokio::sync::Semaphore::new(1));
        let (brain, mut seen) = providers(Some(gate.clone()), &["messages"]).await;
        assert_eq!(send(&brain, "run", start(mode)).await.0, 200);
        // One worker failed, one has a private answer and one remains live.
        let nodes = snapshot(&brain, |nodes| {
            nodes.len() == 3
                && nodes.iter().any(|node| node["state"] == "completed")
                && nodes.iter().any(|node| node["state"] == "failed")
        })
        .await;
        assert_eq!(nodes.iter().filter(|n| n["canSteer"] == true).count(), 1);
        let stop = brain
            .client
            .post(format!("{}/v1/threads/{KEY}/interrupt", brain.url))
            .header(AUTHORIZATION, brain.auth_header(KEY))
            .json(&json!({"api_client_id":"client","execution_id":"run"}))
            .send()
            .await
            .unwrap();
        assert_eq!(stop.status(), 200);
        gate.add_permits(1);
        let stream = events(&brain, KEY, "run").await;
        let terminal: Vec<_> = updates(&stream)
            .filter(|n| n["state"] != "running")
            .collect();
        assert_eq!(terminal.len(), 3);
        for node in nodes {
            let expected = match node["state"].as_str().unwrap() {
                "running" => "cancelled",
                state => state,
            };
            assert!(terminal.iter().any(|n| {
                n["nodeId"] == node["nodeId"] && n["state"] == expected && n["canSteer"] == false
            }));
        }
        assert_eq!(
            stream.matches("event: session.execution_cancelled").count(),
            1
        );
        assert!(!stream.contains("private-"));
        assert!(!stream.contains("One synthesis"));
        assert!(captured(&mut seen).len() <= 3);
    }
}

/// Send a direction and a stop after the last agent finished, and return what
/// the stop was told.
async fn late_stop(body: Value) -> (u16, Value) {
    let (brain, _seen) = providers(None, &[]).await;
    let run = "exe_late_direction";
    assert_eq!(send(&brain, run, start("compare")).await.0, 200);
    tokio::time::timeout(
        Duration::from_secs(30),
        crate::worker::LAST_AGENT_FINISHED.notified(),
    )
    .await
    .unwrap();
    let mut command = direction("all", "late", "late direction");
    command["execution_id"] = json!(run);
    let stop = async {
        let response = brain
            .client
            .post(format!("{}/v1/threads/{KEY}/interrupt", brain.url))
            .header(AUTHORIZATION, brain.auth_header(KEY))
            .json(&body)
            .send()
            .await
            .unwrap();
        let status = response.status().as_u16();
        (status, response.json::<Value>().await.unwrap())
    };
    let ((direction, _), stop) = tokio::time::timeout(Duration::from_secs(30), async {
        tokio::join!(send(&brain, run, command), stop)
    })
    .await
    .unwrap();
    assert_eq!(direction, 409);
    let stream = events(&brain, KEY, run).await;
    assert!(stream.contains("One synthesis"));
    assert!(stream.contains("event: session.execution_completed"));
    stop
}

#[tokio::test(flavor = "multi_thread", worker_threads = 3)]
async fn a_direction_or_stop_after_the_last_agent_finished_is_a_conflict() {
    let (status, _) = late_stop(json!({"api_client_id":"client"})).await;
    assert_eq!(status, 409);
    // A stop that names the run learns instead that it stopped nothing.
    let named = json!({"api_client_id":"client","execution_id":"exe_late_direction"});
    let nothing = json!({"interrupted":false,"request_id":null});
    assert_eq!(late_stop(named).await, (200, nothing));
}

#[tokio::test(flavor = "multi_thread", worker_threads = 3)]
async fn partial_and_failed_dispatches_never_fabricate_a_judgment() {
    for (mode, broken, expected, count) in [
        (
            "compare",
            &["messages"] as &[_],
            "Combined 2 of 3 proposals",
            4,
        ),
        (
            "swarm",
            &["gemini-4-carbon"],
            "Received 2 of 3 attempts in this round",
            8,
        ),
        (
            "compare",
            &["messages", "gemini-4-carbon"],
            "This answer was not judged",
            3,
        ),
        (
            "compare",
            &["messages", "gemini-4-carbon", "responses"],
            "event: session.execution_failed",
            3,
        ),
        (
            "swarm",
            &["invalid-pick"],
            "Comparing the available proposals directly",
            5,
        ),
        (
            "swarm",
            &["selector"],
            "Comparing the available proposals directly",
            5,
        ),
        (
            "swarm",
            &["malformed"],
            "Comparing the available proposals directly",
            5,
        ),
        (
            "swarm",
            &["bad-second"],
            "Comparing the available proposals directly",
            9,
        ),
        ("compare", &["judge"], "event: session.execution_failed", 4),
        // A single private fallback draft cannot be used as the reply.
        (
            "compare",
            &["messages", "gemini-4-carbon"],
            "event: session.execution_failed",
            3,
        ),
    ] {
        let (brain, mut seen) = providers(None, broken).await;
        let mut request = start(mode);
        if expected == "This answer was not judged" {
            request["text"] = json!("Trace the launch");
        }
        assert_eq!(send(&brain, "run", request).await.0, 200);
        let stream = events(&brain, KEY, "run").await;
        assert!(stream.contains(expected), "{broken:?} {stream}");
        assert_eq!(captured(&mut seen).len(), count, "{broken:?}");
        if expected.starts_with("event:") {
            assert!(
                !stream.contains("private-")
                    && !stream.contains("event: session.execution_completed")
            );
        }
    }
}

/// A team run has no root turn to join, so an ordinary message queues.
#[tokio::test(flavor = "multi_thread", worker_threads = 3)]
async fn a_message_during_a_team_run_is_not_submitted() {
    let gate = Arc::new(tokio::sync::Semaphore::new(0));
    let (brain, mut seen) = providers(Some(gate.clone()), &[]).await;
    assert_eq!(send(&brain, "run", start("compare")).await.0, 200);
    tokio::time::timeout(Duration::from_secs(10), seen.recv())
        .await
        .unwrap()
        .unwrap();
    // The run holds nobody's access, so a linked person hears the same reason.
    for (id, metadata) in [
        ("note", json!({"api_client_id":"client"})),
        (
            "linked",
            json!({"api_client_id":"client","account_approver":{"principal":"prn_grace"}}),
        ),
    ] {
        let message = json!({
            "request_id":id,"steer":true,"metadata":metadata,
            "input_line":{"type":"user","message":{"content":[{"type":"text","text":"Avoid launch week"}]}}
        });
        let (status, body) = brain.submit_body(KEY, message).await;
        assert_eq!(status, 409, "{body}");
        assert_eq!(body["error"], "no running turn to steer");
    }
    gate.add_permits(32);
    assert!(events(&brain, KEY, "run").await.contains("One synthesis"));
    let sent = captured(&mut seen);
    assert!(
        sent.iter()
            .all(|(_, body)| !body.to_string().contains("Avoid launch week"))
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 3)]
async fn dispatch_and_auto_share_only_visible_history_and_keep_the_ordinary_model() {
    let gate = Arc::new(tokio::sync::Semaphore::new(0));
    let (brain, mut seen) = providers(Some(gate.clone()), &[]).await;
    let first = brain
        .submit_body(
            KEY,
            json!({
                "request_id":"before","metadata":{"api_client_id":"client"},
                "input_line":{"type":"user","model":"terra","reasoning":"high",
                    "message":{"content":[{"type":"text","text":"Earlier question"}]}}
            }),
        )
        .await;
    assert_eq!(first.0, 200);
    tokio::time::timeout(Duration::from_secs(10), seen.recv())
        .await
        .unwrap()
        .unwrap();
    for (id, text) in [("a", "Avoid launch week"), ("b", "Prefer October")] {
        let (status, body) = brain
            .submit_body(
                KEY,
                json!({
                    "request_id":id,"steer":true,"metadata":{"api_client_id":"client"},
                    "input_line":{"type":"user","message":{"content":[{"type":"text","text":text}]}}
                }),
            )
            .await;
        assert_eq!(status, 200, "{body}");
        assert_eq!(body["steered"], true);
    }
    gate.add_permits(32);
    assert!(
        events(&brain, KEY, "before")
            .await
            .contains("event: session.execution_completed")
    );
    captured(&mut seen);
    for id in ["first", "second"] {
        let mut command = start("compare");
        command["client_message_id"] = json!(id);
        assert_eq!(send(&brain, id, command).await.0, 200);
        assert!(events(&brain, KEY, id).await.contains("One synthesis"));
        let calls = captured(&mut seen);
        assert_eq!(calls.len(), 4);
        for (_, body) in calls {
            let text = body.to_string();
            assert_eq!(text.matches("Avoid launch week").count(), 1);
            assert_eq!(text.matches("Prefer October").count(), 1);
            assert!(
                text.find("Earlier question").unwrap() < text.find("Avoid launch week").unwrap()
            );
            assert!(text.find("Avoid launch week").unwrap() < text.find("Prefer October").unwrap());
            assert_eq!(
                text.matches("One synthesis").count(),
                usize::from(id == "second")
            );
        }
    }
    let after = brain.submit(KEY, "after", None).await;
    assert_eq!(after.0, 200);
    assert_eq!(after.1["model"], first.1["model"]);
    assert_eq!(after.1["reasoning"], "high");
    assert!(
        events(&brain, KEY, "after")
            .await
            .contains("event: session.execution_completed")
    );
    let calls = captured(&mut seen);
    assert_eq!(calls.len(), 1);
    let text = calls[0].1["input"].to_string();
    assert!(text.contains("Earlier question"));
    assert_eq!(text.matches("Avoid launch week").count(), 1);
    assert_eq!(text.matches("Prefer October").count(), 1);
    assert_eq!(text.matches("One synthesis").count(), 2);
    assert!(
        !text.contains("private-two")
            && !text.contains("private-three")
            && !text.contains("Synthesize one answer")
    );
}

// Reuse the Postgres cutover fixture and its real role, restart and fake providers.
pub(super) async fn before_restart(brain: &Brain) -> String {
    assert_eq!(send(brain, "compare", start("compare")).await.0, 200);
    let stream = events(brain, KEY, "compare").await;
    assert!(stream.contains("Deep Astra reply.") && stream.contains("Astra Persistent"));
    assert!(!stream.contains("Quick Gemini reply.") && !stream.contains("Quick Claude reply."));
    stream
}

pub(super) async fn after_restart(brain: &Brain, original: &str) {
    assert_eq!(events(brain, KEY, "compare").await, original);
    assert_eq!(send(brain, "compare", start("compare")).await.0, 200);
    assert_eq!(brain.submit(KEY, "after", None).await.0, 200);
    assert!(
        events(brain, KEY, "after")
            .await
            .contains("Quick Claude reply.")
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 3)]
async fn relay_passes_only_the_selected_artifact_and_keeps_a_public_trace() {
    let (brain, mut seen) = providers(None, &[]).await;
    let mut command = start("swarm");
    command["text"] = json!("Trace the launch");
    assert_eq!(send(&brain, "run", command).await.0, 200);
    let stream = events(&brain, KEY, "run").await;
    let completed: Vec<_> = updates(&stream)
        .filter(|n| n["state"] == "completed")
        .collect();
    assert_eq!(completed.len(), 9);
    let selector = completed.iter().find(|n| n["role"] == "selector").unwrap();
    let chosen = selector["trace"].as_array().unwrap().last().unwrap();
    assert_eq!(chosen["kind"], "selected");
    assert_eq!(chosen["action"], "reset");
    assert_eq!(chosen["text"], "It addresses support costs.");
    let winner = completed
        .iter()
        .find(|n| n["nodeId"] == chosen["source"])
        .unwrap();
    let artifact = winner["trace"].as_array().unwrap().last().unwrap()["text"]
        .as_str()
        .unwrap();
    let mut proposals = vec![];
    for n in completed
        .iter()
        .filter(|n| n["role"] != "selector" && n["role"] != "judge")
    {
        let trace = n["trace"].as_array().unwrap();
        let reports: Vec<_> = trace
            .iter()
            .filter(|e| e["kind"] == "update")
            .map(|e| e["text"].as_str().unwrap())
            .collect();
        assert_eq!(reports, ["Checking demand.", "Found a gap."], "{n}");
        assert!(
            trace
                .windows(2)
                .all(|w| w[0]["atMs"].as_u64() <= w[1]["atMs"].as_u64())
        );
        if n["role"] == "relay" {
            let started = trace.iter().find(|e| e["kind"] == "started").unwrap();
            assert_eq!(started["sources"], json!([winner["nodeId"]]));
        } else {
            proposals.push(trace.last().unwrap()["text"].as_str().unwrap());
        }
    }
    let calls = captured(&mut seen);
    assert_eq!(calls.len(), 9);
    for (_, body) in &calls[4..7] {
        let prompt = body.to_string();
        for &proposal in &proposals {
            assert_eq!(
                prompt.matches(proposal).count(),
                usize::from(proposal == artifact),
                "{prompt}"
            );
        }
        for hidden in [
            "Checking demand.",
            "Found a gap.",
            "It addresses support costs.",
            "Propose an independent answer",
            "Develop the strongest",
            "nodeId",
        ] {
            assert!(!prompt.contains(hidden), "{prompt}");
        }
    }
    assert_eq!(stream, events(&brain, KEY, "run").await);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 3)]
async fn an_adequate_first_round_stops_before_any_relay() {
    let (brain, mut seen) = providers(None, &["stop-early"]).await;
    assert_eq!(send(&brain, "run", start("swarm")).await.0, 200);
    let stream = events(&brain, KEY, "run").await;
    let roles: Vec<_> = updates(&stream)
        .filter(|n| n["state"] == "completed")
        .map(|n| n["role"].clone())
        .collect();
    assert_eq!(
        roles,
        ["candidate", "candidate", "candidate", "selector", "judge"]
    );
    let calls = captured(&mut seen);
    assert_eq!(calls.len(), 5);
    assert!(stream.contains("One synthesis"));
    assert!(
        calls[3]
            .1
            .to_string()
            .contains("Choose one starting artifact")
    );
    assert!(calls[4].1.to_string().contains("Synthesize one answer"));
}

#[tokio::test(flavor = "multi_thread", worker_threads = 3)]
async fn productive_workers_keep_their_own_context_then_a_plateau_resets_with_only_the_best() {
    let (brain, mut seen) = providers(None, &["plateau"]).await;
    assert_eq!(send(&brain, "run", start("swarm")).await.0, 200);
    let stream = events(&brain, KEY, "run").await;
    let calls = captured(&mut seen);
    assert_eq!(calls.len(), 11, "{stream}");
    let finished: Vec<_> = updates(&stream)
        .filter(|n| n["state"] == "completed")
        .collect();
    assert_eq!(finished.len(), 11);
    assert_eq!(finished[3]["role"], "selector");
    assert_eq!(finished[7]["role"], "selector");
    assert_eq!(finished[10]["role"], "judge");
    assert_eq!(
        finished[3]["trace"].as_array().unwrap().last().unwrap()["action"],
        "continue"
    );
    assert_eq!(
        finished[7]["trace"].as_array().unwrap().last().unwrap()["action"],
        "reset"
    );
    for n in &finished[4..7] {
        assert_eq!(n["role"], "continuation");
        assert_eq!(n["trace"][0]["sources"], json!([n["parentId"]]));
        assert_eq!(n["activity"]["inputs"], 0);
        assert!(
            finished[..3]
                .iter()
                .any(|first| first["nodeId"] == n["parentId"] && first["label"] == n["label"])
        );
    }
    for (path, body) in &calls[4..7] {
        let prompt = body.to_string();
        let owner = if path.ends_with("messages") {
            "three"
        } else if path.contains("gemini-4-carbon") {
            "two"
        } else {
            "one"
        };
        assert!(prompt.contains("Continue your own attempt"));
        assert!(
            prompt.contains(&format!("private-{owner}")),
            "{path}: {prompt}"
        );
        assert_eq!(prompt.matches("private-").count(), 1, "{path}");
    }
    let vote = calls[7].1.to_string();
    assert_eq!(vote.matches("private-").count(), 1);
    assert_eq!(vote.matches("followup-").count(), 3);
    assert!(vote.contains(r#"\"incumbent\":"#));
    for relay in &finished[8..10] {
        assert_eq!(relay["role"], "relay");
        assert!(finished[..3].iter().any(|first| {
            first["nodeId"] == relay["parentId"] && first["label"] == relay["label"]
        }));
        assert_eq!(
            relay["trace"][0]["sources"],
            json!([finished[7]["trace"].as_array().unwrap().last().unwrap()["source"]])
        );
    }
    for (path, body) in &calls[8..10] {
        let prompt = body.to_string();
        assert!(prompt.contains("Develop a better standalone solution"));
        assert_eq!(
            prompt.matches("private-").count() + prompt.matches("followup-").count(),
            1,
            "{path}"
        );
        assert!(!prompt.contains("Continue your own attempt"));
        assert!(!prompt.contains("It addresses support costs."));
    }
    let judge = calls[10].1.to_string();
    assert_eq!(
        judge.matches("private-").count() + judge.matches("followup-").count(),
        1
    );
    assert_eq!(judge.matches("revision-").count(), 2);
    assert!(judge.contains("Synthesize one answer"));
    assert_eq!(
        stream.matches("event: session.execution_completed").count(),
        1
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 3)]
async fn early_exploration_keeps_context_and_only_new_broadcasts_enter_the_followup() {
    let gate = Arc::new(tokio::sync::Semaphore::new(0));
    let (brain, mut seen) = providers(Some(gate.clone()), &["exploring"]).await;
    assert_eq!(send(&brain, "run", start("swarm")).await.0, 200);
    let _ = active(&brain, 3).await;
    let all = direction("all", "first", "focus-on-maintenance");
    assert_eq!(send(&brain, "run", all).await.0, 200);
    // Each worker processes its original pass and then its active-turn steer.
    gate.add_permits(6);
    let _ = snapshot(&brain, |nodes| {
        nodes
            .iter()
            .any(|n| n["role"] == "selector" && n["canSteer"] == true)
    })
    .await;
    assert_eq!(
        send(
            &brain,
            "run",
            direction("all", "second", "include-training")
        )
        .await
        .0,
        200
    );
    gate.add_permits(20);
    let stream = events(&brain, KEY, "run").await;
    let finished: Vec<_> = updates(&stream)
        .filter(|n| n["state"] == "completed")
        .collect();
    assert_eq!(finished.len(), 9, "{stream}");
    for node in &finished[4..7] {
        assert_eq!(node["role"], "continuation");
        assert_eq!(node["trace"][0]["sources"], json!([node["parentId"]]));
    }
    let captured = captured(&mut seen);
    let followups: Vec<_> = captured
        .iter()
        .map(|(_, body)| body.to_string())
        .filter(|body| body.contains("Continue your own attempt"))
        .collect();
    assert_eq!(followups.len(), 3);
    for body in followups {
        assert_eq!(body.matches("focus-on-maintenance").count(), 1);
        assert_eq!(body.matches("include-training").count(), 1);
    }
    assert!(stream.contains("One synthesis"));
}

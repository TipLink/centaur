use super::*;
use centaur_telemetry::public_trace::PublicTracer;
use opentelemetry_sdk::trace::{InMemorySpanExporter, SdkTracerProvider};
use sqlx::postgres::PgPoolOptions;

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn only_authorized_owner_fenced_turns_reach_the_exporter() {
    let Some(store) = test_store().await else {
        return;
    };
    let _serial = TEST_LOCK.lock().await;
    let console = PgPoolOptions::new()
        .max_connections(1)
        .connect(&std::env::var("SESSION_RUNTIME_TEST_DATABASE_URL").unwrap())
        .await
        .unwrap();
    // A private Console fixture on a separate connection from the real session store.
    sqlx::raw_sql(r#"
        CREATE TEMP TABLE principals(id int, foreign_id text, kind text, slack_channel_id text, slack_team_id text, slack_user_id text, console_user_id int, name text);
        CREATE TEMP TABLE principal_roles(principal_id int, role_id int);
        CREATE TEMP TABLE roles(id int, foreign_id text, name text);
        CREATE TEMP TABLE slack_bot_channels(channel_id text,team_id text,active bool, private bool, archived bool, name text);
        INSERT INTO principals VALUES
          (1,'slack-channel-c111','slack_channel','C111','T11',NULL,NULL),
          (2,'slack-channel-c222','slack_channel','C222','T11',NULL,NULL),
          (3,'slack-channel-c333','slack_channel','C333','T11',NULL,NULL),
          (4,'sandbox-test-general','unknown',NULL,NULL,NULL,NULL),
          (5,'test-misconfigured','workflow',NULL,NULL,NULL,NULL),
          (6,'console-test','console_user',NULL,NULL,NULL,22),
          (7,'test-dm','slack_dm',NULL,'T11','U11',NULL);
        INSERT INTO principals VALUES
          (8,'slack-channel-c555','slack_channel','C555','T11',NULL,NULL,'Slack Channel #compliance'),
          (9,'slack-channel-c666','slack_channel','C666','T11',NULL,NULL,'Slack Channel');
        INSERT INTO roles VALUES (1,'compliance','Compliance'), (2,'general','General'), (3,'infra','Infra');
        INSERT INTO principal_roles VALUES (2,1), (8,2), (8,3), (9,2), (9,3);
        INSERT INTO slack_bot_channels VALUES ('C111','T11',true,false,false),('C222','T11',true,false,false),('C333','T11',true,true,false);
        INSERT INTO slack_bot_channels VALUES ('C555','T11',true,false,false,'general'), ('C666','T11',true,false,false,'compliance');
    "#).execute(&console).await.unwrap();
    let exporter = InMemorySpanExporter::default();
    let provider = SdkTracerProvider::builder()
        .with_simple_exporter(exporter.clone())
        .build();
    let mut traces = public_trace::PublicTraces::new(PublicTracer::new(provider), console.clone());
    traces.channels = ["C111", "C222", "C333", "C555", "C666"]
        .map(str::to_owned)
        .into();
    traces.api_principals = [
        "sandbox-test-general",
        "slack-channel-c111",
        "console-test",
        "test-misconfigured",
        "test-dm",
    ]
    .map(str::to_owned)
    .into();
    let backend = Arc::new(MockBackend::new(SandboxStatus::Running, Vec::new()));
    let mut runtime = runtime_with(&store, backend.clone());
    runtime.public_traces = Some(Arc::new(traces));
    let cases = [
        ("slack:T11:C111:1770000000.000001", 1, true),
        ("api:trace-test", 4, true),
        ("slack:C222:1770000000.000002", 2, false), // Compliance role, even on the configured list
        ("slack:C555:1770000000.000011", 8, false), // Compliance principal name only
        ("slack:C666:1770000000.000012", 9, false), // Compliance catalog name only
        ("slack:C333:1770000000.000003", 3, false), // private C-prefixed channel
        ("slack:D111:1770000000.000004", 7, false),
        ("slack:G111:1770000000.000005", 1, false),
        ("slack:C444:1770000000.000006", 1, false),
        ("slack:C111:1770000000.000007", 2, false), // forged destination
        ("slack:T22:C111:1770000000.000008", 1, false),
        ("slack:C111:1770000000.000009:extra", 1, false),
        ("api:promoted-during-turn", 4, false),
        ("api:revoked-during-turn", 4, false),
        ("api:channel", 1, false),
        ("api:workflow", 5, false),
        ("api:console", 6, false),
        ("api:dm", 7, false),
        ("slack:C111:1770000000.000010", 1, false), // stale terminal in an otherwise eligible execution
    ];
    for (index, (key, pid, allowed)) in cases.into_iter().enumerate() {
        let key = ThreadKey::parse(key).unwrap();
        let sandbox = format!("sbx-trace-{index}");
        store
            .create_or_get_session(
                &key,
                &HarnessType::Codex,
                None,
                json!({}),
                Default::default(),
            )
            .await
            .unwrap();
        store.update_sandbox_id(&key, Some(&sandbox)).await.unwrap();
        store
            .bind_iron_control_principal(&key, &centaur_console_db::oid("prn", pid))
            .await
            .unwrap();
        sqlx::query("UPDATE sessions SET metadata = $1 WHERE thread_key = $2")
            .bind(json!({"channel_id":"C111","principal":"sandbox-test-general","public":true}))
            .bind(key.as_str())
            .execute(store.pool())
            .await
            .unwrap();
        let (io, mut stdout, _stdin) = mock_io();
        backend.push_io(io).await;
        if key.as_str() == "api:promoted-during-turn" {
            sqlx::query("INSERT INTO principal_roles VALUES (4,1)")
                .execute(&console)
                .await
                .unwrap();
        }
        let id = runtime.execute_session(&key, ExecuteSessionInput {
            idempotency_key: None,
            metadata: Some(json!({"public_trace_principal":"sandbox-test-general","slack_channel_id":"C111"})),
            input_lines: vec![json!({"type":"user","text":"initial question"}).to_string()],
            idle_timeout_ms: None, max_duration_ms: None,
        }).await.unwrap().execution_id;
        if key.as_str() == "api:promoted-during-turn" {
            sqlx::query("DELETE FROM principal_roles WHERE principal_id=4")
                .execute(&console)
                .await
                .unwrap();
        } else if key.as_str() == "api:revoked-during-turn" {
            sqlx::query("INSERT INTO principal_roles VALUES (4,1)")
                .execute(&console)
                .await
                .unwrap();
        }
        let before = exporter.get_finished_spans().unwrap().len();
        let turn = format!("turn-{index}");
        let input = json!({"type":"userMessage","id":"q","content":[{"type":"text","text":"initial question"}]});
        let steer = json!({"type":"userMessage","id":"steer","content":[{"type":"text","text":"follow-up steer"}]});
        let tool = json!({"type":"commandExecution","id":"t","command":"x".repeat(9000),"aggregatedOutput":"界".repeat(7000),"status":"completed","durationMs":123});
        let answer = json!({"type":"agentMessage","id":"a","text":format!("assistant answer {}","界".repeat(24000))});
        let mut lines = vec![
            json!({"method":"item/completed","params":{"turnId":"old-turn","item":{"id":"old","type":"agentMessage","text":"stale secret"}}}),
        ];
        let items = [input, steer, tool, answer];
        for item in &items {
            lines.push(json!({"method":"item/completed","params":{"turnId":turn,"item":item}}));
        }
        let stamp = if index == cases.len() - 1 {
            "old-execution"
        } else {
            &id
        };
        lines.push(json!({"method":"turn/completed","params":{"turn":{"id":turn,"status":"completed","items":items},"centaurCompletion":{"executionId":stamp,"model":"test-model","usage":{"input_tokens":17},"estimatedCostUsd":0.001}}}));
        for line in lines {
            stdout
                .write_all(format!("{line}\n").as_bytes())
                .await
                .unwrap();
        }
        drop(stdout);
        wait_for_event(&store, &key, "session.stdout_eof").await;
        runtime.flush_public_traces().await;
        let spans = exporter.get_finished_spans().unwrap();
        assert_eq!(spans.len() - before, if allowed { 3 } else { 0 }, "{key}");
        if allowed {
            let spans = &spans[before..];
            let root = spans
                .iter()
                .find(|s| s.name == "centaur.api_rs.public_execution")
                .unwrap();
            let chat = spans.iter().find(|s| s.name == "chat").unwrap();
            let tool = spans.iter().find(|s| s.name == "execute_tool").unwrap();
            assert_eq!(chat.parent_span_id, root.span_context.span_id());
            assert_eq!(tool.parent_span_id, chat.span_context.span_id());
            let attr = |s: &opentelemetry_sdk::trace::SpanData, k: &str| {
                s.attributes
                    .iter()
                    .find(|kv| kv.key.as_str() == k)
                    .unwrap()
                    .value
                    .to_string()
            };
            for span in [root, chat, tool] {
                assert_eq!(attr(span, "centaur.execution_id"), id);
                assert_eq!(attr(span, "centaur.thread_key"), key.as_str());
            }
            assert_eq!(attr(chat, "centaur.turn_status"), "completed");
            assert_eq!(attr(chat, "gen_ai.request.model"), "test-model");
            assert_eq!(attr(chat, "gen_ai.usage.input_tokens"), "17");
            assert_eq!(attr(chat, "gen_ai.usage.cost"), "0.001");
            let input = attr(chat, "gen_ai.input.messages");
            assert!(input.contains("initial question") && input.contains("follow-up steer"));
            let output = attr(chat, "gen_ai.output.messages");
            assert!(
                output.len() <= 60 * 1024
                    && output.contains("assistant answer")
                    && !output.contains("stale secret")
            );
            assert!(serde_json::from_str::<Value>(&output).is_ok());
            assert_eq!(attr(tool, "tool.command").len(), 8192);
            assert_eq!(attr(tool, "tool.output").len(), 16383);
            assert_eq!(
                tool.end_time.duration_since(tool.start_time).unwrap(),
                Duration::from_millis(123)
            );
        }
    }
    reset_test_store(&store).await;
}

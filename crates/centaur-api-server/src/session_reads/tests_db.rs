use super::*;
use centaur_session_sqlx::{PgSessionStore, TextSearchBackend};

#[tokio::test]
async fn summary_rows_match_before_and_after_optimization() {
    let Ok(url) = std::env::var("SESSION_RUNTIME_TEST_DATABASE_URL")
        .or_else(|_| std::env::var("SESSION_SQLX_TEST_DATABASE_URL"))
    else {
        return;
    };
    let store = PgSessionStore::connect(&url).await.unwrap();
    store
        .run_migrations(TextSearchBackend::Postgres)
        .await
        .unwrap();
    let mut tx = store.pool().begin().await.unwrap();
    // Keep the Brain fixture local to this connection. Other tests create
    // and drop the nanocode schema in the same database.
    sqlx::raw_sql(r#"
        CREATE TEMP TABLE thread_sessions(thread_key text PRIMARY KEY,session_id text UNIQUE);
        CREATE TEMP TABLE log_chunks(scope text,seq bigint,last bigint,body text);
        CREATE TEMP TABLE log_turns(scope text,request_id text,status text,metadata text,
            result text,first_seq bigint,last_seq bigint,tail text,tail_last bigint,tail_first bigint);
        INSERT INTO sessions(thread_key,harness_type,status,iron_control_principal,metadata) VALUES
          ('slack:T1:C1:1.1','nanocode','idle','channel','{"slack_user_id":"U1"}'),
          ('slack:T1:C1:1.2','claudecode','idle','channel','{}'),
          ('slack:T1:C1:1.3','nanocode','idle','channel','{}'),
          ('slack:T1:C2:1.4','codex','idle','channel','{"slack_user_id":"U1"}'),
          ('api:parity:mine','nanocode','idle','native','{"principal_id":"reader","requester_principal_foreign_id":"reader"}'),
          ('api:parity:other','codex','idle','foreign','{"principal_id":"reader"}');
        INSERT INTO thread_sessions VALUES
          ('slack:T1:C1:1.1','live'),('slack:T1:C1:1.3','empty'),('api:parity:mine','mine');
        INSERT INTO log_turns VALUES
          ('live','a','completed','{}','{"ok":{"message":"answer"}}',1,2,'[2,2000000000000,"a",{}]',2,1),
          ('live','b','running','{"caller":{"ApiClient":"parity"},"public_input":{"payload":{"client_user_message_id":"post-1","slack_user_id":"U1"}}}',NULL,3,NULL,NULL,NULL,NULL),
          ('live','c','queued','{"public_input":{"payload":{"slack_user_id":"U2"}}}',NULL,4,NULL,
           '[4,2000000000001,"c",{}]',4,4),
          ('empty','q','queued','{"principal_id":"waiting","public_input":{"payload":{"source":"absurd_workflow"}}}',
           NULL,1,NULL,NULL,NULL,NULL),
          ('mine','e','completed','{}',NULL,3,4,NULL,NULL,NULL),
          ('mine','d','completed','{"public_input":{"payload":{"text":"ask"}}}','{"ok":{"message":"answer"}}',
           1,2,'[2,2000000000010,"d",{}]',2,2);
        INSERT INTO log_chunks VALUES ('live',3,3,'[3,2000000000000,"b",{"type":"session.user_input.requested"}]');
        INSERT INTO session_messages(message_id,thread_key,role,parts,metadata) VALUES
          ('parity1','slack:T1:C1:1.1','user','[{"type":"text","text":"ask"}]','{"api_client_id":"parity","slack_user_id":"U1"}'),
          ('parity2','slack:T1:C1:1.1','assistant','[{"type":"text","text":"answer"}]','{}'),
          ('parity3','slack:T1:C1:1.2','user','[{"type":"text","text":"ask <@U1>"}]','{"slack_user_id":"U2"}');
        INSERT INTO session_executions(execution_id,thread_key,status)
            VALUES ('parity-old','slack:T1:C1:1.2','completed');
        INSERT INTO session_events(thread_key,execution_id,event_type,payload,created_at)
            VALUES ('slack:T1:C1:1.2','parity-old','session.execution_completed','{"result_text":"answer"}',now()+interval '1 second');
    "#).execute(&mut *tx).await.unwrap();

    sqlx::query(
        "UPDATE session_messages SET client_message_id='post-1' WHERE message_id='parity1'",
    )
    .execute(&mut *tx)
    .await
    .unwrap();
    let transcript = with_brain!(
        true,
        "page AS (SELECT thread_key,harness_type,updated_at FROM sessions WHERE thread_key=$1),",
        include_str!("public_messages.sql"),
        include_str!("transcript.sql")
    );
    let messages = sqlx::query(sqlx::AssertSqlSafe(
        transcript.replace("nanocode.", "pg_temp."),
    ))
    .bind("slack:T1:C1:1.1")
    .bind(Option::<String>::None)
    .bind(100_i64)
    .fetch_all(&mut *tx)
    .await
    .unwrap();
    assert!(messages.iter().any(|m| m.get::<&str, _>("id") == "parity1"
        && m.get::<Option<&str>, _>("client_message_id") == Some("post-1")));
    // Compare ordered, complete database rows before any API conversion.
    let current = with_brain!(
        true,
        include_str!("summaries.sql"),
        include_str!("public_messages.sql"),
        include_str!("page.sql")
    );
    for (view, limit, expected) in [("all_active", 50, 3), ("my", 50, 3), ("my", 1, 1)] {
        let mut results = Vec::new();
        for (legacy, sql) in [(true, include_str!("summaries_0096.sql")), (false, current)] {
            // Compare every preexisting field. The active input is new.
            let extra = if legacy {
                "NULL::text AS active_client_message_id,"
            } else {
                ""
            };
            let sql = format!(
                "SELECT r.*, {extra} to_jsonb(r) - 'active_client_message_id' AS full_row FROM ({}) r",
                sql.replace("nanocode.", "pg_temp.")
            );
            let rows = sqlx::query(sqlx::AssertSqlSafe(sql))
                .bind(json!({"channel":{"channel":{"team_id":"T1","channel_id":"C1"}}}))
                .bind("api:parity:")
                .bind(None::<String>)
                .bind(view)
                .bind("T1")
                .bind("U1")
                .bind(vec!["reader"])
                .bind("reader@example.org")
                .bind(168_i32)
                .bind(None::<OffsetDateTime>)
                .bind(None::<String>)
                .bind(i64::from(limit))
                .bind(vec!["native"])
                .fetch_all(&mut *tx)
                .await
                .unwrap();
            assert_eq!(rows.len(), expected);
            let complete = rows
                .iter()
                .map(|r| r.get::<Value, _>("full_row"))
                .collect::<Vec<_>>();
            for row in rows {
                let wire = summary(row).unwrap();
                let own = !legacy && wire["active_execution_id"] == "b";
                assert_eq!(
                    wire["active_client_message_id"],
                    if own { json!("post-1") } else { Value::Null }
                );
                assert_eq!(
                    wire["active_turn_is_workflow"],
                    wire["active_execution_id"] == "q",
                    "only the job has a workflow origin"
                );
            }
            results.push(complete);
        }
        assert_eq!(results[0], results[1], "{view} limit {limit}");
        let rows = &results[1];
        let find = |key: &str| rows.iter().find(|r| r["thread_key"] == key).unwrap();
        if limit > 1 {
            let live = find("slack:T1:C1:1.1");
            assert_eq!(live["active_execution_id"], "b");
            assert_eq!(live["active_turn_owner"]["slack_user_id"], "U1");
            assert_eq!(live["status"], "waiting_input");
            assert_eq!(live["last_event_id"], 4 * 64 + 63);
            assert_eq!(find("slack:T1:C1:1.2")["preview"], "answer");
            if view == "all_active" {
                let queued = find("slack:T1:C1:1.3");
                assert_eq!(queued["message_count"], 0);
                assert_eq!(queued["status"], "queued");
                assert_eq!(queued["last_event_id"], 63);
            } else {
                assert_eq!(find("api:parity:mine")["message_count"], 2);
            }
        }
    }
    // Only the exact private app continuation can have a question whose
    // opening words look like a Slack header. The actor and input must match.
    sqlx::raw_sql(r#"
        INSERT INTO sessions(thread_key,harness_type,status,iron_control_principal,metadata)
            VALUES ('api:parity:p:owner','nanocode','idle','native','{}');
        INSERT INTO thread_sessions VALUES ('api:parity:p:owner','owner');
        INSERT INTO log_turns(scope,request_id,status,first_seq,metadata)
        SELECT scope,id,'completed',seq,jsonb_build_object(
          'caller',jsonb_build_object('ApiClient',client),'speaker',speaker,
          'account_approver',jsonb_build_object('principal','prn_test','input','choice_1'),
          'public_input',jsonb_build_object('payload',jsonb_build_object(
            'source',source,'client_user_message_id',input,'text',words)))::text
        FROM (VALUES
            ('owner','real',1,'parity','prn_test','choice_1','api','Slack requester identity question'),
            ('owner','other',2,'other','prn_test','choice_1','api','Slack requester identity wrong client'),
            ('owner','invalid',3,'parity','prn_other','choice_1','api','# Requester Context wrong user'),
            ('owner','slack',4,'parity','prn_test','choice_1','slackbotv2','# Requester Context Slack'),
            ('owner','other-input',5,'parity','prn_test','choice_2','api','# Requester Context wrong input'),
            ('live','public',6,'parity','prn_test','choice_1','api','# Requester Context room')
        ) AS input(scope,id,seq,client,speaker,input,source,words);
    "#).execute(&mut *tx).await.unwrap();
    for (key, expected) in [
        ("api:parity:p:owner", vec!["brain-input:real"]),
        ("slack:T1:C1:1.1", vec![]),
    ] {
        let messages = sqlx::query(sqlx::AssertSqlSafe(
            transcript.replace("nanocode.", "pg_temp."),
        ))
        .bind(key)
        .bind(Option::<String>::None)
        .bind(100_i64)
        .fetch_all(&mut *tx)
        .await
        .unwrap();
        let projected = messages
            .iter()
            .map(|r| r.get::<&str, _>("id"))
            .filter(|id| id.starts_with("brain-input:"))
            .collect::<Vec<_>>();
        assert_eq!(projected, expected);
    }
    tx.rollback().await.unwrap();
}

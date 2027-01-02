mod api_clients;
mod api_jwt;
mod auth;
pub mod client;
mod console;
mod console_session;
#[cfg(test)]
mod delegation_tests;
mod error;
mod hands;
mod mcp;
mod routes;
mod scheduled_tasks;
mod session_admission;
mod session_reads;
mod slack_external_teams;
mod slack_proxy;
mod tool_discovery;
pub mod types;
mod user_assertion;

pub use auth::{ApiAuthConfig, ApiAuthConfigError};
pub use centaur_session_runtime::{SandboxRuntime, SessionRuntime};
pub use console::validate_boolean_settings;
pub use console_session::{ConsoleSessionConfig, ConsoleSessionConfigError};
pub use error::ApiError;
pub use hands::HandsRuntime;
pub use mcp::mcp_enabled;
pub use routes::{
    AppState, build_router_with_app_state, build_router_with_runtime,
    build_router_with_session_and_workflow_runtime, build_router_with_session_runtime,
};
pub use scheduled_tasks::spawn_scheduled_task_scheduler;
pub use session_admission::SessionAdmission;
pub use slack_external_teams::partition_slack_external_team_ids;
pub use slack_proxy::spawn_slack_channel_catalog_refresh;
pub use tool_discovery::{
    DiscoveredToolProxyFragment, ToolDiscoveryConfig, ToolDiscoveryError,
    discover_persona_registry, discover_tool_proxy_fragment,
};
pub use user_assertion::UserAssertions;

#[doc(hidden)]
pub fn warm_slack_public_channel_cache() {
    slack_proxy::warm_slack_public_channel_cache();
}

#[cfg(test)]
mod tests {
    use std::sync::{
        Arc,
        atomic::{AtomicU64, Ordering},
    };

    use async_trait::async_trait;
    use axum::{
        body::{Body, to_bytes},
        http::{Method, Request, StatusCode, header},
    };
    use centaur_sandbox_core::{
        ObservedSandbox, SandboxBackend, SandboxError, SandboxHandle, SandboxId, SandboxIo,
        SandboxResult, SandboxSpec, SandboxStatus,
    };
    use centaur_session_runtime::{SandboxRuntime, SessionPrincipalRegistrar};
    use centaur_session_sqlx::PgSessionStore;
    use jsonwebtoken::{Algorithm, EncodingKey, Header, encode};
    use serde_json::{Value, json};
    use sqlx::PgPool;
    use tower::ServiceExt;

    use super::{
        ApiAuthConfig, AppState, build_router_with_app_state,
        build_router_with_runtime as build_router_with_iron_control,
    };

    fn test_auth() -> ApiAuthConfig {
        ApiAuthConfig::testing("test-secret").with_test_admin(ADMIN_KEY)
    }

    fn test_auth_with_slack() -> ApiAuthConfig {
        ApiAuthConfig::testing_with_slack_ingress("test-slackbot-key", "test-secret")
            .with_test_admin(ADMIN_KEY)
    }

    /// The static admin key (`CENTAUR_APIRS_ADMIN_API_KEY`) the test configs carry.
    const ADMIN_KEY: &str = "test-admin-key";

    fn admin_token() -> String {
        ADMIN_KEY.to_owned()
    }

    fn principal_token(subject: &str) -> String {
        encode(
            &Header::new(Algorithm::HS256),
            &json!({
                "iss": "centaur-console",
                "sub": subject,
                "aud": "centaur-api",
                "iat": 1_700_000_000i64,
                "exp": 4_102_444_800i64,
                "capabilities": {
                    "sessions_read": false,
                    "workflows_read": false,
                    "workflows_write": false
                },
                "slack": {
                    "upload_channels": [],
                    "download_channels": [],
                    "history_channels": []
                }
            }),
            &EncodingKey::from_secret(b"test-secret").unwrap(),
        )
        .unwrap()
    }

    #[derive(Clone, Copy)]
    pub(super) struct TestSessionPrincipalRegistrar;

    #[async_trait]
    impl SessionPrincipalRegistrar for TestSessionPrincipalRegistrar {
        async fn register_session(
            &self,
            _thread_key: &str,
            _metadata: Option<&Value>,
            _create_if_missing: bool,
        ) -> Result<centaur_iron_control::Principal, centaur_iron_control::IronControlError>
        {
            Ok(test_principal("prn_test"))
        }

        async fn register_requester(
            &self,
            _thread_key: &str,
            _metadata: Option<&Value>,
            _create_if_missing: bool,
        ) -> Result<Option<centaur_iron_control::Principal>, centaur_iron_control::IronControlError>
        {
            Ok(None)
        }

        async fn get_principal(
            &self,
            principal: &str,
        ) -> Result<centaur_iron_control::Principal, centaur_iron_control::IronControlError>
        {
            Ok(test_principal(principal))
        }
    }

    fn test_principal(id: &str) -> centaur_iron_control::Principal {
        centaur_iron_control::Principal {
            kind: "slack_channel".to_owned(),
            slack_user_id: None,
            slack_team_id: None,
            console_user_id: None,
            id: id.to_owned(),
            foreign_id: Some("test".to_owned()),
            name: "Test".to_owned(),
            labels: Default::default(),
            sandbox_observability_enabled: true,
        }
    }

    fn build_router_with_runtime(
        store: PgSessionStore,
        sandbox_runtime: SandboxRuntime,
    ) -> axum::Router {
        build_router_with_iron_control(
            store,
            sandbox_runtime,
            TestSessionPrincipalRegistrar,
            test_auth(),
        )
    }

    async fn test_session(
        name: &str,
        harness: centaur_session_core::HarnessType,
    ) -> Option<(PgSessionStore, centaur_session_core::ThreadKey)> {
        let Ok(url) = std::env::var("SESSION_RUNTIME_TEST_DATABASE_URL")
            .or_else(|_| std::env::var("SESSION_SQLX_TEST_DATABASE_URL"))
        else {
            return None;
        };
        let store = PgSessionStore::connect(&url).await.unwrap();
        store
            .run_migrations(centaur_session_sqlx::TextSearchBackend::Postgres)
            .await
            .unwrap();
        let key =
            centaur_session_core::ThreadKey::parse(format!("test:{name}-{}", uuid::Uuid::new_v4()))
                .unwrap();
        store
            .create_or_get_session(&key, &harness, None, json!({}), Default::default())
            .await
            .unwrap();
        Some((store, key))
    }

    async fn signed_test_brain() -> (
        centaur_session_runtime::BrainClient,
        tokio::task::JoinHandle<()>,
    ) {
        use axum::{
            Json,
            middleware::{self, Next},
            routing::{get, post},
        };
        use centaur_codemode_protocol::token::{
            TurnTokenSigner, TurnTokenVerifier, bearer, testing::pair,
        };
        use futures_util::{StreamExt, stream};
        let (pem, public) = pair();
        let verifier = Arc::new(TurnTokenVerifier::from_pem(public.as_bytes()).unwrap());
        let brain = axum::Router::new()
            .route("/v1/threads/{key}", get(|| async { Json(json!({})) }))
            .route(
                "/v1/threads/{key}/user-input",
                get(|| async { Json(json!({"requests":[]})) }),
            )
            .route(
                "/v1/threads/{key}/turns",
                post(|| async {
                    Json(json!({"request_id":"test","status":"running","created":true}))
                }),
            )
            .route(
                "/v1/threads/{key}/interrupt",
                post(|Json(body): Json<Value>| async move {
                    if body["api_client_id"].as_str().is_none() || body["reason"] == "foreign" {
                        return (StatusCode::FORBIDDEN, Json(json!({})));
                    }
                    (StatusCode::OK, Json(json!({"interrupted":true})))
                }),
            )
            .route(
                "/v1/threads/{key}/events",
                get(|| async {
                    let frame = Ok::<_, std::io::Error>("data: ready\n\n");
                    Body::from_stream(stream::iter([frame]).chain(stream::pending()))
                }),
            )
            .route_layer(middleware::from_fn(
                move |axum::extract::Path(expected): axum::extract::Path<String>,
                      req: Request<Body>,
                      next: Next| {
                    verifier
                        .verify_brain_request(
                            bearer(req.headers()[header::AUTHORIZATION].to_str().unwrap()).unwrap(),
                            &expected,
                        )
                        .unwrap();
                    async move { next.run(req).await }
                },
            ));
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let url = format!("http://{}", listener.local_addr().unwrap());
        let server = tokio::spawn(async move { axum::serve(listener, brain).await.unwrap() });
        let brain = centaur_session_runtime::BrainClient::new(
            url,
            Arc::new(TurnTokenSigner::from_pem(pem.as_bytes()).unwrap()),
        )
        .unwrap();
        (brain, server)
    }

    async fn discovery_channels(pool: &PgPool, db: &PgPool, admin: i64) -> (i64, Vec<String>) {
        let user: i64 = sqlx::query_scalar(
            "INSERT INTO users(email,status,created_at,updated_at)
                 VALUES ('reader@example.org','active',now(),now()) RETURNING id",
        )
        .fetch_one(pool)
        .await
        .unwrap();
        sqlx::query(
            "INSERT INTO user_identities(user_id,provider,team_id,subject,created_at,updated_at)
                 VALUES ($1,'slack','T12345678','U12345678',now(),now())",
        )
        .bind(user)
        .execute(pool)
        .await
        .unwrap();
        let mut keys = vec![];
        for n in 1..=4 {
            let cid = format!("C00{n}");
            let key = if n == 1 {
                format!("slack:{cid}:1.2")
            } else {
                format!("slack:T12345678:{cid}:1.2")
            };
            let pid: i64 = sqlx::query_scalar(
                "INSERT INTO principals(kind,foreign_id,slack_team_id,slack_channel_id,
                                        created_by_id,created_at,updated_at)
                 VALUES ('slack_channel','slack-channel-t12345678-'||lower($1),'T12345678',$1,$2,now(),now()) RETURNING id",
            )
            .bind(&cid)
            .bind(admin)
            .fetch_one(pool)
            .await
            .unwrap();
            sqlx::query(
                "INSERT INTO slack_bot_channels(team_id,channel_id,name,bot_user_id,private,active,
                     archived,is_member,ext_shared,created_at,updated_at,last_seen_at)
                 VALUES ('T12345678',$1,'demo','UBOT',false,true,false,true,false,now(),now(),now())",
            )
            .bind(&cid)
            .execute(pool)
            .await
            .unwrap();
            let who = json!({"slack_team_id":"T12345678","slack_user_id":"U12345678","slack_display_name":"Reader","slack_user_email":"PRIVATE"});
            let other = json!({"slack_team_id":"T12345678","slack_user_id":"U99999999"});
            sqlx::query("INSERT INTO sessions(thread_key,harness_type,status,metadata,iron_control_principal)
                 VALUES ($1,'codex','idle',$2,$3)",
            )
            .bind(&key)
            .bind(if n == 1 { &who } else { &other })
            .bind(centaur_console_db::oid("prn", pid))
            .execute(db)
            .await
            .unwrap();
            sqlx::query(
                "INSERT INTO session_messages(message_id,thread_key,role,parts,metadata)
                 VALUES ($1,$1,'user',$2,$3)",
            )
            .bind(&key)
            .bind(json!([
                {"type":"text","text":if n==3 {"Slack requester identity PRIVATE"} else {"# Requester Context\n\nPRIVATE <@U12345678>"}},
                {"type":"text","text":if n == 3 { "hello <@U12345678>" } else { "hello" }},
                {"type":"tool_result","text":"PRIVATE"}
            ]))
            .bind(if n == 2 { &who } else { &other })
            .execute(db)
            .await
            .unwrap();
            keys.push(key);
        }
        (user, keys)
    }

    #[tokio::test]
    async fn api_client_slack_channel_access_requires_existing_session() {
        use centaur_console_db::areas::admin::{
            ChannelPolicy, create_api_client, set_api_client_disabled, update_api_client,
        };
        use centaur_iron_control::{IronControlClient, SessionRegistrar};
        use centaur_session_core::ThreadKey;
        use centaur_session_runtime::SessionRuntime;
        use futures_util::StreamExt;
        use sha2::{Digest, Sha256};

        let Some((store, _)) =
            test_session("api-client", centaur_session_core::HarnessType::Nanocode).await
        else {
            return;
        };
        let Ok(url) = std::env::var("CONSOLE_DB_TEST_DATABASE_URL") else {
            return;
        };
        // Count only this fixture's channels even when the permission tests run concurrently.
        let pool = crate::delegation_tests::private_console(&url, &uuid::Uuid::new_v4()).await;
        let admin = centaur_console_db::system_user_id(&pool).await.unwrap();
        let registrar = SessionRegistrar::new(IronControlClient::new(pool.clone()));
        let key = ThreadKey::parse("slack:T123:C_GENERAL:1700000000.000100").unwrap();
        let channel: i64 = sqlx::query_scalar(
            "INSERT INTO principals (kind, foreign_id, slack_team_id, slack_channel_id, created_by_id, created_at, updated_at)
             VALUES ('slack_channel', 'slack-channel-t123-c-general', 'T123', 'C_GENERAL', $1, now(), now())
             ON CONFLICT (foreign_id) DO UPDATE SET updated_at = now() RETURNING id",
        )
        .bind(admin)
        .fetch_one(&pool)
        .await
        .unwrap();
        let channel = centaur_console_db::oid("prn", channel);
        sqlx::query("INSERT INTO slack_bot_channels (team_id, channel_id, name, bot_user_id, private, active, archived, created_at, updated_at, last_seen_at,is_member,ext_shared)
                     VALUES ('T123','C_GENERAL','general','U1',false,true,false,now(),now(),now(),true,false)
                     ON CONFLICT (team_id,channel_id) DO UPDATE SET private=false, active=true, is_member=true, ext_shared=false, last_seen_at=now()")
            .execute(&pool).await.unwrap();
        let service: i64 = sqlx::query_scalar(
            "INSERT INTO principals (kind, foreign_id, created_by_id, created_at, updated_at)
             VALUES ('workflow', $1, $2, now(), now()) RETURNING id",
        )
        .bind(uuid::Uuid::new_v4().to_string())
        .bind(admin)
        .fetch_one(&pool)
        .await
        .unwrap();
        let secret = uuid::Uuid::new_v4().to_string();
        let prefixes = ["slack:T123:C_GENERAL:".to_owned()];
        let id = create_api_client(
            &pool,
            "test",
            &["sessions:read".into(), "sessions:write".into()],
            ChannelPolicy {
                prefixes: Some(&prefixes),
                ..Default::default()
            },
            admin,
            &hex::encode(Sha256::digest(&secret)),
            Some(service),
        )
        .await
        .unwrap();
        let client = centaur_console_db::oid("acl", id);
        let service = centaur_console_db::oid("prn", service);
        let (brain, server) = signed_test_brain().await;
        let runtime = SessionRuntime::new(
            store.clone(),
            SandboxRuntime::backend(Arc::new(TestBackend::default()), SandboxSpec::new("test")),
            registrar,
        )
        .with_brain(Some(Arc::new(brain)));
        let app = build_router_with_app_state(
            AppState::ready_with_pool(
                runtime,
                None,
                Some(store.pool().clone()),
                test_auth_with_slack(),
            )
            .with_console_db(pool.clone()),
        );
        let token = async |scope: &str| {
            let form = format!(
                "grant_type=client_credentials&client_id={client}&client_secret={secret}&scope={scope}"
            );
            let request = Request::post("/oauth/token")
                .header(header::CONTENT_TYPE, "application/x-www-form-urlencoded")
                .body(Body::from(form))
                .unwrap();
            let response = app.clone().oneshot(request).await.unwrap();
            let body: Value =
                serde_json::from_slice(&to_bytes(response.into_body(), usize::MAX).await.unwrap())
                    .unwrap();
            body["access_token"].as_str().unwrap().to_owned()
        };
        let read = token("sessions:read").await;
        let write = token("sessions:write").await;
        let call = async |token: &str,
                          key: &str,
                          suffix: &str,
                          data: Option<&Value>,
                          expected: StatusCode| {
            let method = if data.is_some() {
                Method::POST
            } else {
                Method::GET
            };
            let request = Request::builder()
                .method(method)
                .uri(format!("/api/session/{key}{suffix}"))
                .header(header::CONTENT_TYPE, "application/json")
                .header(header::AUTHORIZATION, format!("Bearer {token}"))
                .body(Body::from(data.map(Value::to_string).unwrap_or_default()))
                .unwrap();
            let response = app.clone().oneshot(request).await.unwrap();
            assert_eq!(response.status(), expected, "{key}{suffix}");
            response
        };
        let forbidden = StatusCode::FORBIDDEN;
        let ok = StatusCode::OK;
        let slack = key.as_str();
        // Only ingress may establish a Slack session, even under an allowed prefix.
        let create = json!({"harness_type":"nanocode"});
        call(&write, slack, "", Some(&create), StatusCode::NOT_FOUND).await;
        call(&read, slack, "", None, StatusCode::NOT_FOUND).await;
        call("test-slackbot-key", slack, "", Some(&create), ok).await;

        let override_owner = json!({"principal":service});
        call(&write, slack, "", Some(&override_owner), forbidden).await;
        let native = format!("api:{client}:test");
        call(&write, &native, "", Some(&override_owner), ok).await;
        let restart = json!({"harness_type":"nanocode","on_harness_conflict":"restart"});
        call(&write, slack, "", Some(&restart), forbidden).await;
        call(
            &write,
            slack,
            "",
            Some(&json!({"harness_type":"codex"})),
            forbidden,
        )
        .await;
        call(
            &write,
            slack,
            "",
            Some(&json!({"default_harness_type":"codex"})),
            ok,
        )
        .await;
        // The omitted selection already used Brain. An explicit repeat must
        // preserve the session, including when an old client asks to restart.
        let repeated = call(&write, &native, "", Some(&restart), ok).await;
        let body = to_bytes(repeated.into_body(), usize::MAX).await.unwrap();
        let repeated: Value = serde_json::from_slice(&body).unwrap();
        assert_eq!(repeated["harness_type"], "nanocode");
        assert_eq!(repeated["harness_switched"], false);

        let message = json!({"messages":[{
            "role":"user", "parts":[{"type":"text","text":"hello"}],
            "metadata":{"slack_user_id":"U1"}
        }]});
        for thread in [slack, native.as_str()] {
            for role in ["assistant", "system", "tool"] {
                let mixed = json!({"messages":[message["messages"][0], {"role":role,"parts":[]} ]});
                call(&write, thread, "/messages", Some(&mixed), forbidden).await;
            }
        }
        assert!(store.list_messages(&key).await.unwrap().is_empty());
        call(&write, &native, "/messages", Some(&message), ok).await;
        let line = json!({"type":"user","message":{"content":"hello"}});
        for (suffix, data) in [
            ("", Some(json!({"harness_type":"nanocode"}))),
            ("", None),
            ("/events", None),
            ("/transcript", None),
            ("/messages", Some(message)),
            ("/execute", Some(json!({"input_lines":[line.to_string()]}))),
            ("/interrupt", Some(json!({}))),
        ] {
            let (allowed, denied) = if data.is_some() {
                (&write, &read)
            } else {
                (&read, &write)
            };
            for thread in [
                "slack:T123:C_COMPLIANCE:1700000000.000100",
                "slack:T123:D_DM:1700000000.000100",
                "slack:T123:C_GENERAL:1:2",
                "slack:T123:C_GENERAL2:1.2",
                "api:acl_other:test",
            ] {
                call(allowed, thread, suffix, data.as_ref(), forbidden).await;
            }
            call(denied, slack, suffix, data.as_ref(), forbidden).await;
            call(allowed, slack, suffix, data.as_ref(), ok).await;
        }
        call(
            &write,
            slack,
            "/interrupt",
            Some(&json!({"reason":"foreign"})),
            forbidden,
        )
        .await;
        let stored = store.get_session(&key).await.unwrap();
        assert_eq!(stored.iron_control_principal.as_ref(), Some(&channel));
        let messages = store.list_messages(&key).await.unwrap();
        let metadata = &messages.last().unwrap().metadata;
        assert_eq!(metadata["api_client_id"], client);
        assert_eq!(metadata["client_metadata"]["slack_user_id"], "U1");
        assert!(metadata.get("slack_user_id").is_none());
        call(&read, slack, "/user-input", None, forbidden).await;
        call(&write, slack, "", Some(&override_owner), forbidden).await;

        let list = async |auth: &str, query: &str, expected: StatusCode| {
            let request = Request::get(format!("/api/sessions?{query}"))
                .header(header::AUTHORIZATION, format!("Bearer {auth}"))
                .body(Body::empty())
                .unwrap();
            let response = app.clone().oneshot(request).await.unwrap();
            assert_eq!(response.status(), expected, "{query}");
            let body = to_bytes(response.into_body(), usize::MAX).await.unwrap();
            serde_json::from_slice::<Value>(&body).unwrap_or_default()
        };
        let all = "view=all_active";
        list(&write, all, forbidden).await;
        for query in [
            "",
            "view=bad",
            "view=my",
            "view=my&user_email=x",
            "view=all_active&limit=101",
            "view=all_active&cursor=bad",
            "view=all_active&active_within_hours=0",
            "view=all_active&active_within_hours=721",
        ] {
            list(&read, query, StatusCode::BAD_REQUEST).await;
        }
        assert_eq!(list(&read, all, ok).await["eligible_channel_count"], 1);
        let db = store.pool();
        let (user, keys) = discovery_channels(&pool, db, admin).await;
        let my = "view=my&user_email=Reader%40example.org";
        assert_eq!(list(&read, my, ok).await["sessions"], json!([]));
        let short = "slack:C002:1700000000.000123";
        sqlx::query(
            "INSERT INTO sessions(thread_key,harness_type,status,iron_control_principal)
            SELECT $1,'claudecode','idle',iron_control_principal FROM sessions WHERE thread_key=$2",
        )
        .bind(short)
        .bind(&keys[1])
        .execute(db)
        .await
        .unwrap();
        sqlx::query("UPDATE principals SET foreign_id='slack-channel-c002' WHERE foreign_id='slack-channel-t12345678-c002'")
            .execute(&pool).await.unwrap();
        let scoped = ["slack:T12345678:C002:".to_owned()];
        sqlx::query("UPDATE api_clients SET allowed_thread_prefixes=$1 WHERE id=$2")
            .bind(&scoped)
            .bind(id)
            .execute(&pool)
            .await
            .unwrap();
        for k in [short, keys[1].as_str()] {
            call(&read, k, "", None, ok).await;
            call(&read, k, "/transcript", None, ok).await;
        }
        assert_eq!(
            list(&read, all, ok).await["sessions"]
                .as_array()
                .unwrap()
                .len(),
            2
        );
        // An active Console reader without an identity can use the bot's
        // workspace lookup. Both endpoints expose the same verified IDs.
        sqlx::query(
            "INSERT INTO users(email,status,created_at,updated_at)
                    VALUES ('lookup@example.org','active',now(),now())",
        )
        .execute(&pool)
        .await
        .unwrap();
        let picture = "https://avatars.slack-edge.com/2026-01-01/1_abc_192.png";
        let looked_up = Arc::new(std::sync::Mutex::new(Vec::<String>::new()));
        let lookups = looked_up.clone();
        let lookup = axum::Router::new()
            .route(
                "/users.lookupByEmail",
                axum::routing::post(|| async {
                    axum::Json(
                        json!({"ok":true,"user":{"id":"U12345678","team_id":"T12345678",
                "deleted":false,"is_bot":false,"is_restricted":false,"is_ultra_restricted":false}}),
                    )
                }),
            )
            .route(
                "/users.info",
                axum::routing::post(
                    async move |axum::Form(mut form): axum::Form<
                        std::collections::HashMap<String, String>,
                    >| {
                        lookups.lock().unwrap().push(form.remove("user").unwrap());
                        axum::Json(json!({"ok":true,"user":{"profile":{"image_192":picture}}}))
                    },
                ),
            );
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let url = format!("http://{}", listener.local_addr().unwrap());
        let mock = tokio::spawn(async move { axum::serve(listener, lookup).await.unwrap() });
        crate::slack_proxy::READER_TEST_URL
            .scope(url, async {
                let lookup = "view=my&user_email=lookup%40example.org";
                let mut found = list(&read, lookup, ok).await;
                assert!(!found.to_string().contains("avatar_url"));
                for _ in 0..100 {
                    if found["resolved_user"]["avatar_url"] == picture {
                        break;
                    }
                    tokio::time::sleep(std::time::Duration::from_millis(20)).await;
                    found = list(&read, lookup, ok).await;
                }
                assert_eq!(found["resolved_user"]["avatar_url"], picture);
                assert_eq!(found["sessions"][0]["thread_key"], keys[1]);
                let participant = &found["sessions"][0]["participants"][0];
                assert_eq!(participant["display_name"], "Reader");
                assert_eq!(participant["avatar_url"], picture);
                // This owner has a Slack ID but no name, so no picture either.
                let owner = &found["sessions"][0]["owner"];
                assert_eq!(owner["slack_user_id"], "U99999999");
                assert!(owner.get("avatar_url").is_none());
                assert_eq!(found["resolved_user"]["slack_user_id"], "U12345678");
                let resp = call(
                    &read,
                    &keys[1],
                    "/transcript?user_email=lookup%40example.org",
                    None,
                    ok,
                )
                .await;
                let transcript: Value =
                    serde_json::from_slice(&to_bytes(resp.into_body(), usize::MAX).await.unwrap())
                        .unwrap();
                assert_eq!(transcript["resolved_user"], found["resolved_user"]);
                assert_eq!(transcript["messages"][0]["author"], *participant);
                // A native session names whoever its client claims.
                sqlx::query("UPDATE sessions SET metadata=$1 WHERE thread_key=$2")
                    .bind(json!({"client_metadata":{
                        "slack_user_id":"U12345678","slack_display_name":"Reader"}}))
                    .bind(&native)
                    .execute(db)
                    .await
                    .unwrap();
                let resp = call(&read, &native, "/transcript", None, ok).await;
                let claimed: Value =
                    serde_json::from_slice(&to_bytes(resp.into_body(), usize::MAX).await.unwrap())
                        .unwrap();
                assert_eq!(claimed["session"]["owner"]["display_name"], "Reader");
                assert!(!claimed.to_string().contains("avatar_url"));
                assert_eq!(*looked_up.lock().unwrap(), ["U12345678"]);
                assert!(!transcript.to_string().contains("lookup@example.org"));
            })
            .await;
        mock.abort();
        call(&read, "slack:C0020:1.2", "", None, forbidden).await;
        sqlx::query("INSERT INTO slack_bot_channels(team_id,channel_id,name,bot_user_id,private,active,archived,is_member,ext_shared,created_at,updated_at,last_seen_at)
            VALUES ('TOTHER','C002','other','UBOT',false,true,false,true,false,now(),now(),now())").execute(&pool).await.unwrap();
        // A team-qualified grant disambiguates the short key. Broaden
        // discovery while streaming and the same key must fail closed.
        let mut stream = call(&read, short, "/events", None, ok)
            .await
            .into_body()
            .into_data_stream();
        sqlx::query("UPDATE api_clients SET allow_joined_public_slack_channels=true WHERE id=$1")
            .bind(id)
            .execute(&pool)
            .await
            .unwrap();
        call(&read, short, "", None, forbidden).await;
        call(&read, &keys[1], "", None, ok).await;
        assert!(
            !list(&read, all, ok).await["sessions"]
                .as_array()
                .unwrap()
                .iter()
                .any(|r| r["thread_key"] == short)
        );
        let end = tokio::time::timeout(std::time::Duration::from_secs(5), stream.next())
            .await
            .unwrap()
            .unwrap()
            .unwrap();
        assert!(String::from_utf8_lossy(&end).contains("session.stream_error"));
        sqlx::query("DELETE FROM slack_bot_channels WHERE team_id='TOTHER' AND channel_id='C002'")
            .execute(&pool)
            .await
            .unwrap();
        sqlx::query("UPDATE sessions SET iron_control_principal=$1 WHERE thread_key=$2")
            .bind(&channel)
            .bind(short)
            .execute(db)
            .await
            .unwrap();
        call(&read, short, "/transcript", None, forbidden).await;
        sqlx::query("UPDATE api_clients SET allowed_thread_prefixes=$1 WHERE id=$2")
            .bind(&prefixes)
            .bind(id)
            .execute(&pool)
            .await
            .unwrap();

        for denied in [
            "slack:T12345678:D001:1.2",
            "slack:T12345678:G001:1.2",
            "slack:bot:T12345678:C001:1.2",
            "wf:demo",
            "mcp-subagent:demo",
            "slack_dm:T12345678:U12345678",
            "console_user:reader",
            "api:acl_other:test",
            "slack:T12345678:C001:1.2:extra",
            "slack:T12345678:C001:99.2",
        ] {
            sqlx::query("INSERT INTO sessions(thread_key,harness_type,status,metadata,iron_control_principal)
                         SELECT $1,'codex','idle',metadata,$2 FROM sessions WHERE thread_key=$3")
                .bind(denied).bind(&channel).bind(&keys[0]).execute(db).await.unwrap();
            call(&read, denied, "/transcript", None, forbidden).await;
        }
        let history_for = async |key: &str| {
            let resp = call(
                &read,
                key,
                "/transcript?user_email=reader%40example.org",
                None,
                ok,
            )
            .await;
            serde_json::from_slice::<Value>(&to_bytes(resp.into_body(), usize::MAX).await.unwrap())
                .unwrap()
        };
        let nano = &keys[0];
        let sandbox = &keys[1];
        sqlx::query("UPDATE sessions SET harness_type=CASE WHEN thread_key=$1 THEN 'nanocode' ELSE 'claudecode' END WHERE thread_key IN ($1,$2)")
            .bind(nano).bind(sandbox).execute(db).await.unwrap();
        sqlx::raw_sql(r#"
            CREATE SCHEMA nanocode;
            CREATE TABLE nanocode.thread_sessions(thread_key text PRIMARY KEY,session_id text UNIQUE);
            CREATE TABLE nanocode.log_chunks(scope text,seq bigint,last bigint,body text);
            CREATE TABLE nanocode.log_turns(scope text,request_id text,status text,metadata text,
                result text,first_seq bigint,last_seq bigint,tail text,tail_last bigint,tail_first bigint,PRIMARY KEY(scope,request_id));
            INSERT INTO nanocode.log_turns VALUES
              ('scope','done','completed','{}','{"ok":{"message":"Brain answer"}}',1,7,'[7,1893456000000,"done",{}]',7),
              ('scope','live','running','{"public_input":{"payload":{"slack_user_id":"U12345678"}},"tool_token":"PRIVATE"}',
               NULL,8,NULL,E'[8,1893456001000,"live",{}]\n[9,1893456002000,"live",{}]\n',9);
            UPDATE nanocode.log_turns SET tail_first=first_seq;
        "#).execute(db).await.unwrap();
        sqlx::query("INSERT INTO nanocode.thread_sessions VALUES ($1,'scope')")
            .bind(nano)
            .execute(db)
            .await
            .unwrap();
        sqlx::query("INSERT INTO session_executions(execution_id,thread_key,status) VALUES ('old',$1,'completed')")
            .bind(sandbox).execute(db).await.unwrap();
        sqlx::query(
            r#"INSERT INTO session_events(thread_key,execution_id,event_type,payload)
            VALUES ($1,'old','session.execution_completed','{"result_text":"Sandbox answer"}')"#,
        )
        .bind(sandbox)
        .execute(db)
        .await
        .unwrap();
        let found = list(&read, my, ok).await;
        let by_key = |key: &str| {
            found["sessions"]
                .as_array()
                .unwrap()
                .iter()
                .find(|r| r["thread_key"] == key)
                .unwrap()
        };
        let brain = history_for(nano).await;
        let claude = history_for(sandbox).await;
        let header = history_for(&keys[2]).await;
        assert_eq!(brain["session"]["status"], "running");
        assert_eq!(brain["last_event_id"], 9 * 64 + 63);
        assert_eq!(brain["messages"][1]["text"], "Brain answer");
        assert_eq!(by_key(sandbox)["preview"], "Sandbox answer");
        assert_eq!(header["messages"][0]["text"], "hello <@U12345678>");
        assert_eq!(found["resolved_user"]["slack_user_id"], "U12345678");
        assert_eq!(brain["session"], *by_key(nano));
        assert_eq!(brain["session"]["active_execution_id"], "live");
        assert_eq!(
            brain["session"]["active_turn_owner"]["slack_user_id"],
            "U12345678"
        );
        assert_eq!(brain["session"]["last_activity_at"], "2030-01-01T00:00:02Z");
        assert_eq!(brain["session"]["preview"], "Brain answer");
        assert_eq!(
            brain["resolved_user"],
            json!({"slack_team_id":"T12345678","slack_user_id":"U12345678","principal_id":null})
        );
        assert_eq!(claude["messages"][1]["text"], "Sandbox answer");
        assert_eq!(claude["last_event_id"], by_key(sandbox)["last_event_id"]);
        assert_eq!(by_key(&keys[2])["preview"], "hello <@U12345678>");
        assert!(!found.to_string().contains("PRIVATE"));
        assert!(!brain.to_string().contains("PRIVATE"));
        sqlx::query(r#"UPDATE nanocode.log_turns SET result='{"ok":{"message":""}}',
            metadata='{"reply_files":[{"id":"att_0123456789abcdef0123456789abcdef","name":"a.csv","size":3,"mimetype":"text/csv"}]}'
            WHERE request_id='done'"#).execute(db).await.unwrap();
        let file_only = history_for(nano).await;
        assert_eq!(file_only["messages"][1]["text"], "");
        assert_eq!(file_only["messages"][1]["attachments"][0]["name"], "a.csv");
        assert!(file_only["messages"][0].get("attachments").is_none());
        sqlx::query(r#"UPDATE nanocode.log_turns SET result='{"ok":{"message":"Brain answer"}}' WHERE request_id='done'"#)
            .execute(db).await.unwrap();
        // Both turns get the Slack surface note. Only slackbotv2 appended
        // "hello" before executing. The direct API turn still needs a row.
        sqlx::raw_sql(r#"
            UPDATE nanocode.log_turns SET metadata='{"public_input":{"payload":{
                "source":"slackbotv2","slack_user_id":"U12345678",
                "text":"[chat surface: Slack channel · channel C001 · thread 1.2.]\n# Slack Session Context\nPRIVATE\n# Requester Context\nPRIVATE\nhello"
            }}}' WHERE request_id='live';
            UPDATE nanocode.log_turns SET metadata='{"public_input":{"payload":{
                "text":"[chat surface: Slack channel · channel C001 · thread 1.2.]\nDirect prompt"
            }},"trace_input":"PRIVATE"}' WHERE request_id='done';
            INSERT INTO nanocode.log_chunks VALUES
              ('scope',1,1,'[1,1893455999000,"done",{}]'),
              ('scope',10,10,'[10,1893456003000,"live",{"type":"session.user_input.requested","payload":{"question":"PRIVATE"}}]');
        "#).execute(db).await.unwrap();
        let waiting = history_for(nano).await;
        assert_eq!(waiting["session"]["status"], "waiting_input");
        assert!(waiting["session"]["latest_turn"]["duration_ms"].is_null());
        assert_eq!(waiting["messages"].as_array().unwrap().len(), 3);
        assert_eq!(waiting["messages"][0]["id"], nano.as_str());
        assert_eq!(waiting["messages"][0]["text"], "hello");
        assert_eq!(waiting["messages"][1]["id"], "brain-input:done");
        assert_eq!(
            waiting["messages"][1]["text"],
            "[chat surface: Slack channel · channel C001 · thread 1.2.]\nDirect prompt"
        );
        assert_eq!(waiting["messages"][2]["text"], "Brain answer");
        assert!(!waiting.to_string().contains("PRIVATE"));
        sqlx::raw_sql(r#"
            UPDATE nanocode.log_turns SET tail_first=11,tail_last=11,
              tail='[11,1893456004000,"live",{"type":"session.user_input.resolved","answers":"PRIVATE"}]'
              WHERE request_id='live';
            UPDATE nanocode.log_turns SET metadata='{"public_input":{"payload":{"text":"hello"}}}' WHERE request_id='done';
        "#).execute(db).await.unwrap();
        let resolved = history_for(nano).await;
        assert_eq!(resolved["session"]["status"], "running");
        assert_eq!(resolved["messages"].as_array().unwrap().len(), 2);
        assert!(!resolved.to_string().contains("PRIVATE"));
        sqlx::query("UPDATE nanocode.log_turns SET metadata=jsonb_build_object('public_input',jsonb_build_object('payload',jsonb_build_object('text','different formatting','client_user_message_id',$1::text)))::text WHERE request_id='done'")
            .bind(nano).execute(db).await.unwrap();
        assert_eq!(
            history_for(nano).await["messages"]
                .as_array()
                .unwrap()
                .len(),
            2
        );
        sqlx::query(r#"UPDATE nanocode.log_turns SET metadata='{"caller":{"Slack":{"user":"U22345678","team":"T12345678"}}}'
                      WHERE request_id='live'"#).execute(db).await.unwrap();
        assert_eq!(
            history_for(nano).await["session"]["active_turn_owner"]["slack_user_id"],
            "U22345678"
        );
        for (key, body) in [(nano, "Brain answer"), (sandbox, "Sandbox answer")] {
            sqlx::query(
                "INSERT INTO session_messages(message_id,thread_key,role,parts)
                VALUES ('reply-'||$1,$1,'assistant',$2)",
            )
            .bind(key)
            .bind(json!([{"type":"text","text":body}]))
            .execute(db)
            .await
            .unwrap();
            assert_eq!(
                history_for(key).await["messages"].as_array().unwrap().len(),
                2
            );
            if key == nano {
                // The backfill covers the first reply only, even when the
                // next turn happens to return exactly the same text.
                sqlx::query(
                    r#"UPDATE nanocode.log_turns SET status='completed',last_seq=10,
                              result='{"ok":{"message":"Brain answer","model":"example","usage":{"total_tokens":37,"extra":"PRIVATE"}}}' WHERE request_id='live'"#,
                )
                .execute(db)
                .await
                .unwrap();
                sqlx::query(r#"INSERT INTO nanocode.log_chunks VALUES ('scope',8,8,'[8,1893456001000,"live",{}]' || chr(10))"#)
                    .execute(db).await.unwrap();
                let repeated = history_for(nano).await;
                assert_eq!(
                    repeated["session"]["latest_turn"],
                    json!({"model":"example","total_tokens":37,"duration_ms":2000})
                );
                assert!(!repeated.to_string().contains("PRIVATE"));
                assert_eq!(repeated["messages"].as_array().unwrap().len(), 3);
                assert_eq!(repeated["messages"][2]["execution_id"], "live");
                assert_eq!(repeated["last_event_id"], 10 * 64 + 63);
            }
            sqlx::query("DELETE FROM session_messages WHERE thread_key=$1 AND role='assistant'")
                .bind(key)
                .execute(db)
                .await
                .unwrap();
        }
        sqlx::raw_sql(
            "DROP TABLE nanocode.log_chunks,nanocode.log_turns,nanocode.thread_sessions; DROP SCHEMA nanocode",
        )
        .execute(db)
        .await
        .unwrap();
        sqlx::query("DELETE FROM session_executions WHERE execution_id='old' AND thread_key=$1")
            .bind(sandbox)
            .execute(db)
            .await
            .unwrap();
        sqlx::query("DELETE FROM session_events WHERE thread_key=$1")
            .bind(sandbox)
            .execute(db)
            .await
            .unwrap();
        let mut tx = db.begin().await.unwrap();
        sqlx::query("SET LOCAL enable_seqscan=off")
            .execute(&mut *tx)
            .await
            .unwrap();
        let plan:Vec<String>=sqlx::query_scalar("EXPLAIN SELECT thread_key FROM session_messages
            WHERE starts_with(thread_key,'slack:') AND public.extract_slack_actor_ids(metadata,parts) && ARRAY['U12345678']")
            .fetch_all(&mut *tx).await.unwrap();
        assert!(
            plan.iter()
                .any(|line| line
                    .contains("Bitmap Index Scan on idx_session_messages_slack_actors_gin")),
            "{plan:?}"
        );
        tx.rollback().await.unwrap();
        let mine = list(&read, my, ok).await;
        assert_eq!(mine["eligible_channel_count"], 5);
        assert!(!mine.to_string().contains("PRIVATE"));
        let rows = mine["sessions"].as_array().unwrap();
        assert_eq!(rows.len(), 3);
        for (key, relation) in keys
            .iter()
            .zip(["is_owner", "is_participant", "is_mentioned"])
        {
            let row = rows.iter().find(|s| s["thread_key"] == *key).unwrap();
            assert_eq!(row["user_relation"][relation], true);
        }
        assert_eq!(
            list(&read, all, ok).await["sessions"]
                .as_array()
                .unwrap()
                .len(),
            5
        );
        let page = list(&read, "view=all_active&limit=2", ok).await;
        let next = list(
            &read,
            &format!(
                "view=all_active&cursor={}",
                page["next_cursor"].as_str().unwrap()
            ),
            ok,
        )
        .await;
        assert_eq!(next["sessions"].as_array().unwrap().len(), 3);
        let native = format!("api:{client}:test");
        sqlx::query("UPDATE sessions SET metadata=$1 WHERE thread_key=$2")
            .bind(json!({"client_metadata":{"user_email":"reader@example.org"}}))
            .bind(&native)
            .execute(db)
            .await
            .unwrap();
        assert_eq!(
            list(&read, my, ok).await["sessions"]
                .as_array()
                .unwrap()
                .len(),
            4
        );
        call(&read, &native, "/transcript", None, ok).await;
        assert_eq!(
            list(&read, "view=my&user_email=absent%40example.org", ok).await["sessions"],
            json!([])
        );
        sqlx::query("UPDATE users SET status='disabled' WHERE id=$1")
            .bind(user)
            .execute(&pool)
            .await
            .unwrap();
        assert_eq!(list(&read, my, ok).await["sessions"], json!([]));
        sqlx::query("UPDATE sessions SET metadata='{}' WHERE thread_key=$1")
            .bind(&native)
            .execute(db)
            .await
            .unwrap();
        sqlx::query("UPDATE users SET status='active' WHERE id=$1")
            .bind(user)
            .execute(&pool)
            .await
            .unwrap();
        sqlx::query(
            "INSERT INTO user_identities(user_id,provider,team_id,subject,created_at,updated_at)
                 VALUES ($1,'slack','T12345678','U22345678',now(),now())",
        )
        .bind(user)
        .execute(&pool)
        .await
        .unwrap();
        assert_eq!(list(&read, my, ok).await["sessions"], json!([]));
        // An ambiguous Slack identity may still have a verified Console principal.
        let reader: i64 = sqlx::query_scalar(
            "INSERT INTO principals(kind,foreign_id,console_user_id,created_by_id,created_at,updated_at)
             VALUES ('user',NULL,$1,$2,now(),now()) RETURNING id",
        ).bind(user).bind(admin).fetch_one(&pool).await.unwrap();
        sqlx::query("UPDATE sessions SET metadata=$1 WHERE thread_key=$2")
            .bind(json!({"principal_id":centaur_console_db::oid("prn",reader)}))
            .bind(&native)
            .execute(db)
            .await
            .unwrap();
        let owned = list(&read, my, ok).await;
        assert_eq!(owned["sessions"].as_array().unwrap().len(), 1);
        assert_eq!(owned["sessions"][0]["thread_key"], native);
        let thread = &keys[1];
        for bad in [
            "/transcript?limit=201",
            "/transcript?limit=0",
            "/transcript?user_email=bad",
        ] {
            call(&read, thread, bad, None, StatusCode::BAD_REQUEST).await;
        }
        sqlx::query(
            "UPDATE sessions SET updated_at=now()-interval '9 days',
             created_at=now()-interval '9 days' WHERE thread_key=$1",
        )
        .bind(thread)
        .execute(db)
        .await
        .unwrap();
        sqlx::query(
            "UPDATE session_messages SET created_at=now()-interval '9 days' WHERE thread_key=$1",
        )
        .bind(thread)
        .execute(db)
        .await
        .unwrap();
        assert_eq!(
            list(&read, all, ok).await["sessions"]
                .as_array()
                .unwrap()
                .len(),
            4
        );
        sqlx::query(
            "INSERT INTO session_executions(execution_id,thread_key,status,updated_at)
                 VALUES ('exe_demo',$1,'running',now()-interval '9 days')",
        )
        .bind(thread)
        .execute(db)
        .await
        .unwrap();
        sqlx::query(
            "INSERT INTO session_user_input_requests(request_id,thread_key,execution_id,questions)
                 VALUES ('req_demo',$1,'exe_demo','[]')",
        )
        .bind(thread)
        .execute(db)
        .await
        .unwrap();
        assert_eq!(
            list(&read, all, ok).await["sessions"]
                .as_array()
                .unwrap()
                .len(),
            5
        );

        for (kind, phase, text) in [
            ("agentMessage", "commentary", "PRIVATE"),
            ("reasoning", "final_answer", "PRIVATE"),
            ("agentMessage", "final_answer", "PRIVATE"),
            ("commandExecution", "final_answer", "PRIVATE"),
        ] {
            let line = json!({"method":"item/completed","params":{"item":{"type":kind,"phase":phase,"text":text}}});
            sqlx::query(
                "INSERT INTO session_events(thread_key,execution_id,event_type,payload)
                 VALUES ($1,'exe_demo','session.output.line',$2)",
            )
            .bind(thread)
            .bind(json!(line.to_string()))
            .execute(db)
            .await
            .unwrap();
        }
        let history = async |suffix: &str| {
            let resp = call(&read, thread, suffix, None, ok).await;
            serde_json::from_slice::<Value>(&to_bytes(resp.into_body(), usize::MAX).await.unwrap())
                .unwrap()
        };
        let watermark: i64 = sqlx::query_scalar(r#"INSERT INTO session_events(thread_key,execution_id,event_type,payload)
             VALUES ($1,'exe_demo','session.execution_completed','{"result_text":"public answer"}') RETURNING event_id"#)
             .bind(thread).fetch_one(db).await.unwrap();
        let transcript = history("/transcript").await;
        assert_eq!(transcript["last_event_id"], watermark);
        assert_eq!(transcript["session"]["status"], "waiting_input");
        assert_eq!(transcript["messages"].as_array().unwrap().len(), 2);
        assert_eq!(transcript["messages"][1]["text"], "public answer");
        assert!(!transcript.to_string().contains("PRIVATE"));
        let next_id: i64 = sqlx::query_scalar(
            "INSERT INTO session_events(thread_key,execution_id,event_type,payload)
            VALUES ($1,'exe_demo','session.execution_completed','{}') RETURNING event_id",
        )
        .bind(thread)
        .fetch_one(db)
        .await
        .unwrap();
        let mut resumed = call(
            &read,
            thread,
            &format!("/events?after_event_id={watermark}"),
            None,
            ok,
        )
        .await
        .into_body()
        .into_data_stream();
        let first = tokio::time::timeout(std::time::Duration::from_secs(5), resumed.next())
            .await
            .unwrap()
            .unwrap()
            .unwrap();
        assert!(String::from_utf8_lossy(&first).contains(&format!("id: {next_id}")));
        drop(resumed);
        let page = history("/transcript?limit=1").await;
        assert_eq!(page["has_more"], true);
        let prev = history(&format!(
            "/transcript?before={}",
            page["next_cursor"].as_str().unwrap()
        ))
        .await;
        assert_eq!(prev["messages"][0]["text"], "hello");
        sqlx::query(r#"INSERT INTO session_messages(message_id,thread_key,role,parts,metadata)
                 VALUES ('reply',$1,'assistant','[{"type":"text","text":"public answer"}]','{"execution_id":"exe_demo"}')"#,
            )
            .bind(thread)
            .execute(db)
            .await
            .unwrap();
        assert_eq!(
            history("/transcript").await["messages"]
                .as_array()
                .unwrap()
                .len(),
            2
        );
        // The terminal result survives retention of raw output lines.
        sqlx::query("INSERT INTO session_executions(execution_id,thread_key,status) VALUES ('exe_last',$1,'completed')")
            .bind(thread).execute(db).await.unwrap();
        sqlx::query(
            "INSERT INTO session_events(thread_key,execution_id,event_type,payload)
                     VALUES ($1,'exe_last','session.execution_completed',$2)",
        )
        .bind(thread)
        .bind(json!({"result_text":"terminal answer","tool_output":"PRIVATE"}))
        .execute(db)
        .await
        .unwrap();
        let terminal = history("/transcript").await;
        assert_eq!(terminal["messages"][2]["text"], "terminal answer");
        assert!(!terminal.to_string().contains("PRIVATE"));
        sqlx::query("UPDATE api_clients SET excluded_channel_ids=ARRAY['C002'] WHERE id=$1")
            .bind(id)
            .execute(&pool)
            .await
            .unwrap();
        for suffix in ["", "/transcript", "/events"] {
            call(&read, thread, suffix, None, forbidden).await;
        }
        call(&write, thread, "/execute", Some(&json!({})), forbidden).await;
        assert_eq!(list(&read, all, ok).await["eligible_channel_count"], 4);
        sqlx::query("UPDATE api_clients SET allow_joined_public_slack_channels=false WHERE id=$1")
            .bind(id)
            .execute(&pool)
            .await
            .unwrap();
        let role: i64 = sqlx::query_scalar(
            "INSERT INTO roles(name,created_by_id,created_at,updated_at)
                 VALUES ('CoMpLiAnCe',$1,now(),now()) RETURNING id",
        )
        .bind(admin)
        .fetch_one(&pool)
        .await
        .unwrap();
        for change in [
            "private", "role", "role_id", "archived", "shared", "unjoined", "inactive", "stale",
            "revoked", "disabled",
        ] {
            let mut stream = call(&read, slack, "/events", None, ok)
                .await
                .into_body()
                .into_data_stream();
            assert_eq!(stream.next().await.unwrap().unwrap(), "data: ready\n\n");
            if matches!(change, "role" | "role_id") {
                if change == "role_id" {
                    sqlx::query(
                        "UPDATE roles SET name='other', foreign_id='COMPLIANCE' WHERE id=$1",
                    )
                    .bind(role)
                    .execute(&pool)
                    .await
                    .unwrap();
                }
                sqlx::query(
                    "INSERT INTO principal_roles(principal_id,role_id,created_at,updated_at)
                     SELECT id,$1,now(),now() FROM principals
                     WHERE foreign_id='slack-channel-t123-c-general'",
                )
                .bind(role)
                .execute(&pool)
                .await
                .unwrap();
            } else if matches!(
                change,
                "private" | "archived" | "shared" | "unjoined" | "inactive"
            ) {
                sqlx::query(
                    "UPDATE slack_bot_channels SET private=$1='private', archived=$1='archived',
                     ext_shared=$1='shared', is_member=$1<>'unjoined', active=$1<>'inactive'
                     WHERE team_id='T123' AND channel_id='C_GENERAL'",
                )
                .bind(change)
                .execute(&pool)
                .await
                .unwrap();
            } else if change == "stale" {
                sqlx::query("UPDATE slack_bot_channels SET last_seen_at=now()-interval '16 minutes' WHERE team_id='T123' AND channel_id='C_GENERAL'")
                    .execute(&pool).await.unwrap();
                call(&read, slack, "", None, forbidden).await;
                call(&write, slack, "/interrupt", Some(&json!({})), forbidden).await;
            } else if change == "disabled" {
                set_api_client_disabled(&pool, id, true).await.unwrap();
            } else {
                update_api_client(
                    &pool,
                    id,
                    None,
                    None,
                    ChannelPolicy {
                        prefixes: Some(&[]),
                        ..Default::default()
                    },
                )
                .await
                .unwrap();
                call(&read, slack, "", None, forbidden).await;
            }
            if change != "disabled" {
                for suffix in ["", "/events", "/transcript"] {
                    call(&read, slack, suffix, None, forbidden).await;
                }
                call(&write, slack, "/interrupt", Some(&json!({})), forbidden).await;
                assert_eq!(list(&read, all, ok).await["sessions"], json!([]));
            }
            let end = tokio::time::timeout(
                std::time::Duration::from_secs(5),
                stream.collect::<Vec<_>>(),
            )
            .await
            .unwrap();
            assert_eq!(end.len(), 1);
            assert!(
                String::from_utf8_lossy(end[0].as_ref().unwrap()).contains("session.stream_error")
            );
            sqlx::query("DELETE FROM principal_roles WHERE role_id=$1")
                .bind(role)
                .execute(&pool)
                .await
                .unwrap();
            sqlx::query(
                "UPDATE slack_bot_channels SET private=false, archived=false, ext_shared=false,
                         is_member=true, active=true, last_seen_at=now()
                         WHERE team_id='T123' AND channel_id='C_GENERAL'",
            )
            .execute(&pool)
            .await
            .unwrap();
            update_api_client(
                &pool,
                id,
                None,
                None,
                ChannelPolicy {
                    prefixes: Some(&prefixes),
                    ..Default::default()
                },
            )
            .await
            .unwrap();
        }
        server.abort();
        set_api_client_disabled(&pool, id, false).await.unwrap();
        store
            .set_iron_control_principal(&key, Some(&service))
            .await
            .unwrap();
        call(&read, slack, "", None, forbidden).await;
        call(&read, slack, "/transcript", None, forbidden).await;
        assert_eq!(list(&read, all, ok).await["sessions"], json!([]));
        call(&write, slack, "/execute", Some(&json!({})), forbidden).await;
        store
            .set_iron_control_principal(&key, Some(&channel))
            .await
            .unwrap();
        sqlx::query("UPDATE slack_bot_channels SET private=true WHERE team_id='T123' AND channel_id='C_GENERAL'")
            .execute(&pool).await.unwrap();
        call(&read, slack, "", None, forbidden).await;
    }

    #[tokio::test]
    async fn append_messages_strips_forged_requester_before_persistence() {
        let Some((store, key)) =
            test_session("append", centaur_session_core::HarnessType::Nanocode).await
        else {
            return;
        };
        let (brain, server) = signed_test_brain().await;
        let runtime = super::SessionRuntime::new(
            store.clone(),
            SandboxRuntime::backend(Arc::new(TestBackend::default()), SandboxSpec::new("test")),
            TestSessionPrincipalRegistrar,
        )
        .with_brain(Some(Arc::new(brain)));
        let app = super::build_router_with_session_runtime(runtime, test_auth());
        let payload = json!({"messages": [{
            "role": "user",
            "parts": [{"type":"text","text":"hi"}],
            "metadata": {"source":"test","requester_principal_foreign_id":"console-user-other","api_client_id":"acl_forged"}
        }]});
        let response = app
            .oneshot(
                Request::builder()
                    .method(Method::POST)
                    .uri(format!("/api/session/{key}/messages"))
                    .header(header::AUTHORIZATION, format!("Bearer {}", admin_token()))
                    .header(header::CONTENT_TYPE, "application/json")
                    .body(Body::from(payload.to_string()))
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(response.status(), StatusCode::OK);
        assert_eq!(
            store.list_messages(&key).await.unwrap()[0].metadata,
            json!({"source":"test"})
        );
        server.abort();
    }

    #[tokio::test]
    async fn host_replay_keeps_the_active_owner_but_interactive_execute_cannot_drive_it() {
        let Some((store, key)) =
            test_session("execute", centaur_session_core::HarnessType::Codex).await
        else {
            return;
        };
        let owner = store
            .create_execution(&key, Some("first"), json!({}))
            .await
            .unwrap()
            .execution
            .execution_id;
        store.mark_execution_running(&owner).await.unwrap();
        use axum::response::IntoResponse;
        let host = super::SessionRuntime::new(
            store.clone(),
            SandboxRuntime::backend(Arc::new(TestBackend::default()), SandboxSpec::new("test")),
            TestSessionPrincipalRegistrar,
        );
        let app = super::build_router_with_session_runtime(host.clone(), test_auth());
        for (idempotency_key, expected) in
            [("first", StatusCode::OK), ("second", StatusCode::CONFLICT)]
        {
            let replay = host
                .enqueue_session_execution_request(
                    &key,
                    centaur_session_runtime::ExecuteSessionInput {
                        idempotency_key: Some(idempotency_key.to_owned()),
                        input_lines: vec!["{}".to_owned()],
                        metadata: None,
                        idle_timeout_ms: None,
                        max_duration_ms: None,
                    },
                )
                .await;
            if expected == StatusCode::OK {
                let existing = replay.unwrap();
                assert!(!existing.created);
                assert_eq!(existing.execution.execution_id, owner);
            } else {
                let conflict = super::ApiError::from(replay.unwrap_err()).into_response();
                assert_eq!(conflict.status(), expected);
                let bytes = to_bytes(conflict.into_body(), usize::MAX).await.unwrap();
                let body: Value = serde_json::from_slice(&bytes).unwrap();
                assert_eq!(body["execution_id"], owner);
                assert_eq!(body["code"], "execution_active");
            }
            let response = app
                .clone()
                .oneshot(
                    Request::builder()
                        .method(Method::POST)
                        .uri(format!("/api/session/{}/execute", key.as_str()))
                        .header(header::AUTHORIZATION, format!("Bearer {}", admin_token()))
                        .header(header::CONTENT_TYPE, "application/json")
                        .body(Body::from(
                            json!({"idempotency_key": idempotency_key, "input_lines": ["{}"]})
                                .to_string(),
                        ))
                        .unwrap(),
                )
                .await
                .unwrap();
            assert_eq!(response.status(), StatusCode::BAD_REQUEST);
            let active = store
                .active_execution_for_thread(&key)
                .await
                .unwrap()
                .unwrap();
            assert_eq!(active.execution_id, owner);
        }
    }

    #[tokio::test]
    async fn metrics_endpoint_renders_http_request_metrics() {
        let pool =
            PgPool::connect_lazy("postgres://postgres:postgres@localhost/centaur_test").unwrap();
        let app = build_router_with_runtime(
            PgSessionStore::new(pool),
            SandboxRuntime::backend(Arc::new(TestBackend::default()), SandboxSpec::new("test")),
        );

        let app = app
            .oneshot(
                Request::builder()
                    .uri("/healthz")
                    .body(Body::empty())
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(app.status(), StatusCode::OK);

        let pool =
            PgPool::connect_lazy("postgres://postgres:postgres@localhost/centaur_test").unwrap();
        let app = build_router_with_runtime(
            PgSessionStore::new(pool),
            SandboxRuntime::backend(Arc::new(TestBackend::default()), SandboxSpec::new("test")),
        );
        let response = app
            .oneshot(
                Request::builder()
                    .uri("/metrics")
                    .body(Body::empty())
                    .unwrap(),
            )
            .await
            .unwrap();

        assert_eq!(response.status(), StatusCode::OK);
        let body = to_bytes(response.into_body(), usize::MAX).await.unwrap();
        let body = String::from_utf8(body.to_vec()).unwrap();
        assert!(
            body.contains(
                r#"http_server_requests_total{method="GET",route="/healthz",status="200"}"#
            )
        );
    }

    #[tokio::test]
    async fn hand_lease_routes_are_absent_when_hands_are_disabled() {
        let app = build_router_with_app_state(AppState::unready(test_auth()));
        let response = app
            .oneshot(
                Request::builder()
                    .method(Method::POST)
                    .uri("/api/hands/leases")
                    .header(header::CONTENT_TYPE, "application/json")
                    .body(Body::from("{}"))
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(response.status(), StatusCode::NOT_FOUND);
    }

    #[tokio::test]
    async fn hand_lease_routes_report_503_before_the_pool_is_ready() {
        for (method, uri) in [
            (Method::POST, "/api/hands/leases"),
            (Method::POST, "/api/hands/leases/hls_test/touch"),
        ] {
            let app = build_router_with_app_state(
                AppState::unready(test_auth()).with_hands_enabled(true),
            );
            // A malformed JSON body is never read before readiness and the
            // token are checked.
            let response = app
                .oneshot(
                    Request::builder()
                        .method(method)
                        .uri(uri)
                        .header(header::CONTENT_TYPE, "application/json")
                        .body(Body::from("{not json"))
                        .unwrap(),
                )
                .await
                .unwrap();
            assert_eq!(response.status(), StatusCode::SERVICE_UNAVAILABLE, "{uri}");
        }
    }

    #[tokio::test]
    async fn healthz_is_available_before_runtime_is_ready() {
        let app = build_router_with_app_state(AppState::unready(test_auth()));

        let response = app
            .oneshot(
                Request::builder()
                    .uri("/healthz")
                    .body(Body::empty())
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(response.status(), StatusCode::OK);
    }

    #[tokio::test]
    async fn protected_routes_reject_anonymous_requests_before_handlers() {
        for request in [
            Request::builder()
                .method(Method::POST)
                .uri("/api/session/not-a-valid-thread-key")
                .body(Body::from("not-json"))
                .unwrap(),
            Request::builder()
                .uri("/api/slack/channels")
                .body(Body::empty())
                .unwrap(),
            Request::builder()
                .method(Method::POST)
                .uri("/api/sandboxes/drain")
                .body(Body::empty())
                .unwrap(),
            Request::builder()
                .method(Method::POST)
                .uri("/api/session/slack%3AC123%3A123.456/pause")
                .body(Body::empty())
                .unwrap(),
            Request::builder()
                .uri("/api/workflows/runs")
                .body(Body::empty())
                .unwrap(),
            Request::builder()
                .method(Method::POST)
                .uri("/api/workflows/runs")
                .header(header::CONTENT_TYPE, "application/json")
                .body(Body::from(r#"{"workflow_name":"echo","input":{}}"#))
                .unwrap(),
            Request::builder()
                .uri("/api/workflows/runs/run-1")
                .body(Body::empty())
                .unwrap(),
        ] {
            let response = build_router_with_app_state(AppState::unready(test_auth()))
                .oneshot(request)
                .await
                .unwrap();
            assert_eq!(response.status(), StatusCode::UNAUTHORIZED);
            assert_eq!(
                response.headers().get(header::WWW_AUTHENTICATE),
                Some(&"Bearer".parse().unwrap())
            );
        }
    }

    #[tokio::test]
    async fn nanocode_question_routes_proxy_to_the_signed_thread_and_preserve_statuses() {
        use axum::{
            Json,
            extract::{Path, Request as AxumRequest},
            middleware::{self, Next},
            response::IntoResponse,
            routing::{get, post},
        };
        use centaur_codemode_protocol::token::{
            TurnTokenSigner, TurnTokenVerifier, bearer, testing::pair,
        };
        use centaur_session_runtime::{BrainClient, SessionRuntime};
        let Some((store, _)) = test_session(
            "question-proxy",
            centaur_session_core::HarnessType::Nanocode,
        )
        .await
        else {
            return;
        };
        let key =
            centaur_session_core::ThreadKey::parse(format!("slack:C123:{}", uuid::Uuid::new_v4()))
                .unwrap();
        store
            .create_or_get_session(
                &key,
                &centaur_session_core::HarnessType::Nanocode,
                None,
                json!({}),
                Default::default(),
            )
            .await
            .unwrap();
        let (pem, public) = pair();
        let verifier = Arc::new(TurnTokenVerifier::from_pem(public.as_bytes()).unwrap());
        let request = json!({
            "request_id": "11111111-1111-4111-8111-111111111111",
            "execution_id": "exe",
            "requester_user_id": "U1",
            "questions": [{
                "id": "x",
                "question": "Choose",
                "header": "",
                "options": [],
                "multiSelect": false,
                "allowOther": true
            }],
            "status": "pending"
        });
        let one = request.clone();
        let many = json!({"requests": [request]});
        let answer = json!({"execution_id": "exe", "responder_user_id": "U1", "answers": {"x": {"answers": ["yes"]}}});
        // Slack proved who answered.
        let mut expected_answer = answer.clone();
        expected_answer["verified_responder"] = json!(true);
        let resolved = {
            let mut q = request.clone();
            q["status"] = json!("resolved");
            q["answers"] = answer["answers"].clone();
            q
        };
        let expected_key = key.to_string();
        let brain_router = axum::Router::new()
            .route(
                "/v1/threads/{key}/user-input",
                get(|| async move { Json(many) }),
            )
            .route(
                "/v1/threads/{key}/user-input/{id}",
                get(|| async move { Json(one) }),
            )
            .route(
                "/v1/threads/{key}/user-input/{id}/answers",
                post(
                    move |Path((_key, id)): Path<(String, String)>, Json(body): Json<Value>| async move {
                        assert_eq!(body, expected_answer);
                        if id == "11111111-1111-4111-8111-111111111111" {
                            return Json(resolved).into_response();
                        }
                        (
                            StatusCode::from_u16(id.parse().unwrap()).unwrap(),
                            Json(json!({"error": "rejected"})),
                        )
                            .into_response()
                    },
                ),
            )
            .route_layer(middleware::from_fn(move |req: AxumRequest, next: Next| {
                let token = req.headers()[header::AUTHORIZATION].to_str().unwrap();
                verifier
                    .verify_brain_request(bearer(token).unwrap(), &expected_key)
                    .unwrap();
                async move { next.run(req).await }
            }));
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let url = format!("http://{}", listener.local_addr().unwrap());
        let server =
            tokio::spawn(async move { axum::serve(listener, brain_router).await.unwrap() });
        let client = BrainClient::new(
            url,
            Arc::new(TurnTokenSigner::from_pem(pem.as_bytes()).unwrap()),
        )
        .unwrap();
        let runtime = SessionRuntime::new(
            store,
            SandboxRuntime::backend(Arc::new(TestBackend::default()), SandboxSpec::new("test")),
            TestSessionPrincipalRegistrar,
        )
        .with_brain(Some(Arc::new(client)));
        let app = super::build_router_with_session_runtime(runtime, test_auth_with_slack());
        let call = async |method: Method, suffix: &str| {
            let response = app
                .clone()
                .oneshot(
                    Request::builder()
                        .method(method)
                        .uri(format!("/api/session/{key}/user-input{suffix}"))
                        .header(header::CONTENT_TYPE, "application/json")
                        .header(header::AUTHORIZATION, "Bearer test-slackbot-key")
                        .body(Body::from(answer.to_string()))
                        .unwrap(),
                )
                .await
                .unwrap();
            let status = response.status();
            let body: Value =
                serde_json::from_slice(&to_bytes(response.into_body(), 65536).await.unwrap())
                    .unwrap();
            (status, body)
        };
        assert_eq!(
            call(Method::GET, "").await,
            (StatusCode::OK, json!({"requests": [request]}))
        );
        assert_eq!(
            call(Method::GET, "/11111111-1111-4111-8111-111111111111").await,
            (StatusCode::OK, request)
        );
        assert_eq!(
            call(Method::POST, "/11111111-1111-4111-8111-111111111111").await,
            (StatusCode::OK, json!({"ok": true, "status": "resolved"}))
        );
        for status in [400, 403, 404, 409] {
            assert_eq!(
                call(Method::POST, &format!("/{status}")).await.0.as_u16(),
                status
            );
        }
        server.abort();
    }

    #[test]
    fn user_input_api_errors_preserve_exact_http_statuses() {
        use axum::response::IntoResponse;
        use centaur_session_runtime::{BrainError, SessionRuntimeError, UserInputError};

        let cases = [
            (
                SessionRuntimeError::BadRequest("missing answer".into()),
                StatusCode::BAD_REQUEST,
            ),
            (
                SessionRuntimeError::UserInput(UserInputError::Forbidden),
                StatusCode::FORBIDDEN,
            ),
            (
                SessionRuntimeError::UserInput(UserInputError::NotFound),
                StatusCode::NOT_FOUND,
            ),
            (
                SessionRuntimeError::UserInput(UserInputError::Conflict("stale".into())),
                StatusCode::CONFLICT,
            ),
            (
                SessionRuntimeError::Brain(BrainError::Status {
                    context: "user input",
                    status: StatusCode::INTERNAL_SERVER_ERROR,
                    body: "brain down".into(),
                }),
                StatusCode::BAD_GATEWAY,
            ),
        ];
        for (err, expected) in cases {
            let response = crate::ApiError::from(err).into_response();
            assert_eq!(response.status(), expected);
        }
    }

    #[tokio::test]
    async fn user_input_routes_require_auth_and_preserve_ingress_platform_scope() {
        let body = json!({"execution_id":"exe-test","responder_user_id":"U1",
            "answers":{"project":{"answers":["A"]}}})
        .to_string();
        for (method, path) in [
            (
                Method::GET,
                "/api/session/slack%3AC123%3A123.456/user-input",
            ),
            (
                Method::GET,
                "/api/session/slack%3AC123%3A123.456/user-input/request-1",
            ),
            (
                Method::POST,
                "/api/session/slack%3AC123%3A123.456/user-input/request-1",
            ),
        ] {
            let anonymous = build_router_with_app_state(AppState::unready(test_auth_with_slack()))
                .oneshot(
                    Request::builder()
                        .method(method.clone())
                        .uri(path)
                        .header(header::CONTENT_TYPE, "application/json")
                        .body(Body::from(body.clone()))
                        .unwrap(),
                )
                .await
                .unwrap();
            assert_eq!(anonymous.status(), StatusCode::UNAUTHORIZED);
            let allowed = build_router_with_app_state(AppState::unready(test_auth_with_slack()))
                .oneshot(
                    Request::builder()
                        .method(method.clone())
                        .uri(path)
                        .header(header::AUTHORIZATION, "Bearer test-slackbot-key")
                        .header(header::CONTENT_TYPE, "application/json")
                        .body(Body::from(body.clone()))
                        .unwrap(),
                )
                .await
                .unwrap();
            assert_eq!(allowed.status(), StatusCode::SERVICE_UNAVAILABLE);
            let denied = build_router_with_app_state(AppState::unready(test_auth_with_slack()))
                .oneshot(
                    Request::builder()
                        .method(method)
                        .uri(path.replace("slack%3A", "discord%3A"))
                        .header(header::AUTHORIZATION, "Bearer test-slackbot-key")
                        .header(header::CONTENT_TYPE, "application/json")
                        .body(Body::from(body.clone()))
                        .unwrap(),
                )
                .await
                .unwrap();
            assert_eq!(denied.status(), StatusCode::FORBIDDEN);
        }
    }

    #[tokio::test]
    async fn admin_key_passes_every_capability_route_family() {
        for request in [
            Request::builder()
                .uri("/api/session/slack%3AC123%3A123.456")
                .header(header::AUTHORIZATION, format!("Bearer {}", admin_token()))
                .body(Body::empty())
                .unwrap(),
            Request::builder()
                .method(Method::POST)
                .uri("/api/session/slack%3AC123%3A123.456/interrupt")
                .header(header::AUTHORIZATION, format!("Bearer {}", admin_token()))
                .body(Body::empty())
                .unwrap(),
            Request::builder()
                .method(Method::POST)
                .uri("/api/sandboxes/drain")
                .header(header::AUTHORIZATION, format!("Bearer {}", admin_token()))
                .body(Body::empty())
                .unwrap(),
            Request::builder()
                .method(Method::POST)
                .uri("/api/session/slack%3AC123%3A123.456/pause")
                .header(header::AUTHORIZATION, format!("Bearer {}", admin_token()))
                .body(Body::empty())
                .unwrap(),
            Request::builder()
                .method(Method::DELETE)
                .uri("/api/session/slack%3AC123%3A123.456/sandbox")
                .header(header::AUTHORIZATION, format!("Bearer {}", admin_token()))
                .body(Body::empty())
                .unwrap(),
            Request::builder()
                .uri("/api/workflows/runs")
                .header(header::AUTHORIZATION, format!("Bearer {}", admin_token()))
                .body(Body::empty())
                .unwrap(),
            Request::builder()
                .method(Method::POST)
                .uri("/api/workflows/events")
                .header(header::AUTHORIZATION, format!("Bearer {}", admin_token()))
                .header(header::CONTENT_TYPE, "application/json")
                .body(Body::from(r#"{"event_name":"test.event","payload":{}}"#))
                .unwrap(),
        ] {
            let response = build_router_with_app_state(AppState::unready(test_auth()))
                .oneshot(request)
                .await
                .unwrap();
            assert_ne!(response.status(), StatusCode::UNAUTHORIZED);
            assert_ne!(response.status(), StatusCode::FORBIDDEN);
        }

        let slack_proxy = build_router_with_app_state(AppState::unready(test_auth()))
            .oneshot(
                Request::builder()
                    .uri("/api/slack/channels")
                    .header(header::AUTHORIZATION, format!("Bearer {}", admin_token()))
                    .body(Body::empty())
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(slack_proxy.status(), StatusCode::FORBIDDEN);
    }

    #[tokio::test]
    async fn public_and_protocol_routes_are_outside_the_general_auth_gate() {
        for uri in [
            "/healthz",
            "/readyz",
            "/metrics",
            "/.well-known/oauth-protected-resource",
            "/.well-known/oauth-protected-resource/mcp",
        ] {
            let response = build_router_with_app_state(AppState::unready(test_auth()))
                .oneshot(Request::builder().uri(uri).body(Body::empty()).unwrap())
                .await
                .unwrap();
            assert_ne!(response.status(), StatusCode::UNAUTHORIZED, "{uri}");
        }

        let response = build_router_with_app_state(AppState::unready(test_auth()))
            .oneshot(
                Request::builder()
                    .method(Method::POST)
                    .uri("/api/webhooks/example")
                    .body(Body::empty())
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_ne!(response.status(), StatusCode::UNAUTHORIZED);
    }

    #[tokio::test]
    async fn ingress_key_is_platform_scoped_and_capability_limited() {
        let authorized = format!("Bearer {}", "test-slackbot-key");
        for (request, expected) in [
            (
                Request::builder()
                    .method(Method::POST)
                    .uri("/api/session/slack%3AC123%3A123.456")
                    .header(header::AUTHORIZATION, &authorized)
                    .header(header::CONTENT_TYPE, "application/json")
                    .body(Body::from(r#"{"harness_type":"codex"}"#))
                    .unwrap(),
                StatusCode::SERVICE_UNAVAILABLE,
            ),
            (
                Request::builder()
                    .method(Method::POST)
                    .uri("/api/session/discord%3A123%3A456")
                    .header(header::AUTHORIZATION, &authorized)
                    .header(header::CONTENT_TYPE, "application/json")
                    .body(Body::from(r#"{"harness_type":"codex"}"#))
                    .unwrap(),
                StatusCode::FORBIDDEN,
            ),
            (
                Request::builder()
                    .method(Method::DELETE)
                    .uri("/api/session/slack%3AC123%3A123.456/sandbox")
                    .header(header::AUTHORIZATION, &authorized)
                    .body(Body::empty())
                    .unwrap(),
                StatusCode::FORBIDDEN,
            ),
            (
                Request::builder()
                    .method(Method::POST)
                    .uri("/api/sandboxes/drain")
                    .header(header::AUTHORIZATION, &authorized)
                    .body(Body::empty())
                    .unwrap(),
                StatusCode::FORBIDDEN,
            ),
            (
                Request::builder()
                    .method(Method::POST)
                    .uri("/api/session/slack%3AC123%3A123.456/pause")
                    .header(header::AUTHORIZATION, &authorized)
                    .body(Body::empty())
                    .unwrap(),
                StatusCode::FORBIDDEN,
            ),
            (
                Request::builder()
                    .uri("/api/workflows/runs")
                    .header(header::AUTHORIZATION, &authorized)
                    .body(Body::empty())
                    .unwrap(),
                StatusCode::FORBIDDEN,
            ),
            (
                Request::builder()
                    .method(Method::POST)
                    .uri("/api/workflows/runs")
                    .header(header::AUTHORIZATION, &authorized)
                    .header(header::CONTENT_TYPE, "application/json")
                    .body(Body::from(r#"{"workflow_name":"echo","input":{}}"#))
                    .unwrap(),
                StatusCode::FORBIDDEN,
            ),
            (
                Request::builder()
                    .uri("/api/workflows/runs/run-1")
                    .header(header::AUTHORIZATION, &authorized)
                    .body(Body::empty())
                    .unwrap(),
                StatusCode::FORBIDDEN,
            ),
            (
                Request::builder()
                    .method(Method::POST)
                    .uri("/api/workflows/runs/run-1/cancel")
                    .header(header::AUTHORIZATION, &authorized)
                    .body(Body::empty())
                    .unwrap(),
                StatusCode::FORBIDDEN,
            ),
            (
                Request::builder()
                    .uri("/api/slack/channels")
                    .header(header::AUTHORIZATION, &authorized)
                    .body(Body::empty())
                    .unwrap(),
                StatusCode::FORBIDDEN,
            ),
            (
                Request::builder()
                    .method(Method::POST)
                    .uri("/api/workflows/events")
                    .header(header::AUTHORIZATION, &authorized)
                    .header(header::CONTENT_TYPE, "application/json")
                    .body(Body::from(r#"{"event_name":"test.event","payload":{}}"#))
                    .unwrap(),
                StatusCode::SERVICE_UNAVAILABLE,
            ),
        ] {
            let response = build_router_with_app_state(AppState::unready(test_auth_with_slack()))
                .oneshot(request)
                .await
                .unwrap();
            assert_eq!(response.status(), expected);
        }
    }

    #[tokio::test]
    async fn workflow_actions_require_trusted_ingress_capability() {
        let mut message = json!({"channel": "C1", "blocks": [{"type": "actions", "elements": [{
            "type": "button", "action_id": "centaur.workflow.action:00000000-0000-0000-0000-000000000001:approve",
            "value": json!({"workflow_name": "review", "input": {"release_id": "r1"}}).to_string(),
        }]}]});
        centaur_workflows::slack_buttons::sign_message(&mut message, b"test-secret").unwrap();
        let signed = message["blocks"][0]["elements"][0]["value"]
            .as_str()
            .unwrap();
        for (token, button, expected) in [
            (
                "test-slackbot-key".to_owned(),
                signed,
                StatusCode::SERVICE_UNAVAILABLE,
            ),
            (
                "test-slackbot-key".to_owned(),
                r#"{"workflow_name":"review","input":{}}"#,
                StatusCode::FORBIDDEN,
            ),
            (
                principal_token("prn_sandbox"),
                signed,
                StatusCode::UNAUTHORIZED,
            ),
        ] {
            let request = json!({"button": button, "idempotency_key": "click-1", "click": {
                "id": "00000000-0000-0000-0000-000000000001", "action": "approve", "channel_id": "C1", "user_id": "U1",
            }});
            let response = build_router_with_app_state(AppState::unready(test_auth_with_slack()))
                .oneshot(
                    Request::builder()
                        .method(Method::POST)
                        .uri("/api/workflows/actions/invoke")
                        .header(header::AUTHORIZATION, format!("Bearer {token}"))
                        .header(header::CONTENT_TYPE, "application/json")
                        .body(Body::from(request.to_string()))
                        .unwrap(),
                )
                .await
                .unwrap();
            assert_eq!(response.status(), expected);
        }
    }

    #[tokio::test]
    async fn slack_external_team_ids_are_readable_by_slackbot_and_writable_by_admin() {
        let slackbot = "test-slackbot-key".to_owned();
        let body = r#"{"slack_external_team_ids":["T0PARTNER"]}"#;
        for (method, token, expected) in [
            (
                Method::GET,
                slackbot.clone(),
                StatusCode::SERVICE_UNAVAILABLE,
            ),
            (
                Method::GET,
                principal_token("prn_sandbox"),
                StatusCode::UNAUTHORIZED,
            ),
            (Method::PUT, slackbot, StatusCode::FORBIDDEN),
            (Method::PUT, admin_token(), StatusCode::SERVICE_UNAVAILABLE),
        ] {
            let response = build_router_with_app_state(AppState::unready(test_auth_with_slack()))
                .oneshot(
                    Request::builder()
                        .method(&method)
                        .uri("/api/slack/external-team-ids")
                        .header(header::AUTHORIZATION, format!("Bearer {token}"))
                        .header(header::CONTENT_TYPE, "application/json")
                        .body(Body::from(body))
                        .unwrap(),
                )
                .await
                .unwrap();
            assert_eq!(response.status(), expected, "{method}");
        }
    }

    #[tokio::test]
    async fn signed_approval_buttons_require_slack_actor_attestation() {
        let mut message = json!({"channel":"C1","blocks":[{"type":"actions","elements":[{
            "type":"button","action_id":"centaur.workflow.action:00000000-0000-4000-8000-000000000001:approved",
            "value":json!({"workflow_name":centaur_workflows::approvals::DECISION_WORKFLOW,"input":{"approval_id":"00000000-0000-4000-8000-000000000001"}}).to_string()
        }]}]});
        centaur_workflows::slack_buttons::sign_message(&mut message, b"test-secret").unwrap();
        let body = json!({"button":message["blocks"][0]["elements"][0]["value"],"idempotency_key":"click",
            "click":{"id":"00000000-0000-4000-8000-000000000001","action":"approved","channel_id":"C1","user_id":"U1"}});
        for (token, status) in [
            (admin_token(), StatusCode::FORBIDDEN),
            (principal_token("prn_sandbox"), StatusCode::UNAUTHORIZED),
            ("test-slackbot-key".into(), StatusCode::SERVICE_UNAVAILABLE),
        ] {
            let response = build_router_with_app_state(AppState::unready(test_auth_with_slack()))
                .oneshot(
                    Request::builder()
                        .method(Method::POST)
                        .uri("/api/workflows/actions/invoke")
                        .header(header::AUTHORIZATION, format!("Bearer {token}"))
                        .header(header::CONTENT_TYPE, "application/json")
                        .body(Body::from(body.to_string()))
                        .unwrap(),
                )
                .await
                .unwrap();
            assert_eq!(response.status(), status);
        }
    }

    #[tokio::test]
    async fn schedule_cancellation_requires_authenticated_slack_ingress() {
        for (token, expected) in [
            (admin_token(), StatusCode::FORBIDDEN),
            (principal_token("prn_owner"), StatusCode::UNAUTHORIZED),
            ("unknown".into(), StatusCode::UNAUTHORIZED),
            // The Slack ingress reaches the handler, which has no Console
            // database in this app.
            ("test-slackbot-key".into(), StatusCode::SERVICE_UNAVAILABLE),
        ] {
            let response = build_router_with_app_state(AppState::unready(test_auth_with_slack()))
                .oneshot(
                    Request::builder()
                        .method(Method::POST)
                        .uri("/api/slack/scheduled-tasks/tsk_example/cancel")
                        .header(header::AUTHORIZATION, format!("Bearer {token}"))
                        .header(header::CONTENT_TYPE, "application/json")
                        .body(Body::from(r#"{"team_id":"T12345678","user_id":"U12345678","channel_id":"C12345678"}"#))
                        .unwrap(),
                )
                .await
                .unwrap();
            assert_eq!(response.status(), expected);
        }
    }

    #[tokio::test]
    async fn removed_principal_api_jwt_is_rejected() {
        // The old `centaur-api` principal JWT was replaced by the single
        // `centaur-sandbox` token; a stale one is no longer a credential.
        let principal = principal_token("prn_sandbox");
        for (method, uri) in [
            (Method::POST, "/api/session/slack%3AC123%3A123.456"),
            (
                Method::DELETE,
                "/api/session/slack%3AC123%3A123.456/sandbox",
            ),
            (Method::GET, "/api/slack/channels"),
        ] {
            let response = build_router_with_app_state(AppState::unready(test_auth()))
                .oneshot(
                    Request::builder()
                        .method(method)
                        .uri(uri)
                        .header(header::AUTHORIZATION, format!("Bearer {principal}"))
                        .header(header::CONTENT_TYPE, "application/json")
                        .body(Body::from(r#"{"harness_type":"codex"}"#))
                        .unwrap(),
                )
                .await
                .unwrap();
            assert_eq!(response.status(), StatusCode::UNAUTHORIZED, "{uri}");
        }
    }

    #[tokio::test]
    async fn slack_proxy_user_message_and_reaction_routes_require_the_sandbox_token() {
        let routes = [
            (Method::GET, "/api/slack/users"),
            (Method::GET, "/api/slack/users?limit=10&cursor=next"),
            (Method::GET, "/api/slack/users/U123456789"),
            (Method::GET, "/api/slack/users/U123456789/profile"),
            (
                Method::GET,
                "/api/slack/channels/C123456789/messages/1700000000.000001/permalink",
            ),
            (
                Method::POST,
                "/api/slack/channels/C123456789/messages/1700000000.000001/reactions/eyes",
            ),
            (
                Method::DELETE,
                "/api/slack/channels/C123456789/messages/1700000000.000001/reactions/eyes",
            ),
            (
                Method::POST,
                "/api/slack/channels/C123456789/messages/1700000000.000001/reactions/%2B1",
            ),
        ];
        let forged = encode(
            &Header::new(Algorithm::HS256),
            &json!({
                "iss": "centaur-console",
                "sub": "prn_sandbox",
                "aud": "centaur-api",
                "iat": 1_700_000_000i64,
                "exp": 4_102_444_800i64,
            }),
            &EncodingKey::from_secret(b"wrong-secret").unwrap(),
        )
        .unwrap();
        let principal = principal_token("prn_sandbox");

        for (method, uri) in routes {
            for (authorization, expected) in [
                (None, Some(StatusCode::UNAUTHORIZED)),
                (Some(forged.clone()), Some(StatusCode::UNAUTHORIZED)),
                (
                    Some("test-slackbot-key".to_owned()),
                    Some(StatusCode::FORBIDDEN),
                ),
                (Some(admin_token()), Some(StatusCode::FORBIDDEN)),
                // The old principal JWT is no longer a credential.
                (Some(principal.clone()), Some(StatusCode::UNAUTHORIZED)),
            ] {
                let mut request = Request::builder().method(&method).uri(uri);
                if let Some(token) = &authorization {
                    request = request.header(header::AUTHORIZATION, format!("Bearer {token}"));
                }
                let response =
                    build_router_with_app_state(AppState::unready(test_auth_with_slack()))
                        .oneshot(request.body(Body::empty()).unwrap())
                        .await
                        .unwrap();
                let status = response.status();
                match expected {
                    Some(expected) => assert_eq!(status, expected, "{method} {uri}"),
                    None => {
                        assert_ne!(status, StatusCode::UNAUTHORIZED, "{method} {uri}");
                        assert_ne!(status, StatusCode::FORBIDDEN, "{method} {uri}");
                        assert_ne!(status, StatusCode::NOT_FOUND, "{method} {uri}");
                        assert_ne!(status, StatusCode::METHOD_NOT_ALLOWED, "{method} {uri}");
                    }
                }
            }
        }
    }

    #[tokio::test]
    async fn healthz_decodes_slack_client_bearer_jwt_when_present() {
        let app = build_router_with_app_state(AppState::unready(test_auth()));
        let token = encode(
            &Header::new(Algorithm::HS256),
            &json!({
                "iss": "centaur-console",
                "sub": "principal_123",
                "aud": "centaur-api",
                "iat": 1_700_000_000i64,
                "exp": 4_102_444_800i64,
                "slack": {
                    "upload_channels": ["C123456789"],
                    "download_channels": ["C987654321"],
                    "history_channels": ["C111111111"]
                }
            }),
            &EncodingKey::from_secret(b"test-secret").unwrap(),
        )
        .unwrap();

        let response = app
            .oneshot(
                Request::builder()
                    .uri("/healthz")
                    .header(header::AUTHORIZATION, format!("Bearer {token}"))
                    .body(Body::empty())
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(response.status(), StatusCode::OK);

        let body = to_bytes(response.into_body(), usize::MAX).await.unwrap();
        let body: Value = serde_json::from_slice(&body).unwrap();
        assert_eq!(body.get("ok").and_then(Value::as_bool), Some(true));
        assert_eq!(
            body.pointer("/slack_client_jwt/claims/sub")
                .and_then(Value::as_str),
            Some("principal_123")
        );
        assert_eq!(
            body.pointer("/slack_client_jwt/claims/slack/upload_channels/0")
                .and_then(Value::as_str),
            Some("C123456789")
        );
        assert_eq!(
            body.pointer("/slack_client_jwt/claims/slack/download_channels/0")
                .and_then(Value::as_str),
            Some("C987654321")
        );
        assert_eq!(
            body.pointer("/slack_client_jwt/claims/slack/history_channels/0")
                .and_then(Value::as_str),
            Some("C111111111")
        );
    }

    #[tokio::test]
    async fn readyz_reports_starting_until_runtime_is_ready() {
        let state = AppState::unready(test_auth());
        let app = build_router_with_app_state(state.clone());

        let response = app
            .oneshot(
                Request::builder()
                    .uri("/readyz")
                    .body(Body::empty())
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(response.status(), StatusCode::SERVICE_UNAVAILABLE);

        let pool =
            PgPool::connect_lazy("postgres://postgres:postgres@localhost/centaur_test").unwrap();
        state.mark_ready(
            centaur_session_runtime::SessionRuntime::new(
                PgSessionStore::new(pool),
                SandboxRuntime::backend(Arc::new(TestBackend::default()), SandboxSpec::new("test")),
                TestSessionPrincipalRegistrar,
            ),
            None,
            None,
            None,
        );
        let app = build_router_with_app_state(state);

        let response = app
            .oneshot(
                Request::builder()
                    .uri("/readyz")
                    .body(Body::empty())
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(response.status(), StatusCode::OK);
    }

    #[tokio::test]
    async fn token_endpoint_is_routed_only_while_api_clients_are_enabled() {
        for (enabled, status) in [
            (true, StatusCode::BAD_REQUEST),
            (false, StatusCode::NOT_FOUND),
        ] {
            let request = Request::builder()
                .method(Method::POST)
                .uri("/oauth/token")
                .header(header::CONTENT_TYPE, "application/x-www-form-urlencoded")
                .body(Body::from("grant_type=password"))
                .unwrap();
            let response = build_router_with_app_state(AppState::unready(
                test_auth().with_api_clients_enabled(enabled),
            ))
            .oneshot(request)
            .await
            .unwrap();
            assert_eq!(response.status(), status, "enabled={enabled}");
        }
    }

    #[tokio::test]
    async fn runtime_routes_report_unavailable_until_runtime_is_ready() {
        for mut request in [
            Request::builder()
                .method(Method::GET)
                .uri("/api/session/slack%3AC123%3A123.456")
                .body(Body::empty())
                .unwrap(),
            Request::builder()
                .method(Method::POST)
                .uri("/api/session/slack%3AC123%3A123.456")
                .header(header::CONTENT_TYPE, "application/json")
                .body(Body::from(r#"{"harness_type":"codex"}"#))
                .unwrap(),
            Request::builder()
                .method(Method::POST)
                .uri("/api/session/slack%3AC123%3A123.456/messages")
                .header(header::CONTENT_TYPE, "application/json")
                .body(Body::from(r#"{"messages":[]}"#))
                .unwrap(),
            Request::builder()
                .method(Method::POST)
                .uri("/api/session/slack%3AC123%3A123.456/execute")
                .header(header::CONTENT_TYPE, "application/json")
                .body(Body::from(r#"{"input_lines":[]}"#))
                .unwrap(),
            Request::builder()
                .method(Method::GET)
                .uri("/api/session/slack%3AC123%3A123.456/events")
                .body(Body::empty())
                .unwrap(),
            Request::builder()
                .method(Method::POST)
                .uri("/api/sandboxes/drain")
                .body(Body::empty())
                .unwrap(),
            Request::builder()
                .method(Method::GET)
                .uri("/api/workflows/schedules")
                .body(Body::empty())
                .unwrap(),
            Request::builder()
                .method(Method::GET)
                .uri("/api/workflows/runs")
                .body(Body::empty())
                .unwrap(),
            Request::builder()
                .method(Method::POST)
                .uri("/api/workflows/runs")
                .header(header::CONTENT_TYPE, "application/json")
                .body(Body::from(r#"{"workflow_name":"echo","input":{}}"#))
                .unwrap(),
            Request::builder()
                .method(Method::GET)
                .uri("/api/workflows/runs/run-1")
                .body(Body::empty())
                .unwrap(),
            Request::builder()
                .method(Method::POST)
                .uri("/api/workflows/runs/run-1/cancel")
                .body(Body::empty())
                .unwrap(),
            Request::builder()
                .method(Method::POST)
                .uri("/api/workflows/events")
                .header(header::CONTENT_TYPE, "application/json")
                .body(Body::from(r#"{"event_name":"test.event","payload":{}}"#))
                .unwrap(),
            Request::builder()
                .method(Method::POST)
                .uri("/api/webhooks/test")
                .body(Body::empty())
                .unwrap(),
        ] {
            request.headers_mut().insert(
                header::AUTHORIZATION,
                format!("Bearer {}", admin_token()).parse().unwrap(),
            );
            let app = build_router_with_app_state(AppState::unready(test_auth()));
            let response = app.oneshot(request).await.unwrap();
            assert_eq!(response.status(), StatusCode::SERVICE_UNAVAILABLE);
        }
    }

    #[test]
    fn mcp_requires_bearer_before_runtime_is_ready() {
        // MCP tests vary public URL configuration through process environment.
        let _lock = crate::mcp::MCP_ENV_LOCK.lock().unwrap();
        tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .unwrap()
            .block_on(async {
                let app = build_router_with_app_state(AppState::unready(test_auth()));

                let response = app
                    .oneshot(
                        Request::builder()
                            .method(Method::POST)
                            .uri("/mcp")
                            .header(header::HOST, "centaur.local")
                            .header(header::CONTENT_TYPE, "application/json")
                            .body(Body::from(
                                r#"{"jsonrpc":"2.0","id":1,"method":"initialize","params":{}}"#,
                            ))
                            .unwrap(),
                    )
                    .await
                    .unwrap();

                assert_eq!(response.status(), StatusCode::UNAUTHORIZED);
                let challenge = response
                    .headers()
                    .get(header::WWW_AUTHENTICATE)
                    .and_then(|value| value.to_str().ok())
                    .unwrap();
                assert!(challenge.contains("Bearer"));
                assert!(challenge.contains(
                    "resource_metadata=\"http://centaur.local/.well-known/oauth-protected-resource/mcp\""
                ));
            });
    }

    /// Messages and executes carry attachments and long transcripts, so these
    /// routes must read bodies past axum's 2 MiB default limit.
    #[tokio::test]
    async fn session_writes_accept_bodies_over_the_default_limit() {
        let pool =
            PgPool::connect_lazy("postgres://postgres:postgres@localhost/centaur_test").unwrap();
        let app = build_router_with_runtime(
            PgSessionStore::new(pool),
            SandboxRuntime::backend(Arc::new(TestBackend::default()), SandboxSpec::new("test")),
        );
        let padding = "x".repeat(3 * 1024 * 1024);

        for (route, field) in [("messages", "messages"), ("execute", "input_lines")] {
            // A well-formed body with the wrong shape: rejecting it as 422 proves
            // the whole body was read and parsed rather than refused as too large.
            let body = json!({ field: padding }).to_string();
            let response = app
                .clone()
                .oneshot(
                    Request::builder()
                        .method("POST")
                        .uri(format!("/api/session/slack%3AC123%3A123.456/{route}"))
                        .header(header::AUTHORIZATION, format!("Bearer {}", admin_token()))
                        .header(header::CONTENT_TYPE, "application/json")
                        .body(Body::from(body))
                        .unwrap(),
                )
                .await
                .unwrap();

            assert_eq!(
                response.status(),
                StatusCode::UNPROCESSABLE_ENTITY,
                "{route}"
            );
        }
    }

    #[tokio::test]
    async fn session_context_exposes_slack_channel_and_thread_ts() {
        let pool =
            PgPool::connect_lazy("postgres://postgres:postgres@localhost/centaur_test").unwrap();
        let app = build_router_with_runtime(
            PgSessionStore::new(pool),
            SandboxRuntime::backend(Arc::new(TestBackend::default()), SandboxSpec::new("test")),
        );

        let response = app
            .oneshot(
                Request::builder()
                    .uri("/api/session/slack%3AC123%3A123.456")
                    .header(header::AUTHORIZATION, format!("Bearer {}", admin_token()))
                    .body(Body::empty())
                    .unwrap(),
            )
            .await
            .unwrap();

        assert_eq!(response.status(), StatusCode::OK);
        let body = to_bytes(response.into_body(), usize::MAX).await.unwrap();
        let body: serde_json::Value = serde_json::from_slice(&body).unwrap();
        assert_eq!(body["thread_key"], "slack:C123:123.456");
        assert_eq!(body["platform"], "slack");
        assert_eq!(body["slack"]["channel_id"], "C123");
        assert_eq!(body["slack"]["thread_ts"], "123.456");
        assert!(body.get("discord").is_none());
        assert!(body.get("linear").is_none());
    }

    #[tokio::test]
    async fn session_context_exposes_discord_guild_channel_and_thread() {
        let pool =
            PgPool::connect_lazy("postgres://postgres:postgres@localhost/centaur_test").unwrap();
        let app = build_router_with_runtime(
            PgSessionStore::new(pool),
            SandboxRuntime::backend(Arc::new(TestBackend::default()), SandboxSpec::new("test")),
        );

        let response = app
            .oneshot(
                Request::builder()
                    .uri("/api/session/discord%3A111%3A222%3A333")
                    .header(header::AUTHORIZATION, format!("Bearer {}", admin_token()))
                    .body(Body::empty())
                    .unwrap(),
            )
            .await
            .unwrap();

        assert_eq!(response.status(), StatusCode::OK);
        let body = to_bytes(response.into_body(), usize::MAX).await.unwrap();
        let body: serde_json::Value = serde_json::from_slice(&body).unwrap();
        assert_eq!(body["thread_key"], "discord:111:222:333");
        assert_eq!(body["platform"], "discord");
        assert_eq!(body["discord"]["guild_id"], "111");
        assert_eq!(body["discord"]["channel_id"], "222");
        assert_eq!(body["discord"]["thread_id"], "333");
        assert!(body.get("slack").is_none());
        assert!(body.get("linear").is_none());
    }

    #[tokio::test]
    async fn session_context_exposes_linear_issue_comment_and_session() {
        let pool =
            PgPool::connect_lazy("postgres://postgres:postgres@localhost/centaur_test").unwrap();
        let app = build_router_with_runtime(
            PgSessionStore::new(pool),
            SandboxRuntime::backend(Arc::new(TestBackend::default()), SandboxSpec::new("test")),
        );

        let response = app
            .oneshot(
                Request::builder()
                    .uri("/api/session/linear%3AISSUE%3Ac%3ACMT%3As%3ASESS")
                    .header(header::AUTHORIZATION, format!("Bearer {}", admin_token()))
                    .body(Body::empty())
                    .unwrap(),
            )
            .await
            .unwrap();

        assert_eq!(response.status(), StatusCode::OK);
        let body = to_bytes(response.into_body(), usize::MAX).await.unwrap();
        let body: serde_json::Value = serde_json::from_slice(&body).unwrap();
        assert_eq!(body["thread_key"], "linear:ISSUE:c:CMT:s:SESS");
        assert_eq!(body["platform"], "linear");
        assert_eq!(body["linear"]["issue_id"], "ISSUE");
        assert_eq!(body["linear"]["comment_id"], "CMT");
        assert_eq!(body["linear"]["agent_session_id"], "SESS");
        assert!(body.get("slack").is_none());
        assert!(body.get("discord").is_none());
    }

    #[tokio::test]
    async fn session_context_exposes_github_repo_number_and_review_comment() {
        let pool =
            PgPool::connect_lazy("postgres://postgres:postgres@localhost/centaur_test").unwrap();
        let app = build_router_with_runtime(
            PgSessionStore::new(pool),
            SandboxRuntime::backend(Arc::new(TestBackend::default()), SandboxSpec::new("test")),
        );

        let response = app
            .oneshot(
                Request::builder()
                    .uri("/api/session/github%3A0xSplits%2Fcentaur%3A704%3Arc%3A99")
                    .header(header::AUTHORIZATION, format!("Bearer {}", admin_token()))
                    .body(Body::empty())
                    .unwrap(),
            )
            .await
            .unwrap();

        assert_eq!(response.status(), StatusCode::OK);
        let body = to_bytes(response.into_body(), usize::MAX).await.unwrap();
        let body: serde_json::Value = serde_json::from_slice(&body).unwrap();
        assert_eq!(body["thread_key"], "github:0xSplits/centaur:704:rc:99");
        assert_eq!(body["platform"], "github");
        assert_eq!(body["github"]["owner"], "0xSplits");
        assert_eq!(body["github"]["repo"], "centaur");
        assert_eq!(body["github"]["number"], 704);
        assert_eq!(body["github"]["kind"], "pr");
        assert_eq!(body["github"]["review_comment_id"], 99);
        assert!(body.get("slack").is_none());
        assert!(body.get("discord").is_none());
        assert!(body.get("linear").is_none());
    }

    #[tokio::test]
    async fn session_context_omits_slack_for_non_slack_thread_key() {
        let pool =
            PgPool::connect_lazy("postgres://postgres:postgres@localhost/centaur_test").unwrap();
        let app = build_router_with_runtime(
            PgSessionStore::new(pool),
            SandboxRuntime::backend(Arc::new(TestBackend::default()), SandboxSpec::new("test")),
        );

        let response = app
            .oneshot(
                Request::builder()
                    .uri("/api/session/cli%3Atest")
                    .header(header::AUTHORIZATION, format!("Bearer {}", admin_token()))
                    .body(Body::empty())
                    .unwrap(),
            )
            .await
            .unwrap();

        assert_eq!(response.status(), StatusCode::OK);
        let body = to_bytes(response.into_body(), usize::MAX).await.unwrap();
        let body: serde_json::Value = serde_json::from_slice(&body).unwrap();
        assert_eq!(body["thread_key"], "cli:test");
        assert_eq!(body["platform"], "unknown");
        assert!(body.get("slack").is_none());
        assert!(body.get("discord").is_none());
        assert!(body.get("linear").is_none());
    }

    #[tokio::test]
    async fn principal_session_authorization_across_two_users_and_shared() {
        use crate::auth::{SANDBOX_TOKEN_AUDIENCE, SANDBOX_TOKEN_ISSUER};
        use crate::console::sandbox::SandboxJwtConfig;
        use crate::console_session::ConsoleSessionConfig;
        use centaur_console_db::oid;
        use centaur_iron_control::{IronControlClient, SessionRegistrar};
        use centaur_session_core::{HarnessType, ThreadKey};
        use centaur_session_runtime::SessionRuntime;
        use jsonwebtoken::{Algorithm, EncodingKey, Header, encode};

        let Ok(session_url) = std::env::var("SESSION_RUNTIME_TEST_DATABASE_URL") else {
            return;
        };
        let Ok(console_url) = std::env::var("CONSOLE_DB_TEST_DATABASE_URL") else {
            return;
        };
        let store = PgSessionStore::connect(&session_url).await.unwrap();
        store
            .run_migrations(centaur_session_sqlx::TextSearchBackend::Postgres)
            .await
            .unwrap();
        let pool = PgPool::connect(&console_url).await.unwrap();
        let admin = centaur_console_db::system_user_id(&pool).await.unwrap();

        let seed_principal_and_proxy =
            |kind: &'static str,
             foreign_id: Option<String>,
             name: String,
             user_email: Option<String>| {
                let pool = pool.clone();
                async move {
                    let console_user_id: Option<i64> = match user_email {
                        Some(email) => Some(
                            sqlx::query_scalar(
                                "INSERT INTO users (email, status, created_at, updated_at)
                                 VALUES ($1, 'active', now(), now()) RETURNING id",
                            )
                            .bind(&email)
                            .fetch_one(&pool)
                            .await
                            .unwrap(),
                        ),
                        None => None,
                    };
                    let pid: i64 = sqlx::query_scalar(
                        "INSERT INTO principals (kind, foreign_id, console_user_id, created_by_id, created_at, updated_at)
                         VALUES ($1, $2, $3, $4, now(), now()) RETURNING id",
                    )
                    .bind(kind)
                    .bind(&foreign_id)
                    .bind(console_user_id)
                    .bind(admin)
                    .fetch_one(&pool)
                    .await
                    .unwrap();
                    let proxy_id: i64 = sqlx::query_scalar(
                        "INSERT INTO proxies (name, bearer_token_hash, principal_id, created_at, updated_at)
                         VALUES ($1, $2, $3, now(), now()) RETURNING id",
                    )
                    .bind(&name)
                    .bind(format!("hash-{name}"))
                    .bind(pid)
                    .fetch_one(&pool)
                    .await
                    .unwrap();
                    (oid("prn", pid), oid("prx", proxy_id), name)
                }
            };

        let u = uuid::Uuid::new_v4();
        let (prn_alpha, prx_alpha, sb_alpha) = seed_principal_and_proxy(
            "user",
            None,
            format!("sb-alpha-{u}"),
            Some(format!("alpha-{u}@example.org")),
        )
        .await;
        let (prn_beta, prx_beta, sb_beta) = seed_principal_and_proxy(
            "user",
            None,
            format!("sb-beta-{u}"),
            Some(format!("beta-{u}@example.org")),
        )
        .await;
        let (prn_shared, prx_shared, sb_shared) = seed_principal_and_proxy(
            "slack_channel",
            Some(format!("slack-chan-shared-{u}")),
            format!("sb-shared-{u}"),
            None,
        )
        .await;

        let mint_sandbox = |prn: &str, prx: &str, sb: &str| {
            let now = time::OffsetDateTime::now_utc().unix_timestamp();
            encode(
                &Header::new(Algorithm::HS256),
                &json!({
                    "iss": SANDBOX_TOKEN_ISSUER,
                    "aud": SANDBOX_TOKEN_AUDIENCE,
                    "sub": prn,
                    "sandbox_id": sb,
                    "proxy_id": prx,
                    "iat": now,
                    "exp": now + 600,
                    "capabilities": ["sessions.read", "sessions.write", "sessions.sandbox_release"],
                }),
                &EncodingKey::from_secret(b"test-jwt-secret").unwrap(),
            )
            .unwrap()
        };

        let tok_alpha = mint_sandbox(&prn_alpha, &prx_alpha, &sb_alpha);
        let tok_beta = mint_sandbox(&prn_beta, &prx_beta, &sb_beta);
        let tok_shared = mint_sandbox(&prn_shared, &prx_shared, &sb_shared);

        let suffix_ts = u.as_u128() % 100000;
        let key_alpha = ThreadKey::parse(format!("slack:T1:DALPHA:100.{suffix_ts}")).unwrap();
        let key_beta = ThreadKey::parse(format!("slack:T1:DBETA:100.{suffix_ts}")).unwrap();
        let key_shared = ThreadKey::parse(format!("slack:T1:CSHARED:100.{suffix_ts}")).unwrap();
        for (key, owner) in [
            (&key_alpha, &prn_alpha),
            (&key_beta, &prn_beta),
            (&key_shared, &prn_shared),
        ] {
            store
                .create_or_get_session(
                    key,
                    &HarnessType::Codex,
                    None,
                    json!({}),
                    Default::default(),
                )
                .await
                .unwrap();
            store
                .set_iron_control_principal(key, Some(owner))
                .await
                .unwrap();
        }

        let registrar = SessionRegistrar::new(IronControlClient::new(pool.clone()));
        let runtime = SessionRuntime::new(
            store.clone(),
            SandboxRuntime::backend(Arc::new(TestBackend::default()), SandboxSpec::new("test")),
            registrar,
        );
        let console_cfg = ConsoleSessionConfig::from_settings(
            Some(
                "test-only-console-session-secret-000000000000000000000000000000000000000000000000",
            ),
            Some("https://console.example.test"),
        )
        .unwrap()
        .unwrap()
        .with_sandbox_jwt(
            SandboxJwtConfig::new(
                "test-jwt-secret",
                SANDBOX_TOKEN_AUDIENCE,
                SANDBOX_TOKEN_ISSUER,
            )
            .unwrap(),
        );
        let app = build_router_with_app_state(
            AppState::ready_with_pool(runtime, None, Some(store.pool().clone()), test_auth())
                .with_console_db(pool.clone())
                .with_console_session(console_cfg),
        );

        let call = async |method: Method,
                          uri: &str,
                          token: &str,
                          body: Option<Value>,
                          host: Option<&str>| {
            let mut b = Request::builder()
                .method(method)
                .uri(uri)
                .header(header::AUTHORIZATION, format!("Bearer {token}"));
            if let Some(h) = host {
                b = b.header(header::HOST, h);
            }
            if body.is_some() {
                b = b.header(header::CONTENT_TYPE, "application/json");
            }
            let req = b
                .body(Body::from(body.map(|v| v.to_string()).unwrap_or_default()))
                .unwrap();
            app.clone().oneshot(req).await.unwrap().status()
        };

        // Owner and shared principal can read, stream, interrupt, and release their own sessions.
        assert_eq!(
            call(
                Method::GET,
                &format!("/api/session/{key_alpha}"),
                &tok_alpha,
                None,
                None
            )
            .await,
            StatusCode::OK
        );
        assert_eq!(
            call(
                Method::GET,
                &format!("/api/session/{key_alpha}/events"),
                &tok_alpha,
                None,
                None
            )
            .await,
            StatusCode::OK
        );
        assert_eq!(
            call(
                Method::GET,
                &format!("/api/session/{key_alpha}/user-input"),
                &tok_alpha,
                None,
                None
            )
            .await,
            StatusCode::OK
        );
        assert_ne!(
            call(
                Method::POST,
                &format!("/api/session/{key_alpha}/interrupt"),
                &tok_alpha,
                Some(json!({"reason": "stop"})),
                None
            )
            .await,
            StatusCode::FORBIDDEN
        );
        assert_ne!(
            call(
                Method::DELETE,
                &format!("/api/session/{key_alpha}/sandbox"),
                &tok_alpha,
                None,
                None
            )
            .await,
            StatusCode::FORBIDDEN
        );
        assert_eq!(
            call(
                Method::GET,
                &format!("/api/session/{key_shared}"),
                &tok_shared,
                None,
                None
            )
            .await,
            StatusCode::OK
        );
        assert_eq!(
            call(
                Method::GET,
                &format!("/api/session/{key_shared}/events"),
                &tok_shared,
                None,
                None
            )
            .await,
            StatusCode::OK
        );

        // Cross-user (beta -> alpha, alpha -> beta, alpha -> shared) denied on all session routes.
        let msg = json!({"messages":[{"role":"user","parts":[{"type":"text","text":"hi"}]}]});
        let exec = json!({"input_lines":["hi"]});
        for (actor_tok, target_key, label) in [
            (&tok_beta, &key_alpha, "beta->alpha"),
            (&tok_alpha, &key_beta, "alpha->beta"),
            (&tok_alpha, &key_shared, "alpha->shared"),
        ] {
            for (method, suffix, body) in [
                (Method::GET, "", None),
                (Method::GET, "/events", None),
                (Method::GET, "/user-input", None),
                (Method::POST, "", Some(json!({"harness_type": "codex"}))),
                (Method::POST, "/messages", Some(msg.clone())),
                (Method::POST, "/execute", Some(exec.clone())),
                (Method::POST, "/interrupt", Some(json!({"reason": "stop"}))),
                (Method::DELETE, "/sandbox", None),
            ] {
                let status = call(
                    method.clone(),
                    &format!("/api/session/{target_key}{suffix}"),
                    actor_tok,
                    body,
                    None,
                )
                .await;
                assert_eq!(
                    status,
                    StatusCode::FORBIDDEN,
                    "expected 403 for {label} {method} {suffix}, got {status}"
                );
            }
        }

        // Principal tokens cannot use ApiClient-only list or transcript endpoints on internal host.
        assert_eq!(
            call(
                Method::GET,
                "/api/sessions?view=all_active",
                &tok_alpha,
                None,
                None
            )
            .await,
            StatusCode::FORBIDDEN
        );
        assert_eq!(
            call(
                Method::GET,
                &format!("/api/session/{key_alpha}/transcript"),
                &tok_alpha,
                None,
                None
            )
            .await,
            StatusCode::FORBIDDEN
        );

        // Public Console host does not expose /api/sessions or /api/session/* (404 before auth).
        assert_eq!(
            call(
                Method::GET,
                "/api/sessions?view=all_active",
                &tok_alpha,
                None,
                Some("console.example.test")
            )
            .await,
            StatusCode::NOT_FOUND
        );
        assert_eq!(
            call(
                Method::GET,
                &format!("/api/session/{key_alpha}"),
                &tok_alpha,
                None,
                Some("console.example.test")
            )
            .await,
            StatusCode::NOT_FOUND
        );

        // Principal token cannot create a nonexistent session.
        assert_eq!(
            call(
                Method::POST,
                &format!("/api/session/slack:T1:DNEW:999.{suffix_ts}"),
                &tok_alpha,
                Some(json!({"harness_type": "codex"})),
                None
            )
            .await,
            StatusCode::NOT_FOUND
        );

        sqlx::query("DELETE FROM sessions WHERE thread_key = ANY($1)")
            .bind([key_alpha.as_str(), key_beta.as_str(), key_shared.as_str()])
            .execute(store.pool())
            .await
            .unwrap();
    }

    #[tokio::test]
    async fn api_client_session_authorization_shared_principal_slack_and_revocation() {
        use crate::console_session::ConsoleSessionConfig;
        use centaur_console_db::areas::admin::{ChannelPolicy, create_api_client};
        use centaur_console_db::oid;
        use centaur_iron_control::{IronControlClient, SessionRegistrar};
        use centaur_session_core::{HarnessType, ThreadKey};
        use centaur_session_runtime::SessionRuntime;
        use futures_util::StreamExt;
        use sha2::{Digest, Sha256};

        let Ok(session_url) = std::env::var("SESSION_RUNTIME_TEST_DATABASE_URL") else {
            return;
        };
        let Ok(console_url) = std::env::var("CONSOLE_DB_TEST_DATABASE_URL") else {
            return;
        };
        let store = PgSessionStore::connect(&session_url).await.unwrap();
        store
            .run_migrations(centaur_session_sqlx::TextSearchBackend::Postgres)
            .await
            .unwrap();
        let pool = PgPool::connect(&console_url).await.unwrap();
        let admin = centaur_console_db::system_user_id(&pool).await.unwrap();
        let u = uuid::Uuid::new_v4();

        let seed_principal = |kind: &'static str, foreign_id: String| {
            let pool = pool.clone();
            async move {
                let id: i64 = sqlx::query_scalar(
                    "INSERT INTO principals (kind, foreign_id, created_by_id, created_at, updated_at)
                     VALUES ($1, $2, $3, now(), now()) RETURNING id",
                )
                .bind(kind)
                .bind(&foreign_id)
                .bind(admin)
                .fetch_one(&pool)
                .await
                .unwrap();
                (id, oid("prn", id))
            }
        };

        let (pid_shared_a, prn_shared_a) =
            seed_principal("workflow", format!("service-shared-a-{u}")).await;
        let (pid_backup_a, prn_backup_a) =
            seed_principal("workflow", format!("service-backup-a-{u}")).await;
        let (pid_shared_b, _prn_shared_b) =
            seed_principal("workflow", format!("service-shared-b-{u}")).await;

        let chan_suffix = format!("{:06X}", (u.as_u128() % 0xFF_FFFF) as u32);
        let allowed_chan = format!("C1{chan_suffix}");
        let denied_chan = format!("C2{chan_suffix}");
        let seed_channel = |cid: String, cname: &'static str| {
            let pool = pool.clone();
            async move {
                let id: i64 = sqlx::query_scalar(
                    "INSERT INTO principals (kind, foreign_id, slack_team_id, slack_channel_id, created_by_id, created_at, updated_at)
                     VALUES ('slack_channel', 'slack-channel-t12345678-' || lower($1), 'T12345678', $1, $2, now(), now()) RETURNING id",
                )
                .bind(&cid)
                .bind(admin)
                .fetch_one(&pool)
                .await
                .unwrap();
                sqlx::query(
                    "INSERT INTO slack_bot_channels
                     (team_id, channel_id, name, bot_user_id, private, active, archived, is_member, ext_shared, created_at, updated_at, last_seen_at)
                     VALUES ('T12345678', $1, $2, 'UBOT', false, true, false, true, false, now(), now(), now())",
                )
                .bind(&cid)
                .bind(cname)
                .execute(&pool)
                .await
                .unwrap();
                oid("prn", id)
            }
        };
        let prn_chan_allowed = seed_channel(allowed_chan.clone(), "allowed-pub").await;
        let prn_chan_denied = seed_channel(denied_chan.clone(), "denied-pub").await;

        let scopes = vec!["sessions:read".to_owned(), "sessions:write".to_owned()];
        let allowed_prefixes = vec![format!("slack:T12345678:{allowed_chan}:")];
        let sec_a = format!("sec-a-{u}");
        let sec_b = format!("sec-b-{u}");
        let id_a = create_api_client(
            &pool,
            &format!("client-a-{u}"),
            &scopes,
            ChannelPolicy {
                prefixes: Some(&allowed_prefixes),
                joined: None,
                roles: None,
                ids: None,
            },
            admin,
            &hex::encode(Sha256::digest(&sec_a)),
            Some(pid_shared_a),
        )
        .await
        .unwrap();
        let id_b = create_api_client(
            &pool,
            &format!("client-b-{u}"),
            &scopes,
            ChannelPolicy::default(),
            admin,
            &hex::encode(Sha256::digest(&sec_b)),
            Some(pid_shared_b),
        )
        .await
        .unwrap();
        sqlx::query(
            "INSERT INTO api_client_principals (api_client_id, principal_id, created_at, updated_at)
             VALUES ($1, $2, now(), now())",
        )
        .bind(id_a)
        .bind(pid_backup_a)
        .execute(&pool)
        .await
        .unwrap();
        let client_a_id = oid("acl", id_a);
        let client_b_id = oid("acl", id_b);

        let registrar = SessionRegistrar::new(IronControlClient::new(pool.clone()));
        let (brain, server) = signed_test_brain().await;
        let runtime = SessionRuntime::new(
            store.clone(),
            SandboxRuntime::backend(Arc::new(TestBackend::default()), SandboxSpec::new("test")),
            registrar,
        )
        .with_brain(Some(Arc::new(brain)));
        let console_cfg = ConsoleSessionConfig::from_settings(
            Some(
                "test-only-console-session-secret-000000000000000000000000000000000000000000000000",
            ),
            Some("https://console.example.test"),
        )
        .unwrap()
        .unwrap();
        let app = build_router_with_app_state(
            AppState::ready_with_pool(runtime, None, Some(store.pool().clone()), test_auth())
                .with_console_db(pool.clone())
                .with_console_session(console_cfg),
        );

        let mint_token = async |client_id: &str, secret: &str| {
            let body = format!(
                "grant_type=client_credentials&client_id={client_id}&client_secret={secret}&scope=sessions%3Aread+sessions%3Awrite"
            );
            let req = Request::builder()
                .method(Method::POST)
                .uri("/oauth/token")
                .header(header::CONTENT_TYPE, "application/x-www-form-urlencoded")
                .body(Body::from(body))
                .unwrap();
            let resp = app.clone().oneshot(req).await.unwrap();
            assert_eq!(resp.status(), StatusCode::OK);
            let bytes = to_bytes(resp.into_body(), usize::MAX).await.unwrap();
            let v: Value = serde_json::from_slice(&bytes).unwrap();
            v["access_token"].as_str().unwrap().to_owned()
        };

        let tok_a = mint_token(&client_a_id, &sec_a).await;
        let tok_b = mint_token(&client_b_id, &sec_b).await;

        let send = async |method: Method,
                          uri: &str,
                          token: &str,
                          body: Option<Value>,
                          host: Option<&str>| {
            let mut b = Request::builder()
                .method(method)
                .uri(uri)
                .header(header::AUTHORIZATION, format!("Bearer {token}"));
            if let Some(h) = host {
                b = b.header(header::HOST, h);
            }
            if body.is_some() {
                b = b.header(header::CONTENT_TYPE, "application/json");
            }
            let req = b
                .body(Body::from(body.map(|v| v.to_string()).unwrap_or_default()))
                .unwrap();
            app.clone().oneshot(req).await.unwrap()
        };

        let reader_email = format!("reader-{u}@example.org");
        sqlx::query(
            "INSERT INTO users (email, status, created_at, updated_at)
             VALUES ($1, 'active', now(), now())",
        )
        .bind(&reader_email)
        .execute(&pool)
        .await
        .unwrap();
        let reader_q = urlencoding::encode(&reader_email);

        // 1. Positive multi-principal & shared-principal coverage: default principal selection,
        // explicit secondary principal selection, unattached principal rejection, cursor pagination
        // on view=my, read, transcript, stream, write, interrupt, and sandbox release.
        let key_a = format!("api:{client_a_id}:t1");
        let resp = send(
            Method::POST,
            &format!("/api/session/{key_a}"),
            &tok_a,
            Some(json!({
                "harness_type": "nanocode",
                "metadata": {"owner_email": reader_email},
            })),
            None,
        )
        .await;
        assert_eq!(
            resp.status(),
            StatusCode::OK,
            "default principal selection should succeed"
        );
        let created_a: Value =
            serde_json::from_slice(&to_bytes(resp.into_body(), usize::MAX).await.unwrap()).unwrap();
        assert_eq!(
            created_a["iron_control_principal"].as_str(),
            Some(prn_shared_a.as_str()),
            "default principal should bind session to client default principal: {created_a}"
        );

        let key_a_backup = format!("api:{client_a_id}:t2");
        let resp_backup = send(
            Method::POST,
            &format!("/api/session/{key_a_backup}"),
            &tok_a,
            Some(json!({
                "harness_type": "nanocode",
                "principal": prn_backup_a,
                "metadata": {"owner_email": reader_email},
            })),
            None,
        )
        .await;
        assert_eq!(
            resp_backup.status(),
            StatusCode::OK,
            "explicit attached principal selection should succeed"
        );

        let resp_unattached = send(
            Method::POST,
            &format!("/api/session/api:{client_a_id}:t-unattached"),
            &tok_a,
            Some(json!({
                "harness_type": "nanocode",
                "principal": oid("prn", pid_shared_b),
            })),
            None,
        )
        .await;
        assert_eq!(
            resp_unattached.status(),
            StatusCode::FORBIDDEN,
            "unattached principal must be rejected"
        );

        // Paginated view=my traversal (limit=1 + next_cursor) returns both native sessions.
        let page1 = send(
            Method::GET,
            &format!("/api/sessions?view=my&user_email={reader_q}&limit=1"),
            &tok_a,
            None,
            None,
        )
        .await;
        assert_eq!(page1.status(), StatusCode::OK);
        let page1_json: Value =
            serde_json::from_slice(&to_bytes(page1.into_body(), usize::MAX).await.unwrap())
                .unwrap();
        let p1_rows = page1_json["sessions"].as_array().unwrap();
        assert_eq!(
            p1_rows.len(),
            1,
            "limit=1 must return one session: {page1_json}"
        );
        let cursor = page1_json["next_cursor"]
            .as_str()
            .expect("expected next_cursor on paginated view=my");
        let page2 = send(
            Method::GET,
            &format!(
                "/api/sessions?view=my&user_email={reader_q}&limit=1&cursor={}",
                urlencoding::encode(cursor)
            ),
            &tok_a,
            None,
            None,
        )
        .await;
        assert_eq!(page2.status(), StatusCode::OK);
        let page2_json: Value =
            serde_json::from_slice(&to_bytes(page2.into_body(), usize::MAX).await.unwrap())
                .unwrap();
        let paged_keys: Vec<&str> = p1_rows
            .iter()
            .chain(page2_json["sessions"].as_array().unwrap().iter())
            .filter_map(|s| s["thread_key"].as_str())
            .collect();
        assert!(
            paged_keys.contains(&key_a.as_str()),
            "default-principal native session missing from paginated view=my: {paged_keys:?}"
        );
        assert!(
            paged_keys.contains(&key_a_backup.as_str()),
            "secondary-principal native session missing from paginated view=my: {paged_keys:?}"
        );

        assert_eq!(
            send(
                Method::GET,
                &format!("/api/session/{key_a}"),
                &tok_a,
                None,
                None
            )
            .await
            .status(),
            StatusCode::OK
        );
        assert_eq!(
            send(
                Method::GET,
                &format!("/api/session/{key_a}/transcript"),
                &tok_a,
                None,
                None
            )
            .await
            .status(),
            StatusCode::OK
        );
        assert_eq!(
            send(
                Method::GET,
                &format!("/api/session/{key_a}/user-input"),
                &tok_a,
                None,
                None
            )
            .await
            .status(),
            StatusCode::OK
        );
        let msg = json!({"messages":[{"role":"user","parts":[{"type":"text","text":"hello"}]}]});
        assert_ne!(
            send(
                Method::POST,
                &format!("/api/session/{key_a}/messages"),
                &tok_a,
                Some(msg.clone()),
                None
            )
            .await
            .status(),
            StatusCode::FORBIDDEN
        );
        assert_ne!(
            send(
                Method::POST,
                &format!("/api/session/{key_a}/interrupt"),
                &tok_a,
                Some(json!({"reason": "stop"})),
                None
            )
            .await
            .status(),
            StatusCode::FORBIDDEN
        );
        assert_ne!(
            send(
                Method::DELETE,
                &format!("/api/session/{key_a}/sandbox"),
                &tok_a,
                None,
                None
            )
            .await
            .status(),
            StatusCode::FORBIDDEN
        );

        // 2. Host routing: public Console host returns 404 on /api/sessions & /api/session/* even with valid ApiClient bearer.
        assert_eq!(
            send(
                Method::GET,
                "/api/sessions?view=all_active",
                &tok_a,
                None,
                Some("console.example.test")
            )
            .await
            .status(),
            StatusCode::NOT_FOUND
        );
        assert_eq!(
            send(
                Method::GET,
                &format!("/api/session/{key_a}"),
                &tok_a,
                None,
                Some("console.example.test")
            )
            .await
            .status(),
            StatusCode::NOT_FOUND
        );

        // 3. Positive & negative Slack channel permission coverage.
        let slack_allowed = format!("slack:T12345678:{allowed_chan}:1700000001.000100");
        let slack_denied = format!("slack:T12345678:{denied_chan}:1700000001.000200");
        for (sk, prn) in [
            (&slack_allowed, &prn_chan_allowed),
            (&slack_denied, &prn_chan_denied),
        ] {
            let tk = ThreadKey::parse(sk).unwrap();
            store
                .create_or_get_session(
                    &tk,
                    &HarnessType::Nanocode,
                    None,
                    json!({}),
                    Default::default(),
                )
                .await
                .unwrap();
            store
                .set_iron_control_principal(&tk, Some(prn))
                .await
                .unwrap();
        }
        let list_all = send(
            Method::GET,
            "/api/sessions?view=all_active",
            &tok_a,
            None,
            None,
        )
        .await;
        assert_eq!(list_all.status(), StatusCode::OK);
        let list_all_json: Value =
            serde_json::from_slice(&to_bytes(list_all.into_body(), usize::MAX).await.unwrap())
                .unwrap();
        let all_keys: Vec<&str> = list_all_json["sessions"]
            .as_array()
            .unwrap()
            .iter()
            .filter_map(|s| s["thread_key"].as_str())
            .collect();
        assert!(
            all_keys.contains(&slack_allowed.as_str()),
            "allowed Slack channel missing: {all_keys:?}"
        );
        assert!(
            !all_keys.contains(&slack_denied.as_str()),
            "ungranted Slack channel leaked: {all_keys:?}"
        );

        assert_eq!(
            send(
                Method::GET,
                &format!("/api/session/{slack_allowed}"),
                &tok_a,
                None,
                None
            )
            .await
            .status(),
            StatusCode::OK
        );
        assert_eq!(
            send(
                Method::GET,
                &format!("/api/session/{slack_allowed}/transcript"),
                &tok_a,
                None,
                None
            )
            .await
            .status(),
            StatusCode::OK
        );
        assert_eq!(
            send(
                Method::GET,
                &format!("/api/session/{slack_allowed}/events"),
                &tok_a,
                None,
                None
            )
            .await
            .status(),
            StatusCode::OK
        );
        assert_eq!(
            send(
                Method::POST,
                &format!("/api/session/{slack_allowed}"),
                &tok_a,
                Some(json!({"harness_type": "nanocode"})),
                None
            )
            .await
            .status(),
            StatusCode::OK
        );
        assert_ne!(
            send(
                Method::POST,
                &format!("/api/session/{slack_allowed}/messages"),
                &tok_a,
                Some(msg.clone()),
                None
            )
            .await
            .status(),
            StatusCode::FORBIDDEN
        );
        assert_ne!(
            send(
                Method::POST,
                &format!("/api/session/{slack_allowed}/interrupt"),
                &tok_a,
                Some(json!({"reason": "stop"})),
                None
            )
            .await
            .status(),
            StatusCode::FORBIDDEN
        );

        for (method, suffix, body) in [
            (Method::GET, "", None),
            (Method::GET, "/transcript", None),
            (Method::GET, "/events", None),
            (Method::POST, "", Some(json!({"harness_type": "nanocode"}))),
            (Method::POST, "/messages", Some(msg.clone())),
            (Method::POST, "/interrupt", Some(json!({"reason": "stop"}))),
        ] {
            assert_eq!(
                send(
                    method,
                    &format!("/api/session/{slack_denied}{suffix}"),
                    &tok_a,
                    body,
                    None
                )
                .await
                .status(),
                StatusCode::FORBIDDEN,
                "ungranted Slack channel must be denied on {suffix}"
            );
        }

        // 4. Cross-client isolation: client_b cannot see or touch client_a's native session.
        assert_eq!(
            send(
                Method::GET,
                &format!("/api/session/{key_a}"),
                &tok_b,
                None,
                None
            )
            .await
            .status(),
            StatusCode::FORBIDDEN
        );
        assert_eq!(
            send(
                Method::POST,
                &format!("/api/session/{key_a}/messages"),
                &tok_b,
                Some(msg.clone()),
                None
            )
            .await
            .status(),
            StatusCode::FORBIDDEN
        );
        let list_b = send(
            Method::GET,
            &format!("/api/sessions?view=my&user_email={reader_q}"),
            &tok_b,
            None,
            None,
        )
        .await;
        assert_eq!(list_b.status(), StatusCode::OK);
        let list_b_json: Value =
            serde_json::from_slice(&to_bytes(list_b.into_body(), usize::MAX).await.unwrap())
                .unwrap();
        assert!(
            !list_b_json["sessions"]
                .as_array()
                .unwrap()
                .iter()
                .any(|s| s["thread_key"] == key_a)
        );

        // 5. Open SSE stream on client_a's native session, then detach prn_shared_a -> live revocation!
        let sse_resp = send(
            Method::GET,
            &format!("/api/session/{key_a}/events"),
            &tok_a,
            None,
            None,
        )
        .await;
        assert_eq!(sse_resp.status(), StatusCode::OK);
        let mut stream = sse_resp.into_body().into_data_stream();

        sqlx::query(
            "DELETE FROM api_client_principals WHERE api_client_id = $1 AND principal_id = $2",
        )
        .bind(id_a)
        .bind(pid_shared_a)
        .execute(&pool)
        .await
        .unwrap();

        let mut saw_stream_error = false;
        let ended = tokio::time::timeout(std::time::Duration::from_secs(5), async {
            while let Some(chunk) = stream.next().await {
                match chunk {
                    Ok(bytes) => {
                        if String::from_utf8_lossy(&bytes).contains("session.stream_error") {
                            saw_stream_error = true;
                        }
                    }
                    Err(_) => {
                        saw_stream_error = true;
                        break;
                    }
                }
            }
            saw_stream_error
        })
        .await
        .expect("detached principal did not terminate open api:* SSE stream");
        assert!(
            ended,
            "open api:* SSE stream must emit session.stream_error and terminate on principal detach"
        );

        // All subsequent calls on the detached session are denied (and no 409 PrincipalConflict leak).
        for (method, suffix, body) in [
            (Method::GET, "", None),
            (Method::GET, "/transcript", None),
            (Method::GET, "/events", None),
            (Method::GET, "/user-input", None),
            (
                Method::POST,
                "",
                Some(json!({"harness_type": "nanocode", "principal": prn_backup_a})),
            ),
            (Method::POST, "/messages", Some(msg)),
            (Method::POST, "/interrupt", Some(json!({"reason": "stop"}))),
            (Method::DELETE, "/sandbox", None),
        ] {
            let status = send(
                method.clone(),
                &format!("/api/session/{key_a}{suffix}"),
                &tok_a,
                body,
                None,
            )
            .await
            .status();
            assert_eq!(
                status,
                StatusCode::FORBIDDEN,
                "detached principal must be 403 on {method} {suffix}, got {status}"
            );
        }

        let list_after = send(
            Method::GET,
            &format!("/api/sessions?view=my&user_email={reader_q}"),
            &tok_a,
            None,
            None,
        )
        .await;
        assert_eq!(list_after.status(), StatusCode::OK);
        let list_after_json: Value =
            serde_json::from_slice(&to_bytes(list_after.into_body(), usize::MAX).await.unwrap())
                .unwrap();
        assert!(
            !list_after_json["sessions"]
                .as_array()
                .unwrap()
                .iter()
                .any(|s| s["thread_key"] == key_a),
            "detached native session must be filtered from GET /api/sessions: {list_after_json}"
        );
        // Remaining attached principal session stays accessible and listed.
        assert!(
            list_after_json["sessions"]
                .as_array()
                .unwrap()
                .iter()
                .any(|s| s["thread_key"] == key_a_backup),
            "still-attached secondary principal session must remain listed: {list_after_json}"
        );
        assert_eq!(
            send(
                Method::GET,
                &format!("/api/session/{key_a_backup}"),
                &tok_a,
                None,
                None
            )
            .await
            .status(),
            StatusCode::OK
        );

        sqlx::query(
            "DELETE FROM slack_bot_channels WHERE team_id = 'T12345678' AND channel_id = ANY($1)",
        )
        .bind([allowed_chan.as_str(), denied_chan.as_str()])
        .execute(&pool)
        .await
        .unwrap();
        sqlx::query("DELETE FROM sessions WHERE thread_key = ANY($1)")
            .bind([
                key_a.as_str(),
                key_a_backup.as_str(),
                slack_allowed.as_str(),
                slack_denied.as_str(),
            ])
            .execute(store.pool())
            .await
            .unwrap();
        server.abort();
    }

    #[derive(Default)]
    pub(super) struct TestBackend {
        next_id: AtomicU64,
    }

    #[async_trait]
    impl SandboxBackend for TestBackend {
        fn name(&self) -> &'static str {
            "test"
        }

        async fn create(&self, _spec: SandboxSpec) -> SandboxResult<SandboxHandle> {
            let id = self.next_id.fetch_add(1, Ordering::Relaxed) + 1;
            Ok(SandboxHandle::new(
                SandboxId::new(format!("test-{id}")),
                self.name(),
            ))
        }

        async fn open_io(&self, _id: &SandboxId) -> SandboxResult<SandboxIo> {
            unreachable!("router construction should not open sandbox I/O")
        }

        async fn status(&self, _id: &SandboxId) -> SandboxResult<SandboxStatus> {
            Ok(SandboxStatus::Running)
        }

        async fn observe(&self, id: &SandboxId) -> SandboxResult<ObservedSandbox> {
            Ok(ObservedSandbox::new(
                id.clone(),
                self.name(),
                SandboxStatus::Running,
            ))
        }

        async fn list_observed(&self) -> SandboxResult<Vec<ObservedSandbox>> {
            Ok(Vec::new())
        }

        async fn stop(&self, _id: &SandboxId) -> SandboxResult<()> {
            Ok(())
        }

        async fn pause(&self, _id: &SandboxId) -> SandboxResult<()> {
            Err(SandboxError::Unsupported {
                backend: self.name(),
                operation: "pause",
            })
        }

        async fn resume(&self, _id: &SandboxId) -> SandboxResult<()> {
            Err(SandboxError::Unsupported {
                backend: self.name(),
                operation: "resume",
            })
        }
    }
}

mod user_settings;

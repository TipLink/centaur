//! API clients that act for a verified person, through the real router.

use std::{
    sync::{Arc, Mutex},
    time::Duration,
};

use axum::{
    Json, Router,
    body::{Body, to_bytes},
    extract::Path,
    http::{Method, Request, StatusCode, Uri, header},
    response::IntoResponse,
    routing::{get, post},
};
use centaur_codemode_protocol::token::{TurnTokenSigner, TurnTokenVerifier, testing::pair};
use centaur_console_db::{
    areas::admin::{ChannelPolicy, attach_api_client_principal, create_api_client},
    decode_oid, oid,
};
use centaur_iron_control::{IronControlClient, SessionRegistrar};
use centaur_sandbox_core::SandboxSpec;
use centaur_session_core::{HarnessType, ThreadKey};
use centaur_session_runtime::{BrainClient, SandboxRuntime, SessionRuntime};
use centaur_session_sqlx::PgSessionStore;
use jsonwebtoken::Algorithm;
use serde_json::{Value, json};
use sha2::{Digest, Sha256};
use sqlx::{Connection, PgConnection, PgPool, postgres::PgConnectOptions};
use tower::ServiceExt;

use crate::{
    ApiAuthConfig, AppState, SessionAdmission, build_router_with_app_state,
    user_assertion::tests::TestIssuer,
};

const TEAM: &str = "T12345678";
const OK: StatusCode = StatusCode::OK;
const UNAUTHORIZED: StatusCode = StatusCode::UNAUTHORIZED;
const FORBIDDEN: StatusCode = StatusCode::FORBIDDEN;
const ACCOUNT_AUTHORIZATION: &str = "x-centaur-account-authorization";
const ACCOUNT_ASSERTION: &str = "x-centaur-account-assertion";

#[derive(Clone)]
struct Person {
    email: String,
    slack: String,
    principal: String,
}

struct Fixture {
    state: AppState,
    app: Router,
    store: PgSessionStore,
    console: PgPool,
    issuer: TestIssuer,
    /// A delegating client and a machine client: their IDs and access tokens.
    client: (String, String),
    machine: (String, String),
    shared_principal: String,
    channel: String,
    channel_principal: String,
    slack_key: String,
    ada: Person,
    grace: Person,
    /// Requests the Brain received, as (path suffix, body).
    brain: Arc<Mutex<Vec<(String, Value)>>>,
    questions: Arc<Mutex<Vec<Value>>>,
    approvals: Arc<Mutex<Vec<Value>>>,
    choices: Arc<Mutex<Vec<Value>>>,
    status: Arc<Mutex<Value>>,
    grants: TurnTokenVerifier,
    suffix: String,
}

/// A Console database of its own: other tests count every public channel in the
/// shared one. Sessions stay shared, so its object IDs must not repeat.
pub(crate) async fn private_console(url: &str, id: &uuid::Uuid) -> PgPool {
    let name = format!("delegation_{}", id.simple());
    let mut server = PgConnection::connect(url).await.unwrap();
    sqlx::raw_sql(sqlx::AssertSqlSafe(format!(
        "CREATE DATABASE {name} TEMPLATE template0"
    )))
    .execute(&mut server)
    .await
    .unwrap();
    let options = url.parse::<PgConnectOptions>().unwrap();
    let pool = PgPool::connect_with(options.database(&name)).await.unwrap();
    centaur_console_db::migrate(&pool).await.unwrap();
    sqlx::query("SELECT setval('principals_id_seq', $1), setval('api_clients_id_seq', $1)")
        .bind(i64::from(id.as_fields().0) + 1_000_000)
        .execute(&pool)
        .await
        .unwrap();
    pool
}

async fn person(pool: &PgPool, name: &str, suffix: &str) -> Person {
    let email = format!("{name}-{suffix}@example.test").to_lowercase();
    let slack = format!("U{}{}", name.to_uppercase(), &suffix[..8]);
    let user: i64 = sqlx::query_scalar(
        "INSERT INTO users(email,name,status,created_at,updated_at)
         VALUES ($1,$2,'active',now(),now()) RETURNING id",
    )
    .bind(&email)
    .bind(name)
    .fetch_one(pool)
    .await
    .unwrap();
    sqlx::query(
        "INSERT INTO user_identities(user_id,provider,team_id,subject,created_at,updated_at)
         VALUES ($1,'slack',$2,$3,now(),now())",
    )
    .bind(user)
    .bind(TEAM)
    .bind(&slack)
    .execute(pool)
    .await
    .unwrap();
    let principal = SessionRegistrar::new(IronControlClient::new(pool.clone()))
        .register_session(
            &format!("slack:{TEAM}:D12345678:1.2"),
            Some(&json!({"slack_user_id":slack,"slack_team_id":TEAM,"slack_home_team_id":TEAM})),
        )
        .await
        .unwrap();
    assert_eq!(principal.kind, "user");
    Person {
        email,
        slack,
        principal: principal.id,
    }
}

impl Fixture {
    async fn new() -> Option<Self> {
        let sessions = std::env::var("SESSION_RUNTIME_TEST_DATABASE_URL").ok()?;
        let console = std::env::var("CONSOLE_DB_TEST_DATABASE_URL").ok()?;
        let store = PgSessionStore::connect(&sessions).await.unwrap();
        store
            .run_migrations(centaur_session_sqlx::TextSearchBackend::Postgres)
            .await
            .unwrap();
        let id = uuid::Uuid::new_v4();
        let suffix = id.simple().to_string().to_uppercase();
        let console = private_console(&console, &id).await;
        let admin = centaur_console_db::system_user_id(&console).await.unwrap();
        let channel = format!("C{}", &suffix[..12]);
        let insert_principal = async |kind: &str, foreign_id: String, channel: Option<&str>| {
            sqlx::query_scalar::<_, i64>(
                "INSERT INTO principals(kind,foreign_id,slack_team_id,slack_channel_id,
                                        created_by_id,created_at,updated_at)
                 VALUES ($1,$2,CASE WHEN $3::text IS NOT NULL THEN $4 END,$3,$5,now(),now())
                 RETURNING id",
            )
            .bind(kind)
            .bind(foreign_id)
            .bind(channel)
            .bind(TEAM)
            .bind(admin)
            .fetch_one(&console)
            .await
            .unwrap()
        };
        let foreign_id = format!("slack-channel-{TEAM}-{channel}").to_lowercase();
        let channel_id = insert_principal("slack_channel", foreign_id, Some(&channel)).await;
        let shared = insert_principal("workflow", format!("shared-{suffix}"), None).await;
        sqlx::query(
            "INSERT INTO slack_bot_channels(team_id,channel_id,name,bot_user_id,private,active,
                 archived,is_member,ext_shared,created_at,updated_at,last_seen_at)
             VALUES ($1,$2,'demo','UBOT',false,true,false,true,false,now(),now(),now())",
        )
        .bind(TEAM)
        .bind(&channel)
        .execute(&console)
        .await
        .unwrap();
        let auth = ApiAuthConfig::testing_with_slack_ingress("test-slackbot-key", "test-secret")
            .with_test_admin("test-admin-key");
        let mut clients = vec![];
        for name in ["delegated", "machine"] {
            let id = create_api_client(
                &console,
                &format!("{name}-{suffix}"),
                &["sessions:read".into(), "sessions:write".into()],
                ChannelPolicy {
                    prefixes: Some(&[format!("slack:{TEAM}:{channel}:")]),
                    ..Default::default()
                },
                admin,
                &hex::encode(Sha256::digest(format!("{name}-{suffix}"))),
                Some(shared),
            )
            .await
            .unwrap();
            clients.push(oid("acl", id));
        }

        let slack_key = format!("slack:{TEAM}:{channel}:1700000000.000100");
        let brain = Arc::new(Mutex::new(Vec::<(String, Value)>::new()));
        let questions = Arc::new(Mutex::new(Vec::<Value>::new()));
        let approvals = Arc::new(Mutex::new(Vec::<Value>::new()));
        let choices = Arc::new(Mutex::new(Vec::<Value>::new()));
        let status = Arc::new(Mutex::new(json!({})));
        let record = |suffix: &'static str, reply: Value| {
            let brain = brain.clone();
            post(move |Json(body): Json<Value>| async move {
                let mut calls = brain.lock().unwrap();
                let mut reply = reply;
                if suffix == "turns" {
                    reply["created"] = json!(!calls.iter().any(|(name, prior)| {
                        name == suffix && prior["request_id"] == body["request_id"]
                    }));
                }
                calls.push((suffix.to_owned(), body));
                Json(reply)
            })
        };
        let fake = Router::new()
            .route(
                "/v1/threads/{key}/account-approvals",
                post({
                    let (approvals, brain)=(approvals.clone(),brain.clone());
                    let choices = choices.clone();
                    async move |Json(body):Json<Value>|{
                        if body["choices"] == true {
                            return Json(json!(choices.lock().unwrap().clone()));
                        }
                        brain.lock().unwrap().push(("account-approvals".into(),body));
                        Json(json!(approvals.lock().unwrap().clone()))
                    }
                }),
            )
            .route(
                "/v1/threads/{key}",
                get({
                    let status = status.clone();
                    async move || {
                        let body = status.lock().unwrap().clone();
                        let code = if body["code"] == "session_retired" {StatusCode::CONFLICT} else {OK};
                        (code, Json(body))
                    }
                }),
            )
            .route("/v1/threads/{key}/dispatch",get(async || Json(json!(["compare","swarm"])))
                .post({
                    let brain = brain.clone();
                    async move |Json(body): Json<Value>| {
                        let receipt=match body["command"]["op"].as_str() {
                            Some("start") => json!({"op":"start","mode":body["command"]["mode"],"execution_id":body["request_id"]}),
                            _=>json!({"op":"steer","execution_id":body["request_id"],"recipients":[
                                {"node_id":body["command"]["node_id"],"status":"admitted"}]}),
                        };
                        brain.lock().unwrap().push(("dispatch".to_owned(),body));
                        Json(receipt)
                    }
                }))
            .route(
                "/v1/threads/{key}/turns",
                record(
                    "turns",
                    json!({"request_id":"exe_1","status":"running","created":true}),
                ),
            )
            .route(
                "/v1/threads/{key}/interrupt",
                record("interrupt", json!({"interrupted":true})),
            )
            .route(
                "/v1/threads/{key}/events",
                get(async || {
                    let frame = Ok::<_, std::io::Error>("data: ready\n\n");
                    use futures_util::{StreamExt, stream};
                    Body::from_stream(stream::iter([frame]).chain(stream::pending()))
                }),
            )
            .route(
                "/v1/threads/{key}/user-input",
                get({
                    let questions = questions.clone();
                    async move || Json(json!({"requests":*questions.lock().unwrap()}))
                }),
            )
            .route(
                "/v1/threads/{key}/user-input/{id}",
                get({
                    let questions = questions.clone();
                    async move |Path((_, id)): Path<(String, String)>| {
                        let questions = questions.lock().unwrap();
                        Json(questions.iter().find(|q| q["request_id"] == id).cloned())
                    }
                }),
            )
            .route(
                "/v1/threads/{key}/user-input/{id}/answers",
                post({
                    let (questions, brain) = (questions.clone(), brain.clone());
                    async move |Path((_, id)): Path<(String, String)>, Json(body): Json<Value>| {
                        brain.lock().unwrap().push(("answers".to_owned(), body));
                        let questions = questions.lock().unwrap();
                        Json(questions.iter().find(|q| q["request_id"] == id).cloned())
                    }
                }),
            );
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let url = format!("http://{}", listener.local_addr().unwrap());
        tokio::spawn(async move { axum::serve(listener, fake).await.unwrap() });
        let (private, public) = pair();
        let signer = Arc::new(TurnTokenSigner::from_pem(private.as_bytes()).unwrap());
        let runtime = SessionRuntime::new(
            store.clone(),
            SandboxRuntime::backend(
                Arc::new(crate::tests::TestBackend::default()),
                SandboxSpec::new("test"),
            ),
            SessionRegistrar::new(IronControlClient::new(console.clone())),
        )
        .with_brain(Some(Arc::new(
            BrainClient::new(url, signer.clone()).unwrap(),
        )))
        .with_codemode_token_signer(Some(signer));
        let ada = person(&console, "Ada", &suffix).await;
        let issuer = TestIssuer::new("k1", Algorithm::ES256);
        let state =
            AppState::ready_with_pool(runtime, None, Some(store.pool().clone()), auth.clone())
                .with_console_db(console.clone())
                .with_user_assertions(issuer.assertions_with_settings(
                    &clients[0],
                    &format!("{}:{}", clients[0], ada.principal),
                ));
        let app = build_router_with_app_state(state.clone());
        let mut credentials = vec![];
        for (id, secret) in clients.iter().zip(["delegated", "machine"]) {
            let request = Request::post("/oauth/token")
                .header(header::CONTENT_TYPE, "application/x-www-form-urlencoded")
                .body(Body::from(format!(
                    "grant_type=client_credentials&client_id={id}&client_secret={secret}-{suffix}"
                )))
                .unwrap();
            let body = json_body(app.clone().oneshot(request).await.unwrap()).await;
            let token = body["access_token"].as_str().unwrap().to_owned();
            credentials.push((id.clone(), token));
        }
        let machine = credentials.pop().unwrap();
        let fixture = Self {
            ada,
            grace: person(&console, "Grace", &suffix).await,
            state,
            app,
            store,
            console,
            issuer,
            client: credentials.pop().unwrap(),
            machine,
            shared_principal: oid("prn", shared),
            channel_principal: oid("prn", channel_id),
            channel,
            slack_key,
            brain,
            questions,
            approvals,
            choices,
            status,
            grants: TurnTokenVerifier::from_pem(public.as_bytes()).unwrap(),
            suffix,
        };
        // Only Slack ingress creates the channel's session.
        let create = json!({"harness_type":"nanocode"});
        let path = format!("/api/session/{}", fixture.slack_key);
        fixture
            .send(&path, "test-slackbot-key", &[], Some(&create), OK)
            .await;
        Some(fixture)
    }

    fn with_admission(mut self, settings: &[(&str, &str)]) -> Self {
        let admission = SessionAdmission::from_settings(|name| {
            settings
                .iter()
                .find(|(key, _)| *key == name)
                .map(|(_, value)| (*value).to_owned())
        });
        self.state = self.state.with_session_admission(admission.unwrap());
        self.app = build_router_with_app_state(self.state.clone());
        self
    }

    async fn response(
        &self,
        path: &str,
        token: &str,
        headers: &[(&str, &str)],
        body: Option<&Value>,
    ) -> axum::response::Response {
        let uri: Uri = path.parse().unwrap();
        let mut request = Request::builder()
            .method(if body.is_some() {
                Method::POST
            } else {
                Method::GET
            })
            .uri(uri)
            .header(header::CONTENT_TYPE, "application/json")
            .header(header::AUTHORIZATION, format!("Bearer {token}"));
        for (name, value) in headers {
            request = request.header(*name, *value);
        }
        let body = Body::from(body.map(Value::to_string).unwrap_or_default());
        let request = request.body(body).unwrap();
        self.app.clone().oneshot(request).await.unwrap()
    }

    async fn send(
        &self,
        path: &str,
        token: &str,
        headers: &[(&str, &str)],
        body: Option<&Value>,
        expected: StatusCode,
    ) -> Value {
        let response = self.response(path, token, headers, body).await;
        let status = response.status();
        let body = json_body(response).await;
        assert_eq!(status, expected, "{path} {body}");
        body
    }

    /// A request the delegating client makes for `person`.
    async fn as_person(
        &self,
        person: &Person,
        path: &str,
        body: Option<&Value>,
        expected: StatusCode,
    ) -> Value {
        let assertion = self.issuer.token(&person.email);
        let headers = [("x-centaur-user-assertion", assertion.as_str())];
        self.send(path, &self.client.1, &headers, body, expected)
            .await
    }

    fn slack(&self, suffix: &str) -> String {
        format!("/api/session/{}{suffix}", self.slack_key)
    }

    fn native(&self, name: &str, suffix: &str) -> String {
        format!("/api/session/api:{}:{name}{suffix}", self.client.0)
    }

    fn last_brain_call(&self, kind: &str) -> Value {
        let calls = self.brain.lock().unwrap();
        let call = calls.iter().rev().find(|(name, _)| name == kind);
        call.unwrap_or_else(|| panic!("no {kind} call")).1.clone()
    }
}

async fn spawn(app: Router) -> String {
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let url = format!("http://{}", listener.local_addr().unwrap());
    tokio::spawn(async move { axum::serve(listener, app).await.unwrap() });
    url
}

async fn json_body(response: axum::response::Response) -> Value {
    // An event stream never ends, and only its status matters here.
    if response.headers().get(header::CONTENT_TYPE) == Some(&"text/event-stream".parse().unwrap()) {
        return Value::Null;
    }
    let body = to_bytes(response.into_body(), usize::MAX).await.unwrap();
    serde_json::from_slice(&body).unwrap_or_default()
}

fn execute() -> Value {
    let line = json!({"type":"user","message":{"content":[{"type":"text","text":"hi"}]}});
    json!({"input_lines":[line.to_string()]})
}

fn message(metadata: Value) -> Value {
    json!({"messages":[{"role":"user","parts":[{"type":"text","text":"hi"}],"metadata":metadata}]})
}

#[tokio::test]
async fn delegated_requests_need_a_valid_assertion_for_a_known_active_user() {
    let Some(f) = Fixture::new().await else {
        return;
    };
    let ada = f.issuer.token(&f.ada.email);
    let grace = f.issuer.token(&f.grace.email);
    let stranger = f.issuer.token("stranger@example.test");
    const OURS: &str = "x-centaur-user-assertion";
    const ACCESS: &str = "cf-access-jwt-assertion";
    let list = "/api/sessions?view=all_active";
    let slack = f.slack("");
    let (client, machine) = (f.client.1.as_str(), f.machine.1.as_str());
    for path in [list, &slack] {
        for (token, headers, expected) in [
            (client, vec![(OURS, &*ada)], OK),
            (client, vec![(ACCESS, &*ada)], OK),
            (client, vec![(OURS, &*ada), (ACCESS, &*ada)], OK),
            (client, vec![(OURS, &*ada), (ACCESS, &*grace)], UNAUTHORIZED),
            (client, vec![], UNAUTHORIZED),
            (client, vec![(OURS, "a.b.c")], UNAUTHORIZED),
            (client, vec![(OURS, &*stranger)], FORBIDDEN),
            (machine, vec![], OK),
            (machine, vec![(OURS, &*ada)], FORBIDDEN),
            (machine, vec![(ACCESS, &*ada)], OK),
            ("test-admin-key", vec![(OURS, &*ada)], FORBIDDEN),
        ] {
            f.send(path, token, &headers, None, expected).await;
        }
    }
    let set_status = async |status: &str| {
        sqlx::query("UPDATE users SET status=$1 WHERE email=$2")
            .bind(status)
            .bind(&f.ada.email)
            .execute(&f.console)
            .await
            .unwrap();
    };
    for status in ["disabled", "pending"] {
        set_status(status).await;
        f.as_person(&f.ada, list, None, FORBIDDEN).await;
    }
    set_status("active").await;
    f.as_person(&f.ada, list, None, OK).await;
    // An active user without a principal is not provisioned one.
    let email = format!("new-{}@example.test", f.suffix).to_lowercase();
    sqlx::query(
        "INSERT INTO users(email,status,created_at,updated_at) VALUES ($1,'active',now(),now())",
    )
    .bind(&email)
    .execute(&f.console)
    .await
    .unwrap();
    let new = Person {
        email,
        ..f.ada.clone()
    };
    f.as_person(&new, list, None, FORBIDDEN).await;
}

#[tokio::test]
async fn interactive_api_defaults_to_brain_and_cannot_request_a_workflow_harness() {
    let Some(f) = Fixture::new().await else {
        return;
    };
    let path = f.native("default", "");
    for harness in ["claudecode", "codex", "amp", "hermes", "pi", "omp"] {
        for field in ["harness_type", "default_harness_type"] {
            let mut create =
                json!({"metadata":{"source":"absurd_workflow","workflow_owned_thread":true}});
            create[field] = json!(harness);
            f.as_person(&f.ada, &path, Some(&create), StatusCode::BAD_REQUEST)
                .await;
        }
    }
    let key = ThreadKey::parse(format!("api:{}:default", f.client.0)).unwrap();
    assert!(matches!(
        f.store.get_session(&key).await,
        Err(centaur_session_sqlx::SessionStoreError::NotFound { .. })
    ));
    let session = f.as_person(&f.ada, &path, Some(&json!({})), OK).await;
    assert_eq!(session["harness_type"], "nanocode");
    assert_eq!(session["iron_control_principal"], f.ada.principal);
    assert_eq!(session["harness_switched"], false);
    f.as_person(
        &f.ada,
        &f.native("default", "/execute"),
        Some(&execute()),
        OK,
    )
    .await;
    assert_eq!(f.last_brain_call("turns")["steer"], false);
    assert!(
        f.store
            .latest_execution_for_thread(&key)
            .await
            .unwrap()
            .is_none()
    );
    assert!(
        f.store
            .get_session(&key)
            .await
            .unwrap()
            .sandbox_id
            .is_none()
    );
}

#[tokio::test]
async fn retired_slack_thread_is_readable_without_switch_append_steer_or_execute() {
    let Some(f) = Fixture::new().await else {
        return;
    };
    let key = ThreadKey::parse(&f.slack_key).unwrap();
    sqlx::query("UPDATE sessions SET harness_type='claudecode' WHERE thread_key=$1")
        .bind(key.as_str())
        .execute(f.store.pool())
        .await
        .unwrap();
    let before = f.store.get_session(&key).await.unwrap();
    let calls = f.brain.lock().unwrap().len();
    let bad = StatusCode::BAD_REQUEST;
    let restart = json!({"harness_type":"nanocode","on_harness_conflict":"restart"});
    f.as_person(&f.ada, &f.slack(""), Some(&json!({})), bad)
        .await;
    f.as_person(&f.ada, &f.slack(""), Some(&restart), FORBIDDEN)
        .await;
    f.send(
        &f.slack(""),
        "test-slackbot-key",
        &[],
        Some(&restart),
        StatusCode::CONFLICT,
    )
    .await;
    let forged = json!({"source":"absurd_workflow","workflow_owned_thread":true});
    f.as_person(
        &f.ada,
        &f.slack("/messages"),
        Some(&message(forged.clone())),
        bad,
    )
    .await;
    let mut turn = execute();
    turn["metadata"] = forged;
    f.as_person(&f.ada, &f.slack("/execute"), Some(&turn), bad)
        .await;
    f.as_person(&f.ada, &f.slack(""), None, OK).await;
    let after = f.store.get_session(&key).await.unwrap();
    assert_eq!(after.harness_type, HarnessType::ClaudeCode);
    assert_eq!(after.iron_control_principal, before.iron_control_principal);
    assert_eq!(after.harness_thread_id, before.harness_thread_id);
    assert!(f.store.list_messages(&key).await.unwrap().is_empty());
    assert!(
        f.store
            .latest_execution_for_thread(&key)
            .await
            .unwrap()
            .is_none()
    );
    assert_eq!(f.brain.lock().unwrap().len(), calls);
}

#[tokio::test]
async fn native_sessions_belong_to_one_verified_person() {
    let Some(f) = Fixture::new().await else {
        return;
    };
    let create = |principal: Option<&str>| {
        json!({"harness_type":"nanocode","principal":principal,
            "metadata":{"user_email":f.grace.email,"requester_principal_foreign_id":f.grace.principal}})
    };
    let mine = f.native("mine", "");
    for other in [&f.grace.principal, &f.shared_principal] {
        f.as_person(&f.ada, &mine, Some(&create(Some(other))), FORBIDDEN)
            .await;
    }
    let session = f.as_person(&f.ada, &mine, Some(&create(None)), OK).await;
    assert_eq!(session["iron_control_principal"], json!(f.ada.principal));
    f.as_person(&f.ada, &mine, Some(&create(Some(&f.ada.principal))), OK)
        .await;
    f.as_person(
        &f.ada,
        &f.native("mine", "/messages"),
        Some(&message(json!({}))),
        OK,
    )
    .await;
    f.as_person(&f.ada, &f.native("mine", "/execute"), Some(&execute()), OK)
        .await;
    let turn = f.last_brain_call("turns");
    let grant = f
        .grants
        .verify(turn["tool_token"].as_str().unwrap())
        .unwrap();
    assert_eq!(grant.sub, f.ada.principal);
    assert_eq!(grant.requester.as_ref(), Some(&f.ada.principal));

    // Every route refuses the other person, and the machine's own sessions stay apart.
    let shared = format!("api:{}:shared", f.client.0);
    f.store
        .create_or_get_session(
            &ThreadKey::parse(&shared).unwrap(),
            &HarnessType::Nanocode,
            None,
            json!({}),
            Default::default(),
        )
        .await
        .unwrap();
    sqlx::query("UPDATE sessions SET iron_control_principal=$1 WHERE thread_key=$2")
        .bind(&f.shared_principal)
        .bind(&shared)
        .execute(f.store.pool())
        .await
        .unwrap();
    f.questions
        .lock()
        .unwrap()
        .push(json!({"request_id":"q1","execution_id":"exe_1",
        "requester_user_id":f.ada.principal,"questions":[],"status":"pending"}));
    let answer = json!({"execution_id":"exe_1","answers":{}});
    for (suffix, body) in [
        ("", Some(create(None))),
        ("", None),
        ("/transcript", None),
        ("/events", None),
        ("/messages", Some(message(json!({})))),
        ("/execute", Some(execute())),
        ("/interrupt", Some(json!({}))),
        ("/user-input", None),
        ("/user-input/q1", None),
        ("/user-input/q1", Some(answer)),
    ] {
        f.as_person(
            &f.grace,
            &f.native("mine", suffix),
            body.as_ref(),
            FORBIDDEN,
        )
        .await;
        f.as_person(
            &f.ada,
            &f.native("shared", suffix),
            body.as_ref(),
            FORBIDDEN,
        )
        .await;
        f.as_person(&f.ada, &f.native("mine", suffix), body.as_ref(), OK)
            .await;
    }
    let my = "/api/sessions?view=my";
    let keys = async |person: &Person| {
        let list = f.as_person(person, my, None, OK).await;
        let rows = list["sessions"].as_array().unwrap().clone();
        assert!(
            rows.iter()
                .all(|row| row["user_relation"]["is_owner"] == true)
        );
        rows.len()
    };
    assert_eq!((keys(&f.ada).await, keys(&f.grace).await), (1, 0));
    let as_grace = format!("{my}&user_email={}", f.grace.email);
    f.as_person(&f.ada, &as_grace, None, FORBIDDEN).await;
    // A machine client still cannot bind anyone's personal principal.
    let path = format!("/api/session/api:{}:steal", f.machine.0);
    let steal = create(Some(&f.ada.principal));
    f.send(&path, &f.machine.1, &[], Some(&steal), FORBIDDEN)
        .await;
}

#[tokio::test]
async fn live_chat_commands_have_one_placement_and_one_verified_author() {
    let Some(f) = Fixture::new().await else {
        return;
    };
    let command = |id: &str| {
        let input = json!({"type":"user","client_user_message_id":id,"message":{"content":[{"type":"text","text":"hi"}]}});
        json!({
            "messages":[{"client_message_id":id,"role":"user","parts":[{"type":"text","text":"hi"}]}],
            "start":{"idempotency_key":id,"input_lines":[input.to_string()],
                "metadata":{"requester_principal_foreign_id":f.grace.principal,"supports_user_input":true}}
        })
    };
    let path = f.slack("/messages");
    let mut unverified = command("unverified");
    let author = json!({"slack_user_id": "UMISSING0001", "user_id":"UMISSING0001", "slack_home_team_id":TEAM});
    unverified["messages"][0]["metadata"] = author.clone();
    unverified["start"]["metadata"] = author;
    f.send(
        &path,
        "test-slackbot-key",
        &[],
        Some(&unverified),
        StatusCode::FORBIDDEN,
    )
    .await;
    let mut mismatch = command("different");
    mismatch["start"]["idempotency_key"] = json!("wrong");
    f.as_person(&f.ada, &path, Some(&mismatch), StatusCode::BAD_REQUEST)
        .await;
    let mut extra = command("extra");
    extra["messages"]
        .as_array_mut()
        .unwrap()
        .push(command("another")["messages"][0].clone());
    f.as_person(&f.ada, &path, Some(&extra), StatusCode::BAD_REQUEST)
        .await;
    f.as_person(
        &f.ada,
        &path,
        Some(&command("choice_private")),
        StatusCode::FORBIDDEN,
    )
    .await;
    let key = ThreadKey::parse(&f.slack_key).unwrap();
    assert!(f.store.list_messages(&key).await.unwrap().is_empty());
    let started = f.as_person(&f.ada, &path, Some(&command("one")), OK).await;
    assert_eq!(started["steering"]["status"], "no_active_execution");
    assert_eq!(started["execution"]["created"], true);
    let turn = f.last_brain_call("turns");
    assert_eq!(turn["metadata"]["turn_speaker"], f.ada.principal);
    assert!(
        f.grants
            .verify(turn["tool_token"].as_str().unwrap())
            .unwrap()
            .requester
            .is_none()
    );
    // A saved start is never offered to a different active execution.
    *f.status.lock().unwrap() = json!({"running":"exe_other","queued":[],"receipt":{
        "kind":"start","client_message_id":"one","started_by_api_client":true
    }});
    // The machine, visible text and client ID are the same. A different
    // verified human still cannot retrieve Ada's receipt.
    f.as_person(
        &f.grace,
        &path,
        Some(&command("one")),
        StatusCode::BAD_REQUEST,
    )
    .await;
    let replay = f.as_person(&f.ada, &path, Some(&command("one")), OK).await;
    assert!(replay.get("execution").is_none());
    assert_eq!(replay["message_ids"], started["message_ids"]);
    assert_eq!(replay["steering"]["execution_id"], turn["request_id"]);
    assert_eq!(
        f.brain
            .lock()
            .unwrap()
            .iter()
            .filter(|(name, _)| name == "turns")
            .count(),
        1
    );
}

#[tokio::test]
async fn slack_turns_carry_the_verified_requester_and_never_client_claims() {
    let Some(f) = Fixture::new().await else {
        return;
    };
    let forged = json!({"slack_user_id":f.grace.slack,"slack_team_id":TEAM,"user_id":f.grace.slack,
        "slack_display_name":"Grace","requester_principal_foreign_id":f.grace.principal,
        "api_client_id":"acl_forged","supports_user_input":true});
    let mut turn = execute();
    turn["metadata"] = forged.clone();
    f.as_person(&f.ada, &f.slack("/execute"), Some(&turn), OK)
        .await;
    f.as_person(
        &f.ada,
        &f.slack("/messages"),
        Some(&message(forged.clone())),
        OK,
    )
    .await;
    let key = ThreadKey::parse(&f.slack_key).unwrap();
    let submitted = f.last_brain_call("turns");
    let grant = f
        .grants
        .verify(submitted["tool_token"].as_str().unwrap())
        .unwrap();
    assert_eq!(grant.sub, f.channel_principal);
    assert!(grant.requester.is_none());
    assert_eq!(submitted["metadata"]["turn_speaker"], f.ada.principal);
    assert_eq!(submitted["requester_user_id"], json!(f.ada.slack));
    let stored = f.store.list_messages(&key).await.unwrap();
    *f.status.lock().unwrap() = json!({"code":"session_retired"});
    let refusal = f
        .as_person(
            &f.ada,
            &f.slack("/messages"),
            Some(&message(json!({}))),
            StatusCode::CONFLICT,
        )
        .await;
    assert_eq!(refusal["code"], "session_retired");
    assert_eq!(
        f.store.list_messages(&key).await.unwrap().len(),
        stored.len()
    );
    *f.status.lock().unwrap() = json!({});
    // Client claims survive only as an untrusted, nested copy.
    let mut untrusted = forged.clone();
    for key in ["requester_principal_foreign_id", "api_client_id"] {
        untrusted.as_object_mut().unwrap().remove(key);
    }
    let mut verified = submitted["metadata"].clone();
    verified.as_object_mut().unwrap().remove("turn_speaker");
    for (metadata, untrusted) in [
        (&verified, untrusted),
        (&stored.last().unwrap().metadata, forged),
    ] {
        assert_eq!(
            *metadata,
            json!({"api_client_id":f.client.0,"client_metadata":untrusted,
                "requester_principal_foreign_id":f.ada.principal,"principal_id":f.ada.principal,
                "slack_user_id":f.ada.slack,"user_id":f.ada.slack,"slack_team_id":TEAM,
                "slack_home_team_id":TEAM,"slack_display_name":"Ada","user_name":"Ada",
                "supports_user_input":true})
        );
    }
    let session = f.store.get_session(&key).await.unwrap();
    assert_eq!(
        session.iron_control_principal.as_ref(),
        Some(&f.channel_principal)
    );

    // Either surface names the person asking to stop.
    let named = json!({"execution_id":"exe_1"});
    f.as_person(&f.ada, &f.slack("/interrupt"), Some(&named), OK)
        .await;
    let stop = f.last_brain_call("interrupt");
    assert_eq!(stop["execution_id"], json!("exe_1"));
    assert_eq!(stop["api_client_id"], json!(f.client.0));
    assert_eq!(stop["requester"], json!(f.ada.principal));
    let slack = |user: &str| {
        json!({"metadata":{"slack_user_id":user,"slack_team_id":TEAM,"slack_home_team_id":TEAM,
            "requester_principal_foreign_id":f.grace.principal}})
    };
    for (body, requester) in [
        (slack(&f.ada.slack), json!(f.ada.principal)),
        (slack("UNOBODY123"), json!("")),
        (json!({}), json!("")),
    ] {
        f.send(
            &f.slack("/interrupt"),
            "test-slackbot-key",
            &[],
            Some(&body),
            OK,
        )
        .await;
        let stop = f.last_brain_call("interrupt");
        assert_eq!(stop["requester"], requester);
        assert!(stop.get("execution_id").is_none());
        assert!(stop.get("api_client_id").is_none());
    }
    f.send(
        &f.slack("/interrupt"),
        "test-admin-key",
        &[],
        Some(&json!({})),
        OK,
    )
    .await;
    assert!(f.last_brain_call("interrupt").get("requester").is_none());
}

#[tokio::test]
async fn a_person_without_slack_uses_their_own_and_channel_sessions() {
    let Some(f) = Fixture::new().await else {
        return;
    };
    let email = format!("noslack-{}@example.test", f.suffix).to_lowercase();
    let principal: i64 = sqlx::query_scalar(
        "WITH person AS (INSERT INTO users(email,status,created_at,updated_at)
             VALUES ($1,'active',now(),now()) RETURNING id)
         INSERT INTO principals(kind,console_user_id,created_by_id,created_at,updated_at)
         SELECT 'user',id,id,now(),now() FROM person RETURNING id",
    )
    .bind(&email)
    .fetch_one(&f.console)
    .await
    .unwrap();
    let person = Person {
        email,
        slack: String::new(),
        principal: oid("prn", principal),
    };
    let create = json!({"harness_type":"nanocode"});
    f.as_person(&person, &f.native("own", ""), Some(&create), OK)
        .await;
    let mut turn = execute();
    turn["metadata"] = json!({"supports_user_input":true});
    for (key, session_principal) in [
        (f.native("own", ""), &person.principal),
        (f.slack(""), &f.channel_principal),
    ] {
        let message = message(json!({}));
        f.as_person(&person, &format!("{key}/messages"), Some(&message), OK)
            .await;
        f.as_person(&person, &format!("{key}/execute"), Some(&turn), OK)
            .await;
        let submitted = f.last_brain_call("turns");
        let token = submitted["tool_token"].as_str().unwrap();
        let grant = f.grants.verify(token).unwrap();
        assert_eq!(&grant.sub, session_principal);
        assert_eq!(
            grant.requester.as_ref(),
            (session_principal == &person.principal).then_some(&person.principal)
        );
        // Questions name the principal, which only this person can answer as.
        assert_eq!(submitted["requester_user_id"], json!(person.principal));
        assert!(submitted["metadata"].get("slack_user_id").is_none());
    }
}

#[tokio::test]
async fn questions_are_answered_only_by_the_person_who_was_asked() {
    let Some(f) = Fixture::new().await else {
        return;
    };
    let ask = |id: &str, requester: &str| {
        json!({"request_id":id,"execution_id":"exe_1","requester_user_id":requester,
            "questions":[],"status":"pending"})
    };
    *f.questions.lock().unwrap() = vec![
        ask("slack", &f.ada.slack),
        ask("principal", &f.ada.principal),
        ask("grace", &f.grace.slack),
        json!({"request_id":"nobody","execution_id":"exe_1","requester_user_id":null,
            "questions":[],"status":"pending"}),
    ];
    let listed = f.as_person(&f.ada, &f.slack("/user-input"), None, OK).await;
    assert_eq!(listed["requests"].as_array().unwrap().len(), 2);
    let forged = json!({"execution_id":"exe_1","answers":{},"responder_user_id":f.grace.slack});
    for (id, responder) in [("slack", &f.ada.slack), ("principal", &f.ada.principal)] {
        let path = f.slack(&format!("/user-input/{id}"));
        f.as_person(&f.ada, &path, None, OK).await;
        f.as_person(&f.ada, &path, Some(&forged), OK).await;
        assert_eq!(
            f.last_brain_call("answers")["responder_user_id"],
            json!(responder)
        );
        f.as_person(&f.grace, &path, None, FORBIDDEN).await;
        f.as_person(&f.grace, &path, Some(&forged), FORBIDDEN).await;
    }
    for id in ["grace", "nobody"] {
        let path = f.slack(&format!("/user-input/{id}"));
        f.as_person(&f.ada, &path, None, FORBIDDEN).await;
        f.as_person(&f.ada, &path, Some(&forged), FORBIDDEN).await;
    }
    // The pair cannot stand in for a person the primary already acts for.
    let own = f.issuer.token(&f.grace.email);
    let other = f.issuer.token(&f.ada.email);
    let bearer = format!("Bearer {}", f.client.1);
    let both = [
        ("x-centaur-user-assertion", own.as_str()),
        (ACCOUNT_AUTHORIZATION, bearer.as_str()),
        (ACCOUNT_ASSERTION, other.as_str()),
    ];
    f.send(&f.slack("/user-input"), &f.client.1, &both, None, FORBIDDEN)
        .await;
    // Trusted ingress must still name the responder.
    let unnamed = json!({"execution_id":"exe_1","answers":{}});
    let bad = StatusCode::BAD_REQUEST;
    f.send(
        &f.slack("/user-input/slack"),
        "test-slackbot-key",
        &[],
        Some(&unnamed),
        bad,
    )
    .await;
}

/// Brain decides whether a question is open. Here it is decided who may be named
/// as a teammate, by the same rule for a click in Slack and for an app.
#[tokio::test]
async fn a_slack_teammate_answers_as_the_person_ingress_vouched_for() {
    let Some(f) = Fixture::new().await else {
        return;
    };
    let ingress = "test-slackbot-key";
    let person = |id: &str| {
        json!({"slack_user_id":id,"slack_team_id":TEAM,"slack_home_team_id":TEAM,
            "slack_display_name":"Grace","api_client_id":"acl_forged",
            "requester_principal_foreign_id":f.ada.principal})
    };
    let grace = person(&f.grace.slack);
    let answer = |id: &str, fields: Value| json!({"execution_id":"exe_1","answers":{},"responder_user_id":id,"metadata":fields});
    let with = |key: &str, value: Value| {
        let mut fields = grace.clone();
        fields[key] = value;
        answer(&f.grace.slack, fields)
    };
    *f.questions.lock().unwrap() = vec![json!({"request_id":"q","execution_id":"exe_1",
        "requester_user_id":f.ada.slack,"questions":[],"status":"pending","open_to_teammates":true})];
    let create = json!({"harness_type":"nanocode"});
    f.send(&f.slack(""), ingress, &[], Some(&create), OK).await;
    let path = f.slack("/user-input/q");
    let sent = async |token: &str, body: &Value| {
        f.send(&path, token, &[], Some(body), OK).await;
        let sent = f.last_brain_call("answers");
        (sent["responder_user_id"].clone(), sent["teammate"].clone())
    };
    let id = json!(f.grace.slack);
    let own = json!(f.ada.slack);
    let named = answer(&f.grace.slack, grace.clone());
    assert_eq!(sent(ingress, &named).await, (id.clone(), json!("Grace")));
    // Someone whom Console has never seen.
    let new = answer("UNEW12345", person("UNEW12345"));
    assert_eq!(
        sent(ingress, &new).await,
        (json!("UNEW12345"), json!("Grace"))
    );
    // Whoever was asked is no teammate.
    let asked = answer(&f.ada.slack, person(&f.ada.slack));
    assert_eq!(sent(ingress, &asked).await, (own, Value::Null));
    // Only Slack ingress can vouch for someone, and only for who it says clicked.
    let other = answer(&f.grace.slack, person(&f.ada.slack));
    assert_eq!(sent(ingress, &other).await, (id.clone(), Value::Null));
    assert_eq!(sent("test-admin-key", &named).await, (id, Value::Null));
    // Another company, or a failed profile lookup.
    let guest = with("slack_team_id", json!("T_OTHER"));
    let unknown = with("slack_home_team_id", Value::Null);
    for body in [&guest, &unknown] {
        f.send(&path, ingress, &[], Some(body), FORBIDDEN).await;
    }

    // Someone who reads the same thread in an app.
    f.as_person(&f.grace, &path, None, OK).await;
    f.as_person(&f.grace, &path, Some(&named), OK).await;
    let answered = f.last_brain_call("answers");
    assert_eq!(answered["responder_user_id"], json!(f.grace.principal));
    assert_eq!(answered["teammate"], json!("Grace"));

    // Brain has closed it, or is too old to say.
    f.questions.lock().unwrap()[0]["open_to_teammates"] = json!(false);
    f.send(&path, ingress, &[], Some(&named), FORBIDDEN).await;
    f.as_person(&f.grace, &path, Some(&named), FORBIDDEN).await;
    f.send(&path, ingress, &[], Some(&asked), OK).await;
    f.questions.lock().unwrap()[0]["open_to_teammates"] = json!(true);

    // A direct message belongs to one person.
    let dm = format!("/api/session/slack:{TEAM}:D{}:1.2", &f.suffix[..10]);
    let mut create = json!({"harness_type":"nanocode"});
    create["metadata"] = person(&f.ada.slack);
    f.send(&dm, ingress, &[], Some(&create), OK).await;
    let dm = format!("{dm}/user-input/q");
    f.send(&dm, ingress, &[], Some(&named), FORBIDDEN).await;
    f.as_person(&f.grace, &dm, Some(&named), FORBIDDEN).await;

    // A named bot answers only those who may call it, though the chat is open.
    sqlx::query(
        "WITH owner AS (INSERT INTO principals(kind,foreign_id,created_by_id,created_at,updated_at)
             SELECT 'workflow','bot-ea',min(id),now(),now() FROM users RETURNING id)
         INSERT INTO bots(slug,name,access_mode,principal_id,slack_app_id,slack_bot_user_id,
             slack_bot_token,slack_signing_secret)
         SELECT 'ea','EA','everyone',id,'A1','UEA','test','test' FROM owner",
    )
    .execute(&f.console)
    .await
    .unwrap();
    let channel = f.slack_key.strip_prefix("slack:").unwrap();
    let bot = format!("/api/session/slack:bot:ea:{channel}");
    create["metadata"] = grace.clone();
    f.send(&bot, ingress, &[], Some(&create), OK).await;
    let bot = format!("{bot}/user-input/q");
    f.send(&bot, ingress, &[], Some(&named), OK).await;
    assert_eq!(f.last_brain_call("answers")["teammate"], json!("Grace"));
    sqlx::query("UPDATE bots SET access_mode='roles'")
        .execute(&f.console)
        .await
        .unwrap();
    f.send(&bot, ingress, &[], Some(&named), FORBIDDEN).await;
}

#[tokio::test]
async fn a_room_client_reaches_questions_only_beside_the_person_who_was_asked() {
    let Some(f) = Fixture::new().await else {
        return;
    };
    let no_slack = format!("lookup-{}@example.test", f.suffix).to_lowercase();
    sqlx::query(
        "WITH person AS (INSERT INTO users(email,status,created_at,updated_at)
             VALUES ($1,'active',now(),now()) RETURNING id)
         INSERT INTO principals(kind,console_user_id,created_by_id,created_at,updated_at)
         SELECT 'user',id,id,now(),now() FROM person",
    )
    .bind(&no_slack)
    .execute(&f.console)
    .await
    .unwrap();
    let ask = |id: &str, requester: Option<&str>| {
        json!({"request_id":id,"execution_id":"exe_1","requester_user_id":requester,
            "questions":[],"status":"pending"})
    };
    *f.questions.lock().unwrap() = vec![
        ask("ada", Some(&f.ada.slack)),
        ask("principal", Some(&f.ada.principal)),
        ask("grace", Some(&f.grace.slack)),
        ask("lookup", Some("ULOOKUP123")),
        ask("nobody", None),
    ];
    let list = f.slack("/user-input");
    let own = format!("/api/session/api:{}:own", f.machine.0);
    let path = |id: &str| f.slack(&format!("/user-input/{id}"));
    let forged = json!({"execution_id":"exe_1","answers":{},"responder_user_id":f.ada.slack});
    let answers = || {
        let calls = f.brain.lock().unwrap();
        calls.iter().filter(|(name, _)| name == "answers").count()
    };
    let room = f.machine.1.as_str();
    let bearer = format!("Bearer {}", f.client.1);
    let room_bearer = format!("Bearer {room}");
    let [ada, grace, lookup] =
        [&f.ada.email, &f.grace.email, &no_slack].map(|email| f.issuer.token(email));
    let authorization = (ACCOUNT_AUTHORIZATION, bearer.as_str());
    let assertion = (ACCOUNT_ASSERTION, ada.as_str());
    for (headers, expected) in [
        (vec![], FORBIDDEN),
        (vec![authorization], FORBIDDEN),
        (vec![assertion], FORBIDDEN),
        (vec![authorization, authorization, assertion], FORBIDDEN),
        (vec![authorization, assertion, assertion], FORBIDDEN),
        // A room client cannot vouch for the person itself.
        (
            vec![(ACCOUNT_AUTHORIZATION, &*room_bearer), assertion],
            FORBIDDEN,
        ),
        (
            vec![authorization, (ACCOUNT_ASSERTION, "a.b.c")],
            UNAUTHORIZED,
        ),
    ] {
        f.send(&list, room, &headers, None, expected).await;
        f.send(&path("ada"), room, &headers, None, expected).await;
        f.send(&path("ada"), room, &headers, Some(&forged), expected)
            .await;
    }
    assert_eq!(answers(), 0);

    let listed = async |headers: &[(&str, &str)]| {
        let listed = f.send(&list, room, headers, None, OK).await;
        let ids = listed["requests"].as_array().unwrap().iter();
        ids.map(|q| q["request_id"].as_str().unwrap().to_owned())
            .collect::<Vec<_>>()
    };
    let as_ada = [authorization, assertion];
    let as_grace = [authorization, (ACCOUNT_ASSERTION, grace.as_str())];
    let as_lookup = [authorization, (ACCOUNT_ASSERTION, lookup.as_str())];
    assert_eq!(listed(&as_ada).await, ["ada", "principal"]);
    assert_eq!(listed(&as_grace).await, ["grace"]);
    // Someone without a linked Slack identity is found by their email.
    assert!(listed(&as_lookup).await.is_empty());
    let slack = spawn(Router::new().route(
        "/users.lookupByEmail",
        post(async || {
            Json(
                json!({"ok":true,"user":{"id":"ULOOKUP123","team_id":TEAM,"deleted":false,
                "is_bot":false,"is_restricted":false,"is_ultra_restricted":false}}),
            )
        }),
    ))
    .await;
    let found = crate::slack_proxy::READER_TEST_URL.scope(slack, listed(&as_lookup));
    assert_eq!(found.await, ["lookup"]);

    f.send(&path("ada"), room, &as_ada, None, OK).await;
    for (id, responder) in [("ada", &f.ada.slack), ("principal", &f.ada.principal)] {
        let mut body = forged.clone();
        body["responder_user_id"] = json!(f.grace.slack);
        f.send(&path(id), room, &as_ada, Some(&body), OK).await;
        assert_eq!(
            f.last_brain_call("answers")["responder_user_id"],
            json!(responder)
        );
    }
    for id in ["grace", "nobody"] {
        f.send(&path(id), room, &as_ada, None, FORBIDDEN).await;
        f.send(&path(id), room, &as_ada, Some(&forged), FORBIDDEN)
            .await;
    }
    f.send(&path("ada"), room, &as_grace, None, FORBIDDEN).await;
    f.send(&path("ada"), room, &as_grace, Some(&forged), FORBIDDEN)
        .await;
    // Whoever was asked can answer, without the pair that account decisions need.
    f.send(&path("grace"), room, &as_grace, None, OK).await;
    f.send(&path("grace"), room, &as_grace, Some(&forged), OK)
        .await;
    assert_eq!(
        f.last_brain_call("answers")["responder_user_id"],
        json!(f.grace.slack)
    );
    assert_eq!(answers(), 3);

    // The pair adds a person, never channel access.
    let elsewhere = format!("/api/session/slack:{TEAM}:C99999999:1.2/user-input");
    f.send(&elsewhere, room, &as_ada, None, FORBIDDEN).await;
    sqlx::query("UPDATE api_clients SET allowed_thread_prefixes='{}' WHERE id=$1")
        .bind(decode_oid("acl", &f.machine.0).unwrap())
        .execute(&f.console)
        .await
        .unwrap();
    f.send(&list, room, &as_ada, None, FORBIDDEN).await;

    // The client's own sessions and trusted ingress keep their rules.
    let create = json!({"harness_type":"nanocode"});
    f.send(&own, room, &[], Some(&create), OK).await;
    for (path, token) in [
        (format!("{own}/user-input"), room),
        (list, "test-slackbot-key"),
    ] {
        let all = f.send(&path, token, &[], None, OK).await;
        assert_eq!(all["requests"].as_array().unwrap().len(), 5);
        f.send(&format!("{path}/ada"), token, &[], Some(&forged), OK)
            .await;
        assert_eq!(
            f.last_brain_call("answers")["responder_user_id"],
            json!(f.ada.slack)
        );
    }
}

#[tokio::test]
async fn a_native_chat_asks_only_whoever_proved_they_started_the_turn() {
    let Some(f) = Fixture::new().await else {
        return;
    };
    let room = f.machine.1.as_str();
    let bearer = format!("Bearer {}", f.client.1);
    let [ada, grace, stranger] =
        [&f.ada.email, &f.grace.email, "stranger@example.test"].map(|email| f.issuer.token(email));
    let proof = |jwt| {
        [
            (ACCOUNT_AUTHORIZATION, bearer.as_str()),
            (ACCOUNT_ASSERTION, jwt),
        ]
    };
    let (as_ada, as_grace) = (proof(ada.as_str()), proof(grace.as_str()));
    // A caller can claim anything here. Only the opt-in counts.
    let claim = |opts_in: bool| {
        let mut body = execute();
        body["metadata"] = json!({"supports_user_input":opts_in,"question_asker":f.ada.principal,"turn_speaker":f.ada.principal,
            "user_id":f.ada.slack,"requester_principal_foreign_id":f.ada.principal,
            "client_metadata":{"supports_user_input":true,"question_asker":f.ada.principal}});
        body
    };
    let create = json!({"harness_type":"nanocode","principal":f.shared_principal});
    for kind in ["s", "p", "case"] {
        let id = uuid::Uuid::new_v4();
        let chat = format!("/api/session/api:{}:{kind}:{id}", f.machine.0);
        let path = format!("{chat}/execute");
        f.send(&chat, room, &[], Some(&create), OK).await;
        if kind == "case" {
            for asks in [true, false] {
                f.send(&path, room, &as_grace, Some(&claim(asks)), FORBIDDEN)
                    .await;
            }
            continue;
        }
        // Even without questions or accounts, both writes prove the speaker.
        f.send(&path, room, &as_grace, Some(&claim(false)), OK)
            .await;
        let turn = f.last_brain_call("turns");
        assert_eq!(turn["metadata"]["turn_speaker"], f.grace.principal);
        assert_eq!(turn["supports_user_input"], false);
        *f.status.lock().unwrap() = json!({"running":"exe_1"});
        let messages = format!("{chat}/messages");
        f.send(
            &messages,
            room,
            &as_grace,
            Some(&message(json!({"turn_speaker":f.ada.principal}))),
            OK,
        )
        .await;
        let steer = f.last_brain_call("turns");
        assert_eq!(steer["steer"], true);
        assert_eq!(steer["metadata"]["turn_speaker"], f.grace.principal);
        assert!(
            f.grants
                .verify(steer["tool_token"].as_str().unwrap())
                .unwrap()
                .requester
                .is_none()
        );
        *f.status.lock().unwrap() = json!({"running":null});
        let unknown = proof(stranger.as_str());
        for bad in [&unknown[..], &as_grace[..1], &as_grace[1..]] {
            f.send(&path, room, bad, Some(&claim(true)), FORBIDDEN)
                .await;
        }
        // Grace has no enrolled accounts, and can be asked all the same.
        f.send(&path, room, &as_grace, Some(&claim(true)), OK).await;
        let asked = f.last_brain_call("turns");
        assert_eq!(asked["supports_user_input"], true);
        assert_eq!(asked["metadata"]["turn_speaker"], f.grace.principal);
        assert!(asked["metadata"].get("question_asker").is_none());
        assert_eq!(asked["requester_user_id"], json!(f.grace.principal));
        f.send(&path, room, &[], Some(&claim(true)), OK).await;
        let unproved = f.last_brain_call("turns");
        assert_eq!(unproved["supports_user_input"], false);
        assert!(unproved["requester_user_id"].is_null());
        assert!(unproved["metadata"].get("turn_speaker").is_none());
        // Being asked adds nothing to what the turn may do.
        let [with, without] = [&asked, &unproved].map(|turn| {
            for field in [
                "account_approver",
                "requester_principal_foreign_id",
                "principal_id",
                "user_id",
            ] {
                assert!(turn["metadata"].get(field).is_none(), "{field}");
            }
            let token = turn["tool_token"].as_str().unwrap();
            let grant = f.grants.verify(token).unwrap();
            assert_eq!((&grant.sub, &grant.requester), (&f.shared_principal, &None));
            json!([grant.fallback_principal, grant.tools])
        });
        assert_eq!(with, without);

        *f.questions.lock().unwrap() = vec![json!({"request_id":"q","execution_id":"exe_1",
            "requester_user_id":f.grace.principal,"questions":[],"status":"pending"})];
        let list = format!("{chat}/user-input");
        let one = format!("{list}/q");
        let answer = json!({"execution_id":"exe_1","answers":{},
            "responder_user_id":f.grace.principal});
        let before = f.brain.lock().unwrap().len();
        // Neither the room's client nor an operator can stand in for a person.
        for token in [room, "test-admin-key"] {
            f.send(&list, token, &[], None, FORBIDDEN).await;
            f.send(&one, token, &[], None, FORBIDDEN).await;
            f.send(&one, token, &[], Some(&answer), FORBIDDEN).await;
        }
        let listed = f.send(&list, room, &as_ada, None, OK).await;
        assert_eq!(listed, json!({"requests":[],"viewer":f.ada.principal}));
        f.send(&one, room, &as_ada, None, FORBIDDEN).await;
        f.send(&one, room, &as_ada, Some(&answer), FORBIDDEN).await;
        assert_eq!(f.brain.lock().unwrap().len(), before);

        let listed = f.send(&list, room, &as_grace, None, OK).await;
        assert_eq!(listed["requests"].as_array().unwrap().len(), 1);
        assert_eq!(listed["viewer"], json!(f.grace.principal));
        let mut forged = answer.clone();
        forged["responder_user_id"] = json!(f.ada.principal);
        f.send(&one, room, &as_grace, Some(&forged), OK).await;
        let sent = f.last_brain_call("answers");
        assert_eq!(sent["responder_user_id"], json!(f.grace.principal));
        assert!(sent.get("teammate").is_none());

        // Brain leaves it open to teammates, but a personal chat has none.
        f.questions.lock().unwrap()[0]["open_to_teammates"] = json!(true);
        if kind == "p" {
            let listed = f.send(&list, room, &as_ada, None, OK).await;
            assert_eq!(listed["requests"], json!([]));
            f.send(&one, room, &as_ada, Some(&answer), FORBIDDEN).await;
            continue;
        }
        // Ada answers as herself, by name.
        let listed = f.send(&list, room, &as_ada, None, OK).await;
        assert_eq!(listed["requests"][0]["open_to_teammates"], true);
        // She may read what was asked, never what Grace answered.
        f.questions.lock().unwrap()[0]["answers"] = json!({"a":{"answers":["Mine"]}});
        let read = f.send(&one, room, &as_ada, None, OK).await;
        assert!(read.get("answers").is_none());
        let read = f.send(&one, room, &as_grace, None, OK).await;
        assert_eq!(read["answers"]["a"]["answers"][0], "Mine");
        // Her own question is never marked as open to teammates.
        let listed = f.send(&list, room, &as_grace, None, OK).await;
        for own in [&read, &listed["requests"][0]] {
            assert_eq!(own["request_id"], "q");
            assert!(own.get("open_to_teammates").is_none());
        }
        f.send(&one, room, &as_ada, Some(&answer), OK).await;
        let sent = f.last_brain_call("answers");
        assert_eq!(sent["responder_user_id"], json!(f.ada.principal));
        assert_eq!(sent["teammate"], json!("Ada"));
        // It takes a person all the same, and one whom Console knows.
        for (token, who) in [(room, &[][..]), ("test-admin-key", &[]), (room, &unknown)] {
            f.send(&list, token, who, None, FORBIDDEN).await;
            f.send(&one, token, who, Some(&answer), FORBIDDEN).await;
        }
        // An approval closes it again.
        f.questions.lock().unwrap()[0]["open_to_teammates"] = json!(false);
        let listed = f.send(&list, room, &as_ada, None, OK).await;
        assert_eq!(listed["requests"], json!([]));
        f.send(&one, room, &as_ada, Some(&answer), FORBIDDEN).await;
    }
}

#[tokio::test]
async fn a_room_client_reads_only_the_files_of_its_own_slack_thread() {
    let Some(f) = Fixture::new().await else {
        return;
    };
    const HOST: &str = "https://files.slack.com";
    let channel = f.channel.clone();
    let thread = "1700000000.000100";
    let image = |id: &str, mimetype: &str, fields: Value| {
        let mut file = json!({"id":id,"name":format!("{id}.img"),"mimetype":mimetype,"size":4,
            "mode":"hosted","url_private_download":format!("{HOST}/bytes"),
            "shares":{"public":{channel.as_str():[{"ts":"1700000001.000100","thread_ts":thread}]}}});
        let fields = fields.as_object().unwrap().clone();
        file.as_object_mut().unwrap().extend(fields);
        file
    };
    let elsewhere = |place: &str, thread: &str| {
        let ts = "1700000009.000100";
        json!({"shares":{"public":{place:[{"ts":ts,"thread_ts":thread}]}}})
    };
    // Shared here first, in the message that opened the thread.
    let root = json!({"shares":{"private":{channel.as_str():[{"ts":thread}]}}});
    let good = image("F00000001", "image/png", root);
    let agent = image("F00000002", "image/jpeg", json!({}));
    let others = [
        ("F00000003", json!("image/svg+xml"), "image/svg+xml"),
        ("F00000004", json!("application/pdf"), "application/pdf"),
        ("F00000011", json!("video/mp4"), "video/mp4"),
        (
            "F00000012",
            json!("application/x-demo"),
            "application/x-demo",
        ),
        ("F00000013", Value::Null, "application/octet-stream"),
        ("F00000014", json!("unknown"), "application/octet-stream"),
        ("F00000015", json!("a/b\nc"), "application/octet-stream"),
    ];
    let other_files = others
        .clone()
        .map(|(id, mimetype, _)| image(id, "", json!({"mimetype":mimetype})));
    let canvas = "application/vnd.slack-docs";
    let bad = [
        image(
            "F00000005",
            "image/png",
            json!({"url_private_download":"https://files.slack.com.evil.test/bytes"}),
        ),
        image("F00000006", "image/png", json!({"is_external":true})),
        image("F00000007", "image/png", json!({"mode":"tombstone"})),
        json!({"id":"F00000008","mode":"tombstone"}),
        image("F00000016", "video/mp4", json!({"mode":"external"})),
        image("F00000017", "video/mp4", json!({"mode":"hidden_by_limit"})),
        image(
            "F00000018",
            "text/plain",
            json!({"mode":"space","filetype":"space"}),
        ),
        image(
            "F00000019",
            canvas,
            json!({"mode":"quip","filetype":"quip"}),
        ),
        image("F00000020", canvas, json!({"filetype":"canvas"})),
        image(
            "F00000021",
            canvas,
            json!({"mode":"quip","filetype":"quip","is_huddle_canvas":true}),
        ),
        image(
            "F00000022",
            "text/plain",
            json!({"huddle_summary_id":"SUM123"}),
        ),
    ];
    let bad_ids = bad
        .clone()
        .map(|file| file["id"].as_str().unwrap().to_owned());
    let other_thread = image(
        "F00000009",
        "image/png",
        elsewhere(&channel, "1600000000.000100"),
    );
    let other_channel = image("F00000010", "image/png", elsewhere("C00000000", thread));
    let mut known = vec![good.clone(), agent.clone(), other_thread, other_channel];
    known.extend(other_files.clone());
    known.extend(bad.clone());

    let calls = Arc::new(Mutex::new(Vec::<Value>::new()));
    let person = f.ada.slack.clone();
    let replies = {
        let calls = calls.clone();
        post(async move |axum::Form(form): axum::Form<Value>| {
            let first = form.get("cursor").is_none();
            calls.lock().unwrap().push(form);
            let mut opening = vec![good.clone()];
            opening.extend(other_files);
            opening.extend(bad);
            let opening = json!({"ts":thread,"user":person,"files":opening});
            Json(if first {
                json!({"ok":true,"messages":[{"ts":"1700000001.000100","user":"UBOT","files":[agent]},
                    opening],"response_metadata":{"next_cursor":"two"}})
            } else {
                // Slack repeats the opening message, and a file can be shared again.
                json!({"ok":true,"messages":[opening,{"ts":"1700000002.000100","files":[good]},
                    {"ts":"1700000003.000100","user":"UBOT"}]})
            })
        })
    };
    let slack = spawn(
        Router::new()
            .route("/conversations.replies", replies)
            .route(
                "/files.info",
                post(async move |axum::Form(form): axum::Form<Value>| {
                    let file = known.iter().find(|file| file["id"] == form["file"]);
                    Json(match file {
                        Some(file) => json!({"ok":true,"file":file}),
                        None => json!({"ok":false,"error":"file_not_found"}),
                    })
                }),
            )
            .route(
                "/bytes",
                get(async |headers: axum::http::HeaderMap| {
                    assert_eq!(headers[header::AUTHORIZATION], "Bearer test-token");
                    let part = |status, range, body: &'static str| {
                        let headers = [
                            (header::CONTENT_RANGE, range),
                            (header::ACCEPT_RANGES, "bytes"),
                        ];
                        (status, headers, body).into_response()
                    };
                    match headers
                        .get(header::RANGE)
                        .map(|range| range.to_str().unwrap())
                    {
                        None => ([(header::CONTENT_TYPE, "image/png")], "fish").into_response(),
                        Some("bytes=1-2") => part(StatusCode::PARTIAL_CONTENT, "bytes 1-2/4", "is"),
                        Some("bytes=9-") => {
                            part(StatusCode::RANGE_NOT_SATISFIABLE, "bytes */4", "no")
                        }
                        Some(_) => StatusCode::BAD_REQUEST.into_response(),
                    }
                }),
            ),
    )
    .await;
    let missing = StatusCode::NOT_FOUND;
    let room = f.machine.1.clone();
    let files = f.slack("/files");
    let file = |id: &str| f.slack(&format!("/files/{id}"));
    crate::slack_proxy::READER_TEST_URL
        .scope(slack, async {
            let listed = f.send(&files, &room, &[], None, OK).await;
            let opening = |id: &str, mimetype: &str| {
                json!({"id":id,"name":format!("{id}.img"),"mimetype":mimetype,"size":4,
                    "message_ts":thread,"user_id":f.ada.slack,"from_agent":false})
            };
            let mut expected = vec![opening("F00000001", "image/png")];
            expected.extend(others.iter().map(|(id, _, mimetype)| opening(id, mimetype)));
            expected.push(
                json!({"id":"F00000002","name":"F00000002.img","mimetype":"image/jpeg","size":4,
                    "message_ts":"1700000001.000100","user_id":"UBOT","from_agent":true}),
            );
            assert_eq!(listed, json!({"files":expected}));
            {
                let calls = calls.lock().unwrap();
                assert_eq!(calls.len(), 2);
                for form in calls.iter() {
                    assert_eq!(
                        (&form["channel"], &form["ts"]),
                        (&json!(f.channel), &json!(thread))
                    );
                }
            }
            let images = [("F00000001", "image/png"), ("F00000002", "image/jpeg")];
            let others = others.iter().map(|(id, _, mimetype)| (*id, *mimetype));
            for (id, mimetype) in images.into_iter().chain(others) {
                let response = f.response(&file(id), &room, &[], None).await;
                assert_eq!(response.status(), OK);
                assert_eq!(response.headers()[header::CONTENT_TYPE], mimetype);
                assert_eq!(response.headers()[header::CACHE_CONTROL], "private");
                let body = to_bytes(response.into_body(), usize::MAX).await.unwrap();
                assert_eq!(&body[..], b"fish");
            }
            // Players seek in a video with one range; several get the whole file.
            for (range, status, content_range, body) in [
                (
                    "bytes=1-2",
                    StatusCode::PARTIAL_CONTENT,
                    Some("bytes 1-2/4"),
                    "is",
                ),
                (
                    "bytes=9-",
                    StatusCode::RANGE_NOT_SATISFIABLE,
                    Some("bytes */4"),
                    "",
                ),
                ("bytes=0-0,2-3", OK, None, "fish"),
            ] {
                let range = [("range", range)];
                let response = f.response(&file("F00000011"), &room, &range, None).await;
                assert_eq!(response.status(), status);
                let headers = response.headers().clone();
                let header = |name| headers.get(name).map(|value| value.to_str().unwrap());
                assert_eq!(header(header::CONTENT_RANGE), content_range);
                assert_eq!(
                    header(header::ACCEPT_RANGES),
                    content_range.map(|_| "bytes")
                );
                assert_eq!(header(header::CACHE_CONTROL), Some("private"));
                if status == StatusCode::PARTIAL_CONTENT {
                    assert_eq!(header(header::CONTENT_LENGTH), Some("2"));
                    assert_eq!(header(header::CONTENT_TYPE), Some("video/mp4"));
                }
                let bytes = to_bytes(response.into_body(), usize::MAX).await.unwrap();
                assert_eq!(&bytes[..], body.as_bytes());
            }
            // Refused files, another thread's, another channel's and an unknown one.
            let refused = ["F00000009", "F00000010", "F00000099"].map(str::to_owned);
            for id in bad_ids.into_iter().chain(refused) {
                let range = [("range", "bytes=1-2")];
                f.send(&file(&id), &room, &[], None, missing).await;
                f.send(&file(&id), &room, &range, None, missing).await;
            }
            f.send(&file("..%2Fauth.test"), &room, &[], None, missing)
                .await;

            let own = format!("/api/session/api:{}:own", f.machine.0);
            let create = json!({"harness_type":"nanocode"});
            f.send(&own, &room, &[], Some(&create), OK).await;
            assert_eq!(
                f.send(&format!("{own}/files"), &room, &[], None, OK).await,
                json!({"files":[]})
            );
            f.send(&format!("{own}/files/F00000001"), &room, &[], None, missing)
                .await;
            f.send(&files, "test-slackbot-key", &[], None, OK).await;
        })
        .await;
    let f = f.with_admission(&[("API_RS_DISABLE_FILES", "true")]);
    let files = [f.slack("/files"), f.slack("/files/F00000001")];
    for path in &files {
        f.send(path, &room, &[], None, FORBIDDEN).await;
    }
    let f = f.with_admission(&[]);
    sqlx::query("UPDATE api_clients SET allowed_thread_prefixes='{}' WHERE id=$1")
        .bind(decode_oid("acl", &f.machine.0).unwrap())
        .execute(&f.console)
        .await
        .unwrap();
    for path in &files {
        f.send(path, &room, &[], None, FORBIDDEN).await;
    }
}

#[tokio::test]
#[ignore = "requires a disposable session DB with Brain migrations and a test Console DB"]
async fn published_reply_files_are_scoped_to_the_authorized_thread() {
    let f = Fixture::new().await.unwrap();
    let mine = f.native("files", "");
    f.as_person(&f.ada, &mine, Some(&json!({"harness_type":"nanocode"})), OK)
        .await;
    let key = mine.strip_prefix("/api/session/").unwrap();
    let native = format!("att_{}", uuid::Uuid::new_v4().simple());
    let slack = format!("att_{}", uuid::Uuid::new_v4().simple());
    let draft = format!("att_{}", uuid::Uuid::new_v4().simple());
    for (thread, id, published) in [
        (key, &native, true),
        (&f.slack_key, &slack, true),
        (key, &draft, false),
    ] {
        sqlx::query("INSERT INTO nanocode.thread_sessions(thread_key,session_id) VALUES ($1,$2) ON CONFLICT DO NOTHING")
            .bind(thread).bind(id).execute(f.store.pool()).await.unwrap();
        sqlx::query("INSERT INTO nanocode.reply_files(file_id,thread_key,execution_id,name,mimetype,size_bytes,sha256,data,published_at)
            VALUES ($1,$2,'exe_test','plot.png','image/png',4,'hash','fish',CASE WHEN $3 THEN now() END)")
            .bind(id).bind(thread).bind(published).execute(f.store.pool()).await.unwrap();
    }
    let files = format!("{mine}/files");
    let listed = f.as_person(&f.ada, &files, None, OK).await;
    assert_eq!(
        listed,
        json!({"files":[{"id":native,"execution_id":"exe_test","from_agent":true,
        "name":"plot.png","mimetype":"image/png","size":4}]})
    );
    f.as_person(&f.grace, &files, None, FORBIDDEN).await;
    for id in [&draft, &slack] {
        f.as_person(
            &f.ada,
            &format!("{files}/{id}"),
            None,
            StatusCode::NOT_FOUND,
        )
        .await;
    }
    let url = f.slack(&format!("/files/{slack}"));
    let bot = "test-slackbot-key";
    let r = f.response(&url, bot, &[("range", "bytes=1-2")], None).await;
    assert_eq!(r.status(), StatusCode::PARTIAL_CONTENT);
    assert_eq!(r.headers()[header::CONTENT_RANGE], "bytes 1-2/4");
    assert_eq!(
        r.headers()[header::CONTENT_DISPOSITION],
        "inline; filename=\"plot.png\""
    );
    assert_eq!(to_bytes(r.into_body(), 4).await.unwrap(), "is");
    let r = f
        .response(&url, &f.machine.1, &[("range", "bytes=4-")], None)
        .await;
    assert_eq!(r.status(), StatusCode::RANGE_NOT_SATISFIABLE);
    let path = format!(
        "{}/slack",
        url.replace("/api/session/", "/api/internal/session/")
    );
    let body = json!({"slack_file_id":"F12345678"});
    f.send(&path, &f.machine.1, &[], Some(&body), FORBIDDEN)
        .await;
    for _ in 0..2 {
        f.send(&path, bot, &[], Some(&body), OK).await;
    }
    let r = f.response(&url, bot, &[], None).await;
    assert_eq!(r.headers()["x-slack-file-id"], "F12345678");
    let replies = post(async || {
        Json(json!({"ok":true,"messages":[{
            "ts":"1700000000.000100",
            "files":[{"id":"F12345678","mode":"hosted","url_private_download":"https://files.slack.com/bytes"}]
        }]}))
    });
    let service = spawn(Router::new().route("/conversations.replies", replies)).await;
    let merged = crate::slack_proxy::READER_TEST_URL
        .scope(
            service,
            f.send(&f.slack("/files"), &f.machine.1, &[], None, OK),
        )
        .await;
    assert_eq!(merged["files"].as_array().unwrap().len(), 1);
    assert_eq!(merged["files"][0]["id"], "F12345678");
    let f = f.with_admission(&[("COMPLIANCE_ZDR_ENCLAVE", "true")]);
    f.send(&url, bot, &[], None, FORBIDDEN).await;
}

#[tokio::test]
async fn paired_slack_writes_check_the_speaker_without_delegating_credentials() {
    let Some(f) = Fixture::new().await else {
        return;
    };
    let policy =
        json!({&f.channel:{"team_id":TEAM,"allowed_user_ids":[f.grace.slack]}}).to_string();
    let f = f.with_admission(&[("API_RS_CHANNEL_USER_POLICY", &policy)]);
    let bearer = format!("Bearer {}", f.client.1);
    let [ada, grace] = [&f.ada, &f.grace].map(|p| f.issuer.token(&p.email));
    let pair = |jwt| {
        [
            (ACCOUNT_AUTHORIZATION, bearer.as_str()),
            (ACCOUNT_ASSERTION, jwt),
        ]
    };
    let allowed = pair(grace.as_str());
    let forged = json!({"turn_speaker":f.ada.principal,"slack_user_id":f.ada.slack,
        "slack_team_id":TEAM,"requester_principal_foreign_id":f.ada.principal});
    let mut start = execute();
    start["metadata"] = forged.clone();
    *f.status.lock().unwrap() = json!({"running":"exe_1"});
    for (suffix, body) in [("/execute", start), ("/messages", message(forged))] {
        let path = f.slack(suffix);
        for invalid in [&pair(ada.as_str())[..], &allowed[..1], &allowed[1..], &[]] {
            f.send(&path, &f.machine.1, invalid, Some(&body), FORBIDDEN)
                .await;
        }
        f.send(&path, &f.machine.1, &allowed, Some(&body), OK).await;
        let sent = f.last_brain_call("turns");
        assert_eq!(sent["steer"] == true, suffix == "/messages");
        assert_eq!(sent["metadata"]["turn_speaker"], f.grace.principal);
        assert!(sent["metadata"]["account_approver"].is_null());
        let grant = f
            .grants
            .verify(sent["tool_token"].as_str().unwrap())
            .unwrap();
        assert_eq!((&grant.sub, grant.requester), (&f.channel_principal, None));
        assert!(sent["metadata"].get("magnify_note").is_none());
    }
    // Magnify's own client also says what to tell the thread.
    unsafe {
        std::env::set_var("API_MAGNIFY_CLIENT_ID", &f.machine.0);
        std::env::set_var("MAGNIFY_PUBLIC_ORIGIN", "https://magnify.example.test");
    }
    let path = f.slack("/messages");
    let typed = |text: &str| {
        let mut body = message(json!({"speaker":{"name":"Claimed","principal_id":"cu_1"},
            "magnify_note":{"name":"Forged"}}));
        body["messages"][0]["parts"] = json!([{"type":"text","text":text}]);
        body
    };
    let long = format!("[Claimed · cu_1] {}", "é".repeat(400));
    for (text, expected) in [
        (
            "[Claimed · cu_1] Only  <!here>\nover $10",
            Some("Only <!here> over $10".to_owned()),
        ),
        ("[Claimed · cu_1]", Some(String::new())),
        (&long, Some("é".repeat(299) + "…")),
        ("[Ada · cu_2] Not in Magnify's form", None),
    ] {
        f.send(&path, &f.machine.1, &allowed, Some(&typed(text)), OK)
            .await;
        let sent = f.last_brain_call("turns");
        let note = &sent["metadata"]["magnify_note"];
        assert_eq!(note["text"].as_str().map(str::to_owned), expected);
        if expected.is_some() {
            assert_eq!(note["name"], "Grace");
            let key = path.split('/').nth(3).unwrap();
            let url = format!(
                "https://magnify.example.test/share#/threads/{}",
                key.replace(':', "%3A")
            );
            assert_eq!(note["url"], url);
        }
    }
    // Question routes verify the same paired speaker on a listed channel.
    *f.questions.lock().unwrap() = vec![json!({
        "request_id": "q1",
        "execution_id": "exe_1",
        "requester_user_id": f.grace.slack,
        "questions": [],
        "status": "pending"
    })];
    let answer = json!({"execution_id":"exe_1","answers":{},"responder_user_id":f.grace.slack});
    let list = f.slack("/user-input");
    let one = f.slack("/user-input/q1");
    for invalid in [&pair(ada.as_str())[..], &allowed[..1], &allowed[1..], &[]] {
        f.send(&list, &f.machine.1, invalid, None, FORBIDDEN).await;
        f.send(&one, &f.machine.1, invalid, None, FORBIDDEN).await;
        f.send(&one, &f.machine.1, invalid, Some(&answer), FORBIDDEN)
            .await;
    }
    let listed = f.send(&list, &f.machine.1, &allowed, None, OK).await;
    assert_eq!(listed["requests"].as_array().unwrap().len(), 1);
    f.send(&one, &f.machine.1, &allowed, None, OK).await;
    f.send(&one, &f.machine.1, &allowed, Some(&answer), OK)
        .await;

    // This proof adds no machine read access.
    f.send(
        &f.slack("/transcript"),
        &f.machine.1,
        &allowed,
        None,
        FORBIDDEN,
    )
    .await;
}

#[tokio::test]
async fn foreign_workspace_paired_speaker_is_refused_on_unlisted_slack_channel() {
    let Some(f) = Fixture::new().await else {
        return;
    };
    let outsider_email = format!("outsider-{}@example.test", uuid::Uuid::new_v4());
    let outsider_id: i64 = sqlx::query_scalar(
        "INSERT INTO users(email,name,status,created_at,updated_at)
         VALUES ($1,'Outsider','active',now(),now()) RETURNING id",
    )
    .bind(&outsider_email)
    .fetch_one(&f.console)
    .await
    .unwrap();
    sqlx::query(
        "INSERT INTO principals(kind,console_user_id,created_by_id,created_at,updated_at)
         VALUES ('user',$1,$1,now(),now())",
    )
    .bind(outsider_id)
    .execute(&f.console)
    .await
    .unwrap();
    sqlx::query(
        "INSERT INTO user_identities(user_id,provider,team_id,subject,created_at,updated_at)
         VALUES ($1,'slack','T99999999','U99999999',now(),now())",
    )
    .bind(outsider_id)
    .execute(&f.console)
    .await
    .unwrap();

    let bearer = format!("Bearer {}", f.client.1);
    let outsider_jwt = f.issuer.token(&outsider_email);
    let outsider = [
        (ACCOUNT_AUTHORIZATION, bearer.as_str()),
        (ACCOUNT_ASSERTION, outsider_jwt.as_str()),
    ];
    let answer = json!({"execution_id":"exe_1","answers":{}});
    // Even on an unlisted channel, a user linked to another Slack workspace is refused.
    f.send(
        &f.slack("/execute"),
        &f.machine.1,
        &outsider,
        Some(&execute()),
        FORBIDDEN,
    )
    .await;
    f.send(
        &f.slack("/messages"),
        &f.machine.1,
        &outsider,
        Some(&message(json!({}))),
        FORBIDDEN,
    )
    .await;
    f.send(
        &f.slack("/user-input"),
        &f.machine.1,
        &outsider,
        None,
        FORBIDDEN,
    )
    .await;
    f.send(
        &f.slack("/user-input/q1"),
        &f.machine.1,
        &outsider,
        Some(&answer),
        FORBIDDEN,
    )
    .await;
}

#[tokio::test]
async fn channel_policy_and_zdr_apply_to_api_clients() {
    let Some(f) = Fixture::new().await else {
        return;
    };
    let policy = json!({&f.channel:{"team_id":TEAM,"allowed_user_ids":[f.ada.slack]}}).to_string();
    let shared = ("SLACKBOTV2_CHANNEL_USER_POLICY", policy.as_str());
    let f = f.with_admission(&[shared]);
    let list = "/api/sessions?view=all_active";
    for (suffix, body) in [
        ("", None),
        ("/transcript", None),
        ("/events", None),
        ("/user-input", None),
        ("/messages", Some(message(json!({})))),
        ("/execute", Some(execute())),
        ("/interrupt", Some(json!({}))),
    ] {
        let path = f.slack(suffix);
        f.as_person(&f.ada, &path, body.as_ref(), OK).await;
        f.as_person(&f.grace, &path, body.as_ref(), FORBIDDEN).await;
        // A machine has no verified user to match the allowlist.
        f.send(&path, &f.machine.1, &[], body.as_ref(), FORBIDDEN)
            .await;
    }
    for (person, count) in [(&f.ada, 1), (&f.grace, 0)] {
        let listed = f.as_person(person, list, None, OK).await;
        assert_eq!(listed["eligible_channel_count"], count);
    }
    let create = json!({"harness_type":"nanocode"});
    f.as_person(&f.ada, &f.native("open", ""), Some(&create), OK)
        .await;

    let zdr = ("COMPLIANCE_ZDR_ENCLAVE", "true");
    let f = f.with_admission(&[shared, zdr, ("API_RS_DISABLE_FILES", "true")]);
    f.as_person(&f.ada, &f.slack(""), None, OK).await;
    f.as_person(&f.grace, &f.slack(""), None, FORBIDDEN).await;
    f.as_person(&f.ada, &f.native("open", ""), None, FORBIDDEN)
        .await;
    f.as_person(&f.ada, &f.native("new", ""), Some(&create), FORBIDDEN)
        .await;
    let mine = f.as_person(&f.ada, "/api/sessions?view=my", None, OK).await;
    assert!(!mine.to_string().contains("api:acl_"));
    f.as_person(&f.ada, &f.slack("/execute"), Some(&execute()), OK)
        .await;
    let line = json!({"type":"user","message":{"content":[
        {"type":"attachment","mimeType":"application/pdf","dataBase64":"JVBERi0="}]}});
    let file = json!({"input_lines":[line.to_string()]});
    f.as_person(&f.ada, &f.slack("/execute"), Some(&file), FORBIDDEN)
        .await;
    let upload = json!({"messages":[{"role":"user","metadata":{},"parts":[{"type":"image"}]}]});
    f.as_person(&f.ada, &f.slack("/messages"), Some(&upload), FORBIDDEN)
        .await;

    // Without a policy the enclave approves nobody.
    let f = f.with_admission(&[zdr]);
    f.as_person(&f.ada, &f.slack(""), None, FORBIDDEN).await;
    f.send(&f.slack(""), &f.machine.1, &[], None, FORBIDDEN)
        .await;
}

#[tokio::test]
async fn zdr_native_sessions_require_the_selected_machine_principal() {
    let Some(f) = Fixture::new().await else {
        return;
    };
    let key = format!("api:{}:case:abc:123", f.machine.0);
    let path = format!("/api/session/{key}");
    let old = format!("/api/session/api:{}:old", f.machine.0);
    let catalog = "/api/sessions/dispatch";
    let create = json!({"harness_type":"nanocode", "metadata":{"user_email":f.ada.email}});
    // This existing session and the new one have the same owner and client.
    f.send(&old, &f.machine.1, &[], Some(&create), OK).await;

    let service = "service-magnify-compliance";
    let zdr = ("COMPLIANCE_ZDR_ENCLAVE", "true");
    let f = f.with_admission(&[
        zdr,
        ("API_RS_NATIVE_SESSION_PRINCIPALS", service),
        ("API_RS_DISABLE_FILES", "true"),
    ]);
    let token = &f.machine.1;
    let machine = async |path: &str, body: Option<&Value>, status| {
        f.send(path, token, &[], body, status).await
    };
    machine(catalog, None, FORBIDDEN).await;
    machine(&path, Some(&create), FORBIDDEN).await;

    // Leave the unlisted principal as the default for both clients.
    let admin = centaur_console_db::system_user_id(&f.console)
        .await
        .unwrap();
    let id: i64 = sqlx::query_scalar(
        "INSERT INTO principals(kind,foreign_id,created_by_id,created_at,updated_at)
         VALUES ('workflow',$1,$2,now(),now()) RETURNING id",
    )
    .bind(service)
    .bind(admin)
    .fetch_one(&f.console)
    .await
    .unwrap();
    for client in [&f.machine.0, &f.client.0] {
        attach_api_client_principal(&f.console, decode_oid("acl", client).unwrap(), id)
            .await
            .unwrap();
    }
    machine(catalog, None, OK).await;
    f.as_person(&f.ada, catalog, None, FORBIDDEN).await;
    f.as_person(&f.ada, &f.native("p:mine", ""), Some(&create), FORBIDDEN)
        .await;
    machine(&f.native("case:abc:123", ""), Some(&create), FORBIDDEN).await;
    machine(&f.slack(""), None, FORBIDDEN).await;
    machine("/api/session/slack:T1:C999:1.2", None, FORBIDDEN).await;

    let mut denied = create.clone();
    denied["principal"] = json!(f.shared_principal);
    for request in [&create, &denied] {
        machine(&path, Some(request), FORBIDDEN).await;
    }
    assert!(matches!(
        f.store.get_session(&ThreadKey::parse(&key).unwrap()).await,
        Err(centaur_session_sqlx::SessionStoreError::NotFound { .. })
    ));
    let mut allowed = create.clone();
    allowed["principal"] = json!(service);
    let session = machine(&path, Some(&allowed), OK).await;
    assert_eq!(session["iron_control_principal"], oid("prn", id));
    machine(&path, Some(&denied), FORBIDDEN).await;
    machine(&old, Some(&allowed), FORBIDDEN).await;
    for (suffix, body) in [
        ("", None),
        ("", Some(create)),
        ("/messages", Some(message(json!({})))),
        ("/execute", Some(execute())),
        ("/transcript", None),
    ] {
        machine(&format!("{path}{suffix}"), body.as_ref(), OK).await;
        machine(&format!("{old}{suffix}"), body.as_ref(), FORBIDDEN).await;
    }
    let upload = json!({"messages":[{"role":"user","metadata":{},"parts":[{"type":"image"}]}]});
    machine(&format!("{path}/messages"), Some(&upload), FORBIDDEN).await;
    let list = format!("/api/sessions?view=my&user_email={}", f.ada.email);
    let rows = machine(&list, None, OK).await;
    assert_eq!(rows["eligible_channel_count"], 0);
    assert_eq!(rows["sessions"].as_array().unwrap().len(), 1);
    assert_eq!(rows["sessions"][0]["thread_key"], key);

    // The runtime only accepts dispatch commands in native p: and s: rooms.
    let start = json!({"op":"start","speaker_id":"member","client_message_id":"first",
        "text":"Compare","mode":"swarm"});
    machine(&format!("{path}/dispatch"), Some(&start), FORBIDDEN).await;
    let room = format!("/api/session/api:{}:s:room", f.machine.0);
    machine(&room, Some(&allowed), OK).await;
    machine(&format!("{room}/dispatch"), Some(&start), OK).await;

    let stream = f
        .response(&format!("{path}/events"), token, &[], None)
        .await;
    assert_eq!(stream.status(), OK);
    let f = f.with_admission(&[zdr]);
    f.send(&path, &f.machine.1, &[], None, FORBIDDEN).await;
    f.send(catalog, &f.machine.1, &[], None, FORBIDDEN).await;

    // The open stream still has the original policy but cannot verify the client.
    f.console.close().await;
    let body = tokio::time::timeout(
        Duration::from_secs(5),
        to_bytes(stream.into_body(), usize::MAX),
    )
    .await
    .unwrap()
    .unwrap();
    assert!(String::from_utf8_lossy(&body).contains("access ended"));
}

#[tokio::test]
async fn open_event_streams_end_with_the_persons_access() {
    let Some(f) = Fixture::new().await else {
        return;
    };
    let create = json!({"harness_type":"nanocode"});
    f.as_person(&f.ada, &f.native("live", ""), Some(&create), OK)
        .await;
    let paths = [f.native("live", "/events"), f.slack("/events")];
    let open = async |assertion: &str| {
        let mut streams = vec![];
        for path in &paths {
            let headers = [("x-centaur-user-assertion", assertion)];
            let response = f.response(path, &f.client.1, &headers, None).await;
            assert_eq!(response.status(), OK);
            streams.push(tokio::spawn(to_bytes(response.into_body(), usize::MAX)));
        }
        streams
    };
    let ended = async |streams: Vec<tokio::task::JoinHandle<Result<_, axum::Error>>>| {
        for stream in streams {
            let body: axum::body::Bytes = tokio::time::timeout(Duration::from_secs(10), stream)
                .await
                .expect("the stream ends")
                .unwrap()
                .unwrap();
            assert!(String::from_utf8_lossy(&body).contains("access ended"));
        }
    };
    let streams = open(&f.issuer.token(&f.ada.email)).await;
    tokio::time::sleep(Duration::from_millis(350)).await;
    assert!(streams.iter().all(|stream| !stream.is_finished()));
    sqlx::query("UPDATE users SET status='disabled' WHERE email=$1")
        .bind(&f.ada.email)
        .execute(&f.console)
        .await
        .unwrap();
    ended(streams).await;

    // The assertion's own expiry ends a stream too.
    sqlx::query("UPDATE users SET status='active' WHERE email=$1")
        .bind(&f.ada.email)
        .execute(&f.console)
        .await
        .unwrap();
    let now = time::OffsetDateTime::now_utc().unix_timestamp();
    let brief = f.issuer.sign(
        &json!({"iss":crate::user_assertion::tests::ISSUER,"aud":"aud-1",
        "email":f.ada.email,"exp":now + 2}),
    );
    ended(open(&brief).await).await;
}

#[tokio::test]
async fn only_new_delegated_slack_turns_notify_the_mirror_without_waiting_for_it() {
    let Some(f) = Fixture::new().await else {
        return;
    };
    let (sent, mut received) = tokio::sync::mpsc::unbounded_channel();
    let mirror = Router::new().route(
        "/mirror",
        post(
            move |headers: axum::http::HeaderMap, Json(body): Json<Value>| async move {
                let slow = body["prompt_preview"] == "slow";
                sent.send((headers, body)).unwrap();
                if slow {
                    std::future::pending().await
                } else {
                    StatusCode::SERVICE_UNAVAILABLE
                }
            },
        ),
    );
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let url = format!("http://{}/mirror", listener.local_addr().unwrap());
    tokio::spawn(async move { axum::serve(listener, mirror).await.unwrap() });
    let endpoint = ("API_RS_SLACK_MIRROR_URL", url.as_str());
    let auth = ("SLACKBOT_API_KEY", "test-slackbot-key");
    let path = f.slack("/execute");
    let mut turn = execute();
    turn["metadata"] = json!({"slack_user_id":f.grace.slack, "user_name":"Grace",
        "requester_principal_foreign_id":f.grace.principal});
    let f = f.with_admission(&[auth]);
    f.as_person(&f.ada, &path, Some(&turn), OK).await;
    let f = f.with_admission(&[endpoint]);
    f.as_person(&f.ada, &path, Some(&turn), OK).await;
    let policy = json!({&f.channel:{"team_id":TEAM,"allowed_user_ids":[f.ada.slack]}}).to_string();
    let f = f.with_admission(&[
        endpoint,
        auth,
        ("COMPLIANCE_ZDR_ENCLAVE", "true"),
        ("API_RS_CHANNEL_USER_POLICY", &policy),
    ]);
    f.as_person(&f.ada, &path, Some(&turn), OK).await;
    let f = f.with_admission(&[endpoint, auth]);
    f.send(&path, &f.machine.1, &[], Some(&turn), OK).await;
    f.send(&path, "test-slackbot-key", &[], Some(&execute()), OK)
        .await;
    let create = json!({"harness_type":"nanocode"});
    f.as_person(&f.ada, &f.native("own", ""), Some(&create), OK)
        .await;
    f.as_person(&f.ada, &f.native("own", "/execute"), Some(&turn), OK)
        .await;

    turn["idempotency_key"] = json!("once");
    let started = f.as_person(&f.ada, &path, Some(&turn), OK).await;
    let wait = Duration::from_secs(2);
    let (headers, body) = tokio::time::timeout(wait, received.recv())
        .await
        .unwrap()
        .unwrap();
    assert_eq!(headers[header::AUTHORIZATION], "Bearer test-slackbot-key");
    assert_eq!(
        body,
        json!({
            "thread_key": f.slack_key, "execution_id": started["execution_id"],
            "requester_principal_foreign_id": f.ada.principal,
            "requester_display_name": "Ada", "requester_slack_user_id": f.ada.slack,
            "prompt_preview": "hi",
        })
    );
    let replay = f.as_person(&f.ada, &path, Some(&turn), OK).await;
    assert_eq!(replay["created"], false);
    let line = json!({"type":"user","message":{"content":"slow"}});
    let slow = json!({"input_lines":[line.to_string()]});
    tokio::time::timeout(wait, f.as_person(&f.ada, &path, Some(&slow), OK))
        .await
        .unwrap();
    let (_, body) = tokio::time::timeout(wait, received.recv())
        .await
        .unwrap()
        .unwrap();
    assert_eq!(body["prompt_preview"], "slow");
    assert!(
        tokio::time::timeout(Duration::from_millis(150), received.recv())
            .await
            .is_err()
    );
}

#[tokio::test]
async fn settings_require_a_client_and_person_pair() {
    let Some(mut f) = Fixture::new().await else {
        return;
    };
    // Exercise the host filter that is installed when the Console shares the listener.
    let console = crate::ConsoleSessionConfig::from_settings(
        Some("test-only-session-key"),
        Some("https://console.example.test"),
    )
    .unwrap()
    .unwrap();
    f.app = build_router_with_app_state(f.state.clone().with_console_session(console));
    let path = "/api/me/settings";
    f.send(path, &f.machine.1, &[], None, FORBIDDEN).await;
    f.as_person(&f.grace, path, None, FORBIDDEN).await;
    use centaur_console_db::areas::automation as db;
    let mut ids = vec![];
    let mut tasks = vec![];
    for person in [&f.ada, &f.grace] {
        let uid: i64 = sqlx::query_scalar("select id from users where email=$1")
            .bind(&person.email)
            .fetch_one(&f.console)
            .await
            .unwrap();
        let skill = db::create_skill(
            &f.console,
            uid,
            db::SkillDraft {
                name: Some(format!("example-{uid}")),
                description: Some("Test skill".into()),
                content: Some("Private instructions".into()),
                visibility: Some("private".into()),
                ..Default::default()
            },
            &[],
            &[],
        )
        .await
        .unwrap();
        ids.push(skill.oid());
        let task: i64=sqlx::query_scalar("insert into scheduled_tasks(name,prompt,author_id,delivery_channel,cron_expression,timezone,enabled,next_run_at,created_at,updated_at) values ('demo','test',$1,$2,'0 9 * * *','UTC',true,now()+interval '1 hour',now(),now()) returning id").bind(uid).bind(&person.slack).fetch_one(&f.console).await.unwrap();
        tasks.push(oid("tsk", task));
    }
    let own = f.as_person(&f.ada, path, None, OK).await;
    let assertion = f.issuer.token(&f.ada.email);
    let public = [
        ("host", "console.example.test"),
        ("x-centaur-user-assertion", assertion.as_str()),
    ];
    for body in [None, Some(&json!({}))] {
        let response = f.response(path, &f.client.1, &public, body).await;
        assert_eq!(response.status(), StatusCode::NOT_FOUND);
    }
    assert_eq!(own["skills"].as_array().unwrap().len(), 1);
    assert_eq!(own["skills"][0]["id"], ids[0]);
    assert!(!own.to_string().contains("Private instructions"));
    assert_eq!(own["schedules"].as_array().unwrap().len(), 1);
    assert_eq!(own["schedules"][0]["id"], tasks[0]);
    assert!(own["schedules"][0]["nextRunAt"].is_string());
    // Grace has the opposite states and newer rows for both providers.
    sqlx::query(
        "insert into oauth_apps(slug,provider,client_id,created_by_id,created_at,updated_at)
         select slug,provider,'example',u.id,now(),now() from users u
         cross join (values ('google-gmail-drafts','google'),('slack','slack')) a(slug,provider)
         where u.email=$1",
    )
    .bind(&f.ada.email)
    .execute(&f.console)
    .await
    .unwrap();
    sqlx::query(
        "insert into broker_credentials(oauth_app_id,created_by_id,token_endpoint,dead,created_at,updated_at)
         select a.id,u.id,'https://example.invalid/token',(a.slug='slack')=(u.email=$1),
                now(),now()+case when u.email=$2 then interval '1 second' else interval '0 seconds' end
         from oauth_apps a cross join users u where u.email in ($1,$2)
         and a.slug in ('slack','google-gmail-drafts')",
    )
    .bind(&f.ada.email)
    .bind(&f.grace.email)
    .execute(&f.console)
    .await
    .unwrap();
    let states = f.as_person(&f.ada, path, None, OK).await;
    assert_eq!(
        states["integrations"],
        json!([
            {"slug":"google-gmail-drafts","enabled":true,"status":"connected"},
            {"slug":"slack","enabled":true,"status":"needs_reconnect"}
        ])
    );
    // A token row alone cannot serve an approved call.
    sqlx::query("UPDATE broker_credentials SET dead=false WHERE oauth_app_id=(SELECT id FROM oauth_apps WHERE slug='slack')")
        .execute(&f.console).await.unwrap();
    assert_eq!(
        f.as_person(&f.ada, path, None, OK).await["integrations"],
        states["integrations"]
    );
    sqlx::query(
        "update broker_credentials set dead=true,dead_reason='disconnected'
         where created_by_id=(select id from users where email=$1)",
    )
    .bind(&f.ada.email)
    .execute(&f.console)
    .await
    .unwrap();
    let disconnected = f.as_person(&f.ada, path, None, OK).await;
    assert_eq!(
        disconnected["integrations"],
        json!([
            {"slug":"google-gmail-drafts","enabled":true,"status":"available"},
            {"slug":"slack","enabled":true,"status":"available"}
        ])
    );
    let other = f
        .as_person(
            &f.ada,
            &format!("{path}?user_email={}", f.grace.email),
            None,
            OK,
        )
        .await;
    let change =
        json!({"kind":"skill","id":ids[0],"enabled":true,"version":own["skills"][0]["version"]});
    f.as_person(&f.grace, path, Some(&change), FORBIDDEN).await;
    let mut foreign = change.clone();
    foreign["id"] = json!(ids[1]);
    f.as_person(&f.ada, path, Some(&foreign), StatusCode::BAD_REQUEST)
        .await;
    let result = f.as_person(&f.ada, path, Some(&change), OK).await;
    assert_eq!(result["skills"][0]["listed"], true);
    f.as_person(&f.ada, path, Some(&change), StatusCode::BAD_REQUEST)
        .await;
    assert_eq!(disconnected, other);
    let change = |index: usize, enabled: bool| json!({"kind":"schedule","id":tasks[index],"enabled":enabled});
    f.as_person(
        &f.ada,
        path,
        Some(&change(1, false)),
        StatusCode::BAD_REQUEST,
    )
    .await;
    for enabled in [false, true] {
        let saved = f
            .as_person(&f.ada, path, Some(&change(0, enabled)), OK)
            .await;
        assert_eq!(saved["schedules"][0]["enabled"], enabled);
    }
    assert!(
        !f.issuer
            .assertions(&f.client.0)
            .settings_allowed(&f.client.0, &f.ada.principal)
    );
}

#[tokio::test]
async fn dispatch_uses_only_the_attached_machine_session_and_a_dedicated_command() {
    let Some(f) = Fixture::new().await else {
        return;
    };
    let (client, token) = &f.machine;
    let catalog = "/api/sessions/dispatch";
    assert_eq!(
        f.send(catalog, token, &[], None, OK).await,
        json!(["compare", "swarm"])
    );
    f.as_person(&f.ada, catalog, None, FORBIDDEN).await;
    let start = json!({"op":"start","speaker_id":"member","client_message_id":"first",
        "text":"Decide from the supplied facts","mode":"swarm"});
    let create = json!({"harness_type":"nanocode","principal":f.shared_principal});
    let native = format!("/api/session/api:{client}:s:room");
    let path = format!("{native}/dispatch");
    f.send(&native, token, &[], Some(&create), OK).await;
    for other in [f.slack("/dispatch"), f.native("s:other", "/dispatch")] {
        f.send(&other, token, &[], Some(&start), FORBIDDEN).await;
    }
    let personal = f.native("s:private", "");
    f.as_person(
        &f.ada,
        &personal,
        Some(&json!({"harness_type":"nanocode"})),
        OK,
    )
    .await;
    f.as_person(
        &f.ada,
        &format!("{personal}/dispatch"),
        Some(&start),
        FORBIDDEN,
    )
    .await;
    let mut invalid = start.clone();
    invalid["speaker_id"] = json!("");
    f.send(&path, token, &[], Some(&invalid), StatusCode::BAD_REQUEST)
        .await;
    assert!(
        !f.brain
            .lock()
            .unwrap()
            .iter()
            .any(|(name, _)| name == "dispatch")
    );
    let receipt = f.send(&path, token, &[], Some(&start), OK).await;
    assert_eq!(receipt["mode"], "swarm");
    let forwarded = f.last_brain_call("dispatch");
    assert_eq!(forwarded["client_id"], json!(client));
    assert_eq!(forwarded["command"], start);
    assert_eq!(forwarded["request_id"], receipt["execution_id"]);
    assert_eq!(f.send(&path, token, &[], Some(&start), OK).await, receipt);
    let steer = json!({"op":"steer","speaker_id":"member","text":"Consider cost","node_id":"one",
        "execution_id":receipt["execution_id"],"client_message_id":"second"});
    let ack = f.send(&path, token, &[], Some(&steer), OK).await;
    assert_eq!(ack["recipients"][0]["node_id"], "one");
    assert_eq!(ack["execution_id"], receipt["execution_id"]);
    let forwarded = f.last_brain_call("dispatch");
    assert_eq!(forwarded["command"], steer);
    assert!(forwarded["tool_token"].is_null());
    assert!(
        !f.brain
            .lock()
            .unwrap()
            .iter()
            .any(|(name, _)| name == "turns")
    );
}

#[tokio::test]
async fn account_decisions_need_both_room_authority_and_verified_person() {
    let Some(f) = Fixture::new().await else {
        return;
    };
    let room = format!(
        "/api/session/api:{}:s:{}",
        f.machine.0,
        uuid::Uuid::new_v4()
    );
    f.send(
        &room,
        &f.machine.1,
        &[],
        Some(&json!({"harness_type":"nanocode","principal":f.shared_principal})),
        OK,
    )
    .await;
    let path = format!("{room}/account-approvals");
    let jwt = f.issuer.token(&f.ada.email);
    let delegated = format!("Bearer {}", f.client.1);
    let headers = [
        ("x-centaur-account-authorization", delegated.as_str()),
        ("x-centaur-account-assertion", jwt.as_str()),
    ];
    for incomplete in [&headers[..1], &headers[1..], &headers[..0]] {
        f.send(&path, &f.machine.1, incomplete, None, FORBIDDEN)
            .await;
    }
    let mut duplicate = headers.to_vec();
    duplicate.push(headers[1]);
    f.send(&path, &f.machine.1, &duplicate, None, FORBIDDEN)
        .await;
    let other_jwt = f.issuer.token(&f.grace.email);
    let other = [
        headers[0],
        ("x-centaur-account-assertion", other_jwt.as_str()),
    ];
    // Even a stale private response for a former pilot must become a status-only row.
    let public = json!({"approval_id":"a","execution_id":"e","owner_principal":f.grace.principal,
        "status":"pending","expires_at":"2030-01-01T00:00:00Z"});
    let mut pending = public.clone();
    pending["request"] = json!({"details":"synthetic-private"});
    pending["payload_hash"] = json!("bound-hash");
    pending["binding"] = json!("private-binding");
    f.approvals.lock().unwrap().push(pending.clone());
    for (intent, status) in [
        ("preview", "allowed"),
        ("share", "pending"),
        ("send", "declined"),
    ] {
        pending["slack_intent"] = json!(intent);
        pending["status"] = json!(status);
        f.approvals.lock().unwrap().push(pending.clone());
    }
    for auth in [&other, &headers] {
        let view = f.send(&path, &f.machine.1, auth, None, OK).await;
        assert_eq!(view["approvals"], json!([public]));
        assert_eq!(view["can_request"], false);
    }
    f.approvals.lock().unwrap().clear();
    f.send(
        &path,
        &f.machine.1,
        &other,
        Some(&json!({"id":"a","choice":"allow","payload_hash":"bound-hash"})),
        FORBIDDEN,
    )
    .await;
    f.send(
        &format!("{room}/execute"),
        &f.machine.1,
        &other,
        Some(&execute()),
        OK,
    )
    .await;
    assert!(f.last_brain_call("turns")["metadata"]["account_approver"].is_null());
    let response = f.send(&path, &f.machine.1, &headers, None, OK).await;
    assert_eq!(response["viewer"], f.ada.principal);
    let mut input = execute();
    input["metadata"] = json!({"account_approver":{"principal":f.grace.principal}});
    f.send(
        &format!("{room}/execute"),
        &f.machine.1,
        &headers,
        Some(&input),
        OK,
    )
    .await;
    let turn = f.last_brain_call("turns");
    // Someone enrolled without an account can only be told to connect one.
    let approver = &turn["metadata"]["account_approver"];
    assert_eq!(approver["principal"], json!(f.ada.principal));
    assert_eq!(approver["accounts"], json!([]));
    assert!(approver.get("read_pass").is_none());
    assert!(turn["metadata"]["api_client_id"].is_string());
    let grant = f
        .grants
        .verify(turn["tool_token"].as_str().unwrap())
        .unwrap();
    assert_eq!(grant.sub, f.shared_principal);
    assert_eq!(grant.requester, None);
    assert!(!turn.to_string().contains(&jwt));
    // A steer carries the same verified person, never a client's claim.
    *f.status.lock().unwrap() = json!({"running":"exe_1"});
    let messages = format!("{room}/messages");
    let follow = |id: &str| {
        json!({"messages":[{"client_message_id":id,"role":"user",
            "parts":[{"type":"text","text":"and keep it short"}],
            "metadata":{"account_approver":{"principal":f.grace.principal}}}]})
    };
    f.send(&messages, &f.machine.1, &headers, Some(&follow("own")), OK)
        .await;
    let steer = f.last_brain_call("turns");
    assert_eq!(steer["steer"], true);
    assert_eq!(
        steer["metadata"]["account_approver"],
        json!({"principal":f.ada.principal})
    );
    assert!(!steer.to_string().contains(&jwt));
    f.send(&messages, &f.machine.1, &[], Some(&follow("claimed")), OK)
        .await;
    let steer = f.last_brain_call("turns");
    assert_eq!(steer["steer"], true);
    assert!(steer["metadata"].get("account_approver").is_none());
    f.send(&messages, &f.machine.1, &other, Some(&follow("other")), OK)
        .await;
    assert_eq!(
        f.last_brain_call("turns")["metadata"]["turn_speaker"],
        f.grace.principal
    );
    f.send(
        &messages,
        &f.machine.1,
        &headers[..1],
        Some(&follow("half")),
        FORBIDDEN,
    )
    .await;
    let decision = json!({"id":"a","choice":"allow","payload_hash":"h"});
    f.send(&path, &f.machine.1, &headers, Some(&decision), OK)
        .await;
    assert_eq!(
        f.last_brain_call("account-approvals"),
        json!({"decision":decision,"viewer":f.ada.principal})
    );
}

#[tokio::test]
async fn approved_binding_follows_the_live_user_and_direct_grant() {
    use centaur_console_db::{SecretValues, account_grants, approved_account_config};
    let Some(f) = Fixture::new().await else {
        return;
    };
    let pool = &f.console;
    let id = decode_oid("prn", &f.ada.principal).unwrap();
    let grace = decode_oid("prn", &f.grace.principal).unwrap();
    sqlx::query("WITH person AS (SELECT id,email FROM users WHERE email=$1),
        apps AS (INSERT INTO oauth_apps(slug,provider,client_id,created_by_id,enabled,created_at,updated_at,allowed_scopes)
        SELECT slug,provider,'synthetic',person.id,provider='slack',now(),now(),
               CASE WHEN provider='slack' THEN jsonb_build_array('channels:read','channels:history','groups:read','groups:history','chat:write')
                    ELSE '[]'::jsonb END FROM person
        CROSS JOIN (VALUES ('google-gmail-drafts','google'),('slack','slack')) a(slug,provider)
        RETURNING id,provider),
        creds AS (INSERT INTO broker_credentials(oauth_app_id,created_by_id,token_endpoint,provider_subject,
                        provider_email,labels,scopes,access_token,created_at,updated_at)
        SELECT a.id,u.id,'https://example.invalid',case when a.provider='slack' then $2::text else 'account-1' end,
            u.email,jsonb_build_object('slack_team_id',$3::text),
            case when a.provider='slack' then jsonb_build_array('channels:read','channels:history','groups:read','groups:history','chat:write')
                 else jsonb_build_array('https://www.googleapis.com/auth/gmail.compose') end,
            'not-a-live-credential',now(),now() FROM apps a,person u RETURNING id,created_by_id,scopes ? 'channels:read' AS is_slack),
        wrappers AS (INSERT INTO static_secrets(broker_credential_id,created_by_id,inject_config,created_at,updated_at)
        SELECT id,created_by_id,jsonb_build_object('header','Authorization'),now(),now() FROM creds RETURNING *),
        sources AS (INSERT INTO secret_sources(static_secret_id,source_type,broker_credential_id,created_at,updated_at)
        SELECT id,'token_broker',broker_credential_id,now(),now() FROM wrappers),
        rules AS (INSERT INTO request_rules(static_secret_id,host,http_methods,paths,created_at,updated_at)
        SELECT w.id,case when c.is_slack then 'slack.com' else 'example.invalid' end,
            jsonb_build_array('GET'),case when c.is_slack then
                 jsonb_build_array('/api/conversations.list','/api/conversations.info','/api/conversations.history')
                 else '[]'::jsonb end,now(),now() FROM wrappers w JOIN creds c ON c.id=w.broker_credential_id
        UNION ALL SELECT w.id,'slack.com',jsonb_build_array('POST'),jsonb_build_array('/api/chat.postMessage'),now(),now()
        FROM wrappers w JOIN creds c ON c.id=w.broker_credential_id WHERE c.is_slack)
        INSERT INTO grants(principal_id,static_secret_id,created_by_id,priority,created_at,updated_at)
        SELECT $4,id,created_by_id,0,now(),now() FROM wrappers")
        .bind(&f.ada.email).bind(&f.ada.slack).bind(TEAM).bind(id).execute(pool).await.unwrap();
    let accounts = account_grants(pool, id).await.unwrap();
    assert_eq!(accounts.len(), 2);
    assert_eq!(accounts[0]["app"], "google-gmail-drafts");
    assert_eq!(accounts[1]["team"], TEAM);
    assert_eq!(accounts[1]["member"], f.ada.slack);
    assert!(account_grants(pool, grace).await.unwrap().is_empty());
    assert!(
        !json!(accounts)
            .to_string()
            .contains("not-a-live-credential")
    );
    let binding = accounts[0]["binding"].as_str().unwrap();
    let lookup =
        |principal| approved_account_config(pool, SecretValues::Redacted, principal, binding);
    let approved = lookup(id).await.unwrap().unwrap();
    assert_eq!(
        approved["rules"].as_array().unwrap().last().unwrap(),
        &json!({"host":"gmail.mtls.googleapis.com","methods":["POST"],
            "paths":["/gmail/v1/users/me/messages/send","/gmail/v1/users/me/drafts/send"]})
    );
    // The same connection in an ordinary turn keeps only its stored rules.
    let subject = centaur_console_db::Subject {
        principal_id: id,
        principal: None,
        console_user_id: None,
        console_user_email: None,
        slack_history_channel_ids: &json!([]),
        proxy_labels: &json!({}),
    };
    let ordinary =
        centaur_console_db::build_config(pool, SecretValues::Redacted, &subject, None, None).await;
    let slack = accounts[1]["binding"].as_str().unwrap();
    let slack = approved_account_config(pool, SecretValues::Redacted, id, slack).await;
    for config in [
        format!("{:?}", ordinary.unwrap()),
        format!("{:?}", slack.unwrap().unwrap()),
    ] {
        assert!(config.contains("rules") && !config.contains("/send"));
    }
    assert!(lookup(grace).await.unwrap().is_none());

    let room = format!(
        "/api/session/api:{}:s:{}",
        f.machine.0,
        uuid::Uuid::new_v4()
    );
    f.send(
        &room,
        &f.machine.1,
        &[],
        Some(&json!({"harness_type":"nanocode","principal":f.shared_principal})),
        OK,
    )
    .await;
    let path = format!("{room}/account-approvals");
    let jwt = f.issuer.token(&f.ada.email);
    let delegated = format!("Bearer {}", f.client.1);
    let headers = [
        ("x-centaur-account-authorization", delegated.as_str()),
        ("x-centaur-account-assertion", jwt.as_str()),
    ];
    f.send(
        &format!("{room}/execute"),
        &f.machine.1,
        &headers,
        Some(&execute()),
        OK,
    )
    .await;
    let turn = f.last_brain_call("turns");
    assert_eq!(
        turn["metadata"]["account_approver"]["principal"],
        f.ada.principal
    );
    assert!(
        turn["metadata"]["account_approver"]["expires_at"]
            .as_i64()
            .unwrap()
            > time::OffsetDateTime::now_utc().unix_timestamp()
    );
    assert_eq!(
        turn["metadata"]["account_approver"]["accounts"],
        json!(accounts)
    );
    // Opting in to questions changes nothing about accounts. Only a personal
    // chat's owner reads their Slack without being asked again.
    let approver = turn["metadata"]["account_approver"].clone();
    let mut asks = execute();
    asks["metadata"] = json!({"supports_user_input":true});
    let personal = format!("/api/session/api:{}:p:mine", f.machine.0);
    let create = json!({"harness_type":"nanocode","principal":f.shared_principal});
    f.send(&personal, &f.machine.1, &[], Some(&create), OK)
        .await;
    for chat in [&room, &personal] {
        let path = format!("{chat}/execute");
        f.send(&path, &f.machine.1, &headers, Some(&asks), OK).await;
        let turn = f.last_brain_call("turns");
        assert_eq!(turn["requester_user_id"], json!(f.ada.principal));
        let mut bound = turn["metadata"]["account_approver"].clone();
        let pass = bound.as_object_mut().unwrap().remove("read_pass");
        assert_eq!(pass.is_some(), chat == &personal);
        for key in ["principal", "accounts"] {
            assert_eq!(bound[key], approver[key]);
        }
    }
    slack_is_read_only_in_personal_chats(&f, [&room, &personal], &headers, &accounts[1]).await;
    let hash = "b".repeat(64);
    *f.approvals.lock().unwrap() = vec![
        json!({"approval_id":"a","owner_principal":f.ada.principal,"binding":binding,
        "status":"pending","payload_hash":hash}),
    ];

    for target in [&path, &format!("{personal}/account-approvals")] {
        for choice in ["allow", "send"] {
            let decision = json!({"id":"a","choice":choice,"payload_hash":hash});
            let result = f
                .send(target, &f.machine.1, &headers, Some(&decision), OK)
                .await;
            assert!(!result.to_string().contains(binding));
            assert!(!result.to_string().contains("permit"));
            let request = f.last_brain_call("account-approvals");
            let permit = request["permit"].as_str().unwrap();
            let claim = f.grants.verify_approval(permit).unwrap();
            assert_eq!(claim.binding, binding);
            assert_eq!(claim.owner, f.ada.principal);
            assert_eq!(claim.id(), "a");
            assert_eq!(claim.payload_hash, hash);
            assert!(f.grants.verify(permit).is_err());
        }
    }
    f.send(
        &path,
        &f.machine.1,
        &headers,
        Some(&json!({"id":"a","choice":"decline","payload_hash":hash})),
        OK,
    )
    .await;
    assert!(
        f.last_brain_call("account-approvals")
            .get("permit")
            .is_none()
    );
    f.send(
        &path,
        &f.machine.1,
        &headers,
        Some(&json!({"id":"a","choice":"allow","payload_hash":"other"})),
        OK,
    )
    .await;
    assert!(
        f.last_brain_call("account-approvals")
            .get("permit")
            .is_none()
    );

    slack_people_decide_only_their_own_calls(&f, &accounts[0]).await;

    let decision = json!({"id":"a","choice":"allow","payload_hash":hash});
    sqlx::query("UPDATE broker_credentials SET provider_subject='a-different-account' WHERE provider_subject='account-1'")
        .execute(pool).await.unwrap();
    assert!(lookup(id).await.unwrap().is_none());
    f.send(&path, &f.machine.1, &headers, Some(&decision), OK)
        .await;
    assert!(
        f.last_brain_call("account-approvals")
            .get("permit")
            .is_none()
    );
    sqlx::query("UPDATE broker_credentials SET provider_subject='account-1' WHERE provider_subject='a-different-account'")
        .execute(pool).await.unwrap();
    assert!(lookup(id).await.unwrap().is_some());
    sqlx::query("UPDATE broker_credentials SET labels='{}'::jsonb WHERE provider_subject=$1")
        .bind(&f.ada.slack)
        .execute(pool)
        .await
        .unwrap();
    assert_eq!(account_grants(pool, id).await.unwrap().len(), 1);
    sqlx::query("DELETE FROM grants WHERE principal_id=$1 AND static_secret_id IS NOT NULL")
        .bind(id)
        .execute(pool)
        .await
        .unwrap();
    assert!(lookup(id).await.unwrap().is_none());
    f.send(&path, &f.machine.1, &headers, Some(&decision), OK)
        .await;
    assert!(
        f.last_brain_call("account-approvals")
            .get("permit")
            .is_none()
    );
}

async fn slack_is_read_only_in_personal_chats(
    f: &Fixture,
    [room, personal]: [&String; 2],
    ada: &[(&str, &str)],
    slack: &Value,
) {
    let grace = f.issuer.token(&f.grace.email);
    let grace = [ada[0], (ada[1].0, grace.as_str())];
    let choice = |id: &str, owner: &Person| {
        json!({"choice_id":id,"execution_id":"exe_1","owner_principal":owner.principal,
            "service":"slack","channel_name":"partner-x","hours":24,"question":"What is new?",
            "created_at":"2030-01-01T00:00:00Z"})
    };
    let own = choice("choice_ada", &f.ada);
    // Even if the Brain answered with someone else's.
    *f.choices.lock().unwrap() = vec![own.clone(), choice("choice_grace", &f.grace)];
    let body = |key: &str| {
        let mut body = execute();
        body["idempotency_key"] = json!(key);
        // A caller can claim a pass, but never bring one.
        body["metadata"] = json!({"account_approver":{"read_pass":"forged"}});
        if key.trim().starts_with("choice_") && key != "choice_missing" {
            body["metadata"]["private_source"] = json!(match key {
                "choice_gmail" | "choice_gmail_only" | "choice_gmail_gone" => "gmail",
                "choice_unknown_source" => "other",
                _ => "slack",
            });
        }
        body
    };
    let turns = || {
        let calls = f.brain.lock().unwrap();
        calls.iter().filter(|(name, _)| name == "turns").count()
    };
    let run = async |chat: &str, headers: &[(&str, &str)], key: &str, expected| {
        let before = turns();
        let path = format!("{chat}/execute");
        let reply = f
            .send(&path, &f.machine.1, headers, Some(&body(key)), expected)
            .await;
        // A refusal runs nothing.
        assert_eq!(turns() - before, usize::from(expected == OK));
        (reply, f.last_brain_call("turns"))
    };
    let pass = |turn: &Value| {
        let raw = turn["metadata"]["account_approver"]["read_pass"].as_str()?;
        assert!(f.grants.verify(raw).is_err() && f.grants.verify_approval(raw).is_err());
        let pass = f.grants.verify_read_pass(raw).unwrap();
        assert_eq!(pass.owner, f.ada.principal);
        assert_eq!(slack["binding"], pass.binding);
        assert!(
            pass.exp
                <= turn["metadata"]["account_approver"]["expires_at"]
                    .as_i64()
                    .unwrap()
        );
        Some(pass.sub)
    };

    // An ordinary message in a shared chat reads nothing.
    let (_, plain) = run(room, ada, "message-1", OK).await;
    assert!(pass(&plain).is_none());
    // Shared chats never mint a read pass, even for the owner's saved choice ID.
    for (headers, key) in [
        (ada, "choice_ada"),
        (ada, " choice_ada"),
        (ada, "choice_unknown"),
        (ada, "choice_grace"),
        (&grace[..], "choice_ada"),
        (&[], "choice_ada"),
    ] {
        let (refusal, _) = run(room, headers, key, FORBIDDEN).await;
        assert!(
            refusal["error"]
                .as_str()
                .is_some_and(|msg| msg.contains("private chat")),
            "{refusal}"
        );
    }
    let before = turns();
    let legacy_line = json!({"type":"user","client_user_message_id":"choice_ada",
        "message":{"content":[{"type":"text","text":"share here"}]}});
    let legacy_body = json!({
        "idempotency_key": "legacy-share",
        "input_lines": [legacy_line.to_string()],
    });
    let refusal = f
        .send(
            &format!("{room}/execute"),
            &f.machine.1,
            ada,
            Some(&legacy_body),
            FORBIDDEN,
        )
        .await;
    assert_eq!(turns(), before);
    assert_eq!(refusal["error"], "unknown private source");

    // Private continuation runs in the owner's personal native chat with a pass.
    let continued = format!(
        "/api/session/api:{}:p:{}",
        f.machine.0,
        uuid::Uuid::new_v4()
    );
    let create = json!({"harness_type":"nanocode","principal":f.shared_principal});
    f.send(&continued, &f.machine.1, &[], Some(&create), OK)
        .await;
    for (headers, key) in [(&grace[..], "choice_grace"), (&[], "choice_ada")] {
        run(&continued, headers, key, FORBIDDEN).await;
    }
    let (first, turn) = run(&continued, ada, "choice_ada", OK).await;
    let continued_sub = pass(&turn).unwrap();
    assert_eq!(
        turn["metadata"]["account_approver"]["accounts"],
        json!([slack])
    );
    // Pressed twice, it is still the same turn.
    let (again, _) = run(&continued, ada, "choice_ada", OK).await;
    assert_eq!(
        (&first["created"], &again["created"]),
        (&json!(true), &json!(false))
    );
    assert_eq!(first["execution_id"], again["execution_id"]);

    let (_, one) = run(personal, ada, "message-1", OK).await;
    let (_, two) = run(personal, ada, "message-2", OK).await;
    let [one, two] = [pass(&one).unwrap(), pass(&two).unwrap()];
    assert!(one != two && one != continued_sub);
    // Nobody proved, or an unenrolled person: an ordinary turn without a pass.
    let (_, unproved) = run(personal, &[], "message-3", OK).await;
    assert!(unproved["metadata"].get("account_approver").is_none());
    let (_, unenrolled) = run(personal, &grace, "message-4", OK).await;
    assert_eq!(unenrolled["metadata"]["turn_speaker"], f.grace.principal);
    assert!(unenrolled["metadata"].get("account_approver").is_none());
    // Even a second person who can be asked questions there never gets hers.
    let mut asks = body("message-asks");
    asks["metadata"]["supports_user_input"] = json!(true);
    let path = format!("{personal}/execute");
    f.send(&path, &f.machine.1, &grace, Some(&asks), OK).await;
    let turn = f.last_brain_call("turns");
    assert_eq!(turn["requester_user_id"], json!(f.grace.principal));
    assert!(turn["metadata"].get("account_approver").is_none());

    let case = format!(
        "/api/session/api:{}:case:{}:inq_1",
        f.machine.0,
        uuid::Uuid::new_v4()
    );
    f.send(&case, &f.machine.1, &[], Some(&create), OK).await;
    let (_, turn) = run(&case, ada, "message-1", OK).await;
    assert!(turn["metadata"]["account_approver"].is_object() && pass(&turn).is_none());
    run(&case, ada, "choice_ada", FORBIDDEN).await;

    // Session authorization belongs to the real HTTP guard. No unbound
    // personal thread can reach the signer, even with an enrolled caller.
    let uncreated = format!(
        "/api/session/api:{}:p:uncreated-{}",
        f.machine.0,
        uuid::Uuid::new_v4()
    );
    run(&uncreated, ada, "choice_ada", StatusCode::NOT_FOUND).await;
    sign_read_pass_mints_only_for_authorized_personal_native_chats(
        f,
        [room, personal, &case],
        ada,
        slack,
    )
    .await;

    // A steer proves its sender and brings no pass, in either chat.
    *f.status.lock().unwrap() = json!({"running":"exe_1"});
    for chat in [room, personal] {
        let mut follow = message(json!({"account_approver":{"read_pass":"forged"}}));
        follow["messages"][0]["client_message_id"] = json!("choice_ada");
        let path = format!("{chat}/messages");
        f.send(&path, &f.machine.1, ada, Some(&follow), OK).await;
        let steer = f.last_brain_call("turns");
        assert_eq!(steer["steer"], true);
        assert_eq!(
            steer["metadata"]["account_approver"],
            json!({"principal":f.ada.principal})
        );
    }
    *f.status.lock().unwrap() = json!({});

    // Listed beside the approvals, only to the owner and only where shared.
    let list = async |chat: &str, headers: &[(&str, &str)]| {
        let path = format!("{chat}/account-approvals");
        f.send(&path, &f.machine.1, headers, None, OK).await["account_choices"].clone()
    };
    assert_eq!(list(room, ada).await, json!([own]));
    for (chat, headers) in [(room, &grace[..]), (personal, ada)] {
        assert_eq!(list(chat, headers).await, json!([]));
    }
    assert!(list(&case, ada).await.is_null());

    let draft_only = |turn: &Value| {
        let accounts = turn["metadata"]["account_approver"]["accounts"]
            .as_array()
            .unwrap();
        assert_eq!(accounts.len(), 1);
        assert_eq!(accounts[0]["app"], "google-gmail-drafts");
        assert!(pass(turn).is_none());
    };
    for key in ["choice_missing", "choice_unknown_source"] {
        run(&continued, ada, key, FORBIDDEN).await;
    }
    run(room, ada, "choice_gmail", FORBIDDEN).await;
    run(&continued, &grace, "choice_gmail", FORBIDDEN).await;
    draft_only(&run(&continued, ada, "choice_gmail", OK).await.1);
    // Slack disconnected: the Slack choice refuses and Gmail is independent.
    let subject = &f.ada.slack;
    let connected = async |labels: Value| {
        sqlx::query("UPDATE broker_credentials SET labels=$1 WHERE provider_subject=$2")
            .bind(labels)
            .bind(subject)
            .execute(&f.console)
            .await
            .unwrap();
    };
    connected(json!({})).await;
    run(room, ada, "choice_ada", FORBIDDEN).await;
    run(&continued, ada, "choice_disconnected", FORBIDDEN).await;
    draft_only(&run(&continued, ada, "choice_gmail_only", OK).await.1);
    let (_, turn) = run(personal, ada, "message-5", OK).await;
    assert!(pass(&turn).is_none());
    // With no account left, the turn still knows its owner and can say to connect one.
    let ended = async |dead: bool| {
        let mail = "UPDATE broker_credentials SET dead=$1 WHERE provider_subject='account-1'";
        let query = sqlx::query(mail).bind(dead);
        query.execute(&f.console).await.unwrap();
    };
    ended(true).await;
    run(&continued, ada, "choice_gmail_gone", FORBIDDEN).await;
    for chat in [room, personal] {
        let (_, turn) = run(chat, ada, "message-6", OK).await;
        let approver = &turn["metadata"]["account_approver"];
        assert_eq!(approver["principal"], json!(f.ada.principal));
        assert_eq!(approver["accounts"], json!([]));
        assert!(pass(&turn).is_none());
    }
    ended(false).await;
    connected(json!({"slack_team_id":TEAM})).await;
}

async fn sign_read_pass_mints_only_for_authorized_personal_native_chats(
    f: &Fixture,
    [room, personal, case]: [&String; 3],
    ada: &[(&str, &str)],
    slack: &Value,
) {
    let mut machine_headers = axum::http::HeaderMap::new();
    machine_headers.insert(
        header::AUTHORIZATION,
        format!("Bearer {}", f.machine.1).parse().unwrap(),
    );
    let mut caller = f.state.auth().authenticate(&machine_headers).unwrap();
    let base_client = crate::api_clients::refresh_api_client(&f.console, &mut caller)
        .await
        .unwrap();
    let mut pair_headers = machine_headers.clone();
    for (name, value) in ada {
        pair_headers.insert(
            axum::http::header::HeaderName::from_bytes(name.as_bytes()).unwrap(),
            value.parse().unwrap(),
        );
    }
    let key_of =
        |path: &str| ThreadKey::parse(path.strip_prefix("/api/session/").unwrap()).unwrap();
    let personal_key = key_of(personal);
    let mut paired = base_client.clone();
    crate::routes::verify_turn_speaker(
        &f.state,
        &mut paired,
        &Method::POST,
        "/api/session/{thread_key}/execute",
        Some(personal_key.clone()),
        &pair_headers,
    )
    .await
    .unwrap();
    let viewer = paired.speaker.as_ref().unwrap().0.clone();
    let grants = vec![slack.clone()];

    let minted = crate::routes::sign_read_pass(&f.state, &paired, &personal_key, &viewer, &grants)
        .unwrap()
        .unwrap();
    let claims = f.grants.verify_read_pass(&minted).unwrap();
    assert_eq!(claims.thread_key, personal_key.as_str());
    assert_eq!(claims.owner, f.ada.principal);

    for disallowed in [
        key_of(room),
        key_of(case),
        ThreadKey::parse(format!("api:{}:p:mine", f.client.0)).unwrap(),
        ThreadKey::parse("slack:D12345678:1.2").unwrap(),
        ThreadKey::parse(f.slack_key.as_str()).unwrap(),
    ] {
        assert!(
            crate::routes::sign_read_pass(&f.state, &paired, &disallowed, &viewer, &grants)
                .unwrap()
                .is_none(),
            "{disallowed}"
        );
    }

    // Requires a paired, enrolled write speaker on an existing authorized session.
    assert!(
        crate::routes::sign_read_pass(&f.state, &base_client, &personal_key, &viewer, &grants)
            .unwrap()
            .is_none()
    );
    let mut unapproved = paired.clone();
    unapproved.speaker.as_mut().unwrap().1 = false;
    assert!(
        crate::routes::sign_read_pass(&f.state, &unapproved, &personal_key, &viewer, &grants)
            .unwrap()
            .is_none()
    );
    let enclave = f.state.clone().with_session_admission(
        SessionAdmission::from_settings(|k| (k == "COMPLIANCE_ZDR_ENCLAVE").then(|| "true".into()))
            .unwrap(),
    );
    assert!(
        crate::routes::sign_read_pass(&enclave, &paired, &personal_key, &viewer, &grants)
            .unwrap()
            .is_none()
    );
}

/// The same grants and the same decision path, for people Slack names.
async fn slack_people_decide_only_their_own_calls(f: &Fixture, gmail: &Value) {
    let ingress = "test-slackbot-key";
    let who = |person: &Person| {
        json!({"slack_user_id":person.slack,"slack_team_id":TEAM,"slack_home_team_id":TEAM,
            "user_id":person.slack,"supports_user_input":true,"supports_account_approval":true})
    };
    let turn = async |metadata: Value| {
        let mut body = execute();
        body["metadata"] = metadata;
        f.send(&f.slack("/execute"), ingress, &[], Some(&body), OK)
            .await;
        f.last_brain_call("turns")["metadata"]["account_approver"].clone()
    };
    let bound = turn(who(&f.ada)).await;
    assert_eq!(bound["principal"], f.ada.principal);
    let sent = f.last_brain_call("turns");
    assert_eq!(sent["metadata"]["turn_speaker"], f.ada.principal);
    assert_eq!(sent["requester_user_id"], f.ada.slack);
    // The verified speaker can approve her own action. The room token cannot
    // use her credentials, even before another person joins.
    let room_grant = f
        .grants
        .verify(sent["tool_token"].as_str().unwrap())
        .unwrap();
    assert!(room_grant.requester.is_none());
    assert!(room_grant.fallback_principal.is_none());
    turn(json!({"user_id":"UALERT","turn_speaker":f.ada.principal,"slackbot_human":true})).await;
    let alert = f.last_brain_call("turns");
    assert!(alert["metadata"]["turn_speaker"].is_null());
    assert!(
        f.grants
            .verify(alert["tool_token"].as_str().unwrap())
            .unwrap()
            .requester
            .is_none()
    );
    // Her connected Slack account is not offered here.
    assert_eq!(bound["accounts"], json!([gmail]));
    assert!(turn(who(&f.grace)).await.is_null());
    // An older Slack service cannot show the card, and nobody may claim a binding.
    let mut old = who(&f.ada);
    old["supports_account_approval"] = json!(false);
    old["account_approver"] = json!({"principal":f.ada.principal});
    assert!(turn(old).await.is_null());
    let mut guest = who(&f.ada);
    guest["slack_team_id"] = json!("T_OTHER");
    assert!(turn(guest).await.is_null());

    let hash = "c".repeat(64);
    *f.approvals.lock().unwrap() = vec![
        json!({"approval_id":"b","owner_principal":f.ada.principal,
        "binding":gmail["binding"],"status":"pending","payload_hash":hash,"request":{"private":"body"}}),
    ];
    let path = f.slack("/account-approvals");
    let listed = f.send(&path, ingress, &[], None, OK).await;
    assert_eq!(
        listed["approvals"],
        json!([{"approval_id":"b","owner_principal":f.ada.principal,"status":"pending"}])
    );
    let act = async |person: &Person, decision: Option<&str>, expected| {
        let mut body = who(person);
        if let Some(choice) = decision {
            body["decision"] = json!({"id":"b","choice":choice,"payload_hash":hash});
        }
        f.send(&path, ingress, &[], Some(&body), expected).await
    };
    let own = act(&f.ada, None, OK).await;
    assert_eq!(own["approvals"][0]["request"]["private"], "body");
    assert_eq!(own["approvals"][0]["payload_hash"], hash);
    let other = act(&f.grace, None, OK).await;
    assert!(!other.to_string().contains("private") && !other.to_string().contains(&hash));

    act(&f.ada, Some("send"), OK).await;
    let sent = f.last_brain_call("account-approvals");
    assert_eq!(sent["viewer"], f.ada.principal);
    let claim = f.grants.verify_approval(sent["permit"].as_str().unwrap());
    assert_eq!(claim.unwrap().owner, f.ada.principal);
    act(&f.grace, Some("send"), OK).await;
    let refused = f.last_brain_call("account-approvals");
    assert_eq!(refused["viewer"], f.grace.principal);
    assert!(refused.get("permit").is_none());

    // Only Slack ingress may name a person, and only one it can resolve.
    for (token, refusal) in [(&f.machine.1, FORBIDDEN), (&f.client.1, UNAUTHORIZED)] {
        f.send(&path, token, &[], Some(&who(&f.ada)), refusal).await;
    }
    let stranger = json!({"slack_user_id":"USTRANGER","slack_team_id":TEAM,"slack_home_team_id":TEAM,
        "requester_principal_foreign_id":f.ada.principal});
    f.send(&path, ingress, &[], Some(&stranger), FORBIDDEN)
        .await;

    // In a direct message the session itself belongs to the person.
    let dm = format!("/api/session/slack:{TEAM}:D{}:1.2", &f.suffix[..10]);
    let mut create = json!({"harness_type":"nanocode"});
    create["metadata"] = who(&f.ada);
    f.send(&dm, ingress, &[], Some(&create), OK).await;
    let mut body = execute();
    body["metadata"] = who(&f.ada);
    f.send(&format!("{dm}/execute"), ingress, &[], Some(&body), OK)
        .await;
    let turn = f.last_brain_call("turns");
    assert_eq!(
        turn["metadata"]["account_approver"]["principal"],
        f.ada.principal
    );
    f.send(
        &format!("{dm}/account-approvals"),
        ingress,
        &[],
        Some(&who(&f.grace)),
        FORBIDDEN,
    )
    .await;
}

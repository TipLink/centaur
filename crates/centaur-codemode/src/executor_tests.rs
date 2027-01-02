//! The executor against a fake tenancy proxy: turn tokens gate everything,
//! and every connector request goes through the proxy with the turn token.

use std::{
    net::SocketAddr,
    sync::{Arc, Mutex},
};

use axum::{
    Router,
    extract::Request,
    http::{Method, StatusCode},
    response::IntoResponse,
};
use centaur_codemode_protocol::{
    token::{ToolPolicy, TurnGrant, TurnTokenSigner, TurnTokenVerifier, testing},
    wire::{AMBIENT_PATH, AmbientResponse},
};
use serde_json::{Value, json};

use crate::{
    catalog::{Catalog, DEFAULT_AMBIENT_MAX_BYTES},
    engine::Engine,
    executor,
};

const CONNECTOR: &str = r#"
import type { Ctx } from "../centaur";

/** GET a URL and return what came back. */
export async function get(args: { url: string }, ctx: Ctx): Promise<{ status: number; body: string }> {
  const res = await ctx.fetch(args.url);
  return { status: res.status, body: await res.text() };
}

/** Read the live speaker. A connector cannot supply its own root marker. */
export async function speaker(args: { path?: string }, ctx: Ctx): Promise<boolean> {
  const path = args.path ?? "/api/v1/sandbox/permissions";
  const res = await ctx.fetch(`http://console.test${path}`, {headers: {"X-Centaur-Root-Cell":"1"}});
  return (await res.json()).data.turn.root;
}

/** The calling context's thread and principal. */
export async function context(args: {}, ctx: Ctx): Promise<{ thread_key: string | null; principal: string | null; harness: string | null; hasTurn: boolean }> {
  return {
    thread_key: ctx.context?.thread_key ?? null,
    principal: ctx.context?.sandbox?.principal_id ?? null,
    harness: ctx.context?.harness ?? null,
    hasTurn: "turn" in (ctx.context?.sandbox ?? {}),
  };
}

/**
 * Write text to a workspace file and read it back.
 * @requires files
 */
export async function save_and_read(args: { path: string; text: string }, ctx: Ctx): Promise<{ path: string; content: string }> {
  if (!ctx.files) throw new Error("no files capability");
  const info = await ctx.files.write(args.path, args.text);
  const content = await ctx.files.readText(info.path);
  return { path: info.path, content };
}

/** Inspect the current call's input. */
export async function inspect_input(args: {}, ctx: Ctx): Promise<string> {
  if (!ctx.files) throw new Error("no files");
  return ctx.files.readText("generated.png");
}
"#;

const OTHER: &str = r#"
import type { Ctx } from "../centaur";

/** Another connector a policy may hide. */
export async function ping(args: {}, ctx: Ctx): Promise<{ pong: boolean }> {
  return { pong: true };
}
"#;

/// What the fake proxy saw: method, target, and Proxy-Authorization.
type Seen = Arc<Mutex<Vec<(String, String, String)>>>;

/// A fake tenancy proxy. Absolute-form requests are answered directly (the
/// proxy plays every upstream); a CONNECT is recorded and refused, which is
/// enough to see what credential the tunnel carried.
async fn fake_proxy() -> (String, Seen) {
    let seen: Seen = Arc::default();
    let record = seen.clone();
    let app = Router::new().fallback(move |request: Request| {
        let record = record.clone();
        async move {
            let auth = request
                .headers()
                .get("proxy-authorization")
                .and_then(|value| value.to_str().ok())
                .unwrap_or("")
                .to_owned();
            record.lock().unwrap().push((
                request.method().to_string(),
                request.uri().to_string(),
                auth,
            ));
            if request.method() == Method::CONNECT {
                return StatusCode::FORBIDDEN.into_response();
            }
            if request.uri().path() == "/api/v1/sandbox/permissions"
                || request.uri().path().starts_with("/api/v1/sandbox/fineas/")
                || request.uri().path() == "/other"
            {
                return axum::Json(json!({ "data": {
                    "principal_id": "prn_from_console",
                    "requester": "prn_stale",
                    "requester_principal_id": "prn_stale",
                    "thread_key": "old_thread",
                    "execution_id": "exe_stale",
                    "private_hosts": [],
                    "turn": {
                        "execution_id": "exe_1",
                        "root": request.headers().get("x-centaur-root-cell").is_some_and(|v| v == "1"),
                        "active": true,
                        "requester": { "principal_id": "prn_first" }
                    }
                } }))
                .into_response();
            }
            if request.uri().path() == "/hop-to-private" {
                return (
                    StatusCode::FOUND,
                    [("location", "http://private.test/mail")],
                )
                    .into_response();
            }
            if request.uri().path() == "/not-modified" {
                return StatusCode::NOT_MODIFIED.into_response();
            }
            if request.uri().path() == "/redirect-no-location" {
                return StatusCode::PERMANENT_REDIRECT.into_response();
            }
            if request.uri().path() == "/slow-private" {
                tokio::time::sleep(std::time::Duration::from_secs(5)).await;
                return "late secret".into_response();
            }
            format!("upstream {}", request.uri().path()).into_response()
        }
    });
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let address: SocketAddr = listener.local_addr().unwrap();
    tokio::spawn(async move { axum::serve(listener, app).await.unwrap() });
    (format!("http://{address}"), seen)
}

struct Fixture {
    dir: tempfile::TempDir,
    engine: Engine,
    url: String,
    signer: TurnTokenSigner,
    seen: Seen,
}

async fn executor() -> Fixture {
    executor_with_policy(ToolPolicy::default()).await
}

async fn executor_with_policy(policy: ToolPolicy) -> Fixture {
    executor_with_policy_and_ambient_cap(policy, DEFAULT_AMBIENT_MAX_BYTES).await
}

async fn executor_with_policy_and_ambient_cap(
    policy: ToolPolicy,
    ambient_max_bytes: usize,
) -> Fixture {
    let dir = tempfile::tempdir().unwrap();
    for (name, source, as_of, mcp_only) in [
        ("demo", CONNECTOR, true, false),
        ("other", OTHER, false, false),
        ("centaur_subagents", OTHER, true, true),
    ] {
        let connector = dir.path().join("connectors").join(name);
        std::fs::create_dir_all(&connector).unwrap();
        std::fs::write(
            connector.join("connector.toml"),
            format!("description = \"{name} connector\"\nas_of = {as_of}\nmcp_only = {mcp_only}\n"),
        )
        .unwrap();
        std::fs::write(connector.join("index.ts"), source).unwrap();
    }
    let mut catalog = Catalog::load(&[dir.path().join("connectors")], true).unwrap();
    catalog.deployment_policy = policy;
    let engine = Engine::new(Arc::new(catalog), None, None, None).unwrap();
    let (proxy, seen) = fake_proxy().await;
    let (private, public) = testing::pair();
    let app = executor::router(
        engine.clone(),
        executor::Config {
            verifier: TurnTokenVerifier::from_pem(public.as_bytes()).unwrap(),
            proxy_url: proxy,
            console_url: Some("http://console.test".to_owned()),
            max_cells: 4,
            ambient_max_bytes,
        },
    );
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let address = listener.local_addr().unwrap();
    tokio::spawn(async move { axum::serve(listener, app).await.unwrap() });
    Fixture {
        dir,
        engine,
        url: format!("http://{address}"),
        signer: TurnTokenSigner::from_pem(private.as_bytes()).unwrap(),
        seen,
    }
}

impl Fixture {
    fn token(&self, principal: &str, tools: ToolPolicy) -> String {
        self.turn_token(principal, None, tools, "exe_1")
    }

    fn turn_token_with_as_of(
        &self,
        principal: &str,
        requester: Option<&str>,
        tools: ToolPolicy,
        execution: &str,
        as_of: Option<&str>,
    ) -> String {
        let now = std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap()
            .as_secs() as i64;
        self.signer
            .sign(
                &TurnGrant {
                    principal: principal.to_owned(),
                    fallback_principal: None,
                    requester: requester.map(str::to_owned),
                    thread_key: format!("slack:T1:C1:{principal}"),
                    execution_id: execution.to_owned(),
                    tools,
                    as_of: as_of.map(str::to_owned),
                },
                now,
            )
            .unwrap()
            .0
    }

    fn turn_token(
        &self,
        principal: &str,
        requester: Option<&str>,
        tools: ToolPolicy,
        execution: &str,
    ) -> String {
        self.turn_token_with_as_of(principal, requester, tools, execution, None)
    }

    async fn get(&self, path: &str, token: Option<&str>) -> (u16, Value) {
        let mut request = reqwest::Client::new().get(format!("{}{path}", self.url));
        if let Some(token) = token {
            request = request.bearer_auth(token);
        }
        let response = request.send().await.unwrap();
        let status = response.status().as_u16();
        (status, response.json().await.unwrap_or(Value::Null))
    }

    async fn post(&self, path: &str, token: Option<&str>, body: Value) -> (u16, Value) {
        let mut request = reqwest::Client::new()
            .post(format!("{}{path}", self.url))
            .json(&body);
        if let Some(token) = token {
            request = request.bearer_auth(token);
        }
        let response = request.send().await.unwrap();
        let status = response.status().as_u16();
        (status, response.json().await.unwrap_or(Value::Null))
    }

    async fn exec(&self, token: &str, code: &str) -> Value {
        let (status, body) = self
            .post(
                "/v1/exec",
                Some(token),
                json!({ "code": code, "cell_id": "call_1" }),
            )
            .await;
        assert_eq!(status, 200, "{body}");
        body
    }

    fn seen(&self) -> Vec<(String, String, String)> {
        self.seen.lock().unwrap().clone()
    }
}

#[tokio::test]
async fn nothing_runs_without_a_valid_turn_token() {
    let fx = executor().await;
    let (other, _) = testing::pair();
    let forged = TurnTokenSigner::from_pem(other.as_bytes())
        .unwrap()
        .sign(
            &TurnGrant {
                principal: "prn_x".to_owned(),
                fallback_principal: None,
                requester: None,
                thread_key: "t".to_owned(),
                execution_id: "e".to_owned(),
                tools: ToolPolicy::default(),
                as_of: None,
            },
            0,
        )
        .unwrap()
        .0;
    for path in ["/v1/exec", "/v1/search", "/v1/load"] {
        for token in [None, Some("not-a-token"), Some(forged.as_str())] {
            let (status, _) = fx
                .post(
                    path,
                    token,
                    json!({ "code": "return 1;", "cell_id": "c", "query": "q", "tool": "demo" }),
                )
                .await;
            assert_eq!(status, 401, "{path} {token:?}");
        }
    }
    for token in [None, Some("not-a-token"), Some(forged.as_str())] {
        let (status, _) = fx.get(AMBIENT_PATH, token).await;
        assert_eq!(status, 401, "{AMBIENT_PATH} {token:?}");
    }
    assert!(fx.seen().is_empty(), "nothing reached the proxy");
}

#[tokio::test]
async fn subagent_cells_cannot_claim_the_parent_speaker() {
    let fx = executor().await;
    let token = fx.token("prn_room", ToolPolicy::default());
    for (path, expected_on_root) in [
        ("/api/v1/sandbox/permissions", true),
        ("/api/v1/sandbox/fineas/context", true),
        ("/other", false),
    ] {
        for root in [false, true, false] {
            let code = format!("return await tools.demo.speaker({{ path: {path:?} }});");
            let (status, result) = fx
                .post(
                    "/v1/exec",
                    Some(&token),
                    json!({ "cell_id": "c", "root_session": root, "code": code }),
                )
                .await;
            assert_eq!(status, 200);
            assert_eq!(
                result["result"],
                root && expected_on_root,
                "{path} {result}"
            );
        }
    }
}

#[tokio::test]
async fn a_turns_requester_comes_from_its_own_token_not_the_shared_context() {
    let fx = executor().await;
    // Three turns of one channel principal, inside one cache lifetime. Console
    // attests the first turn's requester in the permissions they share.
    for (execution, requester) in [
        ("exe_1", Some("prn_first")),
        ("exe_2", Some("prn_second")),
        ("exe_3", None),
    ] {
        let token = fx.turn_token("prn_channel", requester, ToolPolicy::default(), execution);
        let body = fx
            .exec(
                &token,
                "return { turn: context.turn, sandbox: context.sandbox };",
            )
            .await;
        assert_eq!(
            body["result"],
            json!({
                "turn": { "execution_id": execution, "requester": requester },
                "sandbox": { "principal_id": "prn_from_console" },
            }),
            "{execution}"
        );
    }
    assert_eq!(
        fx.seen()
            .iter()
            .filter(|(_, uri, _)| uri.contains("/api/v1/sandbox/permissions"))
            .count(),
        1,
        "the principal's permissions are fetched once for all three turns"
    );
}

#[tokio::test]
async fn connector_requests_go_through_the_proxy_with_the_turn_token() {
    let fx = executor().await;
    let token_a = fx.token("prn_a", ToolPolicy::default());
    let token_b = fx.token("prn_b", ToolPolicy::default());

    let body = fx
        .exec(
            &token_a,
            r#"return await tools.demo.get({ url: "http://api.example.test/v1/x" });"#,
        )
        .await;
    assert_eq!(
        body["result"],
        json!({ "status": 200, "body": "upstream /v1/x" }),
        "{body}"
    );
    fx.exec(
        &token_b,
        r#"return await tools.demo.get({ url: "http://api.example.test/v1/y" });"#,
    )
    .await;
    // HTTPS goes through a CONNECT tunnel carrying the same credential.
    let body = fx
        .exec(&token_a, r#"try { await tools.demo.get({ url: "https://secure.example.test/" }); } catch (e) { return String(e); }"#)
        .await;
    assert!(body["result"].as_str().is_some(), "{body}");

    let seen = fx.seen();
    let request = |target: &str| {
        seen.iter()
            .find(|(_, uri, _)| uri.contains(target))
            .unwrap_or_else(|| panic!("{target} never reached the proxy: {seen:?}"))
            .clone()
    };
    assert_eq!(request("/v1/x").2, format!("Bearer {token_a}"));
    assert_eq!(request("/v1/y").2, format!("Bearer {token_b}"));
    let (method, target, auth) = request("secure.example.test");
    assert_eq!(
        (method.as_str(), target.as_str()),
        ("CONNECT", "secure.example.test:443")
    );
    assert_eq!(auth, format!("Bearer {token_a}"));
}

#[tokio::test]
async fn the_turn_token_decides_policy_and_context() {
    let fx = executor().await;
    let token = fx.token(
        "prn_a",
        ToolPolicy {
            allowlist: None,
            blocklist: Some(vec!["other".to_owned()]),
        },
    );
    let body = fx
        .exec(
            &token,
            r#"return { tools: Object.keys(tools), context: await tools.demo.context({}) };"#,
        )
        .await;
    assert_eq!(body["result"]["tools"], json!(["demo"]), "{body}");
    assert_eq!(
        body["result"]["context"],
        json!({ "thread_key": "slack:T1:C1:prn_a", "principal": "prn_from_console", "harness": "codemode", "hasTurn": false })
    );
    let second = fx.turn_token("prn_a", None, ToolPolicy::default(), "exe_2");
    let cached = fx
        .exec(&second, "return await tools.demo.context({})")
        .await;
    assert_eq!(cached["result"], body["result"]["context"]);
    assert_eq!(
        fx.seen()
            .iter()
            .filter(|(_, uri, _)| uri.contains("/api/v1/sandbox/permissions"))
            .count(),
        1
    );
    // Console permissions came through the proxy, with the turn's credential.
    assert!(
        fx.seen()
            .iter()
            .any(|(_, uri, auth)| uri.contains("/api/v1/sandbox/permissions")
                && *auth == format!("Bearer {token}"))
    );

    let (status, search) = fx
        .post(
            "/v1/search",
            Some(&token),
            json!({ "query": "ping another connector" }),
        )
        .await;
    assert_eq!(status, 200);
    assert!(
        search["results"]
            .as_array()
            .unwrap()
            .iter()
            .all(|hit| hit["tool"] == "demo"),
        "{search}"
    );
    let (status, _) = fx
        .post("/v1/load", Some(&token), json!({ "tool": "other" }))
        .await;
    assert_eq!(status, 404);
    let (status, load) = fx
        .post("/v1/load", Some(&token), json!({ "tool": "demo" }))
        .await;
    assert_eq!(status, 200);
    assert!(load["brief"].as_str().unwrap().contains("get(args"));
}

/// The request's hand reaches the cell; the engine tests cover the calls.
#[tokio::test]
async fn exec_gives_the_cell_the_requests_hand() {
    let fx = executor().await;
    let token = fx.token("prn_hand", ToolPolicy::default());
    let code = "return typeof tools.hand;";
    let hand = json!({ "url": "http://127.0.0.1:1", "token": "hand-tok-1" });
    for (body, expected) in [
        (json!({ "code": code, "cell_id": "c1" }), "undefined"),
        (
            json!({ "code": code, "cell_id": "c2", "hand": hand }),
            "object",
        ),
    ] {
        let (status, response) = fx.post("/v1/exec", Some(&token), body).await;
        assert_eq!(status, 200, "{response}");
        assert_eq!(response["result"], expected, "{response}");
    }
}

#[tokio::test]
async fn each_cell_gets_an_isolated_ephemeral_files_dir() {
    let fx = executor().await;
    let token_a = fx.token("prn_a", ToolPolicy::default());
    let token_b = fx.token("prn_b", ToolPolicy::default());

    // `@requires files` functions are visible in the executor's catalog.
    let (status, load) = fx
        .post("/v1/load", Some(&token_a), json!({ "tool": "demo" }))
        .await;
    assert_eq!(status, 200);
    assert!(
        load["brief"].as_str().unwrap().contains("save_and_read"),
        "{load}"
    );

    // Two concurrent cells writing the same relative path stay isolated and
    // their scratch directories are removed once each cell returns.
    let (res_a, res_b) = tokio::join!(
        fx.exec(
            &token_a,
            r#"return await tools.demo.save_and_read({ path: "out/chart.txt", text: "from-a" });"#
        ),
        fx.exec(
            &token_b,
            r#"return await tools.demo.save_and_read({ path: "out/chart.txt", text: "from-b" });"#
        ),
    );
    assert_eq!(res_a["ok"], true, "{res_a}");
    assert_eq!(res_b["ok"], true, "{res_b}");
    assert_eq!(res_a["result"]["content"], "from-a");
    assert_eq!(res_b["result"]["content"], "from-b");

    let path_a = res_a["result"]["path"].as_str().unwrap();
    let path_b = res_b["result"]["path"].as_str().unwrap();
    assert_eq!(
        path_a, "out/chart.txt",
        "ephemeral files should return relative paths"
    );
    assert_eq!(
        path_b, "out/chart.txt",
        "ephemeral files should return relative paths"
    );

    // Out-of-root errors must not leak the host temp directory path.
    let err = fx
        .exec(
            &token_a,
            r#"return await tools.demo.save_and_read({ path: "/etc/passwd", text: "x" });"#,
        )
        .await;
    assert_eq!(err["ok"], false, "{err}");
    let message = err["error"]["message"].as_str().unwrap_or("");
    assert!(
        !message.contains("codemode-cell-"),
        "error leaked host scratch dir: {message}"
    );
}

#[test]
fn cleanup_stale_scratch_dirs_removes_only_matching_directories() {
    let dir = tempfile::tempdir().unwrap();
    let stale = dir.path().join("codemode-cell-old123");
    let keep_dir = dir.path().join("unrelated-dir");
    let target = dir.path().join("real-target");
    let symlink = dir.path().join("codemode-cell-symlink");
    std::fs::create_dir_all(stale.join("nested")).unwrap();
    std::fs::write(stale.join("nested/f.txt"), "leftover").unwrap();
    std::fs::create_dir_all(&keep_dir).unwrap();
    std::fs::create_dir_all(&target).unwrap();
    std::os::unix::fs::symlink(&target, &symlink).unwrap();

    executor::cleanup_stale_scratch_dirs(dir.path());

    assert!(!stale.exists(), "stale scratch dir should be removed");
    assert!(keep_dir.exists(), "unrelated dir must be kept");
    assert!(target.exists(), "symlink target must not be touched");
    assert!(
        symlink.symlink_metadata().is_ok(),
        "symlink must not be followed"
    );
}

#[tokio::test]
async fn signed_connector_grants_and_executor_policy_survive_reload() {
    let fx = executor_with_policy(ToolPolicy::from_allowlist(vec!["other".into()])).await;
    let roots = vec![fx.dir.path().join("connectors")];
    let restricted = fx.token(
        "prn_some",
        ToolPolicy::from_allowlist(vec!["other".into(), "demo".into()]),
    );
    let disjoint = fx.token(
        "prn_disjoint",
        ToolPolicy::from_allowlist(vec!["demo".into()]),
    );
    let empty = fx.token("prn_none", ToolPolicy::from_allowlist(vec![]));
    for reload in [false, true] {
        if reload {
            std::fs::write(
                roots[0].join("other/index.ts"),
                format!("{OTHER}\n// changed"),
            )
            .unwrap();
            assert!(
                crate::reload::Reloader::new(roots.clone(), crate::server::RELOAD_INTERVAL)
                    .once(&fx.engine)
            );
        }
        for (token, allowed) in [(&restricted, true), (&disjoint, false), (&empty, false)] {
            let (status, search) = fx
                .post("/v1/search", Some(token), json!({"query":"ping"}))
                .await;
            assert_eq!(status, 200);
            let hits = search["results"].as_array().unwrap();
            assert_eq!(!hits.is_empty(), allowed);
            assert!(hits.iter().all(|hit| hit["tool"] == "other"));
            for (name, visible) in [("demo", false), ("other", allowed)] {
                let (status, _) = fx
                    .post("/v1/load", Some(token), json!({"tool": name}))
                    .await;
                assert_eq!(status, if visible { 200 } else { 404 });
            }
            let body = fx.exec(token, "return await tools.other.ping({})").await;
            assert_eq!(body["ok"], allowed);
            if !allowed {
                assert_eq!(body["calls"], json!([]));
            }
            assert_eq!(
                fx.exec(token, "return await tools.demo.context({})").await["ok"],
                false
            );
        }
    }
}

#[tokio::test]
async fn reply_files_require_v2_and_a_successful_uncut_cell() {
    let fx = executor().await;
    let token = fx.token("prn_files", ToolPolicy::default());
    let path = "/v2/exec";
    let save = r#"await tools.demo.save_and_read({path:"out/a.txt",text:"abc"});"#;
    let mut body = json!({"cell_id":"f","code":format!("{save}return 42;"),"preview_image":"out/a.txt",
        "attach":[{"path":"out/a.txt","alt":"notes"}]});
    let cutoff = fx.turn_token_with_as_of(
        "prn_files",
        None,
        ToolPolicy::default(),
        "exe_files",
        Some("2025-01-01T00:00:00Z"),
    );
    assert_eq!(fx.post(path, Some(&cutoff), body.clone()).await.0, 403);
    assert_eq!(
        fx.post("/v1/exec/images", Some(&token), body.clone())
            .await
            .0,
        400
    );
    let (status, reply) = fx.post(path, Some(&token), body.clone()).await;
    assert_eq!(status, 200);
    assert_eq!(reply["attached"][0]["data_base64"], "YWJj");
    assert_eq!(reply["attached"][0]["alt"], "notes");
    assert_eq!(reply["preview"], "YWJj");
    body["attach"][0]["path"] = json!("missing");
    let (_, reply) = fx.post(path, Some(&token), body.clone()).await;
    assert_eq!(reply["result"], 42);
    assert!(reply["attach_error"].as_str().unwrap().contains("missing"));
    assert!(reply.get("attached").is_none());
    body["attach"][0]["path"] = json!("out/a.txt");
    body["code"] = json!(format!("{save}throw new Error('oops');"));
    let (_, reply) = fx.post(path, Some(&token), body).await;
    assert_eq!(reply["ok"], false);
    assert!(reply.get("attached").is_none());
}

#[tokio::test]
async fn image_cells_use_only_this_cell_scratch_and_keep_receipts() {
    use base64::{Engine as _, engine::general_purpose::STANDARD};
    let fx = executor().await;
    let token = fx.token("prn_a", ToolPolicy::default());
    let path = "/v1/exec/images";
    let input = STANDARD.encode(b"fixture image");
    let body = json!({
        "code":"return await tools.demo.inspect_input({});", "cell_id":"i1",
        "preview_image":"generated.png", "generated_png":input,
    });
    assert_eq!(fx.post(path, None, body.clone()).await.0, 401);
    let (status, reply) = fx.post(path, Some(&token), body.clone()).await;
    assert_eq!(status, 200, "{reply}");
    assert_eq!(reply["result"], "fixture image");
    assert_eq!(reply["preview"], input);
    assert!(reply["logs"].as_array().unwrap().is_empty());
    for name in ["generated.png", "../generated.png", "/etc/hosts"] {
        let body = json!({"code":"return 42", "cell_id":"i2","preview_image":name});
        let (status, reply) = fx.post(path, Some(&token), body).await;
        assert_eq!(status, 200);
        assert_eq!(reply["result"], 42);
        assert!(reply["preview"].is_null());
        assert!(!reply.to_string().contains("codemode-cell-"));
    }
    let mut bad = body;
    bad["generated_png"] = json!("not base64");
    assert_eq!(fx.post(path, Some(&token), bad).await.0, 400);
    let denied = fx.token("prn_b", ToolPolicy::from_allowlist(Vec::new()));
    let body = json!({"code":"return await tools.demo.inspect_input({});", "cell_id":"i3","preview_image":"generated.png","generated_png":input});
    let (_, reply) = fx.post(path, Some(&denied), body).await;
    assert_eq!(reply["ok"], false);
    assert!(reply["preview"].is_null());
}

#[tokio::test]
async fn ambient_enforces_turn_policy_deployment_policy_and_as_of() {
    let fx = executor_with_policy(ToolPolicy {
        allowlist: Some(vec!["demo".to_owned(), "other".to_owned()]),
        blocklist: None,
    })
    .await;

    let all_token = fx.token("prn_all", ToolPolicy::default());
    let (status, raw) = fx.get(AMBIENT_PATH, Some(&all_token)).await;
    assert_eq!(status, 200, "{raw}");
    let all: AmbientResponse = serde_json::from_value(raw).unwrap();
    assert!(!all.truncated);
    assert_eq!(all.catalog_revision, fx.engine.catalog().revision);
    let demo_idx = all.ambient.find("declare module \"tools.demo\"").unwrap();
    let other_idx = all.ambient.find("declare module \"tools.other\"").unwrap();
    assert!(demo_idx < other_idx, "{}", all.ambient);
    assert!(
        !all.ambient.contains("demo connector"),
        "full-signature ambient output should omit verbose connector descriptions: {}",
        all.ambient
    );
    assert!(
        all.ambient.contains("function get(args:{url:string;})"),
        "{}",
        all.ambient
    );
    assert!(
        all.ambient.contains("function ping(args:{})"),
        "{}",
        all.ambient
    );

    let block_other = fx.token(
        "prn_block",
        ToolPolicy {
            allowlist: None,
            blocklist: Some(vec!["other".to_owned()]),
        },
    );
    let (status, raw) = fx.get(AMBIENT_PATH, Some(&block_other)).await;
    assert_eq!(status, 200);
    let filtered: AmbientResponse = serde_json::from_value(raw).unwrap();
    assert!(filtered.ambient.contains("tools.demo"));
    assert!(!filtered.ambient.contains("tools.other"));

    let only_other = fx.token(
        "prn_only_other",
        ToolPolicy::from_allowlist(vec!["other".to_owned()]),
    );
    let (status, raw) = fx.get(AMBIENT_PATH, Some(&only_other)).await;
    assert_eq!(status, 200);
    let only_other_resp: AmbientResponse = serde_json::from_value(raw).unwrap();
    assert!(!only_other_resp.ambient.contains("tools.demo"));
    assert!(only_other_resp.ambient.contains("tools.other"));

    let cutoff_token = fx.turn_token_with_as_of(
        "prn_cutoff",
        None,
        ToolPolicy::default(),
        "exe_cutoff",
        Some("2025-06-15T00:00:00Z"),
    );
    let (status, raw) = fx.get(AMBIENT_PATH, Some(&cutoff_token)).await;
    assert_eq!(status, 200);
    let cutoff_resp: AmbientResponse = serde_json::from_value(raw).unwrap();
    assert!(cutoff_resp.ambient.contains("tools.demo"));
    assert!(!cutoff_resp.ambient.contains("tools.other"));

    let disjoint_cutoff = fx.turn_token_with_as_of(
        "prn_empty",
        None,
        ToolPolicy::from_allowlist(vec!["other".to_owned()]),
        "exe_empty",
        Some("2025-06-15T00:00:00Z"),
    );
    let (status, raw) = fx.get(AMBIENT_PATH, Some(&disjoint_cutoff)).await;
    assert_eq!(status, 200);
    let empty_resp: AmbientResponse = serde_json::from_value(raw).unwrap();
    assert_eq!(empty_resp.ambient, "");
    assert!(!empty_resp.truncated);

    // Deployment policy cannot be widened by turn token.
    let narrow_fx = executor_with_policy(ToolPolicy::from_allowlist(vec!["demo".to_owned()])).await;
    let widen_attempt = narrow_fx.token(
        "prn_widen",
        ToolPolicy::from_allowlist(vec!["demo".to_owned(), "other".to_owned()]),
    );
    let (status, raw) = narrow_fx.get(AMBIENT_PATH, Some(&widen_attempt)).await;
    assert_eq!(status, 200);
    let narrow_resp: AmbientResponse = serde_json::from_value(raw).unwrap();
    assert!(narrow_resp.ambient.contains("tools.demo"));
    assert!(!narrow_resp.ambient.contains("tools.other"));
    assert!(fx.seen().is_empty());
}

#[tokio::test]
async fn ambient_excludes_mcp_only_connectors_from_brain_prompts() {
    // Unrestricted deployment policy and even an explicit turn-token allowlist
    // naming `centaur_subagents` (`mcp_only = true`) must never expose it on
    // `GET /v1/ambient` Brain prompts.
    let fx = executor().await;
    for policy in [
        ToolPolicy::default(),
        ToolPolicy::from_allowlist(vec!["demo".to_owned(), "centaur_subagents".to_owned()]),
    ] {
        let token = fx.token("prn_brain", policy);
        let (status, raw) = fx.get(AMBIENT_PATH, Some(&token)).await;
        assert_eq!(status, 200, "{raw}");
        let resp: AmbientResponse = serde_json::from_value(raw).unwrap();
        assert!(resp.ambient.contains("tools.demo"), "{}", resp.ambient);
        assert!(
            !resp.ambient.contains("centaur_subagents"),
            "mcp_only centaur_subagents leaked into GET /v1/ambient: {}",
            resp.ambient
        );
    }

    // Defense in depth: even if an Engine is constructed from a catalog loaded
    // with `include_mcp_only = true`, `GET /v1/ambient` still excludes `mcp_only`.
    let mcp_catalog =
        Catalog::load_with_mcp(&[fx.dir.path().join("connectors")], true, true).unwrap();
    assert!(mcp_catalog.connectors.contains_key("centaur_subagents"));
    let mcp_engine = Engine::new(Arc::new(mcp_catalog), None, None, None).unwrap();
    let (private, public) = testing::pair();
    let app = executor::router(
        mcp_engine,
        executor::Config {
            verifier: TurnTokenVerifier::from_pem(public.as_bytes()).unwrap(),
            proxy_url: "http://127.0.0.1:1".to_owned(),
            console_url: None,
            max_cells: 1,
            ambient_max_bytes: DEFAULT_AMBIENT_MAX_BYTES,
        },
    );
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    tokio::spawn(async move { axum::serve(listener, app).await.unwrap() });
    let signer = TurnTokenSigner::from_pem(private.as_bytes()).unwrap();
    let now = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .unwrap()
        .as_secs() as i64;
    let (token, _) = signer
        .sign(
            &TurnGrant {
                principal: "prn_mcp".to_owned(),
                fallback_principal: None,
                requester: None,
                thread_key: "slack:C1:1".to_owned(),
                execution_id: "exe_mcp".to_owned(),
                tools: ToolPolicy::default(),
                as_of: None,
            },
            now,
        )
        .unwrap();
    let resp: AmbientResponse = reqwest::Client::new()
        .get(format!("http://{addr}{AMBIENT_PATH}"))
        .bearer_auth(&token)
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert!(resp.ambient.contains("tools.demo"));
    assert!(!resp.ambient.contains("centaur_subagents"));
}

#[tokio::test]
async fn ambient_respects_configured_max_bytes_override() {
    // Cap large enough for the compact index lines, smaller than full signatures.
    let fx = executor_with_policy_and_ambient_cap(ToolPolicy::default(), 160).await;
    let token = fx.token("prn_small_cap", ToolPolicy::default());
    let (status, raw) = fx.get(AMBIENT_PATH, Some(&token)).await;
    assert_eq!(status, 200, "{raw}");
    let resp: AmbientResponse = serde_json::from_value(raw).unwrap();
    assert!(
        resp.truncated,
        "small cap must trigger truncated index mode"
    );
    assert!(resp.ambient.len() <= 160, "{}", resp.ambient);
    assert!(
        resp.ambient.contains("// tools.demo — demo connector:"),
        "truncated index mode must preserve connector descriptions: {}",
        resp.ambient
    );
}

#[tokio::test]
async fn approved_call_uses_only_its_own_operation_and_proxy_ticket() {
    use centaur_codemode_protocol::{
        ACCOUNT_CALL_PATH,
        account::{Action, Operation},
    };
    use sha2::{Digest, Sha256};
    let fx = executor().await;
    let binding = "a".repeat(64);
    let id = "id_1";
    let op = Operation::propose(
        &json!({"app":"google-gmail-drafts","binding":binding,"email":"user@example.test"}),
        Action::CreateDraft {
            to: "test@example.test".into(),
            subject: "Proposal".into(),
            body: "Private".into(),
        },
    )
    .unwrap();
    let raw = op.value().to_string();
    let now = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .unwrap()
        .as_secs() as i64;
    let sign = |payload: &str, key: &str| {
        let hash = hex::encode(Sha256::digest(format!("{id}{payload}").as_bytes()));
        fx.signer
            .sign_approval("thread", "prn_1", id, key, &hash, now)
            .unwrap()
    };
    let ticket = sign(&raw, &binding);
    let ordinary = fx.token("prn_1", ToolPolicy::default());
    for token in [None, Some(ordinary.as_str())] {
        assert_eq!(fx.post(ACCOUNT_CALL_PATH, token, json!(raw)).await.0, 401);
    }
    assert_eq!(
        fx.post("/v1/exec", Some(&ticket), json!({"code":"return 1;"}))
            .await
            .0,
        401
    );
    let changed = raw.replace("Private", "Changed");
    assert_ne!(raw, changed);
    let mut misrepresented = op.value().clone();
    misrepresented["display"]["effect"] = json!("read");
    let forged = misrepresented.to_string();
    for (text, bearer) in [
        (changed, ticket.clone()),
        (raw.clone(), sign(&raw, &"b".repeat(64))),
        (forged.clone(), sign(&forged, &binding)),
    ] {
        let (status, error) = fx.post(ACCOUNT_CALL_PATH, Some(&bearer), json!(text)).await;
        assert_eq!(status, 403);
        assert_eq!(error, Value::Null);
    }
    assert!(fx.seen().is_empty());
    // The fixture rejects CONNECT. No live Google traffic is possible.
    assert_eq!(
        fx.post(ACCOUNT_CALL_PATH, Some(&ticket), json!(raw))
            .await
            .0,
        502
    );
    let seen = fx.seen();
    assert_eq!(seen.len(), 1);
    assert_eq!(seen[0].0, "CONNECT");
    assert_eq!(seen[0].1, "gmail.mtls.googleapis.com:443");
    assert!(seen[0].2 == format!("Bearer {ticket}"));
}

#[tokio::test]
async fn an_approved_draft_read_runs_only_in_a_personal_chat() {
    use centaur_codemode_protocol::{ACCOUNT_CALL_PATH, account::Operation};
    use sha2::{Digest, Sha256};
    let fx = executor().await;
    let binding = "a".repeat(64);
    let now = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .unwrap()
        .as_secs() as i64;
    let gmail = json!({"app":"google-gmail-drafts","binding":binding,"email":"user@example.test"});
    let slack = json!({"app":"slack","binding":binding,"team":"T1","member":"U1","send":true});
    // The owner approved each of these calls in this chat.
    let run = async |thread: &str, grant: &Value, action: Value| {
        let op = Operation::propose(grant, serde_json::from_value(action).unwrap()).unwrap();
        let raw = op.value().to_string();
        let hash = hex::encode(Sha256::digest(format!("id_1{raw}")));
        let permit = fx
            .signer
            .sign_approval(thread, "prn_1", "id_1", &binding, &hash, now)
            .unwrap();
        fx.post(ACCOUNT_CALL_PATH, Some(&permit), json!(raw)).await
    };
    let others = [
        "api:acl_test:s:room",
        "api:acl_test:case:case1:inq_1",
        "slack:T1:C1:1.1",
        "slack:T1:D1:1.1",
        "unknown",
    ];
    let read = json!({"action":"read_draft","draft_id":"one"});
    for thread in others {
        let (status, error) = run(thread, &gmail, read.clone()).await;
        assert_eq!((status, error), (403, Value::Null), "{thread}");
    }
    assert!(fx.seen().is_empty());
    // The fixture rejects CONNECT. No live Google or Slack traffic is possible.
    assert_eq!(run("api:acl_test:p:mine", &gmail, read).await.0, 502);
    assert_eq!(fx.seen().len(), 1);
    for thread in others {
        for action in [
            json!({"action":"create_draft","to":"a@example.test","subject":"Hi","body":"Hi"}),
            json!({"action":"replace_draft","draft_id":"one","to":"a@example.test","subject":"Hi","body":"Hi"}),
            json!({"action":"send_email","to":"a@example.test","subject":"Hi","body":"Hi"}),
        ] {
            let before = fx.seen().len();
            assert_eq!(run(thread, &gmail, action).await.0, 502, "{thread}");
            let seen = fx.seen();
            assert_eq!(seen.len(), before + 1, "{thread}");
            assert_eq!(seen[before].1, "gmail.mtls.googleapis.com:443");
        }
        let post = json!({"action":"slack_send","channel_name":"partner-x","text":"Hello"});
        assert_eq!(
            run(thread, &slack, post).await,
            (200, json!({"sent":false,"reason":"unavailable"})),
            "{thread}"
        );
        assert_eq!(fx.seen().last().unwrap().1, "slack.com:443");
    }
}

#[tokio::test]
async fn a_read_pass_runs_only_slack_history_for_its_account_and_channel() {
    use centaur_codemode_protocol::{ACCOUNT_CALL_PATH, account::Operation};
    use sha2::{Digest, Sha256};
    let fx = executor().await;
    let binding = "a".repeat(64);
    let now = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .unwrap()
        .as_secs() as i64;
    let slack = json!({"app":"slack","binding":binding,"team":"T1","member":"U1","history":true,"send":true});
    let gmail = json!({"app":"google-gmail-drafts","binding":binding,"email":"user@example.test"});
    let raw = |grant: &Value, action: Value| {
        Operation::propose(grant, serde_json::from_value(action).unwrap())
            .unwrap()
            .value()
            .to_string()
    };
    let read = |channel: &str| {
        raw(
            &slack,
            json!({"action":"slack_history","channel_name":channel,"question":"What is new?"}),
        )
    };
    let mine = "api:acl_test:p:mine";
    let pass = |binding: &str| {
        fx.signer
            .sign_read_pass(mine, "prn_1", "one", binding, now + 600, now)
            .unwrap()
    };
    let legacy = |thread: &str, channel: Option<&str>| {
        fx.signer
            .sign_legacy_read_pass(thread, "prn_1", "one", &binding, channel, now + 600, now)
            .unwrap()
    };
    let any = pass(&binding);
    // It is no turn token.
    assert_eq!(
        fx.post("/v1/exec", Some(&any), json!({"code":"return 1;"}))
            .await
            .0,
        401
    );
    let history = read("partner-x");
    // Pre-cutover shared, non-app, and channel-scoped passes fail token verification.
    for (thread, channel) in [
        ("api:acl_test:s:room", Some("partner-x")),
        ("api:acl_test:s:room", None),
        (mine, Some("partner-x")),
        ("api:acl_test:case:case1", Some("partner-x")),
        ("slack:T1:C1:123", Some("partner-x")),
        ("slack:D123:1.2", None),
        ("unknown", Some("partner-x")),
    ] {
        if thread != mine {
            assert!(
                fx.signer
                    .sign_read_pass(thread, "prn_1", "one", &binding, now + 600, now)
                    .is_err()
            );
        }
        let old = legacy(thread, channel);
        assert_eq!(
            fx.post(ACCOUNT_CALL_PATH, Some(&old), json!(history))
                .await
                .0,
            401,
            "{thread} {channel:?}"
        );
    }
    assert!(fx.seen().is_empty());
    let hash = hex::encode(Sha256::digest(format!("id_1{history}")));
    let approval = fx
        .signer
        .sign_approval("thread", "prn_1", "id_1", &binding, &hash, now)
        .unwrap();
    let mut other_account = slack.clone();
    other_account["binding"] = json!("b".repeat(64));
    for (token, body) in [
        (
            &any,
            raw(
                &slack,
                json!({"action":"slack_send","channel_name":"partner-x","text":"Hello"}),
            ),
        ),
        (
            &any,
            raw(&gmail, json!({"action":"read_draft","draft_id":"one"})),
        ),
        (
            &any,
            raw(
                &gmail,
                json!({"action":"send_email","to":"a@example.test","subject":"Hi","body":"Hi"}),
            ),
        ),
        (
            &any,
            raw(
                &other_account,
                json!({"action":"slack_history","channel_name":"partner-x","question":"What is new?"}),
            ),
        ),
        (&pass(&"b".repeat(64)), history.clone()),
        // An approval never reads history, so only a choice can start a read.
        (&approval, history.clone()),
    ] {
        let (status, error) = fx.post(ACCOUNT_CALL_PATH, Some(token), json!(body)).await;
        assert_eq!((status, error), (403, Value::Null), "{body}");
    }
    assert!(fx.seen().is_empty());
    // The fixture rejects CONNECT. No live Slack traffic is possible.
    for channel in ["partner-y", "partner-x"] {
        let (status, result) = fx
            .post(ACCOUNT_CALL_PATH, Some(&any), json!(read(channel)))
            .await;
        assert_eq!(status, 200);
        assert_eq!(result, json!({"read":false,"reason":"unavailable"}));
        let seen = fx.seen();
        let (method, host, auth) = seen.last().unwrap();
        assert_eq!(
            (method.as_str(), host.as_str()),
            ("CONNECT", "slack.com:443")
        );
        assert!(*auth == format!("Bearer {any}"));
    }
}

#[tokio::test]
async fn trace_scope_catches_redirect_to_private_host_and_inflight_call() {
    let dir = tempfile::tempdir().unwrap();
    let fetch_connector = r#"
import type { Ctx } from "../centaur";
export async function get(args: { url: string }, ctx: Ctx): Promise<{ status: number; body: string }> {
  const res = await ctx.fetch(args.url);
  return { status: res.status, body: res.body };
}
"#;
    let cdir = dir.path().join("connectors").join("fetch");
    std::fs::create_dir_all(&cdir).unwrap();
    std::fs::write(cdir.join("connector.toml"), "description = \"fetch\"\n").unwrap();
    std::fs::write(cdir.join("index.ts"), fetch_connector).unwrap();
    let catalog = Catalog::load(&[dir.path().join("connectors")], true).unwrap();
    let engine = Engine::new(Arc::new(catalog), None, None, None).unwrap();
    let (proxy_url, _seen) = fake_proxy().await;
    let (private, public) = testing::pair();
    let signer = TurnTokenSigner::from_pem(private.as_bytes()).unwrap();
    let app = executor::router(
        engine,
        executor::Config {
            verifier: TurnTokenVerifier::from_pem(public.as_bytes()).unwrap(),
            proxy_url,
            console_url: None,
            max_cells: 4,
            ambient_max_bytes: DEFAULT_AMBIENT_MAX_BYTES,
        },
    );
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr: SocketAddr = listener.local_addr().unwrap();
    tokio::spawn(async move { axum::serve(listener, app).await.unwrap() });
    let url = format!("http://{addr}");

    let grant = TurnGrant {
        principal: "prn_channel".into(),
        fallback_principal: None,
        requester: None,
        thread_key: "slack:T1:C1:1".into(),
        execution_id: "exe_1".into(),
        tools: ToolPolicy::default(),
        as_of: None,
    };
    let now = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .unwrap()
        .as_secs() as i64;
    let (token, _) = signer
        .sign_with_private_hosts(&grant, Some(vec!["private.test".into()]), now)
        .unwrap();
    let client = reqwest::Client::new();

    // 1. Direct shared host -> shared
    let resp: Value = client
        .post(format!("{url}/v1/exec"))
        .bearer_auth(&token)
        .json(&json!({ "cell_id": "c1", "code": "return await tools.fetch.get({ url: 'http://shared.test/ok' });" }))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(resp["trace_scope"], "shared", "{resp}");
    assert_eq!(resp["personal_access"], false, "{resp}");

    // 2. Shared host redirecting to private.test -> MUST be private
    let resp: Value = client
        .post(format!("{url}/v1/exec"))
        .bearer_auth(&token)
        .json(&json!({ "cell_id": "c2", "code": "return await tools.fetch.get({ url: 'http://shared.test/hop-to-private' });" }))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(resp["ok"], true, "{resp}");
    assert_eq!(resp["trace_scope"], "private", "{resp}");
    assert_eq!(resp["personal_access"], true, "{resp}");

    // 3. Unawaited in-flight call to private.test/slow -> MUST be private
    let resp: Value = client
        .post(format!("{url}/v1/exec"))
        .bearer_auth(&token)
        .json(&json!({
            "cell_id": "c3",
            "code": "void tools.fetch.get({ url: 'http://private.test/slow-private' }); await sleep(40); return 'early';"
        }))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(resp["ok"], true, "{resp}");
    assert_eq!(resp["calls"].as_array().unwrap().len(), 1, "{resp}");
    assert_eq!(resp["trace_scope"], "private", "{resp}");
    assert_eq!(resp["personal_access"], true, "{resp}");

    // 4. 304 Not Modified and 308 without Location return normally and stay shared.
    let resp: Value = client
        .post(format!("{url}/v1/exec"))
        .bearer_auth(&token)
        .json(&json!({
            "cell_id": "c4",
            "code": "return await tools.fetch.get({ url: 'http://shared.test/not-modified' });"
        }))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(resp["ok"], true, "{resp}");
    assert_eq!(resp["result"]["status"], 304, "{resp}");
    assert_eq!(resp["trace_scope"], "shared", "{resp}");

    let resp: Value = client
        .post(format!("{url}/v1/exec"))
        .bearer_auth(&token)
        .json(&json!({
            "cell_id": "c5",
            "code": "return await tools.fetch.get({ url: 'http://shared.test/redirect-no-location' });"
        }))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(resp["ok"], true, "{resp}");
    assert_eq!(resp["result"]["status"], 308, "{resp}");
    assert_eq!(resp["trace_scope"], "shared", "{resp}");
}

#[tokio::test]
async fn post_cell_console_lookup_runs_only_for_cells_that_sent_something() {
    use std::sync::atomic::{AtomicUsize, Ordering};
    let dir = tempfile::tempdir().unwrap();
    let fetch_connector = r#"
import type { Ctx } from "../centaur";
export async function get(args: { url: string }, ctx: Ctx): Promise<{ status: number; body: string }> {
  const res = await ctx.fetch(args.url);
  return { status: res.status, body: res.body };
}
"#;
    let cdir = dir.path().join("connectors").join("fetch");
    std::fs::create_dir_all(&cdir).unwrap();
    std::fs::write(cdir.join("connector.toml"), "description = \"fetch\"\n").unwrap();
    std::fs::write(cdir.join("index.ts"), fetch_connector).unwrap();
    let catalog = Catalog::load(&[dir.path().join("connectors")], true).unwrap();
    let engine = Engine::new(Arc::new(catalog), None, None, None).unwrap();

    let perm_hits = Arc::new(AtomicUsize::new(0));
    let perm_hits_srv = Arc::clone(&perm_hits);
    let proxy_app = Router::new().fallback(move |request: Request| {
        let perm_hits = Arc::clone(&perm_hits_srv);
        async move {
            if request.uri().path() == "/api/v1/sandbox/permissions" {
                perm_hits.fetch_add(1, Ordering::SeqCst);
                return axum::Json(json!({ "data": {
                        "private_hosts": ["newly-connected.test"], "requester_hosts": []
                    } }))
                .into_response();
            }
            "ok".into_response()
        }
    });
    let proxy_listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let proxy_url = format!("http://{}", proxy_listener.local_addr().unwrap());
    tokio::spawn(async move { axum::serve(proxy_listener, proxy_app).await.unwrap() });

    let (private, public) = testing::pair();
    let signer = TurnTokenSigner::from_pem(private.as_bytes()).unwrap();
    let app = executor::router(
        engine,
        executor::Config {
            verifier: TurnTokenVerifier::from_pem(public.as_bytes()).unwrap(),
            proxy_url,
            console_url: Some("http://console.test".into()),
            max_cells: 4,
            ambient_max_bytes: DEFAULT_AMBIENT_MAX_BYTES,
        },
    );
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let url = format!("http://{}", listener.local_addr().unwrap());
    tokio::spawn(async move { axum::serve(listener, app).await.unwrap() });

    let grant = TurnGrant {
        principal: "prn_channel".into(),
        fallback_principal: None,
        requester: Some("prn_user".into()),
        thread_key: "slack:T1:C1:1".into(),
        execution_id: "exe_1".into(),
        tools: ToolPolicy::default(),
        as_of: None,
    };
    let now = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .unwrap()
        .as_secs() as i64;
    let (token, _) = signer
        .sign_with_private_hosts(&grant, Some(vec![]), now)
        .unwrap();
    let client = reqwest::Client::new();

    // 1. First request-free cell pays only the one-time context fetch (1 hit);
    //    second request-free cell adds ZERO Console permissions calls.
    for cell_id in ["c1", "c2"] {
        let resp: Value = client
            .post(format!("{url}/v1/exec"))
            .bearer_auth(&token)
            .json(&json!({ "cell_id": cell_id, "code": "return 1;" }))
            .send()
            .await
            .unwrap()
            .json()
            .await
            .unwrap();
        assert_eq!(resp["trace_scope"], "shared", "{resp}");
    }
    assert_eq!(perm_hits.load(Ordering::SeqCst), 1);

    // 2. Shared cell with a call -> performs post-cell lookup (+1 hit); newly connected host flips scope private.
    let resp: Value = client
        .post(format!("{url}/v1/exec"))
        .bearer_auth(&token)
        .json(&json!({
            "cell_id": "c3",
            "code": "return await tools.fetch.get({ url: 'http://shared.test/ok' });"
        }))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(resp["trace_scope"], "private", "{resp}");
    assert_eq!(perm_hits.load(Ordering::SeqCst), 2);

    // 3. A private host is the person's or the room's, and only Console knows which. The hosts it lists have changed.
    let (priv_token, _) = signer
        .sign_with_private_hosts(&grant, Some(vec!["private.test".into()]), now)
        .unwrap();
    let before = perm_hits.load(Ordering::SeqCst);
    for cell_id in ["c4", "c5"] {
        let resp: Value = client
            .post(format!("{url}/v1/exec"))
            .bearer_auth(&priv_token)
            .json(&json!({
                "cell_id": cell_id,
                "code": "return await tools.fetch.get({ url: 'http://private.test/mail' });"
            }))
            .send()
            .await
            .unwrap()
            .json()
            .await
            .unwrap();
        assert_eq!(resp["trace_scope"], "private", "{resp}");
        assert_eq!(resp["personal_access"], true, "{resp}");
    }
    assert_eq!(perm_hits.load(Ordering::SeqCst), before + 2);

    // 4. The room's own credential: private for the trace, but nobody's personal access.
    let (room_token, _) = signer
        .sign_with_private_hosts(&grant, Some(vec!["newly-connected.test".into()]), now)
        .unwrap();
    let resp: Value = client
        .post(format!("{url}/v1/exec"))
        .bearer_auth(&room_token)
        .json(&json!({
            "cell_id": "c6",
            "code": "return await tools.fetch.get({ url: 'http://newly-connected.test/a' });"
        }))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(resp["trace_scope"], "private", "{resp}");
    assert_eq!(resp["personal_access"], false, "{resp}");
}

//! `github.create_verified_commit` through the CLI, against an in-memory GitHub.

use std::{
    collections::{BTreeMap, HashMap},
    fs,
    path::Path,
    sync::{Arc, Mutex},
};

use axum::{Json, Router, body::to_bytes, extract::Request, http::StatusCode};
use base64::{Engine as _, engine::general_purpose::STANDARD};
use serde_json::{Value, json};
use sha2::{Digest, Sha256};

const REPO: &str = "/repos/acme/widget";
const ZERO_OID: &str = "0000000000000000000000000000000000000000";
const EMPTY_TREE: &str = "4b825dc642cb6eb9a060e54bf8d69288fbee4904";

/// A content-derived object ID, so equal objects get equal IDs as in Git.
fn oid(data: impl AsRef<[u8]>) -> String {
    hex::encode(Sha256::digest(data))[..40].to_owned()
}

#[derive(Clone, Copy, Debug, Default, PartialEq)]
enum Fault {
    #[default]
    None,
    TruncatedTree,
    CommitFails,
    Unsigned,
    OtherTree,
    OtherParent,
    ExtraParent,
    OtherMessage,
    /// The ref moves, but the response is an error.
    RefResponseLost,
    /// The ref does not move.
    RefRejected,
    /// The ref moves, then another push lands.
    RefOvertaken,
    /// The ref moves, then the branch is deleted.
    RefDeleted,
    /// The ref moves, then reads fail.
    RefUnreadable,
}

#[derive(Default)]
struct GitHub {
    fault: Fault,
    blobs: HashMap<String, Vec<u8>>,
    trees: HashMap<String, Vec<Value>>,
    commits: HashMap<String, Value>,
    head: Option<String>,
    ref_updated: bool,
    /// Method, path and JSON body of every request.
    seen: Vec<(String, String, Value)>,
}

impl GitHub {
    fn blob(&mut self, bytes: Vec<u8>) -> String {
        let sha = oid(&bytes);
        self.blobs.insert(sha.clone(), bytes);
        sha
    }

    fn tree(&mut self, entries: Vec<Value>) -> String {
        let entries: Vec<Value> = entries
            .into_iter()
            .map(|mut entry| {
                if let Some(content) = entry.as_object_mut().unwrap().remove("content") {
                    assert!(entry.get("sha").is_none());
                    entry["sha"] = self.blob(content.as_str().unwrap().into()).into();
                }
                entry
            })
            .collect();
        let sha = oid(serde_json::to_vec(&entries).unwrap());
        self.trees.insert(sha.clone(), entries);
        sha
    }

    fn commit(&mut self, body: &Value) -> String {
        let sha = oid(body.to_string());
        let parents = body["parents"].as_array().unwrap();
        let parents: Vec<Value> = parents.iter().map(|sha| json!({ "sha": sha })).collect();
        self.commits.insert(
            sha.clone(),
            json!({
                "sha": sha,
                "message": body["message"],
                "tree": { "sha": body["tree"] },
                "parents": parents,
                "verification": { "verified": true, "reason": "valid" },
            }),
        );
        sha
    }

    /// Every file below `tree` as path -> (mode, content).
    fn files(&self, tree: &str, prefix: &str, out: &mut BTreeMap<String, (String, Vec<u8>)>) {
        for entry in &self.trees[tree] {
            let path = format!("{prefix}{}", entry["path"].as_str().unwrap());
            let mode = entry["mode"].as_str().unwrap().to_owned();
            let sha = entry["sha"].as_str().unwrap();
            match entry["type"].as_str().unwrap() {
                "tree" => self.files(sha, &format!("{path}/"), out),
                "blob" => drop(out.insert(path, (mode, self.blobs[sha].clone()))),
                _ => drop(out.insert(path, (mode, sha.into()))),
            }
        }
    }

    fn handle(&mut self, method: &str, path: &str, body: Value) -> (StatusCode, Value) {
        self.seen
            .push((method.to_owned(), path.to_owned(), body.clone()));
        let missing = (StatusCode::NOT_FOUND, json!({ "message": "Not Found" }));
        let down = (StatusCode::BAD_GATEWAY, json!({ "message": "Bad gateway" }));
        let rest = path.strip_prefix(REPO).unwrap_or(path);
        if method == "GET" {
            if rest.is_empty() {
                return (StatusCode::OK, json!({ "node_id": "R_widget" }));
            }
            if rest == "/git/ref/heads/fix/widget" {
                if self.ref_updated && self.fault == Fault::RefUnreadable {
                    return down;
                }
                return match &self.head {
                    Some(sha) => (
                        StatusCode::OK,
                        json!({ "ref": "refs/heads/fix/widget", "object": { "type": "commit", "sha": sha } }),
                    ),
                    None => missing,
                };
            }
            if let Some(sha) = rest.strip_prefix("/git/trees/") {
                let truncated = self.fault == Fault::TruncatedTree;
                return (
                    StatusCode::OK,
                    json!({ "sha": sha, "tree": self.trees[sha], "truncated": truncated }),
                );
            }
            if let Some(sha) = rest.strip_prefix("/git/commits/") {
                let Some(mut commit) = self.commits.get(sha).cloned() else {
                    return missing;
                };
                if self
                    .seen
                    .iter()
                    .any(|(m, p, _)| m == "POST" && p.ends_with("/git/commits"))
                {
                    match self.fault {
                        Fault::Unsigned => {
                            commit["verification"] =
                                json!({ "verified": false, "reason": "unsigned" });
                        }
                        Fault::OtherTree => commit["tree"]["sha"] = oid("other").into(),
                        Fault::OtherParent => commit["parents"][0]["sha"] = oid("other").into(),
                        Fault::ExtraParent => {
                            commit["parents"]
                                .as_array_mut()
                                .unwrap()
                                .push(json!({ "sha": oid("other") }));
                        }
                        Fault::OtherMessage => commit["message"] = "other".into(),
                        _ => {}
                    }
                }
                return (StatusCode::OK, commit);
            }
        }
        assert_eq!(method, "POST", "unexpected request {method} {path}");
        match rest {
            "/git/blobs" => {
                assert_eq!(body["encoding"], "base64");
                let bytes = STANDARD.decode(body["content"].as_str().unwrap()).unwrap();
                (StatusCode::CREATED, json!({ "sha": self.blob(bytes) }))
            }
            "/git/trees" => {
                assert!(body.get("base_tree").is_none());
                let entries = body["tree"].as_array().unwrap().clone();
                assert!(!entries.is_empty(), "GitHub refuses an empty tree");
                (StatusCode::CREATED, json!({ "sha": self.tree(entries) }))
            }
            "/git/commits" if self.fault == Fault::CommitFails => down,
            "/git/commits" => (StatusCode::CREATED, json!({ "sha": self.commit(&body) })),
            "/graphql" => {
                let update = &body["variables"]["input"]["refUpdates"][0];
                let before = self.head.as_deref().unwrap_or(ZERO_OID);
                if self.fault == Fault::RefRejected || update["beforeOid"] != before {
                    return (
                        StatusCode::OK,
                        json!({ "data": { "updateRefs": null }, "errors": [{ "message": "ref is protected" }] }),
                    );
                }
                self.ref_updated = true;
                self.head = match self.fault {
                    Fault::RefOvertaken => Some(oid("later push")),
                    Fault::RefDeleted => None,
                    _ => Some(update["afterOid"].as_str().unwrap().to_owned()),
                };
                if self.fault == Fault::RefResponseLost {
                    return down;
                }
                (
                    StatusCode::OK,
                    json!({ "data": { "updateRefs": { "clientMutationId": null } } }),
                )
            }
            _ => panic!("unexpected request {method} {path}"),
        }
    }
}

struct Fixture {
    root: tempfile::TempDir,
    url: String,
    github: Arc<Mutex<GitHub>>,
    parent: String,
    parent_tree: String,
    /// The tree of `docs/`, which no test touches.
    docs: String,
}

/// A repository whose branch `fix/widget` is at `parent`:
/// docs/guide.md, link -> README.md, README.md, run.sh (executable),
/// src/{a,b}.txt, src/deep/old.txt, vendor (submodule).
async fn fixture(fault: Fault) -> Fixture {
    let mut github = GitHub {
        fault,
        ..GitHub::default()
    };
    let file = |path: &str, mode: &str, content: &str| json!({ "path": path, "mode": mode, "type": "blob", "content": content });
    let dir = |path: &str, sha: &str| json!({ "path": path, "mode": "040000", "type": "tree", "sha": sha });
    let docs = github.tree(vec![file("guide.md", "100644", "guide")]);
    let deep = github.tree(vec![file("old.txt", "100644", "old")]);
    let src = github.tree(vec![
        file("a.txt", "100644", "a"),
        file("b.txt", "100644", "b"),
        dir("deep", &deep),
    ]);
    let parent_tree = github.tree(vec![
        file("README.md", "100644", "readme"),
        dir("docs", &docs),
        file("link", "120000", "README.md"),
        file("run.sh", "100755", "run"),
        dir("src", &src),
        json!({ "path": "vendor", "mode": "160000", "type": "commit", "sha": oid("vendor") }),
    ]);
    let parent = github.commit(&json!({ "message": "parent", "tree": parent_tree, "parents": [] }));
    github.head = Some(parent.clone());
    let github = Arc::new(Mutex::new(github));

    let state = github.clone();
    let app = Router::new().fallback(move |request: Request| {
        let state = state.clone();
        async move {
            assert_eq!(request.headers()["authorization"], "Bearer GITHUB_TOKEN");
            let method = request.method().to_string();
            let path = request.uri().path().to_owned();
            let body = to_bytes(request.into_body(), usize::MAX).await.unwrap();
            let body = serde_json::from_slice(&body).unwrap_or(Value::Null);
            let (status, reply) = state.lock().unwrap().handle(&method, &path, body);
            (status, Json(reply))
        }
    });
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let url = format!("http://{}", listener.local_addr().unwrap());
    tokio::spawn(async move { axum::serve(listener, app).await.unwrap() });

    // Only the connector under test, so every run compiles two files.
    let root = tempfile::tempdir().unwrap();
    let source = Path::new(env!("CARGO_MANIFEST_DIR")).join("../../connectors");
    for path in [
        "github/connector.toml",
        "github/index.ts",
        "_lib/http.ts",
        "_lib/files.ts",
    ] {
        let target = root.path().join(path);
        fs::create_dir_all(target.parent().unwrap()).unwrap();
        fs::copy(source.join(path), target).unwrap();
    }
    Fixture {
        root,
        url,
        github,
        parent,
        parent_tree,
        docs,
    }
}

impl Fixture {
    fn args(&self, changes: Value) -> Value {
        json!({
            "repo": "acme/widget",
            "branch": "fix/widget",
            "message": "fix: widget\n\nDetails.",
            "parent_sha": self.parent,
            "expected_branch_head": self.parent,
            "changes": changes,
        })
    }

    /// The receipt, or the error message.
    async fn commit(&self, args: &Value) -> Result<Value, String> {
        let output = tokio::process::Command::new(env!("CARGO_BIN_EXE_centaur-codemode"))
            .env_clear()
            .env("GITHUB_API_URL", &self.url)
            .arg("--connectors")
            .arg(self.root.path())
            .args(["exec", "-e"])
            .arg(format!(
                "return await tools.github.create_verified_commit({args})"
            ))
            .output()
            .await
            .unwrap();
        let body: Value = serde_json::from_slice(&output.stdout)
            .unwrap_or_else(|_| panic!("{}", String::from_utf8_lossy(&output.stderr)));
        if body["ok"] == true {
            Ok(body["result"].clone())
        } else {
            Err(body["error"]["message"].as_str().unwrap().to_owned())
        }
    }

    /// Bodies of the POST requests to `path`.
    fn posts(&self, path: &str) -> Vec<Value> {
        let github = self.github.lock().unwrap();
        let matching = github
            .seen
            .iter()
            .filter(|(m, p, _)| m == "POST" && p == path);
        matching.map(|(_, _, body)| body.clone()).collect()
    }

    fn requests(&self) -> Vec<String> {
        let github = self.github.lock().unwrap();
        github
            .seen
            .iter()
            .map(|(m, p, _)| format!("{m} {p}"))
            .collect()
    }

    fn head(&self) -> Option<String> {
        self.github.lock().unwrap().head.clone()
    }

    fn files(&self, tree: &Value) -> BTreeMap<String, (String, Vec<u8>)> {
        let mut files = BTreeMap::new();
        let github = self.github.lock().unwrap();
        github.files(tree.as_str().unwrap(), "", &mut files);
        files
    }
}

fn edit() -> Value {
    json!([{ "path": "README.md", "kind": "text", "content": "new" }])
}

#[tokio::test]
async fn updates_a_branch_with_one_signed_commit() {
    let fx = fixture(Fault::None).await;
    let args = fx.args(json!([
        { "path": "README.md", "kind": "text", "content": "héllo 🌍\n" },
        { "path": "run.sh", "kind": "text", "content": "run v2" },
        { "path": "link", "kind": "text", "mode": "120000", "content": "docs/guide.md" },
        { "path": "src/a.txt", "kind": "remove" },
        { "path": "src/b.txt", "kind": "text", "mode": "100755", "content": "" },
        // URL-safe, unpadded base64 is normalized for GitHub.
        { "path": "src/new/logo.bin", "kind": "binary", "content_base64": "-_8A_w" },
        // A directory becomes a file, and its only file goes away.
        { "path": "src/deep/old.txt", "kind": "remove" },
        { "path": "src/deep", "kind": "text", "content": "now a file" },
    ]));
    let receipt = fx.commit(&args).await.unwrap();

    let sha = receipt["commit_sha"].clone();
    let tree = receipt["tree_sha"].clone();
    assert_eq!(
        receipt,
        json!({ "commit_sha": sha, "tree_sha": tree, "verified": true, "ref_status": "confirmed", "branch_head": sha })
    );
    assert_eq!(fx.head().unwrap(), sha);
    let file = |mode: &str, content: &[u8]| (mode.to_owned(), content.to_vec());
    let expected = [
        ("README.md", file("100644", "héllo 🌍\n".as_bytes())),
        ("docs/guide.md", file("100644", b"guide")),
        ("link", file("120000", b"docs/guide.md")),
        ("run.sh", file("100755", b"run v2")),
        ("src/b.txt", file("100755", b"")),
        ("src/deep", file("100644", b"now a file")),
        (
            "src/new/logo.bin",
            file("100644", &[0xfb, 0xff, 0x00, 0xff]),
        ),
        ("vendor", file("160000", oid("vendor").as_bytes())),
    ];
    let expected: BTreeMap<_, _> = expected.map(|(path, file)| (path.to_owned(), file)).into();
    assert_eq!(fx.files(&tree), expected);

    // Only the binary file needs a blob; the untouched directory is reused unread.
    assert_eq!(fx.posts(&format!("{REPO}/git/blobs")).len(), 1);
    let requests = fx.requests();
    assert!(!requests.contains(&format!("GET {REPO}/git/trees/{}", fx.docs)));
    // An author or committer would keep GitHub from signing.
    assert_eq!(
        fx.posts(&format!("{REPO}/git/commits")),
        [json!({ "message": "fix: widget\n\nDetails.", "tree": tree, "parents": [fx.parent] })]
    );
    let updates = fx.posts("/graphql");
    assert_eq!(updates.len(), 1);
    assert_eq!(
        updates[0]["variables"]["input"],
        json!({ "repositoryId": "R_widget", "refUpdates": [{
            "name": "refs/heads/fix/widget", "beforeOid": fx.parent, "afterOid": sha, "force": false,
        }] })
    );
    // The signature is checked before the branch moves, and the branch is read back after.
    assert_eq!(
        requests[requests.len() - 4..],
        [
            format!("POST {REPO}/git/commits"),
            format!("GET {REPO}/git/commits/{}", sha.as_str().unwrap()),
            "POST /graphql".to_owned(),
            format!("GET {REPO}/git/ref/heads/fix/widget"),
        ]
    );
}

#[tokio::test]
async fn creates_a_branch_only_when_asked_to() {
    let fx = fixture(Fault::None).await;
    fx.github.lock().unwrap().head = None;
    let mut args = fx.args(edit());
    let error = fx.commit(&args).await.unwrap_err();
    assert!(error.contains("no commit (absent)"), "{error}");
    assert!(!fx.requests().iter().any(|r| r.starts_with("POST")));

    args["expected_branch_head"] = Value::Null;
    let receipt = fx.commit(&args).await.unwrap();
    assert_eq!(receipt["ref_status"], "confirmed");
    let update = &fx.posts("/graphql")[0]["variables"]["input"]["refUpdates"][0];
    assert_eq!(update["beforeOid"], ZERO_OID);
    assert_eq!(update["force"], false);

    // It exists now, so neither creating it nor using the old head works.
    for expected in [Value::Null, json!(fx.parent)] {
        args["expected_branch_head"] = expected;
        let error = fx.commit(&args).await.unwrap_err();
        assert!(error.contains("expected"), "{error}");
    }
    assert_eq!(fx.posts("/graphql").len(), 1);
}

#[tokio::test]
async fn replaces_a_file_with_a_directory_and_removes_directories() {
    let fx = fixture(Fault::None).await;
    let args = fx.args(json!([
        { "path": "README.md", "kind": "remove" },
        { "path": "README.md/index.md", "kind": "text", "content": "index" },
        { "path": "src", "kind": "remove" },
        { "path": "docs/guide.md", "kind": "remove" },
    ]));
    let receipt = fx.commit(&args).await.unwrap();
    let files = fx.files(&receipt["tree_sha"]);
    let paths: Vec<&str> = files.keys().map(String::as_str).collect();
    assert_eq!(paths, ["README.md/index.md", "link", "run.sh", "vendor"]);

    let fx = fixture(Fault::None).await;
    let everything = ["README.md", "docs", "link", "run.sh", "src", "vendor"];
    let changes = everything.map(|path| json!({ "path": path, "kind": "remove" }));
    let receipt = fx.commit(&fx.args(json!(changes))).await.unwrap();
    assert_eq!(receipt["tree_sha"], EMPTY_TREE);
    assert!(fx.posts(&format!("{REPO}/git/trees")).is_empty());
}

#[tokio::test]
async fn invalid_arguments_are_refused_before_any_request() {
    let fx = fixture(Fault::None).await;
    let mut cases = Vec::new();
    for (field, values) in [
        (
            "repo",
            json!(["", "..", "widget", "acme/", "/widget", "acme/widget/x"]),
        ),
        (
            "branch",
            json!([
                "",
                "refs/heads/x",
                "HEAD",
                "@",
                "-x",
                "a..b",
                "a//b",
                "/a",
                "a/",
                "a/.b",
                "a.lock/b",
                "a.",
                "a b",
                "a~1",
                "a^",
                "a:b",
                "a?",
                "a*",
                "a[",
                "a\\b",
                "a@{b",
                "a\nb"
            ]),
        ),
        ("message", json!(["", " \n"])),
        (
            "parent_sha",
            json!([null, "main", "abc123", "A".repeat(40)]),
        ),
        ("expected_branch_head", json!(["", "main", "abc123"])),
        ("changes", json!([null, []])),
    ] {
        for value in values.as_array().unwrap() {
            let mut args = fx.args(edit());
            args[field] = value.clone();
            cases.push(args);
        }
    }
    // Nothing has a default; a missing head is not a request for a new branch.
    for field in ["expected_branch_head", "repo", "parent_sha"] {
        let mut args = fx.args(edit());
        args.as_object_mut().unwrap().remove(field);
        cases.push(args);
    }
    for path in [
        "",
        "/a",
        "a/",
        "a//b",
        ".",
        "..",
        "../a",
        "a/../b",
        "a/./b",
        ".git/config",
        "a/.GIT/hooks",
        "a\\b",
        "a\u{0}b",
    ] {
        cases.push(fx.args(json!([{ "path": path, "kind": "text", "content": "x" }])));
    }
    for change in [
        json!({ "path": "a", "kind": "symlink", "content": "x" }),
        json!({ "path": "a", "kind": "text" }),
        json!({ "path": "a", "kind": "text", "content_base64": "eA==" }),
        json!({ "path": "a", "kind": "binary", "content": "x" }),
        json!({ "path": "a", "kind": "binary", "content_base64": "not base64!" }),
        json!({ "path": "a", "kind": "remove", "content": "x" }),
        json!({ "path": "a", "kind": "text", "content": "x", "mode": "160000" }),
        json!({ "path": "a", "kind": "text", "content": "x", "mode": "040000" }),
    ] {
        cases.push(fx.args(json!([change])));
    }
    cases.push(fx.args(json!([
        { "path": "a", "kind": "text", "content": "x" },
        { "path": "a", "kind": "remove" },
    ])));
    for args in cases {
        let result = fx.commit(&args).await;
        assert!(result.is_err(), "accepted {args}");
        assert_eq!(fx.requests(), Vec::<String>::new(), "{args}");
    }
}

#[tokio::test]
async fn changes_that_do_not_fit_the_parent_create_no_commit() {
    let text =
        |path: &str, content: &str| json!({ "path": path, "kind": "text", "content": content });
    let remove = |path: &str| json!({ "path": path, "kind": "remove" });
    for (changes, message) in [
        (json!([text("README.md", "readme")]), "nothing to commit"),
        (json!([remove("missing")]), "does not exist"),
        (json!([remove("missing/a.txt")]), "does not exist"),
        (json!([text("README.md/a", "x")]), "is not a directory"),
        (json!([text("link/a", "x")]), "is not a directory"),
        (json!([text("vendor/a", "x")]), "is not a directory"),
        (json!([text("src", "x")]), "is a directory"),
        (
            json!([text("new", "x"), text("new/a", "x")]),
            "is a directory",
        ),
        (json!([text("vendor", "x")]), "is a submodule"),
        (json!([text("link", "x")]), "is a symlink"),
    ] {
        let fx = fixture(Fault::None).await;
        let error = fx.commit(&fx.args(changes.clone())).await.unwrap_err();
        assert!(error.contains(message), "{changes}: {error}");
        assert!(fx.posts(&format!("{REPO}/git/commits")).is_empty());
        assert_eq!(fx.head().unwrap(), fx.parent);
    }
    let fx = fixture(Fault::TruncatedTree).await;
    let error = fx.commit(&fx.args(edit())).await.unwrap_err();
    assert!(error.contains("complete tree"), "{error}");
    assert!(!fx.requests().iter().any(|r| r.starts_with("POST")));
}

#[tokio::test]
async fn an_unconfirmed_commit_never_moves_the_branch() {
    for (fault, message) in [
        (Fault::CommitFails, "502"),
        (Fault::Unsigned, "did not verify"),
        (Fault::OtherTree, "differs"),
        (Fault::OtherParent, "differs"),
        (Fault::ExtraParent, "differs"),
        (Fault::OtherMessage, "differs"),
    ] {
        let fx = fixture(fault).await;
        let error = fx.commit(&fx.args(edit())).await.unwrap_err();
        assert!(error.contains(message), "{fault:?}: {error}");
        assert_eq!(
            fx.posts(&format!("{REPO}/git/commits")).len(),
            1,
            "{fault:?}"
        );
        assert!(fx.posts("/graphql").is_empty(), "{fault:?}");
        assert_eq!(fx.head().unwrap(), fx.parent);
    }
}

#[tokio::test]
async fn the_receipt_reports_the_branch_as_read_back() {
    for (fault, status, error) in [
        (Fault::RefResponseLost, "confirmed", None),
        (Fault::RefRejected, "different", Some("ref is protected")),
        (Fault::RefOvertaken, "different", None),
        (Fault::RefDeleted, "absent", None),
        (Fault::RefUnreadable, "unknown", Some("502")),
    ] {
        let fx = fixture(fault).await;
        let receipt = fx.commit(&fx.args(edit())).await.unwrap();
        assert_eq!(receipt["ref_status"], status, "{fault:?}");
        assert_eq!(receipt["verified"], true);
        if fault == Fault::RefUnreadable {
            assert!(receipt.get("branch_head").is_none());
        } else {
            assert_eq!(receipt["branch_head"], json!(fx.head()), "{fault:?}");
        }
        match error {
            Some(text) => assert!(receipt["ref_error"].as_str().unwrap().contains(text)),
            None => assert!(receipt.get("ref_error").is_none(), "{receipt}"),
        }
        assert_eq!(fx.posts("/graphql").len(), 1, "{fault:?} is not retried");
        assert_ne!(receipt["tree_sha"], fx.parent_tree);
    }
}

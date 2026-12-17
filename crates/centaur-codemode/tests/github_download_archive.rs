//! `github.download_archive` through the CLI, against an in-memory HTTPS mock proxy
//! serving `api.github.com` and `codeload.github.com` (with TLS via `--ca-file`).

use std::{
    collections::BTreeMap,
    fs,
    io::{BufRead, BufReader, Read, Write},
    net::{TcpListener, TcpStream},
    path::{Path, PathBuf},
    process::Command,
    sync::{Arc, Mutex},
    thread,
};

use rustls::{
    ServerConfig, ServerConnection,
    pki_types::{CertificateDer, PrivateKeyDer, pem::PemObject},
};
use serde_json::{Value, json};

#[derive(Clone, Debug)]
struct RecordedRequest {
    scheme: String,
    host: String,
    method: String,
    target: String,
    headers: BTreeMap<String, String>,
}

#[derive(Clone, Debug)]
struct MockResponse {
    status: u16,
    reason: &'static str,
    headers: Vec<(String, String)>,
    body: Vec<u8>,
}

impl MockResponse {
    fn ok_bytes(body: Vec<u8>) -> Self {
        Self {
            status: 200,
            reason: "OK",
            headers: vec![("Content-Type".into(), "application/x-gzip".into())],
            body,
        }
    }

    fn redirect(status: u16, location: Option<&str>) -> Self {
        let mut headers = Vec::new();
        if let Some(loc) = location {
            headers.push(("Location".into(), loc.to_owned()));
        }
        Self {
            status,
            reason: "Found",
            headers,
            body: b"redirecting".to_vec(),
        }
    }

    fn error(status: u16, reason: &'static str, body: impl Into<Vec<u8>>) -> Self {
        Self {
            status,
            reason,
            headers: vec![("Content-Type".into(), "application/json".into())],
            body: body.into(),
        }
    }
}

type Handler = Arc<dyn Fn(&RecordedRequest) -> MockResponse + Send + Sync>;

struct Fixture {
    root: tempfile::TempDir,
    connectors: PathBuf,
    files: PathBuf,
    ca_file: PathBuf,
    proxy_url: String,
    seen: Arc<Mutex<Vec<RecordedRequest>>>,
}

fn generate_test_certs(dir: &Path) -> (PathBuf, PathBuf, PathBuf) {
    let ca_key = dir.join("ca.key");
    let ca_cert = dir.join("ca.pem");
    let leaf_key = dir.join("leaf.key");
    let leaf_csr = dir.join("leaf.csr");
    let leaf_cert = dir.join("leaf.pem");
    let ext_file = dir.join("leaf.ext");

    let run = |args: &[&str]| {
        let out = Command::new("openssl")
            .args(args)
            .output()
            .expect("openssl must be available for TLS tests");
        assert!(
            out.status.success(),
            "openssl {args:?} failed: {}",
            String::from_utf8_lossy(&out.stderr)
        );
    };

    run(&[
        "req",
        "-x509",
        "-newkey",
        "ec",
        "-pkeyopt",
        "ec_paramgen_curve:prime256v1",
        "-nodes",
        "-keyout",
        ca_key.to_str().unwrap(),
        "-out",
        ca_cert.to_str().unwrap(),
        "-days",
        "1",
        "-subj",
        "/CN=Centaur Test CA",
        "-addext",
        "basicConstraints=critical,CA:TRUE",
        "-addext",
        "keyUsage=critical,keyCertSign,cRLSign",
    ]);

    run(&[
        "req",
        "-newkey",
        "ec",
        "-pkeyopt",
        "ec_paramgen_curve:prime256v1",
        "-nodes",
        "-keyout",
        leaf_key.to_str().unwrap(),
        "-out",
        leaf_csr.to_str().unwrap(),
        "-subj",
        "/CN=api.github.com",
    ]);

    fs::write(
        &ext_file,
        "basicConstraints=CA:FALSE\n\
         keyUsage=digitalSignature,keyEncipherment\n\
         extendedKeyUsage=serverAuth\n\
         subjectAltName=DNS:api.github.com,DNS:codeload.github.com,DNS:objects.githubusercontent.com,DNS:evil.example.com\n",
    )
    .unwrap();

    run(&[
        "x509",
        "-req",
        "-in",
        leaf_csr.to_str().unwrap(),
        "-CA",
        ca_cert.to_str().unwrap(),
        "-CAkey",
        ca_key.to_str().unwrap(),
        "-CAcreateserial",
        "-out",
        leaf_cert.to_str().unwrap(),
        "-days",
        "1",
        "-extfile",
        ext_file.to_str().unwrap(),
    ]);

    (ca_cert, leaf_cert, leaf_key)
}

fn read_http_head(reader: &mut impl BufRead) -> Option<(String, BTreeMap<String, String>)> {
    let mut request_line = String::new();
    if reader.read_line(&mut request_line).ok()? == 0 {
        return None;
    }
    let request_line = request_line.trim_end_matches(['\r', '\n']).to_owned();
    let mut headers = BTreeMap::new();
    loop {
        let mut line = String::new();
        if reader.read_line(&mut line).ok()? == 0 {
            break;
        }
        let line = line.trim_end_matches(['\r', '\n']);
        if line.is_empty() {
            break;
        }
        if let Some((name, value)) = line.split_once(':') {
            headers.insert(name.trim().to_ascii_lowercase(), value.trim().to_owned());
        }
    }
    Some((request_line, headers))
}

fn write_http_response(stream: &mut impl Write, response: &MockResponse) {
    let mut head = format!(
        "HTTP/1.1 {} {}\r\nContent-Length: {}\r\nConnection: close\r\n",
        response.status,
        response.reason,
        response.body.len()
    );
    for (name, value) in &response.headers {
        head.push_str(&format!("{name}: {value}\r\n"));
    }
    head.push_str("\r\n");
    let _ = stream.write_all(head.as_bytes());
    let _ = stream.write_all(&response.body);
    let _ = stream.flush();
}

fn handle_proxy_connection(
    stream: TcpStream,
    tls_config: Arc<ServerConfig>,
    seen: Arc<Mutex<Vec<RecordedRequest>>>,
    handler: Handler,
) {
    let mut reader = BufReader::new(stream);
    let Some((request_line, proxy_headers)) = read_http_head(&mut reader) else {
        return;
    };
    let mut parts = request_line.split_whitespace();
    let method = parts.next().unwrap_or("").to_owned();
    let target = parts.next().unwrap_or("").to_owned();

    if method == "CONNECT" {
        let host = target.split(':').next().unwrap_or("").to_ascii_lowercase();
        let mut raw_stream = reader.into_inner();
        if raw_stream
            .write_all(b"HTTP/1.1 200 Connection Established\r\n\r\n")
            .is_err()
        {
            return;
        }
        let _ = raw_stream.flush();

        let mut conn = ServerConnection::new(tls_config).unwrap();
        let mut tls_stream = rustls::Stream::new(&mut conn, &mut raw_stream);
        // Read the inner HTTP/1.1 request over TLS.
        let mut buf = Vec::new();
        let mut chunk = [0u8; 4096];
        loop {
            match tls_stream.read(&mut chunk) {
                Ok(0) => return,
                Ok(n) => {
                    buf.extend_from_slice(&chunk[..n]);
                    if buf.windows(4).any(|w| w == b"\r\n\r\n") {
                        break;
                    }
                }
                Err(_) => return,
            }
        }
        let mut inner_reader = BufReader::new(buf.as_slice());
        let Some((inner_line, inner_headers)) = read_http_head(&mut inner_reader) else {
            return;
        };
        let mut inner_parts = inner_line.split_whitespace();
        let inner_method = inner_parts.next().unwrap_or("").to_owned();
        let inner_target = inner_parts.next().unwrap_or("").to_owned();
        let recorded = RecordedRequest {
            scheme: "https".to_owned(),
            host,
            method: inner_method,
            target: inner_target,
            headers: inner_headers,
        };
        let reply = handler(&recorded);
        seen.lock().unwrap().push(recorded);
        write_http_response(&mut tls_stream, &reply);
        return;
    }

    // Plain HTTP proxy request (e.g. if an http:// URL were ever attempted).
    let host = proxy_headers.get("host").cloned().unwrap_or_default();
    let recorded = RecordedRequest {
        scheme: "http".to_owned(),
        host,
        method,
        target,
        headers: proxy_headers,
    };
    let reply = handler(&recorded);
    seen.lock().unwrap().push(recorded);
    let mut raw_stream = reader.into_inner();
    write_http_response(&mut raw_stream, &reply);
}

fn fixture(handler: impl Fn(&RecordedRequest) -> MockResponse + Send + Sync + 'static) -> Fixture {
    let root = tempfile::tempdir().unwrap();
    let connectors = root.path().join("connectors");
    let files = root.path().join("files");
    let certs_dir = root.path().join("certs");
    fs::create_dir_all(&files).unwrap();
    fs::create_dir_all(&certs_dir).unwrap();

    let source = Path::new(env!("CARGO_MANIFEST_DIR")).join("../../connectors");
    for path in [
        "github/connector.toml",
        "github/index.ts",
        "_lib/http.ts",
        "_lib/files.ts",
    ] {
        let target = connectors.join(path);
        fs::create_dir_all(target.parent().unwrap()).unwrap();
        fs::copy(source.join(path), target).unwrap();
    }

    let (ca_file, leaf_cert, leaf_key) = generate_test_certs(&certs_dir);
    let certs: Vec<CertificateDer<'static>> = CertificateDer::pem_file_iter(&leaf_cert)
        .unwrap()
        .map(Result::unwrap)
        .collect();
    let key = PrivateKeyDer::from_pem_file(&leaf_key).unwrap();
    let mut server_config = ServerConfig::builder_with_provider(Arc::new(
        rustls::crypto::aws_lc_rs::default_provider(),
    ))
    .with_safe_default_protocol_versions()
    .unwrap()
    .with_no_client_auth()
    .with_single_cert(certs, key)
    .unwrap();
    server_config.alpn_protocols = vec![b"http/1.1".to_vec()];
    let tls_config = Arc::new(server_config);

    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    let proxy_url = format!("http://{}", listener.local_addr().unwrap());
    let seen = Arc::new(Mutex::new(Vec::new()));
    let seen_bg = seen.clone();
    let handler: Handler = Arc::new(handler);

    thread::spawn(move || {
        for stream in listener.incoming().flatten() {
            let tls_config = tls_config.clone();
            let seen_bg = seen_bg.clone();
            let handler = handler.clone();
            thread::spawn(move || handle_proxy_connection(stream, tls_config, seen_bg, handler));
        }
    });

    Fixture {
        root,
        connectors,
        files,
        ca_file,
        proxy_url,
        seen,
    }
}

impl Fixture {
    async fn call_raw(&self, args: &Value, with_files: bool) -> Value {
        let mut cmd = tokio::process::Command::new(env!("CARGO_BIN_EXE_centaur-codemode"));
        cmd.env_clear()
            .env("HTTPS_PROXY", &self.proxy_url)
            .env("HTTP_PROXY", &self.proxy_url)
            .arg("--connectors")
            .arg(&self.connectors)
            .arg("--ca-file")
            .arg(&self.ca_file);
        if with_files {
            cmd.arg("--files-dir").arg(&self.files);
        }
        let output = cmd
            .args(["exec", "-e"])
            .arg(format!(
                "return await tools.github.download_archive({args})"
            ))
            .output()
            .await
            .unwrap();
        serde_json::from_slice(&output.stdout)
            .unwrap_or_else(|_| panic!("{}", String::from_utf8_lossy(&output.stderr)))
    }

    async fn download(&self, args: &Value) -> Result<Value, String> {
        let body = self.call_raw(args, true).await;
        if body["ok"] == true {
            Ok(body["result"].clone())
        } else {
            Err(body["error"]["message"].as_str().unwrap().to_owned())
        }
    }

    fn seen(&self) -> Vec<RecordedRequest> {
        self.seen.lock().unwrap().clone()
    }
}

#[tokio::test]
async fn downloads_direct_200_tarball_for_default_branch() {
    let tarball = b"\x1f\x8b\x08\x00direct-tarball-payload".to_vec();
    let payload = tarball.clone();
    let fx = fixture(move |req| {
        assert_eq!(req.host, "api.github.com");
        assert_eq!(req.method, "GET");
        assert_eq!(req.target, "/repos/acme/widget/tarball");
        assert_eq!(
            req.headers.get("authorization").map(String::as_str),
            Some("Bearer GITHUB_TOKEN")
        );
        MockResponse::ok_bytes(payload.clone())
    });

    let result = fx
        .download(&json!({ "repo": "acme/widget", "path": "archives/default.tar.gz" }))
        .await
        .unwrap();

    let expected_path = fx
        .files
        .join("archives/default.tar.gz")
        .canonicalize()
        .unwrap();
    assert_eq!(
        result,
        json!({
            "path": expected_path.display().to_string(),
            "bytes": tarball.len(),
            "repo": "acme/widget",
            "ref": "HEAD",
        })
    );
    assert_eq!(fs::read(&expected_path).unwrap(), tarball);
    assert_eq!(fx.seen().len(), 1);
    let _ = &fx.root;
}

#[tokio::test]
async fn follows_codeload_302_without_authorization_and_preserves_branch_slashes() {
    let tarball = b"\x1f\x8b\x08\x00redirected-branch-tarball-bytes".to_vec();
    let payload = tarball.clone();
    let fx = fixture(move |req| match req.host.as_str() {
        "api.github.com" => {
            assert_eq!(req.method, "GET");
            assert_eq!(
                req.headers.get("authorization").map(String::as_str),
                Some("Bearer GITHUB_TOKEN")
            );
            MockResponse::redirect(
                302,
                Some(
                    "https://codeload.github.com/acme/widget/legacy.tar.gz/refs/heads/feat/my-branch?token=SECRET_ARCHIVE_TOKEN",
                ),
            )
        }
        "codeload.github.com" => {
            assert_eq!(req.method, "GET");
            assert_eq!(
                req.target,
                "/acme/widget/legacy.tar.gz/refs/heads/feat/my-branch?token=SECRET_ARCHIVE_TOKEN"
            );
            assert!(
                !req.headers.contains_key("authorization"),
                "Authorization header leaked to codeload.github.com: {:?}",
                req.headers
            );
            MockResponse::ok_bytes(payload.clone())
        }
        other => panic!("unexpected host {other}"),
    });

    let body = fx
        .call_raw(
            &json!({
                "repo": "acme/widget",
                "ref": "feat/my-branch",
                "path": "branch.tar.gz",
            }),
            true,
        )
        .await;
    assert_eq!(body["ok"], true, "{body}");

    let expected_path = fx.files.join("branch.tar.gz").canonicalize().unwrap();
    assert_eq!(
        body["result"],
        json!({
            "path": expected_path.display().to_string(),
            "bytes": tarball.len(),
            "repo": "acme/widget",
            "ref": "feat/my-branch",
        })
    );
    assert_eq!(fs::read(&expected_path).unwrap(), tarball);

    let seen = fx.seen();
    assert_eq!(seen.len(), 2);
    assert_eq!(seen[0].scheme, "https");
    assert_eq!(seen[0].host, "api.github.com");
    assert_eq!(seen[0].target, "/repos/acme/widget/tarball/feat/my-branch");
    assert_eq!(
        seen[0].headers.get("authorization").map(String::as_str),
        Some("Bearer GITHUB_TOKEN")
    );
    assert_eq!(seen[1].scheme, "https");
    assert_eq!(seen[1].host, "codeload.github.com");
    assert!(!seen[1].headers.contains_key("authorization"));

    // Recorded audit URLs must never include the signed query token.
    let serialized = serde_json::to_string(&body).unwrap();
    assert!(
        !serialized.contains("SECRET_ARCHIVE_TOKEN"),
        "signed token leaked into response/audit log: {serialized}"
    );
}

#[tokio::test]
async fn url_encodes_ref_segments_while_preserving_slashes() {
    let tarball = b"encoded-tag-tarball".to_vec();
    let payload = tarball.clone();
    let fx = fixture(move |_req| MockResponse::ok_bytes(payload.clone()));

    let res = fx
        .download(&json!({
            "repo": "acme/widget",
            "ref": "release/v1.0+rc1",
            "path": "tag.tar.gz",
        }))
        .await
        .unwrap();
    assert_eq!(res["ref"], "release/v1.0+rc1");
    assert_eq!(
        fx.seen()[0].target,
        "/repos/acme/widget/tarball/release/v1.0%2Brc1"
    );
}

#[tokio::test]
async fn refuses_invalid_arguments_before_any_request() {
    let fx = fixture(|req| panic!("unexpected request: {req:?}"));

    for repo in [
        "",
        "..",
        "widget",
        "acme/",
        "/widget",
        "acme/widget/x",
        "acme/..",
        "../widget",
        "acme/wid get",
    ] {
        let err = fx
            .download(&json!({ "repo": repo, "path": "out.tar.gz" }))
            .await
            .unwrap_err();
        assert!(err.contains("repo"), "repo={repo:?}: {err}");
    }

    for bad_ref in [
        "",
        "   ",
        "../foo",
        "foo/../bar",
        "./foo",
        "foo/./bar",
        "?x=1",
        "main?x=1",
        "main#frag",
        "/main",
        "main/",
        "a//b",
        "a b",
        "a\nb",
        "a\\b",
    ] {
        let err = fx
            .download(&json!({ "repo": "acme/widget", "ref": bad_ref, "path": "out.tar.gz" }))
            .await
            .unwrap_err();
        assert!(err.contains("ref"), "ref={bad_ref:?}: {err}");
    }

    for bad_path in [
        "",
        "   ",
        "/etc/passwd",
        "../escape.tar.gz",
        "a/../b.tar.gz",
        "./a.tar.gz",
        "a//b.tar.gz",
        "a\\b.tar.gz",
    ] {
        let err = fx
            .download(&json!({ "repo": "acme/widget", "ref": "main", "path": bad_path }))
            .await
            .unwrap_err();
        assert!(err.contains("path"), "path={bad_path:?}: {err}");
    }

    assert!(fx.seen().is_empty());
}

#[tokio::test]
async fn refuses_non_https_and_non_github_redirect_targets() {
    let bad_locations: &[Option<&str>] = &[
        None,
        Some("http://codeload.github.com/acme/widget/tar.gz/main?token=SECRET_LOC_TOKEN"),
        Some("https://evil.example.com/acme/widget/tar.gz/main?token=SECRET_LOC_TOKEN"),
        Some("https://codeload.github.com.evil.example.com/tar.gz?token=SECRET_LOC_TOKEN"),
        Some("https://evilgithub.com/tar.gz?token=SECRET_LOC_TOKEN"),
        Some("https://codeload.github.com@evil.example.com/tar.gz?token=SECRET_LOC_TOKEN"),
        Some("https://codeload.github.com:8443/tar.gz?token=SECRET_LOC_TOKEN"),
        Some("/relative/tarball?token=SECRET_LOC_TOKEN"),
        Some("//codeload.github.com/tar.gz?token=SECRET_LOC_TOKEN"),
        Some("https://codeload.github.com/bad path?token=SECRET_LOC_TOKEN"),
    ];

    for (idx, location) in bad_locations.iter().enumerate() {
        let loc = location.map(str::to_owned);
        let fx = fixture(move |req| {
            assert_eq!(
                req.host, "api.github.com",
                "must not contact disallowed redirect target {req:?}"
            );
            MockResponse::redirect(302, loc.as_deref())
        });

        let err = fx
            .download(&json!({
                "repo": "acme/widget",
                "ref": "main",
                "path": format!("bad-{idx}.tar.gz"),
            }))
            .await
            .unwrap_err();
        assert!(
            !err.contains("SECRET_LOC_TOKEN"),
            "redirect token leaked in error for {location:?}: {err}"
        );
        assert_eq!(fx.seen().len(), 1, "location={location:?}");
        assert!(!fx.files.join(format!("bad-{idx}.tar.gz")).exists());
    }
}

#[tokio::test]
async fn refuses_second_hop_redirect_from_codeload() {
    let fx = fixture(|req| match req.host.as_str() {
        "api.github.com" => MockResponse::redirect(
            302,
            Some("https://codeload.github.com/acme/widget/legacy.tar.gz/main?token=STEP1_SECRET"),
        ),
        "codeload.github.com" => {
            MockResponse::redirect(302, Some("https://evil.example.com/hijack.tar.gz"))
        }
        other => panic!("must not follow second redirect to {other}"),
    });

    let err = fx
        .download(&json!({ "repo": "acme/widget", "ref": "main", "path": "hop2.tar.gz" }))
        .await
        .unwrap_err();
    assert!(err.contains("redirect refused"), "{err}");
    assert!(!err.contains("STEP1_SECRET"), "{err}");
    assert_eq!(fx.seen().len(), 2);
    assert!(!fx.files.join("hop2.tar.gz").exists());
}

#[tokio::test]
async fn handles_http_errors_cleanly_without_leaking_tokens() {
    let fx = fixture(|req| match req.host.as_str() {
        "api.github.com" if req.target.ends_with("/missing") => {
            MockResponse::error(404, "Not Found", r#"{"message":"Not Found"}"#)
        }
        "api.github.com" if req.target.ends_with("/forbidden") => {
            MockResponse::error(403, "Forbidden", r#"{"message":"Resource not accessible"}"#)
        }
        "api.github.com" if req.target.ends_with("/codeload-fail") => MockResponse::redirect(
            302,
            Some(
                "https://codeload.github.com/acme/widget/legacy.tar.gz/main?token=SECRET_CDL_TOKEN",
            ),
        ),
        "codeload.github.com" => MockResponse::error(
            502,
            "Bad Gateway",
            "upstream failed for ?token=SECRET_CDL_TOKEN with Bearer SUPERSECRET",
        ),
        other => panic!("unexpected {other} {}", req.target),
    });

    let err404 = fx
        .download(&json!({ "repo": "acme/widget", "ref": "missing", "path": "e404.tar.gz" }))
        .await
        .unwrap_err();
    assert!(
        err404.contains("404") && err404.contains("Not Found"),
        "{err404}"
    );
    assert!(!fx.files.join("e404.tar.gz").exists());

    let err403 = fx
        .download(&json!({ "repo": "acme/widget", "ref": "forbidden", "path": "e403.tar.gz" }))
        .await
        .unwrap_err();
    assert!(
        err403.contains("403") && err403.contains("Resource not accessible"),
        "{err403}"
    );
    assert!(!fx.files.join("e403.tar.gz").exists());

    let err502 = fx
        .download(&json!({ "repo": "acme/widget", "ref": "codeload-fail", "path": "e502.tar.gz" }))
        .await
        .unwrap_err();
    assert!(err502.contains("502"), "{err502}");
    assert!(!err502.contains("SECRET_CDL_TOKEN"), "{err502}");
    assert!(!err502.contains("SUPERSECRET"), "{err502}");
    assert!(!fx.files.join("e502.tar.gz").exists());
}

#[tokio::test]
async fn requires_files_capability() {
    let fx = fixture(|req| panic!("unexpected request without files capability: {req:?}"));
    let body = fx
        .call_raw(
            &json!({ "repo": "acme/widget", "ref": "main", "path": "out.tar.gz" }),
            false,
        )
        .await;
    assert_eq!(body["ok"], false, "{body}");
    let msg = body["error"]["message"].as_str().unwrap();
    assert!(msg.contains("files capability"), "{msg}");
    assert!(fx.seen().is_empty());
}

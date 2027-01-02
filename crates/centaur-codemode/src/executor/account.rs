//! Execute a previously claimed instruction. This endpoint has no tools,
//! cell, redirects, credential selector, client-provided URLs or retries.
use super::{AppState, busy, refused};
use crate::engine::{MAX_RESULT_BYTES, body_within};
use axum::{
    Json,
    extract::{Request, State},
    http::{StatusCode, header::AUTHORIZATION},
    response::{IntoResponse, Response},
};
use base64::{
    Engine as _,
    engine::general_purpose::{URL_SAFE, URL_SAFE_NO_PAD},
};
use centaur_codemode_protocol::{
    account::{Operation, receipt},
    token::{ApprovedCall, ReadPass, bearer},
};
use centaur_session_core::{AppChat, ThreadKey};
use reqwest::{Client, RequestBuilder};
use serde_json::{Value, json};
use sha2::{Digest, Sha256};
use std::time::{SystemTime, UNIX_EPOCH};

/// Whether this is a chat in an API client's own app that only its owner opens.
fn personal(thread: &str) -> bool {
    ThreadKey::parse(thread).is_ok_and(|key| key.app_chat() == Some(AppChat::Personal))
}

fn authorized(claims: &ApprovedCall, raw: &str) -> Option<Operation> {
    let mut digest = Sha256::new();
    digest.update(claims.id().as_bytes());
    digest.update(raw.as_bytes());
    if hex::encode(digest.finalize()) != claims.payload_hash {
        return None;
    }
    // An approval alone never brings private content into another chat.
    Operation::resolve(raw, &claims.binding)
        .filter(|op| !op.reads_slack() && (!op.reads() || personal(&claims.thread_key)))
}

/// The verifier only accepts passes for personal chats. A pass cannot authorize a write.
fn readable(pass: &ReadPass, raw: &str) -> Option<Operation> {
    Operation::resolve(raw, &pass.binding).filter(Operation::reads_slack)
}

pub(super) async fn execute(State(state): State<AppState>, request: Request) -> Response {
    let Some(raw) = request
        .headers()
        .get(AUTHORIZATION)
        .and_then(|v| v.to_str().ok())
        .and_then(bearer)
    else {
        return refused("missing approval");
    };
    let approval = state.verifier.verify_approval(raw).ok();
    let pass = state.verifier.verify_read_pass(raw).ok();
    if approval.is_none() && pass.is_none() {
        return refused("invalid approval");
    }
    let Ok(mut auth) = reqwest::header::HeaderValue::from_str(&format!("Bearer {raw}")) else {
        return refused("invalid approval");
    };
    auth.set_sensitive(true);
    let Ok(_permit) = state.permits.clone().try_acquire_owned() else {
        return busy();
    };
    let Ok(bytes) = axum::body::to_bytes(request.into_body(), MAX_RESULT_BYTES).await else {
        return StatusCode::BAD_REQUEST.into_response();
    };
    // Reject malformed bodies without reflecting any private text in errors.
    let Some(operation) = serde_json::from_slice::<String>(&bytes)
        .ok()
        .and_then(|raw| match (&approval, &pass) {
            (Some(claims), _) => authorized(claims, &raw),
            (_, Some(pass)) => readable(pass, &raw),
            _ => None,
        })
    else {
        return StatusCode::FORBIDDEN.into_response();
    };
    let Ok(client) = state.engine.approved_client(&state.proxy_url, auth) else {
        return StatusCode::SERVICE_UNAVAILABLE.into_response();
    };
    let thread = approval
        .map(|claims| claims.thread_key)
        .or(pass.map(|pass| pass.thread_key));
    let result = invoke(&client, operation.value()).await;
    match thread
        .zip(result)
        .and_then(|(thread, result)| reply(&thread, result))
    {
        Some(result) => Json(result).into_response(),
        None => StatusCode::BAD_GATEWAY.into_response(),
    }
}

/// A personal chat gets the whole result. Every other chat gets a receipt.
fn reply(thread: &str, result: Value) -> Option<Value> {
    if personal(thread) {
        Some(result)
    } else {
        receipt(&result)
    }
}

async fn read(request: RequestBuilder) -> Option<Value> {
    read_response(request.send().await.ok()?).await
}

async fn read_response(mut response: reqwest::Response) -> Option<Value> {
    if !response.status().is_success() {
        return None;
    }
    let body = body_within(&mut response, MAX_RESULT_BYTES).await.ok()??;
    serde_json::from_slice(&body).ok()
}

// Slack Connect can use modern C identifiers or legacy private G
// identifiers. Only the provider's flags establish the actual audience.
fn eligible_channel(c: &Value) -> bool {
    let Some(id) = c["id"].as_str() else {
        return false;
    };
    let (Some(private), Some(external)) = (c["is_private"].as_bool(), c["is_ext_shared"].as_bool())
    else {
        return false;
    };
    let channel = id.starts_with('C') && c["is_channel"] == true && c["is_group"] == false;
    let legacy =
        id.starts_with('G') && private && c["is_group"] == true && c["is_channel"] == false;
    (channel || legacy)
        && c["is_member"] == true
        && c["is_im"] == false
        && c["is_mpim"] == false
        && c["is_pending_ext_shared"] != true
        && c["is_shared"] == external
        && (external || !private)
        && (external || c["is_org_shared"] != true)
        && c["name"].as_str().is_some_and(|name| !name.is_empty())
}

fn channel_summary(c: &Value) -> Value {
    json!({"id":c["id"],"name":c["name"],"external":c["is_ext_shared"],"private":c["is_private"]})
}

fn draft_summary(v: &Value, include_text: bool) -> Option<Value> {
    let mut result = json!({"draft_id":v["id"].as_str()?});
    if !include_text {
        return Some(result);
    }
    let mail = &v["message"]["payload"];
    let mut body = Vec::new();
    let mut parts = vec![mail];
    while let Some(part) = parts.pop() {
        if part["filename"].as_str().is_some_and(|f| !f.is_empty())
            || part["body"]["attachmentId"].is_string()
        {
            continue;
        }
        if part["mimeType"] == "text/plain" {
            let data = part["body"]["data"].as_str()?;
            let bytes = URL_SAFE_NO_PAD
                .decode(data)
                .or_else(|_| URL_SAFE.decode(data))
                .ok()?;
            body.push(String::from_utf8(bytes).ok()?);
        } else if part["mimeType"]
            .as_str()
            .is_some_and(|m| m.starts_with("multipart/"))
            && let Some(nested) = part["parts"].as_array()
        {
            parts.extend(nested.iter().rev());
        }
    }
    let headers = mail["headers"]
        .as_array()?
        .iter()
        .filter_map(|h| {
            let name = h["name"].as_str()?.to_ascii_lowercase();
            matches!(name.as_str(), "subject" | "to" | "cc" | "bcc" | "from")
                .then(|| json!({"name":name,"value":h["value"]}))
        })
        .collect::<Vec<_>>();
    result["headers"] = json!(headers);
    result["plain_text"] = if body.is_empty() {
        Value::Null
    } else {
        Value::String(body.join("\n"))
    };
    Some(result)
}

// Only the server-reconstructed, approved query reaches the provider.
fn slack_url(op: &Value, api: &str) -> Option<reqwest::Url> {
    let path = op["url"].as_str()?.strip_prefix("https://slack.com/api/")?;
    let mut url = reqwest::Url::parse(&format!("{api}{path}")).ok()?;
    for (name, value) in op["query"].as_object()? {
        url.query_pairs_mut().append_pair(name, value.as_str()?);
    }
    Some(url)
}

async fn invoke(client: &Client, op: &Value) -> Option<Value> {
    let url = op["url"].as_str()?;
    if op["display"]["service"] == "Gmail" {
        let method = reqwest::Method::from_bytes(op["method"].as_str()?.as_bytes()).ok()?;
        let reading = method == reqwest::Method::GET;
        let request = client.request(method, url);
        let result = read(if reading {
            request
        } else {
            request.json(&op["payload"])
        })
        .await?;
        if url.ends_with("/send") {
            return Some(json!({"sent":true,"message_id":result["id"].as_str()?}));
        }
        return draft_summary(&result, reading);
    }
    slack_call(client, op, "https://slack.com/api/").await
}

/// Find the named channel with the owner's own access. An error is the reason
/// that nothing was posted or read.
async fn destination(client: &Client, op: &Value, api: &str) -> Result<Value, &'static str> {
    const UNAVAILABLE: &str = "unavailable";
    let named = |c: &Value| c["name"] == op["channel_name"];
    let allowed = |c: &Value| eligible_channel(c) && c["is_archived"] == false;
    let channel = if let Some(id) = op["payload"]["channel"].as_str() {
        let url = format!("{api}conversations.info?channel={id}");
        let mut info = read(client.get(url)).await.ok_or(UNAVAILABLE)?;
        let missing = info["error"] == "channel_not_found";
        if info["ok"] != true && !missing {
            return Err(UNAVAILABLE);
        }
        let channel = info["channel"].take();
        if missing || channel["id"] != id || !named(&channel) {
            return Err("not_found");
        }
        if !allowed(&channel) {
            return Err("not_allowed");
        }
        channel
    } else {
        // Slack accepts a limit below 1000. Read every page, because a second
        // channel with this name makes the named one unclear.
        let mut list = json!({"url":"https://slack.com/api/conversations.list","query":{
            "types":"public_channel,private_channel","exclude_archived":"true","limit":"999"}});
        let mut found = None;
        let mut absent = "not_found";
        loop {
            let url = slack_url(&list, api).ok_or(UNAVAILABLE)?;
            let page = read(client.get(url)).await.ok_or(UNAVAILABLE)?;
            let rows = page["channels"].as_array().filter(|_| page["ok"] == true);
            for c in rows.ok_or(UNAVAILABLE)? {
                if named(c) && !allowed(c) {
                    absent = "not_allowed";
                } else if named(c) && found.replace(c.clone()).is_some() {
                    return Err("ambiguous");
                }
            }
            match page["response_metadata"]["next_cursor"].as_str() {
                Some(next) if !next.is_empty() => list["query"]["cursor"] = json!(next),
                _ => break found.ok_or(absent)?,
            }
        }
    };
    Ok(channel)
}

/// Post the approved message once. `None` means that it may have been sent.
async fn slack_send(client: &Client, op: &Value, api: &str) -> Option<Value> {
    let channel = match destination(client, op, api).await {
        Ok(channel) if channel["is_ext_shared"] == true && op["external"] != true => {
            Err("external")
        }
        found => found.map(|channel| channel["id"].clone()),
    };
    let channel = match channel {
        Ok(id) => id,
        Err(reason) => return Some(json!({"sent":false,"reason":reason})),
    };
    let mut payload = op["payload"].clone();
    payload["channel"] = channel.clone();
    let post = client.post(format!("{api}chat.postMessage"));
    let response = post.json(&payload).send().await.ok()?;
    // Slack refuses a rate limited post before it handles it.
    if response.status() == StatusCode::TOO_MANY_REQUESTS {
        return Some(json!({"sent":false,"reason":"unavailable"}));
    }
    let sent = read_response(response).await?;
    // With these errors Slack posted nothing. Any other failure stays uncertain.
    let refused = match sent["error"].as_str().filter(|_| sent["ok"] == false) {
        Some("channel_not_found") => Some("not_found"),
        Some("not_in_channel" | "is_archived" | "restricted_action") => Some("not_allowed"),
        Some("msg_too_long") => Some("too_long"),
        Some("ratelimited") => Some("unavailable"),
        _ => None,
    };
    if let Some(reason) = refused {
        return Some(json!({"sent":false,"reason":reason}));
    }
    if sent["ok"] != true
        || sent["channel"] != channel
        || sent["message"]["user"] != op["account"]["user"]
    {
        return None;
    }
    Some(json!({"sent":true,"ts":sent["ts"].as_str()?}))
}

/// The model gets a longer tool result with its middle cut out, so a read stops here.
const HISTORY_BYTES: usize = 44 * 1024;

/// Read the last hours of the named channel, newest first. `complete` is false
/// if a later page failed or the text is long. The next read then starts `before`.
async fn slack_history(client: &Client, op: &Value, api: &str) -> Value {
    let refused = |reason: &str| json!({"read":false,"reason":reason});
    let channel = match destination(client, op, api).await {
        Ok(channel) => channel,
        Err(reason) => return refused(reason),
    };
    // Time passes between reads, so a later one starts a little earlier.
    let hours = op["hours"].as_u64().unwrap_or_default() + u64::from(op["before"].is_string());
    let Ok(now) = SystemTime::now().duration_since(UNIX_EPOCH) else {
        return refused("unavailable");
    };
    let now = now.as_secs();
    let oldest = now.saturating_sub(hours * 3600);
    // Without `latest`, Slack starts at the oldest message instead of the newest.
    let mut page = json!({"url":op["url"],"query":{"channel":channel["id"],
        "oldest":oldest.to_string(),"latest":op["before"].as_str().map_or_else(|| now.to_string(), str::to_owned),"limit":"999"}});
    let (mut messages, mut size, mut complete) = (Vec::new(), 0, false);
    'pages: loop {
        let history = match slack_url(&page, api) {
            Some(url) => read(client.get(url)).await,
            None => None,
        };
        let Some((history, rows)) = history
            .as_ref()
            .filter(|h| h["ok"] == true)
            .and_then(|h| Some((h, h["messages"].as_array()?)))
        else {
            if messages.is_empty() {
                return refused("unavailable");
            }
            break;
        };
        for m in rows {
            let row =
                json!({"user":m["user"].as_str(),"text":m["text"].as_str(),"ts":m["ts"].as_str()});
            size += row.to_string().len() + 1;
            if size > HISTORY_BYTES && !messages.is_empty() {
                break 'pages;
            }
            messages.push(row);
        }
        match history["response_metadata"]["next_cursor"].as_str() {
            Some(next) if !next.is_empty() => page["query"]["cursor"] = json!(next),
            _ => {
                complete = history["has_more"] != true;
                break;
            }
        }
    }
    let before = messages
        .last()
        .filter(|_| !complete)
        .map(|m: &Value| m["ts"].clone());
    json!({"read":true,"channel":channel_summary(&channel),"messages":messages,"complete":complete,"before":before})
}

async fn slack_call(client: &Client, op: &Value, api: &str) -> Option<Value> {
    if op["method"] == "POST" {
        slack_send(client, op, api).await
    } else {
        Some(slack_history(client, op, api).await)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn channel(external: bool) -> Value {
        json!({"name":"release","id":"C123","is_member":true,"is_channel":true,"is_mpim":false,"is_im":false,"is_group":false,
         "is_private":false,"is_shared":external,"is_ext_shared":external,
         "is_archived":false,"is_pending_ext_shared":false,"is_org_shared":false})
    }

    #[test]
    fn only_joined_public_or_verified_connect_channels() {
        for external in [true, false] {
            let c = channel(external);
            assert!(eligible_channel(&c));
            let mut private = c.clone();
            private["is_private"] = json!(true);
            assert_eq!(eligible_channel(&private), external);
            private["is_channel"] = json!(false);
            private["is_group"] = json!(true);
            private["id"] = json!("G123");
            assert_eq!(eligible_channel(&private), external);
            private["is_mpim"] = json!(true);
            assert!(!eligible_channel(&private));
            for flag in ["is_im", "is_mpim", "is_group", "is_pending_ext_shared"] {
                let mut wrong = c.clone();
                wrong[flag] = json!(true);
                assert!(!eligible_channel(&wrong), "{flag}");
            }
            for flag in [
                "is_channel",
                "is_group",
                "is_im",
                "is_mpim",
                "is_member",
                "is_private",
                "is_shared",
                "is_ext_shared",
                "id",
                "name",
            ] {
                let mut partial = c.clone();
                partial.as_object_mut().unwrap().remove(flag);
                assert!(!eligible_channel(&partial), "{flag}");
            }
            let mut member = c.clone();
            member["is_member"] = json!(false);
            assert!(!eligible_channel(&member));
            let mut changed = c;
            changed["is_shared"] = json!(!external);
            assert!(!eligible_channel(&changed));
        }
    }

    fn send(channel: Option<&str>, external: bool) -> Operation {
        let action = json!({"action":"slack_send","channel":channel,"channel_name":"release",
            "external":external,"text":"Hello <everyone>"});
        Operation::slack("T1", "U1", serde_json::from_value(action).unwrap()).unwrap()
    }

    /// Answer one send from fake channels, and return its result with every
    /// lookup and post it made. `pages` are the pages of the channel list.
    async fn deliver(
        op: &Operation,
        info: Value,
        pages: Vec<Value>,
        posted: (StatusCode, Value),
    ) -> (Option<Value>, Vec<String>, Vec<Value>) {
        use axum::{
            Router,
            routing::{get, post},
        };
        use std::sync::{Arc, Mutex};
        let lookups = Arc::new(Mutex::new(Vec::new()));
        let posts = Arc::new(Mutex::new(Vec::new()));
        let (seen, listed, received) = (lookups.clone(), lookups.clone(), posts.clone());
        let app = Router::new()
            .route(
                "/conversations.info",
                get(move |uri: axum::http::Uri| async move {
                    seen.lock().unwrap().push(uri.to_string());
                    Json(info)
                }),
            )
            .route(
                "/conversations.list",
                get(move |uri: axum::http::Uri| async move {
                    let mut listed = listed.lock().unwrap();
                    listed.push(uri.to_string());
                    Json(pages[listed.len() - 1].clone())
                }),
            )
            .route(
                "/chat.postMessage",
                post(move |Json(body): Json<Value>| async move {
                    received.lock().unwrap().push(body);
                    (posted.0, Json(posted.1))
                }),
            );
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let local = format!("http://{}/", listener.local_addr().unwrap());
        let task = tokio::spawn(async move { axum::serve(listener, app).await.unwrap() });
        let client = Client::builder().no_proxy().build().unwrap();
        let result = slack_call(&client, op.value(), &local).await;
        task.abort();
        let (lookups, posts) = (lookups.lock().unwrap(), posts.lock().unwrap());
        (result, lookups.clone(), posts.clone())
    }

    fn receipt() -> (StatusCode, Value) {
        let body = json!({"ok":true,"channel":"C123","ts":"123.456","message":{"user":"U1","text":"not returned"}});
        (StatusCode::OK, body)
    }

    fn refusal(reason: &str) -> Option<Value> {
        Some(json!({"sent":false,"reason":reason}))
    }

    #[tokio::test]
    async fn a_known_channel_is_checked_before_one_post() {
        let page = |c: Value| json!({"ok":true,"channel":c});
        for (field, value, reason) in [
            ("is_member", json!(true), None),
            ("private_connect", json!(true), None),
            ("name", json!("changed"), Some("not_found")),
            ("id", json!("C456"), Some("not_found")),
            ("is_private", json!(true), Some("not_allowed")),
            ("is_archived", json!(true), Some("not_allowed")),
            ("is_member", json!(false), Some("not_allowed")),
            ("is_pending_ext_shared", json!(true), Some("not_allowed")),
        ] {
            let mut current = channel(field == "private_connect");
            if field == "private_connect" {
                current["is_private"] = json!(true);
            } else {
                current[field] = value;
            }
            let op = send(Some("C123"), field == "private_connect");
            let (result, lookups, posts) = deliver(&op, page(current), vec![], receipt()).await;
            assert_eq!(lookups, ["/conversations.info?channel=C123"]);
            if let Some(reason) = reason {
                assert_eq!(result, refusal(reason), "{field}");
                assert!(posts.is_empty(), "{field}");
            } else {
                assert_eq!(result, Some(json!({"sent":true,"ts":"123.456"})));
                assert_eq!(posts, [op.value()["payload"].clone()]);
            }
        }
        for (info, reason) in [
            (page(channel(true)), "external"),
            (json!({"ok":false,"error":"channel_not_found"}), "not_found"),
            (json!({"ok":false,"error":"ratelimited"}), "unavailable"),
        ] {
            let (result, _, posts) =
                deliver(&send(Some("C123"), false), info, vec![], receipt()).await;
            assert_eq!(result, refusal(reason));
            assert!(posts.is_empty(), "{reason}");
        }
    }

    #[tokio::test]
    async fn a_name_finds_exactly_one_channel_across_every_page() {
        let named = |id: &str, name: &str, external: bool| {
            let mut c = channel(external);
            c["id"] = json!(id);
            c["name"] = json!(name);
            c
        };
        let page = |channels: Vec<Value>, next: &str| json!({"ok":true,"channels":channels,"response_metadata":{"next_cursor":next}});
        let other = || named("C1", "release-notes", false);
        let release = || named("C123", "release", false);
        let mut unjoined = named("C2", "release", false);
        unjoined["is_member"] = json!(false);
        let first = "/conversations.list?exclude_archived=true&limit=999&types=public_channel%2Cprivate_channel";
        for (pages, external, reason) in [
            (vec![page(vec![other(), release()], "")], false, None),
            (
                vec![
                    page(vec![other(), unjoined.clone()], "a+/="),
                    page(vec![release()], ""),
                ],
                false,
                None,
            ),
            (
                vec![page(vec![named("C123", "release", true)], "")],
                true,
                None,
            ),
            (
                vec![page(vec![other(), unjoined], "")],
                false,
                Some("not_allowed"),
            ),
            (vec![page(vec![other()], "")], false, Some("not_found")),
            (
                vec![
                    page(vec![release()], "next"),
                    page(vec![named("C9", "release", true)], ""),
                ],
                true,
                Some("ambiguous"),
            ),
            (
                vec![page(vec![named("C123", "release", true)], "")],
                false,
                Some("external"),
            ),
            (
                vec![
                    page(vec![release()], "next"),
                    json!({"ok":false,"error":"ratelimited"}),
                ],
                false,
                Some("unavailable"),
            ),
        ] {
            let count = pages.len();
            let op = send(None, external);
            let (result, lookups, posts) = deliver(&op, Value::Null, pages, receipt()).await;
            assert_eq!(lookups.len(), count);
            assert_eq!(lookups[0], first);
            if let Some(reason) = reason {
                assert_eq!(result, refusal(reason));
                assert!(posts.is_empty(), "{reason}");
            } else {
                assert_eq!(result, Some(json!({"sent":true,"ts":"123.456"})));
                let mut payload = op.value()["payload"].clone();
                payload["channel"] = json!("C123");
                assert_eq!(posts, [payload]);
            }
        }
    }

    #[tokio::test]
    async fn a_failure_after_the_post_starts_is_uncertain_and_never_repeated() {
        let info = json!({"ok":true,"channel":channel(false)});
        let mut other_user = receipt();
        other_user.1["message"]["user"] = json!("U2");
        for posted in [
            (StatusCode::BAD_GATEWAY, json!({})),
            (StatusCode::OK, json!({"ok":false,"error":"internal_error"})),
            other_user,
        ] {
            let op = send(Some("C123"), false);
            let (result, _, posts) = deliver(&op, info.clone(), vec![], posted).await;
            assert!(result.is_none());
            assert_eq!(posts.len(), 1);
        }
    }

    #[tokio::test]
    async fn a_definite_slack_refusal_of_the_post_is_not_uncertain() {
        let info = json!({"ok":true,"channel":channel(false)});
        for (error, reason) in [
            ("channel_not_found", "not_found"),
            ("not_in_channel", "not_allowed"),
            ("is_archived", "not_allowed"),
            ("restricted_action", "not_allowed"),
            ("msg_too_long", "too_long"),
            ("ratelimited", "unavailable"),
        ] {
            let posted = (StatusCode::OK, json!({"ok":false,"error":error}));
            let op = send(Some("C123"), false);
            let (result, _, posts) = deliver(&op, info.clone(), vec![], posted).await;
            assert_eq!(result, refusal(reason), "{error}");
            assert_eq!(posts.len(), 1);
        }
        let limited = (StatusCode::TOO_MANY_REQUESTS, json!({}));
        let op = send(Some("C123"), false);
        let (result, _, posts) = deliver(&op, info, vec![], limited).await;
        assert_eq!(result, refusal("unavailable"));
        assert_eq!(posts.len(), 1);
    }

    /// One chat of each kind. Only the first is personal.
    const CHATS: [&str; 6] = [
        "api:acl_test:p:mine",
        "api:acl_test:s:room",
        "api:acl_test:case:case1:inq_1",
        "slack:T1:C1:1.1",
        "slack:T1:D1:1.1",
        "unknown",
    ];

    #[tokio::test]
    async fn only_a_personal_chat_learns_why_a_channel_is_unavailable() {
        let mut private = channel(false);
        private["is_private"] = json!(true);
        let mut second = channel(false);
        second["id"] = json!("C9");
        for (channels, reason) in [
            (vec![], "not_found"),
            (vec![private], "not_allowed"),
            (vec![channel(false), second], "ambiguous"),
        ] {
            let page = json!({"ok":true,"channels":channels});
            let op = send(None, false);
            let (result, _, posts) = deliver(&op, Value::Null, vec![page], receipt()).await;
            assert!(posts.is_empty(), "{reason}");
            for chat in CHATS {
                let told = if chat == CHATS[0] {
                    reason
                } else {
                    "channel_unavailable"
                };
                let result = result.clone().and_then(|result| reply(chat, result));
                assert_eq!(result, refusal(told), "{chat}");
            }
        }
    }

    /// Answer one Gmail call from a fake mailbox, and return its result with
    /// every request it made.
    async fn gmail(
        action: &Value,
        status: StatusCode,
        answer: &Value,
    ) -> (Option<Value>, Vec<String>) {
        use std::sync::{Arc, Mutex};
        let calls = Arc::new(Mutex::new(Vec::new()));
        let (seen, answer) = (calls.clone(), answer.clone());
        let app = axum::Router::new().fallback(move |request: Request| async move {
            let call = format!("{} {}", request.method(), request.uri().path());
            seen.lock().unwrap().push(call);
            (status, Json(answer))
        });
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let local = format!("http://{}", listener.local_addr().unwrap());
        let task = tokio::spawn(async move { axum::serve(listener, app).await.unwrap() });
        let action = serde_json::from_value(action.clone()).unwrap();
        let op = Operation::gmail("me@example.org", action).unwrap();
        let mut op = op.value().clone();
        let url = op["url"].as_str().unwrap();
        let url = url.replace("https://gmail.mtls.googleapis.com", &local);
        op["url"] = json!(url);
        let client = Client::builder().no_proxy().build().unwrap();
        let result = invoke(&client, &op).await;
        task.abort();
        let calls = calls.lock().unwrap().clone();
        (result, calls)
    }

    #[tokio::test]
    async fn only_a_personal_chat_gets_private_text_from_gmail() {
        let saved = json!({"id":"r-1","snippet":"private text","message":{"payload":{
            "headers":[{"name":"Bcc","value":"hidden@example.org"}],
            "mimeType":"text/plain","body":{"data":URL_SAFE_NO_PAD.encode("private text")}}}});
        let failed = json!({"error":{"message":"private text"}});
        let draft = json!({"draft_id":"r-1"});
        let sent = json!({"sent":true,"message_id":"r-1"});
        let whole = json!({"draft_id":"r-1","plain_text":"private text",
            "headers":[{"name":"bcc","value":"hidden@example.org"}]});
        let new = json!({"to":"to@example.org","subject":"Hello","body":"Hello"});
        for (action, id, call, personal, others) in [
            ("read_draft", true, "GET drafts/one", &whole, &draft),
            ("create_draft", false, "POST drafts", &draft, &draft),
            ("replace_draft", true, "PUT drafts/one", &draft, &draft),
            ("send_email", false, "POST messages/send", &sent, &sent),
            ("send_email", true, "POST drafts/send", &sent, &sent),
        ] {
            let mut input = if action == "read_draft" {
                json!({})
            } else {
                new.clone()
            };
            input["action"] = json!(action);
            if id {
                input["draft_id"] = json!("one");
            }
            for (status, answer) in [
                (StatusCode::OK, &saved),
                (StatusCode::OK, &failed),
                (StatusCode::FORBIDDEN, &failed),
            ] {
                let (result, calls) = gmail(&input, status, answer).await;
                // A write never reads the draft first.
                assert_eq!(calls, [call.replace(' ', " /gmail/v1/users/me/")]);
                for chat in CHATS {
                    let shown = if chat == CHATS[0] { personal } else { others };
                    let expected = (*answer == saved).then(|| shown.clone());
                    let result = result.clone().and_then(|result| reply(chat, result));
                    assert_eq!(result, expected, "{action} in {chat}");
                }
            }
        }
    }

    #[test]
    fn an_approval_covers_only_its_own_channel() {
        let grant = json!({"app":"slack","binding":"bound","team":"T1","member":"U1","send":true});
        let raw = |channel: &str| {
            let action = json!({"action":"slack_send","channel":channel,"channel_name":"release","text":"Hello"});
            let action = serde_json::from_value(action).unwrap();
            Operation::propose(&grant, action)
                .unwrap()
                .value()
                .to_string()
        };
        let mut claims = ApprovedCall {
            iss: String::new(),
            aud: String::new(),
            sub: "approval:one".into(),
            thread_key: String::new(),
            owner: String::new(),
            binding: "bound".into(),
            payload_hash: String::new(),
            iat: 0,
            exp: 0,
        };
        claims.payload_hash = hex::encode(Sha256::digest(format!("one{}", raw("C123"))));
        assert!(authorized(&claims, &raw("C123")).is_some());
        assert!(authorized(&claims, &raw("C456")).is_none());
    }

    #[test]
    fn draft_reads_exclude_attachments_and_transport_headers() {
        let plain =
            |s: &str| json!({"mimeType":"text/plain","body":{"data":URL_SAFE_NO_PAD.encode(s)}});
        let mut attachment = plain("attachment content");
        attachment["filename"] = json!("hidden.txt");
        let draft = json!({"id":"draft-one","message":{"payload":{
            "headers":[{"name":"Subject","value":"Proposal"},{"name":"Received","value":"secret"}],
            "mimeType":"multipart/mixed","parts":[plain("First"), attachment, {"mimeType":"multipart/alternative",
            "parts":[plain("Second"),{"mimeType":"text/html","body":{"data":"hidden"}}]}]
        }}});
        assert_eq!(
            draft_summary(&draft, true).unwrap(),
            json!({"draft_id":"draft-one","plain_text":"First\nSecond",
            "headers":[{"name":"subject","value":"Proposal"}]})
        );
        assert_eq!(
            draft_summary(&draft, false).unwrap(),
            json!({"draft_id":"draft-one"})
        );
    }

    /// Answer one read from fake channels and history pages, and return its
    /// result with the queries it made for the history.
    async fn read_history(hours: u32, listed: Value, pages: Vec<Value>) -> (Value, Vec<String>) {
        read_history_before(None, hours, listed, pages).await
    }

    async fn read_history_before(
        before: Option<&str>,
        hours: u32,
        listed: Value,
        pages: Vec<Value>,
    ) -> (Value, Vec<String>) {
        use axum::{Router, routing::get};
        use std::sync::{Arc, Mutex};
        let action = json!({"action":"slack_history","channel_name":"release","question":"What is new?","hours":hours,"before":before});
        let op = Operation::slack("T1", "U1", serde_json::from_value(action).unwrap()).unwrap();
        let queries = Arc::new(Mutex::new(Vec::new()));
        let seen = queries.clone();
        let app = Router::new()
            .route(
                "/conversations.list",
                get(move || async move { Json(json!({"ok":true,"channels":[listed]})) }),
            )
            .route(
                "/conversations.history",
                get(move |uri: axum::http::Uri| async move {
                    let mut seen = seen.lock().unwrap();
                    seen.push(uri.query().unwrap().to_owned());
                    Json(pages[seen.len() - 1].clone())
                }),
            );
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let local = format!("http://{}/", listener.local_addr().unwrap());
        let task = tokio::spawn(async move { axum::serve(listener, app).await.unwrap() });
        let client = Client::builder().no_proxy().build().unwrap();
        let result = slack_call(&client, op.value(), &local).await.unwrap();
        task.abort();
        let queries = queries.lock().unwrap().clone();
        (result, queries)
    }

    #[tokio::test]
    async fn history_reads_every_page_of_the_named_channel_in_its_time_range() {
        let message =
            |text: &str| json!({"user":"U1","text":text,"ts":"123.456","file":"excluded"});
        let page = |text: &str, next: &str| json!({"ok":true,"messages":[message(text)],"response_metadata":{"next_cursor":next}});
        let failed = json!({"ok":false,"error":"ratelimited"});
        let mut connect = channel(true);
        connect["is_private"] = json!(true);
        for (pages, texts, complete) in [
            (vec![page("new", "")], vec!["new"], true),
            (
                vec![page("new", "a+/="), page("old", "")],
                vec!["new", "old"],
                true,
            ),
            (
                vec![page("new", "next"), failed.clone()],
                vec!["new"],
                false,
            ),
        ] {
            let count = pages.len();
            let (result, queries) = read_history(2, connect.clone(), pages).await;
            let messages = texts
                .iter()
                .map(|text| json!({"user":"U1","text":text,"ts":"123.456"}))
                .collect::<Vec<_>>();
            assert_eq!(
                result,
                json!({"read":true,"channel":{"id":"C123","name":"release","external":true,"private":true},
                    "messages":messages,"complete":complete,
                    "before":if complete { Value::Null } else { json!("123.456") }})
            );
            assert_eq!(queries.len(), count);
            let query = |i: usize| {
                reqwest::Url::parse(&format!("http://local/?{}", queries[i]))
                    .unwrap()
                    .query_pairs()
                    .into_owned()
                    .collect::<std::collections::HashMap<_, _>>()
            };
            let first = query(0);
            assert_eq!(first["channel"], "C123");
            let time = |key: &str| first[key].parse::<u64>().unwrap();
            assert_eq!(time("latest") - time("oldest"), 2 * 3600);
            if count == 2 {
                assert!(["a+/=", "next"].contains(&query(1)["cursor"].as_str()));
            }
        }
        let (result, _) = read_history(u32::MAX, channel(false), vec![failed]).await;
        assert_eq!(result, json!({"read":false,"reason":"unavailable"}));
    }

    #[tokio::test]
    async fn a_long_history_stops_whole_and_says_where_to_continue() {
        let ts = |i: usize| format!("{}.000100", 1_767_200_000 - i);
        let sent = (0..700)
            .map(|i| json!({"user":"U012345678","text":format!("m{i} {}", "word ".repeat(30)),"ts":ts(i)}))
            .collect::<Vec<_>>();
        // Read until nothing is missing. Slack's `latest` leaves out its own message.
        let (mut next, mut read, mut reads) = (None::<String>, Vec::new(), 0);
        loop {
            let rest = sent[read.len()..].to_vec();
            let page = json!({"ok":true,"messages":rest});
            let (result, queries) =
                read_history_before(next.as_deref(), 24, channel(false), vec![page]).await;
            assert!(result.to_string().len() < 47_000);
            if let Some(before) = &next {
                assert!(
                    queries[0].contains(&format!("latest={before}&")),
                    "{queries:?}"
                );
            }
            read.extend(result["messages"].as_array().unwrap().clone());
            reads += 1;
            next = result["before"].as_str().map(str::to_owned);
            assert_eq!(result["complete"], next.is_none());
            match &next {
                Some(before) => assert_eq!(*before, ts(read.len() - 1)),
                None => break,
            }
        }
        assert_eq!(reads, 4);
        assert_eq!(read, sent);
    }

    #[tokio::test]
    async fn history_never_reads_a_channel_outside_the_limits() {
        for (field, value) in [
            ("is_private", json!(true)),
            ("is_member", json!(false)),
            ("is_im", json!(true)),
            ("is_mpim", json!(true)),
            ("is_archived", json!(true)),
            ("name", json!("release-notes")),
        ] {
            let reason = if field == "name" {
                "not_found"
            } else {
                "not_allowed"
            };
            let mut listed = channel(false);
            listed[field] = value;
            let (result, queries) = read_history(24, listed, vec![]).await;
            assert_eq!(result, json!({"read":false,"reason":reason}), "{field}");
            assert!(queries.is_empty(), "{field}");
        }
    }
}

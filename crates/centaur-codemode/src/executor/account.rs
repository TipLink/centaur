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
    account::Operation,
    token::{ApprovedCall, bearer},
};
use reqwest::{Client, RequestBuilder};
use serde_json::{Value, json};
use sha2::{Digest, Sha256};

fn authorized(claims: &ApprovedCall, raw: &str) -> Option<Operation> {
    let mut digest = Sha256::new();
    digest.update(claims.id().as_bytes());
    digest.update(raw.as_bytes());
    if hex::encode(digest.finalize()) != claims.payload_hash {
        return None;
    }
    Operation::resolve(raw, &claims.binding)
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
    let Ok(grant) = state.verifier.verify_approval(raw) else {
        return refused("invalid approval");
    };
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
        .and_then(|raw| authorized(&grant, &raw))
    else {
        return StatusCode::FORBIDDEN.into_response();
    };
    let Ok(client) = state.engine.approved_client(&state.proxy_url, auth) else {
        return StatusCode::SERVICE_UNAVAILABLE.into_response();
    };
    match invoke(&client, operation.value()).await {
        Some(result) => Json(result).into_response(),
        None => StatusCode::BAD_GATEWAY.into_response(),
    }
}

async fn read(request: RequestBuilder) -> Option<Value> {
    let mut response = request.send().await.ok()?;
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

fn slack_page(response: &Value, mut output: Value) -> Option<Value> {
    if let Some(cursor) = response["response_metadata"]["next_cursor"]
        .as_str()
        .filter(|s| !s.is_empty())
    {
        output["next_cursor"] = json!(cursor);
    } else if response["has_more"] == true {
        // For time-paged history the last timestamp is an exclusive upper bound.
        let last = output["messages"].as_array()?.last()?["ts"].as_str()?;
        output["next_latest"] = json!(last);
    }
    output["has_more"] =
        json!(output.get("next_cursor").is_some() || output.get("next_latest").is_some());
    Some(output)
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

async fn slack_call(client: &Client, op: &Value, api: &str) -> Option<Value> {
    // The typed adapter accepts only channel identifiers made of ASCII
    // letters and digits. A C prefix alone does not establish public access.
    let sending = op["method"] == "POST";
    let channel = if sending {
        op["payload"]["channel"].as_str()?
    } else if let Some(id) = op["query"]["channel"].as_str() {
        id
    } else {
        let result = read(client.get(slack_url(op, api)?)).await?;
        if result["ok"] != true {
            return None;
        }
        let rows = result["channels"]
            .as_array()?
            .iter()
            .filter(|c| eligible_channel(c))
            .map(channel_summary)
            .collect::<Vec<_>>();
        return slack_page(&result, json!({"channels":rows}));
    };
    let info = read(client.get(format!("{api}conversations.info?channel={channel}"))).await?;
    let meta = &info["channel"];
    if info["ok"] != true || !eligible_channel(meta) || meta["id"] != channel {
        return None;
    }
    if sending {
        // A rename or a change in the audience invalidates the displayed confirmation.
        if meta["name"] != op["channel_name"]
            || meta["is_ext_shared"] != op["external"]
            || meta["is_private"] != op["private"]
            || meta["is_archived"] != false
        {
            return None;
        }
        let sent = read(
            client
                .post(format!("{api}chat.postMessage"))
                .json(&op["payload"]),
        )
        .await?;
        if sent["ok"] != true
            || sent["channel"] != channel
            || sent["message"]["user"] != op["account"]["user"]
        {
            return None;
        }
        return Some(json!({"sent":true,"ts":sent["ts"].as_str()?}));
    }
    let history = read(client.get(slack_url(op, api)?)).await?;
    if history["ok"] != true {
        return None;
    }
    let rows = history["messages"]
        .as_array()?
        .iter()
        .map(|m| json!({"user":m["user"].as_str(),"text":m["text"].as_str(),"ts":m["ts"].as_str()}))
        .collect::<Vec<_>>();
    slack_page(
        &history,
        json!({"channel":channel_summary(meta),"messages":rows}),
    )
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn slack_next_page_is_explicit_and_encoded_once() {
        let response = json!({"response_metadata":{"next_cursor":"a+/="}});
        let out = slack_page(&response, json!({"channels":[]})).unwrap();
        assert_eq!(out["next_cursor"], "a+/=");
        assert_eq!(out["has_more"], true);
        let op = json!({"url":"https://slack.com/api/conversations.list",
            "query":{"cursor":out["next_cursor"],"types":"public_channel"}});
        let url = slack_url(&op, "https://slack.com/api/").unwrap();
        assert!(url.as_str().contains("cursor=a%2B%2F%3D"));
        assert_eq!(url.query_pairs().count(), 2);
        let messages = json!({"messages":[{"ts":"200.2"},{"ts":"100.1"}]});
        let older = slack_page(&json!({"has_more":true}), messages.clone()).unwrap();
        assert_eq!(older["next_latest"], "100.1");
        assert_eq!(older["has_more"], true);
        assert_eq!(
            slack_page(&json!({"response_metadata":{"next_cursor":""}}), messages).unwrap()["has_more"],
            false
        );
    }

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

    #[tokio::test]
    async fn one_message_only_after_rechecking_channel_membership_and_audience() {
        use axum::{
            Router,
            routing::{get, post},
        };
        use centaur_codemode_protocol::account::Action;
        let client = Client::builder().no_proxy().build().unwrap();
        let (posts, mut received) = tokio::sync::mpsc::unbounded_channel();
        for (field, value) in [
            ("is_private", json!(true)),
            ("is_archived", json!(true)),
            ("is_member", json!(false)),
            ("id", json!("C456")),
            ("name", json!("changed")),
            ("is_pending_ext_shared", json!(true)),
            ("is_ext_shared", json!(true)),
            ("is_ext_shared", json!(false)),
            ("private_connect", json!(true)),
            ("ok", json!(false)),
            ("ok", json!(true)),
        ] {
            let mut current = channel(true);
            current[field] = value;
            let external = current["is_ext_shared"] == true;
            current["is_shared"] = json!(external);
            let expected_external = if field == "is_ext_shared" {
                !external
            } else {
                true
            };
            let private = field == "private_connect";
            if private {
                current["is_private"] = json!(true);
            }
            let accepted = field == "ok" || private;
            let success = private || (accepted && current["ok"] == true);
            let posts = posts.clone();
            let app=Router::new()
                .route("/conversations.info",get(move |uri: axum::http::Uri| async move {
                    assert_eq!(uri.query(),Some("channel=C123"));
                    Json(json!({"ok":true,"channel":current}))
                }))
                .route("/chat.postMessage",post(move |Json(body): Json<Value>| async move {
                    posts.send(body).unwrap();
                    Json(json!({"ok":success,"channel":"C123","ts":"123.456","message":{"user":"U1","text":"not returned"}}))
                }));
            let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
            let local = format!("http://{}/", listener.local_addr().unwrap());
            let task = tokio::spawn(async move { axum::serve(listener, app).await.unwrap() });
            let op = Operation::slack(
                "T1",
                "U1",
                Action::SlackSend {
                    channel: "C123".into(),
                    channel_name: "release".into(),
                    external: expected_external,
                    private,
                    text: "Hello <everyone>".into(),
                    thread_ts: None,
                },
            )
            .unwrap();
            let result = slack_call(&client, op.value(), &local).await;
            task.abort();
            if success {
                assert_eq!(result, Some(json!({"sent":true,"ts":"123.456"})));
            } else {
                assert!(result.is_none(), "{field}");
            }
            if accepted {
                assert_eq!(received.try_recv().unwrap(), op.value()["payload"]);
            }
            assert!(received.try_recv().is_err(), "{field}");
        }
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

    #[tokio::test]
    async fn private_history_and_discovery_require_verified_connect() {
        use axum::{Router, routing::get};
        use centaur_codemode_protocol::account::Action;
        let client = Client::builder().no_proxy().build().unwrap();
        for external in [false, true] {
            let mut candidate = channel(external);
            candidate["is_private"] = json!(true);
            let mut internal = candidate.clone();
            internal["id"] = json!("C999");
            internal["name"] = json!("excluded");
            internal["is_ext_shared"] = json!(false);
            internal["is_shared"] = json!(false);
            let list = json!({"ok":true,"channels":[candidate, internal]});
            let (called, mut received) = tokio::sync::mpsc::unbounded_channel();
            let app=Router::new()
                .route("/conversations.info",get(move || async move {Json(json!({"ok":true,"channel":candidate}))}))
                .route("/conversations.list",get(move |uri:axum::http::Uri|async move {
                    assert_eq!(uri.query(),Some("types=public_channel%2Cprivate_channel"));
                    Json(list)
                }))
                .route("/conversations.history",get(move |uri:axum::http::Uri|async move {
                    called.send(uri).unwrap();
                    Json(json!({"ok":true,"messages":[{"user":"U1","text":"sample","ts":"123.456","file":"excluded"}]}))
                }));
            let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
            let local = format!("http://{}/", listener.local_addr().unwrap());
            let task = tokio::spawn(async move { axum::serve(listener, app).await.unwrap() });
            let list =
                Operation::slack("T1", "U1", Action::SlackChannels { cursor: None }).unwrap();
            let result = slack_call(&client, list.value(), &local).await.unwrap();
            assert!(!result.to_string().contains("excluded"));
            assert_eq!(
                result["channels"].as_array().unwrap().len(),
                usize::from(external)
            );
            let read = Operation::slack(
                "T1",
                "U1",
                Action::SlackHistory {
                    channel: "C123".into(),
                    cursor: None,
                    latest: None,
                },
            )
            .unwrap();
            let result = slack_call(&client, read.value(), &local).await;
            task.abort();
            if external {
                let result = result.unwrap();
                assert_eq!(result["messages"][0]["text"], "sample");
                assert!(!result.to_string().contains("excluded"));
                assert_eq!(received.try_recv().unwrap().query(), Some("channel=C123"));
            } else {
                assert!(result.is_none());
            }
            assert!(received.try_recv().is_err());
        }
    }
}

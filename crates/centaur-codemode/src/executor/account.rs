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

fn public_channel(c: &Value) -> bool {
    c["is_channel"] == true
        && c["is_private"] == false
        && c["is_shared"] == false
        && c["is_ext_shared"] != true
        && c["is_org_shared"] != true
        && c["is_im"] != true
        && c["is_mpim"] != true
        && c["is_group"] != true
        && c["id"].as_str().is_some_and(|id| id.starts_with('C'))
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
fn slack_url(op: &Value) -> Option<reqwest::Url> {
    let mut url = reqwest::Url::parse(op["url"].as_str()?).ok()?;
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
        return draft_summary(&result, reading);
    }
    // The typed adapter accepts only channel identifiers made of ASCII
    // letters and digits. A C prefix alone does not establish public access.
    if let Some(channel) = op["query"]["channel"].as_str() {
        let info = read(client.get(format!(
            "https://slack.com/api/conversations.info?channel={channel}"
        )))
        .await?;
        let meta = &info["channel"];
        if info["ok"] != true
            || !public_channel(meta)
            || meta["id"] != channel
            || meta["is_member"] != true
        {
            return None;
        }
        let history = read(client.get(slack_url(op)?)).await?;
        if history["ok"] != true {
            return None;
        }
        let rows = history["messages"]
            .as_array()?
            .iter()
            .map(|m| json!({"user":m["user"],"text":m["text"],"ts":m["ts"]}))
            .collect::<Vec<_>>();
        slack_page(&history, json!({"messages":rows}))
    } else {
        let result = read(client.get(slack_url(op)?)).await?;
        if result["ok"] != true {
            return None;
        }
        let rows = result["channels"]
            .as_array()?
            .iter()
            .filter(|c| public_channel(c))
            .map(|c| json!({"id":c["id"],"name":c["name"],"member":c["is_member"]}))
            .collect::<Vec<_>>();
        slack_page(&result, json!({"channels":rows}))
    }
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
        let url = slack_url(&op).unwrap();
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

    #[test]
    fn private_or_shared_channels_never_qualify_by_prefix() {
        let mut channel =
            json!({"id":"C123","is_channel":true,"is_private":false,"is_shared":false});
        assert!(public_channel(&channel));
        for flag in [
            "is_shared",
            "is_private",
            "is_ext_shared",
            "is_org_shared",
            "is_im",
            "is_mpim",
            "is_group",
        ] {
            channel[flag] = json!(true);
            assert!(!public_channel(&channel), "{flag}");
            channel[flag] = json!(false);
        }
        for flag in ["is_channel", "is_private", "is_shared", "id"] {
            let mut partial = channel.clone();
            partial.as_object_mut().unwrap().remove(flag);
            assert!(!public_channel(&partial), "{flag}");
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
}

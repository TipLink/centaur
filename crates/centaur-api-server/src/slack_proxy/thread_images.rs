//! The files shared in a Slack thread, for API clients that may read it.
//! Every route here needs the [`ChannelPrincipal`] authorization attaches, so
//! the channel and thread come only from the verified thread key.

use std::collections::BTreeSet;

use axum::{
    Extension, Json,
    extract::{Path, State},
    http::{HeaderMap, HeaderValue, header},
    response::Response,
};
use serde_json::{Value, json};

use super::{
    SLACK_FILE_SHARE_RETRY_DELAYS, api_client_config,
    catalog::{SlackFailure, pages},
    download_slack_file_from_url, http_client, is_huddle_canvas, is_slack_canvas,
    is_slack_file_url, slack_file_id, slack_file_info_with_share_retry, validate_slack_file_id,
};
use crate::{ApiError, api_clients::ChannelPrincipal, routes::AppState};

/// How Slack marks the files people post. Canvases, posts, external files and
/// deleted or hidden files have modes of their own.
const FILE_MODES: [&str; 3] = ["hosted", "snippet", "email"];

fn not_found() -> ApiError {
    ApiError::NotFound("file not found".to_owned())
}

/// The channel ID and thread timestamp of an authorized Slack thread.
fn slack_thread<'a>(
    state: &AppState,
    channel: Option<&'a ChannelPrincipal>,
    thread_key: &'a str,
) -> Result<(&'a ChannelPrincipal, &'a str, &'a str), ApiError> {
    let channel = channel.ok_or_else(not_found)?;
    state.session_admission().reject_files(true)?;
    let id = channel.channel["channel_id"].as_str();
    let ts = thread_key.rsplit(':').next();
    let (id, ts) = id.zip(ts).ok_or_else(not_found)?;
    Ok((channel, id, ts))
}

/// Where Slack serves `file`, when it is a live file Slack hosts. Canvases stay
/// out because private huddle notes are canvases.
fn file_url(file: &Value) -> Option<&str> {
    let posted = FILE_MODES.contains(&file["mode"].as_str()?);
    if !posted || file["is_external"] == true || is_slack_canvas(file) || is_huddle_canvas(file) {
        return None;
    }
    file["url_private_download"]
        .as_str()
        .or_else(|| file["url_private"].as_str())
        .filter(|url| is_slack_file_url(url))
}

/// The type Slack gives `file`, when it is one a Content-Type can carry.
fn mimetype(file: &Value) -> &str {
    file["mimetype"]
        .as_str()
        .filter(|value| value.contains('/') && HeaderValue::from_str(value).is_ok())
        .unwrap_or("application/octet-stream")
}

fn shared_in_thread(file: &Value, channel: &str, thread_ts: &str) -> bool {
    file["shares"]
        .as_object()
        .into_iter()
        .flat_map(|visibilities| visibilities.values())
        .filter_map(|channels| channels[channel].as_array())
        .flatten()
        .any(|share| share["ts"] == thread_ts || share["thread_ts"] == thread_ts)
}

pub(crate) async fn list(
    State(state): State<AppState>,
    channel: Option<Extension<ChannelPrincipal>>,
    Path(thread_key): Path<String>,
) -> Result<Json<Value>, ApiError> {
    let (principal, channel, thread_ts) = slack_thread(&state, channel.as_deref(), &thread_key)?;
    let form = [("channel", channel), ("ts", thread_ts)];
    let mut messages = pages(
        api_client_config()?,
        "conversations.replies",
        "messages",
        &form,
    )
    .await
    .map_err(|failure| match failure {
        SlackFailure::Transient(message) => ApiError::ServiceUnavailable(message),
        SlackFailure::Failed(message) => ApiError::BadRequest(message),
    })?;
    messages.sort_by(|a, b| a["ts"].as_str().cmp(&b["ts"].as_str()));
    let mut seen = BTreeSet::new();
    let mut files = Vec::new();
    for message in &messages {
        for file in message["files"].as_array().into_iter().flatten() {
            let id = slack_file_id(file);
            if file_url(file).is_none() || validate_slack_file_id(id).is_err() || !seen.insert(id) {
                continue;
            }
            files.push(json!({
                "id": id,
                "name": file["name"].as_str().unwrap_or(id),
                "mimetype": mimetype(file),
                "size": file["size"],
                "message_ts": message["ts"],
                "user_id": message["user"],
                "from_agent": message["user"] == principal.bot_user_id.as_str(),
            }));
        }
    }
    Ok(Json(json!({"files": files})))
}

pub(crate) async fn download(
    State(state): State<AppState>,
    channel: Option<Extension<ChannelPrincipal>>,
    Path((thread_key, file_id)): Path<(String, String)>,
    headers: HeaderMap,
) -> Result<Response, ApiError> {
    let (_, channel, thread_ts) = slack_thread(&state, channel.as_deref(), &thread_key)?;
    validate_slack_file_id(&file_id).map_err(|_| not_found())?;
    let config = api_client_config()?;
    let client = http_client();
    let file = slack_file_info_with_share_retry(
        client,
        config,
        &file_id,
        channel,
        &SLACK_FILE_SHARE_RETRY_DELAYS,
    )
    .await
    .map_err(|error| match error {
        // Slack refused the lookup, or the file is in none of our channel.
        ApiError::BadRequest(_) | ApiError::Forbidden(_) => {
            tracing::info!(%error, "Slack thread file is unavailable");
            not_found()
        }
        error => error,
    })?;
    let url = file_url(&file)
        .filter(|_| shared_in_thread(&file, channel, thread_ts))
        .ok_or_else(not_found)?;
    // Tests serve Slack's file host from the fake API, after the host check.
    #[cfg(test)]
    let url = &url.replace("https://files.slack.com", &config.api_url);
    // Several ranges would come back as multipart, so they get the whole file.
    let range = headers
        .get(header::RANGE)
        .filter(|range| !range.as_bytes().contains(&b','));
    let mut response =
        download_slack_file_from_url(client, &config.bot_token, &file, &file_id, url, range)
            .await?;
    let headers = response.headers_mut();
    if let Ok(value) = mimetype(&file).parse() {
        headers.insert(header::CONTENT_TYPE, value);
    }
    headers.insert(header::CACHE_CONTROL, HeaderValue::from_static("private"));
    Ok(response)
}

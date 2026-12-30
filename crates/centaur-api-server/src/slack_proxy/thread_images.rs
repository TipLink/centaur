//! Session files. The route guard verifies each API client's thread binding
//! or channel grant before these handlers. Only Slack ingress may confirm uploads.

use std::collections::BTreeSet;

use axum::{
    Extension, Json,
    extract::{Path, State},
    http::{HeaderMap, HeaderValue, StatusCode, header},
    response::Response,
};
use serde_json::{Value, json};

use super::{
    SLACK_FILE_SHARE_RETRY_DELAYS, api_client_config,
    catalog::{SlackFailure, pages},
    download_slack_file_from_url, http_client, is_huddle_canvas, is_slack_canvas,
    is_slack_file_url, slack_file_id, slack_file_info_with_share_retry, validate_slack_file_id,
};
use crate::{
    ApiError,
    api_clients::{ApiClientContext, ChannelPrincipal},
    auth::AuthenticatedCaller,
    routes::{AppState, is_slackbot},
};
use centaur_session_core::ThreadKey;
use sqlx::Row;

/// How Slack marks the files people post. Canvases, posts, external files and
/// deleted or hidden files have modes of their own.
const FILE_MODES: [&str; 3] = ["hosted", "snippet", "email"];

fn not_found() -> ApiError {
    ApiError::NotFound("file not found".to_owned())
}

fn check_files(state: &AppState) -> Result<(), ApiError> {
    if !state.session_admission().native_sessions_allowed() {
        return Err(ApiError::Forbidden(
            "files are disabled on this deployment".into(),
        ));
    }
    state.session_admission().reject_files(true)
}

fn authorize(
    state: &AppState,
    caller: &AuthenticatedCaller,
    client: Option<&ApiClientContext>,
    channel: Option<&ChannelPrincipal>,
    key: &str,
) -> Result<bool, ApiError> {
    check_files(state)?;
    let thread = ThreadKey::try_from(key.to_owned())?;
    let bot = is_slackbot(caller, &thread);
    if bot || channel.is_some() || client.is_some_and(|c| c.owns_thread_key(&thread)) {
        Ok(bot)
    } else {
        Err(ApiError::Forbidden(
            "caller is not authorized for session files".into(),
        ))
    }
}

fn slack_thread(key: &str) -> Result<(&str, &str), ApiError> {
    let parts: Vec<_> = key.split(':').collect();
    let (channel, ts) = match parts.as_slice() {
        ["slack", channel, ts] | ["slack", _, channel, ts] => (*channel, *ts),
        _ => return Err(not_found()),
    };
    super::validate_slack_channel_id(channel)?;
    super::validate_slack_thread_ts(ts)?;
    Ok((channel, ts))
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
    Extension(caller): Extension<AuthenticatedCaller>,
    client: Option<Extension<ApiClientContext>>,
    channel: Option<Extension<ChannelPrincipal>>,
    Path(thread_key): Path<String>,
) -> Result<Json<Value>, ApiError> {
    authorize(
        &state,
        &caller,
        client.as_deref(),
        channel.as_deref(),
        &thread_key,
    )?;
    let mut files = if thread_key.starts_with("slack:") {
        slack_files(&thread_key, channel.as_deref()).await?
    } else {
        Vec::new()
    };
    let pool = state.pool()?;
    // A session store without Brain has only Slack files.
    if sqlx::query_scalar::<_, bool>("SELECT to_regclass('nanocode.reply_files') IS NOT NULL")
        .fetch_one(&pool)
        .await?
    {
        let rows = sqlx::query(
            "SELECT slack_file_id,jsonb_strip_nulls(jsonb_build_object(
            'id',file_id,'name',name,'mimetype',mimetype,'size',size_bytes,'alt',alt,
            'execution_id',execution_id,'from_agent',true)) AS descriptor
            FROM nanocode.reply_files WHERE thread_key=$1 AND published_at IS NOT NULL
            ORDER BY published_at,file_id",
        )
        .bind(&thread_key)
        .fetch_all(&pool)
        .await?;
        for row in rows {
            if let Some(id) = row.try_get::<Option<String>, _>("slack_file_id")?
                && files.iter().any(|f| f["id"] == id)
            {
                continue;
            }
            files.push(row.try_get("descriptor")?);
        }
    }
    Ok(Json(json!({"files":files})))
}

async fn slack_files(
    thread_key: &str,
    principal: Option<&ChannelPrincipal>,
) -> Result<Vec<Value>, ApiError> {
    let (channel, thread_ts) = slack_thread(thread_key)?;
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
                "from_agent": principal.map_or_else(||message["bot_id"].is_string(),|p|message["user"]==p.bot_user_id.as_str()),
            }));
        }
    }
    Ok(files)
}

pub(crate) async fn download(
    State(state): State<AppState>,
    Extension(caller): Extension<AuthenticatedCaller>,
    client: Option<Extension<ApiClientContext>>,
    channel: Option<Extension<ChannelPrincipal>>,
    Path((thread_key, file_id)): Path<(String, String)>,
    headers: HeaderMap,
) -> Result<Response, ApiError> {
    let bot = authorize(
        &state,
        &caller,
        client.as_deref(),
        channel.as_deref(),
        &thread_key,
    )?;
    if file_id.starts_with("att_") {
        let row = sqlx::query(
            "SELECT name,mimetype,data,slack_file_id FROM nanocode.reply_files
            WHERE thread_key=$1 AND file_id=$2 AND published_at IS NOT NULL",
        )
        .bind(&thread_key)
        .bind(&file_id)
        .fetch_optional(&state.pool()?)
        .await?
        .ok_or_else(not_found)?;
        let mut response = reply_bytes(
            row.try_get("name")?,
            row.try_get("mimetype")?,
            row.try_get("data")?,
            &headers,
        )?;
        if bot && let Some(id) = row.try_get::<Option<&str>, _>("slack_file_id")? {
            response
                .headers_mut()
                .insert("x-slack-file-id", id.parse().map_err(|_| not_found())?);
        }
        return Ok(response);
    }
    let (channel, thread_ts) = slack_thread(&thread_key)?;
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

fn byte_range(raw: &str, len: usize) -> Option<std::ops::Range<usize>> {
    let (start, end) = raw.strip_prefix("bytes=")?.split_once('-')?;
    let number = |s: &str| {
        s.bytes()
            .all(|b| b.is_ascii_digit())
            .then(|| s.parse::<usize>().ok())
            .flatten()
    };
    if start.is_empty() {
        let suffix = number(end)?;
        return (suffix > 0 && len > 0).then_some(len.saturating_sub(suffix)..len);
    }
    let start = number(start)?;
    let end = if end.is_empty() {
        len
    } else {
        number(end)?.saturating_add(1).min(len)
    };
    (start < end).then_some(start..end)
}

fn reply_bytes(
    name: &str,
    mime: &str,
    data: Vec<u8>,
    headers: &HeaderMap,
) -> Result<Response, ApiError> {
    let len = data.len();
    let mut builder = Response::builder()
        .header(header::ACCEPT_RANGES, "bytes")
        .header(header::CACHE_CONTROL, "private")
        .header(header::X_CONTENT_TYPE_OPTIONS, "nosniff")
        .header(header::CONTENT_TYPE, mime);
    let inline = matches!(
        mime,
        "image/png" | "image/jpeg" | "image/webp" | "image/gif" | "video/mp4"
    );
    let safe: String = name
        .chars()
        .map(|c| {
            if c.is_ascii() && !c.is_control() && !matches!(c, '"' | '\\' | '/') {
                c
            } else {
                '_'
            }
        })
        .collect();
    builder = builder.header(
        header::CONTENT_DISPOSITION,
        format!(
            "{}; filename=\"{safe}\"",
            if inline { "inline" } else { "attachment" }
        ),
    );
    let mut bytes = axum::body::Bytes::from(data);
    if let Some(range) = headers.get(header::RANGE) {
        if let Some(span) = range.to_str().ok().and_then(|s| byte_range(s, len))
            && headers.get_all(header::RANGE).iter().count() == 1
        {
            builder = builder.status(StatusCode::PARTIAL_CONTENT).header(
                header::CONTENT_RANGE,
                format!("bytes {}-{}/{len}", span.start, span.end - 1),
            );
            bytes = bytes.slice(span);
        } else {
            builder = builder
                .status(StatusCode::RANGE_NOT_SATISFIABLE)
                .header(header::CONTENT_RANGE, format!("bytes */{len}"));
            bytes = axum::body::Bytes::new();
        }
    }
    builder
        .header(header::CONTENT_LENGTH, bytes.len())
        .body(bytes.into())
        .map_err(|_| not_found())
}

#[derive(serde::Deserialize)]
pub(crate) struct Confirmation {
    slack_file_id: String,
}

pub(crate) async fn confirm(
    State(state): State<AppState>,
    Extension(caller): Extension<AuthenticatedCaller>,
    Path((key, id)): Path<(String, String)>,
    Json(body): Json<Confirmation>,
) -> Result<Json<Value>, ApiError> {
    check_files(&state)?;
    if !is_slackbot(&caller, &ThreadKey::try_from(key.clone())?) {
        return Err(ApiError::Forbidden(
            "only Slack ingress may confirm a file".into(),
        ));
    }
    validate_slack_file_id(&body.slack_file_id)?;
    let updated = sqlx::query(
        "UPDATE nanocode.reply_files SET slack_file_id=$3
        WHERE thread_key=$1 AND file_id=$2 AND published_at IS NOT NULL
        AND (slack_file_id IS NULL OR slack_file_id=$3)",
    )
    .bind(key)
    .bind(id)
    .bind(body.slack_file_id)
    .execute(&state.pool()?)
    .await?;
    if updated.rows_affected() == 0 {
        return Err(not_found());
    }
    Ok(Json(json!({"ok":true})))
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn single_ranges_and_active_downloads() {
        assert_eq!(byte_range("bytes=2-9", 4), Some(2..4));
        assert_eq!(byte_range("bytes=-2", 4), Some(2..4));
        assert_eq!(byte_range("bytes=1-", 4), Some(1..4));
        for raw in ["bytes=4-", "bytes=-0", "bytes=2-1", "bytes=0-0,2-3"] {
            assert_eq!(byte_range(raw, 4), None);
        }
        for mime in [
            "image/svg+xml",
            "text/html",
            "application/pdf",
            "application/octet-stream",
        ] {
            let r = reply_bytes("file\"\r\n", mime, vec![], &HeaderMap::new()).unwrap();
            assert_eq!(
                r.headers()[header::CONTENT_DISPOSITION],
                "attachment; filename=\"file___\""
            );
            assert_eq!(r.headers()[header::X_CONTENT_TYPE_OPTIONS], "nosniff");
        }
    }
}

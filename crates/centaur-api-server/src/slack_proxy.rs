use std::{
    collections::{BTreeMap, BTreeSet},
    sync::{Mutex, OnceLock, PoisonError},
    time::{Duration, Instant, SystemTime, UNIX_EPOCH},
};

use axum::{
    Json, Router,
    body::Body,
    extract::{DefaultBodyLimit, Path, Query},
    http::{HeaderMap, HeaderValue, StatusCode, header},
    response::{IntoResponse, Response},
    routing::{get, post},
};
use futures_util::StreamExt;
use regex::Regex;
use serde::{Deserialize, Serialize};
use serde_json::{Map, Value, json};

use crate::{
    ApiError,
    console::sandbox::{SandboxJwtConfig, bearer_token, verify_sandbox_token},
    routes::{AppState, non_empty_env, positive_env_u64},
};

mod catalog;
pub(crate) mod thread_images;

pub use catalog::spawn_slack_channel_catalog_refresh;

const DEFAULT_SLACK_API_URL: &str = "https://slack.com/api";
const DEFAULT_MAX_UPLOAD_BYTES: u64 = 100 * 1024 * 1024;
const DEFAULT_SLACK_FILES_LIST_LIMIT: u16 = 100;
const MAX_SLACK_FILES_LIST_LIMIT: u16 = 200;
const DEFAULT_SLACK_CHANNELS_LIMIT: u16 = 100;
const MAX_SLACK_CHANNELS_LIMIT: u16 = 200;
const HTTP_CONNECT_TIMEOUT: Duration = Duration::from_secs(10);
const HTTP_READ_TIMEOUT: Duration = Duration::from_secs(60);
const SLACK_CHANNEL_CACHE_TTL: Duration = Duration::from_secs(5 * 60);
const SLACK_CHANNEL_REFRESH_RETRY_DELAY: Duration = Duration::from_secs(60);
const SLACK_AVATAR_CACHE_TTL: Duration = Duration::from_secs(60 * 60);
const SLACK_AVATAR_RETRY_DELAY: Duration = Duration::from_secs(5 * 60);
const SLACK_AVATAR_TIMEOUT: Duration = Duration::from_secs(5);
const SLACK_AVATAR_CACHE_LIMIT: usize = 1024;
const SLACK_RATE_LIMIT_MAX_RETRIES: u32 = 2;
const SLACK_RATE_LIMIT_MAX_DELAY: Duration = Duration::from_secs(60);
const SLACK_FILE_SHARE_PROPAGATION_WINDOW: Duration = Duration::from_secs(10);
const CANVAS_LOGIN_PEEK_BYTES: usize = 8192;
const PRIVATE_HUDDLE_FORBIDDEN_MESSAGE: &str =
    "huddle notes in private channels are not accessible";
const SLACK_FILE_SHARE_RETRY_DELAYS: [Duration; 4] = [
    Duration::from_millis(250),
    Duration::from_millis(500),
    Duration::from_secs(1),
    Duration::from_secs(2),
];

fn http_client() -> &'static reqwest::Client {
    static CLIENT: OnceLock<reqwest::Client> = OnceLock::new();
    CLIENT.get_or_init(|| {
        reqwest::Client::builder()
            .connect_timeout(HTTP_CONNECT_TIMEOUT)
            .read_timeout(HTTP_READ_TIMEOUT)
            .build()
            .expect("reqwest client configuration is valid")
    })
}

pub(crate) fn slack_proxy_router() -> Router<AppState> {
    Router::new()
        .route("/api/slack/files", get(get_slack_files))
        .route(
            "/api/slack/files/upload",
            post(upload_slack_file).layer(DefaultBodyLimit::disable()),
        )
        .route(
            "/api/slack/files/{file_id}/download",
            get(download_slack_file),
        )
        .route("/api/slack/files/{file_id}/info", get(get_slack_file_info))
        .route("/api/slack/channels", get(get_slack_channels))
        .route(
            "/api/slack/channels/{channel_id}/history",
            get(get_slack_channel_history),
        )
        .route(
            "/api/slack/channels/{channel_id}/members",
            get(get_slack_channel_members),
        )
        .route(
            "/api/slack/channels/{channel_id}/threads/{thread_ts}/replies",
            get(get_slack_thread_replies),
        )
        .route(
            "/api/slack/channels/{channel_id}/messages/{message_ts}/permalink",
            get(get_slack_message_permalink),
        )
        .route(
            "/api/slack/channels/{channel_id}/messages/{message_ts}/reactions/{name}",
            post(add_slack_reaction).delete(remove_slack_reaction),
        )
        .route("/api/slack/users", get(get_slack_users))
        .route("/api/slack/users/{user_id}", get(get_slack_user))
        .route(
            "/api/slack/users/{user_id}/profile",
            get(get_slack_user_profile),
        )
        .route(
            "/api/slack/users/{user_id}/email",
            get(get_slack_user_email),
        )
}

#[derive(Debug, Deserialize)]
struct SlackFileUploadQuery {
    channel_id: String,
    filename: String,
    #[serde(default)]
    thread_ts: Option<String>,
    #[serde(default)]
    title: Option<String>,
    #[serde(default)]
    initial_comment: Option<String>,
    #[serde(default)]
    content_type: Option<String>,
    #[serde(default)]
    alt_txt: Option<String>,
    #[serde(default)]
    snippet_type: Option<String>,
}

#[derive(Debug, Deserialize)]
struct SlackFileDownloadQuery {
    channel_id: String,
}

#[derive(Debug, Deserialize)]
struct SlackFileInfoQuery {
    channel_id: String,
}

#[derive(Debug, Deserialize)]
struct SlackFilesListQuery {
    #[serde(default)]
    channel_id: Option<String>,
    #[serde(default)]
    limit: Option<u16>,
    #[serde(default)]
    page: Option<u32>,
}

#[derive(Debug, Deserialize)]
struct SlackChannelsQuery {
    #[serde(default)]
    limit: Option<u16>,
    #[serde(default)]
    cursor: Option<String>,
    #[serde(default)]
    query: Option<String>,
    #[serde(default)]
    history_only: bool,
}

#[derive(Debug, Deserialize)]
struct SlackChannelHistoryQuery {
    #[serde(default)]
    latest: Option<String>,
    #[serde(default)]
    oldest: Option<String>,
    #[serde(default)]
    inclusive: Option<bool>,
    #[serde(default)]
    include_all_metadata: Option<bool>,
    #[serde(default)]
    limit: Option<u16>,
    #[serde(default)]
    cursor: Option<String>,
}

#[derive(Debug, Deserialize)]
struct SlackChannelMembersQuery {
    #[serde(default)]
    limit: Option<u16>,
    #[serde(default)]
    cursor: Option<String>,
}

#[derive(Debug, Deserialize)]
struct SlackUsersQuery {
    #[serde(default)]
    limit: Option<u16>,
    #[serde(default)]
    cursor: Option<String>,
}

#[derive(Debug, Deserialize)]
struct SlackUserProfileQuery {
    #[serde(default)]
    include_labels: Option<bool>,
}

#[derive(Debug, Deserialize)]
struct SlackFileProxyClaims {
    slack: SlackProxyClaims,
}

#[derive(Debug, Deserialize)]
struct SlackProxyClaims {
    #[serde(default)]
    upload_channels: Vec<String>,
    #[serde(default)]
    download_channels: Vec<String>,
    #[serde(default)]
    history_channels: Vec<String>,
}

#[derive(Debug, Serialize)]
struct SlackFileUploadResponse {
    ok: bool,
    file_id: String,
    channel_id: String,
    thread_ts: Option<String>,
    file: Value,
}

#[derive(Debug, Serialize)]
struct SlackChannelsResponse {
    ok: bool,
    channels: Vec<SlackChannelItem>,
    count: usize,
    total_count: usize,
    response_metadata: SlackChannelsResponseMetadata,
}

#[derive(Debug, Serialize)]
struct SlackChannelsResponseMetadata {
    next_cursor: String,
}

#[derive(Debug, Serialize)]
struct SlackFilesListResponse {
    ok: bool,
    files: Vec<Value>,
    count: usize,
    page: u32,
    paging: Option<Value>,
    has_more: bool,
}

#[derive(Debug, Serialize)]
struct SlackFileInfoResponse {
    ok: bool,
    file_id: String,
    channel_id: String,
    file: Value,
}

#[derive(Debug, Deserialize, Serialize)]
struct SlackMessagesResponse {
    ok: bool,
    #[serde(default)]
    channel_id: String,
    messages: Vec<Value>,
    #[serde(default)]
    has_more: bool,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    response_metadata: Option<SlackResponseMetadata>,
    #[serde(flatten)]
    extra: Map<String, Value>,
}

#[derive(Debug, Serialize)]
struct SlackUserResponse {
    ok: bool,
    user: Value,
}

#[derive(Debug, Serialize)]
struct SlackUserProfileResponse {
    ok: bool,
    profile: Value,
}

#[derive(Debug, Serialize)]
struct SlackPermalinkResponse {
    ok: bool,
    channel_id: String,
    message_ts: String,
    permalink: String,
}

#[derive(Debug, Serialize)]
struct SlackReactionResponse {
    ok: bool,
    channel_id: String,
    message_ts: String,
    name: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    added: Option<bool>,
    #[serde(skip_serializing_if = "Option::is_none")]
    removed: Option<bool>,
}

#[derive(Debug, Serialize)]
struct SlackUserEmailResponse {
    ok: bool,
    user_id: String,
    email: Option<String>,
}

#[derive(Debug, Serialize)]
struct SlackChannelItem {
    id: String,
    name: String,
    purpose: String,
    topic: String,
    member_count: u64,
    is_private: bool,
    is_im: bool,
    is_mpim: bool,
    is_member: bool,
    can_upload: bool,
    can_download: bool,
    can_read_history: bool,
}

fn default_private() -> bool {
    true
}

#[derive(Clone, Debug, Deserialize)]
struct SlackChannel {
    id: String,
    #[serde(default)]
    name: String,
    #[serde(default)]
    purpose: SlackChannelText,
    #[serde(default)]
    topic: SlackChannelText,
    #[serde(default)]
    num_members: u64,
    #[serde(default = "default_private")]
    is_private: bool,
    #[serde(default)]
    is_im: bool,
    #[serde(default)]
    is_mpim: bool,
    #[serde(default)]
    is_member: bool,
    #[serde(default)]
    is_ext_shared: bool,
}

#[derive(Clone, Debug, Default, Deserialize)]
struct SlackChannelText {
    #[serde(default)]
    value: String,
}

#[derive(Debug, Deserialize)]
struct SlackChannelInfoResponse {
    channel: SlackChannel,
}

#[derive(Debug, Deserialize)]
struct SlackChannelsPage {
    channels: Vec<SlackChannel>,
    #[serde(default)]
    response_metadata: SlackResponseMetadata,
}

#[derive(Debug, Default, Deserialize, Serialize)]
struct SlackResponseMetadata {
    #[serde(default)]
    next_cursor: String,
}

async fn upload_slack_file(
    headers: HeaderMap,
    Query(query): Query<SlackFileUploadQuery>,
    body: Body,
) -> Result<Json<SlackFileUploadResponse>, ApiError> {
    let claims = authorize_slack_file_proxy(&headers)?;
    validate_slack_channel_id(&query.channel_id)?;
    validate_filename(&query.filename)?;
    if let Some(thread_ts) = query.thread_ts.as_deref() {
        validate_slack_thread_ts(thread_ts)?;
    }
    if let Some(content_type) = query.content_type.as_deref() {
        validate_content_type(content_type)?;
    }
    let config = slack_proxy_config()?;
    let content_length = content_length(&headers)?;
    ensure_upload_size(content_length, config.max_upload_bytes)?;
    let client = http_client();
    ensure_slack_channel_allowed(
        &claims,
        client,
        config,
        &query.channel_id,
        SlackChannelPermission::Upload,
    )
    .await?;
    let upload_ticket = get_upload_url(
        client,
        config,
        &query.filename,
        content_length,
        query.alt_txt.as_deref(),
        query.snippet_type.as_deref(),
    )
    .await?;
    upload_file_bytes(
        client,
        &upload_ticket.upload_url,
        body,
        content_length,
        query.content_type.as_deref(),
    )
    .await?;
    let file = complete_upload(
        client,
        config,
        &upload_ticket.file_id,
        &query.channel_id,
        query.thread_ts.as_deref(),
        query.title.as_deref().unwrap_or(&query.filename),
        query.initial_comment.as_deref(),
    )
    .await?;

    Ok(Json(SlackFileUploadResponse {
        ok: true,
        file_id: upload_ticket.file_id,
        channel_id: query.channel_id,
        thread_ts: query.thread_ts,
        file,
    }))
}

async fn download_slack_file(
    headers: HeaderMap,
    Path(file_id): Path<String>,
    Query(query): Query<SlackFileDownloadQuery>,
) -> Result<Response, ApiError> {
    let client = http_client();
    let (config, file) =
        authorized_slack_file_info(&headers, client, &file_id, &query.channel_id).await?;
    let download_url = file
        .get("url_private_download")
        .or_else(|| file.get("url_private"))
        .and_then(Value::as_str)
        .ok_or_else(|| ApiError::BadRequest("Slack file has no download URL".to_owned()))?;
    if !is_slack_file_url(download_url) {
        return Err(ApiError::BadRequest(
            "Slack file is not hosted by Slack and cannot be downloaded".to_owned(),
        ));
    }

    download_slack_file_from_url(
        client,
        &config.bot_token,
        &file,
        &file_id,
        download_url,
        None,
    )
    .await
}

async fn download_slack_file_from_url(
    client: &reqwest::Client,
    bot_token: &str,
    file: &Value,
    file_id: &str,
    download_url: &str,
    range: Option<&HeaderValue>,
) -> Result<Response, ApiError> {
    let mut request = client.get(download_url).bearer_auth(bot_token);
    if let Some(range) = range {
        request = request.header(header::RANGE, range);
    }
    let upstream = request
        .send()
        .await
        .map_err(|error| ApiError::Internal(format!("Slack file download failed: {error}")))?;
    let status = range.map_or(StatusCode::OK, |_| upstream.status());
    let mut range_headers = HeaderMap::new();
    if range.is_some() {
        for name in [header::ACCEPT_RANGES, header::CONTENT_RANGE] {
            if let Some(value) = upstream.headers().get(&name) {
                range_headers.insert(name, value.clone());
            }
        }
    }
    if status == StatusCode::RANGE_NOT_SATISFIABLE {
        return Ok((status, range_headers).into_response());
    }
    if !upstream.status().is_success() {
        return Err(ApiError::BadRequest(format!(
            "Slack file download failed with status {}",
            upstream.status().as_u16()
        )));
    }

    let file_mimetype = file.get("mimetype").and_then(Value::as_str);
    let file_is_html = file_mimetype.is_some_and(|value| value.eq_ignore_ascii_case("text/html"));
    let file_is_canvas = is_slack_canvas(file);
    // Slack's file host serves login/error pages with a 200 status; without this
    // check they would stream through labeled as the file's real mimetype.
    let upstream_content_type = upstream
        .headers()
        .get(header::CONTENT_TYPE)
        .and_then(|value| value.to_str().ok());
    let upstream_is_html = is_html_content_type(upstream_content_type);
    if upstream_body_is_unexpected_html(upstream_content_type, file_mimetype) && !file_is_canvas {
        return Err(ApiError::Internal(
            "Slack file download returned an HTML page instead of the file contents".to_owned(),
        ));
    }
    if (file_is_html || file_is_canvas) && is_slack_login_redirect_url(upstream.url()) {
        return Err(ApiError::Internal(
            "Slack file download redirected to a Slack web/login page".to_owned(),
        ));
    }

    let upstream_content_length = upstream.headers().get(header::CONTENT_LENGTH).cloned();
    let body = if file_is_canvas && upstream_is_html {
        let mut stream = upstream.bytes_stream();
        let mut peeked_chunks = Vec::new();
        let mut peeked_len = 0usize;
        while peeked_len < CANVAS_LOGIN_PEEK_BYTES {
            match stream.next().await {
                Some(Ok(chunk)) => {
                    peeked_len = peeked_len.saturating_add(chunk.len());
                    peeked_chunks.push(chunk);
                }
                Some(Err(error)) => {
                    return Err(ApiError::Internal(format!(
                        "Slack file download failed: {error}"
                    )));
                }
                None => break,
            }
        }
        let mut prefix = Vec::with_capacity(peeked_len.min(CANVAS_LOGIN_PEEK_BYTES));
        for chunk in &peeked_chunks {
            let remaining = CANVAS_LOGIN_PEEK_BYTES.saturating_sub(prefix.len());
            if remaining == 0 {
                break;
            }
            prefix.extend_from_slice(&chunk[..chunk.len().min(remaining)]);
        }
        if html_looks_like_slack_login_page(&prefix) {
            return Err(ApiError::Internal(
                "Slack file download returned a Slack login page instead of canvas contents"
                    .to_owned(),
            ));
        }
        let chained =
            futures_util::stream::iter(peeked_chunks.into_iter().map(Ok::<_, reqwest::Error>))
                .chain(stream);
        Body::from_stream(chained)
    } else {
        Body::from_stream(upstream.bytes_stream())
    };

    let mut response = (status, range_headers, body).into_response();
    let headers = response.headers_mut();
    if file_is_canvas && upstream_is_html {
        headers.insert(
            header::CONTENT_TYPE,
            HeaderValue::from_static("text/html; charset=utf-8"),
        );
    } else if let Some(value) = file_mimetype.and_then(|value| value.parse().ok()) {
        headers.insert(header::CONTENT_TYPE, value);
    }
    if let Some(value) = upstream_content_length {
        headers.insert(header::CONTENT_LENGTH, value);
    }
    headers.insert(
        header::X_CONTENT_TYPE_OPTIONS,
        HeaderValue::from_static("nosniff"),
    );
    let filename = file
        .get("name")
        .or_else(|| file.get("title"))
        .and_then(Value::as_str)
        .unwrap_or(file_id);
    if let Ok(value) = content_disposition_filename(filename).parse::<HeaderValue>() {
        headers.insert(header::CONTENT_DISPOSITION, value);
    }
    Ok(response)
}

// Where Slack serves private file downloads. A file's URL comes from file
// metadata, so it must not decide where the bot token goes. Only the first URL
// needs checking: reqwest drops Authorization when a redirect leaves the host.
const SLACK_FILE_ORIGINS: [&str; 2] = ["https://files.slack.com", "https://files.slack-gov.com"];

fn is_slack_file_url(url: &str) -> bool {
    reqwest::Url::parse(url)
        .is_ok_and(|url| SLACK_FILE_ORIGINS.contains(&url.origin().ascii_serialization().as_str()))
}

async fn get_slack_files(
    headers: HeaderMap,
    Query(query): Query<SlackFilesListQuery>,
) -> Result<Json<SlackFilesListResponse>, ApiError> {
    let claims = authorize_slack_file_proxy(&headers)?;
    validate_slack_files_list_query(&query)?;
    let channel_id = query
        .channel_id
        .as_deref()
        .expect("validate_slack_files_list_query requires channel_id");

    let config = slack_proxy_config()?;
    let response =
        list_authorized_slack_files(&claims, http_client(), config, channel_id, &query).await?;
    Ok(Json(response))
}

async fn list_authorized_slack_files(
    claims: &SlackFileProxyClaims,
    client: &reqwest::Client,
    config: &SlackFileProxyConfig,
    channel_id: &str,
    query: &SlackFilesListQuery,
) -> Result<SlackFilesListResponse, ApiError> {
    let effective_page = slack_files_list_page(query);
    ensure_slack_channel_allowed(
        claims,
        client,
        config,
        channel_id,
        SlackChannelPermission::Download,
    )
    .await?;
    let channel = slack_channel_info(client, config, channel_id).await?;
    let channel_is_private = is_private_slack_channel(&channel);
    let mut value = slack_files_list(client, config, channel_id, query).await?;
    let mut files = Vec::new();
    let mut seen_file_ids = BTreeSet::new();
    let paging = value.get("paging").cloned();
    let has_more = slack_files_list_has_more(&value);
    let file_values = value
        .get_mut("files")
        .and_then(Value::as_array_mut)
        .map(std::mem::take)
        .unwrap_or_default();
    for file in file_values {
        if is_huddle_canvas(&file)
            && (channel_is_private || !huddle_canvas_metadata_is_public(&file))
        {
            continue;
        }
        let Some(file_id) = file.get("id").and_then(Value::as_str).map(str::to_owned) else {
            continue;
        };
        if seen_file_ids.insert(file_id) {
            files.push(file);
        }
    }
    files.sort_by(|left, right| {
        slack_file_created(right)
            .cmp(&slack_file_created(left))
            .then_with(|| slack_file_id(left).cmp(slack_file_id(right)))
    });

    Ok(SlackFilesListResponse {
        ok: true,
        count: files.len(),
        files,
        page: effective_page,
        paging,
        has_more,
    })
}

async fn get_slack_file_info(
    headers: HeaderMap,
    Path(file_id): Path<String>,
    Query(query): Query<SlackFileInfoQuery>,
) -> Result<Json<SlackFileInfoResponse>, ApiError> {
    let (_, file) =
        authorized_slack_file_info(&headers, http_client(), &file_id, &query.channel_id).await?;

    Ok(Json(SlackFileInfoResponse {
        ok: true,
        file_id,
        channel_id: query.channel_id,
        file,
    }))
}

async fn authorized_slack_file_info(
    headers: &HeaderMap,
    client: &reqwest::Client,
    file_id: &str,
    channel_id: &str,
) -> Result<(&'static SlackFileProxyConfig, Value), ApiError> {
    let claims = authorize_slack_file_proxy(headers)?;
    validate_slack_channel_id(channel_id)?;
    validate_slack_file_id(file_id)?;

    let config = slack_proxy_config()?;
    let file = authorized_slack_file_info_with_claims(
        &claims,
        client,
        config,
        file_id,
        channel_id,
        &SLACK_FILE_SHARE_RETRY_DELAYS,
    )
    .await?;
    Ok((config, file))
}

async fn authorized_slack_file_info_with_claims(
    claims: &SlackFileProxyClaims,
    client: &reqwest::Client,
    config: &SlackFileProxyConfig,
    file_id: &str,
    channel_id: &str,
    retry_delays: &[Duration],
) -> Result<Value, ApiError> {
    ensure_slack_channel_allowed(
        claims,
        client,
        config,
        channel_id,
        SlackChannelPermission::Download,
    )
    .await?;
    let file =
        slack_file_info_with_share_retry(client, config, file_id, channel_id, retry_delays).await?;
    if is_huddle_canvas(&file) {
        ensure_public_huddle_canvas_allowed(client, config, &file, channel_id).await?;
    }
    Ok(file)
}

async fn get_slack_channels(
    headers: HeaderMap,
    Query(query): Query<SlackChannelsQuery>,
) -> Result<Json<SlackChannelsResponse>, ApiError> {
    let claims = authorize_slack_file_proxy(&headers)?;
    let channel_ids = slack_channel_ids_from_claims(&claims)?;
    let (limit, offset) = validate_slack_channels_query(&query)?;

    let config = slack_proxy_config()?;
    let client = http_client();
    let mut channels_by_id = BTreeMap::new();
    match slack_public_channels().await {
        Ok(channels) => {
            for channel in channels {
                if slack_channel_has_default_access(&channel) {
                    channels_by_id.insert(channel.id.clone(), channel);
                }
            }
        }
        Err(error) => {
            tracing::warn!(
                error = %error,
                "listing explicitly granted Slack channels without public channel metadata"
            );
        }
    }
    for channel_id in channel_ids {
        if channels_by_id.contains_key(&channel_id) {
            continue;
        }
        match slack_channel_info(client, config, &channel_id).await {
            Ok(channel) => {
                channels_by_id.insert(channel_id, channel);
            }
            Err(error) => {
                tracing::warn!(
                    channel_id,
                    error = %error,
                    "skipping Slack channel whose metadata could not be fetched"
                );
            }
        }
    }
    let channels = channels_by_id
        .into_iter()
        .map(|(channel_id, channel)| slack_channel_item(&claims, &channel_id, &channel))
        .collect::<Vec<_>>();
    let (channels, total_count, next_cursor) =
        paginate_slack_channels(channels, &query, limit, offset);

    Ok(Json(SlackChannelsResponse {
        ok: true,
        count: channels.len(),
        total_count,
        channels,
        response_metadata: SlackChannelsResponseMetadata { next_cursor },
    }))
}

fn paginate_slack_channels(
    mut channels: Vec<SlackChannelItem>,
    query: &SlackChannelsQuery,
    limit: usize,
    offset: usize,
) -> (Vec<SlackChannelItem>, usize, String) {
    if query.history_only {
        channels.retain(|channel| channel.can_read_history);
    }
    if let Some(search) = query
        .query
        .as_deref()
        .map(str::trim)
        .filter(|q| !q.is_empty())
    {
        let search = search.to_ascii_lowercase();
        channels.retain(|channel| channel.name.to_ascii_lowercase().contains(&search));
    }
    channels.sort_by(|left, right| {
        left.name
            .to_ascii_lowercase()
            .cmp(&right.name.to_ascii_lowercase())
            .then_with(|| left.id.cmp(&right.id))
    });

    let total_count = channels.len();
    let channels = channels
        .into_iter()
        .skip(offset)
        .take(limit)
        .collect::<Vec<_>>();
    let next_offset = offset.saturating_add(channels.len());
    let next_cursor = if next_offset < total_count {
        next_offset.to_string()
    } else {
        String::new()
    };
    (channels, total_count, next_cursor)
}

async fn get_slack_channel_history(
    headers: HeaderMap,
    Path(channel_id): Path<String>,
    Query(query): Query<SlackChannelHistoryQuery>,
) -> Result<Json<SlackMessagesResponse>, ApiError> {
    let claims = authorize_slack_file_proxy(&headers)?;
    validate_slack_channel_id(&channel_id)?;
    validate_slack_channel_history_query(&query)?;

    let config = slack_proxy_config()?;
    let client = http_client();
    ensure_slack_channel_allowed(
        &claims,
        client,
        config,
        &channel_id,
        SlackChannelPermission::History,
    )
    .await?;
    let value = slack_channel_history(client, config, &channel_id, &query).await?;
    Ok(Json(value))
}

async fn get_slack_channel_members(
    headers: HeaderMap,
    Path(channel_id): Path<String>,
    Query(query): Query<SlackChannelMembersQuery>,
) -> Result<Json<Value>, ApiError> {
    let claims = authorize_slack_file_proxy(&headers)?;
    validate_slack_channel_id(&channel_id)?;
    validate_slack_channel_members_query(&query)?;

    let config = slack_proxy_config()?;
    let client = http_client();
    ensure_slack_channel_allowed(
        &claims,
        client,
        config,
        &channel_id,
        SlackChannelPermission::History,
    )
    .await?;
    let value = slack_channel_members(client, config, &channel_id, &query).await?;
    Ok(Json(value))
}

async fn get_slack_thread_replies(
    headers: HeaderMap,
    Path((channel_id, thread_ts)): Path<(String, String)>,
    Query(query): Query<SlackChannelHistoryQuery>,
) -> Result<Json<SlackMessagesResponse>, ApiError> {
    let claims = authorize_slack_file_proxy(&headers)?;
    validate_slack_channel_id(&channel_id)?;
    validate_slack_thread_ts(&thread_ts)?;
    validate_slack_channel_history_query(&query)?;

    let config = slack_proxy_config()?;
    let client = http_client();
    ensure_slack_channel_allowed(
        &claims,
        client,
        config,
        &channel_id,
        SlackChannelPermission::History,
    )
    .await?;
    let value = slack_thread_replies(client, config, &channel_id, &thread_ts, &query).await?;
    Ok(Json(value))
}

async fn get_slack_message_permalink(
    headers: HeaderMap,
    Path((channel_id, message_ts)): Path<(String, String)>,
) -> Result<Json<SlackPermalinkResponse>, ApiError> {
    let claims = authorize_slack_file_proxy(&headers)?;
    validate_slack_channel_id(&channel_id)?;
    validate_slack_thread_ts(&message_ts)?;

    let permalink = authorized_slack_message_permalink(
        &claims,
        http_client(),
        slack_proxy_config()?,
        &channel_id,
        &message_ts,
    )
    .await?;
    Ok(Json(SlackPermalinkResponse {
        ok: true,
        channel_id,
        message_ts,
        permalink,
    }))
}

/// Reading a message link requires the channel's History permission (or
/// default access to a public channel the app has joined).
async fn authorized_slack_message_permalink(
    claims: &SlackFileProxyClaims,
    client: &reqwest::Client,
    config: &SlackFileProxyConfig,
    channel_id: &str,
    message_ts: &str,
) -> Result<String, ApiError> {
    ensure_slack_channel_allowed(
        claims,
        client,
        config,
        channel_id,
        SlackChannelPermission::History,
    )
    .await?;
    slack_message_permalink(client, config, channel_id, message_ts).await
}

async fn slack_message_permalink(
    client: &reqwest::Client,
    config: &SlackFileProxyConfig,
    channel_id: &str,
    message_ts: &str,
) -> Result<String, ApiError> {
    let value = slack_api_post_form(
        client,
        config,
        "chat.getPermalink",
        &[
            ("channel", channel_id.to_owned()),
            ("message_ts", message_ts.to_owned()),
        ],
    )
    .await?;
    required_slack_string(&value, "permalink")
}

async fn add_slack_reaction(
    headers: HeaderMap,
    Path((channel_id, message_ts, name)): Path<(String, String, String)>,
) -> Result<Json<SlackReactionResponse>, ApiError> {
    handle_slack_reaction(
        &headers,
        SlackReactionAction::Add,
        channel_id,
        message_ts,
        &name,
    )
    .await
}

async fn remove_slack_reaction(
    headers: HeaderMap,
    Path((channel_id, message_ts, name)): Path<(String, String, String)>,
) -> Result<Json<SlackReactionResponse>, ApiError> {
    handle_slack_reaction(
        &headers,
        SlackReactionAction::Remove,
        channel_id,
        message_ts,
        &name,
    )
    .await
}

async fn handle_slack_reaction(
    headers: &HeaderMap,
    action: SlackReactionAction,
    channel_id: String,
    message_ts: String,
    name: &str,
) -> Result<Json<SlackReactionResponse>, ApiError> {
    let claims = authorize_slack_file_proxy(headers)?;
    validate_slack_channel_id(&channel_id)?;
    validate_slack_thread_ts(&message_ts)?;
    let name = normalize_slack_reaction_name(name)?;

    let changed = authorized_slack_reaction(
        &claims,
        http_client(),
        slack_proxy_config()?,
        action,
        &channel_id,
        &message_ts,
        &name,
    )
    .await?;
    let (added, removed) = match action {
        SlackReactionAction::Add => (Some(changed), None),
        SlackReactionAction::Remove => (None, Some(changed)),
    };
    Ok(Json(SlackReactionResponse {
        ok: true,
        channel_id,
        message_ts,
        name,
        added,
        removed,
    }))
}

/// Reacting writes to the channel, so it requires the channel's Upload
/// permission (or default access to a public channel the app has joined).
async fn authorized_slack_reaction(
    claims: &SlackFileProxyClaims,
    client: &reqwest::Client,
    config: &SlackFileProxyConfig,
    action: SlackReactionAction,
    channel_id: &str,
    message_ts: &str,
    name: &str,
) -> Result<bool, ApiError> {
    ensure_slack_channel_allowed(
        claims,
        client,
        config,
        channel_id,
        SlackChannelPermission::Upload,
    )
    .await?;
    slack_reaction(client, config, action, channel_id, message_ts, name).await
}

#[derive(Clone, Copy)]
enum SlackReactionAction {
    Add,
    Remove,
}

impl SlackReactionAction {
    fn method(self) -> &'static str {
        match self {
            Self::Add => "reactions.add",
            Self::Remove => "reactions.remove",
        }
    }

    /// The Slack error that means the reaction is already in the requested state.
    fn noop_error(self) -> &'static str {
        match self {
            Self::Add => "already_reacted",
            Self::Remove => "no_reaction",
        }
    }
}

/// Returns whether the reaction changed; an add or remove that is already in
/// effect is a successful no-op.
async fn slack_reaction(
    client: &reqwest::Client,
    config: &SlackFileProxyConfig,
    action: SlackReactionAction,
    channel_id: &str,
    message_ts: &str,
    name: &str,
) -> Result<bool, ApiError> {
    let form = [
        ("channel", channel_id.to_owned()),
        ("timestamp", message_ts.to_owned()),
        ("name", name.to_owned()),
    ];
    match slack_api_call(client, config, action.method(), &form).await? {
        Ok(_) => Ok(true),
        Err(error) if error == action.noop_error() => Ok(false),
        Err(error) => Err(slack_method_error(action.method(), &error)),
    }
}

async fn get_slack_users(
    headers: HeaderMap,
    Query(query): Query<SlackUsersQuery>,
) -> Result<Json<Value>, ApiError> {
    authorize_slack_file_proxy(&headers)?;
    validate_slack_users_query(&query)?;

    let value = slack_users_list(http_client(), slack_proxy_config()?, &query).await?;
    Ok(Json(value))
}

async fn slack_users_list(
    client: &reqwest::Client,
    config: &SlackFileProxyConfig,
    query: &SlackUsersQuery,
) -> Result<Value, ApiError> {
    slack_api_post_form(client, config, "users.list", &slack_users_list_form(query)).await
}

fn slack_users_list_form(query: &SlackUsersQuery) -> Vec<(&'static str, String)> {
    let mut form = vec![
        (
            "limit",
            query
                .limit
                .map(|value| value.to_string())
                .unwrap_or_default(),
        ),
        ("cursor", query.cursor.clone().unwrap_or_default()),
    ];
    form.retain(|(_, value)| !value.is_empty());
    form
}

async fn get_slack_user(
    headers: HeaderMap,
    Path(user_id): Path<String>,
) -> Result<Json<SlackUserResponse>, ApiError> {
    authorize_slack_file_proxy(&headers)?;
    validate_slack_user_id(&user_id)?;

    let user = slack_user_info(http_client(), slack_proxy_config()?, &user_id).await?;
    Ok(Json(SlackUserResponse { ok: true, user }))
}

async fn slack_user_info(
    client: &reqwest::Client,
    config: &SlackFileProxyConfig,
    user_id: &str,
) -> Result<Value, ApiError> {
    let mut value = slack_api_post_form(
        client,
        config,
        "users.info",
        &[("user", user_id.to_owned())],
    )
    .await?;
    value
        .get_mut("user")
        .map(Value::take)
        .filter(Value::is_object)
        .ok_or_else(|| ApiError::Internal("Slack users.info response missing user".to_owned()))
}

async fn get_slack_user_profile(
    headers: HeaderMap,
    Path(user_id): Path<String>,
    Query(query): Query<SlackUserProfileQuery>,
) -> Result<Json<SlackUserProfileResponse>, ApiError> {
    authorize_slack_file_proxy(&headers)?;
    validate_slack_user_id(&user_id)?;

    let profile = slack_user_profile(
        http_client(),
        slack_proxy_config()?,
        &user_id,
        query.include_labels.unwrap_or(true),
    )
    .await?;
    Ok(Json(SlackUserProfileResponse { ok: true, profile }))
}

async fn slack_user_profile(
    client: &reqwest::Client,
    config: &SlackFileProxyConfig,
    user_id: &str,
    include_labels: bool,
) -> Result<Value, ApiError> {
    let mut form = vec![("user", user_id.to_owned())];
    if include_labels {
        form.push(("include_labels", "true".to_owned()));
    }
    let mut value = slack_api_post_form(client, config, "users.profile.get", &form).await?;
    value
        .get_mut("profile")
        .map(Value::take)
        .filter(Value::is_object)
        .ok_or_else(|| {
            ApiError::Internal("Slack users.profile.get response missing profile".to_owned())
        })
}

async fn get_slack_user_email(
    headers: HeaderMap,
    Path(user_id): Path<String>,
) -> Result<Json<SlackUserEmailResponse>, ApiError> {
    authorize_slack_file_proxy(&headers)?;
    validate_slack_user_id(&user_id)?;

    let email = slack_user_email(http_client(), slack_proxy_config()?, &user_id).await?;
    Ok(Json(SlackUserEmailResponse {
        ok: true,
        user_id,
        email,
    }))
}

async fn slack_user_email(
    client: &reqwest::Client,
    config: &SlackFileProxyConfig,
    user_id: &str,
) -> Result<Option<String>, ApiError> {
    let value = slack_api_post_form(
        client,
        config,
        "users.info",
        &[("user", user_id.to_owned())],
    )
    .await?;
    Ok(value
        .pointer("/user/profile/email")
        .and_then(Value::as_str)
        .filter(|email| !email.is_empty())
        .map(str::to_owned))
}

fn is_html_content_type(content_type: Option<&str>) -> bool {
    content_type.is_some_and(|value| {
        value
            .trim_start()
            .to_ascii_lowercase()
            .starts_with("text/html")
    })
}

fn upstream_body_is_unexpected_html(
    upstream_content_type: Option<&str>,
    file_mimetype: Option<&str>,
) -> bool {
    let upstream_is_html = is_html_content_type(upstream_content_type);
    let file_is_html = file_mimetype.is_some_and(|value| value.eq_ignore_ascii_case("text/html"));
    upstream_is_html && !file_is_html
}

fn is_slack_canvas(file: &Value) -> bool {
    let is_slack_docs = file
        .get("mimetype")
        .and_then(Value::as_str)
        .is_some_and(|value| value.eq_ignore_ascii_case("application/vnd.slack-docs"));
    if !is_slack_docs {
        return false;
    }
    let filetype_matches = file
        .get("filetype")
        .and_then(Value::as_str)
        .is_some_and(|value| {
            value.eq_ignore_ascii_case("quip") || value.eq_ignore_ascii_case("canvas")
        });
    let mode_matches = file
        .get("mode")
        .and_then(Value::as_str)
        .is_some_and(|value| value.eq_ignore_ascii_case("quip"));
    filetype_matches || mode_matches
}

fn is_slack_login_redirect_url(url: &reqwest::Url) -> bool {
    if let Some(host) = url.host_str() {
        let host = host.trim_end_matches('.').to_ascii_lowercase();
        let is_slack_host = host == "slack.com"
            || host == "slack-gov.com"
            || host.ends_with(".slack.com")
            || host.ends_with(".slack-gov.com");
        if is_slack_host && host != "files.slack.com" && host != "files.slack-gov.com" {
            return true;
        }
    }
    let path = url.path().to_ascii_lowercase();
    if path == "/signin" || path.starts_with("/signin/") || path.ends_with("/signin") {
        return true;
    }
    url.query_pairs()
        .any(|(key, _)| key.eq_ignore_ascii_case("redir"))
}

fn html_looks_like_slack_login_page(prefix: &[u8]) -> bool {
    static SIGNIN_FORM_ACTION_RE: OnceLock<Regex> = OnceLock::new();
    let lower = String::from_utf8_lossy(prefix).to_ascii_lowercase();
    if lower.contains("data-qa=\"signin") || lower.contains("data-qa='signin") {
        return true;
    }
    let form_re = SIGNIN_FORM_ACTION_RE.get_or_init(|| {
        Regex::new(
            r#"<form\b[^>]*\saction\s*=\s*(?:"[^"]*/signin(?:[/?#"'\s]|$)|'[^']*/signin(?:[/?#"'\s]|$)|[^\s>"']*/signin(?:[/?#\s>]|$))"#,
        )
        .expect("signin form action regex is valid")
    });
    if form_re.is_match(&lower) {
        return true;
    }
    if let Some(title_start) = lower.find("<title")
        && let Some(tag_end_offset) = lower[title_start..].find('>')
    {
        let content_start = title_start + tag_end_offset + 1;
        let title_slice = match lower[content_start..].find("</title>") {
            Some(end_offset) => &lower[content_start..content_start + end_offset],
            None => &lower[content_start..],
        };
        if title_slice.trim_start().starts_with("sign in") {
            return true;
        }
    }
    false
}

fn is_private_slack_channel(channel: &SlackChannel) -> bool {
    channel.is_private || channel.is_im || channel.is_mpim
}

fn private_huddle_forbidden() -> ApiError {
    ApiError::Forbidden(PRIVATE_HUDDLE_FORBIDDEN_MESSAGE.to_owned())
}

fn non_empty_string_field<'a>(value: &'a Value, key: &str) -> Option<&'a str> {
    value
        .get(key)
        .and_then(Value::as_str)
        .map(str::trim)
        .filter(|text| !text.is_empty())
}

fn is_huddle_canvas(file: &Value) -> bool {
    file.get("is_huddle_canvas").and_then(Value::as_bool) == Some(true)
        || non_empty_string_field(file, "huddle_summary_id").is_some()
        || non_empty_string_field(file, "huddle_transcript_file_id").is_some()
        || file.get("huddle_date_start").is_some_and(|value| {
            !value.is_null()
                && !matches!(value, Value::Bool(false))
                && !matches!(value, Value::String(text) if text.trim().is_empty())
        })
}

fn json_array_non_empty(value: &Value, key: &str) -> bool {
    value
        .get(key)
        .and_then(Value::as_array)
        .is_some_and(|items| !items.is_empty())
}

fn shares_bucket_non_empty(file: &Value, bucket: &str) -> bool {
    file.get("shares")
        .and_then(Value::as_object)
        .and_then(|shares| shares.get(bucket))
        .and_then(Value::as_object)
        .is_some_and(|channels| !channels.is_empty())
}

fn shares_bucket_has_user(file: &Value, bucket: &str, user_id: &str) -> bool {
    file.get("shares")
        .and_then(Value::as_object)
        .and_then(|shares| shares.get(bucket))
        .and_then(Value::as_object)
        .is_some_and(|channels| {
            channels.values().any(|entries| {
                entries.as_array().is_some_and(|items| {
                    items.iter().any(|entry| {
                        entry
                            .get("share_user_id")
                            .and_then(Value::as_str)
                            .is_some_and(|id| id == user_id)
                    })
                })
            })
        })
}

fn slack_file_in_public_channel(file: &Value, channel_id: &str) -> bool {
    let in_channels = file
        .get("channels")
        .and_then(Value::as_array)
        .is_some_and(|channels| {
            channels
                .iter()
                .any(|value| value.as_str() == Some(channel_id))
        });
    let in_public_shares = file
        .get("shares")
        .and_then(Value::as_object)
        .and_then(|shares| shares.get("public"))
        .and_then(Value::as_object)
        .is_some_and(|public| public.contains_key(channel_id));
    in_channels || in_public_shares
}

fn extract_huddle_origin_channel_ids(file: &Value) -> BTreeSet<String> {
    let mut channel_ids = BTreeSet::new();
    if let Some(title_blocks) = file.get("title_blocks") {
        let mut stack = vec![title_blocks];
        while let Some(node) = stack.pop() {
            match node {
                Value::Array(items) => {
                    for item in items {
                        stack.push(item);
                    }
                }
                Value::Object(map) => {
                    if map.get("type").and_then(Value::as_str) == Some("channel")
                        && let Some(channel_id) = map
                            .get("channel_id")
                            .and_then(Value::as_str)
                            .map(str::trim)
                            .filter(|id| !id.is_empty())
                    {
                        channel_ids.insert(channel_id.to_owned());
                    }
                    for value in map.values() {
                        stack.push(value);
                    }
                }
                _ => {}
            }
        }
    }
    if let Some(title) = file.get("title").and_then(Value::as_str) {
        static TITLE_CHANNEL_RE: OnceLock<Regex> = OnceLock::new();
        let regex = TITLE_CHANNEL_RE.get_or_init(|| {
            Regex::new(r"(?:<|&lt;)#([CDG][A-Z0-9]{8,})(?:[|>]|&gt;)")
                .expect("title channel regex is valid")
        });
        for captures in regex.captures_iter(title) {
            if let Some(matched) = captures.get(1) {
                channel_ids.insert(matched.as_str().to_owned());
            }
        }
    }
    channel_ids
}

fn huddle_canvas_metadata_is_public(file: &Value) -> bool {
    if file.get("is_public").and_then(Value::as_bool) != Some(true) {
        return false;
    }
    if json_array_non_empty(file, "ims") || shares_bucket_has_user(file, "private", "USLACKBOT") {
        return false;
    }
    let has_public_slackbot_share = shares_bucket_has_user(file, "public", "USLACKBOT");
    if !has_public_slackbot_share {
        if file.get("canvas_creator_id").and_then(Value::as_str) == Some("USLACKBOT") {
            return false;
        }
        if json_array_non_empty(file, "groups")
            || shares_bucket_non_empty(file, "private")
            || file
                .get("private_channels_with_file_access_count")
                .and_then(Value::as_u64)
                .unwrap_or(0)
                > 0
        {
            return false;
        }
    }
    true
}

async fn ensure_public_huddle_canvas_allowed(
    client: &reqwest::Client,
    config: &SlackFileProxyConfig,
    file: &Value,
    channel_id: &str,
) -> Result<(), ApiError> {
    let channel = slack_channel_info(client, config, channel_id).await?;
    if is_private_slack_channel(&channel) {
        return Err(private_huddle_forbidden());
    }
    if !slack_file_in_public_channel(file, channel_id) || !huddle_canvas_metadata_is_public(file) {
        return Err(private_huddle_forbidden());
    }
    for origin_id in extract_huddle_origin_channel_ids(file) {
        if validate_slack_channel_id(&origin_id).is_err() {
            return Err(private_huddle_forbidden());
        }
        let origin_channel = match slack_channel_info(client, config, &origin_id).await {
            Ok(channel) => channel,
            Err(_) => return Err(private_huddle_forbidden()),
        };
        if is_private_slack_channel(&origin_channel) {
            return Err(private_huddle_forbidden());
        }
    }
    Ok(())
}

struct CachedSlackValue<T> {
    fetched_at: Instant,
    value: T,
}

impl<T: Clone> CachedSlackValue<T> {
    fn new(fetched_at: Instant, value: T) -> Self {
        Self { fetched_at, value }
    }

    fn get_if_fresh(&self, now: Instant) -> Option<T> {
        (now.saturating_duration_since(self.fetched_at) < SLACK_CHANNEL_CACHE_TTL)
            .then(|| self.value.clone())
    }
}

type SlackChannelInfoCache = tokio::sync::Mutex<BTreeMap<String, CachedSlackValue<SlackChannel>>>;
type SlackPublicChannelCache = tokio::sync::Mutex<SlackPublicChannelCacheState>;

#[derive(Default)]
struct SlackPublicChannelCacheState {
    channels: Option<CachedSlackValue<Vec<SlackChannel>>>,
    retry_refresh_at: Option<Instant>,
    refreshing: bool,
}

impl SlackPublicChannelCacheState {
    fn fresh_channels(&self, now: Instant) -> Option<Vec<SlackChannel>> {
        self.channels
            .as_ref()
            .and_then(|channels| channels.get_if_fresh(now))
    }

    fn stale_channels(&self) -> Option<Vec<SlackChannel>> {
        self.channels.as_ref().map(|entry| entry.value.clone())
    }

    fn can_refresh(&self, now: Instant) -> bool {
        !self.refreshing && !self.retry_refresh_at.is_some_and(|retry_at| retry_at > now)
    }

    fn mark_refresh_failed(&mut self, now: Instant) {
        self.refreshing = false;
        self.retry_refresh_at = Some(now + SLACK_CHANNEL_REFRESH_RETRY_DELAY);
    }
}

fn slack_channel_info_cache() -> &'static SlackChannelInfoCache {
    static CACHE: OnceLock<SlackChannelInfoCache> = OnceLock::new();
    CACHE.get_or_init(Default::default)
}

fn slack_public_channel_cache() -> &'static SlackPublicChannelCache {
    static CACHE: OnceLock<SlackPublicChannelCache> = OnceLock::new();
    CACHE.get_or_init(Default::default)
}

// No Debug derive: bot_token must not end up in logs via {:?} formatting.
struct SlackFileProxyConfig {
    api_url: String,
    bot_token: String,
    max_upload_bytes: u64,
}

#[cfg(test)]
tokio::task_local! {
    pub(crate) static READER_TEST_URL: String;
}

pub(crate) async fn slack_reader_id(team: &str, email: &str) -> Option<String> {
    lookup_reader(api_client_config().ok()?, team, email).await
}

#[cfg(not(test))]
use slack_proxy_config as api_client_config;

#[cfg(test)]
fn api_client_config() -> Result<&'static SlackFileProxyConfig, ApiError> {
    let api_url = READER_TEST_URL
        .try_with(Clone::clone)
        .map_err(|_| ApiError::Internal("no test Slack API".into()))?;
    Ok(Box::leak(Box::new(SlackFileProxyConfig {
        api_url,
        bot_token: "test-token".into(),
        max_upload_bytes: 1,
    })))
}

async fn lookup_reader(config: &SlackFileProxyConfig, team: &str, email: &str) -> Option<String> {
    type ReaderCache = tokio::sync::Mutex<BTreeMap<(String, String), CachedSlackValue<String>>>;
    static CACHE: OnceLock<ReaderCache> = OnceLock::new();
    let cache = CACHE.get_or_init(Default::default);
    let key = (team.to_owned(), email.to_owned());
    if let Some(id) = cache
        .lock()
        .await
        .get(&key)
        .and_then(|v| v.get_if_fresh(Instant::now()))
    {
        return Some(id);
    }
    let response = slack_api_post_form(
        http_client(),
        config,
        "users.lookupByEmail",
        &[("email", email.to_owned())],
    )
    .await
    .ok()?;
    let user = &response["user"];
    if user["team_id"] != team
        || ["deleted", "is_restricted", "is_ultra_restricted", "is_bot"]
            .iter()
            .any(|field| user[*field] != false)
    {
        return None;
    }
    let id = user["id"].as_str()?;
    validate_slack_user_id(id).ok()?;
    let mut entries = cache.lock().await;
    let now = Instant::now();
    entries.retain(|_, entry| now.duration_since(entry.fetched_at) < SLACK_CHANNEL_CACHE_TTL);
    if entries.len() >= 1024
        && let Some(oldest) = entries
            .iter()
            .min_by_key(|(_, v)| v.fetched_at)
            .map(|(k, _)| k.clone())
    {
        entries.remove(&oldest);
    }
    entries.insert(key, CachedSlackValue::new(now, id.to_owned()));
    Some(id.to_owned())
}

/// A person's Slack picture, when it is already known. This never waits for
/// Slack: an unknown or old entry starts one background lookup, and a later
/// read returns what it found.
pub(crate) fn slack_avatar_url(user_id: &str) -> Option<String> {
    cached_avatar_url(api_client_config().ok()?, user_id, Instant::now())
}

struct CachedAvatar {
    url: Option<String>,
    refresh_at: Instant,
}

fn cached_avatar_url(
    config: &'static SlackFileProxyConfig,
    user_id: &str,
    now: Instant,
) -> Option<String> {
    static CACHE: Mutex<BTreeMap<String, CachedAvatar>> = Mutex::new(BTreeMap::new());
    // One lookup at a time leaves the shared Slack rate limit to the bot.
    static LOOKUPS: tokio::sync::Semaphore = tokio::sync::Semaphore::const_new(1);

    validate_slack_user_id(user_id).ok()?;
    let mut entries = CACHE.lock().unwrap_or_else(PoisonError::into_inner);
    // Claim the lookup before starting it. A failed one keeps the claim, so
    // the person is not looked up again until the retry delay has passed.
    let refresh_at = now + SLACK_AVATAR_RETRY_DELAY;
    let url = if let Some(entry) = entries.get_mut(user_id) {
        if entry.refresh_at > now {
            return entry.url.clone();
        }
        entry.refresh_at = refresh_at;
        entry.url.clone()
    } else {
        if entries.len() >= SLACK_AVATAR_CACHE_LIMIT {
            entries.retain(|_, entry| entry.refresh_at > now);
            if entries.len() >= SLACK_AVATAR_CACHE_LIMIT {
                return None;
            }
        }
        let claim = CachedAvatar {
            url: None,
            refresh_at,
        };
        entries.insert(user_id.to_owned(), claim);
        None
    };
    drop(entries);

    let user_id = user_id.to_owned();
    tokio::spawn(async move {
        let _permit = LOOKUPS.acquire().await;
        let lookup = slack_user_info(http_client(), config, &user_id);
        let Ok(Ok(user)) = tokio::time::timeout(SLACK_AVATAR_TIMEOUT, lookup).await else {
            return;
        };
        let mut entries = CACHE.lock().unwrap_or_else(PoisonError::into_inner);
        if let Some(entry) = entries.get_mut(&user_id) {
            entry.url = slack_hosted_avatar(&user);
            entry.refresh_at = now + SLACK_AVATAR_CACHE_TTL;
        }
    });
    url
}

/// The 192 px picture, only from Slack's own image hosts.
fn slack_hosted_avatar(user: &Value) -> Option<String> {
    let url = reqwest::Url::parse(user["profile"]["image_192"].as_str()?).ok()?;
    let allowed = url.scheme() == "https"
        && url.port().is_none()
        && url.username().is_empty()
        && url.password().is_none()
        && matches!(
            url.host_str(),
            Some("avatars.slack-edge.com" | "ca.slack-edge.com" | "a.slack-edge.com")
        );
    allowed.then(|| url.into())
}

fn slack_proxy_config() -> Result<&'static SlackFileProxyConfig, ApiError> {
    static CELL: OnceLock<SlackFileProxyConfig> = OnceLock::new();
    if let Some(config) = CELL.get() {
        return Ok(config);
    }
    let config = SlackFileProxyConfig::from_env()?;
    Ok(CELL.get_or_init(|| config))
}

impl SlackFileProxyConfig {
    fn from_env() -> Result<Self, ApiError> {
        let bot_token = non_empty_env("SLACK_BOT_TOKEN")
            .ok_or_else(|| ApiError::Internal("SLACK_BOT_TOKEN is not configured".to_owned()))?;
        Ok(Self {
            api_url: non_empty_env("SLACK_API_URL")
                .unwrap_or_else(|| DEFAULT_SLACK_API_URL.to_owned())
                .trim_end_matches('/')
                .to_owned(),
            bot_token,
            max_upload_bytes: positive_env_u64(
                "SLACK_FILE_PROXY_MAX_UPLOAD_BYTES",
                DEFAULT_MAX_UPLOAD_BYTES,
            ),
        })
    }
}

#[derive(Debug)]
struct SlackUploadTicket {
    upload_url: String,
    file_id: String,
}

async fn get_upload_url(
    client: &reqwest::Client,
    config: &SlackFileProxyConfig,
    filename: &str,
    length: u64,
    alt_txt: Option<&str>,
    snippet_type: Option<&str>,
) -> Result<SlackUploadTicket, ApiError> {
    let form = slack_get_upload_url_form(filename, length, alt_txt, snippet_type);
    let value = slack_api_post_form(client, config, "files.getUploadURLExternal", &form).await?;
    let file_id = required_slack_string(&value, "file_id")?;
    validate_slack_file_id(&file_id)?;
    Ok(SlackUploadTicket {
        upload_url: required_slack_string(&value, "upload_url")?,
        file_id,
    })
}

fn slack_get_upload_url_form(
    filename: &str,
    length: u64,
    alt_txt: Option<&str>,
    snippet_type: Option<&str>,
) -> Vec<(&'static str, String)> {
    let mut form = vec![
        ("filename", filename.to_owned()),
        ("length", length.to_string()),
        ("alt_txt", alt_txt.unwrap_or("").to_owned()),
        ("snippet_type", snippet_type.unwrap_or("").to_owned()),
    ];
    form.retain(|(_, value)| !value.is_empty());
    form
}

async fn upload_file_bytes(
    client: &reqwest::Client,
    upload_url: &str,
    body: Body,
    content_length: u64,
    content_type: Option<&str>,
) -> Result<(), ApiError> {
    let response = client
        .post(upload_url)
        .header(
            header::CONTENT_TYPE,
            content_type.unwrap_or("application/octet-stream"),
        )
        .header(header::CONTENT_LENGTH, content_length)
        .body(reqwest::Body::wrap_stream(body.into_data_stream()))
        .send()
        .await
        .map_err(|error| ApiError::Internal(format!("Slack upload failed: {error}")))?;
    // Slack specifies HTTP 200 for this step. Completion is a one-shot share.
    if response.status() != reqwest::StatusCode::OK {
        return Err(ApiError::BadRequest(format!(
            "Slack upload failed with status {}",
            response.status().as_u16()
        )));
    }
    Ok(())
}

async fn complete_upload(
    client: &reqwest::Client,
    config: &SlackFileProxyConfig,
    file_id: &str,
    channel_id: &str,
    thread_ts: Option<&str>,
    title: &str,
    initial_comment: Option<&str>,
) -> Result<Value, ApiError> {
    let files = json!([{ "id": file_id, "title": title }]).to_string();
    let mut form = vec![
        ("files", files),
        ("channel_id", channel_id.to_owned()),
        ("thread_ts", thread_ts.unwrap_or("").to_owned()),
        ("initial_comment", initial_comment.unwrap_or("").to_owned()),
    ];
    form.retain(|(_, value)| !value.is_empty());
    let result = slack_api_call(client, config, "files.completeUploadExternal", &form).await;
    upload_receipt(file_id, result)
}

// Slack permits only one completion. Transport loss and Slack's internal
// errors can follow a successful share, so callers must inspect the thread.
fn upload_receipt(
    file_id: &str,
    result: Result<Result<Value, String>, ApiError>,
) -> Result<Value, ApiError> {
    let value = match result {
        Ok(Ok(value)) => value,
        Ok(Err(code))
            if !matches!(
                code.as_str(),
                "internal_error" | "fatal_error" | "unknown_error" | ""
            ) =>
        {
            return Err(slack_method_error("files.completeUploadExternal", &code));
        }
        Err(error @ ApiError::ServiceUnavailable(_)) => return Err(error),
        _ => return Err(ApiError::SlackUploadUnconfirmed),
    };
    match value
        .get("files")
        .and_then(Value::as_array)
        .map(Vec::as_slice)
    {
        Some([file]) if slack_file_id(file) == file_id => Ok(file.clone()),
        _ => Err(ApiError::SlackUploadUnconfirmed),
    }
}

async fn slack_file_info(
    client: &reqwest::Client,
    config: &SlackFileProxyConfig,
    file_id: &str,
) -> Result<Value, ApiError> {
    let value =
        slack_api_post_form(client, config, "files.info", &slack_file_info_form(file_id)).await?;
    value.get("file").cloned().ok_or_else(|| {
        ApiError::BadRequest("Slack file info response did not include file".to_owned())
    })
}

async fn slack_file_info_with_share_retry(
    client: &reqwest::Client,
    config: &SlackFileProxyConfig,
    file_id: &str,
    channel_id: &str,
    retry_delays: &[Duration],
) -> Result<Value, ApiError> {
    let mut file = slack_file_info(client, config, file_id).await?;
    if slack_file_in_channel(&file, channel_id) {
        return Ok(file);
    }

    if slack_file_share_may_be_propagating(&file) {
        for delay in retry_delays {
            tokio::time::sleep(*delay).await;
            file = slack_file_info(client, config, file_id).await?;
            if slack_file_in_channel(&file, channel_id) {
                return Ok(file);
            }
            if !slack_file_channel_ids(&file).is_empty() {
                break;
            }
        }
    }

    Err(ApiError::Forbidden(
        "file is not shared in an allowed Slack channel".to_owned(),
    ))
}

fn slack_file_share_may_be_propagating(file: &Value) -> bool {
    if !slack_file_channel_ids(file).is_empty() {
        return false;
    }
    let Some(created) = file.get("created").and_then(Value::as_u64) else {
        return false;
    };
    let Ok(now) = SystemTime::now().duration_since(UNIX_EPOCH) else {
        return false;
    };
    now.as_secs().abs_diff(created) <= SLACK_FILE_SHARE_PROPAGATION_WINDOW.as_secs()
}

async fn slack_channel_info(
    client: &reqwest::Client,
    config: &SlackFileProxyConfig,
    channel_id: &str,
) -> Result<SlackChannel, ApiError> {
    {
        let entries = slack_channel_info_cache().lock().await;
        let now = Instant::now();
        if let Some(channel) = entries
            .get(channel_id)
            .and_then(|entry| entry.get_if_fresh(now))
        {
            return Ok(channel);
        }
    }

    let channel = fetch_slack_channel_info(client, config, channel_id).await?;
    slack_channel_info_cache().lock().await.insert(
        channel_id.to_owned(),
        CachedSlackValue::new(Instant::now(), channel.clone()),
    );
    Ok(channel)
}

async fn fetch_slack_channel_info(
    client: &reqwest::Client,
    config: &SlackFileProxyConfig,
    channel_id: &str,
) -> Result<SlackChannel, ApiError> {
    let value = slack_api_post_form(
        client,
        config,
        "conversations.info",
        &slack_channel_info_form(channel_id),
    )
    .await?;
    serde_json::from_value::<SlackChannelInfoResponse>(value)
        .map(|response| response.channel)
        .map_err(|error| {
            ApiError::Internal(format!(
                "Slack conversations.info response was invalid: {error}"
            ))
        })
}

fn slack_channel_info_form(channel_id: &str) -> Vec<(&'static str, String)> {
    vec![
        ("channel", channel_id.to_owned()),
        ("include_num_members", "true".to_owned()),
    ]
}

pub(crate) fn warm_slack_public_channel_cache() {
    if slack_proxy_config().is_err() {
        return;
    }
    tokio::spawn(async {
        match slack_public_channels().await {
            Ok(channels) => tracing::info!(
                channel_count = channels.len(),
                "warmed Slack public channel cache"
            ),
            Err(error) => tracing::warn!(
                error = %error,
                "failed to warm Slack public channel cache"
            ),
        }
    });
}

async fn slack_public_channels() -> Result<Vec<SlackChannel>, ApiError> {
    let mut cache = slack_public_channel_cache().lock().await;
    let now = Instant::now();
    if let Some(channels) = cache.fresh_channels(now) {
        return Ok(channels);
    }
    if let Some(stale) = cache.stale_channels() {
        if cache.can_refresh(now) {
            cache.refreshing = true;
            drop(cache);
            spawn_slack_public_channel_refresh();
        }
        return Ok(stale);
    }
    if !cache.can_refresh(now) {
        return Ok(Vec::new());
    }
    cache.refreshing = true;
    drop(cache);

    match spawn_slack_public_channel_refresh().await {
        Ok(result) => result,
        Err(error) => {
            let mut cache = slack_public_channel_cache().lock().await;
            cache.mark_refresh_failed(Instant::now());
            Err(ApiError::Internal(format!(
                "Slack channel refresh monitor failed: {error}"
            )))
        }
    }
}

fn spawn_slack_public_channel_refresh()
-> tokio::task::JoinHandle<Result<Vec<SlackChannel>, ApiError>> {
    let refresh = tokio::spawn(async {
        let result = match slack_proxy_config() {
            Ok(config) => fetch_slack_public_channels(http_client(), config).await,
            Err(error) => Err(error),
        };
        complete_slack_public_channel_refresh(result).await
    });
    tokio::spawn(await_slack_public_channel_refresh(
        refresh,
        slack_public_channel_cache(),
    ))
}

async fn await_slack_public_channel_refresh(
    refresh: tokio::task::JoinHandle<Result<Vec<SlackChannel>, ApiError>>,
    cache: &SlackPublicChannelCache,
) -> Result<Vec<SlackChannel>, ApiError> {
    match refresh.await {
        Ok(result) => {
            if let Err(error) = &result {
                tracing::warn!(error = %error, "Slack channel cache refresh failed");
            }
            result
        }
        Err(error) => {
            tracing::warn!(error = %error, "Slack channel cache refresh task failed");
            let mut cache = cache.lock().await;
            cache.mark_refresh_failed(Instant::now());
            Err(ApiError::Internal(format!(
                "Slack channel refresh task failed: {error}"
            )))
        }
    }
}

async fn complete_slack_public_channel_refresh(
    result: Result<Vec<SlackChannel>, ApiError>,
) -> Result<Vec<SlackChannel>, ApiError> {
    let channels = match result {
        Ok(channels) => channels,
        Err(error) => {
            let mut cache = slack_public_channel_cache().lock().await;
            cache.mark_refresh_failed(Instant::now());
            return Err(error);
        }
    };
    let fetched_at = Instant::now();
    {
        let mut cache = slack_public_channel_cache().lock().await;
        cache.channels = Some(CachedSlackValue::new(fetched_at, channels.clone()));
        cache.retry_refresh_at = None;
        cache.refreshing = false;
    }
    {
        let mut channel_info = slack_channel_info_cache().lock().await;
        for channel in &channels {
            channel_info.insert(
                channel.id.clone(),
                CachedSlackValue::new(fetched_at, channel.clone()),
            );
        }
    }
    Ok(channels)
}

async fn fetch_slack_public_channels(
    client: &reqwest::Client,
    config: &SlackFileProxyConfig,
) -> Result<Vec<SlackChannel>, ApiError> {
    let mut channels = Vec::new();
    let mut cursor = String::new();
    let mut seen_cursors = BTreeSet::new();
    loop {
        let form = slack_public_channels_form(&cursor);
        let value = slack_api_post_form(client, config, "users.conversations", &form).await?;
        let mut page = serde_json::from_value::<SlackChannelsPage>(value).map_err(|error| {
            ApiError::Internal(format!(
                "Slack users.conversations response was invalid: {error}"
            ))
        })?;
        // users.conversations only returns channels the token's bot belongs to.
        for channel in &mut page.channels {
            channel.is_member = true;
        }
        channels.extend(page.channels);
        let next_cursor = page.response_metadata.next_cursor;
        if next_cursor.is_empty() {
            break;
        }
        if !seen_cursors.insert(next_cursor.clone()) {
            return Err(ApiError::Internal(
                "Slack users.conversations repeated a pagination cursor".to_owned(),
            ));
        }
        cursor = next_cursor;
    }
    Ok(channels)
}

fn slack_public_channels_form(cursor: &str) -> Vec<(&'static str, String)> {
    let mut form = vec![
        ("types", "public_channel".to_owned()),
        ("exclude_archived", "true".to_owned()),
        ("limit", "200".to_owned()),
    ];
    if !cursor.is_empty() {
        form.push(("cursor", cursor.to_owned()));
    }
    form
}

async fn slack_channel_history(
    client: &reqwest::Client,
    config: &SlackFileProxyConfig,
    channel_id: &str,
    query: &SlackChannelHistoryQuery,
) -> Result<SlackMessagesResponse, ApiError> {
    let form = slack_channel_history_form(channel_id, query);
    let value = slack_api_post_form(client, config, "conversations.history", &form).await?;
    slack_messages_response("conversations.history", channel_id, value)
}

async fn slack_thread_replies(
    client: &reqwest::Client,
    config: &SlackFileProxyConfig,
    channel_id: &str,
    thread_ts: &str,
    query: &SlackChannelHistoryQuery,
) -> Result<SlackMessagesResponse, ApiError> {
    let form = slack_thread_replies_form(channel_id, thread_ts, query);
    let value = slack_api_post_form(client, config, "conversations.replies", &form).await?;
    slack_messages_response("conversations.replies", channel_id, value)
}

fn slack_messages_response(
    method: &str,
    channel_id: &str,
    value: Value,
) -> Result<SlackMessagesResponse, ApiError> {
    let mut response = serde_json::from_value::<SlackMessagesResponse>(value).map_err(|error| {
        ApiError::Internal(format!("Slack {method} response was invalid: {error}"))
    })?;
    response.channel_id = channel_id.to_owned();
    Ok(response)
}

async fn slack_files_list(
    client: &reqwest::Client,
    config: &SlackFileProxyConfig,
    channel_id: &str,
    query: &SlackFilesListQuery,
) -> Result<Value, ApiError> {
    let form = slack_files_list_form(channel_id, query);
    slack_api_post_form(client, config, "files.list", &form).await
}

async fn slack_channel_members(
    client: &reqwest::Client,
    config: &SlackFileProxyConfig,
    channel_id: &str,
    query: &SlackChannelMembersQuery,
) -> Result<Value, ApiError> {
    let form = slack_channel_members_form(channel_id, query);
    slack_api_post_form(client, config, "conversations.members", &form).await
}

fn slack_files_list_form(
    channel_id: &str,
    query: &SlackFilesListQuery,
) -> Vec<(&'static str, String)> {
    vec![
        ("channel", channel_id.to_owned()),
        ("count", slack_files_list_limit(query).to_string()),
        ("page", slack_files_list_page(query).to_string()),
    ]
}

fn slack_channel_members_form(
    channel_id: &str,
    query: &SlackChannelMembersQuery,
) -> Vec<(&'static str, String)> {
    let mut form = vec![
        ("channel", channel_id.to_owned()),
        (
            "limit",
            query
                .limit
                .map(|value| value.to_string())
                .unwrap_or_default(),
        ),
        ("cursor", query.cursor.clone().unwrap_or_default()),
    ];
    form.retain(|(_, value)| !value.is_empty());
    form
}

fn slack_file_info_form(file_id: &str) -> Vec<(&'static str, String)> {
    vec![("file", file_id.to_owned())]
}

fn slack_channel_history_form(
    channel_id: &str,
    query: &SlackChannelHistoryQuery,
) -> Vec<(&'static str, String)> {
    let mut form = vec![
        ("channel", channel_id.to_owned()),
        ("latest", query.latest.clone().unwrap_or_default()),
        ("oldest", query.oldest.clone().unwrap_or_default()),
        (
            "inclusive",
            query
                .inclusive
                .map(|value| value.to_string())
                .unwrap_or_default(),
        ),
        (
            "include_all_metadata",
            query
                .include_all_metadata
                .map(|value| value.to_string())
                .unwrap_or_default(),
        ),
        (
            "limit",
            query
                .limit
                .map(|value| value.to_string())
                .unwrap_or_default(),
        ),
        ("cursor", query.cursor.clone().unwrap_or_default()),
    ];
    form.retain(|(_, value)| !value.is_empty());
    form
}

fn slack_thread_replies_form(
    channel_id: &str,
    thread_ts: &str,
    query: &SlackChannelHistoryQuery,
) -> Vec<(&'static str, String)> {
    let mut form = slack_channel_history_form(channel_id, query);
    form.push(("ts", thread_ts.to_owned()));
    form
}

fn slack_files_list_limit(query: &SlackFilesListQuery) -> u16 {
    query.limit.unwrap_or(DEFAULT_SLACK_FILES_LIST_LIMIT)
}

fn slack_files_list_page(query: &SlackFilesListQuery) -> u32 {
    query.page.unwrap_or(1)
}

fn slack_files_list_has_more(value: &Value) -> bool {
    value
        .get("paging")
        .is_some_and(|paging| slack_paging_page(paging) < slack_paging_pages(paging))
}

fn slack_paging_page(paging: &Value) -> u64 {
    paging
        .get("page")
        .and_then(Value::as_u64)
        .unwrap_or_default()
}

fn slack_paging_pages(paging: &Value) -> u64 {
    paging
        .get("pages")
        .and_then(Value::as_u64)
        .unwrap_or_default()
}

async fn slack_api_post_form(
    client: &reqwest::Client,
    config: &SlackFileProxyConfig,
    method: &str,
    form: &[(&str, String)],
) -> Result<Value, ApiError> {
    slack_api_call(client, config, method, form)
        .await?
        .map_err(|error| slack_method_error(method, &error))
}

fn slack_method_error(method: &str, slack_error: &str) -> ApiError {
    ApiError::BadRequest(format!("Slack {method} failed: {slack_error}"))
}

/// Calls a Slack Web API method, retrying rate limits. The inner `Err` carries
/// the Slack error code for callers that treat some errors as success.
async fn slack_api_call(
    client: &reqwest::Client,
    config: &SlackFileProxyConfig,
    method: &str,
    form: &[(&str, String)],
) -> Result<Result<Value, String>, ApiError> {
    let mut retry_count = 0;
    loop {
        let response = client
            .post(format!("{}/{}", config.api_url, method))
            .bearer_auth(&config.bot_token)
            .form(form)
            .send()
            .await
            .map_err(|error| ApiError::Internal(format!("Slack API request failed: {error}")))?;
        let status = response.status();
        if status.as_u16() == 429 {
            if retry_count >= SLACK_RATE_LIMIT_MAX_RETRIES {
                return Err(ApiError::ServiceUnavailable(format!(
                    "Slack {method} remained rate limited after retries"
                )));
            }
            let retry_after = response
                .headers()
                .get(header::RETRY_AFTER)
                .and_then(|value| value.to_str().ok())
                .and_then(|value| value.parse::<u64>().ok());
            let delay = slack_rate_limit_retry_delay(retry_count, retry_after);
            tracing::warn!(
                method,
                retry_count,
                retry_after_ms = delay.as_millis(),
                "Slack API rate limited; retrying"
            );
            tokio::time::sleep(delay).await;
            retry_count += 1;
            continue;
        }

        let value = response.json::<Value>().await.map_err(|error| {
            ApiError::Internal(format!("Slack API response was not JSON: {error}"))
        })?;
        if !status.is_success() || value.get("ok") != Some(&Value::Bool(true)) {
            let slack_error = value
                .get("error")
                .and_then(Value::as_str)
                .unwrap_or("unknown_error");
            return Ok(Err(slack_error.to_owned()));
        }
        return Ok(Ok(value));
    }
}

fn slack_rate_limit_retry_delay(retry_count: u32, retry_after: Option<u64>) -> Duration {
    let seconds = retry_after.unwrap_or_else(|| 1_u64 << retry_count.min(6));
    Duration::from_secs(seconds).min(SLACK_RATE_LIMIT_MAX_DELAY)
}

fn authorize_slack_file_proxy(headers: &HeaderMap) -> Result<SlackFileProxyClaims, ApiError> {
    // The unified guard has already authenticated and live-checked the sandbox
    // token; this only re-reads the Slack channel lists the handlers scope to.
    let token = bearer_token(headers)
        .ok_or_else(|| ApiError::Unauthorized("missing bearer token".to_owned()))?;
    let config = SandboxJwtConfig::from_env().ok_or_else(|| {
        ApiError::ServiceUnavailable("CENTAUR_JWT_SIGNING_SECRET is not configured".to_owned())
    })?;
    let claims = verify_sandbox_token(token, &config)
        .ok_or_else(|| ApiError::Unauthorized("invalid JWT".to_owned()))?;
    Ok(SlackFileProxyClaims {
        slack: SlackProxyClaims {
            upload_channels: claims.slack.upload_channels,
            download_channels: claims.slack.download_channels,
            history_channels: claims.slack.history_channels,
        },
    })
}

enum SlackChannelPermission {
    Upload,
    Download,
    History,
}

impl SlackChannelPermission {
    fn allowed_channels<'a>(&self, claims: &'a SlackFileProxyClaims) -> &'a [String] {
        match self {
            Self::Upload => &claims.slack.upload_channels,
            Self::Download => &claims.slack.download_channels,
            Self::History => &claims.slack.history_channels,
        }
    }

    fn forbidden_message(&self) -> &'static str {
        match self {
            Self::Upload => "JWT is not authorized to upload to this Slack channel",
            Self::Download => "JWT is not authorized to download from this Slack channel",
            Self::History => "JWT is not authorized to read history from this Slack channel",
        }
    }
}

async fn ensure_slack_channel_allowed(
    claims: &SlackFileProxyClaims,
    client: &reqwest::Client,
    config: &SlackFileProxyConfig,
    channel_id: &str,
    permission: SlackChannelPermission,
) -> Result<(), ApiError> {
    if permission
        .allowed_channels(claims)
        .iter()
        .any(|allowed| allowed == channel_id)
    {
        return Ok(());
    }

    let channel = slack_channel_info(client, config, channel_id).await?;
    if slack_channel_has_default_access(&channel) {
        return Ok(());
    }

    Err(ApiError::Forbidden(
        permission.forbidden_message().to_owned(),
    ))
}

fn slack_channel_has_default_access(channel: &SlackChannel) -> bool {
    slack_channel_default_access(
        channel,
        compliance_zdr_enclave_enabled(std::env::var("COMPLIANCE_ZDR_ENCLAVE").ok().as_deref()),
    )
}

/// In a ZDR enclave only explicit permission grants open a channel.
fn slack_channel_default_access(channel: &SlackChannel, zdr_enclave: bool) -> bool {
    !zdr_enclave && !channel.is_private && channel.is_member && !channel.is_ext_shared
}

fn compliance_zdr_enclave_enabled(value: Option<&str>) -> bool {
    value.is_some_and(|value| {
        let value = value.trim();
        value == "1" || value.eq_ignore_ascii_case("true")
    })
}

fn slack_channel_ids_from_claims(claims: &SlackFileProxyClaims) -> Result<Vec<String>, ApiError> {
    validated_channel_ids(
        claims
            .slack
            .upload_channels
            .iter()
            .chain(claims.slack.download_channels.iter())
            .chain(claims.slack.history_channels.iter()),
    )
}

fn validated_channel_ids<'a>(
    raw_channel_ids: impl IntoIterator<Item = &'a String>,
) -> Result<Vec<String>, ApiError> {
    let mut channel_ids: BTreeSet<String> = BTreeSet::new();
    for channel_id in raw_channel_ids {
        validate_slack_channel_id(channel_id)?;
        channel_ids.insert(channel_id.to_owned());
    }
    Ok(channel_ids.into_iter().collect())
}

fn slack_channel_item(
    claims: &SlackFileProxyClaims,
    channel_id: &str,
    channel: &SlackChannel,
) -> SlackChannelItem {
    SlackChannelItem {
        id: channel_id.to_owned(),
        name: if channel.name.is_empty() {
            channel_id.to_owned()
        } else {
            channel.name.clone()
        },
        purpose: channel.purpose.value.clone(),
        topic: channel.topic.value.clone(),
        member_count: channel.num_members,
        is_private: channel.is_private,
        is_im: channel.is_im,
        is_mpim: channel.is_mpim,
        is_member: channel.is_member,
        can_upload: claims
            .slack
            .upload_channels
            .iter()
            .any(|allowed| allowed == channel_id)
            || slack_channel_has_default_access(channel),
        can_download: claims
            .slack
            .download_channels
            .iter()
            .any(|allowed| allowed == channel_id)
            || slack_channel_has_default_access(channel),
        can_read_history: claims
            .slack
            .history_channels
            .iter()
            .any(|allowed| allowed == channel_id)
            || slack_channel_has_default_access(channel),
    }
}

fn slack_file_in_channel(file: &Value, channel_id: &str) -> bool {
    slack_file_channel_ids(file).contains(channel_id)
}

fn slack_file_channel_ids(file: &Value) -> BTreeSet<String> {
    let mut channels = BTreeSet::new();
    for key in ["channels", "groups", "ims"] {
        if let Some(values) = file.get(key).and_then(Value::as_array) {
            for value in values {
                if let Some(channel) = value.as_str() {
                    channels.insert(channel.to_owned());
                }
            }
        }
    }
    if let Some(shares) = file.get("shares").and_then(Value::as_object) {
        for share_type in shares.values().filter_map(Value::as_object) {
            for (channel, _shares) in share_type {
                channels.insert(channel.to_owned());
            }
        }
    }
    channels
}

fn slack_file_created(file: &Value) -> u64 {
    file.get("created")
        .and_then(Value::as_u64)
        .unwrap_or_default()
}

fn slack_file_id(file: &Value) -> &str {
    file.get("id").and_then(Value::as_str).unwrap_or_default()
}

fn required_slack_string(value: &Value, field: &str) -> Result<String, ApiError> {
    value
        .get(field)
        .and_then(Value::as_str)
        .map(str::to_owned)
        .ok_or_else(|| ApiError::BadRequest(format!("Slack response missing {field}")))
}

fn content_length(headers: &HeaderMap) -> Result<u64, ApiError> {
    headers
        .get(header::CONTENT_LENGTH)
        .and_then(|value| value.to_str().ok())
        .and_then(|value| value.parse::<u64>().ok())
        .ok_or_else(|| ApiError::BadRequest("Content-Length header is required".to_owned()))
}

fn ensure_upload_size(len: u64, max: u64) -> Result<(), ApiError> {
    if len == 0 {
        return Err(ApiError::BadRequest(
            "file body must not be empty".to_owned(),
        ));
    }
    if len > max {
        return Err(ApiError::PayloadTooLarge(format!(
            "file body exceeds {max} byte limit"
        )));
    }
    Ok(())
}

fn validate_slack_channel_id(channel_id: &str) -> Result<(), ApiError> {
    if channel_id.len() >= 9
        && matches!(channel_id.as_bytes().first(), Some(b'C' | b'D' | b'G'))
        && channel_id
            .bytes()
            .all(|byte| byte.is_ascii_uppercase() || byte.is_ascii_digit())
    {
        return Ok(());
    }
    Err(ApiError::BadRequest("invalid Slack channel ID".to_owned()))
}

fn validate_slack_user_id(user_id: &str) -> Result<(), ApiError> {
    if user_id.len() >= 9
        && matches!(user_id.as_bytes().first(), Some(b'U' | b'W'))
        && user_id
            .bytes()
            .all(|byte| byte.is_ascii_uppercase() || byte.is_ascii_digit())
    {
        return Ok(());
    }
    Err(ApiError::BadRequest("invalid Slack user ID".to_owned()))
}

fn validate_slack_file_id(file_id: &str) -> Result<(), ApiError> {
    if file_id.len() >= 9
        && file_id.starts_with('F')
        && file_id
            .bytes()
            .all(|byte| byte.is_ascii_uppercase() || byte.is_ascii_digit())
    {
        return Ok(());
    }
    Err(ApiError::BadRequest("invalid Slack file ID".to_owned()))
}

fn validate_slack_channels_query(query: &SlackChannelsQuery) -> Result<(usize, usize), ApiError> {
    let limit = query.limit.unwrap_or(DEFAULT_SLACK_CHANNELS_LIMIT);
    if !(1..=MAX_SLACK_CHANNELS_LIMIT).contains(&limit) {
        return Err(ApiError::BadRequest(format!(
            "Slack channels limit must be between 1 and {MAX_SLACK_CHANNELS_LIMIT}"
        )));
    }
    let offset = match query.cursor.as_deref() {
        Some(cursor) if !cursor.is_empty() => cursor
            .parse::<usize>()
            .map_err(|_| ApiError::BadRequest("invalid Slack channels cursor".to_owned()))?,
        _ => 0,
    };
    Ok((usize::from(limit), offset))
}

fn validate_slack_channel_history_query(query: &SlackChannelHistoryQuery) -> Result<(), ApiError> {
    if let Some(latest) = query.latest.as_deref() {
        validate_slack_timestamp(latest)?;
    }
    if let Some(oldest) = query.oldest.as_deref() {
        validate_slack_timestamp(oldest)?;
    }
    if let Some(limit) = query.limit
        && !(1..=999).contains(&limit)
    {
        return Err(ApiError::BadRequest(
            "Slack history limit must be between 1 and 999".to_owned(),
        ));
    }
    if let Some(cursor) = query.cursor.as_deref() {
        validate_slack_cursor(cursor)?;
    }
    Ok(())
}

fn validate_slack_channel_members_query(query: &SlackChannelMembersQuery) -> Result<(), ApiError> {
    if let Some(limit) = query.limit
        && !(1..=1000).contains(&limit)
    {
        return Err(ApiError::BadRequest(
            "Slack channel members limit must be between 1 and 1000".to_owned(),
        ));
    }
    if let Some(cursor) = query.cursor.as_deref() {
        validate_slack_cursor(cursor)?;
    }
    Ok(())
}

fn validate_slack_users_query(query: &SlackUsersQuery) -> Result<(), ApiError> {
    if let Some(limit) = query.limit
        && !(1..=1000).contains(&limit)
    {
        return Err(ApiError::BadRequest(
            "Slack users limit must be between 1 and 1000".to_owned(),
        ));
    }
    if let Some(cursor) = query.cursor.as_deref() {
        validate_slack_cursor(cursor)?;
    }
    Ok(())
}

/// Accepts an emoji name with or without surrounding colons, such as
/// `thumbsup`, `:+1:`, or `wave::skin-tone-2`.
fn normalize_slack_reaction_name(name: &str) -> Result<String, ApiError> {
    let name = name.trim();
    let name = name
        .strip_prefix(':')
        .and_then(|name| name.strip_suffix(':'))
        .unwrap_or(name);
    if name.is_empty()
        || name.len() > 100
        || name
            .chars()
            .any(|ch| ch.is_whitespace() || ch.is_control() || ch == '/')
    {
        return Err(ApiError::BadRequest(
            "invalid Slack reaction name".to_owned(),
        ));
    }
    Ok(name.to_owned())
}

fn validate_slack_files_list_query(query: &SlackFilesListQuery) -> Result<(), ApiError> {
    if let Some(limit) = query.limit
        && !(1..=MAX_SLACK_FILES_LIST_LIMIT).contains(&limit)
    {
        return Err(ApiError::BadRequest(format!(
            "Slack files.list limit must be between 1 and {MAX_SLACK_FILES_LIST_LIMIT}"
        )));
    }
    let Some(channel_id) = query.channel_id.as_deref() else {
        return Err(ApiError::BadRequest(
            "Slack files.list channel_id is required".to_owned(),
        ));
    };
    validate_slack_channel_id(channel_id)?;
    if let Some(page) = query.page
        && page == 0
    {
        return Err(ApiError::BadRequest(
            "Slack files.list page must be greater than 0".to_owned(),
        ));
    }
    Ok(())
}

fn validate_slack_thread_ts(thread_ts: &str) -> Result<(), ApiError> {
    let Some((seconds, micros)) = thread_ts.split_once('.') else {
        return Err(ApiError::BadRequest("invalid Slack thread_ts".to_owned()));
    };
    if !seconds.is_empty()
        && !micros.is_empty()
        && seconds.bytes().all(|byte| byte.is_ascii_digit())
        && micros.bytes().all(|byte| byte.is_ascii_digit())
    {
        return Ok(());
    }
    Err(ApiError::BadRequest("invalid Slack thread_ts".to_owned()))
}

fn validate_slack_timestamp(timestamp: &str) -> Result<(), ApiError> {
    if !timestamp.is_empty()
        && timestamp
            .split_once('.')
            .map(|(seconds, micros)| {
                !seconds.is_empty()
                    && !micros.is_empty()
                    && seconds.bytes().all(|byte| byte.is_ascii_digit())
                    && micros.bytes().all(|byte| byte.is_ascii_digit())
            })
            .unwrap_or_else(|| timestamp.bytes().all(|byte| byte.is_ascii_digit()))
    {
        return Ok(());
    }
    Err(ApiError::BadRequest("invalid Slack timestamp".to_owned()))
}

fn validate_slack_cursor(cursor: &str) -> Result<(), ApiError> {
    if cursor.is_empty() || cursor.len() > 4096 || cursor.chars().any(|ch| ch.is_ascii_control()) {
        return Err(ApiError::BadRequest("invalid Slack cursor".to_owned()));
    }
    Ok(())
}

fn validate_filename(filename: &str) -> Result<(), ApiError> {
    let filename = filename.trim();
    if filename.is_empty() || filename.contains('/') || filename.contains('\\') {
        return Err(ApiError::BadRequest("invalid filename".to_owned()));
    }
    Ok(())
}

fn validate_content_type(content_type: &str) -> Result<(), ApiError> {
    if content_type.trim().is_empty() || content_type.parse::<HeaderValue>().is_err() {
        return Err(ApiError::BadRequest("invalid content_type".to_owned()));
    }
    Ok(())
}

fn content_disposition_filename(filename: &str) -> String {
    let sanitized = filename
        .chars()
        .map(|ch| {
            if ch.is_ascii_alphanumeric() || matches!(ch, '.' | '_' | '-') {
                ch
            } else {
                '_'
            }
        })
        .collect::<String>();
    format!("attachment; filename=\"{sanitized}\"")
}

#[cfg(test)]
mod tests {
    use std::{
        collections::HashMap,
        sync::{
            Arc,
            atomic::{AtomicUsize, Ordering},
        },
    };

    use super::*;
    use jsonwebtoken::{Algorithm, EncodingKey, Header, encode};

    fn test_jwt(secret: &[u8], claims: Value) -> String {
        encode(
            &Header::new(Algorithm::HS256),
            &claims,
            &EncodingKey::from_secret(secret).unwrap(),
        )
        .unwrap()
    }

    fn test_channel(value: Value) -> SlackChannel {
        serde_json::from_value(value).unwrap()
    }

    fn test_claims() -> SlackFileProxyClaims {
        SlackFileProxyClaims {
            slack: SlackProxyClaims {
                upload_channels: vec![],
                download_channels: vec![],
                history_channels: vec![],
            },
        }
    }

    fn test_channel_item(id: &str, name: &str, can_read_history: bool) -> SlackChannelItem {
        SlackChannelItem {
            id: id.to_owned(),
            name: name.to_owned(),
            purpose: String::new(),
            topic: String::new(),
            member_count: 0,
            is_private: false,
            is_im: false,
            is_mpim: false,
            is_member: true,
            can_upload: false,
            can_download: false,
            can_read_history,
        }
    }

    #[test]
    fn verifies_hs256_jwt_and_separate_slack_channel_claims() {
        let token = test_jwt(
            b"secret",
            json!({
                "iss": crate::auth::SANDBOX_TOKEN_ISSUER,
                "sub": "prn_123",
                "aud": crate::auth::SANDBOX_TOKEN_AUDIENCE,
                "iat": 1_700_000_000i64,
                "exp": 4_102_444_800i64,
                "slack": {
                    "upload_channels": ["C123456789"],
                    "download_channels": ["C987654321"],
                    "history_channels": ["C111111111"]
                }
            }),
        );
        let config = SandboxJwtConfig::new(
            "secret",
            crate::auth::SANDBOX_TOKEN_AUDIENCE,
            crate::auth::SANDBOX_TOKEN_ISSUER,
        )
        .unwrap();
        let claims = verify_sandbox_token(&token, &config).unwrap();
        assert_eq!(claims.slack.upload_channels, ["C123456789"]);
        assert_eq!(claims.slack.download_channels, ["C987654321"]);
        assert_eq!(claims.slack.history_channels, ["C111111111"]);
    }

    #[test]
    fn extracts_deduped_channel_ids_from_all_slack_claims() {
        let claims = SlackFileProxyClaims {
            slack: SlackProxyClaims {
                upload_channels: vec!["C123456789".to_owned()],
                download_channels: vec!["G123456789".to_owned(), "C123456789".to_owned()],
                history_channels: vec!["D123456789".to_owned(), "G123456789".to_owned()],
            },
        };

        assert_eq!(
            slack_channel_ids_from_claims(&claims).unwrap(),
            vec![
                "C123456789".to_owned(),
                "D123456789".to_owned(),
                "G123456789".to_owned(),
            ]
        );
    }

    #[test]
    fn channel_item_enriches_slack_metadata_with_permissions() {
        let claims = SlackFileProxyClaims {
            slack: SlackProxyClaims {
                upload_channels: vec!["C123456789".to_owned()],
                download_channels: vec![],
                history_channels: vec!["C123456789".to_owned()],
            },
        };
        let channel = test_channel(json!({
            "id": "C123456789",
            "name": "general",
            "purpose": {"value": "Company updates"},
            "topic": {"value": "Announcements"},
            "num_members": 42,
            "is_private": false,
            "is_member": true
        }));

        let item = slack_channel_item(&claims, "C123456789", &channel);

        assert_eq!(item.id, "C123456789");
        assert_eq!(item.name, "general");
        assert_eq!(item.purpose, "Company updates");
        assert_eq!(item.topic, "Announcements");
        assert_eq!(item.member_count, 42);
        assert!(!item.is_private);
        assert!(!item.is_im);
        assert!(!item.is_mpim);
        assert!(item.is_member);
        assert!(item.can_upload);
        assert!(item.can_download);
        assert!(item.can_read_history);
    }

    #[test]
    fn channel_item_defaults_missing_privacy_metadata_to_private() {
        let claims = test_claims();

        for channel_id in ["C123456789", "D123456789", "G123456789"] {
            let channel = test_channel(json!({ "id": channel_id }));
            let item = slack_channel_item(&claims, channel_id, &channel);
            assert!(item.is_private, "missing is_private for {channel_id}");
            assert!(!item.is_im);
            assert!(!item.is_mpim);
        }
    }

    #[test]
    fn channel_item_passes_conversation_type_through() {
        let claims = test_claims();

        let public_item = slack_channel_item(
            &claims,
            "C123456789",
            &test_channel(json!({ "id": "C123456789", "is_private": false })),
        );
        assert!(!public_item.is_private);

        let dm_item = slack_channel_item(
            &claims,
            "D123456789",
            &test_channel(json!({ "id": "D123456789", "is_im": true })),
        );
        assert!(dm_item.is_private);
        assert!(dm_item.is_im);
        assert!(!dm_item.is_mpim);

        let mpim_item = slack_channel_item(
            &claims,
            "G987654321",
            &test_channel(json!({ "id": "G987654321", "is_mpim": true })),
        );
        assert!(mpim_item.is_private);
        assert!(mpim_item.is_mpim);
    }

    #[test]
    fn public_channel_defaults_require_bot_membership() {
        let accessible = test_channel(json!({
            "id": "C123456789",
            "is_private": false,
            "is_member": true
        }));
        assert!(slack_channel_has_default_access(&accessible));

        for inaccessible in [
            test_channel(json!({"id": "G123456789", "is_private": true, "is_member": true})),
            test_channel(json!({"id": "C123456789", "is_private": false, "is_member": false})),
            // Missing privacy metadata defaults to private.
            test_channel(json!({"id": "D123456789", "is_member": true})),
        ] {
            assert!(!slack_channel_has_default_access(&inaccessible));
        }
    }

    #[test]
    fn slack_connect_channel_has_no_default_access() {
        let channel = test_channel(json!({
            "id": "C123456789",
            "is_private": false,
            "is_member": true,
            "is_ext_shared": true
        }));
        assert!(!slack_channel_default_access(&channel, false));
    }

    #[test]
    fn compliance_zdr_enclave_disables_public_channel_defaults() {
        let public_member = test_channel(json!({
            "id": "C123456789",
            "is_private": false,
            "is_member": true
        }));
        assert!(slack_channel_default_access(&public_member, false));
        assert!(!slack_channel_default_access(&public_member, true));

        for enabled in ["true", "TRUE", "True", "1", " true "] {
            assert!(compliance_zdr_enclave_enabled(Some(enabled)), "{enabled}");
        }
        for disabled in [
            None,
            Some(""),
            Some("false"),
            Some("0"),
            Some("yes"),
            Some("on"),
        ] {
            assert!(!compliance_zdr_enclave_enabled(disabled), "{disabled:?}");
        }
    }

    #[tokio::test]
    async fn channel_authorization_uses_one_policy_for_all_permissions() {
        let requests = Arc::new(AtomicUsize::new(0));
        let handler_requests = requests.clone();
        let app = axum::Router::new().route(
            "/conversations.info",
            axum::routing::post(
                move |axum::extract::Form(form): axum::extract::Form<BTreeMap<String, String>>| {
                    let requests = handler_requests.clone();
                    async move {
                        requests.fetch_add(1, Ordering::SeqCst);
                        let channel_id = form.get("channel").unwrap();
                        axum::Json(json!({
                            "ok": true,
                            "channel": {
                                "id": channel_id,
                                "is_private": channel_id.starts_with('G'),
                                "is_member": true
                            }
                        }))
                    }
                },
            ),
        );
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let address = listener.local_addr().unwrap();
        let server = tokio::spawn(async move { axum::serve(listener, app).await.unwrap() });
        let config = SlackFileProxyConfig {
            api_url: format!("http://{address}"),
            bot_token: "test-token".to_owned(),
            max_upload_bytes: 1,
        };
        let mut claims = SlackFileProxyClaims {
            slack: SlackProxyClaims {
                upload_channels: vec![],
                download_channels: vec![],
                history_channels: vec![],
            },
        };

        for permission in [
            SlackChannelPermission::Upload,
            SlackChannelPermission::Download,
            SlackChannelPermission::History,
        ] {
            ensure_slack_channel_allowed(&claims, http_client(), &config, "C123456789", permission)
                .await
                .unwrap();
        }

        let error = ensure_slack_channel_allowed(
            &claims,
            http_client(),
            &config,
            "G123456789",
            SlackChannelPermission::Download,
        )
        .await
        .unwrap_err();
        assert!(matches!(error, ApiError::Forbidden(_)));

        assert_eq!(requests.load(Ordering::SeqCst), 2);
        claims.slack.download_channels = vec!["G123456789".to_owned()];
        ensure_slack_channel_allowed(
            &claims,
            http_client(),
            &config,
            "G123456789",
            SlackChannelPermission::Download,
        )
        .await
        .unwrap();
        assert_eq!(requests.load(Ordering::SeqCst), 2);
        server.abort();
    }

    #[tokio::test]
    async fn lookup_reader_requires_a_local_active_member_and_caches_success() {
        let count = Arc::new(AtomicUsize::new(0));
        let calls = count.clone();
        #[derive(serde::Deserialize)]
        struct Lookup {
            email: String,
        }
        let app = axum::Router::new().route(
            "/users.lookupByEmail",
            axum::routing::post(move |axum::Form(fields): axum::Form<Lookup>| {
                calls.fetch_add(1, Ordering::SeqCst);
                async move {
                    let mut user = json!({
                        "id":"U12345678","team_id":"T12345678","deleted":false,
                        "is_bot":false,"is_restricted":false,"is_ultra_restricted":false
                    });
                    let name = fields.email.split('@').next().unwrap();
                    if name == "other" {
                        user["team_id"] = json!("TOTHER");
                    } else if name != "member" {
                        user[name] = json!(true);
                    }
                    axum::Json(json!({"ok":true,"user":user}))
                }
            }),
        );
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let address = listener.local_addr().unwrap();
        let server = tokio::spawn(async move { axum::serve(listener, app).await.unwrap() });
        let config = SlackFileProxyConfig {
            api_url: format!("http://{address}"),
            bot_token: "test-token".into(),
            max_upload_bytes: 1,
        };
        for name in [
            "deleted",
            "is_bot",
            "is_restricted",
            "is_ultra_restricted",
            "other",
        ] {
            assert_eq!(
                super::lookup_reader(&config, "T12345678", &format!("{name}@example.org")).await,
                None
            );
        }
        for _ in 0..2 {
            assert_eq!(
                super::lookup_reader(&config, "T12345678", "member@example.org")
                    .await
                    .as_deref(),
                Some("U12345678")
            );
        }
        assert_eq!(count.load(Ordering::SeqCst), 6);
        server.abort();
    }

    #[tokio::test]
    async fn slack_api_retries_rate_limits() {
        let attempts = Arc::new(AtomicUsize::new(0));
        let handler_attempts = attempts.clone();
        let app = axum::Router::new().route(
            "/conversations.info",
            axum::routing::post(move || {
                let attempts = handler_attempts.clone();
                async move {
                    if attempts.fetch_add(1, Ordering::SeqCst) == 0 {
                        return (
                            axum::http::StatusCode::TOO_MANY_REQUESTS,
                            [(axum::http::header::RETRY_AFTER, "0")],
                            axum::Json(json!({"ok": false, "error": "ratelimited"})),
                        )
                            .into_response();
                    }
                    axum::Json(json!({"ok": true, "channel": {"id": "C123456789"}})).into_response()
                }
            }),
        );
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let address = listener.local_addr().unwrap();
        let server = tokio::spawn(async move { axum::serve(listener, app).await.unwrap() });
        let config = SlackFileProxyConfig {
            api_url: format!("http://{address}"),
            bot_token: "test-token".to_owned(),
            max_upload_bytes: 1,
        };

        let value = slack_api_post_form(
            http_client(),
            &config,
            "conversations.info",
            &[("channel", "C123456789".to_owned())],
        )
        .await
        .unwrap();

        assert_eq!(value.get("ok"), Some(&Value::Bool(true)));
        assert_eq!(attempts.load(Ordering::SeqCst), 2);
        server.abort();
    }

    #[tokio::test]
    async fn file_info_retries_recent_files_until_channel_membership_appears() {
        let attempts = Arc::new(AtomicUsize::new(0));
        let handler_attempts = attempts.clone();
        let created = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .unwrap()
            .as_secs();
        let app = axum::Router::new().route(
            "/files.info",
            axum::routing::post(move || {
                let attempt = handler_attempts.fetch_add(1, Ordering::SeqCst);
                async move {
                    let channels = if attempt < 2 {
                        Vec::<String>::new()
                    } else {
                        vec!["C123456789".to_owned()]
                    };
                    axum::Json(json!({
                        "ok": true,
                        "file": {
                            "id": "F123456789",
                            "created": created,
                            "channels": channels
                        }
                    }))
                }
            }),
        );
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let address = listener.local_addr().unwrap();
        let server = tokio::spawn(async move { axum::serve(listener, app).await.unwrap() });
        let config = SlackFileProxyConfig {
            api_url: format!("http://{address}"),
            bot_token: "test-token".to_owned(),
            max_upload_bytes: 1,
        };

        let file = slack_file_info_with_share_retry(
            http_client(),
            &config,
            "F123456789",
            "C123456789",
            &[Duration::ZERO; 4],
        )
        .await
        .unwrap();

        assert!(slack_file_in_channel(&file, "C123456789"));
        assert_eq!(attempts.load(Ordering::SeqCst), 3);
        server.abort();
    }

    #[test]
    fn file_share_retry_only_applies_to_recent_files_without_memberships() {
        let now = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .unwrap()
            .as_secs();
        assert!(slack_file_share_may_be_propagating(&json!({
            "created": now,
            "channels": []
        })));
        assert!(!slack_file_share_may_be_propagating(&json!({
            "created": now,
            "channels": ["C987654321"]
        })));
        assert!(!slack_file_share_may_be_propagating(&json!({
            "created": now.saturating_sub(SLACK_FILE_SHARE_PROPAGATION_WINDOW.as_secs() + 1),
            "channels": []
        })));
    }

    #[test]
    fn slack_rate_limit_delay_honors_retry_after_and_caps_it() {
        assert_eq!(
            slack_rate_limit_retry_delay(0, None),
            Duration::from_secs(1)
        );
        assert_eq!(
            slack_rate_limit_retry_delay(1, None),
            Duration::from_secs(2)
        );
        assert_eq!(
            slack_rate_limit_retry_delay(0, Some(30)),
            Duration::from_secs(30)
        );
        assert_eq!(
            slack_rate_limit_retry_delay(0, Some(600)),
            SLACK_RATE_LIMIT_MAX_DELAY
        );
    }

    #[test]
    fn channel_cache_entries_expire_after_five_minutes() {
        let fetched_at = Instant::now();
        let cached = CachedSlackValue::new(fetched_at, "channel");
        assert_eq!(cached.get_if_fresh(fetched_at), Some("channel"));
        assert_eq!(
            cached.get_if_fresh(fetched_at + SLACK_CHANNEL_CACHE_TTL),
            None
        );
    }

    #[test]
    fn public_channel_cache_serves_stale_data_while_refresh_is_deferred() {
        let fetched_at = Instant::now();
        let now = fetched_at + SLACK_CHANNEL_CACHE_TTL;
        let channel = test_channel(json!({
            "id": "C123456789",
            "is_private": false,
            "is_member": true
        }));
        let cache = SlackPublicChannelCacheState {
            channels: Some(CachedSlackValue::new(fetched_at, vec![channel])),
            retry_refresh_at: Some(now + SLACK_CHANNEL_REFRESH_RETRY_DELAY),
            refreshing: false,
        };

        assert_eq!(cache.stale_channels().unwrap()[0].id, "C123456789");
        assert!(!cache.can_refresh(now));
        assert!(cache.can_refresh(now + SLACK_CHANNEL_REFRESH_RETRY_DELAY));
    }

    #[tokio::test]
    async fn panicked_public_channel_refresh_clears_refreshing_state() {
        async fn panic_during_refresh() -> Result<Vec<SlackChannel>, ApiError> {
            panic!("simulated Slack channel refresh panic");
        }

        let cache = SlackPublicChannelCache::default();
        cache.lock().await.refreshing = true;
        let refresh = tokio::spawn(panic_during_refresh());

        assert!(
            await_slack_public_channel_refresh(refresh, &cache)
                .await
                .is_err()
        );
        let cache = cache.lock().await;
        assert!(!cache.refreshing);
        assert!(cache.retry_refresh_at.is_some());
    }

    #[test]
    fn proxy_channel_pagination_filters_before_slicing() {
        let query = SlackChannelsQuery {
            limit: Some(1),
            cursor: None,
            query: Some("a".to_owned()),
            history_only: true,
        };
        let (page, total_count, next_cursor) = paginate_slack_channels(
            vec![
                test_channel_item("C333333333", "Zulu", true),
                test_channel_item("G111111111", "Alpha private", true),
                test_channel_item("C222222222", "Beta", false),
            ],
            &query,
            1,
            0,
        );

        assert_eq!(page[0].id, "G111111111");
        assert_eq!(total_count, 1);
        assert_eq!(next_cursor, "");
    }

    #[test]
    fn proxy_channel_pagination_returns_a_next_cursor() {
        let query = SlackChannelsQuery {
            limit: Some(1),
            cursor: None,
            query: None,
            history_only: false,
        };
        let (page, total_count, next_cursor) = paginate_slack_channels(
            vec![
                test_channel_item("C222222222", "Beta", true),
                test_channel_item("C111111111", "Alpha", true),
            ],
            &query,
            1,
            0,
        );

        assert_eq!(page[0].id, "C111111111");
        assert_eq!(total_count, 2);
        assert_eq!(next_cursor, "1");
    }

    #[test]
    fn bot_channel_listing_requests_public_channels_only() {
        let form = slack_public_channels_form("cursor-1");
        let types: Vec<_> = form
            .iter()
            .filter(|(name, _)| *name == "types")
            .map(|(_, value)| value.as_str())
            .collect();
        assert_eq!(types, ["public_channel"]);
    }

    #[test]
    fn files_list_form_maps_proxy_query_to_slack_params() {
        let query = SlackFilesListQuery {
            channel_id: Some("C123456789".to_owned()),
            limit: Some(20),
            page: Some(3),
        };

        assert_eq!(
            slack_files_list_form("C123456789", &query),
            vec![
                ("channel", "C123456789".to_owned()),
                ("count", "20".to_owned()),
                ("page", "3".to_owned()),
            ]
        );
    }

    #[test]
    fn files_list_form_defaults_to_capped_first_page() {
        let query = SlackFilesListQuery {
            channel_id: Some("C123456789".to_owned()),
            limit: None,
            page: None,
        };

        assert_eq!(
            slack_files_list_form("C123456789", &query),
            vec![
                ("channel", "C123456789".to_owned()),
                ("count", DEFAULT_SLACK_FILES_LIST_LIMIT.to_string()),
                ("page", "1".to_owned()),
            ]
        );
    }

    #[test]
    fn channel_members_form_maps_proxy_query_to_slack_params() {
        let query = SlackChannelMembersQuery {
            limit: Some(500),
            cursor: Some("cursor-1".to_owned()),
        };

        assert_eq!(
            slack_channel_members_form("C123456789", &query),
            vec![
                ("channel", "C123456789".to_owned()),
                ("limit", "500".to_owned()),
                ("cursor", "cursor-1".to_owned()),
            ]
        );
    }

    #[test]
    fn files_list_has_more_reads_legacy_paging() {
        assert!(slack_files_list_has_more(&json!({
            "paging": {"page": 1, "pages": 2}
        })));
        assert!(!slack_files_list_has_more(&json!({
            "paging": {"page": 2, "pages": 2}
        })));
    }

    #[test]
    fn validates_files_list_query() {
        validate_slack_files_list_query(&SlackFilesListQuery {
            channel_id: Some("C123456789".to_owned()),
            limit: Some(200),
            page: Some(1),
        })
        .unwrap();

        assert!(matches!(
            validate_slack_files_list_query(&SlackFilesListQuery {
                channel_id: None,
                limit: Some(20),
                page: None,
            })
            .unwrap_err(),
            ApiError::BadRequest(_)
        ));
        assert!(matches!(
            validate_slack_files_list_query(&SlackFilesListQuery {
                channel_id: Some("C123456789".to_owned()),
                limit: Some(201),
                page: None,
            })
            .unwrap_err(),
            ApiError::BadRequest(_)
        ));
        assert!(matches!(
            validate_slack_files_list_query(&SlackFilesListQuery {
                channel_id: Some("C123456789".to_owned()),
                limit: Some(20),
                page: Some(0),
            })
            .unwrap_err(),
            ApiError::BadRequest(_)
        ));
    }

    #[test]
    fn validates_channel_members_query() {
        validate_slack_channel_members_query(&SlackChannelMembersQuery {
            limit: Some(1000),
            cursor: Some("cursor-1".to_owned()),
        })
        .unwrap();

        assert!(matches!(
            validate_slack_channel_members_query(&SlackChannelMembersQuery {
                limit: Some(1001),
                cursor: None,
            })
            .unwrap_err(),
            ApiError::BadRequest(_)
        ));
        assert!(matches!(
            validate_slack_channel_members_query(&SlackChannelMembersQuery {
                limit: Some(10),
                cursor: Some("\n".to_owned()),
            })
            .unwrap_err(),
            ApiError::BadRequest(_)
        ));
    }

    #[tokio::test]
    async fn user_email_reads_users_info_profile() {
        let app = axum::Router::new().route(
            "/users.info",
            axum::routing::post(
                |axum::Form(form): axum::Form<HashMap<String, String>>| async move {
                    let profile = match form["user"].as_str() {
                        "U123456789" => json!({"email": "person@example.com"}),
                        _ => json!({}),
                    };
                    axum::Json(json!({"ok": true, "user": {"profile": profile}}))
                },
            ),
        );
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let address = listener.local_addr().unwrap();
        let server = tokio::spawn(async move { axum::serve(listener, app).await.unwrap() });
        let config = SlackFileProxyConfig {
            api_url: format!("http://{address}"),
            bot_token: "test-token".to_owned(),
            max_upload_bytes: 1,
        };

        assert_eq!(
            slack_user_email(http_client(), &config, "U123456789")
                .await
                .unwrap()
                .as_deref(),
            Some("person@example.com")
        );
        assert_eq!(
            slack_user_email(http_client(), &config, "U987654321")
                .await
                .unwrap(),
            None
        );
        server.abort();
    }

    #[tokio::test]
    async fn user_profile_reads_users_profile_get_with_labels() {
        let app = axum::Router::new().route(
            "/users.profile.get",
            axum::routing::post(
                |axum::Form(form): axum::Form<HashMap<String, String>>| async move {
                    let include_labels = form.get("include_labels").map(String::as_str);
                    let fields = if include_labels == Some("true") {
                        json!({"Xf01": {"value": "Lead Name", "alt": "", "label": "Manager"}})
                    } else {
                        json!({"Xf01": {"value": "Lead Name", "alt": ""}})
                    };
                    axum::Json(json!({
                        "ok": true,
                        "profile": {
                            "email": "person@example.com",
                            "fields": fields,
                        }
                    }))
                },
            ),
        );
        let (config, server) = spawn_slack_api(app).await;

        let with_labels = slack_user_profile(http_client(), &config, "U123456789", true)
            .await
            .unwrap();
        assert_eq!(with_labels["fields"]["Xf01"]["label"], "Manager");
        assert_eq!(with_labels["fields"]["Xf01"]["value"], "Lead Name");

        let without_labels = slack_user_profile(http_client(), &config, "U123456789", false)
            .await
            .unwrap();
        assert!(without_labels["fields"]["Xf01"].get("label").is_none());

        server.abort();
    }

    async fn spawn_slack_api(
        app: axum::Router,
    ) -> (SlackFileProxyConfig, tokio::task::JoinHandle<()>) {
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let address = listener.local_addr().unwrap();
        let server = tokio::spawn(async move { axum::serve(listener, app).await.unwrap() });
        let config = SlackFileProxyConfig {
            api_url: format!("http://{address}"),
            bot_token: "test-token".to_owned(),
            max_upload_bytes: 1,
        };
        (config, server)
    }

    #[tokio::test]
    async fn user_info_returns_slack_user_object() {
        let app = axum::Router::new().route(
            "/users.info",
            axum::routing::post(
                |axum::Form(form): axum::Form<HashMap<String, String>>| async move {
                    match form["user"].as_str() {
                        "U123456789" => axum::Json(json!({
                            "ok": true,
                            "user": {"id": "U123456789", "name": "person"}
                        })),
                        _ => axum::Json(json!({"ok": false, "error": "user_not_found"})),
                    }
                },
            ),
        );
        let (config, server) = spawn_slack_api(app).await;

        assert_eq!(
            slack_user_info(http_client(), &config, "U123456789")
                .await
                .unwrap(),
            json!({"id": "U123456789", "name": "person"})
        );
        assert!(matches!(
            slack_user_info(http_client(), &config, "U987654321").await.unwrap_err(),
            ApiError::BadRequest(message) if message == "Slack users.info failed: user_not_found"
        ));
        server.abort();
    }

    #[tokio::test]
    async fn avatars_are_looked_up_in_the_background_and_reused() {
        use std::sync::{
            Arc,
            atomic::{AtomicBool, AtomicUsize, Ordering},
        };

        const PICTURE: &str = "https://avatars.slack-edge.com/2026-01-01/1_abc_192.png";
        const NEWER: &str = "https://ca.slack-edge.com/T1-U1-abc-192";
        let calls = Arc::new(AtomicUsize::new(0));
        let changed = Arc::new(AtomicBool::new(false));
        let release = Arc::new(tokio::sync::Semaphore::new(0));
        let state = (calls.clone(), changed.clone(), release.clone());
        let app = axum::Router::new().route(
            "/users.info",
            axum::routing::post(
                move |axum::Form(form): axum::Form<HashMap<String, String>>| async move {
                    let (calls, changed, release) = state;
                    calls.fetch_add(1, Ordering::SeqCst);
                    // Slack answers nobody until the test lets it.
                    release.acquire().await.unwrap().forget();
                    axum::Json(match form["user"].as_str() {
                        "UAVATAR01" if changed.load(Ordering::SeqCst) => {
                            json!({"ok": true, "user": {"profile": {"image_192": NEWER}}})
                        }
                        "UAVATAR01" => {
                            json!({"ok": true, "user": {"profile": {"image_192": PICTURE}}})
                        }
                        "UAVATAR02" => json!({"ok": true, "user": {"profile": {}}}),
                        _ => json!({"ok": false, "error": "user_not_found"}),
                    })
                },
            ),
        );
        let (config, server) = spawn_slack_api(app).await;
        let config: &'static SlackFileProxyConfig = Box::leak(Box::new(config));
        let start = Instant::now();
        let settle = async |expected: usize| {
            while calls.load(Ordering::SeqCst) < expected {
                tokio::time::sleep(Duration::from_millis(5)).await;
            }
            release.add_permits(1);
            // The answer still has to travel back to the lookup.
            tokio::time::sleep(Duration::from_millis(100)).await;
        };

        // A read never waits, and repeated reads share the one pending lookup.
        for _ in 0..3 {
            assert_eq!(cached_avatar_url(config, "UAVATAR01", start), None);
        }
        settle(1).await;
        for _ in 0..3 {
            let url = cached_avatar_url(config, "UAVATAR01", start);
            assert_eq!(url.as_deref(), Some(PICTURE));
        }

        // An hour later the old picture stays until the new one arrives.
        changed.store(true, Ordering::SeqCst);
        let later = start + SLACK_AVATAR_CACHE_TTL;
        for _ in 0..3 {
            let url = cached_avatar_url(config, "UAVATAR01", later);
            assert_eq!(url.as_deref(), Some(PICTURE));
        }
        settle(2).await;
        let url = cached_avatar_url(config, "UAVATAR01", later);
        assert_eq!(url.as_deref(), Some(NEWER));

        // No picture and a failed lookup are both remembered. The failure is
        // tried again after the shorter delay.
        for (user, expected) in [("UAVATAR02", 3), ("UAVATAR03", 4)] {
            assert_eq!(cached_avatar_url(config, user, start), None);
            settle(expected).await;
            assert_eq!(cached_avatar_url(config, user, start), None);
        }
        let retry = start + SLACK_AVATAR_RETRY_DELAY;
        assert_eq!(cached_avatar_url(config, "UAVATAR02", retry), None);
        assert_eq!(cached_avatar_url(config, "UAVATAR03", retry), None);
        settle(5).await;

        // Anything but a Slack user ID never reaches Slack.
        assert_eq!(cached_avatar_url(config, "person@example.com", start), None);
        tokio::time::sleep(Duration::from_millis(50)).await;
        assert_eq!(calls.load(Ordering::SeqCst), 5);
        server.abort();
    }

    #[test]
    fn avatars_come_only_from_slack_image_hosts() {
        let avatar = |url: &str| slack_hosted_avatar(&json!({"profile": {"image_192": url}}));
        for url in [
            "https://avatars.slack-edge.com/2026-01-01/1_abc_192.png",
            "https://ca.slack-edge.com/T1-U1-abc-192",
            "https://a.slack-edge.com/80588/img/avatars/ava_0001-192.png",
        ] {
            assert_eq!(avatar(url).as_deref(), Some(url));
        }
        for url in [
            "",
            "avatars.slack-edge.com/1.png",
            "http://avatars.slack-edge.com/1.png",
            "https://avatars.slack-edge.com:8443/1.png",
            "https://user:secret@avatars.slack-edge.com/1.png",
            "https://b.slack-edge.com/1.png",
            "https://slack-edge.com/1.png",
            "https://avatars.slack-edge.com.example.com/1.png",
            "https://secure.gravatar.com/avatar/1.jpg?d=https%3A%2F%2Fa.slack-edge.com%2F1.png",
        ] {
            assert_eq!(avatar(url), None, "{url}");
        }
        for user in [json!({}), json!({"profile": {"image_192": null}})] {
            assert_eq!(slack_hosted_avatar(&user), None);
        }
    }

    #[tokio::test]
    async fn users_list_passes_pagination_through() {
        let app = axum::Router::new().route(
            "/users.list",
            axum::routing::post(
                |axum::Form(form): axum::Form<HashMap<String, String>>| async move {
                    assert_eq!(form["limit"], "200");
                    assert_eq!(form["cursor"], "cursor-1");
                    axum::Json(json!({
                        "ok": true,
                        "members": [{"id": "U123456789"}],
                        "response_metadata": {"next_cursor": "cursor-2"}
                    }))
                },
            ),
        );
        let (config, server) = spawn_slack_api(app).await;
        let query = SlackUsersQuery {
            limit: Some(200),
            cursor: Some("cursor-1".to_owned()),
        };

        let value = slack_users_list(http_client(), &config, &query)
            .await
            .unwrap();
        assert_eq!(value["members"], json!([{"id": "U123456789"}]));
        assert_eq!(value["response_metadata"]["next_cursor"], "cursor-2");
        server.abort();
    }

    #[test]
    fn users_list_form_omits_empty_params() {
        let query = SlackUsersQuery {
            limit: None,
            cursor: None,
        };
        assert!(slack_users_list_form(&query).is_empty());
    }

    #[test]
    fn validates_users_query() {
        validate_slack_users_query(&SlackUsersQuery {
            limit: Some(1000),
            cursor: Some("cursor-1".to_owned()),
        })
        .unwrap();
        for query in [
            SlackUsersQuery {
                limit: Some(0),
                cursor: None,
            },
            SlackUsersQuery {
                limit: Some(1001),
                cursor: None,
            },
            SlackUsersQuery {
                limit: None,
                cursor: Some("bad\ncursor".to_owned()),
            },
        ] {
            assert!(matches!(
                validate_slack_users_query(&query).unwrap_err(),
                ApiError::BadRequest(_)
            ));
        }
    }

    #[tokio::test]
    async fn permalink_reads_chat_get_permalink() {
        let app = axum::Router::new().route(
            "/chat.getPermalink",
            axum::routing::post(
                |axum::Form(form): axum::Form<HashMap<String, String>>| async move {
                    assert_eq!(form["channel"], "C123456789");
                    assert_eq!(form["message_ts"], "1700000000.000001");
                    axum::Json(json!({
                        "ok": true,
                        "channel": "C123456789",
                        "permalink": "https://example.slack.com/archives/C123456789/p1700000000000001"
                    }))
                },
            ),
        );
        let (config, server) = spawn_slack_api(app).await;

        assert_eq!(
            slack_message_permalink(http_client(), &config, "C123456789", "1700000000.000001")
                .await
                .unwrap(),
            "https://example.slack.com/archives/C123456789/p1700000000000001"
        );
        server.abort();
    }

    #[tokio::test]
    async fn reactions_treat_existing_state_as_noop() {
        let app = axum::Router::new()
            .route(
                "/reactions.add",
                axum::routing::post(
                    |axum::Form(form): axum::Form<HashMap<String, String>>| async move {
                        assert_eq!(form["channel"], "C123456789");
                        assert_eq!(form["timestamp"], "1700000000.000001");
                        match form["name"].as_str() {
                            "eyes" => axum::Json(json!({"ok": true})),
                            "done" => axum::Json(json!({"ok": false, "error": "already_reacted"})),
                            _ => axum::Json(json!({"ok": false, "error": "invalid_name"})),
                        }
                    },
                ),
            )
            .route(
                "/reactions.remove",
                axum::routing::post(
                    |axum::Form(form): axum::Form<HashMap<String, String>>| async move {
                        match form["name"].as_str() {
                            "eyes" => axum::Json(json!({"ok": true})),
                            _ => axum::Json(json!({"ok": false, "error": "no_reaction"})),
                        }
                    },
                ),
            );
        let (config, server) = spawn_slack_api(app).await;
        let react = |action, name: &'static str| {
            slack_reaction(
                http_client(),
                &config,
                action,
                "C123456789",
                "1700000000.000001",
                name,
            )
        };

        assert!(react(SlackReactionAction::Add, "eyes").await.unwrap());
        assert!(!react(SlackReactionAction::Add, "done").await.unwrap());
        assert!(matches!(
            react(SlackReactionAction::Add, "nope").await.unwrap_err(),
            ApiError::BadRequest(message) if message == "Slack reactions.add failed: invalid_name"
        ));
        assert!(react(SlackReactionAction::Remove, "eyes").await.unwrap());
        assert!(!react(SlackReactionAction::Remove, "done").await.unwrap());
        server.abort();
    }

    #[test]
    fn normalizes_slack_reaction_names() {
        assert_eq!(normalize_slack_reaction_name("eyes").unwrap(), "eyes");
        assert_eq!(normalize_slack_reaction_name(":+1:").unwrap(), "+1");
        assert_eq!(
            normalize_slack_reaction_name("wave::skin-tone-2").unwrap(),
            "wave::skin-tone-2"
        );
        for name in ["", "::", "two words", "a/b", "a\nb"] {
            assert!(matches!(
                normalize_slack_reaction_name(name).unwrap_err(),
                ApiError::BadRequest(_)
            ));
        }
    }

    #[tokio::test]
    async fn permalink_requires_history_and_reactions_require_upload() {
        // A private channel ID used only by this test: channel metadata is
        // cached process-wide by ID.
        const CHANNEL: &str = "G555555555";
        const TS: &str = "1700000000.000001";
        let slack_calls = Arc::new(AtomicUsize::new(0));
        let counted = |calls: Arc<AtomicUsize>, body: Value| {
            axum::routing::post(move || {
                calls.fetch_add(1, Ordering::SeqCst);
                let body = body.clone();
                async move { axum::Json(body) }
            })
        };
        let app = axum::Router::new()
            .route(
                "/conversations.info",
                axum::routing::post(|| async {
                    axum::Json(json!({
                        "ok": true,
                        "channel": {"id": CHANNEL, "is_private": true, "is_member": true}
                    }))
                }),
            )
            .route(
                "/chat.getPermalink",
                counted(
                    slack_calls.clone(),
                    json!({"ok": true, "permalink": "https://example.slack.com/p1"}),
                ),
            )
            .route(
                "/reactions.add",
                counted(slack_calls.clone(), json!({"ok": true})),
            )
            .route(
                "/reactions.remove",
                counted(slack_calls.clone(), json!({"ok": true})),
            );
        let (config, server) = spawn_slack_api(app).await;
        let claims = |upload: &[&str], history: &[&str]| SlackFileProxyClaims {
            slack: SlackProxyClaims {
                upload_channels: upload.iter().map(|id| (*id).to_owned()).collect(),
                // Download never grants either operation.
                download_channels: vec![CHANNEL.to_owned()],
                history_channels: history.iter().map(|id| (*id).to_owned()).collect(),
            },
        };
        let permalink = |claims: SlackFileProxyClaims| {
            let config = &config;
            async move {
                authorized_slack_message_permalink(&claims, http_client(), config, CHANNEL, TS)
                    .await
            }
        };
        let react = |claims: SlackFileProxyClaims, action| {
            let config = &config;
            async move {
                authorized_slack_reaction(
                    &claims,
                    http_client(),
                    config,
                    action,
                    CHANNEL,
                    TS,
                    "eyes",
                )
                .await
            }
        };

        // No channel grant: everything is forbidden before Slack is called.
        assert!(matches!(
            permalink(claims(&[], &[])).await.unwrap_err(),
            ApiError::Forbidden(_)
        ));
        for action in [SlackReactionAction::Add, SlackReactionAction::Remove] {
            assert!(matches!(
                react(claims(&[], &[]), action).await.unwrap_err(),
                ApiError::Forbidden(_)
            ));
        }

        // History grants permalinks but not reactions.
        assert_eq!(
            permalink(claims(&[], &[CHANNEL])).await.unwrap(),
            "https://example.slack.com/p1"
        );
        for action in [SlackReactionAction::Add, SlackReactionAction::Remove] {
            assert!(matches!(
                react(claims(&[], &[CHANNEL]), action).await.unwrap_err(),
                ApiError::Forbidden(_)
            ));
        }

        // Upload grants reactions but not permalinks.
        assert!(matches!(
            permalink(claims(&[CHANNEL], &[])).await.unwrap_err(),
            ApiError::Forbidden(_)
        ));
        for action in [SlackReactionAction::Add, SlackReactionAction::Remove] {
            assert!(react(claims(&[CHANNEL], &[]), action).await.unwrap());
        }

        // Only the three authorized operations reached Slack.
        assert_eq!(slack_calls.load(Ordering::SeqCst), 3);
        server.abort();
    }

    #[test]
    fn proxy_routes_do_not_conflict() {
        // axum panics while registering overlapping routes.
        let _ = slack_proxy_router();
    }

    #[tokio::test]
    async fn new_routes_require_jwt() {
        let message = Path(("C123456789".to_owned(), "1700000000.000001".to_owned()));
        assert!(matches!(
            get_slack_message_permalink(HeaderMap::new(), message).await,
            Err(ApiError::Unauthorized(_))
        ));
        let reaction = || {
            Path((
                "C123456789".to_owned(),
                "1700000000.000001".to_owned(),
                "eyes".to_owned(),
            ))
        };
        assert!(matches!(
            add_slack_reaction(HeaderMap::new(), reaction()).await,
            Err(ApiError::Unauthorized(_))
        ));
        assert!(matches!(
            remove_slack_reaction(HeaderMap::new(), reaction()).await,
            Err(ApiError::Unauthorized(_))
        ));
        assert!(matches!(
            get_slack_user(HeaderMap::new(), Path("U123456789".to_owned())).await,
            Err(ApiError::Unauthorized(_))
        ));
        assert!(matches!(
            get_slack_user_profile(
                HeaderMap::new(),
                Path("U123456789".to_owned()),
                Query(SlackUserProfileQuery {
                    include_labels: None,
                }),
            )
            .await,
            Err(ApiError::Unauthorized(_))
        ));
        let query = Query(SlackUsersQuery {
            limit: None,
            cursor: None,
        });
        assert!(matches!(
            get_slack_users(HeaderMap::new(), query).await,
            Err(ApiError::Unauthorized(_))
        ));
    }

    #[test]
    fn validates_slack_user_id() {
        validate_slack_user_id("U123456789").unwrap();
        validate_slack_user_id("W123456789").unwrap();
        for user_id in ["", "U123", "C123456789", "u123456789", "U12345678/"] {
            assert!(matches!(
                validate_slack_user_id(user_id).unwrap_err(),
                ApiError::BadRequest(_)
            ));
        }
    }

    #[tokio::test]
    async fn user_email_requires_jwt() {
        let result = get_slack_user_email(HeaderMap::new(), Path("U123456789".to_owned())).await;

        assert!(matches!(result, Err(ApiError::Unauthorized(_))));
    }

    #[tokio::test]
    async fn file_info_authorizes_before_reading_slack_config() {
        let headers = HeaderMap::new();
        let result =
            authorized_slack_file_info(&headers, http_client(), "F123456789", "C123456789").await;

        assert!(matches!(result, Err(ApiError::Unauthorized(_))));
    }

    #[test]
    fn rejects_invalid_jwt_signature() {
        let token = test_jwt(
            b"secret",
            json!({
                "iss": crate::auth::SANDBOX_TOKEN_ISSUER,
                "sub": "prn_123",
                "aud": crate::auth::SANDBOX_TOKEN_AUDIENCE,
                "iat": 1_700_000_000i64,
                "exp": 4_102_444_800i64,
                "slack": {
                    "upload_channels": ["C123456789"],
                    "download_channels": ["C123456789"]
                }
            }),
        );
        assert!(matches!(
            crate::api_jwt::verify_hs256_jwt::<SlackFileProxyClaims>(
                &token,
                b"other-secret",
                "centaur-api",
                "centaur-console"
            )
            .unwrap_err(),
            ApiError::Unauthorized(_)
        ));
    }

    #[test]
    fn rejects_expired_jwt() {
        let token = test_jwt(
            b"secret",
            json!({
                "iss": crate::auth::SANDBOX_TOKEN_ISSUER,
                "sub": "prn_123",
                "aud": crate::auth::SANDBOX_TOKEN_AUDIENCE,
                "iat": 1i64,
                "exp": 1i64,
                "slack": {
                    "upload_channels": ["C123456789"],
                    "download_channels": ["C123456789"]
                }
            }),
        );
        assert!(matches!(
            crate::api_jwt::verify_hs256_jwt::<SlackFileProxyClaims>(
                &token,
                b"secret",
                "centaur-api",
                "centaur-console"
            )
            .unwrap_err(),
            ApiError::Unauthorized(_)
        ));
    }

    #[test]
    fn rejects_wrong_jwt_audience() {
        let token = test_jwt(
            b"secret",
            json!({
                "iss": "centaur-console",
                "sub": "user_123",
                "aud": "other-api",
                "iat": 1_700_000_000i64,
                "exp": 4_102_444_800i64,
                "slack": {
                    "upload_channels": ["C123456789"],
                    "download_channels": ["C123456789"]
                }
            }),
        );
        assert!(matches!(
            crate::api_jwt::verify_hs256_jwt::<SlackFileProxyClaims>(
                &token,
                b"secret",
                "centaur-api",
                "centaur-console"
            )
            .unwrap_err(),
            ApiError::Unauthorized(_)
        ));
    }

    #[test]
    fn accepts_jwt_audience_array() {
        let token = test_jwt(
            b"secret",
            json!({
                "iss": "centaur-console",
                "sub": "user_123",
                "aud": ["other-api", crate::auth::SANDBOX_TOKEN_AUDIENCE],
                "iat": 1_700_000_000i64,
                "exp": 4_102_444_800i64,
                "slack": {
                    "upload_channels": ["C123456789"],
                    "download_channels": ["C123456789"]
                }
            }),
        );
        let config = SandboxJwtConfig::new(
            "secret",
            crate::auth::SANDBOX_TOKEN_AUDIENCE,
            crate::auth::SANDBOX_TOKEN_ISSUER,
        )
        .unwrap();
        let claims = verify_sandbox_token(&token, &config).unwrap();
        assert_eq!(claims.slack.upload_channels, ["C123456789"]);
        assert_eq!(claims.slack.download_channels, ["C123456789"]);
    }

    #[test]
    fn rejects_missing_standard_jwt_claims() {
        let token = test_jwt(
            b"secret",
            json!({
                "aud": "centaur-api",
                "exp": 4_102_444_800i64,
                "slack": {
                    "upload_channels": ["C123456789"],
                    "download_channels": ["C123456789"]
                }
            }),
        );
        assert!(matches!(
            crate::api_jwt::verify_hs256_jwt::<SlackFileProxyClaims>(
                &token,
                b"secret",
                "centaur-api",
                "centaur-console"
            )
            .unwrap_err(),
            ApiError::Unauthorized(_)
        ));
    }

    #[test]
    fn extracts_channels_from_file_metadata() {
        let file = json!({
            "channels": ["C111111111"],
            "groups": ["G111111111"],
            "ims": ["D111111111"],
            "shares": {
                "public": {
                    "C222222222": [{"ts": "1.000001"}]
                },
                "private": {
                    "G222222222": [{"ts": "1.000002"}]
                }
            }
        });
        let channels = slack_file_channel_ids(&file);
        assert!(channels.contains("C111111111"));
        assert!(channels.contains("G111111111"));
        assert!(channels.contains("D111111111"));
        assert!(channels.contains("C222222222"));
        assert!(channels.contains("G222222222"));
    }

    #[test]
    fn upload_requires_content_length() {
        let headers = HeaderMap::new();
        assert!(matches!(
            content_length(&headers).unwrap_err(),
            ApiError::BadRequest(_)
        ));

        let mut headers = HeaderMap::new();
        headers.insert(header::CONTENT_LENGTH, "42".parse().unwrap());
        assert_eq!(content_length(&headers).unwrap(), 42);
    }

    #[test]
    fn rejects_wrong_jwt_issuer() {
        let token = test_jwt(
            b"secret",
            json!({
                "iss": "other-issuer",
                "sub": "user_123",
                "aud": "centaur-api",
                "iat": 1_700_000_000i64,
                "exp": 4_102_444_800i64,
                "slack": {
                    "upload_channels": ["C123456789"],
                    "download_channels": ["C123456789"]
                }
            }),
        );
        assert!(matches!(
            crate::api_jwt::verify_hs256_jwt::<SlackFileProxyClaims>(
                &token,
                b"secret",
                "centaur-api",
                "centaur-console"
            )
            .unwrap_err(),
            ApiError::Unauthorized(_)
        ));
    }

    #[test]
    fn only_slack_file_urls_get_the_bot_token() {
        for url in [
            "https://files.slack.com/files-pri/T1-F1/download/report.pdf",
            "https://files.slack.com:443/files-pri/T1-F1/report.pdf",
            "https://files.slack-gov.com/files-pri/T1-F1/download/report.pdf",
        ] {
            assert!(is_slack_file_url(url), "{url}");
        }
        for url in [
            "https://example.com/files-pri/T1-F1/report.pdf",
            "http://files.slack.com/files-pri/T1-F1/report.pdf",
            "https://files.slack.com:8443/files-pri/T1-F1/report.pdf",
            "https://files.slack.com.example.com/report.pdf",
            "https://files.slack.com@example.com/report.pdf",
            "https://slack.com/api/auth.test",
            "https://other.files.slack.com/report.pdf",
            "files.slack.com/report.pdf",
            "",
        ] {
            assert!(!is_slack_file_url(url), "{url}");
        }
    }

    #[test]
    fn detects_unexpected_html_download_body() {
        assert!(upstream_body_is_unexpected_html(
            Some("text/html; charset=utf-8"),
            Some("image/png"),
        ));
        assert!(upstream_body_is_unexpected_html(Some("TEXT/HTML"), None));
        assert!(!upstream_body_is_unexpected_html(
            Some("text/html"),
            Some("text/html"),
        ));
        assert!(!upstream_body_is_unexpected_html(
            Some("image/png"),
            Some("image/png"),
        ));
        assert!(!upstream_body_is_unexpected_html(None, Some("image/png")));
    }

    #[test]
    fn validates_content_type() {
        validate_content_type("application/pdf").unwrap();
        validate_content_type("text/plain; charset=utf-8").unwrap();
        for content_type in ["", " ", "a\nb", "a\rb", "a\0b"] {
            assert!(matches!(
                validate_content_type(content_type).unwrap_err(),
                ApiError::BadRequest(_)
            ));
        }
    }

    #[tokio::test]
    async fn a_missing_upload_receipt_is_distinct_from_a_rejected_request() {
        for result in [
            Ok(Ok(json!({"ok":true,"files":[{"id":"F000000000"}]}))),
            Ok(Ok(json!({"ok":true,"files":[]}))),
            Ok(Err("internal_error".to_owned())),
            Ok(Err("fatal_error".to_owned())),
            Err(ApiError::Internal("private detail".to_owned())),
        ] {
            let response = upload_receipt("F123456789", result)
                .unwrap_err()
                .into_response();
            assert_eq!(response.status(), axum::http::StatusCode::CONFLICT);
            let bytes = axum::body::to_bytes(response.into_body(), usize::MAX)
                .await
                .unwrap();
            let body: Value = serde_json::from_slice(&bytes).unwrap();
            assert_eq!(body["code"], "slack_upload_unconfirmed");
            assert!(!body.to_string().contains("private detail"));
        }
        assert!(matches!(
            upload_receipt("F123456789", Ok(Err("channel_not_found".to_owned()))),
            Err(ApiError::BadRequest(_))
        ));
    }

    #[tokio::test]
    async fn upload_requires_valid_ticket_byte_status_and_matching_completion() {
        let app = axum::Router::new()
            .route(
                "/files.getUploadURLExternal",
                axum::routing::post(|| async {
                    axum::Json(json!({"ok": true, "file_id": "", "upload_url": "unused"}))
                }),
            )
            .route(
                "/bytes",
                axum::routing::post(|| async { axum::http::StatusCode::NO_CONTENT }),
            )
            .route(
                "/files.completeUploadExternal",
                axum::routing::post(|| async {
                    axum::Json(json!({"ok": true, "files": [{"id": "F123456789"}]}))
                }),
            );
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let address = listener.local_addr().unwrap();
        let server = tokio::spawn(async move { axum::serve(listener, app).await.unwrap() });
        let config = SlackFileProxyConfig {
            api_url: format!("http://{address}"),
            bot_token: "test-token".to_owned(),
            max_upload_bytes: 1,
        };
        let client = http_client();
        let ticket = get_upload_url(client, &config, "x", 1, None, None).await;
        let bytes = upload_file_bytes(
            client,
            &format!("{}/bytes", config.api_url),
            Body::from("x"),
            1,
            None,
        )
        .await;
        let complete =
            |file_id| complete_upload(client, &config, file_id, "C123456789", None, "x", None);
        let wrong = complete("F987654321").await;
        let matched = complete("F123456789").await;
        server.abort();

        assert!(ticket.is_err(), "no bytes should be sent without a file ID");
        assert!(
            bytes.is_err(),
            "Slack requires HTTP 200 for the byte upload"
        );
        assert!(wrong.is_err(), "completion must match the issued file ID");
        assert_eq!(matched.unwrap(), json!({"id": "F123456789"}));
    }

    #[test]
    fn upload_url_form_includes_alt_text_and_snippet_type() {
        let form = slack_get_upload_url_form("notes.txt", 42, Some("Release notes"), Some("text"));
        assert_eq!(
            form,
            vec![
                ("filename", "notes.txt".to_owned()),
                ("length", "42".to_owned()),
                ("alt_txt", "Release notes".to_owned()),
                ("snippet_type", "text".to_owned()),
            ]
        );

        let form = slack_get_upload_url_form("notes.txt", 42, None, None);
        assert_eq!(
            form,
            vec![
                ("filename", "notes.txt".to_owned()),
                ("length", "42".to_owned()),
            ]
        );
    }

    #[test]
    fn validates_slack_channel_history_query() {
        validate_slack_channel_history_query(&SlackChannelHistoryQuery {
            latest: Some("1700000000.000002".to_owned()),
            oldest: Some("0".to_owned()),
            inclusive: Some(true),
            include_all_metadata: Some(true),
            limit: Some(999),
            cursor: Some("next_cursor".to_owned()),
        })
        .unwrap();

        assert!(matches!(
            validate_slack_channel_history_query(&SlackChannelHistoryQuery {
                latest: None,
                oldest: None,
                inclusive: None,
                include_all_metadata: None,
                limit: Some(1000),
                cursor: None,
            })
            .unwrap_err(),
            ApiError::BadRequest(_)
        ));
        assert!(matches!(
            validate_slack_channel_history_query(&SlackChannelHistoryQuery {
                latest: Some("not-a-ts".to_owned()),
                oldest: None,
                inclusive: None,
                include_all_metadata: None,
                limit: None,
                cursor: None,
            })
            .unwrap_err(),
            ApiError::BadRequest(_)
        ));
        assert!(matches!(
            validate_slack_channel_history_query(&SlackChannelHistoryQuery {
                latest: None,
                oldest: None,
                inclusive: None,
                include_all_metadata: None,
                limit: None,
                cursor: Some("bad\ncursor".to_owned()),
            })
            .unwrap_err(),
            ApiError::BadRequest(_)
        ));
    }

    #[test]
    fn channel_history_form_omits_empty_query_params() {
        let form = slack_channel_history_form(
            "C123456789",
            &SlackChannelHistoryQuery {
                latest: Some("1700000000.000002".to_owned()),
                oldest: None,
                inclusive: Some(false),
                include_all_metadata: Some(true),
                limit: Some(15),
                cursor: None,
            },
        );
        assert_eq!(
            form,
            vec![
                ("channel", "C123456789".to_owned()),
                ("latest", "1700000000.000002".to_owned()),
                ("inclusive", "false".to_owned()),
                ("include_all_metadata", "true".to_owned()),
                ("limit", "15".to_owned()),
            ]
        );
    }

    #[test]
    fn thread_replies_form_includes_thread_ts() {
        let form = slack_thread_replies_form(
            "C123456789",
            "1700000000.000001",
            &SlackChannelHistoryQuery {
                latest: None,
                oldest: Some("0".to_owned()),
                inclusive: Some(true),
                include_all_metadata: None,
                limit: Some(25),
                cursor: Some("next".to_owned()),
            },
        );
        assert_eq!(
            form,
            vec![
                ("channel", "C123456789".to_owned()),
                ("oldest", "0".to_owned()),
                ("inclusive", "true".to_owned()),
                ("limit", "25".to_owned()),
                ("cursor", "next".to_owned()),
                ("ts", "1700000000.000001".to_owned()),
            ]
        );
    }

    #[tokio::test]
    async fn history_and_replies_include_requested_channel() {
        let app = axum::Router::new()
            .route(
                "/conversations.history",
                axum::routing::post(
                    |axum::Form(form): axum::Form<HashMap<String, String>>| async move {
                        assert_eq!(form["channel"], "C123456789");
                        axum::Json(json!({
                            "ok": true,
                            "messages": [{"ts": "1700000000.000001", "text": "report"}],
                            "has_more": true,
                            "pin_count": 2,
                            "response_metadata": {"next_cursor": "next"}
                        }))
                    },
                ),
            )
            .route(
                "/conversations.replies",
                axum::routing::post(
                    |axum::Form(form): axum::Form<HashMap<String, String>>| async move {
                        assert_eq!(form["channel"], "G123456789");
                        assert_eq!(form["ts"], "1700000000.000001");
                        axum::Json(json!({"ok": true, "messages": [], "has_more": false}))
                    },
                ),
            );
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let address = listener.local_addr().unwrap();
        let server = tokio::spawn(async move { axum::serve(listener, app).await.unwrap() });
        let config = SlackFileProxyConfig {
            api_url: format!("http://{address}"),
            bot_token: "test-token".to_owned(),
            max_upload_bytes: 1,
        };
        let query = serde_json::from_value(json!({})).unwrap();

        let history = slack_channel_history(http_client(), &config, "C123456789", &query)
            .await
            .unwrap();
        assert_eq!(
            serde_json::to_value(history).unwrap(),
            json!({
                "ok": true,
                "channel_id": "C123456789",
                "messages": [{"ts": "1700000000.000001", "text": "report"}],
                "has_more": true,
                "pin_count": 2,
                "response_metadata": {"next_cursor": "next"}
            })
        );

        let replies = slack_thread_replies(
            http_client(),
            &config,
            "G123456789",
            "1700000000.000001",
            &query,
        )
        .await
        .unwrap();
        assert_eq!(
            serde_json::to_value(replies).unwrap(),
            json!({
                "ok": true,
                "channel_id": "G123456789",
                "messages": [],
                "has_more": false
            })
        );
        server.abort();
    }

    #[tokio::test]
    async fn history_and_replies_preserve_upstream_errors() {
        let app = axum::Router::new()
            .route(
                "/conversations.history",
                axum::routing::post(|| async {
                    axum::Json(json!({"ok": false, "error": "channel_not_found"}))
                }),
            )
            .route(
                "/conversations.replies",
                axum::routing::post(|| async {
                    axum::Json(json!({"ok": false, "error": "thread_not_found"}))
                }),
            );
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let address = listener.local_addr().unwrap();
        let server = tokio::spawn(async move { axum::serve(listener, app).await.unwrap() });
        let config = SlackFileProxyConfig {
            api_url: format!("http://{address}"),
            bot_token: "test-token".to_owned(),
            max_upload_bytes: 1,
        };
        let query = serde_json::from_value(json!({})).unwrap();
        let history = slack_channel_history(http_client(), &config, "C123456789", &query)
            .await
            .unwrap_err();
        let replies = slack_thread_replies(
            http_client(),
            &config,
            "C123456789",
            "1700000000.000001",
            &query,
        )
        .await
        .unwrap_err();
        assert!(
            matches!(history, ApiError::BadRequest(message) if message == "Slack conversations.history failed: channel_not_found")
        );
        assert!(
            matches!(replies, ApiError::BadRequest(message) if message == "Slack conversations.replies failed: thread_not_found")
        );
        server.abort();
    }

    fn public_ai_huddle_canvas(file_id: &str, origin_channel: &str) -> Value {
        json!({
            "id": file_id,
            "name": "huddle-notes.html",
            "title": format!("Huddle notes: <#{origin_channel}|engineering>"),
            "title_blocks": [
                {
                    "type": "rich_text",
                    "elements": [
                        {
                            "type": "rich_text_section",
                            "elements": [
                                {"type": "text", "text": "Huddle notes: "},
                                {"type": "channel", "channel_id": origin_channel}
                            ]
                        }
                    ]
                }
            ],
            "mimetype": "application/vnd.slack-docs",
            "filetype": "quip",
            "mode": "quip",
            "is_huddle_canvas": true,
            "canvas_creator_id": "USLACKBOT",
            "is_public": true,
            "channels": [origin_channel],
            "groups": [],
            "ims": [],
            "shares": {
                "public": {
                    origin_channel: [{"ts": "1700000000.000100", "share_user_id": "USLACKBOT"}]
                }
            },
            "dm_mpdm_users_with_file_access": [
                {"user_id": "U111111111", "access": "write"}
            ]
        })
    }

    #[test]
    fn recognizes_slack_canvas_and_huddle_canvas_metadata() {
        assert!(is_slack_canvas(&json!({
            "mimetype": "application/vnd.slack-docs",
            "filetype": "quip"
        })));
        assert!(is_slack_canvas(&json!({
            "mimetype": "APPLICATION/VND.SLACK-DOCS",
            "filetype": "canvas"
        })));
        assert!(is_slack_canvas(&json!({
            "mimetype": "application/vnd.slack-docs",
            "mode": "quip"
        })));
        assert!(!is_slack_canvas(&json!({
            "mimetype": "application/vnd.slack-docs",
            "filetype": "text",
            "mode": "hosted"
        })));
        assert!(!is_slack_canvas(&json!({
            "mimetype": "application/pdf",
            "filetype": "quip"
        })));

        assert!(is_huddle_canvas(&json!({"is_huddle_canvas": true})));
        assert!(is_huddle_canvas(&json!({"huddle_summary_id": "SUM123"})));
        assert!(is_huddle_canvas(
            &json!({"huddle_transcript_file_id": "F123456789"})
        ));
        assert!(is_huddle_canvas(&json!({"huddle_date_start": 1700000000})));
        assert!(!is_huddle_canvas(&json!({
            "is_huddle_canvas": false,
            "huddle_summary_id": "",
            "huddle_transcript_file_id": "   ",
            "huddle_date_start": null
        })));
    }

    #[test]
    fn detects_slack_login_redirect_urls_and_login_html_bodies() {
        for blocked in [
            "https://slack.com/signin",
            "https://workspace.slack.com/files/T1/F1",
            "https://app.slack.com/client/T1/C1",
            "https://workspace.slack-gov.com/signin?redir=%2Ffiles",
            "https://files.slack.com/signin",
            "https://files.slack.com/files-pri/T1-F1/doc?redir=%2Ffiles",
        ] {
            let url = reqwest::Url::parse(blocked).unwrap();
            assert!(is_slack_login_redirect_url(&url), "{blocked}");
        }
        for allowed in [
            "https://files.slack.com/files-pri/T1-F1/download/canvas.html",
            "https://files.slack-gov.com/files-pri/T1-F1/download/canvas.html",
            "http://127.0.0.1:8080/canvas.html",
        ] {
            let url = reqwest::Url::parse(allowed).unwrap();
            assert!(!is_slack_login_redirect_url(&url), "{allowed}");
        }

        for login_html in [
            "<!doctype html><html><head><title>Sign in | Slack</title></head></html>",
            "<div data-qa=\"signin_button\">Sign in</div>",
            "<input data-qa=\"signin_email\" type=\"email\">",
            "<input data-qa='signin_password' type='password'>",
            "<form action=\"https://slack.com/signin\"></form>",
            "<form method=\"post\" action=\"https://workspace.slack-gov.com/signin?redir=%2Ffiles\"></form>",
            "<form action='/signin'></form>",
        ] {
            assert!(
                html_looks_like_slack_login_page(login_html.as_bytes()),
                "{login_html}"
            );
        }
        assert!(!html_looks_like_slack_login_page(
            b"<html><head><title>Huddle notes: #engineering</title></head><body><p>Agenda</p></body></html>"
        ));
    }

    #[test]
    fn allows_canvas_html_mentioning_slack_signin_urls() {
        for canvas_html in [
            "<html><head><title>Onboarding Notes</title></head><body><p>Go to <a href=\"https://slack.com/signin\">Sign in</a> or https://slack-gov.com/signin to join.</p></body></html>",
            "<form action=\"https://example.com/feedback\"><a href=\"https://slack.com/signin\">Sign in</a></form>",
            "<form data-action=\"https://slack.com/signin\" action=\"https://example.com/submit\"></form>",
        ] {
            assert!(
                !html_looks_like_slack_login_page(canvas_html.as_bytes()),
                "genuine canvas HTML should be allowed: {canvas_html}"
            );
        }
        for login_html in [
            "<html><head><title>Sign in | Slack</title></head><body></body></html>",
            "<input data-qa=\"signin_email\" type=\"email\">",
            "<form action=\"https://slack.com/signin\"></form>",
        ] {
            assert!(
                html_looks_like_slack_login_page(login_html.as_bytes()),
                "Slack login HTML should be rejected: {login_html}"
            );
        }
    }

    #[tokio::test]
    async fn canvas_download_streams_html_and_preserves_login_and_non_canvas_guards() {
        let large_canvas_body = format!(
            "<html><head><title>Huddle notes</title></head><body><p>{}</p></body></html>",
            "action-item ".repeat(1024)
        );
        let expected_large_body = large_canvas_body.clone();
        let app = axum::Router::new()
            .route(
                "/canvas-ok",
                axum::routing::get(move || {
                    let body = large_canvas_body.clone();
                    async move {
                        let half = body.len() / 2;
                        let part1 = axum::body::Bytes::from(body[..half].to_owned());
                        let part2 = axum::body::Bytes::from(body[half..].to_owned());
                        let stream = futures_util::stream::iter([
                            Ok::<_, std::io::Error>(part1),
                            Ok::<_, std::io::Error>(part2),
                        ]);
                        (
                            [(header::CONTENT_TYPE, "text/html; charset=utf-8")],
                            Body::from_stream(stream),
                        )
                    }
                }),
            )
            .route(
                "/canvas-login-redirect",
                axum::routing::get(|| async { axum::response::Redirect::temporary("/signin") }),
            )
            .route(
                "/canvas-redir-query",
                axum::routing::get(|| async {
                    axum::response::Redirect::temporary("/workspace?redir=%2Ffiles")
                }),
            )
            .route(
                "/signin",
                axum::routing::get(|| async {
                    (
                        [(header::CONTENT_TYPE, "text/html; charset=utf-8")],
                        "<html><body>Please sign in</body></html>",
                    )
                }),
            )
            .route(
                "/workspace",
                axum::routing::get(|| async {
                    (
                        [(header::CONTENT_TYPE, "text/html; charset=utf-8")],
                        "<html><body>Workspace gate</body></html>",
                    )
                }),
            )
            .route(
                "/canvas-login-body",
                axum::routing::get(|| async {
                    (
                        [(header::CONTENT_TYPE, "text/html; charset=utf-8")],
                        "<html><head><title>Sign in | Slack</title></head><body data-qa=\"signin\"></body></html>",
                    )
                }),
            );
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let address = listener.local_addr().unwrap();
        let server = tokio::spawn(async move { axum::serve(listener, app).await.unwrap() });

        let canvas_file = json!({
            "id": "F710000001",
            "name": "Huddle notes.html",
            "mimetype": "application/vnd.slack-docs",
            "filetype": "quip",
            "mode": "quip"
        });
        let response = download_slack_file_from_url(
            http_client(),
            "test-token",
            &canvas_file,
            "F710000001",
            &format!("http://{address}/canvas-ok"),
            None,
        )
        .await
        .unwrap();
        assert_eq!(
            response.headers().get(header::CONTENT_TYPE).unwrap(),
            "text/html; charset=utf-8"
        );
        assert_eq!(
            response
                .headers()
                .get(header::X_CONTENT_TYPE_OPTIONS)
                .unwrap(),
            "nosniff"
        );
        assert_eq!(
            response.headers().get(header::CONTENT_DISPOSITION).unwrap(),
            "attachment; filename=\"Huddle_notes.html\""
        );
        let bytes = axum::body::to_bytes(response.into_body(), usize::MAX)
            .await
            .unwrap();
        assert_eq!(
            String::from_utf8(bytes.to_vec()).unwrap(),
            expected_large_body
        );

        // Redirected login pages are rejected for both canvases and text/html files.
        for path in ["/canvas-login-redirect", "/canvas-redir-query"] {
            let err = download_slack_file_from_url(
                http_client(),
                "test-token",
                &canvas_file,
                "F710000001",
                &format!("http://{address}{path}"),
                None,
            )
            .await
            .unwrap_err();
            assert!(matches!(err, ApiError::Internal(_)), "{path}: {err:?}");
        }
        let html_file = json!({"id": "F710000002", "mimetype": "text/html"});
        assert!(matches!(
            download_slack_file_from_url(
                http_client(),
                "test-token",
                &html_file,
                "F710000002",
                &format!("http://{address}/canvas-login-redirect"),
                None,
            )
            .await
            .unwrap_err(),
            ApiError::Internal(_)
        ));

        // Login HTML body served with 200 OK is rejected for canvases.
        assert!(matches!(
            download_slack_file_from_url(
                http_client(),
                "test-token",
                &canvas_file,
                "F710000001",
                &format!("http://{address}/canvas-login-body"),
                None,
            )
            .await
            .unwrap_err(),
            ApiError::Internal(_)
        ));

        // Non-canvas non-HTML files still reject HTML responses.
        let image_file = json!({"id": "F710000003", "mimetype": "image/png"});
        assert!(matches!(
            download_slack_file_from_url(
                http_client(),
                "test-token",
                &image_file,
                "F710000003",
                &format!("http://{address}/canvas-ok"),
                None,
            )
            .await
            .unwrap_err(),
            ApiError::Internal(_)
        ));

        server.abort();
    }

    #[tokio::test]
    async fn enforces_public_only_huddle_canvas_isolation() {
        const PUB_ORIGIN: &str = "C710000001";
        const PUB_RESHARE: &str = "C710000002";
        const PRIV_MEMBER: &str = "G710000001";
        const PRIV_UNKNOWN: &str = "G710000002";
        const DM_CHANNEL: &str = "D710000001";
        const MPIM_CHANNEL: &str = "G710000003";

        let mut public_huddle_reshared = public_ai_huddle_canvas("F720000001", PUB_ORIGIN);
        public_huddle_reshared["channels"] = json!([PUB_ORIGIN, PUB_RESHARE]);
        public_huddle_reshared["shares"]["public"][PUB_RESHARE] =
            json!([{"ts": "1700000001.000100", "share_user_id": "U222222222"}]);

        let mut public_huddle_forwarded_private = public_ai_huddle_canvas("F720000002", PUB_ORIGIN);
        public_huddle_forwarded_private["groups"] = json!([PRIV_MEMBER]);
        public_huddle_forwarded_private["private_channels_with_file_access_count"] = json!(1);
        public_huddle_forwarded_private["shares"]["private"] = json!({
            PRIV_MEMBER: [{"ts": "1700000002.000100", "share_user_id": "U222222222"}]
        });

        let private_huddle = json!({
            "id": "F720000003",
            "mimetype": "application/vnd.slack-docs",
            "filetype": "quip",
            "is_huddle_canvas": true,
            "canvas_creator_id": "USLACKBOT",
            "is_public": false,
            "channels": [],
            "groups": [PRIV_MEMBER],
            "ims": [],
            "shares": {
                "private": {
                    PRIV_MEMBER: [{"ts": "1700000003.000100", "share_user_id": "USLACKBOT"}]
                }
            }
        });

        let normal_private_file = json!({
            "id": "F720000004",
            "mimetype": "application/pdf",
            "filetype": "pdf",
            "is_public": false,
            "groups": [PRIV_MEMBER]
        });

        // Private-channel huddle forwarded into a public channel (bot is member of origin).
        let private_forwarded_member = json!({
            "id": "F720000005",
            "title": format!("Huddle notes: <#{PRIV_MEMBER}|secret>"),
            "title_blocks": [
                {"type": "rich_text", "elements": [{"type": "channel", "channel_id": PRIV_MEMBER}]}
            ],
            "mimetype": "application/vnd.slack-docs",
            "filetype": "quip",
            "is_huddle_canvas": true,
            "canvas_creator_id": "USLACKBOT",
            "is_public": true,
            "channels": [PUB_ORIGIN],
            "groups": [PRIV_MEMBER],
            "ims": [],
            "shares": {
                "public": {
                    PUB_ORIGIN: [{"ts": "1700000005.000100", "share_user_id": "U222222222"}]
                },
                "private": {
                    PRIV_MEMBER: [{"ts": "1700000004.000100", "share_user_id": "USLACKBOT"}]
                }
            }
        });

        // Private-channel huddle forwarded into a public channel (bot is NOT in origin -> channel_not_found).
        let private_forwarded_non_member = json!({
            "id": "F720000006",
            "title": format!("Huddle notes: &lt;#{PRIV_UNKNOWN}|hidden&gt;"),
            "mimetype": "application/vnd.slack-docs",
            "filetype": "quip",
            "is_huddle_canvas": true,
            "canvas_creator_id": "U222222222",
            "is_public": true,
            "channels": [PUB_ORIGIN],
            "groups": [],
            "ims": [],
            "shares": {
                "public": {
                    PUB_ORIGIN: [{"ts": "1700000006.000100", "share_user_id": "U222222222"}]
                }
            }
        });

        // Renamed private/DM AI huddle forwarded into a public channel (no title channel reference, no private shares visible).
        let renamed_dm_huddle_forwarded = json!({
            "id": "F720000007",
            "title": "Q4 Sync Notes",
            "mimetype": "application/vnd.slack-docs",
            "filetype": "quip",
            "is_huddle_canvas": true,
            "canvas_creator_id": "USLACKBOT",
            "is_public": true,
            "channels": [PUB_ORIGIN],
            "groups": [],
            "ims": [],
            "shares": {
                "public": {
                    PUB_ORIGIN: [{"ts": "1700000007.000100", "share_user_id": "U222222222"}]
                }
            }
        });

        // DM huddle with ims populated.
        let dm_huddle_with_ims = json!({
            "id": "F720000008",
            "mimetype": "application/vnd.slack-docs",
            "filetype": "quip",
            "huddle_summary_id": "SUM999",
            "canvas_creator_id": "U222222222",
            "is_public": true,
            "channels": [PUB_ORIGIN],
            "ims": [DM_CHANNEL],
            "shares": {
                "public": {
                    PUB_ORIGIN: [{"ts": "1700000008.000100", "share_user_id": "U222222222"}]
                }
            }
        });

        // Manual huddle canvas with private access count > 0.
        let manual_private_access_huddle = json!({
            "id": "F720000009",
            "mimetype": "application/vnd.slack-docs",
            "filetype": "quip",
            "huddle_date_start": 1700000000,
            "canvas_creator_id": "U222222222",
            "is_public": true,
            "channels": [PUB_ORIGIN],
            "groups": [],
            "ims": [],
            "private_channels_with_file_access_count": 1,
            "shares": {
                "public": {
                    PUB_ORIGIN: [{"ts": "1700000009.000100", "share_user_id": "U222222222"}]
                }
            }
        });

        // Manual huddle canvas created strictly in a public channel.
        let manual_public_huddle = json!({
            "id": "F720000010",
            "mimetype": "application/vnd.slack-docs",
            "filetype": "canvas",
            "is_huddle_canvas": true,
            "canvas_creator_id": "U222222222",
            "is_public": true,
            "channels": [PUB_ORIGIN],
            "groups": [],
            "ims": [],
            "private_channels_with_file_access_count": 0,
            "shares": {
                "public": {
                    PUB_ORIGIN: [{"ts": "1700000010.000100", "share_user_id": "U222222222"}]
                }
            }
        });

        // Huddle in DM/MPIM with explicit JWT grant.
        let mpim_huddle = json!({
            "id": "F720000011",
            "mimetype": "application/vnd.slack-docs",
            "filetype": "quip",
            "is_huddle_canvas": true,
            "is_public": true,
            "channels": [MPIM_CHANNEL]
        });

        let files_by_id = Arc::new(HashMap::from([
            ("F720000001".to_owned(), public_huddle_reshared),
            ("F720000002".to_owned(), public_huddle_forwarded_private),
            ("F720000003".to_owned(), private_huddle),
            ("F720000004".to_owned(), normal_private_file),
            ("F720000005".to_owned(), private_forwarded_member),
            ("F720000006".to_owned(), private_forwarded_non_member),
            ("F720000007".to_owned(), renamed_dm_huddle_forwarded),
            ("F720000008".to_owned(), dm_huddle_with_ims),
            ("F720000009".to_owned(), manual_private_access_huddle),
            ("F720000010".to_owned(), manual_public_huddle),
            ("F720000011".to_owned(), mpim_huddle),
        ]));
        let handler_files = files_by_id.clone();
        let app = axum::Router::new()
            .route(
                "/conversations.info",
                axum::routing::post(
                    |axum::Form(form): axum::Form<HashMap<String, String>>| async move {
                        match form["channel"].as_str() {
                            PUB_ORIGIN => axum::Json(json!({
                                "ok": true,
                                "channel": {"id": PUB_ORIGIN, "is_private": false, "is_member": true}
                            })),
                            PUB_RESHARE => axum::Json(json!({
                                "ok": true,
                                "channel": {"id": PUB_RESHARE, "is_private": false, "is_member": true}
                            })),
                            PRIV_MEMBER => axum::Json(json!({
                                "ok": true,
                                "channel": {"id": PRIV_MEMBER, "is_private": true, "is_member": true}
                            })),
                            DM_CHANNEL => axum::Json(json!({
                                "ok": true,
                                "channel": {"id": DM_CHANNEL, "is_private": false, "is_im": true, "is_member": true}
                            })),
                            MPIM_CHANNEL => axum::Json(json!({
                                "ok": true,
                                "channel": {"id": MPIM_CHANNEL, "is_private": false, "is_mpim": true, "is_member": true}
                            })),
                            _ => axum::Json(json!({"ok": false, "error": "channel_not_found"})),
                        }
                    },
                ),
            )
            .route(
                "/files.info",
                axum::routing::post(
                    move |axum::Form(form): axum::Form<HashMap<String, String>>| {
                        let files = handler_files.clone();
                        async move {
                            let file = files.get(&form["file"]).cloned().unwrap();
                            axum::Json(json!({"ok": true, "file": file}))
                        }
                    },
                ),
            );
        let (config, server) = spawn_slack_api(app).await;
        let claims = SlackFileProxyClaims {
            slack: SlackProxyClaims {
                upload_channels: vec![],
                // Even explicit JWT download grants on private/DM/MPIM channels must never expose huddles.
                download_channels: vec![
                    PRIV_MEMBER.to_owned(),
                    DM_CHANNEL.to_owned(),
                    MPIM_CHANNEL.to_owned(),
                ],
                history_channels: vec![],
            },
        };

        // Allowed: public huddle in originating channel, re-shared public channel,
        // public huddle later forwarded to a private channel (read from public channel),
        // manual public huddle, and normal file in private channel with explicit JWT grant.
        for (file_id, channel_id) in [
            ("F720000001", PUB_ORIGIN),
            ("F720000001", PUB_RESHARE),
            ("F720000002", PUB_ORIGIN),
            ("F720000010", PUB_ORIGIN),
            ("F720000004", PRIV_MEMBER),
        ] {
            authorized_slack_file_info_with_claims(
                &claims,
                http_client(),
                &config,
                file_id,
                channel_id,
                &[],
            )
            .await
            .unwrap_or_else(|err| panic!("expected {file_id} in {channel_id} allowed: {err:?}"));
        }

        // Forbidden: private huddle with explicit JWT grant, public huddle read via private channel,
        // private-origin huddles forwarded to public channel (member, non-member, renamed),
        // DM/MPIM huddles, and manual huddle with private channel access.
        for (file_id, channel_id) in [
            ("F720000003", PRIV_MEMBER),
            ("F720000002", PRIV_MEMBER),
            ("F720000005", PUB_ORIGIN),
            ("F720000006", PUB_ORIGIN),
            ("F720000007", PUB_ORIGIN),
            ("F720000008", PUB_ORIGIN),
            ("F720000009", PUB_ORIGIN),
            ("F720000011", MPIM_CHANNEL),
        ] {
            let err = authorized_slack_file_info_with_claims(
                &claims,
                http_client(),
                &config,
                file_id,
                channel_id,
                &[],
            )
            .await
            .unwrap_err();
            assert!(
                matches!(err, ApiError::Forbidden(ref msg) if msg == PRIVATE_HUDDLE_FORBIDDEN_MESSAGE),
                "expected forbidden huddle error for {file_id} in {channel_id}, got {err:?}"
            );
        }

        server.abort();
    }

    #[tokio::test]
    async fn files_list_filters_private_and_non_public_huddle_canvases() {
        const PUB_CHANNEL: &str = "C730000001";
        const PRIV_CHANNEL: &str = "G730000001";

        let valid_public_huddle = public_ai_huddle_canvas("F730000001", PUB_CHANNEL);
        let non_public_huddle = json!({
            "id": "F730000002",
            "created": 100,
            "is_huddle_canvas": true,
            "is_public": false,
            "channels": [PUB_CHANNEL]
        });
        let forwarded_private_huddle = json!({
            "id": "F730000003",
            "created": 101,
            "is_huddle_canvas": true,
            "canvas_creator_id": "USLACKBOT",
            "is_public": true,
            "channels": [PUB_CHANNEL],
            "shares": {
                "public": {
                    PUB_CHANNEL: [{"ts": "1.0", "share_user_id": "U222222222"}]
                }
            }
        });
        let dm_ims_huddle = json!({
            "id": "F730000004",
            "created": 102,
            "huddle_transcript_file_id": "F999999999",
            "is_public": true,
            "ims": ["D730000001"],
            "channels": [PUB_CHANNEL]
        });
        let private_slackbot_huddle = json!({
            "id": "F730000005",
            "created": 103,
            "is_huddle_canvas": true,
            "is_public": true,
            "shares": {
                "public": {
                    PUB_CHANNEL: [{"ts": "1.0", "share_user_id": "USLACKBOT"}]
                },
                "private": {
                    PRIV_CHANNEL: [{"ts": "1.0", "share_user_id": "USLACKBOT"}]
                }
            }
        });
        let normal_file = json!({
            "id": "F730000006",
            "created": 104,
            "mimetype": "application/pdf",
            "filetype": "pdf"
        });
        let regular_canvas = json!({
            "id": "F730000007",
            "created": 105,
            "mimetype": "application/vnd.slack-docs",
            "filetype": "quip",
            "is_huddle_canvas": false
        });

        let public_files = json!([
            valid_public_huddle,
            non_public_huddle,
            forwarded_private_huddle,
            dm_ims_huddle,
            private_slackbot_huddle,
            normal_file,
            regular_canvas
        ]);
        let private_files = json!([
            public_ai_huddle_canvas("F730000008", PRIV_CHANNEL),
            {"id": "F730000009", "created": 104, "mimetype": "application/pdf"},
            {"id": "F730000010", "created": 105, "mimetype": "application/vnd.slack-docs", "filetype": "quip"}
        ]);

        let app = axum::Router::new()
            .route(
                "/conversations.info",
                axum::routing::post(
                    |axum::Form(form): axum::Form<HashMap<String, String>>| async move {
                        let is_private = form["channel"] == PRIV_CHANNEL;
                        axum::Json(json!({
                            "ok": true,
                            "channel": {
                                "id": form["channel"],
                                "is_private": is_private,
                                "is_member": true
                            }
                        }))
                    },
                ),
            )
            .route(
                "/files.list",
                axum::routing::post(
                    move |axum::Form(form): axum::Form<HashMap<String, String>>| {
                        let public_files = public_files.clone();
                        let private_files = private_files.clone();
                        async move {
                            let files = if form["channel"] == PRIV_CHANNEL {
                                private_files
                            } else {
                                public_files
                            };
                            axum::Json(json!({"ok": true, "files": files}))
                        }
                    },
                ),
            );
        let (config, server) = spawn_slack_api(app).await;
        let claims = SlackFileProxyClaims {
            slack: SlackProxyClaims {
                upload_channels: vec![],
                download_channels: vec![PRIV_CHANNEL.to_owned()],
                history_channels: vec![],
            },
        };

        let public_list = list_authorized_slack_files(
            &claims,
            http_client(),
            &config,
            PUB_CHANNEL,
            &SlackFilesListQuery {
                channel_id: Some(PUB_CHANNEL.to_owned()),
                limit: None,
                page: None,
            },
        )
        .await
        .unwrap();
        let public_ids: Vec<&str> = public_list
            .files
            .iter()
            .filter_map(|file| file.get("id").and_then(Value::as_str))
            .collect();
        assert_eq!(public_ids, vec!["F730000007", "F730000006", "F730000001"]);
        assert_eq!(public_list.count, 3);

        let private_list = list_authorized_slack_files(
            &claims,
            http_client(),
            &config,
            PRIV_CHANNEL,
            &SlackFilesListQuery {
                channel_id: Some(PRIV_CHANNEL.to_owned()),
                limit: None,
                page: None,
            },
        )
        .await
        .unwrap();
        let private_ids: Vec<&str> = private_list
            .files
            .iter()
            .filter_map(|file| file.get("id").and_then(Value::as_str))
            .collect();
        assert_eq!(private_ids, vec!["F730000010", "F730000009"]);
        assert_eq!(private_list.count, 2);

        server.abort();
    }
}

//! API clients: machine callers of the session API, such as eval runners.
//!
//! Console stores each client, its hashed secret, scopes, and the principals it
//! may run sessions as. api-rs exchanges the client id and secret for a
//! short-lived access token (OAuth 2.0 `client_credentials`), re-reads the
//! client on every request so disabling it takes effect immediately, and
//! limits it to its own namespace and eligible Slack channels.

use std::{
    convert::Infallible,
    future::{Future, ready},
    sync::{
        Arc,
        atomic::{AtomicBool, Ordering},
    },
    time::Duration,
};

use axum::{
    Json,
    extract::{State, rejection::FormRejection},
    http::{HeaderMap, StatusCode, header},
    response::{IntoResponse, Response, sse::Event},
};
use base64::{Engine as _, engine::general_purpose};
use centaur_console_db::{ApiClient, ApiClientPrincipal, decode_oid, oid};
use centaur_session_core::{SessionExecution, ThreadKey};
use futures_util::{Stream, StreamExt, stream};
use serde::Deserialize;
use serde_json::{Value, json};
use sha2::{Digest, Sha256};
use sqlx::PgPool;
use subtle::ConstantTimeEq;

use crate::{
    ApiError,
    auth::{API_CLIENT_TOKEN_TTL_SECONDS, AuthenticatedCaller, Capability},
    routes::AppState,
    session_admission::SessionAdmission,
    types::stream_error_sse,
    user_assertion::UserAssertion,
};

const API_CLIENT_OID_PREFIX: &str = "acl";
/// How often an open event stream re-checks the API client reading it.
const EVENT_STREAM_RECHECK_INTERVAL: Duration = if cfg!(test) {
    Duration::from_millis(100)
} else {
    Duration::from_secs(30)
};
const PRINCIPAL_OID_PREFIX: &str = "prn";

/// The client a request authenticated as, after its live record was checked.
#[derive(Clone, Debug)]
pub(crate) struct ApiClientContext {
    id: i64,
    pub(crate) client_id: String,
    /// The verified person this request acts for.
    user: Option<DelegatedUser>,
    /// Paired proof on a chat write. Never used for delegation or session ownership.
    pub(crate) speaker: Option<(DelegatedUser, bool)>,
}

/// A person whose identity Cloudflare Access proved and Console knows.
#[derive(Clone, Debug)]
pub(crate) struct DelegatedUser {
    /// Their unified `user` principal.
    pub principal: String,
    pub foreign_id: Option<String>,
    pub email: String,
    name: Option<String>,
    slack: Option<(String, String)>,
    has_slack_identity: bool,
    pub(crate) expires_at: i64,
}

impl DelegatedUser {
    /// Console's active user for a verified email. Never provisions one.
    async fn resolve(pool: &PgPool, assertion: &UserAssertion) -> Result<Self, ApiError> {
        let reader = centaur_console_db::session_reader(pool, &assertion.email).await?;
        let (Some(email), Some(principal)) = (reader.email, reader.principal_id) else {
            return Err(ApiError::Forbidden(
                "the asserted user has no active account".to_owned(),
            ));
        };
        Ok(Self {
            principal: oid(PRINCIPAL_OID_PREFIX, principal),
            foreign_id: reader.foreign_id,
            email,
            name: reader.name,
            slack: reader.team_id.zip(reader.subject),
            has_slack_identity: reader.has_slack_identity,
            expires_at: assertion.expires_at,
        })
    }

    pub(crate) fn name(&self) -> Option<&str> {
        self.name.as_deref()
    }

    pub(crate) fn owns(&self, principal: &str) -> bool {
        principal == self.principal || self.foreign_id.as_deref() == Some(principal)
    }

    pub(crate) fn slack(&self) -> Option<(&str, &str)> {
        self.slack
            .as_ref()
            .map(|(team, user)| (team.as_str(), user.as_str()))
    }

    /// Their linked Slack user, when it belongs to the channel's workspace.
    fn slack_in(&self, channel: Option<&ChannelPrincipal>) -> Option<(&str, &str)> {
        let team = channel?.channel["team_id"].as_str()?;
        self.slack().filter(|(home, _)| *home == team)
    }

    /// Without a linked Slack identity, the same workspace lookup by email that
    /// session reads use.
    pub(crate) async fn find_slack_in(&mut self, channel: &ChannelPrincipal) {
        if !self.has_slack_identity
            && let Some(team) = channel.channel["team_id"].as_str()
            && let Some(id) = crate::slack_proxy::slack_reader_id(team, &self.email).await
        {
            self.slack = Some((team.to_owned(), id));
        }
    }

    /// The requester ID to answer a question as, when they were asked it.
    pub(crate) fn responder<'a>(
        &self,
        channel: Option<&ChannelPrincipal>,
        requester: Option<&'a str>,
    ) -> Option<&'a str> {
        requester.filter(|id| {
            *id == self.principal || self.slack_in(channel).is_some_and(|(_, user)| user == *id)
        })
    }
}

/// A channel grant fixes the session principal independently of the client's
/// attached principals.
#[derive(Clone)]
pub(crate) struct ChannelPrincipal {
    pub principal: String,
    pub channel: Value,
    pub teamless: bool,
    /// Our own Slack user in the channel's workspace.
    pub bot_user_id: String,
}

impl ApiClientContext {
    pub(crate) fn settings_user(&self, state: &AppState) -> Option<&DelegatedUser> {
        self.user().filter(|u| {
            state
                .user_assertions()
                .settings_allowed(&self.client_id, &u.principal)
        })
    }

    pub(crate) fn user(&self) -> Option<&DelegatedUser> {
        self.user.as_ref()
    }

    /// The fields of a message that `user` would send through this client.
    pub(crate) fn metadata_of(
        &self,
        user: &DelegatedUser,
        channel: Option<&ChannelPrincipal>,
    ) -> Value {
        let client = Self {
            user: Some(user.clone()),
            ..self.clone()
        };
        client.metadata(channel, None)
    }

    /// Bind the request to the person its assertion names, if this client
    /// delegates. Fails closed on any doubt about who that is.
    pub(crate) async fn verify_user(
        &mut self,
        state: &AppState,
        pool: &PgPool,
        headers: &HeaderMap,
    ) -> Result<(), ApiError> {
        if let Some(assertion) = state
            .user_assertions()
            .verify(headers, &self.client_id)
            .await?
        {
            self.user = Some(DelegatedUser::resolve(pool, &assertion).await?);
        }
        Ok(())
    }

    /// Metadata for a write by this client. The caller's own fields stay nested,
    /// and only Console supplies the person's identity.
    pub(crate) fn metadata(
        &self,
        channel: Option<&ChannelPrincipal>,
        metadata: Option<Value>,
    ) -> Value {
        let mut wrapped = api_client_metadata(&self.client_id, metadata);
        let Some(user) = &self.user else {
            return wrapped;
        };
        if wrapped["client_metadata"]["supports_user_input"] == true {
            wrapped["supports_user_input"] = json!(true);
        }
        wrapped["requester_principal_foreign_id"] = json!(user.principal);
        wrapped["principal_id"] = json!(user.principal);
        if let Some(name) = &user.name {
            wrapped["user_name"] = json!(name);
        }
        if let Some((team, id)) = user.slack_in(channel) {
            wrapped["slack_team_id"] = json!(team);
            wrapped["slack_home_team_id"] = json!(team);
            wrapped["slack_user_id"] = json!(id);
            wrapped["user_id"] = json!(id);
            if let Some(name) = &user.name {
                wrapped["slack_display_name"] = json!(name);
            }
        }
        wrapped
    }

    /// The client's own namespace.
    pub(crate) fn thread_key_prefix(&self) -> String {
        thread_key_prefix(&self.client_id)
    }

    /// Whether `thread_key` is in this client's namespace.
    pub(crate) fn owns_thread_key(&self, thread_key: &ThreadKey) -> bool {
        thread_key
            .as_str()
            .strip_prefix(self.thread_key_prefix().as_str())
            .is_some_and(|rest| !rest.is_empty())
    }

    pub(crate) async fn channels(
        &self,
        pool: &PgPool,
        admission: &SessionAdmission,
        only: Option<(Option<&str>, &str)>,
    ) -> Result<Vec<ChannelPrincipal>, ApiError> {
        let rows = centaur_console_db::api_client_channels(pool, self.id, only).await?;
        let slack = self
            .user()
            .or_else(|| self.speaker.as_ref().map(|(viewer, _)| viewer))
            .and_then(DelegatedUser::slack);
        Ok(rows
            .into_iter()
            .filter(|row| channel_row_allowed(admission, &row.channel_id, &row.team_id, slack))
            .filter_map(|row| {
                let prefix = format!("slack:{}:{}:", row.team_id, row.channel_id);
                centaur_console_db::validate_thread_prefixes(std::slice::from_ref(&prefix)).ok()?;
                // Use the same derivation as ingress, including legacy channel IDs.
                let key = format!("{prefix}0.0");
                let canonical = centaur_iron_control::derive_principal(&key, None, None).ok()?;
                let short = format!("slack:{}:0.0", row.channel_id);
                let legacy = centaur_iron_control::derive_principal(&short, None, None).ok()?;
                (canonical.foreign_id == row.foreign_id || legacy.foreign_id == row.foreign_id)
                    .then(|| ChannelPrincipal {
                        teamless: row.teamless,
                        bot_user_id: row.bot_user_id,
                        principal: oid(PRINCIPAL_OID_PREFIX, row.principal_id),
                        channel: json!({
                            "team_id": row.team_id,
                            "channel_id": row.channel_id,
                            "channel_name": row.name,
                        }),
                    })
            })
            .collect())
    }

    /// Recheck the public channel and the immutable stored binding on every
    /// route. Only Slack ingress can establish a channel session.
    pub(crate) async fn channel_principal(
        &self,
        state: &AppState,
        key: &ThreadKey,
    ) -> Result<ChannelPrincipal, ApiError> {
        let denied = || ApiError::Forbidden("caller is not authorized for this session".into());
        let parts: Vec<_> = key.as_str().split(':').collect();
        let (team, channel, ts) = match parts.as_slice() {
            ["slack", team, channel, ts] => (Some(*team), *channel, *ts),
            ["slack", channel, ts]
                if centaur_console_db::validation::rules::matches(r"\AC[A-Z0-9]+\z", channel) =>
            {
                (None, *channel, *ts)
            }
            _ => return Err(denied()),
        };
        if !centaur_console_db::validation::rules::matches(r"\A[0-9]+\.[0-9]+\z", ts) {
            return Err(denied());
        }
        let mut grants = self
            .channels(
                &state.console_db()?,
                state.session_admission(),
                Some((team, channel)),
            )
            .await?;
        if team.is_none() {
            grants.retain(|grant| grant.teamless);
        }
        if grants.is_empty() {
            return Err(denied());
        }
        // A channel may have both the legacy and workspace-qualified
        // principal. The immutable session binding chooses between them.
        let session = state.runtime()?.session(key).await?;
        grants
            .into_iter()
            .find(|grant| session.iron_control_principal.as_deref() == Some(&grant.principal))
            .ok_or_else(denied)
    }

    pub(crate) async fn principals(
        &self,
        pool: &PgPool,
    ) -> Result<Vec<ApiClientPrincipal>, ApiError> {
        centaur_console_db::api_client_principals(pool, self.id)
            .await
            .map_err(|error| ApiError::Internal(format!("failed to read API client: {error}")))
    }
}

/// Optional one-way handoff to Slack ingress. Only the ingress writes to Slack.
#[derive(Clone)]
pub(crate) struct SlackMirror {
    http: reqwest::Client,
    url: reqwest::Url,
    key: Arc<str>,
}

impl SlackMirror {
    pub(crate) fn from_settings(setting: impl Fn(&str) -> Option<String>) -> Option<Self> {
        let url = reqwest::Url::parse(setting("API_RS_SLACK_MIRROR_URL")?.trim()).ok()?;
        let key = setting("SLACKBOT_API_KEY")?;
        let key = key.trim();
        if key.is_empty()
            || !matches!(url.scheme(), "http" | "https")
            || !url.username().is_empty()
            || url.password().is_some()
        {
            return None;
        }
        let http = reqwest::Client::builder()
            .timeout(Duration::from_secs(3))
            .redirect(reqwest::redirect::Policy::none())
            .build()
            .ok()?;
        Some(Self {
            http,
            url,
            key: key.into(),
        })
    }

    pub(crate) fn notify(
        &self,
        execution: &SessionExecution,
        user: &DelegatedUser,
        channel: &ChannelPrincipal,
        preview: String,
    ) {
        let request = self
            .http
            .post(self.url.clone())
            .bearer_auth(&*self.key)
            .json(&json!({
                "thread_key": execution.thread_key,
                "execution_id": execution.execution_id,
                "requester_principal_foreign_id": user.principal,
                "requester_display_name": user.name,
                "requester_slack_user_id": user.slack_in(Some(channel)).map(|(_, id)| id),
                "prompt_preview": preview,
            }));
        tokio::spawn(async move {
            if !request
                .send()
                .await
                .is_ok_and(|response| response.status().is_success())
            {
                tracing::warn!("Slack ingress did not acknowledge the delegated turn");
            }
        });
    }
}

/// Only the final user text, before the runtime adds thread history. Match the
/// session list preview length and never fall back to raw input or file data.
pub(crate) fn prompt_preview(lines: &[String]) -> String {
    let Some(line) = lines
        .last()
        .and_then(|line| serde_json::from_str::<Value>(line).ok())
        .filter(|line| line["type"] == "user")
    else {
        return String::new();
    };
    let content = &line["message"]["content"];
    let text = content.as_str().or_else(|| {
        content
            .as_array()?
            .iter()
            .rev()
            .find(|block| block["type"] == "text")?["text"]
            .as_str()
    });
    let text = text.unwrap_or_default().trim();
    if text.starts_with("# Requester Context") || text.starts_with("Slack requester identity") {
        return String::new();
    }
    text.chars().take(240).collect()
}

fn thread_key_prefix(client_id: &str) -> String {
    format!("api:{client_id}:")
}

/// Re-reads the client behind an API client access token. A deleted or
/// disabled client, or a token issued for a secret since rotated, is
/// rejected, and the caller keeps only the capabilities the client still has.
pub(crate) async fn refresh_api_client(
    pool: &PgPool,
    caller: &mut AuthenticatedCaller,
) -> Result<ApiClientContext, ApiError> {
    let client = find_client(pool, caller.identity())
        .await?
        .filter(|client| !client.disabled)
        .ok_or_else(|| ApiError::Unauthorized("API client is disabled or deleted".to_owned()))?;
    let current = secret_fingerprint(&client.secret_digest);
    let presented = caller
        .api_client_token()
        .map(|token| token.secret_fingerprint.as_str())
        .unwrap_or_default();
    if !bool::from(current.as_bytes().ct_eq(presented.as_bytes())) {
        return Err(ApiError::Unauthorized(
            "API client secret was rotated; request a new token".to_owned(),
        ));
    }
    let live: Vec<Capability> = client
        .scopes
        .iter()
        .flat_map(|scope| Capability::from_api_client_scope(scope))
        .copied()
        .collect();
    caller.retain_capabilities(|capability| live.contains(&capability));
    Ok(ApiClientContext {
        id: client.id,
        client_id: caller.identity().to_owned(),
        user: None,
        speaker: None,
    })
}

/// Resolves once the API client behind `caller` may no longer read session
/// events: its token expired, or the client was disabled, deleted, or lost
/// `sessions:read`, its channel grant ended, or its secret was rotated. For a
/// verified person, also once their assertion expired, their account changed,
/// or they may no longer read this session.
pub(crate) async fn api_client_read_access_ended(
    state: AppState,
    caller: AuthenticatedCaller,
    user: Option<DelegatedUser>,
    key: ThreadKey,
) {
    let Ok(pool) = state.console_db() else { return };
    let Some(mut expires_at) = caller.api_client_token().map(|token| token.expires_at) else {
        return;
    };
    if let Some(user) = &user {
        expires_at = expires_at.min(user.expires_at);
    }
    loop {
        let remaining = expires_at - time::OffsetDateTime::now_utc().unix_timestamp();
        let Ok(remaining @ 1..) = u64::try_from(remaining) else {
            return;
        };
        tokio::time::sleep(EVENT_STREAM_RECHECK_INTERVAL.min(Duration::from_secs(remaining))).await;
        let mut refreshed = caller.clone();
        match refresh_api_client(&pool, &mut refreshed).await {
            Ok(mut client) if refreshed.has_capability(Capability::SessionsRead) => {
                if let Some(user) = &user {
                    let assertion = UserAssertion {
                        email: user.email.clone(),
                        expires_at: user.expires_at,
                    };
                    match DelegatedUser::resolve(&pool, &assertion).await {
                        Ok(live) if live.principal == user.principal => client.user = Some(live),
                        _ => return,
                    }
                }
                if crate::routes::authorize_api_client_session(
                    &state,
                    &client,
                    &axum::http::Method::GET,
                    "/api/session/{thread_key}/events",
                    Some(&key),
                )
                .await
                .is_err()
                {
                    return;
                }
            }
            Ok(_) | Err(ApiError::Unauthorized(_)) => return,
            Err(error) => {
                tracing::warn!(error = %error, "failed to re-check API client on an event stream");
                if user.is_some()
                    || key.as_str().starts_with("slack:")
                    || !state.session_admission().native_sessions_allowed()
                {
                    return;
                }
            }
        }
    }
}

/// `events`, ended with a stream error event once `ended` resolves.
pub(crate) fn end_events_when<S>(
    events: S,
    ended: impl Future<Output = ()> + Send + 'static,
) -> impl Stream<Item = Result<Event, Infallible>> + Send + 'static
where
    S: Stream<Item = Result<Event, Infallible>> + Send + 'static,
{
    let cut = Arc::new(AtomicBool::new(false));
    let ended = {
        let cut = cut.clone();
        async move {
            ended.await;
            cut.store(true, Ordering::SeqCst);
        }
    };
    events.take_until(ended).chain(
        stream::once(async move { cut.load(Ordering::SeqCst) }).filter_map(|cut| {
            ready(cut.then(|| {
                Ok(stream_error_sse(
                    "API client access ended; request a new token",
                ))
            }))
        }),
    )
}

async fn find_client(pool: &PgPool, client_id: &str) -> Result<Option<ApiClient>, ApiError> {
    let Some(id) = decode_oid(API_CLIENT_OID_PREFIX, client_id) else {
        return Ok(None);
    };
    centaur_console_db::find_api_client(pool, id)
        .await
        .map_err(|error| ApiError::Internal(format!("failed to read API client: {error}")))
}

/// The attached principal a session should run as.
///
/// `requested` (an OID or foreign ID) must be attached to the client. Without
/// one, an existing session keeps its `bound` principal, which must still be
/// attached; a new session uses the client's default principal, or its only one.
pub(crate) fn select_principal<'a>(
    attached: &'a [ApiClientPrincipal],
    requested: Option<&str>,
    bound: Option<&str>,
) -> Result<&'a ApiClientPrincipal, ApiError> {
    let matching = |ident: &str| {
        attached.iter().find(|principal| {
            principal_oid(principal) == ident || principal.foreign_id.as_deref() == Some(ident)
        })
    };
    let selected = match (requested.map(str::trim), bound) {
        (Some(requested), _) => matching(requested).ok_or_else(|| {
            ApiError::Forbidden("principal is not attached to this API client".to_owned())
        })?,
        (None, Some(bound)) => matching(bound).ok_or_else(|| {
            ApiError::Forbidden(
                "the session's principal is no longer attached to this API client".to_owned(),
            )
        })?,
        (None, None) => match attached.iter().find(|principal| principal.default) {
            Some(principal) => principal,
            None if attached.len() == 1 => &attached[0],
            None => {
                return Err(ApiError::BadRequest(
                    "principal is required: this API client has no default principal".to_owned(),
                ));
            }
        },
    };
    Ok(selected)
}

pub(crate) fn principal_oid(principal: &ApiClientPrincipal) -> String {
    oid(PRINCIPAL_OID_PREFIX, principal.principal_id)
}

/// Caller-supplied metadata from an API client, nested so none of its keys
/// can pose as an identity assertion (Slack user, requester principal, ...)
/// that the runtime trusts from chat ingresses.
pub(crate) fn api_client_metadata(client_id: &str, metadata: Option<Value>) -> Value {
    let mut wrapped = json!({ "api_client_id": client_id });
    if let Some(metadata) = metadata.filter(|metadata| !metadata.is_null()) {
        wrapped["client_metadata"] = metadata;
    }
    wrapped
}

#[derive(Debug, Default, Deserialize)]
pub(crate) struct TokenRequest {
    grant_type: Option<String>,
    scope: Option<String>,
    client_id: Option<String>,
    client_secret: Option<String>,
}

/// `POST /oauth/token`: the OAuth 2.0 client credentials grant (RFC 6749
/// section 4.4). The client authenticates with HTTP Basic or form fields.
pub(crate) async fn issue_api_client_token(
    State(state): State<AppState>,
    headers: HeaderMap,
    form: Result<axum::Form<TokenRequest>, FormRejection>,
) -> Response {
    match issue_token(&state, &headers, form).await {
        Ok(response) => response,
        Err(error) => error.into_response(),
    }
}

async fn issue_token(
    state: &AppState,
    headers: &HeaderMap,
    form: Result<axum::Form<TokenRequest>, FormRejection>,
) -> Result<Response, OAuthError> {
    let axum::Form(request) = form.map_err(|_| {
        OAuthError::invalid_request("expected an application/x-www-form-urlencoded body")
    })?;
    if request.grant_type.as_deref() != Some("client_credentials") {
        return Err(OAuthError {
            status: StatusCode::BAD_REQUEST,
            error: "unsupported_grant_type",
            description: "only the client_credentials grant is supported",
        });
    }
    let (client_id, secret) = client_credentials(headers, &request)?;
    let pool = state.console_db().map_err(|_| OAuthError::unavailable())?;
    let client = find_client(&pool, &client_id).await.map_err(|error| {
        tracing::error!(error = %error, "API client lookup failed");
        OAuthError::unavailable()
    })?;
    let Some(client) = client.filter(|client| secret_matches(&client.secret_digest, &secret))
    else {
        tracing::info!(client_id, "API client authentication failed");
        return Err(OAuthError::invalid_client());
    };
    if client.disabled {
        tracing::info!(client_id, "disabled API client requested a token");
        return Err(OAuthError::invalid_client());
    }
    let scopes = granted_scopes(&client.scopes, request.scope.as_deref())?;
    let now = time::OffsetDateTime::now_utc().unix_timestamp();
    let access_token = state
        .auth()
        .mint_api_client_token(
            &client_id,
            &secret_fingerprint(&client.secret_digest),
            &scopes,
            now,
        )
        .map_err(|error| {
            tracing::error!(error = %error, "failed to mint API client token");
            OAuthError::unavailable()
        })?;
    tracing::info!(client_id, scope = %scopes.join(" "), "issued API client token");
    Ok((
        [
            (header::CACHE_CONTROL, "no-store"),
            (header::PRAGMA, "no-cache"),
        ],
        Json(json!({
            "access_token": access_token,
            "token_type": "Bearer",
            "expires_in": API_CLIENT_TOKEN_TTL_SECONDS,
            "scope": scopes.join(" "),
        })),
    )
        .into_response())
}

/// The client id and secret, from HTTP Basic or the form (not both).
fn client_credentials(
    headers: &HeaderMap,
    request: &TokenRequest,
) -> Result<(String, String), OAuthError> {
    let basic = headers
        .get(header::AUTHORIZATION)
        .and_then(|value| value.to_str().ok())
        .and_then(|value| value.split_once(' '))
        .filter(|(scheme, _)| scheme.eq_ignore_ascii_case("Basic"))
        .map(|(_, encoded)| encoded.trim());
    let form = request.client_id.is_some() || request.client_secret.is_some();
    let (client_id, secret) = match (basic, form) {
        (Some(_), true) => {
            return Err(OAuthError::invalid_request(
                "use one client authentication method",
            ));
        }
        (Some(encoded), false) => {
            let decoded = general_purpose::STANDARD
                .decode(encoded)
                .ok()
                .and_then(|decoded| String::from_utf8(decoded).ok())
                .ok_or_else(OAuthError::invalid_client)?;
            let (id, secret) = decoded
                .split_once(':')
                .ok_or_else(OAuthError::invalid_client)?;
            // RFC 6749 section 2.3.1 form-encodes both before Basic encoding.
            let decode = |value: &str| {
                urlencoding::decode(&value.replace('+', " "))
                    .map(|value| value.into_owned())
                    .map_err(|_| OAuthError::invalid_client())
            };
            (decode(id)?, decode(secret)?)
        }
        (None, _) => (
            request.client_id.clone().unwrap_or_default(),
            request.client_secret.clone().unwrap_or_default(),
        ),
    };
    if client_id.is_empty() || secret.is_empty() {
        return Err(OAuthError::invalid_client());
    }
    Ok((client_id, secret))
}

/// Identifies a client secret in its access tokens without revealing its
/// digest.
fn secret_fingerprint(secret_digest: &str) -> String {
    let digest = Sha256::digest(format!("centaur-api-client-token:{secret_digest}").as_bytes());
    hex::encode(&digest[..16])
}

fn secret_matches(stored_digest: &str, secret: &str) -> bool {
    let digest = hex::encode(Sha256::digest(secret.as_bytes()));
    bool::from(digest.as_bytes().ct_eq(stored_digest.as_bytes()))
}

/// The requested scopes, which must all belong to the client; all of the
/// client's scopes when none are requested.
fn granted_scopes(
    client_scopes: &[String],
    requested: Option<&str>,
) -> Result<Vec<String>, OAuthError> {
    let requested: Vec<&str> = requested.unwrap_or_default().split_whitespace().collect();
    if requested.is_empty() {
        return Ok(client_scopes.to_vec());
    }
    if requested
        .iter()
        .any(|scope| !client_scopes.iter().any(|allowed| allowed == scope))
    {
        return Err(OAuthError {
            status: StatusCode::BAD_REQUEST,
            error: "invalid_scope",
            description: "a requested scope is not granted to this client",
        });
    }
    let mut scopes: Vec<String> = requested.into_iter().map(str::to_owned).collect();
    scopes.sort();
    scopes.dedup();
    Ok(scopes)
}

/// An RFC 6749 section 5.2 error response.
#[derive(Debug)]
struct OAuthError {
    status: StatusCode,
    error: &'static str,
    description: &'static str,
}

impl OAuthError {
    fn invalid_request(description: &'static str) -> Self {
        Self {
            status: StatusCode::BAD_REQUEST,
            error: "invalid_request",
            description,
        }
    }

    fn invalid_client() -> Self {
        Self {
            status: StatusCode::UNAUTHORIZED,
            error: "invalid_client",
            description: "client authentication failed",
        }
    }

    fn unavailable() -> Self {
        Self {
            status: StatusCode::SERVICE_UNAVAILABLE,
            error: "temporarily_unavailable",
            description: "the token endpoint is unavailable",
        }
    }
}

impl IntoResponse for OAuthError {
    fn into_response(self) -> Response {
        let mut response = (
            self.status,
            [(header::CACHE_CONTROL, "no-store")],
            Json(json!({ "error": self.error, "error_description": self.description })),
        )
            .into_response();
        if self.status == StatusCode::UNAUTHORIZED {
            response.headers_mut().insert(
                header::WWW_AUTHENTICATE,
                header::HeaderValue::from_static("Basic realm=\"centaur-api\""),
            );
        }
        response
    }
}

/// A person whose linked Slack workspace differs from the channel's workspace
/// is refused even on an unlisted channel, so they never become a speaker or
/// teammate there.
fn channel_row_allowed(
    admission: &SessionAdmission,
    channel_id: &str,
    row_team_id: &str,
    slack: Option<(&str, &str)>,
) -> bool {
    if slack.is_some_and(|(team, _)| team != row_team_id) {
        return false;
    }
    admission.channel_allowed(channel_id, slack)
}

#[cfg(test)]
mod tests {
    use super::*;

    fn principal(id: i64, foreign_id: Option<&str>, default: bool) -> ApiClientPrincipal {
        ApiClientPrincipal {
            principal_id: id,
            foreign_id: foreign_id.map(str::to_owned),
            default,
        }
    }

    #[test]
    fn select_principal_honors_request_binding_and_default() {
        let attached = [
            principal(1, Some("eval-default"), true),
            principal(2, Some("eval-other"), false),
        ];
        let default = oid(PRINCIPAL_OID_PREFIX, 1);
        let other = oid(PRINCIPAL_OID_PREFIX, 2);

        assert_eq!(
            select_principal(&attached, None, None).unwrap(),
            &attached[0]
        );
        assert_eq!(
            select_principal(&attached, Some("eval-other"), None).unwrap(),
            &attached[1]
        );
        assert_eq!(
            select_principal(&attached, Some(&other), Some(&default)).unwrap(),
            &attached[1],
            "an explicit request wins so the runtime can report the principal conflict"
        );
        assert_eq!(
            select_principal(&attached, None, Some(&other)).unwrap(),
            &attached[1]
        );
    }

    #[test]
    fn select_principal_rejects_unattached_principals() {
        let attached = [principal(1, Some("eval-default"), true)];
        let unattached = oid(PRINCIPAL_OID_PREFIX, 9);

        for (requested, bound) in [
            (Some("slack-user-t1-u1"), None),
            (Some(unattached.as_str()), None),
            (None, Some(unattached.as_str())),
        ] {
            assert!(matches!(
                select_principal(&attached, requested, bound),
                Err(ApiError::Forbidden(_))
            ));
        }
    }

    #[test]
    fn select_principal_requires_a_choice_without_a_default() {
        let single = [principal(1, None, false)];
        assert_eq!(select_principal(&single, None, None).unwrap(), &single[0]);

        let several = [principal(1, None, false), principal(2, None, false)];
        assert!(matches!(
            select_principal(&several, None, None),
            Err(ApiError::BadRequest(_))
        ));
        assert!(matches!(
            select_principal(&[], None, None),
            Err(ApiError::BadRequest(_))
        ));
    }

    #[test]
    fn clients_own_only_their_thread_key_namespace() {
        let client = ApiClientContext {
            id: 1,
            client_id: "acl_abc".to_owned(),
            user: None,
            speaker: None,
        };
        let owns = |key: &str| client.owns_thread_key(&ThreadKey::parse(key).unwrap());

        assert!(owns("api:acl_abc:eval-1"));
        for key in [
            "api:acl_abc:",
            "api:acl_abcd:eval-1",
            "api:acl_ab:c:eval-1",
            "api:eval-1",
            "slack:T1:C1:1.2",
        ] {
            assert!(!owns(key), "{key}");
        }
    }

    #[tokio::test]
    async fn clients_release_only_sandboxes_of_their_own_sessions() {
        let client = ApiClientContext {
            id: 1,
            client_id: "acl_abc".to_owned(),
            user: None,
            speaker: None,
        };
        let state = AppState::unready(crate::ApiAuthConfig::testing("test-secret"));
        let check = async |key: &str| {
            crate::routes::authorize_api_client_session(
                &state,
                &client,
                &axum::http::Method::DELETE,
                "/api/session/{thread_key}/sandbox",
                Some(&ThreadKey::parse(key).unwrap()),
            )
            .await
        };

        // Own namespace reaches the live session/principal check (503 while unready).
        assert!(matches!(
            check("api:acl_abc:eval-1").await,
            Err(ApiError::ServiceUnavailable(_))
        ));
        assert!(matches!(
            check("api:acl_other:eval-1").await,
            Err(ApiError::Forbidden(_))
        ));
        assert!(matches!(
            check("slack:T1:C1:1.2").await,
            Err(ApiError::Forbidden(_))
        ));
    }

    #[test]
    fn mirror_preview_only_uses_public_user_text() {
        let line = |kind: &str, content: Value| {
            json!({"type":kind,"message":{"content":content}, "metadata":{"text":"hidden"}})
                .to_string()
        };
        let parts = json!([
            {"type":"text","text":"# Requester Context"},
            {"type":"text","text":"😃".repeat(241)},
            {"type":"image","text":"hidden"}
        ]);
        assert_eq!(prompt_preview(&[line("user", parts)]), "😃".repeat(240));
        assert_eq!(prompt_preview(&[line("assistant", json!("hidden"))]), "");
        assert_eq!(
            prompt_preview(&[line("user", json!([{"type":"file","text":"hidden"}]))]),
            ""
        );
        assert_eq!(
            prompt_preview(&[line("user", json!("# Requester Context private"))]),
            ""
        );
        assert_eq!(prompt_preview(&["malformed".into()]), "");
    }

    #[test]
    fn api_client_metadata_nests_caller_keys() {
        assert_eq!(
            api_client_metadata(
                "acl_x",
                Some(json!({ "slack_user_id": "U1", "requester_principal_foreign_id": "p" }))
            ),
            json!({
                "api_client_id": "acl_x",
                "client_metadata": { "slack_user_id": "U1", "requester_principal_foreign_id": "p" }
            })
        );
        assert_eq!(
            api_client_metadata("acl_x", None),
            json!({ "api_client_id": "acl_x" })
        );
    }

    #[test]
    fn client_credentials_accepts_basic_or_form_but_not_both() {
        let mut headers = HeaderMap::new();
        let encoded = general_purpose::STANDARD.encode("acl_x:acs_s%2Bcret");
        headers.insert(
            header::AUTHORIZATION,
            format!("Basic {encoded}").parse().unwrap(),
        );
        assert_eq!(
            client_credentials(&headers, &TokenRequest::default()).unwrap(),
            ("acl_x".to_owned(), "acs_s+cret".to_owned())
        );

        let form = TokenRequest {
            client_id: Some("acl_x".to_owned()),
            client_secret: Some("acs_secret".to_owned()),
            ..TokenRequest::default()
        };
        assert_eq!(
            client_credentials(&HeaderMap::new(), &form).unwrap(),
            ("acl_x".to_owned(), "acs_secret".to_owned())
        );
        assert_eq!(
            client_credentials(&headers, &form).unwrap_err().error,
            "invalid_request"
        );
        assert_eq!(
            client_credentials(&HeaderMap::new(), &TokenRequest::default())
                .unwrap_err()
                .error,
            "invalid_client"
        );
    }

    #[tokio::test]
    async fn event_streams_end_with_an_error_only_when_access_ends() {
        let cut: Vec<_> =
            end_events_when(stream::pending::<Result<Event, Infallible>>(), ready(()))
                .collect()
                .await;
        assert_eq!(cut.len(), 1, "a revoked stream ends with one error event");

        let finished: Vec<_> = end_events_when(
            stream::iter([Ok(Event::default().data("line"))]),
            std::future::pending(),
        )
        .collect()
        .await;
        assert_eq!(
            finished.len(),
            1,
            "a stream that finishes on its own adds nothing"
        );
    }

    #[test]
    fn rotating_the_secret_changes_its_fingerprint() {
        let original = hex::encode(Sha256::digest(b"acs_original"));
        let rotated = hex::encode(Sha256::digest(b"acs_rotated"));
        assert_eq!(secret_fingerprint(&original), secret_fingerprint(&original));
        assert_ne!(secret_fingerprint(&original), secret_fingerprint(&rotated));
        assert!(!original.contains(&secret_fingerprint(&original)));
    }

    #[test]
    fn secret_matches_only_the_stored_digest() {
        let digest = hex::encode(Sha256::digest(b"acs_secret"));
        assert!(secret_matches(&digest, "acs_secret"));
        assert!(!secret_matches(&digest, "acs_other"));
        assert!(!secret_matches("", "acs_secret"));
    }

    #[test]
    fn foreign_slack_workspace_is_refused_even_on_unlisted_channel() {
        let policy =
            json!({"C12345678": {"team_id": "T12345678", "allowed_user_ids": ["U12345678"]}})
                .to_string();
        let admission = SessionAdmission::from_settings(|name| {
            (name == "API_RS_CHANNEL_USER_POLICY").then(|| policy.clone())
        })
        .unwrap();
        assert!(!channel_row_allowed(
            &admission,
            "C87654321",
            "T12345678",
            Some(("T99999999", "U99999999"))
        ));
        assert!(channel_row_allowed(
            &admission,
            "C87654321",
            "T12345678",
            Some(("T12345678", "U23456789"))
        ));
        assert!(channel_row_allowed(
            &admission,
            "C87654321",
            "T12345678",
            None
        ));
        assert!(!channel_row_allowed(
            &admission,
            "C12345678",
            "T12345678",
            Some(("T99999999", "U12345678"))
        ));
        assert!(channel_row_allowed(
            &admission,
            "C12345678",
            "T12345678",
            Some(("T12345678", "U12345678"))
        ));
        assert!(!channel_row_allowed(
            &admission,
            "C12345678",
            "T12345678",
            None
        ));
    }

    #[test]
    fn granted_scopes_must_belong_to_the_client() {
        let client = vec!["sessions:read".to_owned(), "sessions:write".to_owned()];
        assert_eq!(granted_scopes(&client, None).unwrap(), client);
        assert_eq!(
            granted_scopes(&client, Some(" sessions:read sessions:read ")).unwrap(),
            vec!["sessions:read".to_owned()]
        );
        assert_eq!(
            granted_scopes(&client[..1], Some("sessions:write"))
                .unwrap_err()
                .error,
            "invalid_scope"
        );
    }
}

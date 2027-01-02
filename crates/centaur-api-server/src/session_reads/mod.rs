//! Read-only machine client discovery and public session history.
use axum::{
    Extension, Json,
    extract::{Path, Query, State},
};
use base64::{Engine as _, engine::general_purpose::URL_SAFE_NO_PAD};
use centaur_console_db::{SessionReader, oid, session_reader, validation::rules::matches};
use centaur_session_core::{AppChat, ThreadKey, public_user_message_metadata};
use serde::Deserialize;
use serde_json::{Value, json};
use sqlx::{PgConnection, Row, postgres::PgRow};
use time::{OffsetDateTime, format_description::well_known::Rfc3339};

use crate::{
    ApiError, AppState,
    api_clients::{ApiClientContext, ChannelPrincipal},
};

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct ListQuery {
    view: String,
    user_email: Option<String>,
    limit: Option<u32>,
    cursor: Option<String>,
    active_within_hours: Option<i32>,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct TranscriptQuery {
    limit: Option<u32>,
    #[serde(alias = "before_id")]
    before: Option<String>,
    user_email: Option<String>,
}

fn invalid() -> ApiError {
    ApiError::BadRequest("invalid session query".into())
}

fn require_client(
    client: Option<Extension<ApiClientContext>>,
) -> Result<ApiClientContext, ApiError> {
    client
        .map(|Extension(c)| c)
        .ok_or_else(|| ApiError::Forbidden("API client required".into()))
}

/// The person, with their Slack picture only on a Slack thread that names them.
/// Slack IDs elsewhere are the client's own claim.
fn author(fields: &Value, slack_thread: bool) -> Value {
    let fields = public_user_message_metadata(fields);
    let display = fields
        .get("slack_display_name")
        .or_else(|| fields.get("user_name"));
    let user = fields
        .get("slack_user_id")
        .or_else(|| fields.get("user_id"));
    let principal = fields.get("principal_id");
    if display.is_none() && user.is_none() && principal.is_none() {
        return Value::Null;
    }
    let mut person =
        json!({"display_name": display, "slack_user_id": user, "principal_id": principal});
    if slack_thread && display.is_some() {
        add_avatar(&mut person);
    }
    person
}

/// Adds `avatar_url` when the person's Slack picture is already known.
fn add_avatar(person: &mut Value) {
    if let Some(url) = person["slack_user_id"]
        .as_str()
        .and_then(crate::slack_proxy::slack_avatar_url)
    {
        person["avatar_url"] = url.into();
    }
}

fn timestamp(row: &PgRow, key: &str) -> Result<String, ApiError> {
    row.try_get::<OffsetDateTime, _>(key)?
        .format(&Rfc3339)
        .map_err(|e| ApiError::Internal(e.to_string()))
}

fn summary(row: PgRow) -> Result<Value, ApiError> {
    let fields = |key: &str| {
        row.try_get::<Option<Value>, _>(key)
            .map(Option::unwrap_or_default)
    };
    let channel = fields("channel")?;
    // The execution's own origin survives a steer. An ownerless turn by
    // itself proves nothing, even in a thread created by a scheduled job.
    let active = fields("active_turn_owner")?;
    let author = |fields: &Value| author(fields, !channel.is_null());
    let participants = fields("participants")?;
    let participants: Vec<_> = participants
        .as_array()
        .into_iter()
        .flatten()
        .map(author)
        .filter(|a| !a.is_null())
        .collect();
    Ok(json!({
        "thread_key": row.try_get::<String, _>("thread_key")?,
        "title": row.try_get::<Option<String>, _>("title")?,
        "source": if channel.is_null() { "api" } else { "slack_channel" },
        "channel": channel,
        "status": row.try_get::<String, _>("status")?,
        "owner": author(&fields("owner")?),
        "participants": participants,
        "active_execution_id": row.try_get::<Option<String>, _>("active_execution_id")?,
        "latest_turn": fields("latest_turn")?,
        "active_turn_owner": author(&active),
        "active_client_message_id": row.try_get::<Option<String>, _>("active_client_message_id")?,
        "active_turn_is_workflow": active["source"] == centaur_workflows::WORKFLOW_SOURCE,
        "last_event_id": row.try_get::<i64, _>("last_event_id")?,
        "last_activity_at": timestamp(&row,"last_activity_at")?,
        "created_at": timestamp(&row,"created_at")?,
        "message_count": row.try_get::<i64, _>("message_count")?,
        "preview": row.try_get::<Option<String>, _>("preview")?,
        "user_relation": {
            "is_owner": row.try_get::<bool, _>("is_owner")?,
            "is_participant": row.try_get::<bool, _>("is_participant")?,
            "is_mentioned": row.try_get::<bool, _>("is_mentioned")?,
        }
    }))
}

async fn reader(
    state: &AppState,
    email: Option<&str>,
    channels: &[ChannelPrincipal],
) -> Result<SessionReader, ApiError> {
    let Some(email) = email.map(str::trim) else {
        return Ok(SessionReader::default());
    };
    if !matches(
        r"\A[A-Za-z0-9_+%'-]+(?:\.[A-Za-z0-9_+%'-]+)*@[A-Za-z0-9](?:[A-Za-z0-9-]*[A-Za-z0-9])?(?:\.[A-Za-z0-9](?:[A-Za-z0-9-]*[A-Za-z0-9])?)+\z",
        email,
    ) {
        return Err(invalid());
    }
    let mut user = session_reader(&state.console_db()?, email).await?;
    if !user.has_slack_identity
        && let Some(email) = user.email.as_deref()
        && let Some(team) = channels.first().and_then(|c| c.channel["team_id"].as_str())
        && channels.iter().all(|c| c.channel["team_id"] == team)
        && let Some(id) = crate::slack_proxy::slack_reader_id(team, email).await
    {
        user.team_id = Some(team.to_owned());
        user.subject = Some(id);
    }
    Ok(user)
}

fn resolved_user(user: &SessionReader) -> Value {
    let principal = user.principal_id.map(|id| oid("prn", id));
    if user.subject.is_none() && principal.is_none() {
        return Value::Null;
    }
    let mut person =
        json!({"slack_team_id":user.team_id,"slack_user_id":user.subject,"principal_id":principal});
    add_avatar(&mut person);
    person
}

// PostgreSQL resolves relation names before planning even unreachable branches.
async fn has_brain(conn: &mut PgConnection) -> Result<bool, ApiError> {
    Ok(sqlx::query_scalar(
        "SELECT to_regclass('nanocode.log_turns') IS NOT NULL
            AND to_regclass('nanocode.thread_sessions') IS NOT NULL",
    )
    .fetch_one(conn)
    .await?)
}

macro_rules! with_brain {
    ($available:expr, $($sql:expr),+) => {
        if $available {
            concat!(include_str!("brain.sql"), $($sql),+)
        } else {
            concat!(include_str!("no_brain.sql"), $($sql),+)
        }
    };
}

#[allow(clippy::too_many_arguments)]
async fn summaries(
    conn: &mut PgConnection,
    user: &SessionReader,
    client: &ApiClientContext,
    channels: &[ChannelPrincipal],
    attached_principals: &[String],
    key: Option<&str>,
    query: &ListQuery,
    limit: u32,
) -> Result<Vec<Value>, ApiError> {
    let principals: Vec<_> = user
        .principal_id
        .map(|id| oid("prn", id))
        .into_iter()
        .chain(user.foreign_id.clone())
        .collect();
    let grants = Value::Object(
        channels
            .iter()
            .map(|c| {
                (
                    c.principal.clone(),
                    json!({"channel":c.channel,"teamless":c.teamless}),
                )
            })
            .collect(),
    );
    let cursor = query
        .cursor
        .as_ref()
        .map(|s| {
            let bytes = URL_SAFE_NO_PAD.decode(s).map_err(|_| invalid())?;
            let (date, key): (String, String) =
                serde_json::from_slice(&bytes).map_err(|_| invalid())?;
            Ok::<_, ApiError>((
                OffsetDateTime::parse(&date, &Rfc3339).map_err(|_| invalid())?,
                key,
            ))
        })
        .transpose()?;
    let (date, after) = cursor.unzip();
    sqlx::query(with_brain!(
        has_brain(conn).await?,
        include_str!("summaries.sql"),
        include_str!("public_messages.sql"),
        include_str!("page.sql")
    ))
    .bind(grants)
    .bind(client.thread_key_prefix())
    .bind(key)
    .bind(&query.view)
    .bind(&user.team_id)
    .bind(&user.subject)
    .bind(principals)
    .bind(&user.email)
    .bind(query.active_within_hours.unwrap_or(168))
    .bind(date)
    .bind(after)
    .bind(i64::from(limit))
    .bind(attached_principals)
    .fetch_all(conn)
    .await?
    .into_iter()
    .map(summary)
    .collect()
}

/// The email to read as. A verified person is always themselves.
fn reader_email<'a>(
    client: &'a ApiClientContext,
    requested: Option<&'a str>,
) -> Result<Option<&'a str>, ApiError> {
    let Some(user) = client.user() else {
        return Ok(requested);
    };
    if requested.is_some_and(|email| !email.trim().eq_ignore_ascii_case(&user.email)) {
        return Err(ApiError::Forbidden(
            "user_email is not the verified user".into(),
        ));
    }
    Ok(Some(&user.email))
}

/// The principals whose native sessions this request may read.
async fn native_principals(
    state: &AppState,
    client: &ApiClientContext,
) -> Result<Vec<String>, ApiError> {
    let admission = state.session_admission();
    if !admission.native_sessions_allowed()
        && (client.user().is_some() || !admission.has_native_principals())
    {
        return Ok(Vec::new());
    }
    if let Some(user) = client.user() {
        return Ok(std::iter::once(user.principal.clone())
            .chain(user.foreign_id.clone())
            .collect());
    }
    Ok(client
        .principals(&state.console_db()?)
        .await?
        .into_iter()
        .filter(|p| admission.native_principal_allowed(p.foreign_id.as_deref()))
        .map(|p| oid("prn", p.principal_id))
        .collect())
}

pub(crate) async fn list(
    State(state): State<AppState>,
    client: Option<Extension<ApiClientContext>>,
    Query(query): Query<ListQuery>,
) -> Result<Json<Value>, ApiError> {
    let client = require_client(client)?;
    let limit = query.limit.unwrap_or(50);
    if !(1..=100).contains(&limit)
        || !(1..=720).contains(&query.active_within_hours.unwrap_or(168))
        || !matches!(query.view.as_str(), "my" | "all_active")
        || (query.view == "my" && query.user_email.is_none() && client.user().is_none())
    {
        return Err(invalid());
    }
    let console_db = state.console_db()?;
    let user_email = reader_email(&client, query.user_email.as_deref())?;
    let channels = client
        .channels(&console_db, state.session_admission(), None)
        .await?;
    let attached_principals = native_principals(&state, &client).await?;
    let user = reader(&state, user_email, &channels).await?;
    let mut rows = summaries(
        &mut *state.pool()?.acquire().await?,
        &user,
        &client,
        &channels,
        &attached_principals,
        None,
        &query,
        limit + 1,
    )
    .await?;
    let next = if rows.len() > limit as usize {
        rows.pop();
        let last = &rows[limit as usize - 1];
        Some(URL_SAFE_NO_PAD.encode(serde_json::to_vec(&(
            &last["last_activity_at"],
            &last["thread_key"],
        ))?))
    } else {
        None
    };
    Ok(Json(json!({
        "resolved_user":resolved_user(&user),
        "view": query.view,
        "eligible_channel_count": channels.len(),
        "sessions": rows,
        "next_cursor": next,
    })))
}

pub(crate) async fn transcript(
    State(state): State<AppState>,
    client: Option<Extension<ApiClientContext>>,
    channel: Option<Extension<ChannelPrincipal>>,
    Path(key): Path<String>,
    Query(query): Query<TranscriptQuery>,
) -> Result<Json<Value>, ApiError> {
    let client = require_client(client)?;
    let limit = query.limit.unwrap_or(100);
    if !(1..=200).contains(&limit) {
        return Err(invalid());
    }
    let user_email = reader_email(&client, query.user_email.as_deref())?;
    let channels = channel.map(|Extension(c)| c);
    let attached_principals: Vec<String> = if channels.is_none() {
        native_principals(&state, &client).await?
    } else {
        Vec::new()
    };
    let user = reader(&state, user_email, channels.as_slice()).await?;
    let filter = ListQuery {
        view: "single".into(),
        user_email: None,
        limit: None,
        cursor: None,
        active_within_hours: None,
    };
    let mut tx = state.pool()?.begin().await?;
    sqlx::query("SET TRANSACTION ISOLATION LEVEL REPEATABLE READ, READ ONLY")
        .execute(&mut *tx)
        .await?;
    let session = summaries(
        &mut tx,
        &user,
        &client,
        channels.as_slice(),
        &attached_principals,
        Some(&key),
        &filter,
        1,
    )
    .await?
    .pop()
    .ok_or_else(|| ApiError::NotFound("session not found".into()))?;
    let personal = ThreadKey::parse(&key)?.app_chat() == Some(AppChat::Personal);
    let mut rows = sqlx::query(with_brain!(
        has_brain(&mut tx).await?,
        "page AS (SELECT thread_key,harness_type,updated_at FROM sessions WHERE thread_key=$1),",
        include_str!("public_messages.sql"),
        include_str!("transcript.sql")
    ))
    .bind(key)
    .bind(query.before)
    .bind(i64::from(limit) + 1)
    .fetch_all(&mut *tx)
    .await?;
    tx.commit().await?;
    let more = rows.len() > limit as usize;
    rows.truncate(limit as usize);
    let slack_thread = !session["channel"].is_null();
    let mut messages = Vec::new();
    for row in rows.into_iter().rev() {
        let metadata: Value = row.try_get("metadata")?;
        let role: &str = row.try_get("role")?;
        let slack_ts = metadata["slack_ts"]
            .as_str()
            .or_else(|| metadata["message_id"].as_str())
            .filter(|s| matches(r"\A[0-9]+\.[0-9]+\z", s));
        let mut message = json!({
            "id": row.try_get::<String, _>("id")?,
            "role": role,
            "author": if role == "user" { author(&metadata, slack_thread) } else { Value::Null },
            "text": row.try_get::<String, _>("body")?,
            "created_at": timestamp(&row,"created_at")?,
            "slack_ts": slack_ts,
            "execution_id": row.try_get::<Option<String>, _>("execution_id")?,
        });
        // The private owner can reconcile a lost save receipt. Do not
        // expose caller-supplied keys on shared or foreign transcripts.
        if personal
            && role == "user"
            && metadata["api_client_id"] == client.client_id
            && let Some(id) = row.try_get::<Option<String>, _>("client_message_id")?
        {
            message["client_message_id"] = json!(id);
        }
        if let Some(files) = row.try_get::<Option<Value>, _>("files")?
            && files.as_array().is_some_and(|a| !a.is_empty())
        {
            message["attachments"] = files;
        }
        messages.push(message);
    }
    let next = more.then(|| &messages[0]["id"]);
    Ok(Json(json!({
        "session": session,
        "messages": messages,
        "resolved_user":resolved_user(&user),
        "last_event_id": session["last_event_id"],
        "has_more": more,
        "next_cursor": next,
    })))
}

#[cfg(test)]
mod tests_db;

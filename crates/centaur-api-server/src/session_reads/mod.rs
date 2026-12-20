//! Read-only machine client discovery and public session history.
use axum::{
    Extension, Json,
    extract::{Path, Query, State},
};
use base64::{Engine as _, engine::general_purpose::URL_SAFE_NO_PAD};
use centaur_console_db::{SessionReader, oid, session_reader, validation::rules::matches};
use centaur_session_core::public_user_message_metadata;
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

fn author(fields: &Value) -> Value {
    let fields = public_user_message_metadata(fields);
    let display = fields
        .get("slack_display_name")
        .or_else(|| fields.get("user_name"));
    let user = fields.get("slack_user_id");
    let principal = fields.get("principal_id");
    if display.is_none() && user.is_none() && principal.is_none() {
        return Value::Null;
    }
    json!({"display_name": display, "slack_user_id": user, "principal_id": principal})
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
        "active_turn_owner": author(&fields("active_turn_owner")?),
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

async fn reader(state: &AppState, email: Option<&str>) -> Result<SessionReader, ApiError> {
    let Some(email) = email.map(str::trim) else {
        return Ok(SessionReader::default());
    };
    if !matches(
        r"\A[A-Za-z0-9_+%'-]+(?:\.[A-Za-z0-9_+%'-]+)*@[A-Za-z0-9](?:[A-Za-z0-9-]*[A-Za-z0-9])?(?:\.[A-Za-z0-9](?:[A-Za-z0-9-]*[A-Za-z0-9])?)+\z",
        email,
    ) {
        return Err(invalid());
    }
    Ok(session_reader(&state.console_db()?, email).await?)
}

async fn summaries(
    conn: &mut PgConnection,
    user: SessionReader,
    client: &ApiClientContext,
    channels: &[ChannelPrincipal],
    key: Option<&str>,
    query: &ListQuery,
    limit: u32,
) -> Result<Vec<Value>, ApiError> {
    let principals: Vec<_> = user
        .principal_id
        .map(|id| oid("prn", id))
        .into_iter()
        .chain(user.foreign_id)
        .collect();
    let grants = Value::Object(
        channels
            .iter()
            .map(|c| (c.principal.clone(), c.channel.clone()))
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
    sqlx::query(concat!(
        include_str!("public_messages.sql"),
        include_str!("summaries.sql")
    ))
    .bind(grants)
    .bind(client.thread_key_prefix())
    .bind(key)
    .bind(&query.view)
    .bind(user.team_id)
    .bind(user.subject)
    .bind(principals)
    .bind(user.email)
    .bind(query.active_within_hours.unwrap_or(168))
    .bind(date)
    .bind(after)
    .bind(i64::from(limit))
    .fetch_all(conn)
    .await?
    .into_iter()
    .map(summary)
    .collect()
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
        || (query.view == "my" && query.user_email.is_none())
    {
        return Err(invalid());
    }
    let user = reader(&state, query.user_email.as_deref()).await?;
    let channels = client.channels(&state.console_db()?, None).await?;
    let mut rows = summaries(
        &mut *state.pool()?.acquire().await?,
        user,
        &client,
        &channels,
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
    let user = reader(&state, query.user_email.as_deref()).await?;
    let channels = channel.map(|Extension(c)| c);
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
        user,
        &client,
        channels.as_slice(),
        Some(&key),
        &filter,
        1,
    )
    .await?
    .pop()
    .ok_or_else(|| ApiError::NotFound("session not found".into()))?;
    let watermark: i64 = sqlx::query_scalar(
        "SELECT coalesce(max(event_id),0) FROM session_events WHERE thread_key=$1",
    )
    .bind(&key)
    .fetch_one(&mut *tx)
    .await?;
    let mut rows = sqlx::query(concat!(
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
    let mut messages = Vec::new();
    for row in rows.into_iter().rev() {
        let metadata: Value = row.try_get("metadata")?;
        let role: &str = row.try_get("role")?;
        let slack_ts = metadata["slack_ts"]
            .as_str()
            .or_else(|| metadata["message_id"].as_str())
            .filter(|s| matches(r"\A[0-9]+\.[0-9]+\z", s));
        messages.push(json!({
            "id": row.try_get::<String, _>("id")?,
            "role": role,
            "author": if role == "user" { author(&metadata) } else { Value::Null },
            "text": row.try_get::<String, _>("body")?,
            "created_at": timestamp(&row,"created_at")?,
            "slack_ts": slack_ts,
            "execution_id": row.try_get::<Option<String>, _>("execution_id")?,
        }));
    }
    let next = more.then(|| &messages[0]["id"]);
    Ok(Json(json!({
        "session": session,
        "messages": messages,
        "last_event_id": watermark,
        "has_more": more,
        "next_cursor": next,
    })))
}

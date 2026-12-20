use serde_json::Value;
use sqlx::{PgPool, Row};

use crate::{Error, Result};

/// A machine client of the api-rs session API, as Console stores it.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ApiClient {
    pub id: i64,
    pub name: String,
    /// Lowercase hex SHA-256 of the client secret.
    pub secret_digest: String,
    pub scopes: Vec<String>,
    pub allowed_thread_prefixes: Vec<String>,
    pub disabled: bool,
}

/// Only whole Slack channels can be delegated. Other namespaces have
/// different ownership rules and must never be granted by string prefix.
pub fn validate_thread_prefixes(prefixes: &[String]) -> Result<()> {
    for prefix in prefixes {
        // Leave room for a thread timestamp within ThreadKey's 512 bytes.
        if prefix.len() + "0.0".len() > 512
            || !crate::validation::rules::matches(
                r"\Aslack:T[A-Z0-9]+:C_?[A-Z0-9]+(?:_[A-Z0-9]+)*:\z",
                prefix,
            )
        {
            return Err(Error::InvalidData(
                "expected slack:<team_id>:<channel_id>:".into(),
            ));
        }
    }
    Ok(())
}

/// Resolve only the canonical principal of an active public channel. A Slack
/// channel id alone cannot distinguish a public channel from a private one.
pub async fn api_client_channel_principal(
    pool: &PgPool,
    team: &str,
    channel: &str,
    foreign_id: &str,
) -> Result<Option<i64>> {
    Ok(sqlx::query_scalar(
        "SELECT p.id FROM principals p JOIN slack_bot_channels c \
         ON c.team_id = p.slack_team_id AND c.channel_id = p.slack_channel_id \
         WHERE c.team_id = $1 AND c.channel_id = $2 AND c.active AND NOT c.archived AND NOT c.private \
           AND c.last_seen_at >= (now() AT TIME ZONE 'UTC') - interval '15 minutes' \
           AND p.kind = 'slack_channel' AND p.foreign_id = $3",
    )
    .bind(team)
    .bind(channel)
    .bind(foreign_id)
    .fetch_optional(pool)
    .await?)
}

/// A principal attached to an API client.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ApiClientPrincipal {
    pub principal_id: i64,
    pub foreign_id: Option<String>,
    pub default: bool,
}

pub async fn find_api_client(pool: &PgPool, id: i64) -> Result<Option<ApiClient>> {
    let Some(row) = sqlx::query(
        "SELECT id, name, secret_digest, scopes, allowed_thread_prefixes, \
                disabled_at IS NOT NULL AS disabled \
         FROM api_clients WHERE id = $1",
    )
    .bind(id)
    .fetch_optional(pool)
    .await?
    else {
        return Ok(None);
    };
    let scopes: Value = row.try_get("scopes")?;
    let scopes = scopes
        .as_array()
        .and_then(|scopes| {
            scopes
                .iter()
                .map(|scope| scope.as_str().map(str::to_owned))
                .collect::<Option<Vec<_>>>()
        })
        .ok_or_else(|| Error::InvalidData(format!("api client {id} scopes are not strings")))?;
    let allowed_thread_prefixes: Vec<String> = row.try_get("allowed_thread_prefixes")?;
    validate_thread_prefixes(&allowed_thread_prefixes)?;
    Ok(Some(ApiClient {
        id: row.try_get("id")?,
        name: row.try_get("name")?,
        secret_digest: row.try_get("secret_digest")?,
        scopes,
        allowed_thread_prefixes,
        disabled: row.try_get("disabled")?,
    }))
}

// Current ingress kinds plus legacy user kinds. Apply the same policy at
// selection time so old links and later principal edits cannot grant access.
pub(crate) const PERSONAL_KINDS: &[&str] = &[
    "console_user",
    "user",
    "slack_user",
    "slack_dm",
    "github_user",
    "teams_user",
];

/// The principals `api_client_id` may run sessions as.
pub async fn api_client_principals(
    pool: &PgPool,
    api_client_id: i64,
) -> Result<Vec<ApiClientPrincipal>> {
    let rows = sqlx::query(
        "SELECT p.id, p.foreign_id, l.\"default\" \
         FROM api_client_principals l JOIN principals p ON p.id = l.principal_id \
         WHERE l.api_client_id = $1 AND p.kind <> ALL($2) ORDER BY l.id",
    )
    .bind(api_client_id)
    .bind(PERSONAL_KINDS)
    .fetch_all(pool)
    .await?;
    rows.iter()
        .map(|row| {
            Ok(ApiClientPrincipal {
                principal_id: row.try_get("id")?,
                foreign_id: row.try_get("foreign_id")?,
                default: row.try_get("default")?,
            })
        })
        .collect()
}

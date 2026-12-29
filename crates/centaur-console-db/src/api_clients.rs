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
    pub allow_joined_public_slack_channels: bool,
    pub excluded_channel_roles: Vec<String>,
    pub excluded_channel_ids: Vec<String>,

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

#[derive(sqlx::FromRow)]
pub struct ApiClientChannel {
    pub team_id: String,
    pub channel_id: String,
    pub name: String,
    pub bot_user_id: String,
    pub principal_id: i64,
    pub teamless: bool,
    pub foreign_id: String,
}

/// Both single-thread authorization and discovery use this live grant.
pub async fn api_client_channels(
    pool: &PgPool,
    client_id: i64,
    channel: Option<(Option<&str>, &str)>,
) -> Result<Vec<ApiClientChannel>> {
    let (team, channel) = channel.unzip();
    Ok(sqlx::query_as(
        "WITH granted AS (
           -- Count active workspaces before filtering for visibility or a principal.
           SELECT c.*,count(*) OVER (PARTITION BY c.channel_id)=1 AS teamless,
                  a.excluded_channel_ids,a.excluded_channel_roles
         FROM api_clients a JOIN slack_bot_channels c ON
              a.allow_joined_public_slack_channels OR
              ('slack:' || c.team_id || ':' || c.channel_id || ':') = ANY(a.allowed_thread_prefixes)
         WHERE a.id=$1 AND a.disabled_at IS NULL
           AND c.active AND ($3::text IS NULL OR c.channel_id=$3)
         )
         SELECT c.team_id,c.channel_id,c.name,c.bot_user_id,p.id principal_id,p.foreign_id,c.teamless
         FROM granted c
         JOIN principals p ON c.team_id=p.slack_team_id AND c.channel_id=p.slack_channel_id
         WHERE ($2::text IS NULL OR c.team_id=$2)
           AND c.channel_id LIKE 'C%' AND NOT c.archived AND NOT c.private
           AND c.is_member AND NOT c.ext_shared
           AND c.last_seen_at >= (now() AT TIME ZONE 'UTC') - interval '15 minutes'
           AND c.channel_id <> ALL(c.excluded_channel_ids)
           AND p.kind='slack_channel' AND p.foreign_id IS NOT NULL
           AND NOT EXISTS (SELECT FROM principal_roles pr JOIN roles r ON r.id=pr.role_id
                WHERE pr.principal_id=p.id AND
                  (lower(coalesce(r.foreign_id,''))=ANY(c.excluded_channel_roles)
                   OR lower(coalesce(r.name,''))=ANY(c.excluded_channel_roles)))",
    )
    .bind(client_id)
    .bind(team.flatten())
    .bind(channel)
    .fetch_all(pool)
    .await?)
}

#[derive(Default, sqlx::FromRow)]
pub struct SessionReader {
    pub email: Option<String>,
    pub name: Option<String>,
    pub has_slack_identity: bool,
    pub principal_id: Option<i64>,
    pub foreign_id: Option<String>,
    pub team_id: Option<String>,
    pub subject: Option<String>,
}

/// Resolve the active user and only an unambiguous Slack pair, as in effective_credentials.sql.
pub async fn session_reader(pool: &PgPool, email: &str) -> Result<SessionReader> {
    let mut rows = sqlx::query_as::<_, SessionReader>(
        r"
        SELECT DISTINCT u.id, lower(trim(u.email)) email,nullif(trim(u.name),'') AS name,p.id principal_id,p.foreign_id,ui.team_id,ui.subject,
               EXISTS (SELECT FROM user_identities i WHERE i.user_id=u.id AND i.provider='slack') AS has_slack_identity
        FROM users u LEFT JOIN principals p ON p.kind='user' AND p.console_user_id=u.id
        LEFT JOIN user_identities ui ON ui.user_id=u.id AND ui.provider='slack'
          AND ui.subject ~ '^([UW][A-Z0-9]{8,}|USLACK)$' AND ui.team_id ~ '^[TE][A-Z0-9]{8,}$'
          AND NOT EXISTS (SELECT FROM user_identities other
            WHERE other.user_id=u.id AND other.provider='slack'
              AND (other.subject,other.team_id) IS DISTINCT FROM (ui.subject,ui.team_id))
        WHERE u.status='active' AND lower(trim(u.email))=lower(trim($1))
        LIMIT 2",
    )
    .bind(email)
    .fetch_all(pool)
    .await?;
    Ok(if rows.len() == 1 {
        rows.remove(0)
    } else {
        SessionReader::default()
    })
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
                allow_joined_public_slack_channels, excluded_channel_roles, excluded_channel_ids, \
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
        allow_joined_public_slack_channels: row.try_get("allow_joined_public_slack_channels")?,
        excluded_channel_roles: row.try_get("excluded_channel_roles")?,
        excluded_channel_ids: row.try_get("excluded_channel_ids")?,
        disabled: row.try_get("disabled")?,
    }))
}

// Current ingress kinds plus legacy user kinds. Apply the same policy at
// selection time so old links and later principal edits cannot grant access.
pub(crate) const PERSONAL_KINDS: &[&str] = &[
    "console_user",
    "external_slack_user",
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

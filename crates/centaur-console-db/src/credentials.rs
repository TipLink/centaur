use std::collections::BTreeSet;

use serde::de::DeserializeOwned;
use serde_json::Value;
use sqlx::{PgPool, Row};

use crate::{
    Error, Result,
    models::{Credential, CredentialData, CredentialKind, RequestRule},
};

const CREDENTIALS_SQL: &str = include_str!("../sql/effective_credentials.sql");

/// Default Console role foreign IDs whose credentials count as shared
/// (multiplayer) for trace scope classification.
pub const DEFAULT_SHARED_TRACE_ROLES: &[&str] = &["general", "infra"];

/// The Slack channels a principal may upload to, download from, and read the
/// history of, through direct permissions and its roles' permissions.
#[derive(Debug, Default, PartialEq, Eq)]
pub struct SlackChannels {
    pub upload: Vec<String>,
    pub download: Vec<String>,
    pub history: Vec<String>,
}

/// Every credential granted to `principal_id`, the always-available OAuth
/// wrappers granted directly to `requester_id`, and (at a lower tier so
/// primary always wins on conflict) every credential granted to
/// `fallback_principal_id`. Ordered by ascending tier, ascending priority,
/// kind, then id.
pub async fn load_credentials(
    pool: &PgPool,
    principal_id: i64,
    fallback_principal_id: Option<i64>,
    requester_id: Option<i64>,
) -> Result<Vec<Credential>> {
    let fallback_principal_id = fallback_principal_id.filter(|&id| id != principal_id);
    let rows = sqlx::query(CREDENTIALS_SQL)
        .bind(principal_id)
        .bind(requester_id)
        .bind(fallback_principal_id)
        .bind(DEFAULT_SHARED_TRACE_ROLES)
        .fetch_all(pool)
        .await?;
    rows.into_iter()
        .map(|row| {
            let id = row.try_get("credential_id")?;
            let kind_name: String = row.try_get("kind")?;
            let kind = CredentialKind::parse(&kind_name).ok_or_else(|| {
                Error::InvalidData(format!("credential {id} has unknown kind {kind_name:?}"))
            })?;
            let raw_data = row.try_get("credential")?;
            Ok(Credential {
                kind,
                id,
                tier: row.try_get("effective_tier")?,
                priority: row.try_get("effective_priority")?,
                data: credential_data(kind, id, raw_data)?,
                sources: deserialize_json(id, "sources", row.try_get("sources")?)?,
                rules: deserialize_json(id, "rules", row.try_get("rules")?)?,
            })
        })
        .collect()
}

/// Hosts that a turn reaches with more than the shared roles' credentials.
#[derive(Debug, Default, PartialEq, Eq)]
pub struct PrivateHosts {
    pub all: Vec<String>,
    /// Those that the requester's own credentials reach. The same host can also
    /// be reached with the room's.
    pub requester: Vec<String>,
}

/// Normalized lowercase hosts covered by credentials on this turn outside
/// `shared_roles` (e.g. a requester's personal OAuth app, a privileged role
/// outside `shared_roles`, or a personal `user` principal).
/// Returns `["*"]` when any non-shared credential is a personal principal,
/// fallback DM, Postgres DSN, or lacks an explicit host rule (fail closed).
pub async fn private_credential_hosts(
    pool: &PgPool,
    principal_id: i64,
    fallback_principal_id: Option<i64>,
    requester_id: Option<i64>,
    shared_roles: &[String],
) -> Result<PrivateHosts> {
    let unknown = || PrivateHosts {
        all: vec!["*".to_owned()],
        requester: vec!["*".to_owned()],
    };
    let fallback_principal_id = fallback_principal_id.filter(|&id| id != principal_id);
    if fallback_principal_id.is_some() {
        return Ok(unknown());
    }
    let kind: Option<String> = sqlx::query_scalar("SELECT kind FROM principals WHERE id = $1")
        .bind(principal_id)
        .fetch_optional(pool)
        .await?;
    if !matches!(kind.as_deref(), Some(k) if k != "user") {
        return Ok(unknown());
    }
    let rows = sqlx::query(CREDENTIALS_SQL)
        .bind(principal_id)
        .bind(requester_id)
        .bind(fallback_principal_id)
        .bind(shared_roles)
        .fetch_all(pool)
        .await?;
    let (mut all, mut requester) = (BTreeSet::new(), BTreeSet::new());
    for row in rows {
        let shared: bool = row.try_get("shared_scope")?;
        if shared {
            continue;
        }
        let id: i64 = row.try_get("credential_id")?;
        let kind_name: String = row.try_get("kind")?;
        let kind = CredentialKind::parse(&kind_name).ok_or_else(|| {
            Error::InvalidData(format!("credential {id} has unknown kind {kind_name:?}"))
        })?;
        let rules: Vec<RequestRule> = deserialize_json(id, "rules", row.try_get("rules")?)?;
        let hosts: Option<BTreeSet<String>> = rules
            .iter()
            .map(|rule| {
                let host = rule.host.as_deref()?.trim().to_ascii_lowercase();
                (!host.is_empty() && host != "*").then_some(host)
            })
            .collect();
        // Without a host on every rule it can reach anything.
        let hosts = hosts
            .filter(|hosts| kind != CredentialKind::PgDsn && !hosts.is_empty())
            .unwrap_or_else(|| BTreeSet::from(["*".to_owned()]));
        if row.try_get("from_requester")? {
            requester.extend(hosts.iter().cloned());
        }
        all.extend(hosts);
    }
    let list = |hosts: BTreeSet<String>| {
        if hosts.contains("*") {
            return vec!["*".to_owned()];
        }
        hosts.into_iter().collect()
    };
    Ok(PrivateHosts {
        all: list(all),
        requester: list(requester),
    })
}

pub async fn slack_channels(
    pool: &PgPool,
    principal_id: i64,
    fallback_principal_id: Option<i64>,
) -> Result<SlackChannels> {
    let fallback_principal_id = fallback_principal_id.filter(|&id| id != principal_id);
    let rows = sqlx::query(
        "SELECT channel_id, bool_or(upload_enabled) AS upload, bool_or(download_enabled) AS download, bool_or(history_enabled) AS history \
         FROM slack_channel_permissions \
         WHERE principal_id = $1 \
            OR role_id IN (SELECT role_id FROM principal_roles WHERE principal_id = $1) \
            OR ($2::bigint IS NOT NULL AND ( \
                principal_id = $2 \
                OR role_id IN (SELECT role_id FROM principal_roles WHERE principal_id = $2) \
            )) \
         GROUP BY channel_id ORDER BY channel_id",
    )
    .bind(principal_id)
    .bind(fallback_principal_id)
    .fetch_all(pool)
    .await?;
    let mut channels = SlackChannels::default();
    for row in rows {
        let channel: String = row.try_get("channel_id")?;
        if row.try_get("upload")? {
            channels.upload.push(channel.clone());
        }
        if row.try_get("download")? {
            channels.download.push(channel.clone());
        }
        if row.try_get("history")? {
            channels.history.push(channel);
        }
    }
    Ok(channels)
}

fn credential_data(kind: CredentialKind, id: i64, value: Value) -> Result<CredentialData> {
    Ok(match kind {
        CredentialKind::Static => CredentialData::Static(deserialize_json(id, "data", value)?),
        CredentialKind::GcpAuth => CredentialData::GcpAuth(deserialize_json(id, "data", value)?),
        CredentialKind::GcpIdToken => {
            CredentialData::GcpIdToken(deserialize_json(id, "data", value)?)
        }
        CredentialKind::AwsAuth => CredentialData::AwsAuth(deserialize_json(id, "data", value)?),
        CredentialKind::OauthToken => {
            CredentialData::OauthToken(deserialize_json(id, "data", value)?)
        }
        CredentialKind::PgDsn => CredentialData::PgDsn(deserialize_json(id, "data", value)?),
        CredentialKind::Hmac => CredentialData::Hmac(deserialize_json(id, "data", value)?),
    })
}

fn deserialize_json<T: DeserializeOwned>(
    credential_id: i64,
    field: &str,
    value: Value,
) -> Result<T> {
    serde_json::from_value(value).map_err(|error| {
        Error::InvalidData(format!(
            "credential {credential_id} has invalid {field}: {error}"
        ))
    })
}

#[cfg(test)]
mod tests {
    use serde_json::json;

    use super::credential_data;
    use crate::models::CredentialKind;

    #[test]
    fn malformed_required_credential_fields_are_rejected() {
        let error = credential_data(CredentialKind::GcpIdToken, 42, json!({}))
            .expect_err("audience is required");
        let message = error.to_string();

        assert!(message.contains("credential 42 has invalid data"));
        assert!(message.contains("missing field `audience`"));
    }
}

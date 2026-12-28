//! The canonical personal Slack app is only for individually approved calls.
//! Generic Slack integrations with different slugs retain their provider defaults.
use super::providers::{CodeExchangeResult, Provider, SLACK_KEY};
use centaur_console_db::{
    areas::oauth::{OauthApp, WrappingRule},
    oid,
};
use serde::{Deserialize, Serialize};

pub(super) fn exact_scopes(scopes: &[String]) -> bool {
    scopes.len() == 5
        && scopes.iter().any(|s| s == "groups:read")
        && scopes.iter().any(|s| s == "groups:history")
        && scopes.iter().any(|s| s == "chat:write")
        && scopes.iter().any(|s| s == "channels:read")
        && scopes.iter().any(|s| s == "channels:history")
}

// This travels inside the encrypted flow state. A change of user, principal,
// app client or workspace while the browser is away invalidates the flow.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize, sqlx::FromRow)]
pub(super) struct Binding {
    pub principal: i64,
    member: String,
    team: String,
    client_id: String,
}

impl Binding {
    pub(super) fn accepts(&self, provider: &Provider, result: &CodeExchangeResult) -> bool {
        let user = &result.response["authed_user"];
        result.response["ok"] == true
            && result.response["team"]["id"] == self.team
            && user["id"] == self.member
            && user["token_type"] == "user"
            && user["access_token"]
                .as_str()
                .is_some_and(|token| !token.trim().is_empty() && token == result.access_token)
            && exact_scopes(&provider.parse_granted_scopes(&user["scope"]))
    }

    pub(super) fn team(&self) -> &str {
        &self.team
    }
}

pub(super) async fn binding<'e>(
    db: impl sqlx::PgExecutor<'e>,
    app: &OauthApp,
    user: i64,
) -> Result<Option<Binding>, sqlx::Error> {
    if app.slug != SLACK_KEY
        || app.provider != SLACK_KEY
        || app.client_secret.as_deref().is_none_or(str::is_empty)
        || !app.enabled
        || app.shared
        || app.owner_only
        || app.always_available
        || !exact_scopes(&app.allowed_scopes)
    {
        return Ok(None);
    }
    let mut matches = sqlx::query_as::<_, Binding>(
        "SELECT p.id AS principal, i.subject AS member, i.team_id AS team, a.client_id
         FROM users u JOIN principals p ON p.console_user_id=u.id AND p.kind='user'
         JOIN user_identities i ON i.user_id=u.id AND i.provider='slack'
         JOIN oauth_apps a ON a.id=$2 AND a.updated_at=$3
         WHERE u.id=$1 AND u.status='active'
           AND nullif(trim(i.subject),'') IS NOT NULL AND nullif(trim(i.team_id),'') IS NOT NULL
           AND NOT EXISTS (SELECT FROM user_identities j WHERE j.provider='slack' AND j.id<>i.id
                   AND (j.user_id=u.id OR (j.team_id=i.team_id AND j.subject=i.subject)))",
    )
    .bind(user)
    .bind(app.id)
    .bind(app.updated_at)
    .fetch_all(db)
    .await?;
    Ok(if matches.len() == 1 {
        matches.pop()
    } else {
        None
    })
}

pub(super) async fn eligible(
    state: &crate::AppState,
    pool: &sqlx::PgPool,
    app: &OauthApp,
    user: i64,
) -> Result<Option<Binding>, sqlx::Error> {
    Ok(binding(pool, app, user).await?.filter(|b| {
        state
            .user_assertions()
            .sole_settings_owner(&oid("prn", b.principal))
    }))
}

pub(super) fn rules() -> Vec<WrappingRule> {
    vec![
        WrappingRule {
            host: "slack.com".to_owned(),
            http_methods: vec!["GET".to_owned()],
            paths: [
                "/api/conversations.list",
                "/api/conversations.info",
                "/api/conversations.history",
            ]
            .map(String::from)
            .into(),
        },
        WrappingRule {
            host: "slack.com".into(),
            http_methods: vec!["POST".into()],
            paths: vec!["/api/chat.postMessage".into()],
        },
    ]
}

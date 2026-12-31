//! The canonical personal Slack app is only for individually approved calls.
//! Generic Slack integrations with different slugs retain their provider defaults.
use super::providers::{CodeExchangeResult, Provider, SLACK_KEY};
use centaur_console_db::{
    areas::oauth::{OauthApp, WrappingRule},
    oid,
};
use serde::{Deserialize, Serialize};

const SCOPES: [&str; 5] = [
    "channels:read",
    "channels:history",
    "groups:read",
    "groups:history",
    "chat:write",
];

pub(super) fn exact_scopes(scopes: &[String]) -> bool {
    scopes.len() == SCOPES.len() && SCOPES.iter().all(|s| scopes.iter().any(|g| g == s))
}

/// Slack can grant these without being asked. They are never saved, and `rules` reaches nothing that
/// needs them: `identify` only tells whose token this is, and `search:read.public` searches public channels.
const IGNORED: [&str; 2] = ["identify", "search:read.public"];

/// Why Slack's answer cannot be used. Holds no code, token or ID, so it can be shown and logged.
pub(super) struct Refusal {
    pub reason: &'static str,
    pub message: String,
    pub missing: String,
    pub extra: String,
}

impl Refusal {
    fn new(reason: &'static str, message: &str) -> Self {
        Self {
            reason,
            message: message.to_owned(),
            missing: String::new(),
            extra: String::new(),
        }
    }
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
    pub(super) fn check(
        &self,
        provider: &Provider,
        result: &CodeExchangeResult,
    ) -> Result<(), Refusal> {
        let user = &result.response["authed_user"];
        if result.response["team"]["id"] != self.team {
            return Err(Refusal::new(
                "wrong_workspace",
                "You signed in to a different Slack workspace. Choose your linked workspace and try again.",
            ));
        }
        if user["id"] != self.member {
            return Err(Refusal::new(
                "wrong_account",
                "You signed in with a different Slack account. Choose your linked Slack account and try again.",
            ));
        }
        if result.response["ok"] != true
            || user["token_type"] != "user"
            || user["access_token"]
                .as_str()
                .is_none_or(|token| token.trim().is_empty() || token != result.access_token)
        {
            return Err(Refusal::new(
                "no_personal_token",
                "Slack did not return personal access. Try again.",
            ));
        }
        let granted = provider.parse_granted_scopes(&user["scope"]);
        let extra: Vec<_> = granted
            .iter()
            .map(String::as_str)
            .filter(|scope| !IGNORED.contains(scope) && !SCOPES.contains(scope))
            .collect();
        let missing: Vec<_> = SCOPES
            .into_iter()
            .filter(|scope| !granted.iter().any(|g| g == scope))
            .collect();
        let (missing, extra) = (missing.join(", "), extra.join(", "));
        let mut message = Vec::new();
        if !missing.is_empty() {
            message.push(format!("Slack did not grant these permissions: {missing}."));
        }
        if !extra.is_empty() {
            message.push(format!(
                "Slack granted permissions that are not allowed here: {extra}. Slack keeps permissions from earlier connections, so trying again will not help. Ask an admin for help. Do not remove the app in Slack, because that can disconnect it for everyone."
            ));
        }
        if message.is_empty() {
            return Ok(());
        }
        Err(Refusal {
            reason: if extra.is_empty() {
                "missing_permissions"
            } else {
                "extra_permissions"
            },
            message: message.join(" "),
            missing,
            extra,
        })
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
            .settings_owner(&oid("prn", b.principal))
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

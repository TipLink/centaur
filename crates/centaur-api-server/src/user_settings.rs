//! Self-service projections. Never serialize a Console record or OAuth credential.
use crate::{ApiError, AppState, api_clients::ApiClientContext};
use axum::{
    Extension, Json,
    extract::State,
    response::{IntoResponse, Response},
};
use centaur_console_db::{
    areas::{automation as db, oauth::DISCONNECTED_DEAD_REASON},
    decode_oid,
};
use serde_json::json;

pub(crate) async fn show(
    State(state): State<AppState>,
    client: Option<Extension<ApiClientContext>>,
) -> Result<Response, ApiError> {
    let (pool, uid, principal) = owner(&state, client).await?;
    view(&pool, uid, principal).await
}

async fn owner(
    state: &AppState,
    client: Option<Extension<ApiClientContext>>,
) -> Result<(sqlx::PgPool, i64, i64), ApiError> {
    let denied = || ApiError::Forbidden("personal settings unavailable".into());
    let viewer = client
        .as_deref()
        .and_then(|c| c.settings_user(state))
        .ok_or_else(denied)?;
    let principal = decode_oid("prn", &viewer.principal).ok_or_else(denied)?;
    let pool = state.console_db()?;
    let uid: i64 = sqlx::query_scalar("select u.id from users u join principals p on p.console_user_id=u.id where p.id=$1 and p.kind='user' and u.status='active' and lower(trim(u.email))=lower(trim($2))")
        .bind(principal).bind(&viewer.email).fetch_optional(&pool).await?.ok_or_else(denied)?;
    Ok((pool, uid, principal))
}

#[derive(serde::Deserialize)]
#[serde(tag = "kind", deny_unknown_fields)]
pub(crate) enum Change {
    #[serde(rename = "schedule")]
    Schedule { id: String, enabled: bool },
    #[serde(rename = "skill")]
    Skill {
        id: String,
        enabled: bool,
        version: i32,
    },
}

pub(crate) async fn change(
    State(state): State<AppState>,
    client: Option<Extension<ApiClientContext>>,
    Json(change): Json<Change>,
) -> Result<Response, ApiError> {
    let (pool, uid, principal) = owner(&state, client).await?;
    let rejected = || ApiError::BadRequest("Unable to update. Refresh settings.".into());
    match change {
        Change::Schedule { id, enabled } => {
            let id = decode_oid("tsk", &id).ok_or_else(rejected)?;
            let saved = db::update_task(
                &pool,
                db::TaskOwner::Author(uid),
                id,
                db::TaskDraft {
                    enabled: Some(enabled),
                    ..Default::default()
                },
            )
            .await?;
            saved.and_then(|write| write.task).ok_or_else(rejected)?;
        }
        Change::Skill {
            id,
            enabled,
            version,
        } => {
            let skill = db::owned_skill(&pool, uid, &id)
                .await?
                .ok_or_else(rejected)?;
            db::update_skill(
                &pool,
                &skill,
                db::SkillDraft {
                    listed_in_prompt: Some(enabled),
                    lock_version: Some(version),
                    lock_version_supplied: true,
                    ..Default::default()
                },
                None,
                None,
            )
            .await
            .map_err(|_| rejected())?;
        }
    }
    view(&pool, uid, principal).await
}

async fn view(pool: &sqlx::PgPool, uid: i64, principal: i64) -> Result<Response, ApiError> {
    let rows = sqlx::query_as::<_,(String,bool,Option<bool>)>(
        "select a.slug,a.enabled,b.dead from oauth_apps a left join lateral
        (select dead from broker_credentials where oauth_app_id=a.id and created_by_id=$1
         and dead_reason is distinct from $2 order by updated_at desc,id desc limit 1) b on true
         where not a.shared and a.slug in ('google-gmail-drafts','slack') and (a.enabled or b.dead is not null) order by a.slug")
        .bind(uid).bind(DISCONNECTED_DEAD_REASON).fetch_all(pool).await?;
    let mut integrations = Vec::new();
    for (slug, enabled, dead) in rows {
        let status = match dead {
            None => "available",
            Some(true) => "needs_reconnect",
            Some(false)
                if slug == "slack"
                    && !centaur_console_db::account_grants(pool, principal)
                        .await?
                        .iter()
                        .any(|g| g["app"] == "slack") =>
            {
                "needs_reconnect"
            }
            Some(false) => "connected",
        };
        integrations.push(json!({"slug":slug,"enabled":enabled,"status":status}));
    }
    let skills = db::list_skills(pool,Some(uid),db::SkillsTab::Mine,None).await?.into_iter().filter(|s|s.user_id==uid)
        .map(|s| json!({"id":s.oid(),"name":s.name,"description":s.description,"visibility":s.visibility,"updatedAt":s.updated_at,"listed":s.listed_in_prompt,"version":s.lock_version})).collect::<Vec<_>>();
    let tasks = db::list_author_tasks(pool, uid).await?;
    let schedules = db::console_payloads(pool,&tasks).await?.into_iter().map(|t| json!({
        "id":t.id,"name":t.name.unwrap_or_else(||"Scheduled task".into()),"prompt":t.prompt,"cronExpression":t.cron_expression,
        "timezone":t.timezone,"deliveryChannel":t.delivery_name.or(t.delivery_channel).unwrap_or_else(||"Direct message".into()),
        "enabled":t.enabled,"nextRunAt":t.next_run_at.map(centaur_console_db::timestamp::format_primitive),"lastRunAt":t.last_run_at.map(centaur_console_db::timestamp::format_primitive),"lastError":t.last_error.map(|_|"Last run failed")
    })).collect::<Vec<_>>();
    Ok((
        [("cache-control", "private, no-store")],
        Json(json!({"skills":skills,"schedules":schedules,"integrations":integrations})),
    )
        .into_response())
}

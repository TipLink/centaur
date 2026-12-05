//! Console's scheduled tasks, run by api-rs.
//!
//! Console stores the tasks; [`centaur_console_db::scheduled_tasks`] claims due
//! occurrences and records their outcome in Console's database. This module
//! drives it: a background loop starts due runs as `console_workflow` runs,
//! in-process. "Run now" is the Console's own route
//! (`console::areas::automation`). Slack's "Cancel schedule" button reaches
//! [`cancel_scheduled_task`] through the Slack ingress.

use std::time::Duration;

use axum::{
    Extension, Json,
    extract::{Path, State},
};
use centaur_console_db::{
    areas::automation::{SlackCancellation, cancel_from_slack},
    model::{ConsoleModel, ScheduledTask as ScheduledTaskModel},
    scheduled_tasks::{self, Outcome, RunRequest, StartError},
};
use centaur_workflows::{CreateWorkflowRunRequest, WorkflowRuntime, WorkflowRuntimeError};
use chrono::Utc;
use serde::Deserialize;
use serde_json::{Value, json};
use sqlx::PgPool;
use tokio::time::{MissedTickBehavior, interval};
use tracing::{info, warn};

use crate::{
    ApiError, AppState,
    auth::{AuthenticatedCaller, CallerClass},
};

/// How often due tasks are checked. Schedules have minute precision.
const TICK: Duration = Duration::from_secs(20);

/// Starts due scheduled tasks until the process exits.
pub fn spawn_scheduled_task_scheduler(console_db: PgPool, workflows: WorkflowRuntime) {
    tokio::spawn(async move {
        let mut ticker = interval(TICK);
        ticker.set_missed_tick_behavior(MissedTickBehavior::Delay);
        loop {
            ticker.tick().await;
            let start = |request| start_run(&workflows, request);
            match scheduled_tasks::run_due(&console_db, Utc::now(), start).await {
                Ok(outcomes) => outcomes.iter().for_each(log_outcome),
                Err(error) => warn!(%error, "failed to run due scheduled tasks"),
            }
        }
    });
    info!(
        tick_secs = TICK.as_secs(),
        "started scheduled task scheduler"
    );
}

fn log_outcome(outcome: &Outcome) {
    match outcome {
        Outcome::Started { task_id, run_id } => {
            info!(task_id, run_id = %run_id, "started scheduled task run");
        }
        Outcome::Failed { task_id, error } => {
            warn!(task_id, %error, "scheduled task run did not start");
        }
        Outcome::Deferred { task_id, error } => {
            warn!(task_id, %error, "scheduled task run did not start; retrying");
        }
    }
}

async fn start_run(workflows: &WorkflowRuntime, request: RunRequest) -> Result<String, StartError> {
    workflows
        .create_run(CreateWorkflowRunRequest {
            workflow_name: request.workflow_name.to_owned(),
            input: request.input,
            idempotency_key: Some(request.idempotency_key),
            harness_type: None,
            max_attempts: Some(request.max_attempts),
        })
        .await
        .map(|run| run.run_id)
        .map_err(|error| StartError {
            retryable: !matches!(
                error,
                WorkflowRuntimeError::BadRequest(_)
                    | WorkflowRuntimeError::Disabled(_)
                    | WorkflowRuntimeError::NotFound(_)
            ),
            message: error.to_string(),
        })
}

/// How long a cancellation may hold the Slack click before it is retried.
const CANCEL_TIMEOUT: Duration = Duration::from_secs(4);

/// The Slack click a "Cancel schedule" button reports.
#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct CancelScheduledTaskRequest {
    team_id: String,
    user_id: String,
    channel_id: String,
}

/// `POST /api/slack/scheduled-tasks/{task_id}/cancel`.
///
/// Only the authenticated Slack ingress may assert who clicked and where.
/// Console's database decides whether that click owns the task. The response
/// never carries the task's prompt or any other stored field.
pub(crate) async fn cancel_scheduled_task(
    State(state): State<AppState>,
    Extension(caller): Extension<AuthenticatedCaller>,
    Path(task_id): Path<String>,
    Json(request): Json<CancelScheduledTaskRequest>,
) -> Result<Json<Value>, ApiError> {
    if caller.class() != CallerClass::Ingress || caller.identity() != "slackbot" {
        return Err(ApiError::Forbidden(
            "schedule cancellation requires Slack ingress".to_owned(),
        ));
    }
    if !valid_cancellation(&task_id, &request) {
        return Err(ApiError::BadRequest(
            "invalid schedule cancellation".to_owned(),
        ));
    }
    let unavailable =
        || ApiError::ServiceUnavailable("schedule cancellation unavailable".to_owned());
    let pool = state.console_session_db().map_err(|_| unavailable())?;
    let not_found = || ApiError::NotFound("schedule no longer available".to_owned());
    let id = ScheduledTaskModel::decode_oid(&task_id).ok_or_else(not_found)?;
    let cancellation = tokio::time::timeout(
        CANCEL_TIMEOUT,
        cancel_from_slack(
            &pool,
            id,
            &request.team_id,
            &request.user_id,
            &request.channel_id,
        ),
    )
    .await
    .map_err(|_| unavailable())?
    .map_err(|error| {
        warn!(%error, "failed to cancel a scheduled task from Slack");
        unavailable()
    })?;
    match cancellation {
        SlackCancellation::Cancelled => {
            Ok(Json(json!({"data": {"id": task_id, "enabled": false}})))
        }
        SlackCancellation::NotAllowed => Err(ApiError::Forbidden(
            "only the schedule owner can cancel it here".to_owned(),
        )),
        SlackCancellation::NotFound => Err(not_found()),
    }
}

fn valid_cancellation(task_id: &str, request: &CancelScheduledTaskRequest) -> bool {
    let slack_id = |id: &str, prefixes: &[char]| {
        (2..=64).contains(&id.len())
            && id.starts_with(prefixes)
            && id
                .bytes()
                .all(|byte| byte.is_ascii_uppercase() || byte.is_ascii_digit())
    };
    task_id.strip_prefix("tsk_").is_some_and(|id| {
        !id.is_empty() && id.len() <= 64 && id.bytes().all(|byte| byte.is_ascii_alphanumeric())
    }) && slack_id(&request.team_id, &['T'])
        && slack_id(&request.user_id, &['U', 'W'])
        && slack_id(&request.channel_id, &['C', 'G', 'D'])
}

#[cfg(test)]
mod tests {
    use super::*;

    fn request(team_id: &str, user_id: &str, channel_id: &str) -> CancelScheduledTaskRequest {
        CancelScheduledTaskRequest {
            team_id: team_id.to_owned(),
            user_id: user_id.to_owned(),
            channel_id: channel_id.to_owned(),
        }
    }

    #[test]
    fn cancellation_accepts_only_well_formed_slack_and_task_ids() {
        let click = || request("T12345678", "U12345678", "C12345678");
        assert!(valid_cancellation("tsk_A123", &click()));
        assert!(valid_cancellation(
            "tsk_A123",
            &request("T12345678", "W12345678", "D12345678")
        ));
        for task_id in ["", "tsk_", "tsk_../another", "task_A123", "tsk_A 1"] {
            assert!(!valid_cancellation(task_id, &click()), "{task_id}");
        }
        assert!(!valid_cancellation(
            &format!("tsk_{}", "a".repeat(65)),
            &click()
        ));
        for click in [
            request("U12345678", "U12345678", "C12345678"),
            request("T12345678", "T12345678", "C12345678"),
            request("T12345678", "U12345678", "U12345678"),
            request("T12345678", "U12345678\n", "C12345678"),
            request("t12345678", "U12345678", "C12345678"),
            request("T", "U12345678", "C12345678"),
        ] {
            assert!(!valid_cancellation("tsk_A123", &click));
        }
    }

    #[test]
    fn cancellation_rejects_caller_selected_ownership_fields() {
        let context =
            json!({"team_id": "T12345678", "user_id": "U12345678", "channel_id": "C12345678"});
        assert!(serde_json::from_value::<CancelScheduledTaskRequest>(context.clone()).is_ok());
        for body in [
            json!({"data": context}),
            json!({"team_id": "T12345678", "channel_id": "C12345678"}),
            json!({"team_id": "T12345678", "user_id": ["U12345678"], "channel_id": "C12345678"}),
            json!({"team_id": "T12345678", "user_id": "U12345678", "channel_id": "C12345678", "author_id": "usr_1"}),
        ] {
            assert!(serde_json::from_value::<CancelScheduledTaskRequest>(body).is_err());
        }
    }
}

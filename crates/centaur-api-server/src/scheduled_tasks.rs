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
use centaur_session_core::HarnessType;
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

/// Starts one run of a task, for the scheduler and for "Run now".
pub(crate) async fn start_run(
    workflows: &WorkflowRuntime,
    request: RunRequest,
) -> Result<String, StartError> {
    let served = std::env::var("BRAIN_ALLOWED_SLACK_CHANNELS").ok();
    let harness_type = run_harness(
        &request.input,
        served.as_deref(),
        workflows.default_harness(),
    )?;
    workflows
        .create_run(CreateWorkflowRunRequest {
            workflow_name: request.workflow_name.to_owned(),
            input: request.input,
            idempotency_key: Some(request.idempotency_key),
            harness_type,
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

/// The harness for a task that names none. `None` keeps the deployment's.
///
/// `served` is Brain's own `BRAIN_ALLOWED_SLACK_CHANNELS`, when api-rs has it
/// too. Brain checks a Slack thread's channel against that list, but a scheduled
/// run's thread names no channel. So the delivery channel is checked here: a
/// task runs on Brain only where Brain also serves Slack.
fn run_harness(
    input: &Value,
    served: Option<&str>,
    default: &HarnessType,
) -> Result<Option<HarnessType>, StartError> {
    let Some(served) = served else {
        return Ok(None);
    };
    let lists = |wanted: &str| served.split(',').any(|entry| entry.trim() == wanted);
    let on_brain = lists("wf:console_workflow")
        && input["channel"]
            .as_str()
            .is_some_and(|id| id.starts_with(['C', 'D', 'G']) && lists(id));
    match input["harness"].as_str() {
        None if on_brain => Ok(Some(HarnessType::Nanocode)),
        // The workflow host fills in a missing harness. Keep unlisted channels
        // on the sandbox path even if the deployment switches to Brain.
        None if *default == HarnessType::Nanocode => Ok(Some(HarnessType::ClaudeCode)),
        None => Ok(None),
        Some("nanocode") if !on_brain => Err(StartError {
            retryable: false,
            message: "Nanocode is not available for this delivery channel".to_owned(),
        }),
        Some(_) => Ok(None),
    }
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

    /// What a task does: `Ok(None)` keeps the deployment's harness or its own.
    fn harness(
        channel: &str,
        harness: Option<&str>,
        served: Option<&str>,
    ) -> Result<Option<HarnessType>, String> {
        let mut input = json!({ "channel": channel });
        if let Some(harness) = harness {
            input["harness"] = json!(harness);
        }
        run_harness(&input, served, &HarnessType::ClaudeCode).map_err(|error| {
            assert!(!error.retryable);
            error.message
        })
    }

    const SERVED: Option<&str> = Some("C0BRAIN, wf:console_workflow,api:acl_a:");

    #[test]
    fn a_task_without_a_harness_runs_on_brain_where_brain_serves_its_channel() {
        let brain = Ok(Some(HarnessType::Nanocode));
        assert_eq!(harness("C0BRAIN", None, SERVED), brain);
        for other in ["C0OTHER", "U0PERSON", "", "C0BRAI"] {
            assert_eq!(harness(other, None, SERVED), Ok(None), "{other}");
        }
        // Brain takes no scheduled runs, or api-rs does not know its list.
        for served in [Some("C0BRAIN"), Some(""), None] {
            assert_eq!(harness("C0BRAIN", None, served), Ok(None), "{served:?}");
        }
    }

    #[test]
    fn unlisted_channels_cannot_inherit_a_brain_default() {
        for channel in ["C0OTHER", "", "wf:console_workflow", "api:acl_a:"] {
            let input = json!({"channel":channel});
            let selected = run_harness(&input, SERVED, &HarnessType::Nanocode)
                .unwrap()
                .unwrap_or(HarnessType::Nanocode);
            assert_eq!(selected, HarnessType::ClaudeCode, "{channel}");
            assert_eq!(
                run_harness(&input, SERVED, &HarnessType::Codex).unwrap(),
                None
            );
        }
        let listed = json!({"channel":"C0BRAIN"});
        assert_eq!(
            run_harness(&listed, SERVED, &HarnessType::Nanocode).unwrap(),
            Some(HarnessType::Nanocode)
        );
        assert_eq!(
            run_harness(&listed, Some(""), &HarnessType::Nanocode).unwrap(),
            Some(HarnessType::ClaudeCode)
        );
        assert_eq!(
            run_harness(&listed, None, &HarnessType::Nanocode).unwrap(),
            None
        );
    }

    #[test]
    fn a_task_may_name_brain_only_where_brain_serves_its_channel() {
        let refused = Err("Nanocode is not available for this delivery channel".to_owned());
        let named = |channel, served| harness(channel, Some("nanocode"), served);
        assert_eq!(named("C0BRAIN", SERVED), Ok(None));
        for other in ["C0OTHER", "U0PERSON"] {
            assert_eq!(named(other, SERVED), refused, "{other}");
            assert_eq!(harness(other, Some("claudecode"), SERVED), Ok(None));
        }
        assert_eq!(named("C0BRAIN", Some("C0BRAIN")), refused);
        assert_eq!(named("C0OTHER", None), Ok(None));
        assert_eq!(harness("C0BRAIN", Some("codex"), SERVED), Ok(None));
    }
}

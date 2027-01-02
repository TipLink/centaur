use axum::{
    Json,
    http::{StatusCode, header},
    response::{IntoResponse, Response},
};
use centaur_session_core::ThreadKeyError;
use centaur_session_runtime::{SessionRuntimeError, UserInputError};
use centaur_session_sqlx::SessionStoreError;
use centaur_workflows::WorkflowRuntimeError;
use serde_json::json;
use thiserror::Error;

#[derive(Debug, Error)]
pub enum ApiError {
    #[error("{0}")]
    BadRequest(String),
    #[error("Slack did not confirm the file upload. Check the destination before retrying.")]
    SlackUploadUnconfirmed,
    #[error("{0}")]
    Unauthorized(String),
    #[error("{0}")]
    Forbidden(String),
    #[error("{0}")]
    BotAccessDenied(String),
    #[error("{0}")]
    NotFound(String),
    #[error("{0}")]
    MethodNotAllowed(String),
    #[error("{0}")]
    PayloadTooLarge(String),
    #[error("{0}")]
    Unprocessable(String),
    #[error("{0}")]
    ServiceUnavailable(String),
    #[error("all hands are in use")]
    HandPoolAtCapacity,
    #[error("hand is not ready yet: {0}")]
    HandNotReady(String),
    #[error("another checkout is claiming this thread's hand")]
    HandThreadBusy,
    /// Server-side misconfiguration or invariant failure. The message is
    /// logged but never returned to the client.
    #[error("{0}")]
    Internal(String),
    #[error(transparent)]
    Runtime(#[from] SessionRuntimeError),
    #[error(transparent)]
    Workflow(#[from] WorkflowRuntimeError),
    #[error(transparent)]
    Serialize(#[from] serde_json::Error),
    #[error(transparent)]
    Sqlx(#[from] sqlx::Error),
}

impl From<centaur_hands::HandsError> for ApiError {
    fn from(error: centaur_hands::HandsError) -> Self {
        match error {
            centaur_hands::HandsError::Store(error) => Self::Sqlx(error),
            centaur_hands::HandsError::NotFound => Self::NotFound("no such hand lease".to_owned()),
            centaur_hands::HandsError::Capacity => Self::HandPoolAtCapacity,
            centaur_hands::HandsError::NotReady(message) => Self::HandNotReady(message),
            centaur_hands::HandsError::Backend(message) => Self::Internal(message),
            centaur_hands::HandsError::ThreadBusy => Self::HandThreadBusy,
        }
    }
}

impl From<ThreadKeyError> for ApiError {
    fn from(error: ThreadKeyError) -> Self {
        Self::BadRequest(error.to_string())
    }
}

impl IntoResponse for ApiError {
    fn into_response(self) -> Response {
        if let Self::Runtime(SessionRuntimeError::Brain(
            error @ centaur_session_runtime::BrainError::Retired,
        )) = &self
        {
            return (
                StatusCode::CONFLICT,
                Json(json!({"code":"session_retired","error":error.to_string()})),
            )
                .into_response();
        }
        let status = match &self {
            Self::BadRequest(_) => StatusCode::BAD_REQUEST,
            Self::SlackUploadUnconfirmed => StatusCode::CONFLICT,
            Self::Unauthorized(_) => StatusCode::UNAUTHORIZED,
            Self::Forbidden(_) | Self::BotAccessDenied(_) => StatusCode::FORBIDDEN,
            Self::NotFound(_) => StatusCode::NOT_FOUND,
            Self::MethodNotAllowed(_) => StatusCode::METHOD_NOT_ALLOWED,
            Self::PayloadTooLarge(_) => StatusCode::PAYLOAD_TOO_LARGE,
            Self::Unprocessable(_) => StatusCode::UNPROCESSABLE_ENTITY,
            Self::ServiceUnavailable(_)
            | Self::HandPoolAtCapacity
            | Self::HandNotReady(_)
            | Self::HandThreadBusy => StatusCode::SERVICE_UNAVAILABLE,
            Self::Runtime(SessionRuntimeError::BadRequest(_)) => StatusCode::BAD_REQUEST,
            Self::Runtime(SessionRuntimeError::UserInput(UserInputError::NotFound)) => {
                StatusCode::NOT_FOUND
            }
            Self::Runtime(SessionRuntimeError::UserInput(UserInputError::Forbidden)) => {
                StatusCode::FORBIDDEN
            }
            Self::Runtime(SessionRuntimeError::UserInput(UserInputError::Conflict(_))) => {
                StatusCode::CONFLICT
            }
            Self::Runtime(SessionRuntimeError::ForeignRequester) => StatusCode::FORBIDDEN,
            Self::Runtime(SessionRuntimeError::ShuttingDown) => StatusCode::SERVICE_UNAVAILABLE,
            Self::Runtime(SessionRuntimeError::Brain(_)) => StatusCode::BAD_GATEWAY,
            Self::Runtime(SessionRuntimeError::Store(SessionStoreError::NotFound { .. })) => {
                StatusCode::NOT_FOUND
            }
            Self::Runtime(SessionRuntimeError::Store(SessionStoreError::HarnessConflict {
                ..
            })) => StatusCode::CONFLICT,
            Self::Runtime(SessionRuntimeError::Store(
                SessionStoreError::PrincipalConflict { .. }
                | SessionStoreError::AsOfConflict { .. },
            )) => StatusCode::CONFLICT,
            Self::Runtime(SessionRuntimeError::Store(
                SessionStoreError::ExecutionActive { .. }
                | SessionStoreError::WorkflowOwnedSandbox { .. },
            )) => StatusCode::CONFLICT,
            Self::Runtime(SessionRuntimeError::IronControl(
                centaur_iron_control::IronControlError::PrincipalDerivation(_),
            )) => StatusCode::BAD_REQUEST,
            Self::Runtime(SessionRuntimeError::IronControl(
                centaur_iron_control::IronControlError::SessionPrincipalNotPreapproved { .. },
            )) => StatusCode::FORBIDDEN,
            Self::Workflow(WorkflowRuntimeError::BadRequest(_)) => StatusCode::BAD_REQUEST,
            Self::Workflow(WorkflowRuntimeError::Disabled(_)) => StatusCode::FORBIDDEN,
            Self::Workflow(WorkflowRuntimeError::ApprovalDecisionRejected(_)) => {
                StatusCode::FORBIDDEN
            }
            Self::Workflow(WorkflowRuntimeError::NotFound(_)) => StatusCode::NOT_FOUND,
            Self::Workflow(WorkflowRuntimeError::Upstream(_)) => StatusCode::BAD_GATEWAY,
            Self::Internal(_)
            | Self::Runtime(_)
            | Self::Workflow(_)
            | Self::Serialize(_)
            | Self::Sqlx(_) => StatusCode::INTERNAL_SERVER_ERROR,
        };
        // 5xx error details are server-side faults: log them for operators but
        // never echo internals (SQL text, hostnames, config refs) to clients.
        // Hand-lease 503 states carry fixed, safe operational messages so the
        // brain can distinguish capacity exhaustion, startup readiness, and
        // concurrent thread checkouts from an opaque internal error.
        let message = match &self {
            Self::HandPoolAtCapacity => {
                tracing::warn!(
                    status = status.as_u16(),
                    error = %self,
                    "Hand pool at capacity"
                );
                "all hands are in use".to_owned()
            }
            Self::HandNotReady(_) => {
                tracing::warn!(
                    status = status.as_u16(),
                    error = %self,
                    "Hand is not ready"
                );
                "hand is not ready yet".to_owned()
            }
            Self::HandThreadBusy => {
                tracing::warn!(
                    status = status.as_u16(),
                    error = %self,
                    "Hand checkout already in progress for thread"
                );
                "another checkout is claiming this thread's hand".to_owned()
            }
            _ if status.is_server_error() => {
                tracing::error!(
                    status = status.as_u16(),
                    error = %error_chain(&self),
                    "API request failed"
                );
                "internal server error".to_owned()
            }
            _ => self.to_string(),
        };
        let mut body = json!({
            "ok": false,
            "error": message,
        });
        match &self {
            Self::HandPoolAtCapacity => body["code"] = json!("hand_pool_at_capacity"),
            Self::HandNotReady(_) => body["code"] = json!("hand_not_ready"),
            Self::HandThreadBusy => body["code"] = json!("hand_thread_busy"),
            _ => {}
        }
        if matches!(&self, Self::SlackUploadUnconfirmed) {
            body["code"] = json!("slack_upload_unconfirmed");
        }
        if let Self::Workflow(WorkflowRuntimeError::ApprovalDecisionRejected(reason)) = &self {
            body["code"] = json!("approval_decision_rejected");
            body["reason"] = json!(reason);
        }
        // Structured conflict details let clients (e.g. the slackbot) recover by
        // retrying with the session's existing harness instead of parsing the
        // human-readable message.
        if let Self::Runtime(SessionRuntimeError::Store(SessionStoreError::HarnessConflict {
            existing,
            requested,
            ..
        })) = &self
        {
            body["code"] = json!("harness_conflict");
            body["existing_harness"] = json!(existing);
            body["requested_harness"] = json!(requested);
        }
        if let Self::Runtime(SessionRuntimeError::Store(SessionStoreError::PrincipalConflict {
            existing,
            requested,
            ..
        })) = &self
        {
            body["code"] = json!("principal_conflict");
            body["existing_principal"] = json!(existing);
            body["requested_principal"] = json!(requested);
        }
        if let Self::Runtime(SessionRuntimeError::Store(SessionStoreError::AsOfConflict {
            existing,
            requested,
            ..
        })) = &self
        {
            body["code"] = json!("as_of_conflict");
            body["existing_as_of"] = json!(existing);
            body["requested_as_of"] = json!(requested);
        }
        if let Self::Runtime(SessionRuntimeError::Store(SessionStoreError::ExecutionActive {
            execution_id,
            started_by_api_client,
            ..
        })) = &self
        {
            body["code"] = json!("execution_active");
            body["execution_id"] = json!(execution_id);
            if *started_by_api_client {
                body["started_by_api_client"] = json!(true);
            }
        }
        if matches!(&self, Self::BotAccessDenied(_)) {
            body["code"] = json!("bot_access_denied");
        }
        if let Self::Runtime(SessionRuntimeError::IronControl(
            centaur_iron_control::IronControlError::SessionPrincipalNotPreapproved { .. },
        )) = &self
        {
            body["code"] = json!("session_principal_not_preapproved");
        }
        let mut response = (status, Json(body)).into_response();
        if status == StatusCode::UNAUTHORIZED {
            response
                .headers_mut()
                .insert(header::WWW_AUTHENTICATE, "Bearer".parse().unwrap());
        }
        response
    }
}

/// Render an error and its full `source()` chain as a single string. Causes
/// already rendered into an ancestor's message are skipped.
pub(crate) fn error_chain(error: &dyn std::error::Error) -> String {
    let mut message = error.to_string();
    let mut source = error.source();
    while let Some(cause) = source {
        let rendered = cause.to_string();
        if !message.contains(&rendered) {
            message.push_str(": ");
            message.push_str(&rendered);
        }
        source = cause.source();
    }
    message
}

impl From<centaur_console_db::Error> for ApiError {
    fn from(error: centaur_console_db::Error) -> Self {
        Self::Internal(error.to_string())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use axum::body::to_bytes;
    use centaur_iron_control::{IronControlError, PrincipalDerivationError};

    #[tokio::test]
    async fn retired_rooms_get_a_stable_conflict_instead_of_a_retry() {
        let error = SessionRuntimeError::Brain(centaur_session_runtime::BrainError::Retired);
        let response = ApiError::from(error).into_response();
        assert_eq!(response.status(), StatusCode::CONFLICT);
        let body = to_bytes(response.into_body(), usize::MAX).await.unwrap();
        let body: serde_json::Value = serde_json::from_slice(&body).unwrap();
        assert_eq!(body["code"], "session_retired");
    }

    #[tokio::test]
    async fn approval_rejections_have_a_safe_typed_reason() {
        let response = ApiError::Workflow(WorkflowRuntimeError::ApprovalDecisionRejected(
            centaur_workflows::approvals::DecisionRejection::SelfApprovalNotAllowed,
        ))
        .into_response();
        assert_eq!(response.status(), StatusCode::FORBIDDEN);
        let body = to_bytes(response.into_body(), usize::MAX).await.unwrap();
        let body: serde_json::Value = serde_json::from_slice(&body).unwrap();
        assert_eq!(body["code"], "approval_decision_rejected");
        assert_eq!(body["reason"], "self_approval_not_allowed");

        let response = ApiError::Workflow(WorkflowRuntimeError::Disabled(
            "approval unavailable".into(),
        ))
        .into_response();
        let body = to_bytes(response.into_body(), usize::MAX).await.unwrap();
        let body: serde_json::Value = serde_json::from_slice(&body).unwrap();
        assert!(body.get("reason").is_none());
    }

    #[test]
    fn principal_derivation_errors_are_bad_requests() {
        let response = ApiError::Runtime(SessionRuntimeError::IronControl(
            IronControlError::PrincipalDerivation(PrincipalDerivationError::MissingSlackTeamId),
        ))
        .into_response();

        assert_eq!(response.status(), StatusCode::BAD_REQUEST);
    }

    #[tokio::test]
    async fn unapproved_session_principals_are_forbidden_with_a_stable_code() {
        let response = ApiError::Runtime(SessionRuntimeError::IronControl(
            IronControlError::SessionPrincipalNotPreapproved {
                foreign_id: "slack-channel-t123-c123".to_owned(),
            },
        ))
        .into_response();

        assert_eq!(response.status(), StatusCode::FORBIDDEN);
        let body = to_bytes(response.into_body(), usize::MAX)
            .await
            .expect("read response body");
        let body: serde_json::Value = serde_json::from_slice(&body).expect("decode response body");
        assert_eq!(body["code"], "session_principal_not_preapproved");
    }

    #[tokio::test]
    async fn principal_conflicts_include_structured_details() {
        let response = ApiError::Runtime(SessionRuntimeError::Store(
            SessionStoreError::PrincipalConflict {
                thread_key: "workflow:report".to_owned(),
                existing: "prn_finance".to_owned(),
                requested: "prn_support".to_owned(),
            },
        ))
        .into_response();

        assert_eq!(response.status(), StatusCode::CONFLICT);
        let body = to_bytes(response.into_body(), usize::MAX)
            .await
            .expect("read response body");
        let body: serde_json::Value = serde_json::from_slice(&body).expect("decode response body");
        assert_eq!(body["code"], json!("principal_conflict"));
        assert_eq!(body["existing_principal"], json!("prn_finance"));
        assert_eq!(body["requested_principal"], json!("prn_support"));
    }

    #[tokio::test]
    async fn hand_pool_capacity_is_service_unavailable_with_distinct_error() {
        async fn decode(error: ApiError) -> (StatusCode, serde_json::Value) {
            let response = error.into_response();
            let status = response.status();
            let body = to_bytes(response.into_body(), usize::MAX)
                .await
                .expect("read response body");
            let body: serde_json::Value =
                serde_json::from_slice(&body).expect("decode response body");
            (status, body)
        }

        let (status, body) = decode(ApiError::from(centaur_hands::HandsError::Capacity)).await;
        assert_eq!(status, StatusCode::SERVICE_UNAVAILABLE);
        assert_eq!(body["code"], json!("hand_pool_at_capacity"));
        assert_eq!(body["error"], json!("all hands are in use"));

        let (status, body) = decode(ApiError::from(centaur_hands::HandsError::NotReady(
            "secret pod kube error".to_owned(),
        )))
        .await;
        assert_eq!(status, StatusCode::SERVICE_UNAVAILABLE);
        assert_eq!(body["code"], json!("hand_not_ready"));
        assert_eq!(body["error"], json!("hand is not ready yet"));

        let (status, body) = decode(ApiError::from(centaur_hands::HandsError::ThreadBusy)).await;
        assert_eq!(status, StatusCode::SERVICE_UNAVAILABLE);
        assert_eq!(body["code"], json!("hand_thread_busy"));
        assert_eq!(
            body["error"],
            json!("another checkout is claiming this thread's hand")
        );

        let (status, body) = decode(ApiError::ServiceUnavailable(
            "CENTAUR_JWT_SIGNING_SECRET is not configured".to_owned(),
        ))
        .await;
        assert_eq!(status, StatusCode::SERVICE_UNAVAILABLE);
        assert_eq!(body["error"], json!("internal server error"));
        assert!(body.get("code").is_none());

        let (status, body) = decode(ApiError::from(centaur_hands::HandsError::Backend(
            "secret kube details".to_owned(),
        )))
        .await;
        assert_eq!(status, StatusCode::INTERNAL_SERVER_ERROR);
        assert_eq!(body["error"], json!("internal server error"));
        assert!(body.get("code").is_none());
    }
}

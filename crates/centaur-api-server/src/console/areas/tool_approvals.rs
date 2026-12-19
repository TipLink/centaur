//! Console area: workflow-native tool approvals, sandbox side.
//!
//! This boundary attests identity only. The workflow runtime owns approval
//! state and policy. The requester is always the sandbox token's live proxy
//! binding (`sandbox_id` and `sub`), never a field of the request body.

// A refused request's error type is the same `Response` as a success.
#![allow(clippy::result_large_err)]

use axum::{
    extract::{Path, State},
    http::StatusCode,
    response::{IntoResponse, Response},
    routing::{get, post},
};
use centaur_workflows::approvals::{Identity, Request};
use serde::Deserialize;
use serde_json::Value;
use uuid::Uuid;

use crate::{
    ApiError, AppState,
    auth::Capability,
    console::{
        guard::GuardedRoutes,
        http::{ConsoleError, DataPayload},
        request::ConsoleData,
        sandbox::SandboxContext,
    },
};

const UNAVAILABLE: &str = "tool approval request unavailable";
const NOT_FOUND: &str = "tool approval not found";

/// Routes under `/api/v1/sandbox` (paths relative to that prefix).
///
/// proxy-sync mints the same four `sandbox.*` capabilities into every sandbox
/// token, so these routes reuse `sandbox.permissions` rather than adding a
/// capability older tokens would lack. Approval policy (which principals may
/// request which action) is enforced by the workflow runtime.
pub(crate) fn sandbox(routes: GuardedRoutes) -> GuardedRoutes {
    routes
        .sandbox(
            "/tool_approvals/context",
            get(context),
            Capability::SandboxPermissions,
        )
        .sandbox(
            "/tool_approvals",
            post(create),
            Capability::SandboxPermissions,
        )
        .sandbox(
            "/tool_approvals/{id}",
            get(show),
            Capability::SandboxPermissions,
        )
        .sandbox(
            "/tool_approvals/{id}/cancel",
            post(cancel),
            Capability::SandboxPermissions,
        )
}

/// The request body's `data` object. Arguments are opaque tool input. Identity
/// and destination are never taken from the request, so fields such as
/// `principal_id`, `sandbox_id` or `team_id` are ignored here.
#[derive(Deserialize)]
struct ToolApprovalData {
    #[serde(default)]
    execution_id: Option<String>,
    #[serde(default)]
    idempotency_key: Option<String>,
    #[serde(default)]
    action: Option<String>,
    #[serde(default)]
    arguments: Option<Value>,
}

async fn context(State(state): State<AppState>, context: SandboxContext) -> Response {
    let result = async {
        let identity = identity(&context)?;
        Ok(state.workflows()?.approval_context(identity).await?)
    }
    .await;
    respond(result, StatusCode::OK)
}

async fn create(
    State(state): State<AppState>,
    context: SandboxContext,
    body: Result<ConsoleData<ToolApprovalData>, ConsoleError>,
) -> Response {
    let data = match body {
        Ok(ConsoleData(data)) => data,
        Err(error) => return no_store(error.into_response()),
    };
    let request = match approval_request(&context, data) {
        Ok(request) => request,
        Err(response) => return response,
    };
    let result = async { Ok(state.workflows()?.request_approval(request).await?) }.await;
    respond(result, StatusCode::ACCEPTED)
}

async fn show(
    State(state): State<AppState>,
    context: SandboxContext,
    Path(id): Path<String>,
) -> Response {
    let Some(id) = approval_id(&id) else {
        return error(StatusCode::NOT_FOUND, NOT_FOUND);
    };
    let result = async {
        let identity = identity(&context)?;
        Ok(state.workflows()?.read_approval(id, identity).await?)
    }
    .await;
    respond(result, StatusCode::OK)
}

async fn cancel(
    State(state): State<AppState>,
    context: SandboxContext,
    Path(id): Path<String>,
) -> Response {
    let Some(id) = approval_id(&id) else {
        return error(StatusCode::NOT_FOUND, NOT_FOUND);
    };
    let result = async {
        let identity = identity(&context)?;
        Ok(state.workflows()?.cancel_approval(id, identity).await?)
    }
    .await;
    respond(result, StatusCode::OK)
}

/// Only a token bound to a live proxy has a sandbox to attest. A Code Mode
/// tool-host token has no proxy row, so it cannot request approvals.
fn identity(context: &SandboxContext) -> Result<Identity, ApiError> {
    if context.proxy.is_none() {
        return Err(ApiError::Forbidden(UNAVAILABLE.to_owned()));
    }
    Ok(Identity {
        sandbox_id: context.claims.sandbox_id.clone(),
        principal_id: context.claims.sub.clone(),
    })
}

fn approval_request(context: &SandboxContext, data: ToolApprovalData) -> Result<Request, Response> {
    let Identity {
        sandbox_id,
        principal_id,
    } = identity(context).map_err(|_| error(StatusCode::FORBIDDEN, UNAVAILABLE))?;
    let arguments = match data.arguments {
        Some(arguments @ Value::Object(_)) => arguments,
        _ => {
            return Err(error(
                StatusCode::BAD_REQUEST,
                "arguments must be a JSON object",
            ));
        }
    };
    let (Some(execution_id), Some(action), Some(idempotency_key)) = (
        data.execution_id,
        data.action,
        data.idempotency_key
            .as_deref()
            .and_then(|key| Uuid::parse_str(key).ok()),
    ) else {
        return Err(error(
            StatusCode::BAD_REQUEST,
            "execution_id, action and a UUID idempotency_key are required",
        ));
    };
    Ok(Request {
        sandbox_id,
        principal_id,
        execution_id,
        idempotency_key,
        action,
        arguments,
    })
}

/// Approval IDs are canonical lowercase hyphenated UUIDs; anything else is not
/// an approval.
fn approval_id(raw: &str) -> Option<Uuid> {
    let id = Uuid::parse_str(raw).ok()?;
    (id.hyphenated().to_string() == raw).then_some(id)
}

/// Callers learn the status class only. Policy, payload and executor details
/// stay inside the workflow runtime.
fn respond(result: Result<Value, ApiError>, success: StatusCode) -> Response {
    match result {
        Ok(data) => no_store((success, axum::Json(DataPayload { data })).into_response()),
        Err(failure) => {
            let status = match failure.into_response().status() {
                status @ (StatusCode::BAD_REQUEST
                | StatusCode::FORBIDDEN
                | StatusCode::NOT_FOUND
                | StatusCode::PAYLOAD_TOO_LARGE) => status,
                _ => StatusCode::SERVICE_UNAVAILABLE,
            };
            error(status, UNAVAILABLE)
        }
    }
}

fn error(status: StatusCode, message: &str) -> Response {
    no_store(ConsoleError::new(status, message).into_response())
}

fn no_store(mut response: Response) -> Response {
    response
        .headers_mut()
        .insert("cache-control", "no-store".parse().expect("valid header"));
    response
}

#[cfg(test)]
mod tests {
    use axum::body::to_bytes;
    use centaur_workflows::WorkflowRuntimeError;
    use serde_json::json;

    use super::*;
    use crate::console::sandbox::SandboxClaims;

    fn context(proxy: bool) -> SandboxContext {
        let claims: SandboxClaims = serde_json::from_value(json!({
            "sub": "prn_verified",
            "sandbox_id": "sandbox-verified",
            "proxy_id": "prx_verified",
        }))
        .unwrap();
        SandboxContext {
            requester: None,
            proxy: proxy.then(|| centaur_console_db::ConsoleProxy {
                id: 1,
                name: "sandbox-verified".to_owned(),
                principal_id: Some(1),
                labels: json!({"centaur.slack_dm": "true"}),
            }),
            claims,
        }
    }

    fn data(value: Value) -> ToolApprovalData {
        serde_json::from_value(value).unwrap()
    }

    #[test]
    fn only_the_verified_sandbox_token_supplies_request_identity() {
        let key = "00000000-0000-4000-8000-000000000002";
        let request = approval_request(
            &context(true),
            data(json!({
                "action": "create", "execution_id": "exe_test", "idempotency_key": key,
                "principal_id": "prn_forged", "sandbox_id": "forged", "team_id": "TFORGED",
                "arguments": {"body": "frozen", "principal_id": "prn_nested"},
            })),
        )
        .ok()
        .unwrap();
        assert_eq!(request.sandbox_id, "sandbox-verified");
        assert_eq!(request.principal_id, "prn_verified");
        assert_eq!(request.execution_id, "exe_test");
        assert_eq!(request.action, "create");
        assert_eq!(request.idempotency_key.to_string(), key);
        // Arguments are opaque: nested names are tool input, not identity.
        assert_eq!(
            request.arguments,
            json!({"body": "frozen", "principal_id": "prn_nested"})
        );
    }

    #[test]
    fn malformed_requests_and_proxyless_tokens_are_refused() {
        let key = "00000000-0000-4000-8000-000000000002";
        for (body, status) in [
            (
                json!({"action": "a", "execution_id": "e", "idempotency_key": key}),
                StatusCode::BAD_REQUEST,
            ),
            (
                json!({"action": "a", "execution_id": "e", "idempotency_key": key, "arguments": []}),
                StatusCode::BAD_REQUEST,
            ),
            (
                json!({"action": "a", "execution_id": "e", "idempotency_key": "nope", "arguments": {}}),
                StatusCode::BAD_REQUEST,
            ),
            (
                json!({"execution_id": "e", "idempotency_key": key, "arguments": {}}),
                StatusCode::BAD_REQUEST,
            ),
        ] {
            let response = approval_request(&context(true), data(body)).err().unwrap();
            assert_eq!(response.status(), status);
            assert_eq!(response.headers()["cache-control"], "no-store");
        }
        let response = approval_request(
            &context(false),
            data(json!({"action": "a", "execution_id": "e", "idempotency_key": key, "arguments": {}})),
        )
        .err()
        .unwrap();
        assert_eq!(response.status(), StatusCode::FORBIDDEN);
        assert!(identity(&context(false)).is_err());
    }

    #[test]
    fn approval_ids_are_canonical_uuids() {
        let id = "00000000-0000-4000-8000-000000000001";
        assert_eq!(approval_id(id).unwrap().to_string(), id);
        for raw in [
            "",
            "1",
            "00000000000040008000000000000001",
            "00000000-0000-4000-8000-00000000000A",
            "{00000000-0000-4000-8000-000000000001}",
        ] {
            assert!(approval_id(raw).is_none(), "{raw}");
        }
    }

    #[tokio::test]
    async fn responses_are_uncached_and_hide_runtime_errors() {
        let ok = respond(Ok(json!({"id": "x"})), StatusCode::ACCEPTED);
        assert_eq!(ok.status(), StatusCode::ACCEPTED);
        assert_eq!(ok.headers()["cache-control"], "no-store");
        let body: Value =
            serde_json::from_slice(&to_bytes(ok.into_body(), usize::MAX).await.unwrap()).unwrap();
        assert_eq!(body, json!({"data": {"id": "x"}}));

        for (failure, status) in [
            (
                ApiError::Workflow(WorkflowRuntimeError::BadRequest("secret detail".into())),
                StatusCode::BAD_REQUEST,
            ),
            (
                ApiError::Workflow(WorkflowRuntimeError::Disabled("secret detail".into())),
                StatusCode::FORBIDDEN,
            ),
            (
                ApiError::Workflow(WorkflowRuntimeError::NotFound("secret detail".into())),
                StatusCode::NOT_FOUND,
            ),
            (
                ApiError::Workflow(WorkflowRuntimeError::Upstream("secret detail".into())),
                StatusCode::SERVICE_UNAVAILABLE,
            ),
            (
                ApiError::Workflow(WorkflowRuntimeError::Internal("secret detail".into())),
                StatusCode::SERVICE_UNAVAILABLE,
            ),
            (
                ApiError::ServiceUnavailable("api-rs is still starting".into()),
                StatusCode::SERVICE_UNAVAILABLE,
            ),
        ] {
            let response = respond(Err(failure), StatusCode::OK);
            assert_eq!(response.status(), status);
            assert_eq!(response.headers()["cache-control"], "no-store");
            let body = to_bytes(response.into_body(), usize::MAX).await.unwrap();
            let body = String::from_utf8(body.to_vec()).unwrap();
            assert!(body.contains(UNAVAILABLE), "{body}");
            assert!(!body.contains("secret detail"), "{body}");
        }
    }
}

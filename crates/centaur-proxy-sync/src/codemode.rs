//! The tenancy iron-proxy's principal configuration endpoint.
//!
//! The proxy authenticates with the shared control-plane token and forwards the
//! turn token it verified as `X-Iron-Tenant-Token`. That token names the
//! principal and requester, so this route never trusts a caller-supplied id.
//! The response is the iron-proxy configuration for that tenant plus a windowed
//! api-rs token bound to `codemode`.

use axum::{Json, extract::State, http::HeaderMap};
use centaur_codemode_protocol::token::TurnTokenVerifier;
use centaur_console_db::decode_oid;
use chrono::Utc;
use serde_json::{Value, json};
use subtle::ConstantTimeEq;

use crate::{
    ApiError, SyncRequest,
    config::{build_codemode_config, config_hash},
    database::load_principal_record,
    models::AppState,
};

pub(crate) async fn tenant_config(
    State(state): State<AppState>,
    headers: HeaderMap,
    Json(request): Json<SyncRequest>,
) -> Result<Json<Value>, ApiError> {
    authenticate_proxy(&state, &headers)?;
    let (verifier, token) = tenant_token(&state, &headers)?;
    // Approved calls have no turn grant. The subject belongs only to this
    // approval, so no tenant can reuse a cached machine or user config.
    let Ok(claims) = verifier.verify(token) else {
        let (owner, binding, read_only) = match verifier.verify_approval(token) {
            Ok(call) => (call.owner, call.binding, false),
            Err(_) => {
                let pass = verifier
                    .verify_read_pass(token)
                    .map_err(|_| ApiError::codemode_forbidden("invalid or missing tenant token"))?;
                (pass.owner, pass.binding, true)
            }
        };
        use sha2::{Digest, Sha256};
        let denied = || ApiError::codemode_forbidden("account approval no longer valid");
        let principal = decode_oid("prn", &owner).ok_or_else(denied)?;
        let mut credential = centaur_console_db::approved_account_config(
            &state.pool,
            centaur_console_db::SecretValues::Live(&state.encryption),
            principal,
            &binding,
        )
        .await?
        .ok_or_else(denied)?;
        if read_only {
            let rules = credential["rules"].as_array_mut().ok_or_else(denied)?;
            rules.retain(|rule| rule["host"] == "slack.com" && rule["methods"] == json!(["GET"]));
            // A credential without rules would reach every host.
            if rules.is_empty() {
                return Err(denied());
            }
        }
        let hash = hex::encode(Sha256::digest(credential.to_string().as_bytes()));
        return Ok(Json(
            json!({"config_hash":format!("sha256:{hash}"),"secrets":[credential],"transforms":[]}),
        ));
    };
    let Some(principal_id) = decode_oid("prn", claims.principal()) else {
        return Err(ApiError::not_found("unknown principal"));
    };
    let fallback_principal_id = match claims.fallback_principal.as_deref() {
        Some(fallback) => Some(
            decode_oid("prn", fallback)
                .ok_or_else(|| ApiError::not_found("unknown fallback principal"))?,
        ),
        None => None,
    };
    let requester_principal_id = match claims.requester.as_deref() {
        Some(requester) => Some(
            decode_oid("prn", requester)
                .ok_or_else(|| ApiError::not_found("unknown requester principal"))?,
        ),
        None => None,
    };
    // Only default-bot 1:1 Slack DM turns may receive `console.delegate`;
    // MCP tool-host, scheduled-task, channel, and named-bot turns never do.
    let suppress_console_delegate = !is_default_bot_slack_dm_thread(&claims.thread_key);
    let autonomous_channel_turn = claims.thread_key.starts_with("wf:");
    let Some(record) = load_principal_record(
        &state.pool,
        principal_id,
        fallback_principal_id,
        requester_principal_id,
        suppress_console_delegate,
        autonomous_channel_turn,
    )
    .await?
    else {
        return Err(ApiError::not_found("unknown principal"));
    };
    let config = build_codemode_config(&state, &record, &claims, Utc::now().timestamp()).await?;
    let config_value = json!({
        "secrets": config.secrets,
        "transforms": config.transforms,
        "postgres": config.postgres,
    });
    let config_hash = config_hash(&record, &config_value)?;
    if request
        .config_hash
        .as_deref()
        .filter(|value| !value.is_empty())
        == Some(config_hash.as_str())
    {
        return Ok(Json(json!({ "config_hash": config_hash })));
    }
    Ok(Json(json!({
        "config_hash": config_hash,
        "secrets": config_value["secrets"],
        "transforms": config_value["transforms"],
    })))
}

/// Whether `thread_key` identifies a default-bot 1:1 Slack DM conversation
/// (`slack:[<team>:]D<id>[:<ts>]` or legacy `chat:[<team>:]D<id>[:<ts>]`).
fn is_default_bot_slack_dm_thread(thread_key: &str) -> bool {
    if thread_key.starts_with("slack:bot:") {
        return false;
    }
    let Some(rest) = thread_key
        .strip_prefix("slack:")
        .or_else(|| thread_key.strip_prefix("chat:"))
    else {
        return false;
    };
    rest.split(':').any(|segment| {
        let mut chars = segment.chars();
        chars.next() == Some('D') && segment.len() >= 2 && chars.all(|c| c.is_ascii_alphanumeric())
    })
}

/// The route exists only when the control-plane token is configured, and then
/// accepts exactly that bearer token.
fn authenticate_proxy(state: &AppState, headers: &HeaderMap) -> Result<(), ApiError> {
    let Some(expected) = state
        .codemode_sync_token
        .as_deref()
        .filter(|token| !token.trim().is_empty())
    else {
        // Off by default: without a configured control-plane token this route
        // has no credential it would accept.
        return Err(ApiError::not_found("route is not configured"));
    };
    let Some(presented) = crate::bearer_token(headers) else {
        return Err(ApiError::codemode_unauthorized());
    };
    if !bool::from(presented.as_bytes().ct_eq(expected.as_bytes())) {
        return Err(ApiError::codemode_unauthorized());
    }
    Ok(())
}

/// The tenant token only selects whose config comes back; the proxy credential
/// above proves the caller. A missing, tampered, or expired token is a refused
/// tenant.
fn tenant_token<'a>(
    state: &'a AppState,
    headers: &'a HeaderMap,
) -> Result<(&'a TurnTokenVerifier, &'a str), ApiError> {
    let Some(verifier) = state.codemode_token_verifier.as_ref() else {
        return Err(ApiError::codemode_forbidden(
            "turn token verification is not configured",
        ));
    };
    let Some(token) = headers
        .get("x-iron-tenant-token")
        .and_then(|value| value.to_str().ok())
        .map(str::trim)
        .filter(|token| !token.is_empty())
    else {
        return Err(ApiError::codemode_forbidden(
            "invalid or missing tenant token",
        ));
    };
    Ok((verifier, token))
}

/// The turn token's public key, when configured. A deployment that enables the
/// route without a key refuses every tenant token rather than panicking.
pub(crate) fn token_verifier(pem: Option<&str>) -> Result<Option<TurnTokenVerifier>, String> {
    let Some(pem) = pem.filter(|pem| !pem.trim().is_empty()) else {
        return Ok(None);
    };
    TurnTokenVerifier::from_pem(pem.as_bytes())
        .map(Some)
        .map_err(|error| error.to_string())
}

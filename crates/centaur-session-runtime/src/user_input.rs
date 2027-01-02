use centaur_session_core::user_input::{
    SessionUserInputRequest, UserInputAnswers, UserInputQuestion, validate_user_input_questions,
};
use centaur_session_sqlx::UserInputClaim;

use super::*;

#[derive(Debug, Error)]
pub enum UserInputError {
    #[error("question request was not found")]
    NotFound,
    #[error("only the original requester may answer these questions")]
    Forbidden,
    #[error("{0}")]
    Conflict(String),
}

/// The name of someone who may join a turn or answer a question of a teammate in
/// this chat. This is the only place that decides who that is: one of our own
/// people in a Slack channel, or whoever a client lets into its shared chat.
/// `metadata` holds the fields that authentication or Slack ingress vouched for.
pub fn teammate<'a>(thread_key: &ThreadKey, metadata: &'a Value) -> Option<&'a str> {
    let ours = match thread_key.chat_destination() {
        Some(ChatDestination::Slack { channel_id, .. }) => {
            !channel_id.starts_with('D')
                && (is_delegated(Some(metadata))
                    || speaker_field(metadata, "turn_speaker").is_some()
                    || (speaker_field(metadata, "slack_user_id").is_some()
                        && centaur_iron_control::eligible_slack_requester_team(metadata).is_some()))
        }
        _ => speaker_field(metadata, "api_client_id")
            .is_some_and(|id| thread_key.as_str().starts_with(&format!("api:{id}:s:"))),
    };
    ours.then(|| {
        ["slack_display_name", "user_name"]
            .into_iter()
            .find_map(|key| speaker_field(metadata, key))
            .unwrap_or("A teammate")
    })
}

/// Whoever answers. Brain decides whether they may.
#[derive(Clone, Copy, Debug)]
pub struct Responder<'a> {
    pub user_id: &'a str,
    /// Who they are, when they answer in place of the requester. See [`teammate`].
    pub teammate: Option<&'a Value>,
    /// Whether ingress proved the responder's identity.
    pub verified: bool,
}

pub(super) fn user_input_requester(metadata: Option<&Value>) -> Option<&str> {
    let metadata = metadata?;
    if metadata.get("supports_user_input").and_then(Value::as_bool) != Some(true) {
        return None;
    }
    // Slack's existing question cards address a Slack user, even when the
    // corresponding principal is also known as the live speaker.
    if metadata["slackbot_human"] == true
        || (is_delegated(Some(metadata)) && speaker_field(metadata, "user_id").is_some())
    {
        return speaker_field(metadata, "user_id");
    }
    // Only api-rs sets `turn_speaker`: a verified person whose access the turn
    // does not have. Otherwise a verified person who has no Slack ID here is
    // known by their principal.
    speaker_field(metadata, "turn_speaker")
        .or_else(|| speaker_field(metadata, "user_id"))
        .or_else(|| {
            is_delegated(Some(metadata))
                .then(|| speaker_field(metadata, "requester_principal_foreign_id"))
                .flatten()
        })
}

fn map_brain_user_input_error(error: BrainError) -> SessionRuntimeError {
    use reqwest::StatusCode;
    if let BrainError::Status { status, body, .. } = &error {
        let message = serde_json::from_str::<Value>(body)
            .ok()
            .and_then(|v| v.get("error").and_then(Value::as_str).map(str::to_owned))
            .filter(|text| !text.is_empty())
            .unwrap_or_else(|| body.clone());
        match *status {
            StatusCode::BAD_REQUEST => return SessionRuntimeError::BadRequest(message),
            StatusCode::FORBIDDEN => return UserInputError::Forbidden.into(),
            StatusCode::NOT_FOUND => return UserInputError::NotFound.into(),
            StatusCode::CONFLICT => return UserInputError::Conflict(message).into(),
            _ => {}
        }
    }
    error.into()
}

/// Only a caller with a question UI and an identified requester opts in. Override
/// any embedded flag so replayed input cannot advertise a capability the current
/// execution's caller did not supply.
pub(super) fn input_lines_with_user_input_support(
    input_lines: Vec<String>,
    metadata: Option<&Value>,
) -> Vec<String> {
    let enabled = user_input_requester(metadata).is_some();
    input_lines
        .into_iter()
        .map(|line| {
            let Ok(Value::Object(mut value)) = serde_json::from_str::<Value>(&line) else {
                return line;
            };
            if value.get("type").and_then(Value::as_str) != Some("user") {
                return line;
            }
            let trace = value.entry("trace_metadata").or_insert_with(|| json!({}));
            if !trace.is_object() {
                *trace = json!({});
            }
            trace["supports_user_input"] = json!(enabled);
            Value::Object(value).to_string()
        })
        .collect()
}

impl SessionRuntime {
    pub async fn list_user_input_requests(
        &self,
        thread_key: &ThreadKey,
    ) -> Result<Vec<SessionUserInputRequest>, SessionRuntimeError> {
        let session = self.store.get_session(thread_key).await?;
        harness_admission(&session.harness_type, self.brain.as_deref())?;
        if let Some(brain) = self.nanocode_brain(&session) {
            return brain
                .list_user_input_requests(thread_key)
                .await
                .map_err(map_brain_user_input_error);
        }
        Ok(self.store.list_user_input_requests(thread_key).await?)
    }

    pub async fn get_user_input_request(
        &self,
        thread_key: &ThreadKey,
        request_id: &str,
    ) -> Result<SessionUserInputRequest, SessionRuntimeError> {
        let session = match self.store.get_session(thread_key).await {
            Ok(session) => session,
            Err(SessionStoreError::NotFound { .. }) => return Err(UserInputError::NotFound.into()),
            Err(error) => return Err(error.into()),
        };
        harness_admission(&session.harness_type, self.brain.as_deref())?;
        if let Some(brain) = self.nanocode_brain(&session) {
            if request_id.trim().is_empty() {
                return Err(UserInputError::NotFound.into());
            }
            return brain
                .get_user_input_request(thread_key, request_id)
                .await
                .map_err(map_brain_user_input_error);
        }
        self.store
            .get_user_input_request(thread_key, request_id)
            .await?
            .ok_or_else(|| UserInputError::NotFound.into())
    }

    pub async fn answer_user_input(
        &self,
        thread_key: &ThreadKey,
        execution_id: &str,
        request_id: &str,
        responder: Responder<'_>,
        answers: &UserInputAnswers,
    ) -> Result<SessionUserInputRequest, SessionRuntimeError> {
        let responder_user_id = responder.user_id;
        let teammate = match responder.teammate {
            Some(fields) => Some(teammate(thread_key, fields).ok_or(UserInputError::Forbidden)?),
            None => None,
        };
        let session = match self.store.get_session(thread_key).await {
            Ok(session) => session,
            Err(SessionStoreError::NotFound { .. }) => return Err(UserInputError::NotFound.into()),
            Err(error) => return Err(error.into()),
        };
        self.admit_harness(&session.harness_type)?;
        self.check_personal_owner(&session, responder.teammate.into_iter())
            .await?;
        if let Some(brain) = self.nanocode_brain(&session) {
            if request_id.trim().is_empty() {
                return Err(UserInputError::NotFound.into());
            }
            let (tool_token, bot_tool_token, hands_token) = self
                .mint_refreshed_brain_answer_tokens(
                    &brain,
                    thread_key,
                    &session,
                    execution_id,
                    request_id,
                    responder_user_id,
                    teammate.is_some(),
                )
                .await;
            return brain
                .answer_user_input(
                    thread_key,
                    request_id,
                    execution_id,
                    responder_user_id,
                    teammate,
                    responder.verified,
                    answers,
                    brain::RefreshedAnswerTokens {
                        tool_token: tool_token.as_deref(),
                        bot_tool_token: bot_tool_token.as_deref(),
                        hands_token: hands_token.as_deref(),
                    },
                )
                .await
                .map_err(map_brain_user_input_error);
        }
        let request = match self
            .store
            .claim_user_input_answers(
                thread_key,
                execution_id,
                request_id,
                responder_user_id,
                answers,
            )
            .await?
        {
            UserInputClaim::Accepted(request) => request,
            UserInputClaim::NotFound => return Err(UserInputError::NotFound.into()),
            UserInputClaim::Forbidden => return Err(UserInputError::Forbidden.into()),
            UserInputClaim::Conflict(message) => {
                return Err(UserInputError::Conflict(message).into());
            }
            UserInputClaim::Invalid(message) => {
                return Err(SessionRuntimeError::BadRequest(message));
            }
        };
        if request.status == "resolved" {
            return Ok(request);
        }
        // The opaque live request id is generated by the adapter. A replaced
        // process cannot accept this answer, even if it resumes the same thread.
        let Some(execution) = self.store.active_execution_for_thread(thread_key).await? else {
            return Err(
                UserInputError::Conflict("execution is no longer active".to_owned()).into(),
            );
        };
        if execution.execution_id != execution_id || execution.status != ExecutionStatus::Running {
            return Err(
                UserInputError::Conflict("execution is no longer active".to_owned()).into(),
            );
        }
        let trace = SessionTraceContext::for_execution(
            None,
            execution_traceparent(&execution).map(ToOwned::to_owned),
            Some(execution_id),
        );
        let input_lines = input_lines_with_session_context(
            thread_key,
            &trace,
            &[json!({
                "type":"user_input_response",
                "thread_key":thread_key.as_str(),
                "execution_id":execution_id,
                "request_id":request_id,
                "answers":answers,
            })
            .to_string()],
        );
        let pipe = self
            .wait_for_active_steering_pipe(thread_key, execution_id)
            .await
            .map_err(UserInputError::Conflict)?;
        write_input_lines(&pipe, &input_lines, thread_key, execution_id, None).await?;
        // "submitted" means durably accepted and written, not yet acknowledged.
        // A retry sends the exact same answers; adapters acknowledge duplicates
        // without responding to the native tool twice.
        let request = self.get_user_input_request(thread_key, request_id).await?;
        if request.status == "cancelled" {
            return Err(UserInputError::Conflict("question is no longer active".to_owned()).into());
        }
        Ok(request)
    }

    /// Mint fresh turn tokens when an authorized responder answers a pending
    /// `request_user_input` prompt on a running `nanocode` turn. Fails safe on
    /// any lookup/policy error by omitting the affected token so any still-valid
    /// token on the running turn is preserved untouched.
    #[allow(clippy::too_many_arguments)]
    async fn mint_refreshed_brain_answer_tokens(
        &self,
        brain: &BrainClient,
        thread_key: &ThreadKey,
        session: &Session,
        execution_id: &str,
        request_id: &str,
        responder_user_id: &str,
        teammate: bool,
    ) -> (Option<String>, Option<String>, Option<String>) {
        if self.codemode_token_signer.is_none()
            || session
                .iron_control_principal
                .as_deref()
                .map(str::trim)
                .is_none_or(str::is_empty)
            || responder_user_id.trim().is_empty()
        {
            return (None, None, None);
        }
        let state = match brain
            .get_user_input_refresh_state(thread_key, request_id)
            .await
        {
            Ok(state) => state,
            Err(BrainError::Status {
                status: reqwest::StatusCode::NOT_FOUND,
                ..
            }) => return (None, None, None),
            Err(error) => {
                warn!(
                    component = COMPONENT_SESSION_RUNTIME,
                    event = "session_brain_user_input_refresh_lookup_failed",
                    thread_key = %thread_key,
                    execution_id,
                    request_id,
                    %error,
                    "failed to load pending question token context; answering without token refresh"
                );
                return (None, None, None);
            }
        };
        if state.request.status != "pending"
            || state.request.execution_id != execution_id
            || (!teammate && state.request.requester_user_id.as_deref() != Some(responder_user_id))
        {
            return (None, None, None);
        }
        let Some(ctx) = state.turn_token_context else {
            return (None, None, None);
        };

        let (dm_config_ok, resolved_bot) = if thread_key.is_slack_dm()
            && (ctx.has_tool_token || ctx.has_bot_tool_token)
        {
            match self.brain_bot_config(thread_key, session).await {
                Ok(cfg) => (true, cfg),
                Err(error) => {
                    warn!(
                        component = COMPONENT_SESSION_RUNTIME,
                        event = "session_brain_user_input_refresh_bot_config_failed",
                        thread_key = %thread_key,
                        execution_id,
                        request_id,
                        %error,
                        "failed to load bot config for DM token refresh; keeping existing Code Mode tokens"
                    );
                    (false, None)
                }
            }
        } else {
            (true, None)
        };
        let fallback_principal =
            brain_dm_fallback_principal(thread_key, session, resolved_bot.as_ref());

        let tool_token = if ctx.has_tool_token && dm_config_ok {
            self.brain_tool_token(
                thread_key,
                session,
                execution_id,
                ctx.requester,
                fallback_principal,
                ctx.tool_policy.as_ref(),
            )
            .await
            .map(|(token, _)| token)
        } else {
            None
        };
        let bot_tool_token = if ctx.has_bot_tool_token && dm_config_ok {
            match fallback_principal {
                Some(bot_principal) => self
                    .brain_bot_tool_token(
                        thread_key,
                        bot_principal,
                        execution_id,
                        session.as_of.as_deref(),
                        ctx.bot_tool_policy.as_ref(),
                    )
                    .await
                    .map(|(token, _)| token),
                None => None,
            }
        } else {
            None
        };
        let hands_token = if ctx.has_hands_token && session.as_of.is_none() {
            self.brain_hands_token(thread_key, session, execution_id)
        } else {
            None
        };
        (tool_token, bot_tool_token, hands_token)
    }
}

// A pending question cannot gain newly enabled tools or retain revoked ones.
// Older Brains omit the ceiling and still validate the replacement themselves.
pub(super) fn refresh_policy(current: &ToolPolicy, original: Option<&ToolPolicy>) -> ToolPolicy {
    let Some(original) = original else {
        return current.clone();
    };
    if let Some(names) = original.allowlist.as_ref().or(current.allowlist.as_ref()) {
        return ToolPolicy::from_allowlist(
            names
                .iter()
                .filter(|name| original.allows(name) && current.allows(name))
                .cloned()
                .collect(),
        );
    }
    let mut policy = current.clone();
    for name in original.blocklist.iter().flatten() {
        if policy.allows(name) {
            policy.blocklist.get_or_insert_default().push(name.clone());
        }
    }
    policy
}

pub(super) async fn persist_user_input_output(
    ctx: &RuntimeContext,
    thread_key: &ThreadKey,
    execution: &SessionExecution,
    value: &Value,
) -> Result<(), SessionRuntimeError> {
    if !matches!(
        value.get("method").and_then(Value::as_str),
        Some("item/tool/requestUserInput" | "serverRequest/resolved")
    ) {
        return Ok(());
    }
    // Match the existing output event boundary: projections must not persist
    // credential-like text that the raw output event would redact.
    let safe_value = serde_json::from_str::<Value>(&redact_sensitive_text(&value.to_string()))
        .map_err(|error| SessionRuntimeError::BadRequest(error.to_string()))?;
    let value = &safe_value;
    let Some(params) = value.get("params") else {
        return Ok(());
    };
    match value.get("method").and_then(Value::as_str) {
        Some("item/tool/requestUserInput") => {
            if execution
                .metadata
                .get("supports_user_input")
                .and_then(Value::as_bool)
                != Some(true)
                || execution
                    .metadata
                    .get("user_id")
                    .and_then(Value::as_str)
                    .is_none_or(str::is_empty)
            {
                return Ok(());
            }
            let Some(request_id) = params.get("requestId").and_then(Value::as_str) else {
                return Ok(());
            };
            if uuid::Uuid::parse_str(request_id).is_err()
                || value.get("id").and_then(Value::as_str) != Some(request_id)
            {
                return Ok(());
            }
            let Ok(questions) = serde_json::from_value::<Vec<UserInputQuestion>>(
                params.get("questions").cloned().unwrap_or(Value::Null),
            ) else {
                return Ok(());
            };
            if validate_user_input_questions(&questions).is_err() {
                return Ok(());
            }
            let request = SessionUserInputRequest {
                request_id: request_id.to_owned(),
                execution_id: execution.execution_id.clone(),
                requester_user_id: execution
                    .metadata
                    .get("user_id")
                    .and_then(Value::as_str)
                    .filter(|id| !id.is_empty())
                    .map(ToOwned::to_owned),
                questions,
                status: "pending".to_owned(),
                answers: None,
                open_to_teammates: false,
                answered_by: None,
            };
            ctx.store
                .record_user_input_request(thread_key, &request, &ctx.stdout_owner_id)
                .await?;
        }
        Some("serverRequest/resolved") => {
            if let Some(request_id) = params.get("requestId").and_then(Value::as_str) {
                let answered = params.get("reason").and_then(Value::as_str) == Some("answered");
                ctx.store
                    .resolve_user_input_request(
                        thread_key,
                        &execution.execution_id,
                        request_id,
                        &ctx.stdout_owner_id,
                        answered,
                    )
                    .await?;
            }
        }
        _ => {}
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_teammate_is_one_of_our_own_people_in_a_chat_they_share() {
        let slack = json!({"slack_user_id":"U2","slack_team_id":"T1","slack_home_team_id":"T1",
            "slack_display_name":"Ben"});
        let app = json!({"api_client_id":"acl_a","requester_principal_foreign_id":"console-user-2",
            "user_name":"Ben"});
        let without = |fields: &Value, key: &str| {
            let mut fields = fields.clone();
            fields.as_object_mut().unwrap().remove(key);
            fields
        };
        let ben = Some("Ben");
        let channel = "slack:T1:C1:1.1";
        for (key, fields, expected) in [
            // Channels, private channels and group messages, also a named bot's.
            (channel, slack.clone(), ben),
            ("slack:C1:1.1", slack.clone(), ben),
            ("slack:T1:G1:1.1", slack.clone(), ben),
            ("slack:bot:ea:T1:C1:1.1", slack.clone(), ben),
            // Someone who has no principal yet, or whose name is missing.
            (
                channel,
                without(&slack, "slack_display_name"),
                Some("A teammate"),
            ),
            // Someone verified by the app that Slack threads are read in.
            (channel, app.clone(), ben),
            (
                channel,
                json!({"api_client_id":"acl_a","turn_speaker":"prn_ben"}),
                Some("A teammate"),
            ),
            ("slack:T1:D1:1.1", slack.clone(), None),
            ("slack:bot:ea:T1:D1:1.1", slack.clone(), None),
            ("slack:T1:D1:1.1", app.clone(), None),
            (
                "slack:T1:D1:1.1",
                json!({"api_client_id":"acl_a","turn_speaker":"prn_ben"}),
                None,
            ),
            // Another company, a failed profile lookup, a bot, a GitHub comment.
            (
                channel,
                json!({"slack_user_id":"U9","slack_team_id":"T9","slack_home_team_id":"T1"}),
                None,
            ),
            (channel, without(&slack, "slack_home_team_id"), None),
            (channel, without(&slack, "slack_team_id"), None),
            (channel, without(&slack, "slack_user_id"), None),
            (
                channel,
                without(&app, "requester_principal_foreign_id"),
                None,
            ),
            (channel, json!({}), None),
            ("github:acme/app:7", slack.clone(), None),
            ("github:acme/app:7", json!({"github_login":"ben"}), None),
            // An app's own chats: shared, then personal, a case, another app's.
            ("api:acl_a:s:room", app.clone(), ben),
            (
                "api:acl_a:s:room",
                json!({"api_client_id":"acl_a"}),
                Some("A teammate"),
            ),
            ("api:acl_a:p:room", app.clone(), None),
            ("api:acl_a:case:1:inq_1", app.clone(), None),
            ("api:acl_a:room", app.clone(), None),
            ("api:acl_b:s:room", app.clone(), None),
            ("api:acl_a:s:room", slack.clone(), None),
        ] {
            let key = ThreadKey::parse(key).unwrap();
            assert_eq!(teammate(&key, &fields), expected, "{key} {fields}");
        }
    }

    #[test]
    fn refresh_intersects_original_and_current_tools() {
        let before = ToolPolicy::from_allowlist(vec!["keep".into(), "removed".into()]);
        let now = ToolPolicy::from_allowlist(vec!["keep".into(), "added".into()]);
        assert_eq!(
            refresh_policy(&now, Some(&before)),
            ToolPolicy::from_allowlist(vec!["keep".into()])
        );
        let blocked = |s: &str| ToolPolicy {
            allowlist: None,
            blocklist: Some(vec![s.into()]),
        };
        let both = refresh_policy(&blocked("removed"), Some(&blocked("added")));
        assert!(both.allows("keep"));
        assert!(!both.allows("removed") && !both.allows("added"));
        assert!(!refresh_policy(&now, Some(&blocked("added"))).allows("added"));
        assert!(!refresh_policy(&blocked("removed"), Some(&before)).allows("removed"));
    }

    #[test]
    fn native_questions_require_caller_support_and_an_identified_requester() {
        let input = json!({"type":"user","trace_metadata":{"supports_user_input":true},
            "message":{"content":[]}})
        .to_string();
        for metadata in [
            None,
            Some(json!({"user_id":"U1"})),
            Some(json!({"supports_user_input":true})),
            Some(json!({"supports_user_input":false,"user_id":"U1"})),
        ] {
            let lines = input_lines_with_user_input_support(vec![input.clone()], metadata.as_ref());
            let line: Value = serde_json::from_str(&lines[0]).unwrap();
            assert_eq!(line["trace_metadata"]["supports_user_input"], false);
        }
        let lines = input_lines_with_user_input_support(
            vec![input],
            Some(&json!({
                "supports_user_input":true,"user_id":"U1"
            })),
        );
        let line: Value = serde_json::from_str(&lines[0]).unwrap();
        assert_eq!(line["trace_metadata"]["supports_user_input"], true);
    }

    #[tokio::test]
    async fn brain_answer_user_input_refreshes_tokens_only_for_authorized_pending_turn() {
        use centaur_codemode_protocol::token::{
            HANDS_AUDIENCE, TurnTokenSigner, TurnTokenVerifier, testing,
        };
        use centaur_session_core::user_input::UserInputAnswer;

        struct NamedBotPrompts;
        #[async_trait::async_trait]
        impl crate::brain::SystemPromptSource for NamedBotPrompts {
            async fn system_prompt(&self) -> Result<Option<String>, String> {
                Ok(None)
            }
            async fn bot_config(&self, slug: &str) -> Result<Option<BotBrainConfig>, String> {
                Ok((slug == "ea").then(|| BotBrainConfig {
                    principal_id: Some("prn_bot_ea".to_owned()),
                    ..Default::default()
                }))
            }
        }

        let fake_brain = crate::fake_brain::FakeBrain::start().await;
        let brain = BrainClient::new(fake_brain.url(), fake_brain.signer()).unwrap();
        let (private, public) = testing::pair();
        let signer = Arc::new(TurnTokenSigner::from_pem(private.as_bytes()).unwrap());
        let verifier = TurnTokenVerifier::from_pem(public.as_bytes()).unwrap();
        let hands_verifier =
            TurnTokenVerifier::from_pem_for(public.as_bytes(), HANDS_AUDIENCE).unwrap();

        let runtime = crate::tests::nanocode_test_runtime(&brain)
            .with_codemode_token_signer(Some(signer))
            .with_hands_tokens(true)
            .with_system_prompt_source(Some(Arc::new(NamedBotPrompts)));

        let answers: UserInputAnswers = [(
            "scope".to_owned(),
            UserInputAnswer {
                answers: vec!["UI".to_owned()],
            },
        )]
        .into_iter()
        .collect();

        // 1. A shared channel retains its Hands grant but never renews a personal credential.
        let ch_key = ThreadKey::try_from("slack:C123:1700.1".to_owned()).unwrap();
        let mut ch_session = crate::tests::nanocode_test_session(&ch_key);
        ch_session.iron_control_principal = Some("prn_channel".to_owned());
        let resolved_ch = json!({
            "request_id": "req-1",
            "execution_id": "exe_1",
            "requester_user_id": "U1",
            "questions": [{"id": "scope", "question": "Scope?"}],
            "status": "resolved",
            "answers": answers,
        });
        fake_brain.set_user_input_detail(json!({
            "request_id": "req-1",
            "execution_id": "exe_1",
            "requester_user_id": "U1",
            "questions": [{"id": "scope", "question": "Scope?"}],
            "status": "pending",
            "turn_token_context": {
                "has_tool_token": true,
                "requester": "prn_alice",
                "tool_policy": {"allowlist": ["linear"]},
                "has_bot_tool_token": false,
                "has_hands_token": true,
            }
        }));
        fake_brain.set_user_input_answer_response(resolved_ch.clone());

        let (tool, bot_tool, hands) = runtime
            .mint_refreshed_brain_answer_tokens(
                &brain,
                &ch_key,
                &ch_session,
                "exe_1",
                "req-1",
                "U1",
                false,
            )
            .await;
        let claims = verifier
            .verify(tool.as_deref().expect("refreshed tool_token"))
            .unwrap();
        assert_eq!(claims.sub, "prn_channel");
        assert!(!claims.tools.allows("github"));
        assert_eq!(claims.requester, None);
        assert_eq!(claims.execution_id, "exe_1");
        assert_eq!(claims.thread_key, ch_key.as_str());
        assert_eq!(claims.as_of, None);
        assert!(bot_tool.is_none());
        let hands_claims = hands_verifier
            .verify(hands.as_deref().expect("refreshed hands_token"))
            .unwrap();
        assert_eq!(hands_claims.sub, "prn_channel");
        assert_eq!(hands_claims.execution_id, "exe_1");
        assert_eq!(hands_claims.requester, None);

        // Unauthorized responder / mismatched execution_id mint zero tokens.
        assert_eq!(
            runtime
                .mint_refreshed_brain_answer_tokens(
                    &brain,
                    &ch_key,
                    &ch_session,
                    "exe_1",
                    "req-1",
                    "U2",
                    false,
                )
                .await,
            (None, None, None)
        );
        assert_eq!(
            runtime
                .mint_refreshed_brain_answer_tokens(
                    &brain,
                    &ch_key,
                    &ch_session,
                    "exe_other",
                    "req-1",
                    "U1",
                    false,
                )
                .await,
            (None, None, None)
        );

        // A teammate's answer brings the room's access, which names nobody.
        let (tool, bot_tool, hands) = runtime
            .mint_refreshed_brain_answer_tokens(
                &brain,
                &ch_key,
                &ch_session,
                "exe_1",
                "req-1",
                "U2",
                true,
            )
            .await;
        let room = verifier.verify(tool.as_deref().unwrap()).unwrap();
        assert_eq!((room.requester, room.sub), (None, claims.sub));
        assert_eq!(
            (room.execution_id, room.tools),
            (claims.execution_id, claims.tools)
        );
        assert!(bot_tool.is_none() && hands.is_some());

        // 2. Named-bot 1:1 DM: refreshes tool_token (with fallback), bot_tool_token, and hands_token.
        let dm_key = ThreadKey::try_from("slack:bot:ea:T1:D123:1700.1".to_owned()).unwrap();
        let mut dm_session = crate::tests::nanocode_test_session(&dm_key);
        dm_session.iron_control_principal = Some("prn_user_dm".to_owned());
        fake_brain.set_user_input_detail(json!({
            "request_id": "req-dm",
            "execution_id": "exe_dm",
            "requester_user_id": "U1",
            "questions": [{"id": "scope", "question": "Scope?"}],
            "status": "pending",
            "turn_token_context": {
                "has_tool_token": true,
                "requester": null,
                "has_bot_tool_token": true,
                "bot_tool_policy": {"allowlist": []},
                "has_hands_token": true,
            }
        }));
        let (tool, bot_tool, hands) = runtime
            .mint_refreshed_brain_answer_tokens(
                &brain,
                &dm_key,
                &dm_session,
                "exe_dm",
                "req-dm",
                "U1",
                false,
            )
            .await;
        let dm_claims = verifier.verify(tool.as_deref().expect("dm tool")).unwrap();
        assert_eq!(dm_claims.sub, "prn_user_dm");
        assert_eq!(dm_claims.fallback_principal.as_deref(), Some("prn_bot_ea"));
        let bot_claims = verifier
            .verify(bot_tool.as_deref().expect("dm bot tool"))
            .unwrap();
        assert_eq!(bot_claims.sub, "prn_bot_ea");
        assert_eq!(bot_claims.tools.allowlist, Some(vec![]));
        assert_eq!(bot_claims.fallback_principal, None);
        assert!(hands.is_some());

        // 3. Time-bounded as_of session: preserves as_of and never mints hands_token.
        let mut as_of_session = ch_session.clone();
        as_of_session.as_of = Some("2026-06-01T00:00:00Z".to_owned());
        fake_brain.set_user_input_detail(json!({
            "request_id": "req-asof",
            "execution_id": "exe_asof",
            "requester_user_id": "U1",
            "questions": [{"id": "scope", "question": "Scope?"}],
            "status": "pending",
            "turn_token_context": {
                "has_tool_token": true,
                "requester": null,
                "has_bot_tool_token": false,
                "has_hands_token": true,
            }
        }));
        let (tool, bot_tool, hands) = runtime
            .mint_refreshed_brain_answer_tokens(
                &brain,
                &ch_key,
                &as_of_session,
                "exe_asof",
                "req-asof",
                "U1",
                false,
            )
            .await;
        let as_of_claims = verifier
            .verify(tool.as_deref().expect("as_of tool"))
            .unwrap();
        assert_eq!(as_of_claims.as_of.as_deref(), Some("2026-06-01T00:00:00Z"));
        assert!(bot_tool.is_none());
        assert!(
            hands.is_none(),
            "as_of sessions must never mint hands_token"
        );

        // 4. Fail-safe: when Brain omits turn_token_context (older brain), no
        // tokens are minted and the answer POST stays byte-compatible.
        fake_brain.set_user_input_detail(json!({
            "request_id": "req-legacy",
            "execution_id": "exe_legacy",
            "requester_user_id": "U1",
            "questions": [{"id": "scope", "question": "Scope?"}],
            "status": "pending",
        }));
        assert_eq!(
            runtime
                .mint_refreshed_brain_answer_tokens(
                    &brain,
                    &ch_key,
                    &ch_session,
                    "exe_legacy",
                    "req-legacy",
                    "U1",
                    false,
                )
                .await,
            (None, None, None)
        );
        let answered = brain
            .answer_user_input(
                &ch_key,
                "req-legacy",
                "exe_legacy",
                "U1",
                None,
                false,
                &answers,
                brain::RefreshedAnswerTokens::default(),
            )
            .await
            .unwrap();
        assert_eq!(answered.status, "resolved");
        let posted = fake_brain.recorded_user_input_answers();
        assert_eq!(posted.len(), 1);
        assert!(posted[0].body.get("tool_token").is_none());
        assert!(posted[0].body.get("bot_tool_token").is_none());
        assert!(posted[0].body.get("hands_token").is_none());
    }
}

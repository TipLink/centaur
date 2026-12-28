//! Native, answer-only dispatch uses the ordinary session and caller boundary.
//! No sandbox, external tool lease, or model-routing fallback is permitted.
use super::*;
use centaur_session_core::dispatch::{Dispatch, DispatchRequest, Mode, Receipt};

impl SessionRuntime {
    pub async fn dispatch_modes(&self, namespace: &ThreadKey) -> Vec<Mode> {
        match self.brain.as_ref() {
            Some(brain) => brain.dispatch_modes(namespace).await.unwrap_or_default(),
            None => vec![],
        }
    }

    pub async fn dispatch(
        &self,
        key: &ThreadKey,
        command: Dispatch,
        metadata: Value,
    ) -> Result<Receipt, SessionRuntimeError> {
        if self.shutting_down.load(Ordering::SeqCst) {
            return Err(SessionRuntimeError::ShuttingDown);
        }
        let client_id = metadata["api_client_id"]
            .as_str()
            .ok_or(SessionRuntimeError::ForeignRequester)?;
        if !command.valid()
            || !key.as_str().starts_with(&format!("api:{client_id}:"))
            || !matches!(key.as_str().split(':').nth(2), Some("p" | "s"))
            || is_delegated(Some(&metadata))
        {
            return Err(SessionRuntimeError::ForeignRequester);
        }
        let session = self.store.get_session(key).await?;
        self.check_personal_owner(&session, std::iter::once(&metadata))
            .await?;
        self.admit_harness(&session.harness_type)?;
        let brain = self
            .nanocode_brain(&session)
            .filter(|_| session.as_of.is_none() && self.persona_model(&session).is_none())
            .ok_or_else(|| {
                SessionRuntimeError::BadRequest(
                    "dispatch requires an unrestricted native thread".into(),
                )
            })?;
        let (request_id, system_prompt, tool_token) = match &command {
            Dispatch::Start {
                client_message_id, ..
            } => {
                let scope =
                    brain::caller_idempotency_key(Some(&metadata), Some(client_message_id.clone()));
                let id = brain::request_id(key, scope.as_deref());
                // A first dispatch must pin the same ambient catalog as Auto.
                // Brain uses the token only for this snapshot and never stores
                // it with the dispatch or gives it to a candidate or judge.
                let grant = self
                    .brain_tool_token(key, &session, &id, Some(&metadata), None, None)
                    .await;
                let prompt = self
                    .brain_system_prompt(key, grant.as_ref().map(|(_, g)| g), None)
                    .await?;
                (id, prompt, grant.map(|(token, _)| token))
            }
            Dispatch::Steer { execution_id, .. } => (execution_id.clone(), None, None),
        };
        Ok(brain
            .dispatch(
                key,
                &DispatchRequest {
                    client_id: client_id.to_owned(),
                    request_id,
                    command,
                    system_prompt,
                    tool_token,
                },
            )
            .await?)
    }
}

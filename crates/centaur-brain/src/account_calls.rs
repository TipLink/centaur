//! Private per-call authorization. The owner comes from verified identity,
//! never a decision body. Only a trusted adapter may construct the operation.
//!
//! A proposal and a correction share one thread mailbox through their writes.
//! Once a card exists, the first change to its pending row wins. A correction
//! never changes an approved operation or grants a second claim. After a
//! correction, a new proposal needs evidence from the model's own request,
//! or a fresh turn. A restarted Brain has no live recipients for old grants.
use crate::{user_input::Questions, worker::Command};
pub use centaur_codemode_protocol::account as operation;
pub use operation::RequiredDecision;
use operation::{Chat, Operation};
use tokio::sync::{mpsc, oneshot};
pub const EVENT: &str = "session.account_approval";
#[derive(Clone)]
pub struct AccountCalls {
    pub pool: sqlx::PgPool,
}
use serde_json::Value;
use time::OffsetDateTime;

/// The verified approver owns the account. Only a private Slack turn
/// may also have a personal requester, who must be that same owner.
pub fn may_ask(thread: &str, requester: Option<&str>, owner: &str) -> bool {
    requester.is_none_or(|id| thread.starts_with("slack:") && id == owner)
}

#[derive(Clone, Copy)]
pub struct Proposal<'a> {
    pub thread: &'a str,
    pub execution: &'a str,
    pub input: &'a str,
    pub call: &'a str,
    pub owner: &'a str,
    pub operation: &'a Operation,
    pub expires_at: OffsetDateTime,
}

#[derive(Debug, Clone, Copy, PartialEq, serde::Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum Decision {
    Allow,
    Send,
    Decline,
}

fn required_decision(chat: Chat, action: Option<Value>) -> Option<RequiredDecision> {
    serde_json::from_value::<operation::Action>(action?)
        .ok()?
        .plan(chat)
        .decision()
}

fn decision_target(decision: Decision, required: Option<RequiredDecision>) -> Option<&'static str> {
    match (decision, required) {
        (Decision::Allow, Some(RequiredDecision::Allow))
        | (Decision::Send, Some(RequiredDecision::Send)) => Some("allowed"),
        (Decision::Decline, _) => Some("declined"),
        _ => None,
    }
}

#[derive(Debug, PartialEq)]
pub enum Outcome {
    Accepted,
    Forbidden,
    Conflict,
    Missing,
}

/// Only the live tool that presented the approval receives this decision.
/// Nothing in the log or table can be replayed to obtain a bearer.
pub enum Resolution {
    Decided(Option<String>),
    Withdrawn,
}

pub struct Review {
    pub id: String,
    result: oneshot::Receiver<Resolution>,
    owner: ReviewOwner,
}

enum ReviewOwner {
    Thread(Questions, oneshot::Sender<Resolution>),
    #[cfg(test)]
    Direct,
}

impl Review {
    pub fn new(questions: Questions) -> Self {
        let (reply, result) = oneshot::channel();
        Self {
            id: uuid::Uuid::new_v4().to_string(),
            result,
            owner: ReviewOwner::Thread(questions, reply),
        }
    }

    #[cfg(test)]
    fn channel() -> (oneshot::Sender<Resolution>, Self) {
        let (tx, result) = oneshot::channel();
        (
            tx,
            Self {
                id: uuid::Uuid::new_v4().to_string(),
                result,
                owner: ReviewOwner::Direct,
            },
        )
    }
}

pub trait Connector {
    /// Return the operation rebuilt from the current verified account, or None
    /// if the person lost membership, permission, or access to the target.
    async fn authorize(&self, proposal: Proposal<'_>) -> Option<Operation>;
    async fn execute(&self, owner: &str, operation: &str, permit: &str) -> Result<Value, ()>;
}

#[derive(PartialEq, Debug)]
pub enum Dispatch {
    Denied,
    NotClaimed,
    Withdrawn,
    Complete(Value),
    Uncertain,
}

impl AccountCalls {
    /// Run on the Brain Tokio runtime, outside the shared tool sandbox.
    /// An invalidation carries no owner, arguments, result or approval hash.
    pub async fn request<C: Connector>(
        &self,
        p: Proposal<'_>,
        scope: &str,
        commands: &mpsc::UnboundedSender<Command>,
        connector: &C,
        review: Review,
    ) -> Result<Dispatch, sqlx::Error> {
        if !connector
            .authorize(p)
            .await
            .is_some_and(|op| op.value() == p.operation.value())
        {
            return Ok(Dispatch::Denied);
        }
        let id = review.id;
        let insert = self.insert_approval(p, scope, &id, "pending");
        let _gate = match review.owner {
            ReviewOwner::Thread(questions, reply) => match questions
                .publish_approval(p.execution, p.call, &id, reply, insert)
                .await
            {
                Ok(gate) => Some(gate),
                Err(outcome) => return Ok(outcome),
            },
            #[cfg(test)]
            ReviewOwner::Direct => {
                if insert.await?.is_none() {
                    return Ok(Dispatch::NotClaimed);
                }
                None
            }
        };
        let invalidate = async |pending: bool| {
            // Slack calls are discovered through the owner's private list. Even empty room events reveal their outcome.
            if p.operation.value()["grant"]["app"] == "slack" {
                return true;
            }
            let (reply, answer) = oneshot::channel();
            commands
                .send(Command::AppendEvent {
                    session_id: scope.to_owned(),
                    request_id: p.execution.to_owned(),
                    event_type: EVENT,
                    payload: serde_json::json!({"pending":pending}),
                    reply,
                })
                .is_ok()
                && matches!(answer.await, Ok(Ok(true)))
        };
        if !invalidate(true).await {
            sqlx::query(
                "update nanocode.account_call_approvals set status='cancelled'
                where approval_id=$1 and status='pending'",
            )
            .bind(&id)
            .execute(&self.pool)
            .await?;
            return Ok(Dispatch::NotClaimed);
        }
        // This wait holds no network request, pooled connection or database lock.
        let remaining = std::time::Duration::try_from(p.expires_at - OffsetDateTime::now_utc())
            .unwrap_or_default();
        let decision = tokio::time::timeout(remaining, review.result).await;
        if decision.is_err() {
            // A finished turn otherwise makes an expired card look cancelled on reload.
            sqlx::query(
                "update nanocode.account_call_approvals set status='expired'
                 where approval_id=$1 and status='pending'",
            )
            .bind(&id)
            .execute(&self.pool)
            .await?;
        }
        if !invalidate(false).await {
            return Ok(Dispatch::NotClaimed);
        }
        let permit = match decision {
            Ok(Ok(Resolution::Decided(Some(permit)))) => permit,
            Ok(Ok(Resolution::Withdrawn)) => return Ok(Dispatch::Withdrawn),
            _ => return Ok(Dispatch::NotClaimed),
        };
        self.dispatch(&id, p, scope, connector, &permit).await
    }

    #[cfg(test)]
    async fn propose_account_call(
        &self,
        p: Proposal<'_>,
        scope: &str,
    ) -> Result<Option<String>, sqlx::Error> {
        self.insert_approval(p, scope, &uuid::Uuid::new_v4().to_string(), "pending")
            .await
    }

    /// Save a Slack read for its owner to open privately or share, instead of
    /// reading anything. It is settled from the start, so it never waits, runs or
    /// expires. The fixed call ID allows one per turn.
    pub async fn save_choice(&self, p: Proposal<'_>, scope: &str) -> Result<bool, sqlx::Error> {
        let id = format!(
            "{}{}",
            centaur_codemode_protocol::ACCOUNT_CHOICE_PREFIX,
            uuid::Uuid::new_v4()
        );
        let p = Proposal {
            call: "choice",
            ..p
        };
        let saved = self.insert_approval(p, scope, &id, "declined").await?;
        Ok(saved.is_some())
    }

    /// Only the owner's own choices, also after their turn ended.
    pub async fn choices_for_viewer(
        &self,
        thread: &str,
        viewer: &str,
    ) -> Result<Vec<Value>, sqlx::Error> {
        sqlx::query_scalar(
            "select operation->'choice' || jsonb_build_object('choice_id',approval_id,
                 'execution_id',execution_id,'owner_principal',owner_principal,
                 'service',operation #>> '{grant,app}')
             from nanocode.account_call_approvals
             where thread_key=$1 and owner_principal=$2 and operation ? 'choice'
             order by operation #>> '{choice,created_at}',approval_id",
        )
        .bind(thread)
        .bind(viewer)
        .fetch_all(&self.pool)
        .await
    }

    // Bind an owned query. The question owner runs this short write to completion
    // even when the calling tool is dropped, before handling the next message.
    fn insert_approval(
        &self,
        p: Proposal<'_>,
        scope: &str,
        id: &str,
        status: &str,
    ) -> impl Future<Output = Result<Option<String>, sqlx::Error>> + Send + 'static + use<> {
        let pool = self.pool.clone();
        let insert = sqlx::query_scalar::<_, String>("with live as (
            select l.request_id as execution_id,
            to_timestamp((l.metadata::jsonb #>> '{account_approver,expires_at}')::bigint) as valid_until
            from nanocode.log_turns l
            join nanocode.thread_sessions t on l.scope=t.session_id
            where t.thread_key=$1 and l.request_id=$2 and l.scope=$3
            and l.metadata::jsonb #>> '{account_approver,principal}'=$6
            and l.metadata::jsonb #>> '{public_input,payload,client_user_message_id}'=$4
            and l.status='running' and l.cancel_requested=0 for update of l)
            insert into nanocode.account_call_approvals
            (approval_id,thread_key,execution_id,input_id,call_id,owner_principal,operation,expires_at,status)
            select $9,$1,execution_id,$4,$5,$6,$7,least($8,valid_until),$10 from live
            where $8 > clock_timestamp() and valid_until > clock_timestamp()
            on conflict (thread_key,execution_id,input_id,call_id) do nothing returning approval_id")
            .bind(p.thread.to_owned()).bind(p.execution.to_owned()).bind(scope.to_owned())
            .bind(p.input.to_owned()).bind(p.call.to_owned()).bind(p.owner.to_owned())
            .bind(p.operation.value().clone()).bind(p.expires_at).bind(id.to_owned()).bind(status.to_owned());
        async move { insert.fetch_optional(&pool).await }
    }

    #[cfg(test)]
    pub async fn decide_account_call(
        &self,
        thread: &str,
        id: &str,
        viewer: &str,
        payload_hash: &str,
        decision: Decision,
    ) -> Result<Outcome, sqlx::Error> {
        self.resolve(thread, id, viewer, payload_hash, decision, |_| true)
            .await
    }

    pub async fn resolve(
        &self,
        thread: &str,
        id: &str,
        viewer: &str,
        payload_hash: &str,
        decision: Decision,
        authorize: impl FnOnce(Option<&str>) -> bool,
    ) -> Result<Outcome, sqlx::Error> {
        let mut tx = self.pool.begin().await?;
        // Take the turn lock before the approval row, in the same order as dispatch.
        let live = sqlx::query_scalar::<_, String>(
            "select l.request_id from nanocode.log_turns l
             join nanocode.thread_sessions t on l.scope=t.session_id
             join nanocode.account_call_approvals a on a.thread_key=t.thread_key and a.execution_id=l.request_id
             where a.thread_key=$1 and a.approval_id=$2 and a.owner_principal=$3
             and l.status='running' and l.cancel_requested=0 for update of l")
            .bind(thread).bind(id).bind(viewer).fetch_optional(&mut *tx).await?;
        #[derive(sqlx::FromRow)]
        struct ReviewRow {
            owner: String,
            status: String,
            expired: bool,
            unclaimed: bool,
            matches: bool,
            binding: Option<String>,
            action: Option<Value>,
        }
        let row = sqlx::query_as::<_, ReviewRow>(
            "select owner_principal as owner,status,expires_at<=clock_timestamp() as expired,
             claimed_at is null as unclaimed,
             encode(sha256(convert_to(approval_id::text || operation::text,'UTF8')),'hex')=$3 as matches,
             operation #>> '{grant,binding}' as binding, operation->'action' as action
             from nanocode.account_call_approvals where thread_key=$1 and approval_id=$2 for update",
        )
        .bind(thread)
        .bind(id)
        .bind(payload_hash)
        .fetch_optional(&mut *tx)
        .await?;
        let Some(ReviewRow {
            owner,
            status,
            expired,
            unclaimed,
            matches,
            binding,
            action,
        }) = row
        else {
            return Ok(Outcome::Missing);
        };
        if owner != viewer {
            return Ok(Outcome::Forbidden);
        }
        if !matches {
            return Ok(Outcome::Conflict);
        }
        // Check the stored operation even on repeats. An older client's
        // generic approval must never send a message.
        let Some(target) = decision_target(
            decision,
            required_decision(Chat::from_thread(thread), action),
        ) else {
            return Ok(Outcome::Conflict);
        };
        if status == target {
            // A committed Allow can still be waiting for its one-shot wake.
            // Never wake it on a stale grant, even for a repeated decision.
            if decision != Decision::Decline
                && unclaimed
                && !expired
                && live.is_some()
                && !authorize(binding.as_deref())
            {
                return Ok(Outcome::Forbidden);
            }
            return Ok(Outcome::Accepted);
        }
        if status != "pending" || live.is_none() {
            return Ok(Outcome::Conflict);
        }
        // A repeat of the same terminal decision is harmless. A pending
        // Allow needs a fresh matching grant even on a previously loaded card.
        if decision != Decision::Decline && !expired && !authorize(binding.as_deref()) {
            return Ok(Outcome::Forbidden);
        }
        let updated = sqlx::query_scalar::<_, String>(
            "update nanocode.account_call_approvals set status=case when expires_at<=clock_timestamp()
             then 'expired' else $2 end where approval_id=$1 returning status",
        )
        .bind(id)
        .bind(if expired { "expired" } else { target })
        .fetch_one(&mut *tx)
        .await?;
        tx.commit().await?;
        Ok(if updated == target {
            Outcome::Accepted
        } else {
            Outcome::Conflict
        })
    }

    /// Re-resolve membership, grant and provider account just before claiming.
    /// The connector consumes the checked request once. No transaction spans network I/O.
    async fn dispatch<C: Connector>(
        &self,
        id: &str,
        p: Proposal<'_>,
        scope: &str,
        connector: &C,
        permit: &str,
    ) -> Result<Dispatch, sqlx::Error> {
        let Some(authorized) = connector.authorize(p).await else {
            return Ok(Dispatch::Denied);
        };
        if authorized.value() != p.operation.value() {
            return Ok(Dispatch::Denied);
        }
        let Some(raw) = self.claim_account_call(id, p, scope).await? else {
            return Ok(Dispatch::NotClaimed);
        };
        Ok(match connector.execute(p.owner, &raw, permit).await {
            Ok(value) => Dispatch::Complete(value),
            Err(()) => Dispatch::Uncertain,
        })
    }

    /// Commit the claim before touching the connector. A crash after this point
    /// is an uncertain outcome, never permission to retry a write.
    async fn claim_account_call(
        &self,
        id: &str,
        p: Proposal<'_>,
        scope: &str,
    ) -> Result<Option<String>, sqlx::Error> {
        sqlx::query_scalar(
            "with live as (
            select l.request_id as execution_id,
            to_timestamp((l.metadata::jsonb #>> '{account_approver,expires_at}')::bigint) as valid_until
            from nanocode.log_turns l
            join nanocode.thread_sessions t on l.scope=t.session_id
            where t.thread_key=$1 and l.request_id=$2 and l.scope=$3
            and l.metadata::jsonb #>> '{account_approver,principal}'=$6
            and l.metadata::jsonb #>> '{public_input,payload,client_user_message_id}'=$4
            and l.status='running' and l.cancel_requested=0 for update of l)
            update nanocode.account_call_approvals a set claimed_at=clock_timestamp() from live
            where live.valid_until>clock_timestamp() and a.execution_id=live.execution_id and a.thread_key=$1 and a.input_id=$4
            and a.call_id=$5 and a.owner_principal=$6 and a.operation=$7 and a.approval_id=$8
            and a.claimed_at is null and a.status='allowed' and a.expires_at>clock_timestamp()
            returning a.operation::text",
        )
        .bind(p.thread)
        .bind(p.execution)
        .bind(scope)
        .bind(p.input)
        .bind(p.call)
        .bind(p.owner)
        .bind(p.operation.value())
        .bind(id)
        .fetch_optional(&self.pool)
        .await
    }
}

#[derive(serde::Serialize)]
pub struct AccountCallView {
    pub approval_id: String,
    pub execution_id: String,
    pub owner_principal: String,
    #[serde(with = "time::serde::rfc3339")]
    pub expires_at: OffsetDateTime,
    pub status: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub slack_intent: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub request: Option<Value>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub required_decision: Option<RequiredDecision>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub payload_hash: Option<String>,
    // Internal only. api-rs consumes it and removes it at the HTTP boundary.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub binding: Option<String>,
}

#[derive(sqlx::FromRow)]
struct ListedRow {
    approval_id: String,
    execution_id: String,
    owner_principal: String,
    expires_at: OffsetDateTime,
    status: String,
    slack_intent: Option<String>,
    request: Option<Value>,
    action: Option<Value>,
    payload_hash: Option<String>,
    binding: Option<String>,
}

impl ListedRow {
    fn into_view(self, chat: Chat) -> AccountCallView {
        let decision = required_decision(chat, self.action);
        let required_decision = (self.status == "pending").then_some(decision).flatten();
        AccountCallView {
            approval_id: self.approval_id,
            execution_id: self.execution_id,
            owner_principal: self.owner_principal,
            expires_at: self.expires_at,
            status: self.status,
            slack_intent: self.slack_intent,
            request: self.request.filter(|_| required_decision.is_some()),
            required_decision,
            payload_hash: self.payload_hash,
            binding: self.binding.filter(|_| decision.is_some()),
        }
    }
}

impl AccountCalls {
    /// Only project the adapter's display object, never its executable arguments.
    /// Callers must verify current room membership first.
    pub async fn account_calls_for_viewer(
        &self,
        thread: &str,
        viewer: &str,
    ) -> Result<Vec<AccountCallView>, sqlx::Error> {
        // Only rows from before Slack choices are previews and shares.
        let rows: Vec<ListedRow> = sqlx::query_as("with visible as (
            select *, case when status in ('pending','allowed') and claimed_at is null and not exists (
            select 1 from nanocode.log_turns l join nanocode.thread_sessions t on l.scope=t.session_id
            where t.thread_key=$1 and l.request_id=execution_id and l.status='running' and l.cancel_requested=0)
            then 'cancelled' when status in ('pending','allowed') and claimed_at is null and expires_at<=statement_timestamp()
            then 'expired' else status end as effective_status
            from nanocode.account_call_approvals where thread_key=$1 and not operation ? 'choice'
              and (owner_principal=$2 or operation #>> '{grant,app}' is distinct from 'slack'))
            select approval_id,execution_id,owner_principal,expires_at,effective_status as status,
            case when operation #>> '{grant,app}'='slack' then
              case when operation ? 'disclosure' then 'share'
                   when operation #>> '{action,action}'='slack_send' then 'send'
                   else 'preview' end end as slack_intent,
            case when owner_principal=$2 and effective_status='pending' then operation->'display' end as request,
            case when owner_principal=$2 and effective_status in ('pending','allowed') and claimed_at is null then operation->'action' end as action,
            case when owner_principal=$2 and effective_status in ('pending','allowed') and claimed_at is null then
            encode(sha256(convert_to(approval_id::text || operation::text,'UTF8')),'hex') end as payload_hash,
            case when owner_principal=$2 and effective_status in ('pending','allowed') and claimed_at is null then operation->'grant'->>'binding' end as binding
            from visible order by expires_at,approval_id")
            .bind(thread).bind(viewer).fetch_all(&self.pool).await?;
        let chat = Chat::from_thread(thread);
        Ok(rows.into_iter().map(|row| row.into_view(chat)).collect())
    }
}

mod tool;
pub use tool::{AccountTool, Host, NAME, spec};

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;
    use time::Duration;

    #[test]
    fn required_decision_uses_the_stored_action() {
        for (action, expected) in [
            (
                json!({"action":"read_draft","draft_id":"id"}),
                RequiredDecision::Allow,
            ),
            (
                json!({"action":"create_draft","to":"a","subject":"s","body":"b"}),
                RequiredDecision::Allow,
            ),
            (
                json!({"action":"replace_draft","draft_id":"id","to":"a","subject":"s","body":"b"}),
                RequiredDecision::Allow,
            ),
            (
                json!({"action":"send_email","to":"a","subject":"s","body":"b"}),
                RequiredDecision::Send,
            ),
            (
                json!({"action":"slack_send","channel_name":"room","text":"body"}),
                RequiredDecision::Send,
            ),
        ] {
            let actual = required_decision(Chat::Personal, Some(action)).unwrap();
            assert_eq!(actual, expected);
            assert_eq!(
                decision_target(
                    match expected {
                        RequiredDecision::Allow => Decision::Allow,
                        RequiredDecision::Send => Decision::Send,
                    },
                    Some(actual),
                ),
                Some("allowed")
            );
            assert_eq!(
                decision_target(
                    match expected {
                        RequiredDecision::Allow => Decision::Send,
                        RequiredDecision::Send => Decision::Allow,
                    },
                    Some(actual),
                ),
                None
            );
            assert_eq!(
                decision_target(Decision::Decline, Some(actual)),
                Some("declined")
            );
        }
        for unsupported in [
            Some(json!({"action":"future"})),
            Some(json!({"action":"slack_channels"})),
            Some(json!({"action":"slack_history","channel_name":"room","question":"what?"})),
            Some(json!({"action":"send_email"})),
            Some(Value::Null),
            None,
        ] {
            assert_eq!(required_decision(Chat::Personal, unsupported), None);
        }
        assert_eq!(decision_target(Decision::Allow, None), None);
        assert_eq!(decision_target(Decision::Send, None), None);
        assert_eq!(decision_target(Decision::Decline, None), Some("declined"));

        // Unsupported stored rows never break sibling rows or leak actionable fields,
        // while keeping the owner's payload_hash so exact ID+hash decline still works.
        let expires_at = OffsetDateTime::UNIX_EPOCH + Duration::hours(1);
        let row = |id: &str, status: &str, action, masked: bool| ListedRow {
            approval_id: id.into(),
            execution_id: "exec".into(),
            owner_principal: "alice".into(),
            expires_at,
            status: status.into(),
            slack_intent: None,
            request: (!masked && status == "pending").then(|| json!({"service":"Gmail"})),
            action: (!masked).then_some(action).flatten(),
            payload_hash: (!masked).then(|| format!("hash-{id}")),
            binding: (!masked).then(|| "bound".into()),
        };
        let views: Vec<_> = [
            row("unknown", "pending", Some(json!({"action":"next"})), false),
            row(
                "history",
                "pending",
                Some(json!({"action":"slack_history","channel_name":"room","question":"q"})),
                false,
            ),
            row(
                "valid",
                "pending",
                Some(json!({"action":"send_email","to":"a","subject":"s","body":"b"})),
                false,
            ),
            row(
                "allowed",
                "allowed",
                Some(json!({"action":"read_draft","draft_id":"d1"})),
                false,
            ),
            row("peer", "pending", Some(json!({"action":"next"})), true),
        ]
        .into_iter()
        .map(|row| row.into_view(Chat::Personal))
        .collect();

        let invalid = row(
            "old",
            "pending",
            Some(json!({"action":"read_draft","draft_id":"d1"})),
            false,
        )
        .into_view(Chat::Shared);
        assert!(
            invalid.binding.is_none()
                && invalid.request.is_none()
                && invalid.required_decision.is_none()
        );
        for bad in &views[..2] {
            assert!(bad.request.is_none());
            assert!(bad.required_decision.is_none());
            assert!(bad.binding.is_none());
            assert_eq!(bad.payload_hash, Some(format!("hash-{}", bad.approval_id)));
        }
        assert!(views[2].request.is_some());
        assert_eq!(views[2].required_decision, Some(RequiredDecision::Send));
        assert_eq!(views[2].payload_hash.as_deref(), Some("hash-valid"));
        assert_eq!(views[2].binding.as_deref(), Some("bound"));

        assert!(views[3].request.is_none());
        assert!(views[3].required_decision.is_none());
        assert_eq!(views[3].payload_hash.as_deref(), Some("hash-allowed"));
        assert_eq!(views[3].binding.as_deref(), Some("bound"));

        assert!(views[4].request.is_none());
        assert!(views[4].required_decision.is_none());
        assert!(views[4].payload_hash.is_none());
        assert!(views[4].binding.is_none());
    }

    struct CountingConnector {
        current: Option<Operation>,
        calls: std::sync::atomic::AtomicUsize,
        lose_reply: bool,
    }

    impl Connector for CountingConnector {
        async fn authorize(&self, p: Proposal<'_>) -> Option<Operation> {
            assert_eq!((p.thread, p.owner), ("room", "alice"));
            self.current.clone()
        }

        async fn execute(&self, owner: &str, operation: &str, permit: &str) -> Result<Value, ()> {
            assert_eq!(owner, "alice");
            assert_eq!(permit, "test permit");
            assert_eq!(
                &serde_json::from_str::<Value>(operation).unwrap(),
                self.current.as_ref().unwrap().value()
            );
            self.calls.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
            if self.lose_reply {
                Err(())
            } else {
                Ok(json!("ok"))
            }
        }
    }

    // Stop the real INSERT on both sides of its commit. An owner can list
    // and click directly, without waiting for the mailbox or an SSE event.
    async fn during_publication(store: AccountCalls, questions: Questions, scope: &'static str) {
        use nanocode::{backend::Prompt, session_host::Submission};
        let operation = Operation::propose(
            &json!({"app":"google-gmail-drafts","email":"alice@example.test","binding":"bound"}),
            operation::Action::CreateDraft {
                to: "to@example.org".into(),
                subject: "Subject".into(),
                body: "one".into(),
            },
        )
        .unwrap();
        let proposal = Proposal {
            thread: scope,
            execution: "exec",
            input: "input",
            call: "one",
            owner: "alice",
            operation: &operation,
            expires_at: OffsetDateTime::now_utc() + Duration::minutes(5),
        };
        let (reply, review) = Review::channel();
        let id = &review.id;
        let (registered, ready) = oneshot::channel();
        let (allow_insert, proceed) = oneshot::channel();
        let (inserted, visible) = oneshot::channel();
        let (finish, resume) = oneshot::channel();
        let insert = store.insert_approval(proposal, scope, id, "pending");
        let opening = questions.publish_approval("exec", "one", id, reply, async move {
            registered.send(()).unwrap();
            proceed.await.unwrap();
            let row = insert.await?;
            inserted.send(()).unwrap();
            resume.await.unwrap();
            Ok(row)
        });
        let race = async {
            ready.await.unwrap();
            let input = Submission {
                request_id: "edit".into(),
                prompt: Prompt::new("correction"),
                hand: None,
                metadata: serde_json::value::to_raw_value(&json!({
                    "steer_target":"exec", "public_input":{"await_steer":true}
                }))
                .unwrap(),
            };
            let mut steer = std::pin::pin!(questions.submit(input, Some("exec")));
            assert!(futures_util::poll!(&mut steer).is_pending());
            let list = async || {
                store
                    .account_calls_for_viewer(scope, "alice")
                    .await
                    .unwrap()
            };
            assert!(list().await.is_empty());
            allow_insert.send(()).unwrap();
            visible.await.unwrap();
            let card = &list().await[0];
            assert_eq!(&card.approval_id, id);
            let hash = card.payload_hash.as_deref().unwrap();
            let click = async || {
                store
                    .decide_account_call(scope, id, "alice", hash, Decision::Allow)
                    .await
                    .unwrap()
            };
            let approved = scope == "approve-first";
            if approved {
                assert_eq!(click().await, Outcome::Accepted);
            }
            finish.send(()).unwrap();
            let (submission, withdrawn) = steer.await.unwrap();
            assert!(matches!(
                submission,
                nanocode::session_host::Submitted::Accepted { .. }
            ));
            if approved {
                assert!(withdrawn.is_none());
                assert_eq!(list().await[0].status, "allowed");
                assert!(
                    store
                        .claim_account_call(id, proposal, scope)
                        .await
                        .unwrap()
                        .is_some()
                );
            } else {
                assert!(withdrawn.unwrap().send(Resolution::Withdrawn).is_ok());
                assert!(matches!(review.result.await, Ok(Resolution::Withdrawn)));
                assert_eq!(list().await[0].status, "cancelled");
                assert_eq!(click().await, Outcome::Conflict);
            }
            assert!(
                store
                    .claim_account_call(id, proposal, scope)
                    .await
                    .unwrap()
                    .is_none()
            );
        };
        let (opened, ()) = tokio::join!(opening, race);
        drop(opened.unwrap());
        questions
            .api(crate::user_input::Operation::List)
            .await
            .unwrap();
    }

    #[tokio::test]
    #[ignore = "requires an empty disposable ACCOUNT_CALL_TEST_DATABASE_URL"]
    async fn private_single_use() -> Result<(), Box<dyn std::error::Error>> {
        use nanocode::{
            backend::Prompt,
            session_host::{SessionLog, Submission},
        };
        use nanocode_store_sql::{PgOptions, PgPool, PgSql};
        let admin = std::env::var("ACCOUNT_CALL_TEST_DATABASE_URL")?;
        let mut url = url::Url::parse(&admin)?;
        assert_eq!(url.host_str(), Some("127.0.0.1"));
        assert_eq!(url.path(), "/account_calls");
        url.set_username("centaur_brain").unwrap();
        url.set_password(Some("synthetic")).unwrap();
        crate::migrate::run(&admin, Some(url.as_str()))
            .await
            .unwrap();
        let admin_pool = sqlx::PgPool::connect(&admin).await?;
        let pool = sqlx::PgPool::connect(url.as_str()).await?;
        sqlx::query(
            "insert into nanocode.thread_sessions(thread_key,session_id) values
             ('room','worker'), ('approve-first','approve-first'), ('edit-first','edit-first')",
        )
        .execute(&pool)
        .await?;
        let runtime = tokio::runtime::Handle::current();
        let calls = AccountCalls { pool: pool.clone() };
        tokio::task::spawn_blocking(move || {
            nanocode_executor::Builder::new_multi_thread()
                .enable_all()
                .build()
                .unwrap()
                .block_on(async move {
                    let pg_pool = PgPool::new(PgOptions::parse(url.as_str()).unwrap(), 2);
                    let pg = PgSql::reading(pg_pool.clone(), pg_pool);
                    let migrated = SessionLog::migrate(&pg).await.unwrap();
                    let pg = std::sync::Arc::new(pg);
                    for scope in ["approve-first", "edit-first", "worker"] {
                        let log = std::sync::Arc::new(crate::worker::ThreadLog::new(
                            pg.clone(),
                            scope,
                            &migrated,
                        ));
                        let thread = if scope == "worker" { "room" } else { scope };
                        let metadata = json!({
                            "thread_key":thread,
                            "account_approver":{"principal":"alice",
                                "expires_at":OffsetDateTime::now_utc().unix_timestamp()+3600},
                            "public_input":{"payload":{"client_user_message_id":"input"}}
                        });
                        log.submit(&Submission {
                            request_id: "exec".into(),
                            prompt: Prompt::new("synthetic"),
                            hand: None,
                            metadata: serde_json::value::to_raw_value(&metadata).unwrap(),
                        })
                        .await
                        .unwrap();
                        log.start("exec").await.unwrap().unwrap();
                        if scope != "worker" {
                            let owner = Questions::start(
                                log,
                                tokio::sync::watch::channel(0).0,
                                Default::default(),
                                None,
                            )
                            .await
                            .unwrap();
                            runtime
                                .spawn(during_publication(calls.clone(), owner, scope))
                                .await
                                .unwrap();
                        }
                    }
                })
        })
        .await?;
        let store = AccountCalls { pool: pool.clone() };
        let gmail = |email: &str, action| {
            Operation::propose(
                &json!({"app":"google-gmail-drafts","email":email,"binding":"bound"}),
                action,
            )
        };
        let op = gmail(
            "alice@example.org",
            operation::Action::CreateDraft {
                to: "to@example.org".into(),
                subject: "Subject".into(),
                body: "one".into(),
            },
        )
        .unwrap();
        let p = Proposal {
            thread: "room",
            execution: "exec",
            input: "input",
            call: "one",
            owner: "alice",
            operation: &op,
            expires_at: OffsetDateTime::now_utc() + Duration::minutes(5),
        };
        assert!(store.propose_account_call(p, "other").await?.is_none());
        for altered in [
            Proposal { owner: "bob", ..p },
            Proposal {
                input: "other-input",
                ..p
            },
        ] {
            assert!(
                store
                    .propose_account_call(altered, "worker")
                    .await?
                    .is_none()
            );
        }
        let id = store.propose_account_call(p, "worker").await?.unwrap();
        assert!(store.propose_account_call(p, "worker").await?.is_none());
        let other = &store.account_calls_for_viewer("room", "bob").await?[0];
        assert!(other.request.is_none() && other.payload_hash.is_none());
        assert!(json!(other).get("required_decision").is_none());
        let owner = &store.account_calls_for_viewer("room", "alice").await?[0];
        assert_eq!(owner.request.as_ref(), Some(&op.value()["display"]));
        assert_eq!(json!(owner)["required_decision"], "allow");
        let hash = owner.payload_hash.as_deref().unwrap();
        assert!(store.claim_account_call(&id, p, "worker").await?.is_none());
        assert_eq!(
            store
                .decide_account_call("room", &id, "bob", hash, Decision::Allow)
                .await?,
            Outcome::Forbidden
        );
        assert_eq!(
            store
                .decide_account_call("room", &id, "alice", "changed", Decision::Allow)
                .await?,
            Outcome::Conflict
        );
        let allow = || store.decide_account_call("room", &id, "alice", hash, Decision::Allow);
        let (a, b) = tokio::join!(allow(), allow());
        assert_eq!((a?, b?), (Outcome::Accepted, Outcome::Accepted));
        assert_eq!(
            store
                .decide_account_call("room", &id, "alice", hash, Decision::Decline)
                .await?,
            Outcome::Conflict
        );
        assert!(
            store
                .claim_account_call(
                    &id,
                    Proposal {
                        operation: &gmail(
                            "alice@example.org",
                            operation::Action::CreateDraft {
                                to: "to@example.org".into(),
                                subject: "Subject".into(),
                                body: "two".into()
                            }
                        )
                        .unwrap(),
                        ..p
                    },
                    "worker"
                )
                .await?
                .is_none()
        );
        let claim = || store.claim_account_call(&id, p, "worker");
        let (a, b) = tokio::join!(claim(), claim());
        assert_eq!(
            [a?, b?]
                .into_iter()
                .flatten()
                .map(|v| serde_json::from_str::<Value>(&v).unwrap())
                .collect::<Vec<_>>(),
            vec![op.value().clone()]
        );
        // The same immutable operation determines both the button and the decision.
        let send = gmail(
            "alice@example.org",
            operation::Action::SendEmail {
                draft_id: None,
                from: None,
                in_reply_to: None,
                to: "to@example.org".into(),
                cc: vec![],
                bcc: vec![],
                subject: "Test".into(),
                body: "Synthetic".into(),
            },
        )
        .unwrap();
        let send_id = store
            .propose_account_call(
                Proposal {
                    call: "send",
                    operation: &send,
                    ..p
                },
                "worker",
            )
            .await?
            .unwrap();
        let view = store
            .account_calls_for_viewer("room", "alice")
            .await?
            .into_iter()
            .find(|row| row.approval_id == send_id)
            .unwrap();
        assert_eq!(json!(view)["required_decision"], "send");
        let send_hash = view.payload_hash.unwrap();
        for (decision, expected) in [
            (Decision::Allow, Outcome::Conflict),
            (Decision::Send, Outcome::Accepted),
            (Decision::Allow, Outcome::Conflict),
        ] {
            assert_eq!(
                store
                    .decide_account_call("room", &send_id, "alice", &send_hash, decision)
                    .await?,
                expected
            );
        }
        // Unknown or historic non-actionable rows never break the list or run,
        // keep viewer masking, and still allow owner decline by exact ID+hash.
        let sibling_id = store
            .propose_account_call(Proposal { call: "sib", ..p }, "worker")
            .await?
            .unwrap();
        let history_op = Operation::propose(
            &json!({"app":"slack","binding":"bound","team":"T1","member":"U1","history":true}),
            operation::Action::SlackHistory {
                channel_name: "partner-x".into(),
                question: "What is new?".into(),
                hours: 24,
                before: None,
            },
        )
        .unwrap();
        let mut unsupported_ids = Vec::new();
        for (call, raw_op, is_slack) in [
            (
                "unknown-future",
                json!({"grant":{"app":"google-gmail-drafts","binding":"bound"},
                    "action":{"action":"future_action","target":"x"},
                    "display":{"service":"Gmail","action":"Send email","details":[]}}),
                false,
            ),
            (
                "retired-channels",
                json!({"grant":{"app":"slack","binding":"bound"},
                    "action":{"action":"slack_channels"},
                    "display":{"service":"Slack"}}),
                true,
            ),
            ("legacy-history", history_op.value().clone(), true),
        ] {
            let bad_id = uuid::Uuid::new_v4().to_string();
            sqlx::query(
                "insert into nanocode.account_call_approvals
                 (approval_id,thread_key,execution_id,input_id,call_id,owner_principal,operation,expires_at,status)
                 values ($1,'room','exec','input',$2,'alice',$3,$4,'pending')",
            )
            .bind(&bad_id)
            .bind(call)
            .bind(&raw_op)
            .bind(p.expires_at)
            .execute(&pool)
            .await?;
            unsupported_ids.push((bad_id, is_slack));
        }
        let alice_rows = store.account_calls_for_viewer("room", "alice").await?;
        let sibling = alice_rows
            .iter()
            .find(|r| r.approval_id == sibling_id)
            .unwrap();
        assert_eq!(sibling.required_decision, Some(RequiredDecision::Allow));
        assert!(sibling.request.is_some() && sibling.binding.is_some());
        let bob_rows = store.account_calls_for_viewer("room", "bob").await?;
        for (bad_id, is_slack) in &unsupported_ids {
            let mine = alice_rows
                .iter()
                .find(|r| r.approval_id == *bad_id)
                .unwrap();
            assert_eq!(mine.status, "pending");
            assert!(mine.request.is_none());
            assert!(mine.required_decision.is_none());
            assert!(mine.binding.is_none());
            let bad_hash = mine.payload_hash.as_deref().unwrap();
            let peer = bob_rows.iter().find(|r| r.approval_id == *bad_id);
            if *is_slack {
                assert!(peer.is_none());
            } else {
                let peer = peer.unwrap();
                assert!(
                    peer.request.is_none()
                        && peer.required_decision.is_none()
                        && peer.payload_hash.is_none()
                        && peer.binding.is_none()
                );
            }
            for blocked in [Decision::Allow, Decision::Send] {
                assert_eq!(
                    store
                        .decide_account_call("room", bad_id, "alice", bad_hash, blocked)
                        .await?,
                    Outcome::Conflict
                );
            }
            assert_eq!(
                store
                    .decide_account_call("room", bad_id, "bob", bad_hash, Decision::Decline)
                    .await?,
                Outcome::Forbidden
            );
            assert_eq!(
                store
                    .decide_account_call("room", bad_id, "alice", "wrong", Decision::Decline)
                    .await?,
                Outcome::Conflict
            );
            for _ in 0..2 {
                assert_eq!(
                    store
                        .decide_account_call("room", bad_id, "alice", bad_hash, Decision::Decline)
                        .await?,
                    Outcome::Accepted
                );
            }
            assert_eq!(
                store
                    .decide_account_call("room", bad_id, "alice", bad_hash, Decision::Allow)
                    .await?,
                Outcome::Conflict
            );
        }
        assert_eq!(
            store
                .decide_account_call(
                    "room",
                    &sibling_id,
                    "alice",
                    sibling.payload_hash.as_deref().unwrap(),
                    Decision::Decline
                )
                .await?,
            Outcome::Accepted
        );

        let draft = |account| {
            gmail(
                account,
                operation::Action::CreateDraft {
                    to: "to@example.org".into(),
                    subject: "Test".into(),
                    body: "Synthetic".into(),
                },
            )
            .unwrap()
        };
        for (call, operation, changed, decision, lose_reply) in [
            (
                "gmail",
                draft("alice@example.org"),
                draft("other@example.org"),
                Decision::Allow,
                true,
            ),
            (
                "slack",
                Operation::propose(
                    &json!({"app":"slack","binding":"bound","team":"T1","member":"U1","send":true}),
                    operation::Action::SlackSend {
                        channel: None,
                        channel_name: "partner-x".into(),
                        external: false,
                        text: "What is new?".into(),
                        thread_ts: None,
                    },
                )
                .unwrap(),
                Operation::propose(
                    &json!({"app":"slack","binding":"bound","team":"T1","member":"U2","send":true}),
                    operation::Action::SlackSend {
                        channel: None,
                        channel_name: "partner-x".into(),
                        external: false,
                        text: "What is new?".into(),
                        thread_ts: None,
                    },
                )
                .unwrap(),
                Decision::Send,
                false,
            ),
        ] {
            let proposal = Proposal {
                call,
                operation: &operation,
                ..p
            };
            let request = store
                .propose_account_call(proposal, "worker")
                .await?
                .unwrap();
            let mut connector = CountingConnector {
                current: Some(operation.clone()),
                calls: Default::default(),
                lose_reply,
            };
            assert_eq!(
                store
                    .dispatch(&request, proposal, "worker", &connector, "test permit")
                    .await?,
                Dispatch::NotClaimed
            );
            let row = store
                .account_calls_for_viewer("room", "alice")
                .await?
                .into_iter()
                .find(|r| r.approval_id == request)
                .unwrap();
            let hash = row.payload_hash.unwrap();
            assert_eq!(
                store
                    .decide_account_call("room", &request, "alice", &hash, decision)
                    .await?,
                Outcome::Accepted
            );
            for current in [None, Some(changed)] {
                connector.current = current;
                assert_eq!(
                    store
                        .dispatch(&request, proposal, "worker", &connector, "test permit")
                        .await?,
                    Dispatch::Denied
                );
            }
            assert_eq!(*connector.calls.get_mut(), 0);
            connector.current = Some(operation.clone());
            let run = || store.dispatch(&request, proposal, "worker", &connector, "test permit");
            let (first, second) = tokio::join!(run(), run());
            let results = [first?, second?];
            assert!(results.contains(&Dispatch::NotClaimed));
            let expected = if lose_reply {
                Dispatch::Uncertain
            } else {
                Dispatch::Complete(json!("ok"))
            };
            assert!(results.contains(&expected));
            let restarted = AccountCalls { pool: pool.clone() };
            assert_eq!(
                restarted
                    .dispatch(&request, proposal, "worker", &connector, "test permit")
                    .await?,
                Dispatch::NotClaimed
            );
            assert_eq!(*connector.calls.get_mut(), 1);
        }
        let (offline, receiver) = mpsc::unbounded_channel();
        drop(receiver);
        let mut unavailable = CountingConnector {
            current: None,
            calls: Default::default(),
            lose_reply: false,
        };
        let unpublished = Proposal {
            call: "unpublished",
            ..p
        };
        assert_eq!(
            store
                .request(
                    unpublished,
                    "worker",
                    &offline,
                    &unavailable,
                    Review::channel().1
                )
                .await?,
            Dispatch::Denied
        );
        let before = store.account_calls_for_viewer("room", "alice").await?.len();
        unavailable.current = Some(op.clone());
        assert_eq!(
            store
                .request(
                    unpublished,
                    "worker",
                    &offline,
                    &unavailable,
                    Review::channel().1
                )
                .await?,
            Dispatch::NotClaimed
        );
        let after = store.account_calls_for_viewer("room", "alice").await?;
        assert_eq!(after.len(), before + 1);
        assert!(
            after
                .iter()
                .any(|r| r.status == "cancelled" && r.request.is_none())
        );
        assert_eq!(*unavailable.calls.get_mut(), 0);
        let mut timeout_id = None;
        for (call, decision) in [
            ("resume", Some(Decision::Allow)),
            ("skip", Some(Decision::Decline)),
            ("timeout", None),
        ] {
            let mut proposal = Proposal { call, ..p };
            let (commands, mut worker) = mpsc::unbounded_channel();
            let mut connector = CountingConnector {
                current: Some(op.clone()),
                calls: Default::default(),
                lose_reply: false,
            };
            let permit = decision == Some(Decision::Allow);
            let (notify, waiting) = Review::channel();
            if decision.is_none() {
                proposal.expires_at = OffsetDateTime::now_utc() + Duration::seconds(1);
                timeout_id = Some(waiting.id.clone());
            }
            let review = async {
                let mut notify = Some(notify);
                for initial in [true, false] {
                    let Some(Command::AppendEvent {
                        session_id,
                        request_id,
                        event_type,
                        payload,
                        reply,
                    }) = worker.recv().await
                    else {
                        panic!("expected approval invalidation")
                    };
                    assert_eq!(session_id, "worker");
                    assert_eq!(request_id, "exec");
                    assert_eq!(event_type, EVENT);
                    assert_eq!(payload, json!({"pending": initial}));
                    reply.send(Ok(true)).unwrap();
                    if initial && let Some(choice) = decision {
                        let rows = store
                            .account_calls_for_viewer("room", "alice")
                            .await
                            .unwrap();
                        let active = rows.iter().find(|r| r.status == "pending").unwrap();
                        assert_eq!(
                            store
                                .decide_account_call(
                                    "room",
                                    &active.approval_id,
                                    "alice",
                                    active.payload_hash.as_deref().unwrap(),
                                    choice
                                )
                                .await
                                .unwrap(),
                            Outcome::Accepted
                        );
                        assert!(
                            notify
                                .take()
                                .unwrap()
                                .send(Resolution::Decided(
                                    permit.then(|| "test permit".to_string())
                                ))
                                .is_ok()
                        );
                    }
                }
            };
            let (outcome, ()) = tokio::join!(
                store.request(proposal, "worker", &commands, &connector, waiting),
                review
            );
            assert_eq!(
                outcome?,
                if permit {
                    Dispatch::Complete(json!("ok"))
                } else {
                    Dispatch::NotClaimed
                }
            );
            assert_eq!(*connector.calls.get_mut(), usize::from(permit));
        }
        for call in ["decline", "expire", "expire_after_allow", "cancel"] {
            let proposal = Proposal { call, ..p };
            let request = store
                .propose_account_call(proposal, "worker")
                .await?
                .unwrap();
            let row = store
                .account_calls_for_viewer("room", "alice")
                .await?
                .into_iter()
                .find(|r| r.approval_id == request)
                .unwrap();
            assert_eq!(row.execution_id, "exec");
            assert_eq!(row.owner_principal, "alice");
            assert!(row.expires_at > OffsetDateTime::now_utc());
            let binding = row.payload_hash.unwrap();
            if call == "expire_after_allow" {
                assert_eq!(
                    store
                        .decide_account_call("room", &request, "alice", &binding, Decision::Allow)
                        .await?,
                    Outcome::Accepted
                );
            }
            if call.starts_with("expire") {
                sqlx::query("update nanocode.account_call_approvals set expires_at=now() where approval_id=$1").bind(&request).execute(&admin_pool).await?;
            } else if call == "cancel" {
                sqlx::query("update nanocode.log_turns set cancel_requested=1")
                    .execute(&pool)
                    .await?;
            }
            if call.starts_with("expire") {
                let visible = store.account_calls_for_viewer("room", "alice").await?;
                assert!(visible.iter().any(|r| r.approval_id == request
                    && r.status == "expired"
                    && r.request.is_none()));
            }
            let outcome = store
                .decide_account_call("room", &request, "alice", &binding, Decision::Decline)
                .await?;
            assert_eq!(
                outcome,
                if call == "decline" {
                    Outcome::Accepted
                } else {
                    Outcome::Conflict
                }
            );
            assert!(
                store
                    .claim_account_call(&request, proposal, "worker")
                    .await?
                    .is_none()
            );
        }
        sqlx::query("update nanocode.log_turns set cancel_requested=0")
            .execute(&pool)
            .await?;
        let choice = |channel: &str| {
            let grant =
                json!({"app":"slack","binding":"b","team":"T1","member":"U1","history":true});
            let read = operation::Action::SlackHistory {
                channel_name: channel.into(),
                question: "What is new?".into(),
                hours: 24,
                before: None,
            };
            let read = Operation::propose(&grant, read).unwrap();
            read.private_choice("2030-01-01T00:00:00Z").unwrap()
        };
        let (first, other) = (choice("partner-x"), choice("partner-y"));
        let read = Proposal {
            operation: &first,
            ..p
        };
        let approvals = store.account_calls_for_viewer("room", "alice").await?.len();
        // Never for another person, another worker or a stopped turn.
        for (proposal, scope) in [
            (
                Proposal {
                    owner: "bob",
                    ..read
                },
                "worker",
            ),
            (read, "other"),
        ] {
            assert!(!store.save_choice(proposal, scope).await?);
        }
        sqlx::query("update nanocode.log_turns set cancel_requested=1")
            .execute(&pool)
            .await?;
        assert!(!store.save_choice(read, "worker").await?);
        sqlx::query("update nanocode.log_turns set cancel_requested=0")
            .execute(&pool)
            .await?;
        // One per turn, for the first channel.
        assert!(store.save_choice(read, "worker").await?);
        let again = Proposal {
            operation: &other,
            ..p
        };
        assert!(!store.save_choice(again, "worker").await?);
        let saved = store.choices_for_viewer("room", "alice").await?;
        let choice_id = saved[0]["choice_id"].as_str().unwrap();
        assert!(choice_id.starts_with(centaur_codemode_protocol::ACCOUNT_CHOICE_PREFIX));
        assert_eq!(
            json!(saved),
            json!([{"choice_id":choice_id,"execution_id":"exec","owner_principal":"alice",
                "service":"slack","channel_name":"partner-x","hours":24,
                "question":"What is new?","created_at":"2030-01-01T00:00:00Z"}])
        );
        for (room, viewer) in [("room", "bob"), ("elsewhere", "alice")] {
            assert!(store.choices_for_viewer(room, viewer).await?.is_empty());
        }
        // It is no approval: nobody sees it among them, and it cannot run.
        let listed = store.account_calls_for_viewer("room", "alice").await?;
        assert_eq!(listed.len(), approvals);
        let hash: String = sqlx::query_scalar(
            "select encode(sha256(convert_to(approval_id || operation::text,'UTF8')),'hex')
             from nanocode.account_call_approvals where approval_id=$1",
        )
        .bind(choice_id)
        .fetch_one(&pool)
        .await?;
        for decision in [Decision::Allow, Decision::Send] {
            assert_eq!(
                store
                    .decide_account_call("room", choice_id, "alice", &hash, decision)
                    .await?,
                Outcome::Conflict
            );
        }
        let claimed = Proposal {
            call: "choice",
            ..read
        };
        assert!(
            store
                .claim_account_call(choice_id, claimed, "worker")
                .await?
                .is_none()
        );
        let second = store
            .propose_account_call(Proposal { call: "two", ..p }, "worker")
            .await?
            .unwrap();
        sqlx::query("update nanocode.log_turns set status='cancelled'")
            .execute(&pool)
            .await?;
        assert_eq!(store.choices_for_viewer("room", "alice").await?, saved);
        let rows = store.account_calls_for_viewer("room", "alice").await?;
        assert!(
            rows.iter()
                .all(|r| r.request.is_none() && r.required_decision.is_none())
        );
        let timeout_id = timeout_id.unwrap();
        assert!(
            rows.iter()
                .any(|r| r.approval_id == timeout_id && r.status == "expired")
        );
        assert!(
            rows.iter()
                .any(|r| r.approval_id == second && r.status == "cancelled")
        );
        sqlx::query(
            "update nanocode.log_turns set status='running',
            metadata=jsonb_set(metadata::jsonb, '{account_approver,expires_at}', '0')::text",
        )
        .execute(&admin_pool)
        .await?;
        assert!(
            store
                .propose_account_call(
                    Proposal {
                        call: "expired-session",
                        ..p
                    },
                    "worker"
                )
                .await?
                .is_none()
        );
        Ok(())
    }
}

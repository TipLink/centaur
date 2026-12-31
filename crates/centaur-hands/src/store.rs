use async_trait::async_trait;
use sqlx::PgPool;
use thiserror::Error;

use crate::model::{HandBox, LeaseClaim};

pub type HandsResult<T> = Result<T, HandsError>;

#[derive(Debug, Error)]
pub enum HandsError {
    #[error(transparent)]
    Store(#[from] sqlx::Error),
    #[error("hand backend failed: {0}")]
    Backend(String),
    #[error("hand lease not found")]
    NotFound,
    #[error("the hand pool is at capacity")]
    Capacity,
    #[error("no hand became ready: {0}")]
    NotReady(String),
    /// Another checkout won the per-thread unique claim. The caller must wait
    /// for that hand rather than touching it.
    #[error("another checkout is claiming a hand for this thread")]
    ThreadBusy,
}

/// The durable pool and lease state. Every state change is one conditional
/// update that returns the row only to the caller that made it, so only that
/// caller touches the hand's resources. Kept behind a trait so pool decisions
/// are testable without Postgres.
#[async_trait]
pub trait HandStore: Send + Sync {
    /// Every row. The table holds at most the pool's cap of hands, so the
    /// pool filters in memory.
    async fn list_all(&self) -> HandsResult<Vec<HandBox>>;
    /// The thread's `binding` or `leased` row; at most one by construction.
    async fn find_thread_live(&self, thread_key: &str) -> HandsResult<Option<HandBox>>;
    /// Insert the authoritative row before any proxy, Secret, or pod exists.
    async fn insert_creating(&self, id: &str, repo_cache: bool) -> HandsResult<HandBox>;
    /// `creating -> warming` once the proxy and pod exist, recording the proxy.
    async fn mark_warming(&self, id: &str, proxy_id: &str) -> HandsResult<Option<HandBox>>;
    /// `warming -> ready` with the pod's IP.
    async fn mark_ready(&self, id: &str, pod_ip: &str) -> HandsResult<Option<HandBox>>;
    /// `ready -> binding` for the oldest ready hand.
    async fn claim_ready(&self, claim: &LeaseClaim) -> HandsResult<Option<HandBox>>;
    /// `binding -> leased`, only for the winning `lease_id`.
    async fn mark_leased(
        &self,
        id: &str,
        lease_id: &str,
        lease_duration: std::time::Duration,
    ) -> HandsResult<Option<HandBox>>;
    /// Push the owner's live lease to `now + lease_duration`. Only a lease
    /// still `leased` to this thread and principal, and not yet expired, is
    /// extended: an expired lease is never revived.
    async fn extend_lease(
        &self,
        lease_id: &str,
        thread_key: &str,
        principal: &str,
        lease_duration: std::time::Duration,
    ) -> HandsResult<Option<HandBox>>;
    /// `leased -> deleting` for exactly this lease, only when it is expired.
    /// The database's clock decides expiry, the same clock `mark_leased` and
    /// `extend_lease` use, so the two can never disagree about a lease.
    async fn expire_lease(&self, id: &str, lease_id: &str) -> HandsResult<Option<HandBox>>;
    /// `expected_state -> deleting`, for exactly this lease when one is given.
    async fn retire(
        &self,
        id: &str,
        expected_state: &str,
        lease_id: Option<&str>,
    ) -> HandsResult<Option<HandBox>>;
    /// Delete the row only after its resources are gone.
    async fn delete_deleting(&self, id: &str) -> HandsResult<bool>;
    /// `binding` or `leased` hands for workflow-owned threads whose owning
    /// Absurd workflow task has reached a terminal state (`completed`,
    /// `failed`, or `cancelled`).
    async fn list_dead_workflow_hands(&self) -> HandsResult<Vec<HandBox>> {
        Ok(Vec::new())
    }
}

/// Postgres-backed pool and lease state. api-rs applies the `hand_boxes`
/// migration through the session database migrator.
#[derive(Clone, Debug)]
pub struct PgHandStore {
    pool: PgPool,
}

impl PgHandStore {
    #[must_use]
    pub fn new(pool: PgPool) -> Self {
        Self { pool }
    }
}

fn is_unique_violation(error: &sqlx::Error) -> bool {
    matches!(
        error,
        sqlx::Error::Database(database) if database.code().as_deref() == Some("23505")
    )
}

#[async_trait]
impl HandStore for PgHandStore {
    async fn list_all(&self) -> HandsResult<Vec<HandBox>> {
        Ok(
            sqlx::query_as::<_, HandBox>("select * from hand_boxes order by created_at")
                .fetch_all(&self.pool)
                .await?,
        )
    }

    async fn find_thread_live(&self, thread_key: &str) -> HandsResult<Option<HandBox>> {
        Ok(sqlx::query_as::<_, HandBox>(
            "select * from hand_boxes where thread_key = $1 and state in ('binding', 'leased')",
        )
        .bind(thread_key)
        .fetch_optional(&self.pool)
        .await?)
    }

    async fn insert_creating(&self, id: &str, repo_cache: bool) -> HandsResult<HandBox> {
        Ok(sqlx::query_as::<_, HandBox>(
            "insert into hand_boxes (id, state, repo_cache) values ($1, 'creating', $2) returning *",
        )
        .bind(id)
        .bind(repo_cache)
        .fetch_one(&self.pool)
        .await?)
    }

    async fn mark_warming(&self, id: &str, proxy_id: &str) -> HandsResult<Option<HandBox>> {
        Ok(sqlx::query_as::<_, HandBox>(
            r#"
            update hand_boxes
            set state = 'warming', iron_proxy_id = $2, updated_at = now()
            where id = $1 and state = 'creating'
            returning *
            "#,
        )
        .bind(id)
        .bind(proxy_id)
        .fetch_optional(&self.pool)
        .await?)
    }

    async fn mark_ready(&self, id: &str, pod_ip: &str) -> HandsResult<Option<HandBox>> {
        Ok(sqlx::query_as::<_, HandBox>(
            r#"
            update hand_boxes
            set state = 'ready', pod_ip = $2, updated_at = now()
            where id = $1 and state = 'warming'
            returning *
            "#,
        )
        .bind(id)
        .bind(pod_ip)
        .fetch_optional(&self.pool)
        .await?)
    }

    async fn claim_ready(&self, claim: &LeaseClaim) -> HandsResult<Option<HandBox>> {
        sqlx::query_as::<_, HandBox>(
            r#"
            update hand_boxes
            set state = 'binding',
                lease_id = $1,
                thread_key = $2,
                principal = $3,
                updated_at = now()
            where id = (
                select id from hand_boxes
                where state = 'ready'
                  and repo_cache = $4
                order by created_at
                for update skip locked
                limit 1
            )
            returning *
            "#,
        )
        .bind(&claim.lease_id)
        .bind(&claim.thread_key)
        .bind(&claim.principal)
        .bind(claim.repo_cache)
        .fetch_optional(&self.pool)
        .await
        .map_err(|error| {
            if is_unique_violation(&error) {
                HandsError::ThreadBusy
            } else {
                error.into()
            }
        })
    }

    async fn mark_leased(
        &self,
        id: &str,
        lease_id: &str,
        lease_duration: std::time::Duration,
    ) -> HandsResult<Option<HandBox>> {
        Ok(sqlx::query_as::<_, HandBox>(
            r#"
            update hand_boxes
            set state = 'leased',
                lease_expires_at = now() + $3,
                updated_at = now()
            where id = $1 and state = 'binding' and lease_id = $2
            returning *
            "#,
        )
        .bind(id)
        .bind(lease_id)
        .bind(lease_duration)
        .fetch_optional(&self.pool)
        .await?)
    }

    async fn extend_lease(
        &self,
        lease_id: &str,
        thread_key: &str,
        principal: &str,
        lease_duration: std::time::Duration,
    ) -> HandsResult<Option<HandBox>> {
        Ok(sqlx::query_as::<_, HandBox>(
            r#"
            update hand_boxes
            set lease_expires_at = now() + $4,
                updated_at = now()
            where lease_id = $1
              and thread_key = $2
              and principal = $3
              and state = 'leased'
              and lease_expires_at > now()
            returning *
            "#,
        )
        .bind(lease_id)
        .bind(thread_key)
        .bind(principal)
        .bind(lease_duration)
        .fetch_optional(&self.pool)
        .await?)
    }

    async fn expire_lease(&self, id: &str, lease_id: &str) -> HandsResult<Option<HandBox>> {
        Ok(sqlx::query_as::<_, HandBox>(
            r#"
            update hand_boxes
            set state = 'deleting', updated_at = now()
            where id = $1 and lease_id = $2 and state = 'leased' and lease_expires_at <= now()
            returning *
            "#,
        )
        .bind(id)
        .bind(lease_id)
        .fetch_optional(&self.pool)
        .await?)
    }

    async fn retire(
        &self,
        id: &str,
        expected_state: &str,
        lease_id: Option<&str>,
    ) -> HandsResult<Option<HandBox>> {
        Ok(sqlx::query_as::<_, HandBox>(
            r#"
            update hand_boxes
            set state = 'deleting', updated_at = now()
            where id = $1 and state = $2 and ($3::text is null or lease_id = $3)
            returning *
            "#,
        )
        .bind(id)
        .bind(expected_state)
        .bind(lease_id)
        .fetch_optional(&self.pool)
        .await?)
    }

    async fn delete_deleting(&self, id: &str) -> HandsResult<bool> {
        let result = sqlx::query("delete from hand_boxes where id = $1 and state = 'deleting'")
            .bind(id)
            .execute(&self.pool)
            .await?;
        Ok(result.rows_affected() > 0)
    }

    async fn list_dead_workflow_hands(&self) -> HandsResult<Vec<HandBox>> {
        let tasks_present: bool =
            sqlx::query_scalar("select to_regclass('absurd.t_centaur_workflows') is not null")
                .fetch_one(&self.pool)
                .await?;
        if !tasks_present {
            return Ok(Vec::new());
        }
        Ok(sqlx::query_as::<_, HandBox>(
            r#"
            select h.*
            from hand_boxes h
            join sessions s on s.thread_key = h.thread_key
            where h.state in ('binding', 'leased')
              and s.metadata->>'workflow_owned_thread' = 'true'
              and coalesce(s.metadata->>'workflow_task_id', '') <> ''
              and exists (
                  select 1
                  from absurd.t_centaur_workflows t
                  where t.task_id::text = s.metadata->>'workflow_task_id'
                    and t.state in ('completed', 'failed', 'cancelled')
              )
            order by h.created_at
            "#,
        )
        .fetch_all(&self.pool)
        .await?)
    }
}

#[cfg(test)]
mod tests {
    use std::time::Duration;

    use centaur_session_sqlx::{PgSessionStore, TextSearchBackend};
    use sqlx::postgres::PgPoolOptions;
    use time::OffsetDateTime;

    use super::*;
    use crate::model::new_lease_id;

    /// Migrations take an advisory lock; concurrent tests running them on one
    /// database deadlock, so run them once per process.
    static MIGRATED: tokio::sync::OnceCell<()> = tokio::sync::OnceCell::const_new();

    /// Store tests claim from one shared table, so they run one at a time on
    /// an emptied table. Use a dedicated test database.
    static EXCLUSIVE: tokio::sync::Mutex<()> = tokio::sync::Mutex::const_new(());

    async fn test_store() -> Option<(PgHandStore, tokio::sync::MutexGuard<'static, ()>)> {
        let url = std::env::var("HANDS_TEST_DATABASE_URL")
            .or_else(|_| std::env::var("SESSION_RUNTIME_TEST_DATABASE_URL"))
            .or_else(|_| std::env::var("SESSION_SQLX_TEST_DATABASE_URL"))
            .ok()?;
        let session = PgSessionStore::new(
            PgPoolOptions::new()
                .connect(&url)
                .await
                .expect("connect hand test database"),
        );
        MIGRATED
            .get_or_init(|| async {
                session
                    .run_migrations(TextSearchBackend::Postgres)
                    .await
                    .expect("run session migrations");
            })
            .await;
        let guard = EXCLUSIVE.lock().await;
        sqlx::query("delete from hand_boxes")
            .execute(session.pool())
            .await
            .expect("empty hand_boxes");
        Some((PgHandStore::new(session.pool().clone()), guard))
    }

    fn claim(thread: &str) -> LeaseClaim {
        claim_with_repo_cache(thread, false)
    }

    fn claim_with_repo_cache(thread: &str, repo_cache: bool) -> LeaseClaim {
        LeaseClaim {
            lease_id: new_lease_id(),
            thread_key: thread.to_owned(),
            principal: "prn_hand_test".to_owned(),
            repo_cache,
        }
    }

    async fn ready_hand(store: &PgHandStore, id: &str) -> HandBox {
        ready_hand_with_repo_cache(store, id, false).await
    }

    async fn ready_hand_with_repo_cache(
        store: &PgHandStore,
        id: &str,
        repo_cache: bool,
    ) -> HandBox {
        store
            .insert_creating(id, repo_cache)
            .await
            .expect("insert creating");
        store
            .mark_warming(id, &format!("prx_{id}"))
            .await
            .expect("mark warming")
            .expect("creating row");
        store
            .mark_ready(id, "10.0.0.9")
            .await
            .expect("mark ready")
            .expect("warming row")
    }

    async fn leased_hand(store: &PgHandStore, id: &str, thread: &str) -> LeaseClaim {
        ready_hand(store, id).await;
        let claim = claim(thread);
        store
            .claim_ready(&claim)
            .await
            .expect("claim")
            .expect("ready row");
        store
            .mark_leased(id, &claim.lease_id, Duration::from_secs(60))
            .await
            .expect("mark leased")
            .expect("binding row");
        claim
    }

    #[tokio::test]
    async fn the_lifecycle_moves_one_state_at_a_time() {
        let Some((store, _exclusive)) = test_store().await else {
            eprintln!("skipping: set HANDS_TEST_DATABASE_URL to a Postgres URL");
            return;
        };
        let claim = claim("test:hands:lifecycle");
        store
            .insert_creating("hnd_life", false)
            .await
            .expect("insert");
        assert!(
            store
                .mark_ready("hnd_life", "10.0.0.1")
                .await
                .unwrap()
                .is_none(),
            "creating cannot skip warming"
        );
        let warming = store
            .mark_warming("hnd_life", "prx_life")
            .await
            .unwrap()
            .expect("creating row");
        assert_eq!(warming.iron_proxy_id.as_deref(), Some("prx_life"));
        assert!(
            store.claim_ready(&claim).await.unwrap().is_none(),
            "a warming hand is not claimable"
        );
        store
            .mark_ready("hnd_life", "10.0.0.1")
            .await
            .unwrap()
            .expect("warming row");
        assert!(
            store
                .mark_ready("hnd_life", "10.0.0.2")
                .await
                .unwrap()
                .is_none(),
            "mark_ready is warming-only"
        );
        let binding = store.claim_ready(&claim).await.unwrap().expect("ready row");
        assert_eq!(binding.state, "binding");
        assert_eq!(binding.principal.as_deref(), Some("prn_hand_test"));
        assert!(
            store
                .mark_leased("hnd_life", "hls_wrong", Duration::from_secs(60))
                .await
                .unwrap()
                .is_none()
        );
        let leased = store
            .mark_leased("hnd_life", &claim.lease_id, Duration::from_secs(60))
            .await
            .unwrap()
            .expect("binding row");
        let ttl = leased.lease_expires_at.unwrap() - leased.updated_at;
        assert!(ttl >= time::Duration::seconds(59) && ttl <= time::Duration::seconds(61));
        assert!(
            !store.delete_deleting("hnd_life").await.unwrap(),
            "only a deleting row is deleted"
        );
        assert!(
            store
                .retire("hnd_life", "leased", Some("hls_wrong"))
                .await
                .unwrap()
                .is_none()
        );
        let deleting = store
            .retire("hnd_life", "leased", Some(&claim.lease_id))
            .await
            .unwrap()
            .expect("leased row");
        assert_eq!(deleting.state, "deleting");
        assert!(
            store
                .retire("hnd_life", "leased", Some(&claim.lease_id))
                .await
                .unwrap()
                .is_none(),
            "a second retire loses"
        );
        assert!(store.delete_deleting("hnd_life").await.unwrap());
        assert!(store.list_all().await.unwrap().is_empty());
    }

    #[tokio::test]
    async fn one_thread_has_at_most_one_binding_or_leased_hand() {
        let Some((store, _exclusive)) = test_store().await else {
            eprintln!("skipping: set HANDS_TEST_DATABASE_URL to a Postgres URL");
            return;
        };
        for id in ["hnd_one", "hnd_two", "hnd_three"] {
            ready_hand(&store, id).await;
        }
        let thread = "test:hands:unique";
        let first = claim(thread);
        let winner = store.claim_ready(&first).await.unwrap().expect("a hand");
        assert!(matches!(
            store.claim_ready(&claim(thread)).await,
            Err(HandsError::ThreadBusy)
        ));
        store
            .mark_leased(&winner.id, &first.lease_id, Duration::from_secs(60))
            .await
            .unwrap()
            .expect("binding row");
        assert!(matches!(
            store.claim_ready(&claim(thread)).await,
            Err(HandsError::ThreadBusy)
        ));
        assert_eq!(
            store.find_thread_live(thread).await.unwrap().unwrap().id,
            winner.id
        );
        assert!(
            store
                .claim_ready(&claim("test:hands:other"))
                .await
                .unwrap()
                .is_some(),
            "another thread is not blocked"
        );
        store
            .retire(&winner.id, "leased", Some(&first.lease_id))
            .await
            .unwrap()
            .expect("leased row");
        store.delete_deleting(&winner.id).await.unwrap();
        assert!(
            store.claim_ready(&claim(thread)).await.unwrap().is_some(),
            "a deleted hand frees the thread"
        );
    }

    #[tokio::test]
    async fn only_the_owner_extends_and_only_an_expired_lease_expires() {
        let Some((store, _exclusive)) = test_store().await else {
            eprintln!("skipping: set HANDS_TEST_DATABASE_URL to a Postgres URL");
            return;
        };
        let thread = "test:hands:expiry";
        let claim = leased_hand(&store, "hnd_expiry", thread).await;
        let extend = |lease: &str, thread: &str, principal: &str| {
            let store = store.clone();
            let (lease, thread, principal) =
                (lease.to_owned(), thread.to_owned(), principal.to_owned());
            async move {
                store
                    .extend_lease(&lease, &thread, &principal, Duration::from_secs(600))
                    .await
                    .unwrap()
            }
        };
        assert!(extend("hls_wrong", thread, "prn_hand_test").await.is_none());
        assert!(
            extend(&claim.lease_id, "other", "prn_hand_test")
                .await
                .is_none()
        );
        assert!(extend(&claim.lease_id, thread, "prn_other").await.is_none());
        let extended = extend(&claim.lease_id, thread, "prn_hand_test")
            .await
            .expect("the owner extends");
        assert!(
            extended.lease_expires_at.unwrap()
                > OffsetDateTime::now_utc() + time::Duration::seconds(500)
        );
        assert!(
            store
                .expire_lease("hnd_expiry", &claim.lease_id)
                .await
                .unwrap()
                .is_none(),
            "a live lease does not expire"
        );
        sqlx::query("update hand_boxes set lease_expires_at = now() - interval '1 second'")
            .execute(&store.pool)
            .await
            .unwrap();
        assert!(
            extend(&claim.lease_id, thread, "prn_hand_test")
                .await
                .is_none(),
            "an expired lease is never revived"
        );
        assert!(
            store
                .expire_lease("hnd_expiry", "hls_wrong")
                .await
                .unwrap()
                .is_none()
        );
        let expired = store
            .expire_lease("hnd_expiry", &claim.lease_id)
            .await
            .unwrap()
            .expect("expired row");
        assert_eq!(expired.state, "deleting");
        store.delete_deleting("hnd_expiry").await.unwrap();
    }

    #[tokio::test]
    async fn claim_ready_isolates_repo_cache_hands() {
        let Some((store, _exclusive)) = test_store().await else {
            eprintln!("skipping: set HANDS_TEST_DATABASE_URL to a Postgres URL");
            return;
        };
        ready_hand_with_repo_cache(&store, "hnd_cached", true).await;
        assert!(
            store
                .claim_ready(&claim_with_repo_cache("test:hands:public", false))
                .await
                .unwrap()
                .is_none(),
            "a cache-less claim must never claim a repo-cache hand"
        );
        let claimed = store
            .claim_ready(&claim_with_repo_cache("test:hands:all", true))
            .await
            .unwrap()
            .expect("repo-cache claim claims repo-cache hand");
        assert_eq!(claimed.id, "hnd_cached");
        assert!(claimed.repo_cache);
    }

    #[tokio::test]
    async fn list_dead_workflow_hands_uses_absurd_terminal_states_and_skips_chats() {
        let Some((store, _exclusive)) = test_store().await else {
            eprintln!("skipping: set HANDS_TEST_DATABASE_URL to a Postgres URL");
            return;
        };
        sqlx::query("delete from absurd.r_centaur_workflows")
            .execute(&store.pool)
            .await
            .unwrap();
        sqlx::query("delete from absurd.t_centaur_workflows")
            .execute(&store.pool)
            .await
            .unwrap();
        let insert_session = |thread_key: &'static str, metadata: serde_json::Value| {
            let pool = store.pool.clone();
            async move {
                sqlx::query(
                    "insert into sessions (thread_key, harness_type, status, metadata)
                     values ($1, 'nanocode', 'idle', $2)
                     on conflict (thread_key) do update set metadata = excluded.metadata",
                )
                .bind(thread_key)
                .bind(metadata)
                .execute(&pool)
                .await
                .unwrap();
            }
        };
        let spawn_and_claim = |max_attempts: i32| {
            let pool = store.pool.clone();
            async move {
                let (task_id, run_id): (String, String) = sqlx::query_as(
                    "select task_id::text, run_id::text from absurd.spawn_task(
                        'centaur_workflows',
                        'centaur_workflow',
                        '{\"workflow_name\":\"test\"}'::jsonb,
                        jsonb_build_object('max_attempts', $1)
                    )",
                )
                .bind(max_attempts)
                .fetch_one(&pool)
                .await
                .unwrap();
                let claimed: Vec<(String,)> = sqlx::query_as(
                    "select run_id::text from absurd.claim_task('centaur_workflows', 'test-worker', 300, 1)",
                )
                .fetch_all(&pool)
                .await
                .unwrap();
                assert_eq!(claimed, vec![(run_id.clone(),)]);
                (task_id, run_id)
            }
        };
        let task_state = |task_id: String| {
            let pool = store.pool.clone();
            async move {
                let (state,): (String,) = sqlx::query_as(
                    "select state from absurd.t_centaur_workflows where task_id = $1::uuid",
                )
                .bind(task_id)
                .fetch_one(&pool)
                .await
                .unwrap();
                state
            }
        };

        // Spawn and claim all tasks first so later claims cannot pick up a
        // retry queued by an earlier `fail_run`.
        let (t_done, r_done) = spawn_and_claim(2).await;
        let (t_cancel, _r_cancel) = spawn_and_claim(2).await;
        let (t_fail_final, r_fail_final) = spawn_and_claim(1).await;
        let (t_bind_final, r_bind_final) = spawn_and_claim(1).await;
        let (t_retry, r_retry) = spawn_and_claim(2).await;
        let (t_expired_claim, r_expired_claim) = spawn_and_claim(2).await;
        let (t_live, _r_live) = spawn_and_claim(2).await;

        // 1. Completed task -> hand must be released.
        sqlx::query("select absurd.complete_run('centaur_workflows', $1::uuid, '{}'::jsonb)")
            .bind(&r_done)
            .execute(&store.pool)
            .await
            .unwrap();
        assert_eq!(task_state(t_done.clone()).await, "completed");

        // 2. Cancelled task -> hand must be released.
        sqlx::query("select absurd.cancel_task('centaur_workflows', $1::uuid)")
            .bind(&t_cancel)
            .execute(&store.pool)
            .await
            .unwrap();
        assert_eq!(task_state(t_cancel.clone()).await, "cancelled");

        // 3. Last attempt failed -> hand must be released (both leased and binding).
        sqlx::query("select absurd.fail_run('centaur_workflows', $1::uuid, '{\"error\":\"boom\"}'::jsonb, null)")
            .bind(&r_fail_final)
            .execute(&store.pool)
            .await
            .unwrap();
        assert_eq!(task_state(t_fail_final.clone()).await, "failed");
        sqlx::query("select absurd.fail_run('centaur_workflows', $1::uuid, '{\"error\":\"boom\"}'::jsonb, null)")
            .bind(&r_bind_final)
            .execute(&store.pool)
            .await
            .unwrap();
        assert_eq!(task_state(t_bind_final.clone()).await, "failed");

        // 4. Failed attempt with retries left (task returns to pending) -> hand MUST stay.
        sqlx::query("select absurd.fail_run('centaur_workflows', $1::uuid, '{\"error\":\"retryable\"}'::jsonb, null)")
            .bind(&r_retry)
            .execute(&store.pool)
            .await
            .unwrap();
        assert_eq!(task_state(t_retry.clone()).await, "pending");

        // 5. Expired claim after api-rs restart (waiting for worker slot) -> hand MUST stay.
        sqlx::query(
            "update absurd.r_centaur_workflows
             set claim_expires_at = now() - interval '10 seconds'
             where run_id = $1::uuid",
        )
        .bind(&r_expired_claim)
        .execute(&store.pool)
        .await
        .unwrap();
        assert_eq!(task_state(t_expired_claim.clone()).await, "running");

        // 6. Live running task -> hand MUST stay.
        assert_eq!(task_state(t_live.clone()).await, "running");

        for (thread, task_id, owned) in [
            ("test:wf:done", Some(t_done.as_str()), true),
            ("test:wf:cancel", Some(t_cancel.as_str()), true),
            ("test:wf:fail_final", Some(t_fail_final.as_str()), true),
            ("test:wf:bind_final", Some(t_bind_final.as_str()), true),
            ("test:wf:retry", Some(t_retry.as_str()), true),
            (
                "test:wf:expired_claim",
                Some(t_expired_claim.as_str()),
                true,
            ),
            ("test:wf:live", Some(t_live.as_str()), true),
            ("test:wf:non_owned", Some(t_done.as_str()), false),
            ("test:chat:analyst", None, false),
        ] {
            let meta = match task_id {
                Some(id) => serde_json::json!({
                    "workflow_owned_thread": owned,
                    "workflow_task_id": id,
                }),
                None => serde_json::json!({"source": "slack"}),
            };
            insert_session(thread, meta).await;
        }

        leased_hand(&store, "hnd_done", "test:wf:done").await;
        leased_hand(&store, "hnd_cancel", "test:wf:cancel").await;
        leased_hand(&store, "hnd_fail_final", "test:wf:fail_final").await;
        ready_hand(&store, "hnd_bind_final").await;
        store
            .claim_ready(&claim("test:wf:bind_final"))
            .await
            .unwrap()
            .expect("binding hand");
        leased_hand(&store, "hnd_retry", "test:wf:retry").await;
        leased_hand(&store, "hnd_expired_claim", "test:wf:expired_claim").await;
        leased_hand(&store, "hnd_live", "test:wf:live").await;
        leased_hand(&store, "hnd_non_owned", "test:wf:non_owned").await;
        leased_hand(&store, "hnd_chat", "test:chat:analyst").await;

        let mut ids: Vec<String> = store
            .list_dead_workflow_hands()
            .await
            .unwrap()
            .into_iter()
            .map(|h| h.id)
            .collect();
        ids.sort();
        assert_eq!(
            ids,
            vec!["hnd_bind_final", "hnd_cancel", "hnd_done", "hnd_fail_final",]
        );
    }
}

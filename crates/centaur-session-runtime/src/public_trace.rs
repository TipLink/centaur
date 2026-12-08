use std::{collections::HashSet, env, sync::Arc, time::SystemTime};

use centaur_session_core::{SessionEvent, SessionExecution};
use centaur_session_sqlx::PgSessionStore;
use centaur_telemetry::public_trace::PublicTracer;
use serde_json::Value;
use sqlx::PgPool;
use tokio_util::task::TaskTracker;

use crate::SESSION_OUTPUT_LINE_EVENT;

pub(super) struct PublicTraces {
    tracer: PublicTracer,
    console: PgPool,
    pub(super) channels: HashSet<String>,
    pub(super) api_principals: HashSet<String>,
    tasks: TaskTracker,
}

#[derive(Clone, Copy, PartialEq, Debug)]
enum Destination<'a> {
    Slack {
        team: Option<&'a str>,
        channel: &'a str,
    },
    Api,
}

fn slack_id(id: &str, prefix: char) -> bool {
    id.strip_prefix(prefix).is_some_and(|s| {
        !s.is_empty()
            && s.bytes()
                .all(|b| b.is_ascii_uppercase() || b.is_ascii_digit())
    })
}

impl PublicTraces {
    pub fn new(tracer: PublicTracer, console: PgPool) -> Self {
        fn list(name: &str) -> HashSet<String> {
            env::var(name)
                .unwrap_or_default()
                .split(',')
                .map(str::trim)
                .filter(|s| !s.is_empty())
                .map(str::to_owned)
                .collect()
        }
        Self {
            tracer,
            console,
            tasks: TaskTracker::new(),
            channels: list("CENTAUR_PUBLIC_TRACE_SLACK_CHANNELS"),
            api_principals: list("CENTAUR_PUBLIC_TRACE_API_PRINCIPALS"),
        }
    }

    fn destination<'a>(&self, thread: &'a str) -> Option<Destination<'a>> {
        if let Some(key) = thread.strip_prefix("api:") {
            return (!key.is_empty() && !self.api_principals.is_empty())
                .then_some(Destination::Api);
        }
        let mut parts = thread.strip_prefix("slack:")?.split(':');
        let first = parts.next()?;
        let (team, channel) = if slack_id(first, 'T') {
            (Some(first), parts.next()?)
        } else {
            (None, first)
        };
        let (seconds, micros) = parts.next()?.split_once('.')?;
        if parts.next().is_some()
            || seconds.len() != 10
            || micros.len() != 6
            || !seconds
                .bytes()
                .chain(micros.bytes())
                .all(|b| b.is_ascii_digit())
            || !slack_id(channel, 'C')
            || !self.channels.contains(channel)
        {
            return None;
        }
        Some(Destination::Slack { team, channel })
    }

    pub async fn authorized_principal(
        &self,
        session: &centaur_session_core::Session,
    ) -> Option<String> {
        let destination = self.destination(session.thread_key.as_str())?;
        let oid = session.iron_control_principal.as_deref()?;
        let (team, channel) = match destination {
            Destination::Slack { team, channel } => (team, Some(channel)),
            Destination::Api => (None, None),
        };
        let principal =
            match centaur_console_db::public_trace_principal(&self.console, oid, channel, team)
                .await
            {
                Ok(principal) => principal?,
                Err(_) => {
                    tracing::warn!("public trace authorization unavailable");
                    return None;
                }
            };
        (destination != Destination::Api || self.api_principals.contains(&principal))
            .then_some(principal)
    }

    /// Only the pump which appended the line and won the terminal owner fence calls this.
    /// Read already-redacted rows off the Slack delivery path. No sandbox credentials or
    /// client-supplied admission flags participate in the decision.
    pub fn schedule(
        self: &Arc<Self>,
        store: &PgSessionStore,
        execution: &SessionExecution,
        sandbox: &str,
        terminal: &SessionEvent,
    ) {
        if self.destination(execution.thread_key.as_str()).is_none() {
            return;
        }
        let this = Arc::clone(self);
        let store = store.clone();
        let execution = execution.clone();
        let sandbox = sandbox.to_owned();
        let terminal = terminal.clone();
        self.tasks.spawn(async move {
            if this
                .export(&store, &execution, &sandbox, &terminal)
                .await
                .is_err()
            {
                tracing::warn!("public trace source unavailable");
            }
        });
    }

    async fn export(
        &self,
        store: &PgSessionStore,
        execution: &SessionExecution,
        sandbox: &str,
        terminal: &SessionEvent,
    ) -> Result<(), Box<dyn std::error::Error + Send + Sync>> {
        let thread = &execution.thread_key;
        let id = execution.execution_id.as_str();
        let session = store.get_session(thread).await?;
        let Some(principal) = self.authorized_principal(&session).await else {
            return Ok(());
        };
        let parse = |event: &SessionEvent| -> Option<Value> {
            if event.thread_key != *thread
                || event.execution_id.as_deref() != Some(id)
                || event.event_type != SESSION_OUTPUT_LINE_EVENT
            {
                return None;
            }
            serde_json::from_str(event.payload.as_str()?).ok()
        };
        let Some(wire) = parse(terminal) else {
            return Ok(());
        };
        let params = &wire["params"];
        if !matches!(
            wire["method"].as_str(),
            Some("turn/completed" | "turn/failed" | "error")
        ) || params["centaurCompletion"]["executionId"].as_str() != Some(id)
        {
            return Ok(());
        }
        let Some(turn) = params["turn"]["id"]
            .as_str()
            .or_else(|| params["turnId"].as_str())
            .filter(|s| !s.is_empty())
        else {
            return Ok(());
        };

        let mut trace = None;
        let mut cursor = 0;
        while cursor < terminal.event_id {
            let page = store
                .list_events_after(thread, cursor, Some(id), 64)
                .await?;
            if page.is_empty() {
                break;
            }
            for event in page {
                cursor = event.event_id;
                if cursor >= terminal.event_id {
                    break;
                }
                if event.event_type == "session.execution_started" {
                    // Only the server's durable dispatch event can authorize a turn.
                    // Replaying a session after a role change cannot opt an old turn in.
                    if event.payload["public_trace_principal"].as_str() != Some(&principal) {
                        return Ok(());
                    }
                    trace = Some(self.tracer.execution(
                        thread.as_str(),
                        id,
                        sandbox,
                        &principal,
                        session.harness_type.as_ref(),
                        SystemTime::from(execution.started_at.unwrap_or(execution.created_at)),
                    ));
                } else if let Some(trace) = trace.as_mut()
                    && let Some(line) = parse(&event)
                {
                    trace.observe(&line, turn, event.created_at.into());
                }
            }
        }
        let Some(trace) = trace else {
            return Ok(());
        };
        trace.finish(
            params,
            execution.status.as_ref(),
            terminal.created_at.into(),
        );
        // SDK batches exports. Flush on a blocking worker after the client's terminal event.
        let tracer = self.tracer.clone();
        tokio::task::spawn_blocking(move || tracer.flush()).await?;
        Ok(())
    }

    pub fn track_terminal(&self) -> tokio_util::task::task_tracker::TaskTrackerToken {
        self.tasks.token()
    }

    pub async fn shutdown(&self) {
        self.tasks.close();
        self.tasks.wait().await;
        let tracer = self.tracer.clone();
        let _ = tokio::task::spawn_blocking(move || tracer.flush()).await;
    }
}

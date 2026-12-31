//! Ends a Responses stream that stops making progress.
//!
//! Nanocode's own idle timer restarts on every byte, so a dead generation that
//! still receives keepalives hung until the provider closed it at 900 s. This
//! one restarts only on events that advance the response.

use std::{
    borrow::Cow,
    collections::HashSet,
    sync::{Arc, Mutex, PoisonError},
    time::{Duration, Instant},
};

use nanocode::codex::transport::host::{HostError, HostFuture, HostHttpBody};

/// Healthy production calls were silent for up to 103 s (30 d max; Astra high up
/// to 67 s), and Swarm runs Astra at ultra without reasoning summaries, so 360 s
/// leaves wide room for slow reasoning while still catching 900 s hung streams.
pub const LIMIT: Duration = Duration::from_secs(360);

/// Nanocode threads whose last generation stalled.
pub type Stalled = Arc<Mutex<HashSet<String>>>;

pub struct Watched {
    body: Box<dyn HostHttpBody>,
    limit: Duration,
    deadline: Instant,
    /// The unfinished SSE line.
    line: Vec<u8>,
    thread: String,
    stalled: Stalled,
    /// The thread's previous generation also stalled.
    again: bool,
}

impl Watched {
    pub fn new(
        body: Box<dyn HostHttpBody>,
        limit: Duration,
        thread: &str,
        stalled: &Stalled,
    ) -> Self {
        let again = stalled
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .remove(thread);
        Self {
            body,
            limit,
            deadline: Instant::now() + limit,
            line: Vec::new(),
            thread: thread.to_owned(),
            stalled: Arc::clone(stalled),
            again,
        }
    }

    /// Whether `chunk` completes a line that advances the response.
    fn advances(&mut self, chunk: &[u8]) -> bool {
        let mut advanced = false;
        for part in chunk.split_inclusive(|byte| *byte == b'\n') {
            self.line.extend_from_slice(part);
            if part.ends_with(b"\n") {
                advanced = advanced || is_progress(&self.line);
                self.line.clear();
            }
        }
        advanced
    }

    /// One stall retries the model call. A second in a row restarts the turn
    /// under its restart budget, because Nanocode would otherwise allow a call
    /// dozens of attempts.
    fn stall(&self) -> HostError {
        let detail = format!(
            "the Responses stream made no progress for {} s",
            self.limit.as_secs()
        );
        if self.again {
            return HostError::Interrupted { detail };
        }
        self.stalled
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .insert(self.thread.clone());
        HostError::new(detail).with_reconnectable(true)
    }
}

impl HostHttpBody for Watched {
    fn next(&mut self) -> HostFuture<'_, Result<Option<Vec<u8>>, HostError>> {
        Box::pin(async move {
            let Ok(read) = nanocode_executor::timeout_at(self.deadline, self.body.next()).await
            else {
                return Err(self.stall());
            };
            if let Ok(Some(chunk)) = &read
                && self.advances(chunk)
            {
                self.deadline = Instant::now() + self.limit;
            }
            read
        })
    }
}

/// Comments, `keepalive`, and repeated status events arrive while a response
/// is dead as well as while it is slow, so they prove nothing.
fn is_progress(line: &[u8]) -> bool {
    #[derive(serde::Deserialize)]
    struct Event<'a> {
        #[serde(rename = "type", borrow)]
        kind: Cow<'a, str>,
    }
    let Some(data) = line.strip_prefix(b"data:") else {
        return false;
    };
    serde_json::from_slice::<Event<'_>>(data).is_ok_and(|event| {
        event.kind == "error"
            || event.kind.starts_with("response.")
                && !matches!(&*event.kind, "response.in_progress" | "response.queued")
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    const LIMIT: Duration = Duration::from_millis(400);

    /// Sends each chunk after its delay, then keeps the connection open.
    struct Script(std::vec::IntoIter<(u64, &'static str)>);

    impl HostHttpBody for Script {
        fn next(&mut self) -> HostFuture<'_, Result<Option<Vec<u8>>, HostError>> {
            Box::pin(async move {
                match self.0.next() {
                    Some((delay, chunk)) => {
                        nanocode_executor::sleep(Duration::from_millis(delay)).await;
                        Ok(Some(chunk.as_bytes().to_vec()))
                    }
                    None => std::future::pending().await,
                }
            })
        }
    }

    /// Chunks read before the stream failed, how long it took, and the error.
    fn read(chunks: Vec<(u64, &'static str)>, stalled: &Stalled) -> (usize, Duration, HostError) {
        nanocode_executor::Builder::new_multi_thread()
            .enable_all()
            .build()
            .unwrap()
            .block_on(async {
                let body = Box::new(Script(chunks.into_iter()));
                let mut body = Watched::new(body, LIMIT, "thread", stalled);
                let started = Instant::now();
                let mut count = 0;
                loop {
                    match body.next().await {
                        Ok(chunk) => count += usize::from(chunk.is_some()),
                        Err(error) => return (count, started.elapsed(), error),
                    }
                }
            })
    }

    #[test]
    fn keepalives_do_not_hide_a_stalled_response() {
        for beat in [
            ": keepalive\n\n",
            "event: keepalive\ndata: {\"type\":\"keepalive\",\"sequence_number\":3}\n\n",
            "data: {\"type\":\"response.in_progress\",\"response\":{}}\n\n",
        ] {
            let (count, elapsed, error) = read(vec![(50, beat); 200], &Stalled::default());
            assert!(count > 0 && count < 200, "{beat}: {count}");
            assert!(elapsed >= LIMIT, "{elapsed:?}");
            assert!(error.is_reconnectable(), "{error}");
        }
    }

    #[test]
    fn a_silent_response_retries_once_and_then_restarts_the_turn() {
        let stalled = Stalled::default();
        assert!(read(vec![], &stalled).2.is_reconnectable());
        assert!(matches!(
            read(vec![], &stalled).2,
            HostError::Interrupted { .. }
        ));
        // The restarted turn starts over with its own retry.
        assert!(read(vec![], &stalled).2.is_reconnectable());
        assert_eq!(stalled.lock().unwrap().len(), 1);
    }

    #[test]
    fn slow_events_keep_a_response_alive_past_the_limit() {
        // The second event is split across chunks and only counts once whole.
        let event =
            "data: {\"type\":\"response.reasoning_summary_text.delta\",\"delta\":\"a\"}\n\n";
        let chunks = vec![
            (250, event),
            (150, "data: {\"type\":\"response.output"),
            (100, "_text.delta\",\"delta\":\"b\"}\r\n\r\n"),
            (250, event),
            (250, event),
        ];
        let (count, elapsed, _) = read(chunks, &Stalled::default());
        assert_eq!(count, 5);
        assert!(elapsed >= 2 * LIMIT, "{elapsed:?}");
    }
}

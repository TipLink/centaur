//! Remembers Claude Code's native session across harness-server restarts.
//!
//! harness-server is PID 1 of a sandbox pod. Pausing an idle sandbox stops the
//! pod, and resuming it starts a new one on the same state volume. Claude
//! Code's transcripts live on that volume and survive; this process's memory
//! of which session the thread was using does not. Without a record the new
//! process starts a new session, and the conversation so far is lost to the
//! model. The record is one small file next to the transcripts, so it lives
//! and dies with them.

use std::env;
use std::ffi::OsString;
use std::fs;
use std::io;
use std::path::{Path, PathBuf};

use serde::{Deserialize, Serialize};
use uuid::Uuid;

const RECORD_FILE: &str = "centaur-harness-session.json";

#[derive(Debug, Serialize, Deserialize)]
struct SavedSession {
    session_id: String,
    cwd: PathBuf,
}

pub(crate) struct ClaudeSessionStore {
    config_dir: PathBuf,
}

impl ClaudeSessionStore {
    /// The store on the sandbox's persistent state. `None` unless the sandbox
    /// entrypoint put Claude Code's files on a state volume: elsewhere they
    /// do not outlive the process, and a developer's own sessions are not
    /// this server's to continue.
    pub(crate) fn from_env() -> Option<Self> {
        Self::from_values(
            env::var_os("CENTAUR_PERSISTENT_STATE"),
            env::var_os("CLAUDE_CONFIG_DIR"),
            env::var_os("HOME"),
        )
    }

    fn from_values(
        persistent_state: Option<OsString>,
        claude_config_dir: Option<OsString>,
        home: Option<OsString>,
    ) -> Option<Self> {
        if persistent_state.as_deref() != Some("1".as_ref()) {
            return None;
        }
        let config_dir = claude_config_dir
            .filter(|dir| !dir.is_empty())
            .map(PathBuf::from)
            .or_else(|| {
                home.filter(|home| !home.is_empty())
                    .map(|home| PathBuf::from(home).join(".claude"))
            })?;
        Some(Self { config_dir })
    }

    /// The session a previous process recorded for `cwd`, when Claude Code
    /// still has its transcript. Anything else reads as no session, so the
    /// caller starts a new one, as it did before this record existed.
    pub(crate) fn load(&self, cwd: &Path) -> Option<String> {
        let saved: SavedSession =
            serde_json::from_slice(&fs::read(self.record_path()).ok()?).ok()?;
        // Claude Code keeps sessions per working directory and resumes one
        // only from the directory it ran in.
        if saved.cwd != cwd || !is_session_id(&saved.session_id) {
            return None;
        }
        self.has_transcript(&saved.session_id)
            .then_some(saved.session_id)
    }

    pub(crate) fn save(&self, cwd: &Path, session_id: &str) -> io::Result<()> {
        if !is_session_id(session_id) {
            return Ok(());
        }
        let saved = SavedSession {
            session_id: session_id.to_owned(),
            cwd: cwd.to_owned(),
        };
        fs::create_dir_all(&self.config_dir)?;
        // Replace the record in one step: a pod stopped mid-write leaves the
        // previous record, never half of a new one.
        let temporary = self
            .config_dir
            .join(format!("{RECORD_FILE}.{}.tmp", Uuid::new_v4().simple()));
        fs::write(&temporary, serde_json::to_vec(&saved)?)?;
        fs::rename(&temporary, self.record_path()).inspect_err(|_| {
            let _ = fs::remove_file(&temporary);
        })
    }

    pub(crate) fn clear(&self) {
        let _ = fs::remove_file(self.record_path());
    }

    fn record_path(&self) -> PathBuf {
        self.config_dir.join(RECORD_FILE)
    }

    /// Claude Code refuses to resume a session it has no transcript for, and
    /// writes the transcript only once a prompt was taken in. It stores each
    /// as `projects/<directory name>/<session id>.jsonl`; the directory name
    /// is its own encoding of the working directory, so look in all of them.
    fn has_transcript(&self, session_id: &str) -> bool {
        let Ok(projects) = fs::read_dir(self.config_dir.join("projects")) else {
            return false;
        };
        let transcript = format!("{session_id}.jsonl");
        projects
            .flatten()
            .any(|project| project.path().join(&transcript).is_file())
    }
}

/// Claude Code session ids are UUIDs. The id becomes a file name and a
/// command-line argument, so nothing else is accepted.
fn is_session_id(value: &str) -> bool {
    Uuid::parse_str(value).is_ok_and(|id| id.hyphenated().to_string() == value.to_lowercase())
}

#[cfg(test)]
mod tests {
    use super::*;

    const SESSION: &str = "3f2c1d7e-8a4b-4c5d-9e6f-0a1b2c3d4e5f";

    struct TempStore {
        root: PathBuf,
        store: ClaudeSessionStore,
    }

    impl TempStore {
        fn new() -> Self {
            let root =
                env::temp_dir().join(format!("harness-session-store-{}", Uuid::new_v4().simple()));
            let store = ClaudeSessionStore {
                config_dir: root.join(".claude"),
            };
            Self { root, store }
        }

        fn write_transcript(&self, session_id: &str) {
            let project = self
                .store
                .config_dir
                .join("projects/-home-agent-state-workspace");
            fs::create_dir_all(&project).expect("create project dir");
            fs::write(project.join(format!("{session_id}.jsonl")), "{}\n")
                .expect("write transcript");
        }
    }

    impl Drop for TempStore {
        fn drop(&mut self) {
            let _ = fs::remove_dir_all(&self.root);
        }
    }

    #[test]
    fn a_saved_session_with_a_transcript_is_loaded_for_its_directory() {
        let temp = TempStore::new();
        let cwd = Path::new("/home/agent/state/workspace");
        temp.store.save(cwd, SESSION).expect("save session");
        temp.write_transcript(SESSION);

        assert_eq!(temp.store.load(cwd).as_deref(), Some(SESSION));
        assert_eq!(temp.store.load(Path::new("/home/agent/elsewhere")), None);
    }

    #[test]
    fn a_session_without_a_transcript_is_not_loaded() {
        let temp = TempStore::new();
        let cwd = Path::new("/home/agent/state/workspace");
        temp.store.save(cwd, SESSION).expect("save session");

        assert_eq!(temp.store.load(cwd), None);
    }

    #[test]
    fn the_latest_saved_session_replaces_the_previous_one() {
        let temp = TempStore::new();
        let cwd = Path::new("/home/agent/state/workspace");
        let later = "9b8a7c6d-5e4f-4a3b-8c2d-1e0f9a8b7c6d";
        temp.store.save(cwd, SESSION).expect("save first session");
        temp.store.save(cwd, later).expect("save later session");
        temp.write_transcript(SESSION);
        temp.write_transcript(later);

        assert_eq!(temp.store.load(cwd).as_deref(), Some(later));
        let leftovers: Vec<_> = fs::read_dir(&temp.store.config_dir)
            .expect("read config dir")
            .flatten()
            .filter(|entry| entry.file_name().to_string_lossy().ends_with(".tmp"))
            .collect();
        assert!(leftovers.is_empty(), "temporary record left behind");
    }

    #[test]
    fn a_cleared_or_unreadable_record_is_no_session() {
        let temp = TempStore::new();
        let cwd = Path::new("/home/agent/state/workspace");
        assert_eq!(temp.store.load(cwd), None);

        temp.store.save(cwd, SESSION).expect("save session");
        temp.write_transcript(SESSION);
        temp.store.clear();
        assert_eq!(temp.store.load(cwd), None);

        fs::write(temp.store.record_path(), "not json").expect("write garbage");
        assert_eq!(temp.store.load(cwd), None);
    }

    #[test]
    fn only_a_uuid_is_saved_or_loaded_as_a_session() {
        let temp = TempStore::new();
        let cwd = Path::new("/home/agent/state/workspace");
        temp.store
            .save(cwd, "../../etc/passwd")
            .expect("ignore invalid id");
        assert!(!temp.store.record_path().exists());

        fs::create_dir_all(&temp.store.config_dir).expect("create config dir");
        fs::write(
            temp.store.record_path(),
            serde_json::to_vec(&SavedSession {
                session_id: "../outside".to_owned(),
                cwd: cwd.to_owned(),
            })
            .expect("encode record"),
        )
        .expect("write record");
        assert_eq!(temp.store.load(cwd), None);
    }

    #[test]
    fn the_store_exists_only_on_persistent_sandbox_state() {
        let home = Some(OsString::from("/home/agent"));
        assert!(ClaudeSessionStore::from_values(None, None, home.clone()).is_none());
        assert!(ClaudeSessionStore::from_values(Some("0".into()), None, home.clone()).is_none());
        assert!(ClaudeSessionStore::from_values(Some("1".into()), None, None).is_none());

        let store = ClaudeSessionStore::from_values(Some("1".into()), None, home.clone())
            .expect("store on persistent state");
        assert_eq!(store.config_dir, Path::new("/home/agent/.claude"));

        let store =
            ClaudeSessionStore::from_values(Some("1".into()), Some("/state/claude".into()), home)
                .expect("store in the configured directory");
        assert_eq!(store.config_dir, Path::new("/state/claude"));
    }
}

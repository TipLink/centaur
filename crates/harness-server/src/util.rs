use std::env;
use std::io::Write;
use std::path::PathBuf;
use std::process::Command as ProcessCommand;

pub(crate) use centaur_turn_protocol::{absolute_path, stable_id};
use serde_json::{Value, json};

use crate::Result;
use crate::protocol::UserInput;

pub(crate) fn command_from_override(env_key: &str) -> Option<ProcessCommand> {
    let raw = env::var(env_key).ok()?;
    if raw.trim().is_empty() {
        return None;
    }
    let mut command = ProcessCommand::new("sh");
    command.arg("-lc").arg(raw);
    Some(command)
}

pub(crate) fn user_input_to_anthropic_content(input: &[UserInput]) -> Vec<Value> {
    input
        .iter()
        .map(|item| match item {
            UserInput::Text { text, .. } => json!({"type": "text", "text": text}),
            UserInput::Image { url, .. } => json!({
                "type": "text",
                "text": format!("[image: {url}]"),
            }),
            UserInput::LocalImage { path, .. } => json!({
                "type": "text",
                "text": format!("[local image: {}]", path.display()),
            }),
            UserInput::Skill { name, path } => json!({
                "type": "text",
                "text": format!("[skill: {name} at {}]", path.display()),
            }),
            UserInput::Mention { name, path } => json!({
                "type": "text",
                "text": format!("[mention: {name} at {path}]"),
            }),
        })
        .collect()
}

pub(crate) fn write_value<W: Write>(stdout: &mut W, value: &Value) -> Result<()> {
    serde_json::to_writer(&mut *stdout, value)?;
    stdout.write_all(b"\n")?;
    stdout.flush()?;
    Ok(())
}

pub(crate) fn default_codex_home() -> PathBuf {
    env::var_os("HOME")
        .map(PathBuf::from)
        .unwrap_or_else(|| PathBuf::from("/tmp"))
        .join(".codex")
}
